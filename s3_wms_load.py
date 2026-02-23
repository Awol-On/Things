doc_md_DAG = """
## Описание

Этот DAG отвечает за загрузку файлов в XLSX расширении, расположенных в MinIO (S3-совместимом хранилище), бакете WMS, в таблицу `plans` ClickHouse с последующим логированием.

### Логика работы
1. **Сенсор**
   - S3KeySensor отвечает за проверку на наличие файла в xlsx расширении в хранилище, в папке input/ раз в промежуток времени. При обнаружении приводит в работу другие компоненты ДАГа

2. **Загрузка и обработка файлов**  
   - Получение ссылок на все подходящие файлы в хранилище
   - Для каждого файла в отдельности:
        • Получение файла в виде байтов из хранилища
        • Преобразование в датафрейм pandas, переименование столбцов по порядку, без зависимости от их названий
        • Создание словаря уникальных пар Месяц-Статус из файла
        • Удаление аналогичных пар данных из таблицы plans Clickhouse
        • Загрузка всего датафрейма целиком в таблицу с использованием соответствующей функции clickhouse_connect
        • Перенос этого файла из папки input в папку processed. Если файл с таким названием уже есть - ему приписывается timestamp

2. **Создание и загрузка лога**  
   - Формирование подробного лога с информацией о времени начала и окончания загрузки, количестве вставленных строк, статусе и возможных ошибках.  
   - Кодировка лога в 'cp1251' и загрузка в MinIO в папку processed с расширением `.log`, в названии указывается timestamp.

### Параметры подключения

- Используются Airflow Connections:  
  - `s3_minio_wms` для доступа к MinIO (хранилище S3-совместимого типа).  
  - `clickhouse_wms` для подключения к ClickHouse.

### Управление задачами

- Задача `wait_for_files` првоеряет наличие xlsx файлов в Minio папке input/
- Задача `process_files` выполняет загрузку и обработку данных.  
- Задача `create_upload_log` создаёт и загружает лог по итогам обработки, запускается при любом исходе предыдущей задачи.  

### Расписание и запуск

- DAG запускается по расписанию, раз в час. Таким образом, чтобы при успешной обработке и завершении работы через час он снова начал првоерять наличие файлов
- Сканер проверяет наличие файлов раз в 5 минут в течение 55 минут, после чего завершает работу со статусами сенсора и основной задачи SKIPPED, пока ДАГ не запустится снова по расписанию

### Особенности

- Использование сенсора S3 хранилища, что позволяет првоерять наличие файлов не нагружая систему и не занимая воркеры, не загружая файлы, а читая только заголовки.
- Использование новой официальной библиотеки ClickHouse для Python - clickhouse_connect для прямой загрузки DataFrame pandas в Clickhouse.  
- Поддержка логирования и обработки ошибок с передачей статусов в XCom для последующего анализа.  

"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.hooks.base import BaseHook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.trigger_rule import TriggerRule
from minio import Minio
from minio.commonconfig import CopySource 
import logging
from datetime import datetime, timedelta
import io
import gc
import pandas as pd
import clickhouse_connect

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# Используем clickhouse-connect для вставки данных сразу из DataFrame без преобразования в словари или кортежи
def get_clickhouse_client():
    logger.info('Подключаемся к Clickhouse')
    conn = BaseHook.get_connection('clickhouse_wms')
    return clickhouse_connect.get_client( 
        host=conn.host, 
        port=8123, 
        user=conn.login, 
        password=conn.password, 
        database=conn.schema 
        )


# Подключаемся к хранилищу Minio
def get_minio_client():
    logger.info('Подключаемся к Minio')
    conn = BaseHook.get_connection('s3_minio_wms')
    extra = conn.extra_dejson
    endpoint_url = extra.get('endpoint_url', conn.host).replace("http://", "")
    return Minio(
        endpoint_url,
        access_key=conn.login,
        secret_key=conn.password,
        secure=False
    )


# Проверяем наличие файлов в input
def look_for_files(client: Minio, bucket: str) -> list:
    logger.info('Записываем файлы к обработке')
    obj_list = [
        obj.object_name
        for obj in client.list_objects(bucket, prefix="input/", recursive=True)
        if obj.object_name.endswith((".xlsx", ".xls"))
    ]
    logger.info(f'Количество найденных файлов: {len(obj_list)}')
    return obj_list


# Проверка на наличие файла в processed
def exist_check(client, bucket, dst):
    try:
        client.stat_object(bucket, dst)
        return True
    except:
        return False


# Перенос файла из папки input в processed
def move_file(client: Minio, bucket: str, filepath: str) -> None:
    dst = filepath.replace("input/", "processed/")

    logger.info(f'Перемещение файла {filepath}')
    # Если файл уже есть - создадим копию с другим именем
    if exist_check(client, bucket, dst):
        timestamp = (datetime.now() + timedelta(hours=3)).strftime("%Y%m%d_%H%M%S")
        dst = dst.replace(".xlsx", f"_{timestamp}.xlsx")
        logger.info('Файл с таким именем уже есть в целевой папке, добавляем timestamp')

    # Копирование
    client.copy_object(
        bucket,
        dst,
        CopySource(bucket, f"/{filepath}")
    )
    # Удаление оригинала
    client.remove_object(bucket, f"/{filepath}")
    logger.info(f'{filepath} перемещен')


# Получаем файл из Minio
def read_excel(client: Minio, bucket: str, filepath: str) -> bytes:
    logger.info(f'Начата обработка файла {filepath}')
    response = client.get_object(bucket, filepath)
    data = response.read() 
    response.close()
    response.release_conn()
    logger.info(f'Получен файл весом {len(data)} байт')
    return data


# Преобразуем байты в датафрейм, предобработка, если нужна
def get_perp_dataframe(data: bytes) -> pd.DataFrame:
    logger.info('Конвертируем в датафрейм')

    # Преобразование excel в датафрейм
    df = pd.read_excel(io.BytesIO(data))

    # Подгатавливаем датафрейм
    df.columns = ['name', 'shipping_id', 'mass', 
                    'unit', 'load_date', 'plan_date', 'status' ]
    df = df[df["shipping_id"].notna()]
    return df


# Парсим датафрейм в Clickhouse
def upload_to_clickhouse(client, df: pd.DataFrame) -> None:
    logger.info('Выполняем удаление старых данных перед загрузкой')

    # Берем уникальные пары месяц:статус и превращаем в словарь
    month_to_status = df.drop_duplicates(subset=['plan_date']).set_index('plan_date')['status'].to_dict()

    # По этому словарю удаляем старые записи с аналогичными данными из базы
    for month in month_to_status:
        status = month_to_status[month]
        logger.info(f'Удаляем {month} со статусом {status}')
        # Удаляем старые данные
        delete_query = f"""
            ALTER TABLE plans DELETE WHERE
                toStartOfMonth(plan_date) = toDate('{month}')
                AND status = '{status}'
        """
        client.command(delete_query)
    
    logger.info('Загружаем новые данные в Clickhouse')
    # Вставляем все новые данные
    client.insert_df(
        table='plans',
        df=df,
        column_names=df.columns.to_list()
    )
    logger.info(f'Загружено {len(df)} строк')


# Основная задача
def process_files(**context):
    BUCKET_NAME = 'wms'
    len_files = 0
    start_time = datetime.now() + timedelta(hours=3)
    context['ti'].xcom_push(key='start_time', value=start_time.isoformat())
    context['ti'].xcom_push(key='rows_inserted', value=0)
    context['ti'].xcom_push(key='bucket', value=BUCKET_NAME)

    # Подключение к Minio и Clickhouse
    try:
        client_minio = get_minio_client()
        client_clickhouse = get_clickhouse_client()
    except Exception as e:
        logger.error(f'Подключение не установлено по причине: {e}', exc_info=True)
        context['ti'].xcom_push(key='error_message', value=str(e))
        context['ti'].xcom_push(key='status', value='Ошибка')
        raise

    # Получаем список файлов для загрузки
    files = look_for_files(client_minio, BUCKET_NAME)
    logger.info(f'Получен список файлов: {files}')
    context['ti'].xcom_push(key='files', value=str(files))
    
    # Обработка
    for file in files:
        # 1. Чтение excel из Minio
        try:
            data = read_excel(client_minio, BUCKET_NAME, file)
        except Exception as e:
            logger.error(f'Не удалось прочитать файл {file} по причине: {e}', exc_info=True)
            context['ti'].xcom_push(key='error_message', value=str(e))
            context['ti'].xcom_push(key='status', value='Ошибка')
            raise

        # 2. Преобразование excel в памяти в dataframe и его подготовка
        try:
            df = get_perp_dataframe(data)
        except Exception as e:
            logger.error(f'Не удалось конвертировать файл: {e}', exc_info=True)
            context['ti'].xcom_push(key='error_message', value=str(e))
            context['ti'].xcom_push(key='status', value='Ошибка')
            raise

        # 3. Загрузка dataframe в Clickhouse
        try:
            upload_to_clickhouse(client_clickhouse, df)
            len_files += len(df)
        except Exception as e:
            logger.error(f'Ошибка загрузки датафрейма в Clickhouse: {e}', exc_info=True)
            context['ti'].xcom_push(key='error_message', value=str(e))
            context['ti'].xcom_push(key='status', value='Ошибка')
            raise
        
        # 4. Перемещение файла в другую папку в Minio
        move_file(client_minio, BUCKET_NAME, file)

    end_time = datetime.now() + timedelta(hours=3)
    context['ti'].xcom_push(key='end_time', value=end_time.isoformat())
    context['ti'].xcom_push(key='status', value='Успешно')
    context['ti'].xcom_push(key='error_message', value=None)
    context['ti'].xcom_push(key='rows_inserted', value=len_files)

    # Освобождаем память
    gc.collect()


# Формирование и сохранение лога в Minio
def create_upload_log(**context) -> None:

    # Подготовка лога
    start_time = context['ti'].xcom_pull(task_ids='process_files', key='start_time')
    end_time = context['ti'].xcom_pull(task_ids='process_files', key='end_time')
    rows_inserted = context['ti'].xcom_pull(task_ids='process_files', key='rows_inserted')
    status = context['ti'].xcom_pull(task_ids='process_files', key='status')
    error_message = context['ti'].xcom_pull(task_ids='process_files', key='error_message')
    files = context['ti'].xcom_pull(task_ids='process_files', key='files')
    BUCKET_NAME = context['ti'].xcom_pull(task_ids='process_files', key='bucket')

    duration = None
    if start_time and end_time:
        start_dt = datetime.fromisoformat(start_time)
        end_dt = datetime.fromisoformat(end_time)
        duration = (end_dt - start_dt).total_seconds()
    
    log_content = (
        f"=== Лог загрузки данных в ClickHouse ===\n\n"
        f"Файлы: {files}\n"
        f"Начало загрузки: {start_time}\n"
        f"Окончание загрузки: {end_time}\n"
        f"Длительность загрузки (сек): {duration if duration else 'неизвестна'}\n"
        f"Вставлено строк: {rows_inserted if rows_inserted is not None else 'неизвестно'}\n"
        f"Статус: {status}\n"
    )
    if error_message:
        log_content += f"Ошибка:\n{error_message}\n"
    else:
        log_content += "Ошибок нет.\n"

    log_content += (
        f"Время создания лога: {datetime.now() + timedelta(hours=3)}\n"
        f"======================================\n"
    )

    logger.info(f"Создаём лог:\n{log_content}")

    timestamp = (datetime.now() + timedelta(hours=3)).strftime("%Y%m%d_%H%M%S")
    log_path = f"processed/{timestamp}.log"
    log_bytes_encoded = log_content.encode('cp1251')
    log_bytes = io.BytesIO(log_bytes_encoded)

    # Подключение к Minio
    conn = BaseHook.get_connection('s3_minio_wms')
    extra = conn.extra_dejson
    endpoint_url = extra.get('endpoint_url', conn.host).replace("http://", "")
    client = Minio(
        endpoint_url,
        access_key=conn.login,
        secret_key=conn.password,
        secure=False
    )

    # Загрузка лога в Minio
    try: 
        client.put_object(
            bucket_name=BUCKET_NAME,
            object_name=log_path,
            data=log_bytes, 
            length=len(log_bytes_encoded),
            content_type="text/plain; charset=windows-1251"
        )
        logger.info(f"Лог {log_path} успешно загружен в бакет {BUCKET_NAME}")
    except Exception as e:
        logger.error(f"Ошибка при загрузке лога {log_path} в MinIO: {e}")
        raise


with DAG(
    dag_id='s3_wms_load',
    start_date=datetime(2026, 2, 11),
    schedule_interval="0 * * * *", # запуск каждый час
    catchup=False,
    tags=['Данные для ССЛ'],
    max_active_runs=1,
    doc_md=doc_md_DAG
) as dag:
    
    # Сенсор, проверяющий наличие .xlsx файлов в input/ в хранилище Minio раз в poke_interval в течение timeout времени
    wait_for_files = S3KeySensor( 
    task_id='wait_for_file', 
    bucket_name='wms', 
    bucket_key='input/*.xlsx', 
    wildcard_match=True, 
    aws_conn_id='s3_minio_wms', 
    poke_interval=60*5, # проверять раз в 5 минут
    timeout=60*55 , # ждать 55 минут, потом перезапуск
    soft_fail=True # если файлов нет — DAG завершается
    )
    
    process_and_load_task = PythonOperator(
        task_id = 'process_files',
        python_callable=process_files,
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    create_upload_log_task = PythonOperator(
        task_id='create_upload_log',
        python_callable=create_upload_log,
        provide_context=True,
        trigger_rule=TriggerRule.ALL_DONE
    )

    # Закрывающий процесс, чтобы корректно отображать статус дага в Airflow (Не был Failed)
    finish = EmptyOperator( 
        task_id="finish", 
        trigger_rule="none_failed"
    )

    wait_for_files >> process_and_load_task >> create_upload_log_task >> finish