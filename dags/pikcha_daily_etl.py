#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Airflow DAG: Ежедневный ETL для проекта "Пикча"
Расписание: 10:00 каждый день
Процесс: MongoDB → Kafka → ClickHouse RAW → ClickHouse MART → PySpark → MinIO S3
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import subprocess
import os

# Параметры по умолчанию
default_args = {
    'owner': 'pikcha',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Создание DAG
dag = DAG(
    'pikcha_daily_etl',
    default_args=default_args,
    description='Ежедневный ETL для проекта Пикча - полная перезагрузка данных',
    schedule_interval='0 10 * * *',  # 10:00 каждый день
    catchup=False,
    tags=['pikcha', 'etl', 'clickhouse', 'pyspark', 's3'],
)

# ===============================================
# TASK 1: ЗАГРУЗКА ДАННЫХ ИЗ MONGODB В KAFKA
# ===============================================
def load_mongodb_to_kafka():
    """Запуск Kafka Producer: MongoDB → Kafka"""
    print("🚀 Запуск Kafka Producer (MongoDB → Kafka)...")
    result = subprocess.run(
        ['python3', '/opt/airflow/scripts/3_kafka_producer.py'],
        check=True,
        capture_output=True,
        text=True
    )
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Kafka Producer failed: {result.stderr}")
    print("✅ Kafka Producer завершен успешно")


task_mongodb_to_kafka = PythonOperator(
    task_id='load_mongodb_to_kafka',
    python_callable=load_mongodb_to_kafka,
    dag=dag,
)

# ===============================================
# TASK 2: ЗАГРУЗКА ИЗ KAFKA В CLICKHOUSE RAW
# ===============================================
def load_kafka_to_clickhouse():
    """Запуск Kafka Consumer: Kafka → ClickHouse RAW"""
    print("🚀 Запуск Kafka Consumer (Kafka → ClickHouse RAW)...")
    result = subprocess.run(
        ['python3', '/opt/airflow/scripts/4_kafka_consumer.py'],
        check=True,
        capture_output=True,
        text=True
    )
    print(result.stdout)
    if result.returncode != 0:
        raise Exception(f"Kafka Consumer failed: {result.stderr}")
    print("✅ Kafka Consumer завершен успешно")


task_kafka_to_clickhouse = PythonOperator(
    task_id='load_kafka_to_clickhouse',
    python_callable=load_kafka_to_clickhouse,
    dag=dag,
)

# ===============================================
# TASK 3: ПРОВЕРКА КАЧЕСТВА ДАННЫХ
# ===============================================
def check_data_quality():
    """Проверка качества данных в ClickHouse RAW"""
    import clickhouse_connect

    print("🔍 Проверка качества данных в ClickHouse RAW...")

    client = clickhouse_connect.get_client(
        host='pikcha-clickhouse',
        port=8123,
        username='pikcha_user',
        password='pikcha_clickhouse_2025',
        database='pikcha_raw'
    )

    # Проверка количества записей
    tables = ['stores', 'products', 'customers', 'purchases', 'purchase_items']
    for table in tables:
        count = client.command(f"SELECT count() FROM {table}")
        print(f"  - {table}: {count} записей")

        if count == 0:
            raise Exception(f"Таблица {table} пустая!")

    # Проверка дубликатов в stores
    dup_query = """
        SELECT
            count() - count(DISTINCT store_id) as duplicates,
            round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) as dup_percentage
        FROM stores
    """
    result = client.query(dup_query).result_rows[0]
    duplicates, dup_percentage = result

    print(f"  ⚠️  Дубликаты в stores: {duplicates} ({dup_percentage}%)")

    if dup_percentage > 50:
        # Здесь должен быть алерт в Telegram через Grafana
        print(f"  🚨 ALERT: Дубликатов в stores > 50%! Отправка алерта...")

    client.close()
    print("✅ Проверка качества данных завершена")


task_check_data_quality = PythonOperator(
    task_id='check_data_quality',
    python_callable=check_data_quality,
    dag=dag,
)

# ===============================================
# TASK 4: ОЧИСТКА ДАННЫХ (RAW → MART)
# ===============================================
# Materialized View работают автоматически, но можем проверить MART
def verify_mart_layer():
    """Проверка MART слоя"""
    import clickhouse_connect

    print("🔍 Проверка MART слоя...")

    client = clickhouse_connect.get_client(
        host='pikcha-clickhouse',
        port=8123,
        username='pikcha_user',
        password='pikcha_clickhouse_2025',
        database='pikcha_mart'
    )

    tables = ['stores_clean', 'products_clean', 'customers_clean', 'purchases_clean', 'purchase_items_clean']
    for table in tables:
        count = client.command(f"SELECT count() FROM {table}")
        print(f"  - {table}: {count} записей")

    client.close()
    print("✅ MART слой проверен")


task_verify_mart = PythonOperator(
    task_id='verify_mart_layer',
    python_callable=verify_mart_layer,
    dag=dag,
)

# ===============================================
# TASK 5: ЗАПУСК PYSPARK ETL
# ===============================================
task_pyspark_features = BashOperator(
    task_id='run_pyspark_features',
    bash_command='python3 /opt/airflow/scripts/8_pyspark_features.py',
    dag=dag,
)

# ===============================================
# TASK 6: ЗАГРУЗКА РЕЗУЛЬТАТА В MINIO S3
# ===============================================
def upload_to_s3():
    """Загрузка CSV файла в MinIO S3"""
    from minio import Minio
    from datetime import datetime
    import glob

    print("📤 Загрузка результата в MinIO S3...")

    # Подключение к MinIO
    client = Minio(
        "pikcha-minio:9000",
        access_key="pikcha_minio_admin",
        secret_key="minio_password_2025",
        secure=False
    )

    bucket_name = "pikcha-analytics"

    # Создаем bucket если не существует
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"  ✅ Bucket '{bucket_name}' создан")

    # Находим CSV файл (PySpark создает в подпапке)
    csv_files = glob.glob("/opt/airflow/output/customer_features.csv/*.csv")
    if not csv_files:
        raise Exception("CSV файл не найден!")

    csv_file = csv_files[0]

    # Имя файла с датой
    date_str = datetime.now().strftime("%Y_%m_%d")
    s3_file_name = f"analytic_result_{date_str}.csv"

    # Загрузка
    client.fput_object(
        bucket_name,
        s3_file_name,
        csv_file
    )

    print(f"✅ Файл загружен: s3://{bucket_name}/{s3_file_name}")

    # Показываем размер файла
    stat = client.stat_object(bucket_name, s3_file_name)
    print(f"  📊 Размер файла: {stat.size} байт")


task_upload_to_s3 = PythonOperator(
    task_id='upload_to_s3',
    python_callable=upload_to_s3,
    dag=dag,
)

# ===============================================
# TASK 7: ФИНАЛЬНАЯ СТАТИСТИКА
# ===============================================
def print_final_stats():
    """Печать финальной статистики"""
    import clickhouse_connect
    from minio import Minio
    from datetime import datetime

    print("\n" + "=" * 80)
    print("ФИНАЛЬНАЯ СТАТИСТИКА ETL ПРОЦЕССА")
    print("=" * 80)

    # ClickHouse статистика
    client = clickhouse_connect.get_client(
        host='pikcha-clickhouse',
        port=8123,
        username='pikcha_user',
        password='pikcha_clickhouse_2025',
        database='pikcha_raw'
    )

    print("\n📊 ClickHouse RAW:")
    print(f"  - Магазинов: {client.command('SELECT count() FROM stores')}")
    print(f"  - Товаров: {client.command('SELECT count() FROM products')}")
    print(f"  - Покупателей: {client.command('SELECT count() FROM customers')}")
    print(f"  - Покупок: {client.command('SELECT count() FROM purchases')}")

    client.close()

    # MinIO статистика
    minio_client = Minio(
        "pikcha-minio:9000",
        access_key="pikcha_minio_admin",
        secret_key="minio_password_2025",
        secure=False
    )

    bucket_name = "pikcha-analytics"
    date_str = datetime.now().strftime("%Y_%m_%d")
    s3_file_name = f"analytic_result_{date_str}.csv"

    stat = minio_client.stat_object(bucket_name, s3_file_name)
    print(f"\n💾 MinIO S3:")
    print(f"  - Bucket: {bucket_name}")
    print(f"  - Файл: {s3_file_name}")
    print(f"  - Размер: {stat.size} байт")

    print("\n✅ ETL ПРОЦЕСС ЗАВЕРШЕН УСПЕШНО")
    print("=" * 80)


task_final_stats = PythonOperator(
    task_id='print_final_stats',
    python_callable=print_final_stats,
    dag=dag,
)

# ===============================================
# ОПРЕДЕЛЕНИЕ ЗАВИСИМОСТЕЙ (ПОСЛЕДОВАТЕЛЬНОСТЬ)
# ===============================================
task_mongodb_to_kafka >> task_kafka_to_clickhouse >> task_check_data_quality >> task_verify_mart >> task_pyspark_features >> task_upload_to_s3 >> task_final_stats
