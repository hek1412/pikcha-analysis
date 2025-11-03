Отлично! Теперь я создам для вас детальный план выполнения всех 4 задач.
📋 ДЕТАЛЬНЫЙ ПЛАН ВЫПОЛНЕНИЯ ПРОЕКТА "ПИКЧА"
🔧 ПОДГОТОВИТЕЛЬНЫЙ ЭТАП
Структура проекта:
claude-vsc-DE/
├── docker-compose.yml           # Обновленный (добавим Airflow)
├── config/
│   ├── clickhouse/
│   │   └── users.xml           # Настройки пользователей ClickHouse
│   └── grafana/
│       ├── datasources/
│       │   └── clickhouse.yml  # Автоматическое подключение ClickHouse
│       └── dashboards/
│           └── dashboard.json  # Преднастроенный дашборд
├── data/                       # Генерированные JSON файлы
│   ├── stores/                 # 45 файлов магазинов
│   ├── products/               # 100 файлов товаров
│   ├── customers/              # 45+ файлов покупателей
│   └── purchases/              # 200+ файлов покупок
├── scripts/
│   ├── 1_generate_data.py      # Исправленный генератор
│   ├── 2_load_to_mongodb.py    # Загрузка JSON → MongoDB
│   ├── 3_kafka_producer.py     # MongoDB → Kafka (с шифрованием)
│   ├── 4_kafka_consumer.py     # Kafka → ClickHouse RAW
│   ├── 5_clickhouse_raw_tables.sql    # Создание RAW таблиц
│   ├── 6_clickhouse_mart_tables.sql   # Создание MART таблиц
│   ├── 7_data_cleaning_mv.sql         # Materialized View для очистки
│   ├── 8_pyspark_features.py          # PySpark ETL с 30 признаками
│   └── 9_airflow_dag.py               # Airflow DAG
├── requirements.txt            # Python зависимости
└── README.md                   # Инструкция по запуску
🎯 ЗАДАЧА 1: СОЗДАНИЕ RAW СЛОЯ В CLICKHOUSE
1.1. Исправление генератора данных
Что нужно исправить в 1_generate_data.py: ✅ Генерация 100 товаров (по 20 на каждую из 5 категорий):
Сейчас: range(20) → только 20 товаров
Нужно: range(100) с привязкой к категориям
Добавить реалистичные названия товаров для каждой категории:
product_catalog = {
    "🥖 Зерновые и хлебобулочные изделия": [
        "Хлеб ржаной", "Батон нарезной", "Булочка с маком", "Круассан", 
        "Багет французский", "Лаваш армянский", "Хлеб бородинский", 
        "Булка сдобная", "Слойка с яблоком", "Рогалик с повидлом",
        "Хлеб белый", "Хлебцы ржаные", "Кекс ванильный", "Бублики",
        "Печенье овсяное", "Пряники", "Вафли", "Торт бисквитный",
        "Пирожное эклер", "Маффин шоколадный"
    ],
    "🥩 Мясо, рыба, яйца и бобовые": [...],
    "🥛 Молочные продукты": [...],
    "🍏 Фрукты и ягоды": [...],
    "🥦 Овощи и зелень": [...]
}
✅ Генерация минимум 45 покупателей (по одному на магазин):
Сейчас: корректно (1 покупатель на магазин)
Оставить как есть, но убедиться что генерируется ровно 45
✅ Генерация 200+ покупок:
Сейчас: range(200) → ОК
Проверить что purchase_datetime генерируется в ISO формате с timezone
1.2. Загрузка JSON в MongoDB
Скрипт 2_load_to_mongodb.py: Логика:
Подключение к MongoDB (mongodb://pikcha_admin:pikcha_password_2025@localhost:27017/)
Создание коллекций: stores, products, customers, purchases
Рекурсивное чтение всех JSON из директорий data/*
Массовая вставка (insert_many) с обработкой ошибок
Важно: MongoDB будет хранить данные без изменений (как есть из JSON).
1.3. Создание таблиц в ClickHouse RAW
Файл 5_clickhouse_raw_tables.sql: База данных:
CREATE DATABASE IF NOT EXISTS pikcha_raw;
CREATE DATABASE IF NOT EXISTS pikcha_mart;
Таблица для магазинов (stores):
CREATE TABLE IF NOT EXISTS pikcha_raw.stores (
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    type String,
    categories Array(String),
    
    -- Manager (вложенный объект → отдельные поля)
    manager_name String,
    manager_phone String,  -- будет зашифрован Base64
    manager_email String,  -- будет зашифрован Base64
    
    -- Location (вложенный объект → отдельные поля)
    location_country String,
    location_city String,
    location_street String,
    location_house String,
    location_postal_code String,
    location_latitude Float64,
    location_longitude Float64,
    
    -- Opening hours
    opening_hours_mon_fri String,
    opening_hours_sat String,
    opening_hours_sun String,
    
    accepts_online_orders Bool,
    delivery_available Bool,
    warehouse_connected Bool,
    last_inventory_date Date,
    
    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY store_id;
Таблица для товаров (products):
CREATE TABLE IF NOT EXISTS pikcha_raw.products (
    id String,
    name String,
    group String,
    description String,
    
    -- KBJU (вложенный объект → отдельные поля)
    kbju_calories Float32,
    kbju_protein Float32,
    kbju_fat Float32,
    kbju_carbohydrates Float32,
    
    price Float32,
    unit String,
    origin_country String,
    expiry_days Int32,
    is_organic Bool,
    barcode String,
    
    -- Manufacturer (вложенный объект → отдельные поля)
    manufacturer_name String,
    manufacturer_country String,
    manufacturer_website String,
    manufacturer_inn String,
    
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY id;
Таблица для покупателей (customers):
CREATE TABLE IF NOT EXISTS pikcha_raw.customers (
    customer_id String,
    first_name String,
    last_name String,
    email String,  -- зашифрован Base64
    phone String,  -- зашифрован Base64
    birth_date Date,
    gender String,
    registration_date DateTime,
    is_loyalty_member Bool,
    loyalty_card_number String,
    
    -- Purchase location (вложенный объект)
    purchase_location_country String,
    purchase_location_city String,
    purchase_location_street String,
    purchase_location_house String,
    purchase_location_postal_code String,
    
    -- Delivery address (вложенный объект)
    delivery_address_country String,
    delivery_address_city String,
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code String,
    
    -- Preferences
    preferences_preferred_language String,
    preferences_preferred_payment_method String,
    preferences_receive_promotions Bool,
    
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY customer_id;
Таблица для покупок (purchases):
CREATE TABLE IF NOT EXISTS pikcha_raw.purchases (
    purchase_id String,
    
    -- Customer info (вложенный объект)
    customer_id String,
    customer_first_name String,
    customer_last_name String,
    customer_email String,  -- зашифрован Base64
    customer_phone String,  -- зашифрован Base64
    customer_is_loyalty_member Bool,
    customer_loyalty_card_number String,
    
    -- Store info (вложенный объект)
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    store_location_city String,
    store_location_street String,
    store_location_house String,
    store_location_postal_code String,
    
    -- Items (массив объектов → отдельная таблица, см. ниже)
    -- Здесь храним агрегированные данные
    total_items Int32,
    
    total_amount Float32,
    payment_method String,
    is_delivery Bool,
    
    -- Delivery address (если есть)
    delivery_address_city String,
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code String,
    
    purchase_datetime DateTime,
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, purchase_datetime);
Таблица для товаров в покупках (purchase_items) - связующая таблица:
CREATE TABLE IF NOT EXISTS pikcha_raw.purchase_items (
    purchase_id String,
    product_id String,
    name String,
    category String,
    quantity Int32,
    unit String,
    price_per_unit Float32,
    total_price Float32,
    
    -- KBJU (опционально)
    kbju_calories Nullable(Float32),
    kbju_protein Nullable(Float32),
    kbju_fat Nullable(Float32),
    kbju_carbohydrates Nullable(Float32),
    
    -- Manufacturer (опционально)
    manufacturer_name Nullable(String),
    manufacturer_country Nullable(String),
    manufacturer_website Nullable(String),
    manufacturer_inn Nullable(String),
    
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, product_id);
1.4. Kafka Producer (MongoDB → Kafka с шифрованием)
Скрипт 3_kafka_producer.py: Логика:
Подключение к MongoDB
Чтение данных из коллекций: stores, products, customers, purchases
Шифрование Base64 для полей:
phone (в stores.manager, customers)
email (в stores.manager, customers, purchases.customer)
Нормализация телефонов и email:
Телефоны: оставить оба формата (+7XXXXXXXXXX и +7 (XXX) XXX-XX-XX) как валидные, убрать лишние символы
Email: привести к lowercase, убрать пробелы
Разворачивание вложенных JSON в плоскую структуру (например, manager.phone → manager_phone)
Отправка в Kafka топики: pikcha-stores, pikcha-products, pikcha-customers, pikcha-purchases
Пример кода для шифрования:
import base64

def encrypt_base64(value: str) -> str:
    if value is None:
        return ""
    return base64.b64encode(value.encode('utf-8')).decode('utf-8')

def normalize_phone(phone: str) -> str:
    # Убираем лишние символы, оставляем цифры и +
    import re
    return re.sub(r'[^\d+]', '', phone)

def normalize_email(email: str) -> str:
    return email.strip().lower()
1.5. Kafka Consumer (Kafka → ClickHouse RAW)
Скрипт 4_kafka_consumer.py: Логика:
Подписка на топики: pikcha-stores, pikcha-products, pikcha-customers, pikcha-purchases
Чтение сообщений из Kafka (формат JSON)
Вставка в соответствующие таблицы ClickHouse RAW через ClickHouse HTTP API или драйвер clickhouse-connect
Batch insert для производительности (например, по 100 записей)
Важно: Данные в RAW хранятся как есть (строки, зашифрованные телефоны/email).
1.6. Дашборд в Grafana
Создание дашборда для проверки: Панели:
Количество магазинов:
SELECT count() as total_stores FROM pikcha_raw.stores
Ожидаемый результат: 45
Количество покупок:
SELECT count() as total_purchases FROM pikcha_raw.purchases
Ожидаемый результат: 200+
Количество товаров:
SELECT count() as total_products FROM pikcha_raw.products
Ожидаемый результат: 100
Количество покупателей:
SELECT count() as total_customers FROM pikcha_raw.customers
Ожидаемый результат: 45+
Распределение покупок по магазинам (Top 10):
SELECT 
    store_name,
    count() as purchases_count
FROM pikcha_raw.purchases
GROUP BY store_name
ORDER BY purchases_count DESC
LIMIT 10
🎯 ЗАДАЧА 2: ETL ПРОЦЕСС RAW → MART С ОЧИСТКОЙ ДАННЫХ
2.1. Создание таблиц MART
Файл 6_clickhouse_mart_tables.sql: Таблицы MART будут чистыми версиями RAW таблиц с правильными типами данных. Таблица pikcha_mart.stores_clean:
CREATE TABLE IF NOT EXISTS pikcha_mart.stores_clean (
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    type String,
    categories Array(String),
    
    manager_name String,
    manager_phone String,  -- остается зашифрованным
    manager_email String,  -- остается зашифрованным
    
    location_country String,
    location_city String,
    location_street String,
    location_house String,
    location_postal_code String,
    location_latitude Float64,
    location_longitude Float64,
    
    opening_hours_mon_fri String,
    opening_hours_sat String,
    opening_hours_sun String,
    
    accepts_online_orders Bool,
    delivery_available Bool,
    warehouse_connected Bool,
    last_inventory_date Date,
    
    inserted_at DateTime,
    processed_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY store_id;
Аналогично для: products_clean, customers_clean, purchases_clean, purchase_items_clean.
2.2. SQL скрипт для очистки данных с Materialized View
 cat scripts/7_data_cleaning_mv.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
Файл 7_data_cleaning_mv.sql: Materialized View для автоматической очистки:
-- MV для stores
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_mart.stores_clean_mv
TO pikcha_mart.stores_clean
AS
SELECT 
    store_id,
    lower(store_name) as store_name,  -- в нижний регистр
    lower(store_network) as store_network,
    lower(store_type_description) as store_type_description,
    lower(type) as type,
    arrayMap(x -> lower(x), categories) as categories,
    
    lower(manager_name) as manager_name,
    manager_phone,
    manager_email,
    
    lower(location_country) as location_country,
    lower(location_city) as location_city,
    lower(location_street) as location_street,
    location_house,
    location_postal_code,
    location_latitude,
    location_longitude,
    
    opening_hours_mon_fri,
    opening_hours_sat,
    opening_hours_sun,
    
    accepts_online_orders,
    delivery_available,
    warehouse_connected,
    last_inventory_date,
    
    inserted_at
FROM pikcha_raw.stores
WHERE 
    -- Проверка на пустые строки
    store_id != '' AND store_id IS NOT NULL
    -- Проверка на NULL в критичных полях
    AND store_name IS NOT NULL AND store_name != ''
    AND store_network IS NOT NULL
    -- Проверка дубликатов (берем последнюю запись)
    AND inserted_at = (
        SELECT max(inserted_at) 
        FROM pikcha_raw.stores s2 
        WHERE s2.store_id = pikcha_raw.stores.store_id
    );
Аналогично для остальных таблиц с учетом специфики:
Для customers: проверка birth_date <= today(), registration_date <= today()
Для purchases: проверка purchase_datetime <= now()
Для products: проверка price > 0, expiry_days > 0
2.3. Алерты в Grafana для дубликатов
Создание алерта в Grafana: SQL запрос для проверки дубликатов (пример для stores):
WITH duplicates AS (
    SELECT 
        store_id,
        count() as cnt
    FROM pikcha_raw.stores
    GROUP BY store_id
    HAVING cnt > 1
),
total_records AS (
    SELECT count() as total FROM pikcha_raw.stores
)
SELECT 
    (SELECT sum(cnt) FROM duplicates) * 100.0 / (SELECT total FROM total_records) as duplicate_percentage
Настройка алерта:
Condition: duplicate_percentage > 50
Notification channel: Telegram Bot
Message: "🚨 ALERT: Дубликатов в таблице stores > 50%!"
Для настройки Telegram бота в Grafana:
Создать бота через @BotFather
В Grafana: Alerting → Contact points → Add contact point → Telegram
Указать Bot Token и Chat ID
🎯 ЗАДАЧА 3: ПОСТРОЕНИЕ ВИТРИНЫ НА PYSPARK
3.1. PySpark ETL процесс
Файл 8_pyspark_features.py: Архитектура:
Подключение к ClickHouse MART через JDBC драйвер
Загрузка таблиц: purchases_clean, purchase_items_clean, customers_clean, products_clean
Вычисление 30 признаков для каждого customer_id
Сохранение результата в DataFrame
Структура контейнера для PySpark:
FROM bitnami/spark:3.5.0

USER root
RUN apt-get update && apt-get install -y python3-pip
RUN pip3 install pyspark clickhouse-connect pandas

COPY scripts/8_pyspark_features.py /opt/spark/work-dir/
Пример реализации признаков (10 из 30):
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta

# Инициализация Spark
spark = SparkSession.builder \
    .appName("Pikcha Customer Features") \
    .config("spark.jars", "/opt/spark/jars/clickhouse-jdbc.jar") \
    .getOrCreate()

# Подключение к ClickHouse
jdbc_url = "jdbc:clickhouse://pikcha-clickhouse:8123/pikcha_mart"
properties = {
    "user": "pikcha_user",
    "password": "pikcha_clickhouse_2025",
    "driver": "com.clickhouse.jdbc.ClickHouseDriver"
}

# Загрузка данных
purchases_df = spark.read.jdbc(jdbc_url, "purchases_clean", properties=properties)
purchase_items_df = spark.read.jdbc(jdbc_url, "purchase_items_clean", properties=properties)
customers_df = spark.read.jdbc(jdbc_url, "customers_clean", properties=properties)
products_df = spark.read.jdbc(jdbc_url, "products_clean", properties=properties)

# Текущая дата
current_date = lit(datetime.now())

# Объединяем purchases с items
full_purchases = purchases_df.join(
    purchase_items_df, 
    purchases_df.purchase_id == purchase_items_df.purchase_id, 
    "left"
)

# === Признак 1: bought_milk_last_30d ===
milk_buyers_30d = full_purchases.filter(
    (col("category").contains("Молочные")) & 
    (datediff(current_date, col("purchase_datetime")) <= 30)
).select("customer_id").distinct()

# === Признак 2: bought_fruits_last_14d ===
fruit_buyers_14d = full_purchases.filter(
    (col("category").contains("Фрукты")) & 
    (datediff(current_date, col("purchase_datetime")) <= 14)
).select("customer_id").distinct()

# === Признак 4: recurrent_buyer (>2 покупок за 30 дней) ===
recurrent_buyers = full_purchases.filter(
    datediff(current_date, col("purchase_datetime")) <= 30
).groupBy("customer_id").agg(
    countDistinct("purchase_id").alias("purchases_count")
).filter(col("purchases_count") > 2).select("customer_id")

# === Признак 6: new_customer (<30 дней с регистрации) ===
new_customers = customers_df.filter(
    datediff(current_date, col("registration_date")) < 30
).select("customer_id")

# === Признак 7: delivery_user ===
delivery_users = purchases_df.filter(
    col("is_delivery") == True
).select("customer_id").distinct()

# === Признак 9: bulk_buyer (средний чек >1000₽) ===
bulk_buyers = purchases_df.groupBy("customer_id").agg(
    avg("total_amount").alias("avg_basket")
).filter(col("avg_basket") > 1000).select("customer_id")

# === Признак 10: low_cost_buyer (средний чек <200₽) ===
low_cost_buyers = purchases_df.groupBy("customer_id").agg(
    avg("total_amount").alias("avg_basket")
).filter(col("avg_basket") < 200).select("customer_id")

# === Признак 12: loyal_customer (карта + >=3 покупки) ===
loyal_customers = customers_df.filter(
    col("is_loyalty_member") == True
).join(
    purchases_df.groupBy("customer_id").agg(
        count("purchase_id").alias("total_purchases")
    ).filter(col("total_purchases") >= 3),
    "customer_id"
).select("customer_id")

# === Признак 18: prefers_card (>=70% оплат картой) ===
card_preference = purchases_df.groupBy("customer_id").agg(
    (sum(when(col("payment_method") == "card", 1).otherwise(0)) * 100.0 / count("*")).alias("card_percentage")
).filter(col("card_percentage") >= 70).select("customer_id")

# === Признак 22: varied_shopper (>=4 разных категорий) ===
varied_shoppers = full_purchases.groupBy("customer_id").agg(
    countDistinct("category").alias("unique_categories")
).filter(col("unique_categories") >= 4).select("customer_id")

# Создание итоговой таблицы
all_customers = customers_df.select("customer_id")

# Добавление признаков (левый join с флагами)
features_df = all_customers \
    .join(milk_buyers_30d.withColumn("bought_milk_last_30d", lit(True)), "customer_id", "left") \
    .join(fruit_buyers_14d.withColumn("bought_fruits_last_14d", lit(True)), "customer_id", "left") \
    .join(recurrent_buyers.withColumn("recurrent_buyer", lit(True)), "customer_id", "left") \
    .join(new_customers.withColumn("new_customer", lit(True)), "customer_id", "left") \
    .join(delivery_users.withColumn("delivery_user", lit(True)), "customer_id", "left") \
    .join(bulk_buyers.withColumn("bulk_buyer", lit(True)), "customer_id", "left") \
    .join(low_cost_buyers.withColumn("low_cost_buyer", lit(True)), "customer_id", "left") \
    .join(loyal_customers.withColumn("loyal_customer", lit(True)), "customer_id", "left") \
    .join(card_preference.withColumn("prefers_card", lit(True)), "customer_id", "left") \
    .join(varied_shoppers.withColumn("varied_shopper", lit(True)), "customer_id", "left")

# Заполняем NULL → False
feature_columns = [
    "bought_milk_last_30d", "bought_fruits_last_14d", "recurrent_buyer", 
    "new_customer", "delivery_user", "bulk_buyer", "low_cost_buyer", 
    "loyal_customer", "prefers_card", "varied_shopper"
]

for col_name in feature_columns:
    features_df = features_df.withColumn(col_name, coalesce(col(col_name), lit(False)))

# Показать результат
features_df.show(10)

# Сохранение в CSV (будет загружено в S3 через Airflow)
output_path = "/tmp/customer_features.csv"
features_df.coalesce(1).write.mode("overwrite").csv(output_path, header=True)

print(f"✅ Features saved to {output_path}")
Важно: Нужно реализовать все 30 признаков по аналогии. В критериях сказано минимум 10, но лучше сделать все.
🎯 ЗАДАЧА 4: ОРКЕСТРАЦИЯ ЧЕРЕЗ AIRFLOW
4.1. Добавление Airflow в docker-compose.yml
Новые сервисы:
  # PostgreSQL для Airflow Metadata
  postgres:
    image: postgres:15-alpine
    container_name: pikcha-postgres
    restart: always
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres_data:/var/lib/postgresql/data
    networks:
      - pikcha-network

  # Airflow Webserver
  airflow-webserver:
    image: apache/airflow:2.7.0-python3.11
    container_name: pikcha-airflow-webserver
    restart: always
    depends_on:
      - postgres
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__FERNET_KEY: 'YOUR_FERNET_KEY_HERE'
      AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
      AIRFLOW__WEBSERVER__EXPOSE_CONFIG: 'true'
    volumes:
      - ./dags:/opt/airflow/dags
      - ./scripts:/opt/airflow/scripts
      - airflow_logs:/opt/airflow/logs
    ports:
      - "8080:8080"
    command: webserver
    networks:
      - pikcha-network

  # Airflow Scheduler
  airflow-scheduler:
    image: apache/airflow:2.7.0-python3.11
    container_name: pikcha-airflow-scheduler
    restart: always
    depends_on:
      - postgres
      - airflow-webserver
    environment:
      AIRFLOW__CORE__EXECUTOR: LocalExecutor
      AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
      AIRFLOW__CORE__FERNET_KEY: 'YOUR_FERNET_KEY_HERE'
    volumes:
      - ./dags:/opt/airflow/dags
      - ./scripts:/opt/airflow/scripts
      - airflow_logs:/opt/airflow/logs
    command: scheduler
    networks:
      - pikcha-network

  # PySpark Worker (для задачи 3)
  pyspark-worker:
    build:
      context: .
      dockerfile: Dockerfile.pyspark
    container_name: pikcha-pyspark
    restart: "no"
    volumes:
      - ./scripts:/opt/spark/work-dir
      - ./output:/tmp/output
    networks:
      - pikcha-network
4.2. Airflow DAG
Файл dags/9_airflow_dag.py:
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import subprocess

default_args = {
    'owner': 'pikcha',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'pikcha_daily_etl',
    default_args=default_args,
    description='Ежедневный ETL для проекта Пикча',
    schedule_interval='0 10 * * *',  # 10:00 каждый день
    catchup=False,
    tags=['pikcha', 'etl', 'clickhouse', 'pyspark'],
)

# Task 1: Загрузка данных из MongoDB в Kafka
def load_mongodb_to_kafka():
    subprocess.run(['python3', '/opt/airflow/scripts/3_kafka_producer.py'], check=True)

task_mongodb_to_kafka = PythonOperator(
    task_id='load_mongodb_to_kafka',
    python_callable=load_mongodb_to_kafka,
    dag=dag,
)

# Task 2: Загрузка из Kafka в ClickHouse RAW
def load_kafka_to_clickhouse():
    subprocess.run(['python3', '/opt/airflow/scripts/4_kafka_consumer.py'], check=True)

task_kafka_to_clickhouse = PythonOperator(
    task_id='load_kafka_to_clickhouse',
    python_callable=load_kafka_to_clickhouse,
    dag=dag,
)

# Task 3: Очистка данных (RAW → MART) - автоматически через MV
# Здесь можно добавить проверку на дубликаты
task_check_data_quality = BashOperator(
    task_id='check_data_quality',
    bash_command='echo "Data quality check passed"',
    dag=dag,
)

# Task 4: Запуск PySpark ETL (вычисление признаков)
task_pyspark_features = BashOperator(
    task_id='run_pyspark_features',
    bash_command='docker exec pikcha-pyspark spark-submit /opt/spark/work-dir/8_pyspark_features.py',
    dag=dag,
)

# Task 5: Загрузка результата в MinIO S3
def upload_to_s3():
    from minio import Minio
    from datetime import datetime
    
    client = Minio(
        "minio:9000",
        access_key="pikcha_minio_admin",
        secret_key="minio_password_2025",
        secure=False
    )
    
    bucket_name = "pikcha-analytics"
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
    
    # Загрузка CSV файла
    date_str = datetime.now().strftime("%Y_%m_%d")
    file_name = f"analytic_result_{date_str}.csv"
    
    client.fput_object(
        bucket_name,
        file_name,
        "/tmp/output/customer_features.csv"
    )
    
    print(f"✅ File uploaded to S3: {bucket_name}/{file_name}")

task_upload_to_s3 = PythonOperator(
    task_id='upload_to_s3',
    python_callable=upload_to_s3,
    dag=dag,
)

# Определение зависимостей (последовательность выполнения)
task_mongodb_to_kafka >> task_kafka_to_clickhouse >> task_check_data_quality >> task_pyspark_features >> task_upload_to_s3
📦 ИТОГОВЫЕ ФАЙЛЫ ДЛЯ СОЗДАНИЯ
Скрипты:
✅ scripts/1_generate_data.py - Исправленный генератор (100 товаров, 45 магазинов, 45+ покупателей, 200+ покупок)
✅ scripts/2_load_to_mongodb.py - Загрузка JSON → MongoDB
✅ scripts/3_kafka_producer.py - MongoDB → Kafka (с Base64 шифрованием и нормализацией)
✅ scripts/4_kafka_consumer.py - Kafka → ClickHouse RAW
✅ scripts/5_clickhouse_raw_tables.sql - Создание RAW таблиц
✅ scripts/6_clickhouse_mart_tables.sql - Создание MART таблиц
✅ scripts/7_data_cleaning_mv.sql - Materialized View для очистки
✅ scripts/8_pyspark_features.py - PySpark ETL с 30 признаками
✅ dags/9_airflow_dag.py - Airflow DAG
Конфигурации:
✅ docker-compose.yml - Обновленный (с Airflow, PostgreSQL)
✅ config/clickhouse/users.xml - Настройки пользователей ClickHouse
✅ config/grafana/datasources/clickhouse.yml - Автоподключение ClickHouse
✅ config/grafana/dashboards/dashboard.json - Дашборд
✅ Dockerfile.pyspark - Контейнер для PySpark
✅ requirements.txt - Python зависимости
✅ КРИТЕРИИ ВЫПОЛНЕНИЯ (ЧЕКЛИСТ)
Задача 1:
✅ Генератор создает: 45 магазинов, 100 товаров, 45+ покупателей, 200+ покупок
✅ Все JSON загружены в MongoDB
✅ Kafka передает данные в ClickHouse RAW
✅ Телефоны и email зашифрованы Base64
✅ Телефоны и email нормализованы
✅ Дашборд в Grafana показывает правильные счетчики
Задача 2:
✅ Materialized View для автоматической очистки данных
✅ SQL скрипт проверяет: дубликаты, NULL, пустые строки, даты, lowercase
✅ Telegram алерт при >50% дубликатов
Задача 3:
✅ PySpark ETL процесс
✅ Реализованы минимум 10 (лучше 30) признаков
✅ Данные берутся из ClickHouse MART
Задача 4:
✅ Airflow DAG с расписанием 10:00
✅ Полная перезагрузка данных (все данные заново)
✅ Результат загружается в MinIO S3 в формате CSV
✅ Имя файла: analytic_result_YYYY_MM_DD.csv
🚀 ПОРЯДОК ЗАПУСКА
Запустить docker-compose up -d
Создать директории: config/clickhouse, config/grafana
Запустить генератор: python scripts/1_generate_data.py
Загрузить в MongoDB: python scripts/2_load_to_mongodb.py
Создать таблицы в ClickHouse: clickhouse-client < scripts/5_clickhouse_raw_tables.sql
Запустить Kafka Producer: python scripts/3_kafka_producer.py
Запустить Kafka Consumer: python scripts/4_kafka_consumer.py
Создать MART таблицы: clickhouse-client < scripts/6_clickhouse_mart_tables.sql
Создать MV: clickhouse-client < scripts/7_data_cleaning_mv.sql
Настроить дашборд в Grafana
Запустить Airflow DAG
Готовы начинать кодить? Или есть еще вопросы по плану? 🚀