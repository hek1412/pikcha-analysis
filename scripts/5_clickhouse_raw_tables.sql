-- =====================================================
-- СОЗДАНИЕ RAW СЛОЯ В CLICKHOUSE
-- Проект: Пикча - Аналитическая система для сети магазинов
-- =====================================================

-- Создание баз данных
CREATE DATABASE IF NOT EXISTS pikcha_raw;
CREATE DATABASE IF NOT EXISTS pikcha_mart;

USE pikcha_raw;

-- =====================================================
-- ТАБЛИЦА: stores (Магазины)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.stores (
    store_id String,
    store_name String,
    store_network String,
    store_type_description String,
    type String,
    categories Array(String),

    -- Manager (вложенный объект → разворачиваем)
    manager_name String,
    manager_phone String,  -- будет зашифрован Base64 в Kafka Producer
    manager_email String,  -- будет зашифрован Base64 в Kafka Producer

    -- Location (вложенный объект → разворачиваем)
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
ORDER BY store_id
COMMENT 'RAW таблица магазинов из NoSQL хранилища заказчика';


-- =====================================================
-- ТАБЛИЦА: products (Товары)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.products (
    id String,
    name String,
    group String,
    description String,

    -- KBJU (вложенный объект → разворачиваем)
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

    -- Manufacturer (вложенный объект → разворачиваем)
    manufacturer_name String,
    manufacturer_country String,
    manufacturer_website String,
    manufacturer_inn String,

    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY id
COMMENT 'RAW таблица товаров из NoSQL хранилища заказчика';


-- =====================================================
-- ТАБЛИЦА: customers (Покупатели)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.customers (
    customer_id String,
    first_name String,
    last_name String,
    email String,  -- будет зашифрован Base64
    phone String,  -- будет зашифрован Base64
    birth_date Date,
    gender String,
    registration_date DateTime,
    is_loyalty_member Bool,
    loyalty_card_number String,

    -- Purchase location (вложенный объект)
    purchase_location_store_id String,
    purchase_location_store_name String,
    purchase_location_store_network String,
    purchase_location_store_type_description String,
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

    -- Preferences (вложенный объект)
    preferences_preferred_language String,
    preferences_preferred_payment_method String,
    preferences_receive_promotions Bool,

    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY customer_id
COMMENT 'RAW таблица покупателей из NoSQL хранилища заказчика';


-- =====================================================
-- ТАБЛИЦА: purchases (Покупки) - основная информация
-- =====================================================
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
    store_location_country String,
    store_location_city String,
    store_location_street String,
    store_location_house String,
    store_location_postal_code String,
    store_location_latitude Float64,
    store_location_longitude Float64,

    -- Общая информация о покупке
    total_amount Float32,
    payment_method String,
    is_delivery Bool,

    -- Delivery address (если есть)
    delivery_address_country String,
    delivery_address_city String,
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code String,

    purchase_datetime DateTime,

    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, purchase_datetime)
PARTITION BY toYYYYMM(purchase_datetime)
COMMENT 'RAW таблица покупок (основная информация) из NoSQL хранилища заказчика';


-- =====================================================
-- ТАБЛИЦА: purchase_items (Товары в покупках)
-- Связующая таблица Many-to-Many между purchases и products
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.purchase_items (
    purchase_id String,
    product_id String,
    name String,
    category String,
    quantity Int32,
    unit String,
    price_per_unit Float32,
    total_price Float32,

    -- KBJU (опционально, может быть NULL)
    kbju_calories Nullable(Float32),
    kbju_protein Nullable(Float32),
    kbju_fat Nullable(Float32),
    kbju_carbohydrates Nullable(Float32),

    -- Manufacturer (опционально, может быть NULL)
    manufacturer_name Nullable(String),
    manufacturer_country Nullable(String),
    manufacturer_website Nullable(String),
    manufacturer_inn Nullable(String),

    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, product_id)
COMMENT 'RAW таблица товаров в покупках (items массив из purchases)';


-- =====================================================
-- СОЗДАНИЕ ИНДЕКСОВ ДЛЯ УСКОРЕНИЯ ЗАПРОСОВ
-- =====================================================

-- Индексы для stores
ALTER TABLE pikcha_raw.stores ADD INDEX idx_store_network (store_network) TYPE minmax GRANULARITY 4;
ALTER TABLE pikcha_raw.stores ADD INDEX idx_location_city (location_city) TYPE set(100) GRANULARITY 4;

-- Индексы для products
ALTER TABLE pikcha_raw.products ADD INDEX idx_product_group (group) TYPE set(20) GRANULARITY 4;
ALTER TABLE pikcha_raw.products ADD INDEX idx_product_name (name) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 4;

-- Индексы для customers
ALTER TABLE pikcha_raw.customers ADD INDEX idx_customer_loyalty (is_loyalty_member) TYPE minmax GRANULARITY 4;

-- Индексы для purchases
ALTER TABLE pikcha_raw.purchases ADD INDEX idx_purchase_customer (customer_id) TYPE bloom_filter() GRANULARITY 4;
ALTER TABLE pikcha_raw.purchases ADD INDEX idx_purchase_store (store_id) TYPE bloom_filter() GRANULARITY 4;
ALTER TABLE pikcha_raw.purchases ADD INDEX idx_purchase_datetime (purchase_datetime) TYPE minmax GRANULARITY 4;

-- Индексы для purchase_items
ALTER TABLE pikcha_raw.purchase_items ADD INDEX idx_item_product (product_id) TYPE bloom_filter() GRANULARITY 4;
ALTER TABLE pikcha_raw.purchase_items ADD INDEX idx_item_category (category) TYPE set(20) GRANULARITY 4;


-- =====================================================
-- ПРОВЕРКА СОЗДАННЫХ ТАБЛИЦ
-- =====================================================
SHOW TABLES FROM pikcha_raw;

SELECT
    database,
    name AS table_name,
    engine,
    total_rows,
    formatReadableSize(total_bytes) AS size
FROM system.tables
WHERE database = 'pikcha_raw'
ORDER BY name;
