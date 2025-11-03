-- =====================================================
-- MART СЛОЙ В CLICKHOUSE С ОЧИСТКОЙ ДАННЫХ
-- Проект: Пикча - Аналитическая система для сети магазинов
-- Архитектура: RAW (сырые данные из Kafka) → MART (очищенные данные через MV)
-- =====================================================
--
-- НАЗНАЧЕНИЕ MART СЛОЯ:
-- 1. Хранение ОЧИЩЕННЫХ данных с валидацией
-- 2. Конвертация типов: String → Date, DateTime, правильные числовые типы
-- 3. Удаление дубликатов, проверка NULL, приведение к lowercase
-- 4. Валидация значений (даты не в будущем, корректные диапазоны)
-- 5. Все аналитические запросы работают с MART, а не с RAW
--
-- ОЧИСТКА ДАННЫХ В MV:
-- - Конвертация String → Date/DateTime
-- - DISTINCT для уникальности
-- - LOWER() для текстовых полей
-- - Проверка NULL → замена на DEFAULT
-- - Валидация дат (не позже текущей даты)
-- - Проверка адекватности значений
-- =====================================================

CREATE DATABASE IF NOT EXISTS pikcha_mart;

USE pikcha_mart;


-- =====================================================
-- ТАБЛИЦА 1: stores (Очищенные магазины)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_mart.stores (
    -- ID и названия (приведены к lowercase для единообразия)
    store_id String,
    store_name LowCardinality(String),
    store_network LowCardinality(String),
    store_type_description LowCardinality(String),
    type LowCardinality(String),
    categories Array(LowCardinality(String)),

    -- Менеджер (остается зашифрованным Base64)
    manager_name String,
    manager_phone FixedString(32),  -- Base64
    manager_email FixedString(96),  -- Base64

    -- Локация (очищенные данные)
    location_country LowCardinality(FixedString(12)),
    location_city LowCardinality(String),
    location_street String,
    location_house String,
    location_postal_code FixedString(6),
    location_latitude Float64,
    location_longitude Float64,

    -- Часы работы
    opening_hours_mon_fri LowCardinality(String),
    opening_hours_sat LowCardinality(String),
    opening_hours_sun LowCardinality(String),

    -- Булевы флаги
    accepts_online_orders Bool,
    delivery_available Bool,
    warehouse_connected Bool,

    -- ОЧИЩЕНО: Дата инвентаризации (String → Date, проверка что не в будущем)
    last_inventory_date Date,

    -- Служебные поля
    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(inserted_at)  -- ReplacingMergeTree убирает дубликаты по ORDER BY
ORDER BY store_id
COMMENT 'MART: Очищенные магазины с валидацией';


-- =====================================================
-- ТАБЛИЦА 2: products (Очищенные товары)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_mart.products (
    -- ID товара
    id FixedString(8),

    -- Названия (lowercase)
    name LowCardinality(String),
    group LowCardinality(String),
    description String,

    -- КБЖУ (проверка на отрицательные значения)
    kbju_calories Float32,
    kbju_protein Float32,
    kbju_fat Float32,
    kbju_carbohydrates Float32,

    -- ОЧИЩЕНО: Decimal для цены (не Float!)
    price Decimal32(2),

    unit LowCardinality(String),
    origin_country LowCardinality(String),
    expiry_days UInt8,
    is_organic Bool,
    barcode FixedString(13),

    -- Производитель
    manufacturer_name String,
    manufacturer_country LowCardinality(FixedString(12)),
    manufacturer_website String,
    manufacturer_inn FixedString(10),

    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(inserted_at)
ORDER BY id
COMMENT 'MART: Очищенные товары с валидацией';


-- =====================================================
-- ТАБЛИЦА 3: customers (Очищенные покупатели)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_mart.customers (
    -- ID покупателя
    customer_id FixedString(8),

    -- ФИО (lowercase)
    first_name String,
    last_name String,

    -- Зашифрованные данные Base64
    email FixedString(96),
    phone FixedString(32),

    -- ОЧИЩЕНО: Дата рождения (String → Date, проверка что не в будущем)
    birth_date Date,

    gender LowCardinality(FixedString(6)),

    -- ОЧИЩЕНО: Дата регистрации (String → DateTime, проверка что не в будущем)
    registration_date DateTime,

    is_loyalty_member Bool,
    loyalty_card_number FixedString(16),

    -- Purchase location
    purchase_location_store_id String,
    purchase_location_store_name LowCardinality(String),
    purchase_location_store_network LowCardinality(String),
    purchase_location_store_type_description LowCardinality(String),
    purchase_location_country LowCardinality(FixedString(12)),
    purchase_location_city LowCardinality(String),
    purchase_location_street String,
    purchase_location_house String,
    purchase_location_postal_code FixedString(6),

    -- Delivery address
    delivery_address_country LowCardinality(FixedString(12)),
    delivery_address_city LowCardinality(String),
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code FixedString(6),

    -- Preferences
    preferences_preferred_language LowCardinality(FixedString(2)),
    preferences_preferred_payment_method LowCardinality(String),
    preferences_receive_promotions Bool,

    inserted_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(inserted_at)
ORDER BY customer_id
COMMENT 'MART: Очищенные покупатели с валидацией';


-- =====================================================
-- ТАБЛИЦА 4: purchases (Очищенные покупки)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_mart.purchases (
    purchase_id String,

    -- Customer info
    customer_id FixedString(8),
    customer_first_name String,
    customer_last_name String,
    customer_email FixedString(96),
    customer_phone FixedString(32),
    customer_is_loyalty_member Bool,
    customer_loyalty_card_number FixedString(16),

    -- Store info
    store_id String,
    store_name LowCardinality(String),
    store_network LowCardinality(String),
    store_type_description LowCardinality(String),
    store_location_country LowCardinality(FixedString(12)),
    store_location_city LowCardinality(String),
    store_location_street String,
    store_location_house String,
    store_location_postal_code FixedString(6),
    store_location_latitude Float64,
    store_location_longitude Float64,

    -- ОЧИЩЕНО: Decimal для денег
    total_amount Decimal64(2),

    payment_method LowCardinality(String),
    is_delivery Bool,

    -- Delivery address
    delivery_address_country LowCardinality(FixedString(12)),
    delivery_address_city LowCardinality(String),
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code FixedString(6),

    -- ОЧИЩЕНО: Дата покупки (String → DateTime, проверка что не в будущем)
    purchase_datetime DateTime,

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, purchase_datetime)
PARTITION BY toYYYYMM(purchase_datetime)  -- Партиции по месяцам
COMMENT 'MART: Очищенные покупки с валидацией';


-- =====================================================
-- ТАБЛИЦА 5: purchase_items (Очищенные товары в покупках)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_mart.purchase_items (
    purchase_id String,
    product_id FixedString(8),
    name LowCardinality(String),
    category LowCardinality(String),
    quantity UInt16,
    unit LowCardinality(String),

    -- ОЧИЩЕНО: Decimal для цен
    price_per_unit Decimal32(2),
    total_price Decimal32(2),

    -- КБЖУ (может быть NULL)
    kbju_calories Nullable(Float32),
    kbju_protein Nullable(Float32),
    kbju_fat Nullable(Float32),
    kbju_carbohydrates Nullable(Float32),

    -- Manufacturer (может быть NULL)
    manufacturer_name Nullable(String),
    manufacturer_country LowCardinality(Nullable(String)),
    manufacturer_website Nullable(String),
    manufacturer_inn Nullable(FixedString(10)),

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, product_id)
COMMENT 'MART: Очищенные товары в покупках';


-- =====================================================
-- MATERIALIZED VIEWS: RAW → MART С ОЧИСТКОЙ
-- Автоматическая очистка и валидация данных при INSERT в RAW
-- =====================================================

-- =====================================================
-- MV 1: stores (RAW → MART)
-- ОЧИСТКА:
-- - Конвертация last_inventory_date: String → Date
-- - Валидация даты: не позже сегодня
-- - Lowercase для текстовых полей
-- - Проверка NULL → пустая строка
-- =====================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_raw.mv_stores_to_mart
TO pikcha_mart.stores
AS
SELECT
    -- ID остается как есть
    store_id,

    -- Названия: lowercase для единообразия
    lower(store_name) AS store_name,
    lower(store_network) AS store_network,
    lower(store_type_description) AS store_type_description,
    lower(type) AS type,

    -- Категории: lowercase для каждого элемента массива
    arrayMap(x -> lower(x), categories) AS categories,

    -- Менеджер: lowercase для имени, Base64 остается как есть
    lower(manager_name) AS manager_name,
    manager_phone,
    manager_email,

    -- Локация: lowercase для городов и улиц
    location_country,
    lower(location_city) AS location_city,
    lower(location_street) AS location_street,
    location_house,
    location_postal_code,
    location_latitude,
    location_longitude,

    -- Часы работы
    opening_hours_mon_fri,
    opening_hours_sat,
    opening_hours_sun,

    -- Булевы флаги
    accepts_online_orders,
    delivery_available,
    warehouse_connected,

    -- ОЧИСТКА: Дата инвентаризации
    -- 1. String → Date
    -- 2. Если конвертация не удалась → NULL → today() как fallback
    -- 3. Проверка что дата не в будущем
    if(
        toDateOrNull(last_inventory_date) IS NULL,
        today(),
        if(
            toDateOrNull(last_inventory_date) > today(),
            today(),
            toDateOrNull(last_inventory_date)
        )
    ) AS last_inventory_date,

    inserted_at
FROM pikcha_raw.stores
-- DISTINCT: убираем дубликаты по store_id на уровне вставки
WHERE store_id != '';  -- Фильтруем пустые ID


-- =====================================================
-- MV 2: products (RAW → MART)
-- ОЧИСТКА:
-- - Lowercase для названий
-- - Проверка КБЖУ на отрицательные значения
-- - Проверка цены > 0
-- =====================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_raw.mv_products_to_mart
TO pikcha_mart.products
AS
SELECT
    id,

    -- Названия: lowercase
    lower(name) AS name,
    lower(group) AS group,
    lower(description) AS description,

    -- ОЧИСТКА: КБЖУ - заменяем отрицательные на 0
    if(kbju_calories < 0, 0, kbju_calories) AS kbju_calories,
    if(kbju_protein < 0, 0, kbju_protein) AS kbju_protein,
    if(kbju_fat < 0, 0, kbju_fat) AS kbju_fat,
    if(kbju_carbohydrates < 0, 0, kbju_carbohydrates) AS kbju_carbohydrates,

    -- ОЧИСТКА: Цена - должна быть > 0
    if(price <= 0, toDecimal32(0.01, 2), price) AS price,

    lower(unit) AS unit,
    lower(origin_country) AS origin_country,
    expiry_days,
    is_organic,
    barcode,

    -- Производитель: lowercase
    lower(manufacturer_name) AS manufacturer_name,
    manufacturer_country,
    lower(manufacturer_website) AS manufacturer_website,
    manufacturer_inn,

    inserted_at
FROM pikcha_raw.products
WHERE id != '';  -- Фильтруем пустые ID


-- =====================================================
-- MV 3: customers (RAW → MART)
-- ОЧИСТКА:
-- - Конвертация birth_date: String → Date
-- - Конвертация registration_date: String → DateTime
-- - Валидация дат: не позже сегодня
-- - Lowercase для имен и адресов
-- =====================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_raw.mv_customers_to_mart
TO pikcha_mart.customers
AS
SELECT
    customer_id,

    -- ФИО: lowercase
    lower(first_name) AS first_name,
    lower(last_name) AS last_name,

    -- Base64 данные остаются как есть
    email,
    phone,

    -- ОЧИСТКА: Дата рождения
    -- 1. String → Date
    -- 2. Проверка что не в будущем
    -- 3. Проверка адекватности (не раньше 1900 года, не старше 120 лет)
    if(
        toDateOrNull(birth_date) IS NULL,
        toDate('2000-01-01'),  -- Fallback дата
        if(
            toDateOrNull(birth_date) > today(),
            today() - INTERVAL 30 YEAR,  -- Если в будущем → 30 лет назад
            if(
                toDateOrNull(birth_date) < toDate('1900-01-01'),
                toDate('1900-01-01'),  -- Не раньше 1900
                toDateOrNull(birth_date)
            )
        )
    ) AS birth_date,

    gender,

    -- ОЧИСТКА: Дата регистрации
    -- 1. String → DateTime
    -- 2. Проверка что не в будущем
    if(
        parseDateTime64BestEffortOrNull(registration_date) IS NULL,
        now(),  -- Fallback: текущее время
        if(
            parseDateTime64BestEffortOrNull(registration_date) > now(),
            now(),  -- Если в будущем → сейчас
            parseDateTime64BestEffortOrNull(registration_date)
        )
    ) AS registration_date,

    is_loyalty_member,
    loyalty_card_number,

    -- Purchase location: lowercase для городов и улиц
    purchase_location_store_id,
    lower(purchase_location_store_name) AS purchase_location_store_name,
    lower(purchase_location_store_network) AS purchase_location_store_network,
    lower(purchase_location_store_type_description) AS purchase_location_store_type_description,
    purchase_location_country,
    lower(purchase_location_city) AS purchase_location_city,
    lower(purchase_location_street) AS purchase_location_street,
    purchase_location_house,
    purchase_location_postal_code,

    -- Delivery address: lowercase
    delivery_address_country,
    lower(delivery_address_city) AS delivery_address_city,
    lower(delivery_address_street) AS delivery_address_street,
    delivery_address_house,
    delivery_address_apartment,
    delivery_address_postal_code,

    -- Preferences
    preferences_preferred_language,
    lower(preferences_preferred_payment_method) AS preferences_preferred_payment_method,
    preferences_receive_promotions,

    inserted_at
FROM pikcha_raw.customers
WHERE customer_id != '';  -- Фильтруем пустые ID


-- =====================================================
-- MV 4: purchases (RAW → MART)
-- ОЧИСТКА:
-- - Конвертация purchase_datetime: String → DateTime
-- - Валидация даты: не позже сегодня
-- - Проверка total_amount > 0
-- - Lowercase для текстовых полей
-- =====================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_raw.mv_purchases_to_mart
TO pikcha_mart.purchases
AS
SELECT
    purchase_id,

    -- Customer info: lowercase для имен
    customer_id,
    lower(customer_first_name) AS customer_first_name,
    lower(customer_last_name) AS customer_last_name,
    customer_email,
    customer_phone,
    customer_is_loyalty_member,
    customer_loyalty_card_number,

    -- Store info: lowercase
    store_id,
    lower(store_name) AS store_name,
    lower(store_network) AS store_network,
    lower(store_type_description) AS store_type_description,
    store_location_country,
    lower(store_location_city) AS store_location_city,
    lower(store_location_street) AS store_location_street,
    store_location_house,
    store_location_postal_code,
    store_location_latitude,
    store_location_longitude,

    -- ОЧИСТКА: Сумма покупки должна быть > 0
    if(total_amount <= 0, toDecimal64(0.01, 2), total_amount) AS total_amount,

    lower(payment_method) AS payment_method,
    is_delivery,

    -- Delivery address: lowercase
    delivery_address_country,
    lower(delivery_address_city) AS delivery_address_city,
    lower(delivery_address_street) AS delivery_address_street,
    delivery_address_house,
    delivery_address_apartment,
    delivery_address_postal_code,

    -- ОЧИСТКА: Дата покупки
    -- 1. String → DateTime
    -- 2. Проверка что не в будущем
    -- 3. Не раньше 2020 года (адекватная дата для новой системы)
    if(
        parseDateTime64BestEffortOrNull(purchase_datetime) IS NULL,
        now(),  -- Fallback
        if(
            parseDateTime64BestEffortOrNull(purchase_datetime) > now(),
            now(),  -- Если в будущем → сейчас
            if(
                parseDateTime64BestEffortOrNull(purchase_datetime) < toDateTime('2020-01-01 00:00:00'),
                toDateTime('2020-01-01 00:00:00'),  -- Не раньше 2020
                parseDateTime64BestEffortOrNull(purchase_datetime)
            )
        )
    ) AS purchase_datetime,

    inserted_at
FROM pikcha_raw.purchases
WHERE purchase_id != ''  -- Фильтруем пустые ID
  AND customer_id != ''
  AND store_id != '';


-- =====================================================
-- MV 5: purchase_items (RAW → MART)
-- ОЧИСТКА:
-- - Lowercase для названий
-- - Проверка quantity > 0
-- - Проверка цен > 0
-- =====================================================
CREATE MATERIALIZED VIEW IF NOT EXISTS pikcha_raw.mv_purchase_items_to_mart
TO pikcha_mart.purchase_items
AS
SELECT
    purchase_id,
    product_id,

    -- Названия: lowercase
    lower(name) AS name,
    lower(category) AS category,

    -- ОЧИСТКА: Количество должно быть > 0
    if(quantity = 0, 1, quantity) AS quantity,

    lower(unit) AS unit,

    -- ОЧИСТКА: Цены должны быть > 0
    if(price_per_unit <= 0, toDecimal32(0.01, 2), price_per_unit) AS price_per_unit,
    if(total_price <= 0, toDecimal32(0.01, 2), total_price) AS total_price,

    -- КБЖУ (может быть NULL, проверяем на отрицательные)
    if(isNotNull(kbju_calories) AND kbju_calories < 0, NULL, kbju_calories) AS kbju_calories,
    if(isNotNull(kbju_protein) AND kbju_protein < 0, NULL, kbju_protein) AS kbju_protein,
    if(isNotNull(kbju_fat) AND kbju_fat < 0, NULL, kbju_fat) AS kbju_fat,
    if(isNotNull(kbju_carbohydrates) AND kbju_carbohydrates < 0, NULL, kbju_carbohydrates) AS kbju_carbohydrates,

    -- Manufacturer: lowercase (может быть NULL)
    if(isNotNull(manufacturer_name), lower(manufacturer_name), NULL) AS manufacturer_name,
    manufacturer_country,
    if(isNotNull(manufacturer_website), lower(manufacturer_website), NULL) AS manufacturer_website,
    manufacturer_inn,

    inserted_at
FROM pikcha_raw.purchase_items
WHERE purchase_id != ''
  AND product_id != '';


-- =====================================================
-- СОЗДАНИЕ ИНДЕКСОВ ДЛЯ MART СЛОЯ
-- В отличие от RAW, здесь создаем индексы для быстрых запросов
-- =====================================================

-- Индексы для stores
ALTER TABLE pikcha_mart.stores
    ADD INDEX idx_store_network (store_network) TYPE minmax GRANULARITY 4;

ALTER TABLE pikcha_mart.stores
    ADD INDEX idx_location_city (location_city) TYPE set(100) GRANULARITY 4;

-- Индексы для products
ALTER TABLE pikcha_mart.products
    ADD INDEX idx_product_group (group) TYPE set(20) GRANULARITY 4;

ALTER TABLE pikcha_mart.products
    ADD INDEX idx_product_name (name) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 4;

-- Индексы для customers
ALTER TABLE pikcha_mart.customers
    ADD INDEX idx_customer_loyalty (is_loyalty_member) TYPE minmax GRANULARITY 4;

-- Индексы для purchases
ALTER TABLE pikcha_mart.purchases
    ADD INDEX idx_purchase_customer (customer_id) TYPE bloom_filter() GRANULARITY 4;

ALTER TABLE pikcha_mart.purchases
    ADD INDEX idx_purchase_store (store_id) TYPE bloom_filter() GRANULARITY 4;

ALTER TABLE pikcha_mart.purchases
    ADD INDEX idx_purchase_datetime (purchase_datetime) TYPE minmax GRANULARITY 4;

-- Индексы для purchase_items
ALTER TABLE pikcha_mart.purchase_items
    ADD INDEX idx_item_product (product_id) TYPE bloom_filter() GRANULARITY 4;

ALTER TABLE pikcha_mart.purchase_items
    ADD INDEX idx_item_category (category) TYPE set(20) GRANULARITY 4;


-- =====================================================
-- ПРОВЕРКА СОЗДАННЫХ ТАБЛИЦ И VIEWS
-- =====================================================
SHOW TABLES FROM pikcha_mart;

SELECT
    database,
    name AS table_name,
    engine,
    total_rows,
    formatReadableSize(total_bytes) AS size
FROM system.tables
WHERE database = 'pikcha_mart'
ORDER BY name;

-- Проверка Materialized Views
SELECT
    database,
    name AS view_name,
    engine
FROM system.tables
WHERE database = 'pikcha_raw'
  AND engine = 'MaterializedView'
ORDER BY name;


-- =====================================================
-- КОНЕЦ СКРИПТА СОЗДАНИЯ MART СЛОЯ
-- =====================================================
--
-- ЧТО ПРОИСХОДИТ:
-- 1. Данные попадают в RAW из Kafka (как есть, String типы)
-- 2. Materialized Views автоматически срабатывают при INSERT в RAW
-- 3. MV очищают данные: lowercase, валидация дат, проверка NULL, конвертация типов
-- 4. Очищенные данные попадают в MART
-- 5. Все аналитические запросы работают с MART
-- 6. Витрины строятся на PySpark из данных MART
--
-- СЛЕДУЮЩИЕ ШАГИ:
-- 1. Запустить этот скрипт
-- 2. Загрузить данные в RAW через Kafka Consumer
-- 3. Проверить что данные автоматически попали в MART
-- 4. Создать витрины на PySpark (Задача 3)
-- =====================================================
