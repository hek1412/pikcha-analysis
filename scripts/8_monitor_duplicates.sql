-- =====================================================
-- МОНИТОРИНГ ДУБЛИКАТОВ В RAW И MART СЛОЯХ
-- Проект: Пикча - Аналитическая система
-- =====================================================
--
-- НАЗНАЧЕНИЕ:
-- Отслеживание качества данных и выявление проблем с дубликатами
--
-- ВАЖНОСТЬ МОНИТОРИНГА ДУБЛИКАТОВ:
-- 1. ИНДИКАТОР ПРОБЛЕМ С KAFKA: Если >50% дубликатов в RAW - проблема на уровне Producer/Consumer
--    - Возможно Kafka Producer отправляет одни и те же данные несколько раз
--    - Возможно Consumer читает одно сообщение несколько раз
--    - Возможно проблема с offset commit в Kafka
--
-- 2. ПРОВЕРКА РАБОТЫ MV: Количество записей RAW должно примерно совпадать с MART
--    - Если в MART намного меньше записей - MV работают правильно (удаляют дубликаты)
--    - Если разница слишком большая (>80%) - возможно проблема с валидацией в MV
--
-- 3. КАЧЕСТВО ИСХОДНЫХ ДАННЫХ: Дубликаты указывают на проблемы генерации данных
--    - MongoDB может содержать дубликаты
--    - Генератор данных создает неуникальные ID
-- =====================================================


-- =====================================================
-- ПРОВЕРКА 1: Подсчет дубликатов в RAW слое
-- =====================================================
-- ЧТО ПРОВЕРЯЕМ: Сколько раз каждый ID встречается в RAW таблицах
-- АЛЕРТ: Если >50% записей - дубликаты, значит проблема в Kafka Producer/Consumer

-- Дубликаты магазинов в RAW
SELECT
    'stores_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT store_id) AS unique_records,
    count() - count(DISTINCT store_id) AS duplicate_records,
    round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.stores;

-- Дубликаты товаров в RAW
SELECT
    'products_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT id) AS unique_records,
    count() - count(DISTINCT id) AS duplicate_records,
    round((count() - count(DISTINCT id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.products;

-- Дубликаты покупателей в RAW
SELECT
    'customers_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT customer_id) AS unique_records,
    count() - count(DISTINCT customer_id) AS duplicate_records,
    round((count() - count(DISTINCT customer_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.customers;

-- Дубликаты покупок в RAW
SELECT
    'purchases_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT purchase_id) AS unique_records,
    count() - count(DISTINCT purchase_id) AS duplicate_records,
    round((count() - count(DISTINCT purchase_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.purchases;

-- Дубликаты товаров в покупках в RAW
SELECT
    'purchase_items_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT (purchase_id, product_id)) AS unique_records,
    count() - count(DISTINCT (purchase_id, product_id)) AS duplicate_records,
    round((count() - count(DISTINCT (purchase_id, product_id))) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.purchase_items;


-- =====================================================
-- ПРОВЕРКА 2: Сравнение RAW vs MART
-- =====================================================
-- ЧТО ПРОВЕРЯЕМ: Сколько записей потеряно при очистке
-- НОРМА: MART должен быть меньше RAW на количество дубликатов
-- АЛЕРТ: Если MART намного меньше RAW (>20% разница без дубликатов) - проблема с валидацией в MV

SELECT
    'stores' AS entity,
    (SELECT count() FROM pikcha_raw.stores) AS raw_count,
    (SELECT count() FROM pikcha_mart.stores) AS mart_count,
    (SELECT count() FROM pikcha_raw.stores) - (SELECT count() FROM pikcha_mart.stores) AS difference,
    round(((SELECT count() FROM pikcha_raw.stores) - (SELECT count() FROM pikcha_mart.stores)) * 100.0 / (SELECT count() FROM pikcha_raw.stores), 2) AS loss_percentage;

SELECT
    'products' AS entity,
    (SELECT count() FROM pikcha_raw.products) AS raw_count,
    (SELECT count() FROM pikcha_mart.products) AS mart_count,
    (SELECT count() FROM pikcha_raw.products) - (SELECT count() FROM pikcha_mart.products) AS difference,
    round(((SELECT count() FROM pikcha_raw.products) - (SELECT count() FROM pikcha_mart.products)) * 100.0 / (SELECT count() FROM pikcha_raw.products), 2) AS loss_percentage;

SELECT
    'customers' AS entity,
    (SELECT count() FROM pikcha_raw.customers) AS raw_count,
    (SELECT count() FROM pikcha_mart.customers) AS mart_count,
    (SELECT count() FROM pikcha_raw.customers) - (SELECT count() FROM pikcha_mart.customers) AS difference,
    round(((SELECT count() FROM pikcha_raw.customers) - (SELECT count() FROM pikcha_mart.customers)) * 100.0 / (SELECT count() FROM pikcha_raw.customers), 2) AS loss_percentage;

SELECT
    'purchases' AS entity,
    (SELECT count() FROM pikcha_raw.purchases) AS raw_count,
    (SELECT count() FROM pikcha_mart.purchases) AS mart_count,
    (SELECT count() FROM pikcha_raw.purchases) - (SELECT count() FROM pikcha_mart.purchases) AS difference,
    round(((SELECT count() FROM pikcha_raw.purchases) - (SELECT count() FROM pikcha_mart.purchases)) * 100.0 / (SELECT count() FROM pikcha_raw.purchases), 2) AS loss_percentage;

SELECT
    'purchase_items' AS entity,
    (SELECT count() FROM pikcha_raw.purchase_items) AS raw_count,
    (SELECT count() FROM pikcha_mart.purchase_items) AS mart_count,
    (SELECT count() FROM pikcha_raw.purchase_items) - (SELECT count() FROM pikcha_mart.purchase_items) AS difference,
    round(((SELECT count() FROM pikcha_raw.purchase_items) - (SELECT count() FROM pikcha_mart.purchase_items)) * 100.0 / (SELECT count() FROM pikcha_raw.purchase_items), 2) AS loss_percentage;


-- =====================================================
-- ПРОВЕРКА 3: ReplacingMergeTree эффективность
-- =====================================================
-- ЧТО ПРОВЕРЯЕМ: Работает ли ReplacingMergeTree в MART
-- ReplacingMergeTree НЕ удаляет дубликаты сразу, только при OPTIMIZE
-- Поэтому проверяем сколько дубликатов ждут удаления

-- Проверка дубликатов в MART stores (должно быть 0 после OPTIMIZE)
SELECT
    'stores_mart' AS table_name,
    count() AS total_records,
    count(DISTINCT store_id) AS unique_records,
    count() - count(DISTINCT store_id) AS duplicates_waiting_optimize,
    round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_mart.stores;

-- Проверка дубликатов в MART products
SELECT
    'products_mart' AS table_name,
    count() AS total_records,
    count(DISTINCT id) AS unique_records,
    count() - count(DISTINCT id) AS duplicates_waiting_optimize,
    round((count() - count(DISTINCT id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_mart.products;

-- Проверка дубликатов в MART customers
SELECT
    'customers_mart' AS table_name,
    count() AS total_records,
    count(DISTINCT customer_id) AS unique_records,
    count() - count(DISTINCT customer_id) AS duplicates_waiting_optimize,
    round((count() - count(DISTINCT customer_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_mart.customers;


-- =====================================================
-- ПРОВЕРКА 4: Временной анализ дубликатов
-- =====================================================
-- ЧТО ПРОВЕРЯЕМ: Когда появились дубликаты
-- ПОЛЕЗНО: Если дубликаты появились в определенное время - можно найти причину

-- Топ-10 магазинов с дубликатами и когда они появились
SELECT
    store_id,
    count() AS duplicate_count,
    min(inserted_at) AS first_insert,
    max(inserted_at) AS last_insert,
    dateDiff('second', min(inserted_at), max(inserted_at)) AS time_span_seconds
FROM pikcha_raw.stores
GROUP BY store_id
HAVING count() > 1
ORDER BY duplicate_count DESC
LIMIT 10;

-- Топ-10 покупателей с дубликатами
SELECT
    customer_id,
    count() AS duplicate_count,
    min(inserted_at) AS first_insert,
    max(inserted_at) AS last_insert,
    dateDiff('second', min(inserted_at), max(inserted_at)) AS time_span_seconds
FROM pikcha_raw.customers
GROUP BY customer_id
HAVING count() > 1
ORDER BY duplicate_count DESC
LIMIT 10;


-- =====================================================
-- ПРОВЕРКА 5: Анализ через system.parts (для ReplacingMergeTree)
-- =====================================================
-- ЧТО ПРОВЕРЯЕМ: Сколько parts содержат дубликаты
-- ReplacingMergeTree удаляет дубликаты при мерже parts
-- Если много маленьких parts - дубликаты еще не удалены

-- Анализ parts для stores_mart
SELECT
    database,
    table,
    count() AS parts_count,
    sum(rows) AS total_rows,
    formatReadableSize(sum(bytes_on_disk)) AS total_size,
    max(modification_time) AS last_modification
FROM system.parts
WHERE database = 'pikcha_mart'
  AND table = 'stores'
  AND active = 1
GROUP BY database, table;

-- Анализ parts для всех MART таблиц
SELECT
    table,
    count() AS parts_count,
    sum(rows) AS total_rows,
    formatReadableSize(sum(bytes_on_disk)) AS total_size
FROM system.parts
WHERE database = 'pikcha_mart'
  AND active = 1
GROUP BY table
ORDER BY table;


-- =====================================================
-- РУЧНАЯ ОПТИМИЗАЦИЯ: Принудительный мерж parts
-- =====================================================
-- КОГДА ЗАПУСКАТЬ: Если обнаружено много дубликатов в MART
-- ЧТО ДЕЛАЕТ: Объединяет parts и удаляет дубликаты в ReplacingMergeTree
-- ВНИМАНИЕ: Блокирует таблицу на время мержа

-- Оптимизация stores (удаление дубликатов)
-- OPTIMIZE TABLE pikcha_mart.stores FINAL;

-- Оптимизация products
-- OPTIMIZE TABLE pikcha_mart.products FINAL;

-- Оптимизация customers
-- OPTIMIZE TABLE pikcha_mart.customers FINAL;


-- =====================================================
-- ПРИМЕР: Создание алерта для Airflow/мониторинга
-- =====================================================
-- Этот запрос можно запускать в Airflow для проверки качества данных

SELECT
    table_name,
    duplicate_percentage,
    CASE
        WHEN duplicate_percentage > 50 THEN 'CRITICAL: >50% дубликатов - проверить Kafka Producer/Consumer'
        WHEN duplicate_percentage > 20 THEN 'WARNING: >20% дубликатов - возможна проблема'
        WHEN duplicate_percentage > 5 THEN 'INFO: >5% дубликатов - норма для повторной обработки'
        ELSE 'OK: Минимум дубликатов'
    END AS alert_level,
    CASE
        WHEN duplicate_percentage > 50 THEN 'Проверить offset commit в Kafka Consumer, возможно повторная обработка сообщений'
        WHEN duplicate_percentage > 20 THEN 'Проверить генератор данных и MongoDB на уникальность ID'
        WHEN duplicate_percentage > 5 THEN 'Нормальная ситуация при at-least-once delivery в Kafka'
        ELSE 'Качество данных в порядке'
    END AS recommendation
FROM (
    SELECT
        'stores_raw' AS table_name,
        round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) AS duplicate_percentage
    FROM pikcha_raw.stores

    UNION ALL

    SELECT
        'products_raw' AS table_name,
        round((count() - count(DISTINCT id)) * 100.0 / count(), 2) AS duplicate_percentage
    FROM pikcha_raw.products

    UNION ALL

    SELECT
        'customers_raw' AS table_name,
        round((count() - count(DISTINCT customer_id)) * 100.0 / count(), 2) AS duplicate_percentage
    FROM pikcha_raw.customers

    UNION ALL

    SELECT
        'purchases_raw' AS table_name,
        round((count() - count(DISTINCT purchase_id)) * 100.0 / count(), 2) AS duplicate_percentage
    FROM pikcha_raw.purchases
) AS duplicates_check
ORDER BY duplicate_percentage DESC;


-- =====================================================
-- КОНЕЦ СКРИПТА МОНИТОРИНГА
-- =====================================================
--
-- КАК ИСПОЛЬЗОВАТЬ:
-- 1. Запускать вручную для разовой проверки:
--    docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --queries-file /scripts/8_monitor_duplicates.sql
--
-- 2. Интегрировать в Airflow DAG для автоматической проверки каждый день
--
-- 3. Настроить алерты:
--    - Если duplicate_percentage > 50% → отправить алерт в Slack/Email
--    - Если RAW vs MART difference > 20% → проверить MV
--    - Если много parts в MART → запустить OPTIMIZE TABLE
--
-- ЧТО ДАЮТ АЛЕРТЫ:
-- - Раннее обнаружение проблем с Kafka (повторная обработка сообщений)
-- - Проверка корректности работы Materialized Views
-- - Мониторинг качества исходных данных
-- - Оптимизация хранилища (своевременный мерж parts)
-- =====================================================
