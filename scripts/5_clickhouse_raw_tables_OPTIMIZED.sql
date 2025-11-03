-- =====================================================
-- ОПТИМИЗИРОВАННЫЙ RAW СЛОЙ В CLICKHOUSE
-- Проект: Пикча - Аналитическая система для сети магазинов
-- С полным обоснованием выбора типов данных
-- =====================================================

-- Создание баз данных
CREATE DATABASE IF NOT EXISTS pikcha_raw;
CREATE DATABASE IF NOT EXISTS pikcha_mart;

USE pikcha_raw;

-- =====================================================
-- ТАБЛИЦА: stores (Магазины)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.stores (
    -- ID магазина (формат: store-XXX, переменная длина)
    -- Обоснование: String вместо FixedString - совместимость с генератором данных
    -- Формат может быть разным: store-001, store-1, str-01
    store_id String,

    -- Название магазина (примеры: "Большая Пикча №1", макс ~50 символов)
    -- Обоснование: LowCardinality(String) - всего 45 уникальных названий
    -- Экономия: до 90% памяти при высокой повторяемости значений
    store_name LowCardinality(String),

    -- Сеть магазина (только 2 значения: "Большая Пикча", "Маленькая Пикча")
    -- Обоснование: LowCardinality(String) идеален для категориальных данных
    -- Альтернатива: Enum('Большая Пикча', 'Маленькая Пикча') - но менее гибко
    store_network LowCardinality(String),

    -- Описание типа магазина (несколько вариантов)
    -- Обоснование: LowCardinality(String) - ограниченное число типов
    store_type_description LowCardinality(String),

    -- Тип (retail/supermarket/etc)
    -- Обоснование: LowCardinality(String) - категориальные данные
    type LowCardinality(String),

    -- Категории товаров (5 категорий: зерновые, мясо, молоко, фрукты, овощи)
    -- Обоснование: Array(LowCardinality(String)) - массив с ограниченным набором значений
    -- Экономия памяти при частом повторении элементов
    categories Array(LowCardinality(String)),

    -- Manager
    -- Обоснование: имена менеджеров - обычный String (высокая уникальность)
    manager_name String,

    -- Зашифрованные данные Base64 (телефон +7XXXXXXXXXX = 13 байт → Base64 = ~20 байт)
    -- Обоснование: FixedString(32) с запасом для Base64 номера телефона
    -- Base64("+79031234567") = "KzcOTMzMTIzNDU2Nw==" (20 байт)
    manager_phone FixedString(32),

    -- Base64 email (макс 50 символов email → Base64 ~68 байт)
    -- Обоснование: FixedString(96) с запасом для Base64 email
    manager_email FixedString(96),

    -- Location
    -- Обоснование: страна всегда "Россия" - LowCardinality идеален
    location_country LowCardinality(FixedString(12)),  -- "Россия" = 12 байт UTF-8

    -- Город: ограниченный набор российских городов
    -- Обоснование: LowCardinality(String) - около 50-100 городов максимум
    location_city LowCardinality(String),

    -- Улица: высокая уникальность
    -- Обоснование: обычный String
    location_street String,

    -- Номер дома (обычно 1-3 символа, но может быть "12А", "5/7")
    -- Обоснование: String (переменная длина, небольшие значения)
    location_house String,

    -- Почтовый индекс (6 цифр в России: 123456)
    -- Обоснование: FixedString(6) - всегда 6 символов
    location_postal_code FixedString(6),

    -- Координаты GPS
    -- Обоснование: Float64 для географических координат (требуется точность)
    -- Float32 даст точность ~1 метр, Float64 ~1 миллиметр - используем Float64
    location_latitude Float64,
    location_longitude Float64,

    -- Часы работы (строки типа "08:00-20:00")
    -- Обоснование: LowCardinality(String) - ограниченное число вариантов графиков
    opening_hours_mon_fri LowCardinality(String),
    opening_hours_sat LowCardinality(String),
    opening_hours_sun LowCardinality(String),

    -- Булевы флаги
    -- Обоснование: Bool (UInt8) - стандартный тип для флагов
    accepts_online_orders Bool,
    delivery_available Bool,
    warehouse_connected Bool,

    -- Дата инвентаризации
    -- Обоснование: String в RAW для приема из Kafka, Date в PROCESSED
    last_inventory_date String,

    -- Служебное поле: время вставки записи
    -- Обоснование: DateTime (4 байта) с секундной точностью
    -- Альтернатива: DateTime64(3) если нужны миллисекунды
    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (store_id, inserted_at)
-- ORDER BY: (store_id, inserted_at) - для отслеживания дубликатов по времени вставки
-- inserted_at помогает видеть когда появились повторные записи
COMMENT 'RAW: Магазины из Kafka (как есть, без обработки)';


-- =====================================================
-- ТАБЛИЦА: products (Товары)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.products (
    -- ID товара (формат: prd-XXXX, 4 цифры, макс 9999 товаров)
    -- Обоснование: FixedString(8) вместо String
    id FixedString(8),

    -- Название товара (примеры: "Хлеб ржаной", "Молоко 3.2%")
    -- Обоснование: LowCardinality(String) - всего 100 уникальных товаров
    -- При расширении до 10000+ товаров можно убрать LowCardinality
    name LowCardinality(String),

    -- Группа товара (5 категорий)
    -- Обоснование: LowCardinality(String) - идеально для категорий
    -- Альтернатива: Enum но менее гибко
    group LowCardinality(String),

    -- Описание товара
    -- Обоснование: обычный String (высокая уникальность описаний)
    description String,

    -- KBJU (калорийность, белки, жиры, углеводы)
    -- Обоснование: Float32 вместо Float64 - достаточная точность для КБЖУ
    -- Диапазон: 50-400 калорий, 0.1-60 грамм макронутриентов
    -- Float32 точность: ~7 знаков (более чем достаточно)
    -- Экономия: 4 байта вместо 8 на каждое поле
    kbju_calories Float32,
    kbju_protein Float32,
    kbju_fat Float32,
    kbju_carbohydrates Float32,

    -- Цена (диапазон: 30-1250 рублей)
    -- Обоснование: Decimal32(2) вместо Float32 для денежных сумм
    -- Причина: Float может давать ошибки округления (0.1 + 0.2 = 0.30000000004)
    -- Decimal32(2) = точность до копеек, диапазон: -2147483.648 to 2147483.647
    -- Для больших сумм использовать Decimal64(2)
    price Decimal32(2),

    -- Единица измерения (кг, л, шт, упаковка, булка, банка, пучок)
    -- Обоснование: LowCardinality(String) - ограниченный набор единиц
    unit LowCardinality(String),

    -- Страна происхождения (Россия, Беларусь, Казахстан)
    -- Обоснование: LowCardinality(FixedString) для 3 стран
    origin_country LowCardinality(String),

    -- Срок годности (диапазон: 5-30 дней)
    -- Обоснование: UInt8 вместо Int32 - экономия памяти
    -- UInt8: 0 to 255 (достаточно для дней хранения)
    expiry_days UInt8,

    -- Органический продукт (флаг)
    -- Обоснование: Bool (UInt8)
    is_organic Bool,

    -- Штрих-код (13 цифр EAN-13)
    -- Обоснование: FixedString(13) - всегда 13 символов
    barcode FixedString(13),

    -- Manufacturer
    -- Обоснование: названия компаний - обычный String
    manufacturer_name String,

    -- Страна всегда "Россия" в генераторе
    -- Обоснование: LowCardinality(FixedString(12))
    manufacturer_country LowCardinality(FixedString(12)),

    -- Website (URL)
    -- Обоснование: String (высокая уникальность)
    manufacturer_website String,

    -- ИНН (10 цифр для организаций в РФ)
    -- Обоснование: FixedString(10) - всегда 10 символов
    manufacturer_inn FixedString(10),

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (id, inserted_at)
-- ORDER BY: (id, inserted_at) - для отслеживания дубликатов
COMMENT 'RAW: Товары из Kafka (как есть)';


-- =====================================================
-- ТАБЛИЦА: customers (Покупатели)
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.customers (
    -- ID покупателя (формат: cus-XXXX)
    -- Обоснование: FixedString(8)
    customer_id FixedString(8),

    -- ФИО покупателя
    -- Обоснование: String (высокая уникальность имен)
    first_name String,
    last_name String,

    -- Зашифрованные данные Base64
    -- Обоснование: FixedString с запасом под Base64
    email FixedString(96),      -- Base64 email
    phone FixedString(32),      -- Base64 телефона +7XXXXXXXXXX

    -- Дата рождения (диапазон: 18-70 лет от текущей даты)
    -- Обоснование: String для совместимости с генератором (отправляет ISO строки)
    -- В processed БД будет конвертирован в Date
    birth_date String,

    -- Пол (male/female)
    -- Обоснование: LowCardinality(FixedString(6)) - только 2 значения
    -- Альтернатива: Enum8('male' = 1, 'female' = 2) - но менее гибко
    gender LowCardinality(FixedString(6)),

    -- Дата регистрации (может быть с временем)
    -- Обоснование: String в RAW для приема из Kafka, DateTime в PROCESSED
    registration_date String,

    -- Флаг участия в программе лояльности
    -- Обоснование: Bool
    is_loyalty_member Bool,

    -- Номер карты лояльности (формат: LOYAL-XXXXXXXXXX, 16 символов)
    -- Обоснование: FixedString(16)
    loyalty_card_number FixedString(16),

    -- Purchase location (магазин где зарегистрирован)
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
    -- Квартира (диапазон: 1-150)
    -- Обоснование: UInt8 достаточно для номера квартиры
    -- Но генератор создает String - оставим String для совместимости
    delivery_address_apartment String,
    delivery_address_postal_code FixedString(6),

    -- Preferences
    -- Язык (ru, en)
    -- Обоснование: LowCardinality(FixedString(2))
    preferences_preferred_language LowCardinality(FixedString(2)),

    -- Способ оплаты (card, cash, online_wallet, etc)
    -- Обоснование: LowCardinality(String) - переменная длина значений
    preferences_preferred_payment_method LowCardinality(String),

    preferences_receive_promotions Bool,

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (customer_id, inserted_at)
-- ORDER BY: (customer_id, inserted_at) - для отслеживания дубликатов
COMMENT 'RAW: Покупатели из Kafka (как есть)';


-- =====================================================
-- ТАБЛИЦА: purchases (Покупки) - основная информация
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.purchases (
    -- ID покупки (UUID hex, 32 символа)
    -- Обоснование: UUID вместо String для оптимизации
    -- UUID хранится как FixedString(16) внутри (128 бит)
    -- Но т.к. генератор создает строковый UUID, используем String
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

    -- Сумма покупки (может быть большой суммой)
    -- Обоснование: Decimal64(2) для денежных сумм
    -- Диапазон: до 922337203685477.5807 (достаточно для любой покупки)
    total_amount Decimal64(2),

    -- Способ оплаты (card, cash, online_wallet, etc)
    -- Обоснование: LowCardinality(String) - переменная длина значений
    payment_method LowCardinality(String),

    is_delivery Bool,

    -- Delivery address
    delivery_address_country LowCardinality(FixedString(12)),
    delivery_address_city LowCardinality(String),
    delivery_address_street String,
    delivery_address_house String,
    delivery_address_apartment String,
    delivery_address_postal_code FixedString(6),

    -- Дата и время покупки
    -- Обоснование: String в RAW для приема из Kafka, DateTime в PROCESSED
    purchase_datetime String,

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, inserted_at)
-- ORDER BY: (purchase_id, inserted_at) - для отслеживания дубликатов
-- Не партиционируем в RAW (partition будет в MART)
COMMENT 'RAW: Покупки из Kafka (как есть)';


-- =====================================================
-- ТАБЛИЦА: purchase_items (Товары в покупках)
-- Связующая таблица Many-to-Many между purchases и products
-- =====================================================
CREATE TABLE IF NOT EXISTS pikcha_raw.purchase_items (
    purchase_id String,
    product_id FixedString(8),

    -- Название товара на момент покупки (может отличаться от текущего)
    -- Обоснование: LowCardinality(String)
    name LowCardinality(String),

    -- Категория товара
    -- Обоснование: LowCardinality(String)
    category LowCardinality(String),

    -- Количество купленных единиц (обычно 1-10)
    -- Обоснование: UInt16 вместо Int32 - экономия памяти
    -- UInt16: 0 to 65535 (более чем достаточно)
    quantity UInt16,

    -- Единица измерения
    -- Обоснование: LowCardinality(String)
    unit LowCardinality(String),

    -- Цены
    -- Обоснование: Decimal32(2) для денежных сумм
    price_per_unit Decimal32(2),
    total_price Decimal32(2),

    -- KBJU (может быть NULL если не указано)
    -- Обоснование: Nullable(Float32) - не все товары имеют КБЖУ
    -- Минус Nullable: дополнительные 1 байт на значение + файл с null-маской
    -- Плюс: корректное представление отсутствующих данных
    kbju_calories Nullable(Float32),
    kbju_protein Nullable(Float32),
    kbju_fat Nullable(Float32),
    kbju_carbohydrates Nullable(Float32),

    -- Manufacturer (может быть NULL)
    -- Обоснование: Nullable для опциональных данных производителя
    -- ВАЖНО: Порядок LowCardinality(Nullable(...)) а не Nullable(LowCardinality(...))!
    manufacturer_name Nullable(String),
    manufacturer_country LowCardinality(Nullable(String)),
    manufacturer_website Nullable(String),
    manufacturer_inn Nullable(FixedString(10)),

    inserted_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (purchase_id, product_id, inserted_at)
-- ORDER BY: (purchase_id, product_id, inserted_at) - композитный ключ + отслеживание дубликатов
COMMENT 'RAW: Товары в покупках из Kafka (как есть)';


-- =====================================================
-- ИНДЕКСЫ НЕ СОЗДАЕМ В RAW СЛОЕ
-- RAW слой только для приема данных из Kafka
-- Все запросы идут к MART слою
-- =====================================================


-- =====================================================
-- ПРОВЕРКА СОЗДАННЫХ ТАБЛИЦ
-- =====================================================
SHOW TABLES FROM pikcha_raw;

SELECT
    database,
    name AS table_name,
    engine,
    total_rows,
    formatReadableSize(total_bytes) AS size,
    formatReadableSize(total_bytes / nullIf(total_rows, 0)) AS avg_row_size
FROM system.tables
WHERE database = 'pikcha_raw'
ORDER BY name;


-- =====================================================
-- СРАВНЕНИЕ РАЗМЕРОВ: String vs Optimized
-- =====================================================
-- После загрузки данных можно выполнить:
/*
SELECT
    table,
    formatReadableSize(sum(bytes_on_disk)) AS size_on_disk,
    sum(rows) AS total_rows,
    formatReadableSize(sum(bytes_on_disk) / sum(rows)) AS avg_row_size
FROM system.parts
WHERE database = 'pikcha_raw' AND active
GROUP BY table
ORDER BY table;
*/
