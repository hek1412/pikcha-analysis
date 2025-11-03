# Настройка 2-слойной Архитектуры ClickHouse

## 📐 Архитектура

```
MongoDB → Kafka → ClickHouse RAW → (Materialized Views) → ClickHouse PROCESSED
                     ↓                                              ↓
                Сырые данные                              Очищенные данные
                (из Kafka)                               (для аналитики)
```

### Слой 1: RAW (pikcha_raw)
- **Назначение**: Прием сырых данных из Kafka без обработки
- **Типы данных**: Максимально совместимые (String для проблемных полей)
- **Ограничения**: Минимальные
- **Использование**: Только для загрузки данных из Kafka

### Слой 2: PROCESSED (pikcha_processed)
- **Назначение**: Хранение очищенных и валидированных данных
- **Типы данных**: Оптимизированные (Date, Decimal, LowCardinality)
- **Ограничения**: Полные валидации
- **Использование**: Все аналитические запросы

### Materialized Views
- **Назначение**: Автоматический перенос данных RAW → PROCESSED
- **Трансформации**: Конвертация типов (String → Date), валидация
- **Работа**: В реальном времени при каждом INSERT в RAW

---

## 🚀 Пошаговая Настройка

### Шаг 1: Очистка старых данных

```bash
# Остановить Kafka Consumer (если запущен)
# Ctrl+C в терминале где запущен consumer

# Очистить ClickHouse
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "DROP DATABASE IF EXISTS pikcha_raw; DROP DATABASE IF EXISTS pikcha_processed; DROP DATABASE IF EXISTS pikcha_mart;"

# Очистить Kafka (удалить данные)
docker-compose stop kafka
docker volume rm claude-vsc-de_kafka-data
docker-compose up -d kafka
# Подождите 30 секунд пока Kafka запустится

  15 cat scripts/5_clickhouse_raw_tables.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
  16 cat scripts/6_clickhouse_mart_tables.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
  17 python scripts/4_kafka_consumer.py
  18 docker exec pikcha-clickhouse clickhouse-client --query "DROP DATABASE IF EXISTS pikcha_mart;"
  19 docker exec pikcha-clickhouse clickhouse-client --query "DROP DATABASE IF EXISTS pikcha_raw;"
  20 docker-compose down
  21 docker volume rm claude-vsc-de_kafka_data
  22 docker volume rm claude-vsc-de_clickhouse_data
  23 docker-compose up -d
```

### Шаг 2: Создать RAW таблицы

```bash
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --queries-file /scripts/5_clickhouse_raw_tables_OPTIMIZED.sql
```

**Проверка:**
```bash
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "SHOW TABLES FROM pikcha_raw;"
```

Должны увидеть 5 таблиц: `stores`, `products`, `customers`, `purchases`, `purchase_items`

### Шаг 3: Создать PROCESSED таблицы и Materialized Views

```bash
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --queries-file /scripts/6_clickhouse_processed_tables.sql
```

**Проверка:**
```bash
# Таблицы PROCESSED
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "SHOW TABLES FROM pikcha_processed;"

# Materialized Views (должны быть в pikcha_raw)
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "SELECT name FROM system.tables WHERE database='pikcha_raw' AND engine='MaterializedView';"
```

Должны увидеть 5 Materialized Views: `stores_to_processed`, `products_to_processed`, и т.д.

### Шаг 4: Загрузить данные в Kafka

```bash
# Из виртуального окружения Python
python scripts/3_kafka_producer.py
```

**Ожидаемый результат:**
- 45 stores → pikcha-stores
- 100 products → pikcha-products
- 500 customers → pikcha-customers
- 2000 purchases → pikcha-purchases
- ~12000 purchase_items → pikcha-purchase-items

### Шаг 5: Загрузить данные из Kafka в ClickHouse RAW

```bash
# Materialized Views автоматически перенесут данные в PROCESSED
python scripts/4_kafka_consumer.py
```

**Что происходит:**
1. Consumer читает данные из Kafka
2. Вставляет в RAW таблицы (pikcha_raw.*)
3. Materialized Views автоматически срабатывают
4. Данные трансформируются и попадают в PROCESSED (pikcha_processed.*)

### Шаг 6: Проверка данных

```bash
python scripts/7_check_clickhouse_data.py
```

**Должны увидеть:**
- ✅ Одинаковое количество записей в RAW и PROCESSED
- ✅ birth_date конвертация из String в Date
- ✅ Все 5 Materialized Views созданы
- ✅ Примеры данных из PROCESSED

---

## 🔍 Проверка и Отладка

### Проверка Materialized Views

```sql
-- Проверить создание MVs
SELECT
    database,
    name,
    engine,
    create_table_query
FROM system.tables
WHERE database = 'pikcha_raw'
  AND engine = 'MaterializedView';

-- Проверить логи MVs
SELECT * FROM system.query_log
WHERE query_kind = 'Insert'
  AND query LIKE '%materialized%'
ORDER BY event_time DESC
LIMIT 10;
```

### Проверка данных RAW vs PROCESSED

```sql
-- Сравнение количества записей
SELECT
    'stores' AS table_name,
    (SELECT count() FROM pikcha_raw.stores) AS raw_count,
    (SELECT count() FROM pikcha_processed.stores_cleaned) AS processed_count
UNION ALL
SELECT
    'products',
    (SELECT count() FROM pikcha_raw.products),
    (SELECT count() FROM pikcha_processed.products_cleaned)
UNION ALL
SELECT
    'customers',
    (SELECT count() FROM pikcha_raw.customers),
    (SELECT count() FROM pikcha_processed.customers_cleaned)
UNION ALL
SELECT
    'purchases',
    (SELECT count() FROM pikcha_raw.purchases),
    (SELECT count() FROM pikcha_processed.purchases_cleaned)
UNION ALL
SELECT
    'purchase_items',
    (SELECT count() FROM pikcha_raw.purchase_items),
    (SELECT count() FROM pikcha_processed.purchase_items_cleaned);
```

### Проверка конвертации birth_date

```sql
-- RAW (String)
SELECT customer_id, birth_date
FROM pikcha_raw.customers
LIMIT 5;
-- Результат: "1990-05-15" (строка)

-- PROCESSED (Date)
SELECT customer_id, birth_date
FROM pikcha_processed.customers_cleaned
LIMIT 5;
-- Результат: 1990-05-15 (дата)
```

---

## ⚠️ Частые Проблемы

### Проблема 1: MVs не создались

**Симптом:** `SELECT count() FROM pikcha_processed.customers_cleaned` возвращает 0

**Решение:**
```bash
# Проверить существование MVs
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "SELECT name FROM system.tables WHERE database='pikcha_raw' AND engine='MaterializedView';"

# Если пусто - пересоздать
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --queries-file /scripts/6_clickhouse_processed_tables.sql
```

### Проблема 2: Ошибки INSERT в RAW

**Симптом:** `UTF-8 encoded FixedString value ... exceeds column size`

**Решение:** Убедитесь, что используете файл `5_clickhouse_raw_tables_OPTIMIZED.sql` с исправленными типами:
- `store_id` должен быть `String` (не `FixedString(7)`)
- `birth_date` должен быть `String` (не `Date`)
- `payment_method` должен быть `LowCardinality(String)` (не `FixedString(4)`)

### Проблема 3: Разное количество записей RAW ≠ PROCESSED

**Симптом:** `7_check_clickhouse_data.py` показывает ⚠️

**Причины:**
1. MVs были созданы ПОСЛЕ загрузки данных в RAW
2. Ошибки конвертации данных в MVs

**Решение:**
```bash
# Пересоздать PROCESSED с нуля
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "DROP DATABASE IF EXISTS pikcha_processed;"

docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --queries-file /scripts/6_clickhouse_processed_tables.sql

# Вставить данные из RAW в PROCESSED вручную
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 \
  --query "INSERT INTO pikcha_processed.customers_cleaned SELECT customer_id, first_name, last_name, email, phone, toDateOrNull(birth_date) AS birth_date, gender, registration_date, is_loyalty_member, loyalty_card_number, purchase_location_store_id, purchase_location_store_name, purchase_location_store_network, purchase_location_store_type_description, purchase_location_country, purchase_location_city, purchase_location_street, purchase_location_house, purchase_location_postal_code, delivery_address_country, delivery_address_city, delivery_address_street, delivery_address_house, delivery_address_apartment, delivery_address_postal_code, preferences_preferred_language, preferences_preferred_payment_method, preferences_receive_promotions, inserted_at FROM pikcha_raw.customers;"
```

---

## 📊 Использование PROCESSED данных

### Для аналитики ВСЕГДА используйте PROCESSED

```sql
-- ❌ НЕПРАВИЛЬНО: запросы к RAW
SELECT * FROM pikcha_raw.customers WHERE birth_date > '2000-01-01';
-- Ошибка! birth_date в RAW - это String

-- ✅ ПРАВИЛЬНО: запросы к PROCESSED
SELECT * FROM pikcha_processed.customers_cleaned WHERE birth_date > '2000-01-01';
-- Работает! birth_date в PROCESSED - это Date
```

### Примеры аналитических запросов

```sql
-- Топ-10 покупателей по сумме покупок
SELECT
    customer_first_name,
    customer_last_name,
    count() AS purchases_count,
    sum(total_amount) AS total_spent
FROM pikcha_processed.purchases_cleaned
GROUP BY customer_first_name, customer_last_name
ORDER BY total_spent DESC
LIMIT 10;

-- Возраст покупателей
SELECT
    toYear(now()) - toYear(birth_date) AS age,
    count() AS customers_count
FROM pikcha_processed.customers_cleaned
GROUP BY age
ORDER BY age;

-- Продажи по категориям товаров
SELECT
    category,
    sum(quantity) AS total_quantity,
    sum(total_price) AS total_revenue
FROM pikcha_processed.purchase_items_cleaned
GROUP BY category
ORDER BY total_revenue DESC;
```

---

## 🎯 Следующие Шаги

После успешной настройки 2-слойной архитектуры:

1. **Создать MART витрины** в `pikcha_mart` на основе `pikcha_processed`
2. **Настроить мониторинг** Materialized Views
3. **Добавить алерты** на расхождение данных RAW ↔ PROCESSED
4. **Оптимизировать запросы** с использованием `EXPLAIN`

---

## 📚 Дополнительные Ресурсы

- [Оптимизации типов данных](../docs/OPTIMIZATION_SUMMARY.md)
- [Детальный анализ](../docs/CLICKHOUSE_DATA_TYPES_ANALYSIS.md)
- [ClickHouse Materialized Views Docs](https://clickhouse.com/docs/en/sql-reference/statements/create/view#materialized-view)
