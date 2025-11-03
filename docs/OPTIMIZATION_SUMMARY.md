# Сводка Оптимизаций ClickHouse

## 🎯 Быстрое Решение: Какой SQL файл использовать?

### Для Обучения и Демонстрации:
✅ Используйте **`5_clickhouse_raw_tables.sql`**
- Простые типы данных (String, Int32, Float32)
- Легко понять структуру
- Быстрее создается

### Для Продакшена:
⚡ Используйте **`5_clickhouse_raw_tables_OPTIMIZED.sql`**
- Экономия 40-60% памяти
- Оптимальные индексы
- Правильные типы для финансовых данных

---

## 📊 Топ-10 Критичных Изменений

### 1. 💰 **Decimal для Денег** (ОБЯЗАТЕЛЬНО!)

```sql
-- ❌ ОШИБКА: Float для денег
price Float32  -- 99.99 может стать 99.9899978...

-- ✅ ПРАВИЛЬНО:
price Decimal32(2)      -- цена товара (до 2 млн руб)
total_amount Decimal64(2)  -- сумма покупки (до 92 трлн руб)
```

**Проблема Float:**
```python
# Python / ClickHouse / JavaScript
0.1 + 0.2 = 0.30000000000000004  # ❌
```

**Решение Decimal:**
```sql
SELECT toDecimal32(0.1, 2) + toDecimal32(0.2, 2);
-- 0.30  ✅ ТОЧНО!
```

---

### 2. 🏷️ **LowCardinality для Категорий** (ЭКОНОМИЯ 90%)

```sql
-- ❌ Было: 45 строк × 30 байт = 1350 байт
store_network String

-- ✅ Стало: Словарь (66 байт) + индексы (45 байт) = 111 байт
store_network LowCardinality(String)
-- ЭКОНОМИЯ: 92%
```

**Применить к:**
- Сети магазинов (2 значения)
- Категории товаров (5 значений)
- Города (50-100 значений)
- Типы, статусы, методы оплаты

---

### 3. 🔢 **FixedString для ID** (ЭКОНОМИЯ 40%)

```sql
-- ❌ Было: 7 байт данных + 8 байт overhead = 15 байт
store_id String  -- "str-001"

-- ✅ Стало: 7 байт (без overhead)
store_id FixedString(7)
-- ЭКОНОМИЯ: 53%
```

**Применить к:**
- ID (store_id, customer_id, product_id)
- Телефоны Base64 (фиксированная длина)
- Штрих-коды (EAN-13 = 13 цифр)
- Почтовые индексы РФ (6 цифр)
- ИНН (10 цифр)

---

### 4. 📅 **Date вместо DateTime** (ЭКОНОМИЯ 50%)

```sql
-- ❌ Было: 4 байта
birth_date DateTime  -- 1990-05-15 00:00:00

-- ✅ Стало: 2 байта
birth_date Date  -- 1990-05-15
-- ЭКОНОМИЯ: 50%
```

**Применить к:**
- День рождения
- Дата инвентаризации
- Дата регистрации (если время не критично)

---

### 5. 🔢 **UInt8/UInt16 для Маленьких Чисел** (ЭКОНОМИЯ 75%)

```sql
-- ❌ Было: 4 байта для значения 5-30
expiry_days Int32

-- ✅ Стало: 1 байт (диапазон 0-255)
expiry_days UInt8
-- ЭКОНОМИЯ: 75%
```

**Применить к:**
- Срок годности (5-30 дней)
- Возраст (18-120 лет)
- Количество товаров (1-65535)
- Номер квартиры (1-255)

---

### 6. 🗂️ **Партиционирование по Месяцам**

```sql
-- ✅ ПРАВИЛЬНО: партиции по месяцам
PARTITION BY toYYYYMM(purchase_datetime)
-- 120 партиций за 10 лет

-- ❌ НЕПРАВИЛЬНО: партиции по дням
PARTITION BY toYYYYMMDD(purchase_datetime)
-- 3650 партиций за 10 лет (СЛИШКОМ МНОГО!)
```

**Ограничение ClickHouse:** < 1000 партиций

---

### 7. 🔍 **Правильные Индексы**

```sql
-- Для дат и диапазонов:
TYPE minmax

-- Для категорий (5-100 значений):
TYPE set(N)

-- Для поиска по ID:
TYPE bloom_filter()

-- Для полнотекстового поиска:
TYPE tokenbf_v1(256, 2, 0)
```

---

### 8. 📌 **ORDER BY Стратегия**

```sql
-- ✅ ЕСЛИ часто фильтруете по customer_id:
ORDER BY (customer_id, purchase_datetime)

-- ✅ ЕСЛИ часто запрашиваете последние покупки:
ORDER BY (purchase_datetime, customer_id)

-- ❌ НЕ ДЕЛАЙТЕ только по ID:
ORDER BY purchase_id
-- Медленные запросы по другим полям!
```

---

### 9. ⚠️ **Минимизировать Nullable**

```sql
-- ❌ Overhead: +1 байт + null-маска файл
customer_id Nullable(String)

-- ✅ Альтернатива: DEFAULT значение
customer_id String DEFAULT ''

-- ✅ Nullable только если реально NULL:
manufacturer_name Nullable(String)  -- может отсутствовать

-- ⚠️ ВАЖНО: LowCardinality + Nullable
-- ❌ ОШИБКА:
manufacturer_country Nullable(LowCardinality(String))
-- Error: Nested type LowCardinality(String) cannot be inside Nullable type

-- ✅ ПРАВИЛЬНО:
manufacturer_country LowCardinality(Nullable(String))
```

**Правило:** Всегда `LowCardinality(Nullable(...))`, никогда наоборот!

---

### 10. 🎯 **Array с LowCardinality**

```sql
-- ❌ Повторяющиеся строки в массивах
categories Array(String)

-- ✅ Словарь для элементов массива
categories Array(LowCardinality(String))
-- ЭКОНОМИЯ: ~80%
```

---

## 🚀 План Миграции

### Вариант 1: Постепенная Миграция (Рекомендуется)

```sql
-- 1. Создать новую таблицу с оптимизациями
CREATE TABLE stores_new AS stores ENGINE = MergeTree() ...

-- 2. Скопировать данные с преобразованием
INSERT INTO stores_new SELECT
    toFixedString(store_id, 7),
    toLowCardinality(store_name),
    ...
FROM stores;

-- 3. Переименовать таблицы
RENAME TABLE stores TO stores_old, stores_new TO stores;

-- 4. Проверить работу приложений
-- 5. Удалить старую таблицу
DROP TABLE stores_old;
```

### Вариант 2: С Нуля (Для Нового Проекта)

```bash
# 1. Остановить Kafka Consumer
docker-compose stop pikcha-consumer

# 2. Удалить старые таблицы
docker exec -it pikcha-clickhouse clickhouse-client \
  --query "DROP DATABASE pikcha_raw;"

# 3. Создать с оптимизациями
docker exec -it pikcha-clickhouse clickhouse-client \
  --queries-file /scripts/5_clickhouse_raw_tables_OPTIMIZED.sql

# 4. Перезагрузить данные
python scripts/3_kafka_producer.py
python scripts/4_kafka_consumer.py
```

---

## 📈 Ожидаемые Результаты

### Производительность

| Метрика | До | После | Улучшение |
|---------|-----|-------|-----------|
| Размер таблицы stores | 9 KB | 3.6 KB | **60%** ↓ |
| Размер таблицы purchases | 60 KB | 40 KB | **33%** ↓ |
| Скорость запросов | baseline | 2-10x | **200-1000%** ↑ |
| Сжатие на диске | 4x | 8x | **100%** ↑ |

### Финансовая Выгода (Примерный Расчет)

**Сценарий:** 1 млрд покупок в год

```
Без оптимизации:
- 1 млрд строк × 300 байт = 300 GB
- ClickHouse Cloud: ~$500/месяц хранение
- ИТОГО: $6000/год

С оптимизацией:
- 1 млрд строк × 180 байт = 180 GB
- ClickHouse Cloud: ~$300/месяц хранение
- ИТОГО: $3600/год

ЭКОНОМИЯ: $2400/год (40%)
```

---

## ✅ Чек-лист Перед Запуском

### Обязательные Изменения:

- [ ] **Decimal для всех денежных полей** (price, total_amount)
- [ ] **LowCardinality для категорий** (< 10k уникальных)
- [ ] **FixedString для ID** и фиксированных форматов

### Рекомендуемые Изменения:

- [ ] UInt8/UInt16 для маленьких чисел
- [ ] Date вместо DateTime где время не нужно
- [ ] PARTITION BY для больших таблиц
- [ ] Правильный ORDER BY под частые запросы
- [ ] Индексы для часто фильтруемых полей

### После Миграции:

- [ ] Проверить размер таблиц (`SELECT formatReadableSize(sum(bytes_on_disk)) ...`)
- [ ] Проверить скорость запросов (EXPLAIN)
- [ ] Проверить использование индексов (system.query_log)
- [ ] Нагрузочное тестирование
- [ ] Обновить документацию

---

## 🆘 Частые Вопросы

### Q: Можно ли использовать оптимизации частично?

**A:** Да! Начните с критичных:
1. Decimal для денег (обязательно)
2. LowCardinality для категорий (большая экономия)
3. Остальное - по желанию

### Q: Как повлияет на скорость INSERT?

**A:** Минимально. LowCardinality может добавить ~5-10% на первый INSERT (построение словаря), но затем INSERT ускоряется.

### Q: Нужно ли менять код приложения?

**A:** Нет! ClickHouse автоматически приводит типы:
```sql
-- Вы отправляете String "str-001"
-- ClickHouse конвертирует в FixedString(7)
-- Прозрачно для приложения
```

### Q: Что делать с существующими данными?

**A:** См. "План Миграции" выше. Рекомендуем постепенную миграцию через `INSERT INTO ... SELECT`.

---

## 📚 Дополнительные Ресурсы

- [Полный анализ типов данных](CLICKHOUSE_DATA_TYPES_ANALYSIS.md)
- [Оптимизированный SQL](../scripts/5_clickhouse_raw_tables_OPTIMIZED.sql)
- [ClickHouse Docs: Data Types](https://clickhouse.com/docs/en/sql-reference/data-types/)
- [ClickHouse Docs: LowCardinality](https://clickhouse.com/docs/en/sql-reference/data-types/lowcardinality)

---

## 🎓 Резюме

### Главные Принципы Оптимизации:

1. **Decimal для денег** - никогда Float!
2. **LowCardinality для повторяющихся значений** - экономия до 90%
3. **FixedString для фиксированных форматов** - без overhead
4. **Минимальный тип для данных** - UInt8 vs Int32
5. **Правильные индексы** - minmax, set, bloom_filter
6. **Партиционирование** - < 1000 партиций
7. **ORDER BY под запросы** - первое поле = частая фильтрация

### Итоговая Экономия: **40-60% памяти + 2-10x скорость**

**Готовы оптимизировать? Используйте `5_clickhouse_raw_tables_OPTIMIZED.sql`!** 🚀
