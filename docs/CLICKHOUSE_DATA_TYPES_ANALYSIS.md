# Анализ и Оптимизация Типов Данных ClickHouse

## 📊 Сводная Таблица Оптимизаций

| Поле | Было | Стало | Экономия | Обоснование |
|------|------|-------|----------|-------------|
| **stores.store_id** | String | FixedString(7) | ~40% | Фиксированный формат str-XXX |
| **stores.store_name** | String | LowCardinality(String) | ~90% | Только 45 уникальных значений |
| **stores.store_network** | String | LowCardinality(String) | ~95% | Только 2 значения |
| **stores.manager_phone** | String | FixedString(32) | ~30% | Base64 телефона фиксированной длины |
| **stores.location_country** | String | LowCardinality(FixedString(12)) | ~95% | Всегда "Россия" |
| **stores.location_postal_code** | String | FixedString(6) | ~50% | 6 цифр индекса РФ |
| **products.id** | String | FixedString(8) | ~40% | Формат prd-XXXX |
| **products.name** | String | LowCardinality(String) | ~90% | 100 уникальных товаров |
| **products.price** | Float32 | Decimal32(2) | 0% но точнее | Устранение ошибок округления |
| **products.expiry_days** | Int32 | UInt8 | ~75% | Диапазон 5-30 дней |
| **products.barcode** | String | FixedString(13) | ~50% | EAN-13 всегда 13 цифр |
| **products.manufacturer_inn** | String | FixedString(10) | ~50% | ИНН всегда 10 цифр |
| **customers.customer_id** | String | FixedString(8) | ~40% | Формат cus-XXXX |
| **customers.gender** | String | LowCardinality(FixedString(6)) | ~90% | Только 2 значения |
| **customers.loyalty_card_number** | String | FixedString(16) | ~40% | Формат LOYAL-XXXXXXXXXX |
| **purchases.total_amount** | Float32 | Decimal64(2) | +100% но точнее | Точность для денежных сумм |
| **purchases.payment_method** | String | LowCardinality(FixedString(4)) | ~90% | card/cash |
| **purchase_items.quantity** | Int32 | UInt16 | ~50% | Диапазон 1-10 шт |

### Итоговая экономия памяти: **~40-60%** в зависимости от таблицы

---

## 🔍 Детальное Обоснование по Типам Данных

### 1. String vs FixedString

#### Когда использовать FixedString:
- ✅ **Фиксированная длина данных** (ID, индексы, штрих-коды)
- ✅ **Base64 зашифрованные данные** известной длины
- ✅ **Коды и номера** фиксированного формата

#### Примеры:
```sql
-- ❌ ПЛОХО: String для фиксированных ID
store_id String  -- "str-001" занимает 7 байт + overhead

-- ✅ ХОРОШО: FixedString для фиксированных ID
store_id FixedString(7)  -- всегда 7 байт, без overhead

-- Экономия: ~40% памяти + ускорение сравнений
```

#### Overhead String в ClickHouse:
- String хранит: `[длина (8 байт)] + [данные (N байт)]`
- FixedString хранит: `[данные (N байт)]`
- **Для коротких строк FixedString в 2 раза эффективнее**

---

### 2. LowCardinality - Магия для Категориальных Данных

#### ⚠️ ВАЖНО: LowCardinality с Nullable

```sql
-- ❌ ОШИБКА: Nullable снаружи
manufacturer_country Nullable(LowCardinality(String))
-- Error: Nested type LowCardinality(String) cannot be inside Nullable type

-- ✅ ПРАВИЛЬНО: LowCardinality снаружи
manufacturer_country LowCardinality(Nullable(String))
```

**Правило:** Всегда `LowCardinality(Nullable(...))`, никогда наоборот!

#### Как работает:
LowCardinality создает **словарь уникальных значений** и хранит только индексы.

```
Без LowCardinality (store_network):
Row 1: "Большая Пикча" (30 байт UTF-8)
Row 2: "Большая Пикча" (30 байт UTF-8)
Row 3: "Маленькая Пикча" (36 байт UTF-8)
...
Row 45: "Большая Пикча" (30 байт UTF-8)
ИТОГО: ~1350 байт для 45 строк

С LowCardinality:
Словарь:
  0 → "Большая Пикча" (30 байт)
  1 → "Маленькая Пикча" (36 байт)
Данные: [0, 0, 1, 0, 0, ...] (45 байт UInt8)
ИТОГО: 66 + 45 = 111 байт
ЭКОНОМИЯ: ~92%
```

#### Когда использовать:
- ✅ Уникальных значений < 10,000
- ✅ Категориальные данные (статусы, типы, города)
- ✅ Часто повторяющиеся строки
- ❌ Уникальных значений > 100,000 (overhead на словарь)
- ❌ UUID, email, описания (высокая уникальность)

#### Примеры в проекте:
```sql
-- ✅ ОТЛИЧНО: 2 уникальных значения
store_network LowCardinality(String)  -- "Большая Пикча", "Маленькая Пикча"

-- ✅ ОТЛИЧНО: 5 категорий товаров
categories Array(LowCardinality(String))

-- ✅ ХОРОШО: ~50 городов РФ
location_city LowCardinality(String)

-- ✅ ХОРОШО: 100 товаров (при расширении до 10k+ можно убрать)
name LowCardinality(String)

-- ❌ ПЛОХО: высокая уникальность
description String  -- НЕ LowCardinality!
```

---

### 3. Числовые Типы - Правильный Выбор Размера

#### Целые числа:

| Тип | Размер | Диапазон | Применение в проекте |
|-----|--------|----------|---------------------|
| UInt8 | 1 байт | 0 to 255 | `expiry_days` (5-30) |
| UInt16 | 2 байта | 0 to 65,535 | `quantity` (1-10) |
| UInt32 | 4 байта | 0 to 4,294,967,295 | - |
| Int32 | 4 байта | -2B to +2B | ❌ Избыточно для наших данных |

```sql
-- ❌ ПЛОХО: Int32 для маленьких чисел
expiry_days Int32  -- 4 байта для значения 5-30

-- ✅ ХОРОШО: UInt8 достаточно
expiry_days UInt8  -- 1 байт, экономия 75%

-- ❌ ПЛОХО: Int32 для количества товаров
quantity Int32  -- 4 байта для значения 1-10

-- ✅ ХОРОШО: UInt16 с запасом
quantity UInt16  -- 2 байта, можно хранить до 65k
```

#### Числа с плавающей точкой:

| Тип | Размер | Точность | Применение |
|-----|--------|----------|------------|
| Float32 | 4 байта | ~7 значащих цифр | КБЖУ (калории, белки) |
| Float64 | 8 байт | ~15 значащих цифр | GPS координаты |

```sql
-- ✅ ХОРОШО: Float32 для КБЖУ
kbju_calories Float32  -- 50.5 → 400.9 (точности достаточно)

-- ✅ ХОРОШО: Float64 для GPS
location_latitude Float64   -- 55.7558 (Москва)
location_longitude Float64  -- 37.6173
-- Точность Float64: ~1 миллиметр
-- Точность Float32: ~1 метр (недостаточно для точной геолокации)
```

---

### 4. Decimal - Для Денежных Сумм!

#### ⚠️ Проблема Float для денег:

```python
# Python / JavaScript / C++
0.1 + 0.2 = 0.30000000000000004  # ❌ ОШИБКА ОКРУГЛЕНИЯ!

# ClickHouse Float32
SELECT 0.1 + 0.2;
-- 0.30000001192092896  # ❌ НЕТОЧНО!

# ClickHouse Decimal
SELECT toDecimal32(0.1, 2) + toDecimal32(0.2, 2);
-- 0.30  # ✅ ТОЧНО!
```

#### Выбор Decimal:

| Тип | Размер | Макс значение | Применение |
|-----|--------|---------------|------------|
| Decimal32(2) | 4 байта | 2,147,483.64 | Цена товара (до 2 млн) |
| Decimal64(2) | 8 байт | 92,233,720,368.54 | Сумма покупки |
| Decimal128(2) | 16 байт | огромные числа | Финансовая отчетность банков |

```sql
-- ❌ ПЛОХО: Float для цен
price Float32  -- 99.99 может стать 99.98999...

-- ✅ ХОРОШО: Decimal для цен
price Decimal32(2)  -- 99.99 всегда 99.99

-- ✅ ХОРОШО: Decimal64 для итоговых сумм
total_amount Decimal64(2)  -- до 92 триллионов рублей
```

#### Формат Decimal:
- `Decimal32(2)` = 2 знака после запятой
- `Decimal64(4)` = 4 знака после запятой
- **Всегда используйте 2 для рублей/копеек**

---

### 5. Date vs DateTime vs DateTime64

| Тип | Размер | Точность | Диапазон | Применение |
|-----|--------|----------|----------|------------|
| Date | 2 байта | 1 день | 1970-2149 | День рождения, дата инвентаризации |
| DateTime | 4 байта | 1 секунда | 1970-2106 | Время покупки, регистрация |
| DateTime64(3) | 8 байт | 1 миллисекунда | 1900-2299 | Высокоточные логи |

```sql
-- ✅ ХОРОШО: Date для дня рождения (время не нужно)
birth_date Date  -- 2 байта

-- ❌ ПЛОХО: DateTime для дня рождения
birth_date DateTime  -- 4 байта, лишние 2 байта на каждую строку

-- ✅ ХОРОШО: DateTime для покупок
purchase_datetime DateTime  -- 2025-01-15 14:35:22

-- 🤔 DateTime64(3) если нужны миллисекунды (8 байт)
log_timestamp DateTime64(3)  -- 2025-01-15 14:35:22.384
```

---

### 6. Nullable - Использовать С Осторожностью

#### Как работает:
ClickHouse хранит NULL маску в отдельном файле:
- `data.bin` - данные
- `null.bin` - битовая маска NULL значений

#### Overhead:
- +1 байт на каждое значение
- Дополнительный файл на диске
- Медленнее запросы (нужно проверять null-маску)

#### Когда использовать:

```sql
-- ✅ ХОРОШО: Опциональные данные
manufacturer_name Nullable(String)  -- может отсутствовать

-- ❌ ПЛОХО: Всегда есть значение
customer_id Nullable(String)  -- ❌ НИКОГДА НЕ NULL!

-- ✅ АЛЬТЕРНАТИВА: Значение по умолчанию
manufacturer_name String DEFAULT ''  -- пустая строка вместо NULL
```

#### В проекте:
```sql
-- purchase_items: КБЖУ может отсутствовать для некоторых товаров
kbju_calories Nullable(Float32)  -- ✅ Корректно
kbju_protein Nullable(Float32)   -- ✅ Корректно

-- Альтернатива (если NULL = 0):
kbju_calories Float32 DEFAULT 0  -- ❌ Теряем информацию (0 ≠ "неизвестно")
```

---

### 7. Array - Массивы с LowCardinality

```sql
-- ❌ ПЛОХО: Array без LowCardinality
categories Array(String)  -- Повторяющиеся строки

-- ✅ ХОРОШО: Оптимизация повторяющихся элементов
categories Array(LowCardinality(String))
-- Экономия: ~80% если элементы массивов часто повторяются
```

#### Пример данных:
```sql
-- Магазин 1: ['🥖 Зерновые', '🥩 Мясо', '🥛 Молоко']
-- Магазин 2: ['🥖 Зерновые', '🥩 Мясо', '🥛 Молоко']  -- ❌ Дубликаты!
-- Магазин 3: ['🥖 Зерновые', '🍏 Фрукты']

-- С LowCardinality:
-- Словарь: {0: '🥖 Зерновые', 1: '🥩 Мясо', 2: '🥛 Молоко', 3: '🍏 Фрукты'}
-- Магазин 1: [0, 1, 2]
-- Магазин 2: [0, 1, 2]  -- ✅ Только индексы!
-- Магазин 3: [0, 3]
```

---

## 🎯 Индексы - Правильный Выбор Типа

### 1. **minmax** - Для Диапазонов

Хранит минимум и максимум значения в гранулах (chunks).

```sql
-- ✅ ОТЛИЧНО для дат
ALTER TABLE purchases ADD INDEX idx_datetime (purchase_datetime)
TYPE minmax GRANULARITY 4;

-- Запрос: WHERE purchase_datetime BETWEEN '2025-01-01' AND '2025-01-31'
-- ClickHouse пропустит гранулы где max < '2025-01-01' или min > '2025-01-31'
```

**Когда использовать:**
- ✅ Даты и время
- ✅ Числовые диапазоны
- ✅ LowCardinality поля (эффективно для категорий)

---

### 2. **set(N)** - Для Множеств

Хранит множество уникальных значений в гранулах.

```sql
-- ✅ ОТЛИЧНО для категорий
ALTER TABLE products ADD INDEX idx_group (group)
TYPE set(20) GRANULARITY 4;
-- set(20) = хранить до 20 уникальных значений на гранулу

-- Запрос: WHERE group = '🥖 Зерновые'
-- ClickHouse проверит: есть ли '🥖 Зерновые' в set гранулы
```

**Параметр N:**
- `set(20)` для 5-10 категорий
- `set(100)` для 50-100 городов
- `set(1000)` для >100 значений
- **Чем больше N, тем больше памяти на индекс**

---

### 3. **bloom_filter()** - Для Проверки Существования

Вероятностная структура данных (может давать false positive).

```sql
-- ✅ ОТЛИЧНО для поиска по ID
ALTER TABLE purchases ADD INDEX idx_customer (customer_id)
TYPE bloom_filter() GRANULARITY 4;

-- Запрос: WHERE customer_id = 'cus-1234'
-- Bloom filter быстро отсекает гранулы где точно НЕТ этого ID
-- False positive rate: ~2.5% (читаем лишние гранулы, но редко)
```

**Когда использовать:**
- ✅ Поиск по UUID, ID, хешам
- ✅ Проверка IN (customer_id IN ['cus-1', 'cus-2'])
- ❌ Диапазоны (>, <, BETWEEN) - используй minmax
- ❌ Сортировка (ORDER BY) - не помогает

---

### 4. **tokenbf_v1** - Для Полнотекстового Поиска

Bloom filter для токенов (слов) в тексте.

```sql
-- ✅ ОТЛИЧНО для поиска по названиям
ALTER TABLE products ADD INDEX idx_name (name)
TYPE tokenbf_v1(256, 2, 0) GRANULARITY 4;
-- Параметры: (размер bloom filter, число хеш-функций, seed)

-- Запрос: WHERE name LIKE '%молоко%'
-- Токенизация: "Молоко 3.2%" → ['молоко', '3', '2']
-- Проверка каждого токена через bloom filter
```

**Параметры:**
- `tokenbf_v1(256, 2, 0)` - стандартная конфигурация
- Первое число (256) - размер bloom filter (больше = точнее, но медленнее)
- Второе число (2) - число хеш-функций (2-3 оптимально)

---

## 📈 Оценка Экономии Памяти

### Пример: таблица `stores` (45 магазинов)

#### До оптимизации:
```sql
store_id String           -- ~15 байт/строка (с overhead)
store_name String         -- ~35 байт/строка
store_network String      -- ~30 байт/строка
location_country String   -- ~12 байт/строка
location_postal_code String -- ~14 байт/строка
...
ИТОГО: ~200 байт/строка × 45 = 9000 байт = 9 KB
```

#### После оптимизации:
```sql
store_id FixedString(7)                    -- 7 байт
store_name LowCardinality(String)          -- ~5 байт (индекс в словарь)
store_network LowCardinality(String)       -- ~1 байт (только 2 значения)
location_country LowCardinality(FixedString(12)) -- ~1 байт
location_postal_code FixedString(6)        -- 6 байт
...
ИТОГО: ~80 байт/строка × 45 = 3600 байт = 3.6 KB
```

**Экономия: 60% памяти**

---

### Пример: таблица `purchases` (200 покупок)

#### До оптимизации:
```sql
purchase_id String        -- ~40 байт (UUID)
customer_id String        -- ~15 байт
store_id String           -- ~15 байт
total_amount Float32      -- 4 байт
payment_method String     -- ~10 байт
...
ИТОГО: ~300 байт/строка × 200 = 60,000 байт = 60 KB
```

#### После оптимизации:
```sql
purchase_id String                      -- 40 байт (без изменений, UUID)
customer_id FixedString(8)              -- 8 байт
store_id FixedString(7)                 -- 7 байт
total_amount Decimal64(2)               -- 8 байт (было 4, но точнее)
payment_method LowCardinality(FixedString(4)) -- ~1 байт
...
ИТОГО: ~200 байт/строка × 200 = 40,000 байт = 40 KB
```

**Экономия: 33% памяти**

---

## 🚀 Рекомендации для Продакшена

### 1. **Partition Strategy**

```sql
-- ✅ ХОРОШО: Партиции по месяцам (для 5-10 лет данных)
PARTITION BY toYYYYMM(purchase_datetime)
-- 120 партиций за 10 лет

-- ❌ ПЛОХО: Партиции по дням
PARTITION BY toYYYYMMDD(purchase_datetime)
-- 3650 партиций за 10 лет (слишком много!)

-- ⚠️ Ограничение ClickHouse: < 1000 партиций на таблицу
```

### 2. **ORDER BY Strategy**

```sql
-- ✅ ОТЛИЧНО: Часто фильтруем по customer_id
ORDER BY (customer_id, purchase_datetime)

-- ✅ ОТЛИЧНО: Часто запрашиваем последние покупки
ORDER BY (purchase_datetime, customer_id)

-- ❌ ПЛОХО: ORDER BY только по первичному ключу
ORDER BY purchase_id  -- медленные запросы по customer_id
```

### 3. **Compression Codecs**

ClickHouse автоматически применяет LZ4 compression, но можно указать специфичные:

```sql
-- Для целых чисел с малым диапазоном
expiry_days UInt8 CODEC(Delta, LZ4)
-- Delta: хранит разницу между соседними значениями

-- Для float с малой вариативностью
kbju_calories Float32 CODEC(Gorilla, LZ4)
-- Gorilla: оптимизирован для time-series данных
```

---

## 📝 Чек-лист Перед Внедрением

- [ ] Заменить все `String` ID на `FixedString` где формат фиксирован
- [ ] Применить `LowCardinality` к категориальным полям (< 10k уникальных)
- [ ] Заменить `Float` на `Decimal` для всех денежных сумм
- [ ] Использовать `UInt8/UInt16` вместо `Int32` где диапазон известен
- [ ] `Date` вместо `DateTime` где время не нужно
- [ ] Минимизировать `Nullable` (использовать DEFAULT если возможно)
- [ ] Добавить `PARTITION BY` для больших таблиц
- [ ] Создать индексы для часто фильтруемых полей
- [ ] Проверить `ORDER BY` соответствует частым запросам

---

## 🧪 Тестирование После Оптимизации

```sql
-- 1. Проверить размер таблиц
SELECT
    table,
    formatReadableSize(sum(bytes_on_disk)) AS size_on_disk,
    sum(rows) AS total_rows,
    formatReadableSize(sum(bytes_on_disk) / sum(rows)) AS avg_row_size
FROM system.parts
WHERE database = 'pikcha_raw' AND active
GROUP BY table
ORDER BY table;

-- 2. Проверить использование индексов
SELECT
    query,
    ProfileEvents.Values[indexOf(ProfileEvents.Names, 'SelectedMarks')] AS selected_marks,
    ProfileEvents.Values[indexOf(ProfileEvents.Names, 'SelectedRows')] AS selected_rows
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query LIKE '%stores%'
ORDER BY event_time DESC
LIMIT 10;

-- 3. Сравнить скорость запросов
-- До и после оптимизации, используя EXPLAIN
EXPLAIN indexes = 1
SELECT * FROM stores WHERE store_network = 'Большая Пикча';
```

---

## ✅ Выводы

1. **FixedString** экономит ~40% памяти для фиксированных ID
2. **LowCardinality** экономит до ~90% для категориальных данных
3. **Decimal** критичен для денежных сумм (точность важнее размера)
4. **UInt8/UInt16** вместо Int32 экономит ~50-75% для маленьких чисел
5. **Правильные индексы** ускоряют запросы в 10-100x

### Итоговая экономия: 40-60% памяти без потери функциональности!
