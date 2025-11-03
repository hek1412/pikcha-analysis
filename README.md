# 🛒 Проект "Пикча" - Аналитическая Система для Сети Магазинов

Комплексная аналитическая система для сети продуктовых магазинов "Пикча" с полным ETL пайплайном: от генерации данных до построения витрины с признаками покупательского поведения.

## 📋 Описание

Система состоит из 4 основных задач:

- **Задача 1**: Создание RAW слоя в ClickHouse (загрузка данных из NoSQL через Kafka)
- **Задача 2**: ETL процесс RAW → MART с автоматической очисткой данных (Materialized Views)
- **Задача 3**: Построение витрины признаков на PySpark (30 признаков покупательского поведения)
- **Задача 4**: Оркестрация через Airflow с автоматическим расписанием (10:00 ежедневно)

## 🏗️ Архитектура

```
JSON Files → MongoDB → Kafka (с шифрованием) → ClickHouse RAW →
→ ClickHouse MART (MV) → PySpark ETL → MinIO S3 → Grafana
                                        ↑
                                    Airflow
```

### Технологический стек:

- **NoSQL**: MongoDB 6.0
- **Очередь сообщений**: Apache Kafka 7.4.0
- **Хранилище данных**: ClickHouse 23.8
- **Обработка данных**: PySpark 3.5.0
- **Оркестрация**: Apache Airflow 2.7.0
- **Объектное хранилище**: MinIO (S3-совместимое)
- **Визуализация**: Grafana 10.1.0
- **Контейнеризация**: Docker & Docker Compose

## 📁 Структура Проекта

```
claude-vsc-DE/
├── docker-compose.yml          # Docker Compose с всеми сервисами
├── requirements.txt            # Python зависимости
├── Dockerfile.pyspark         # Dockerfile для PySpark
├── config/
│   ├── clickhouse/
│   │   └── users.xml          # Конфигурация пользователей ClickHouse
│   └── grafana/
│       └── datasources/
│           └── clickhouse.yml # Автоподключение ClickHouse к Grafana
├── data/                      # Сгенерированные JSON файлы
│   ├── stores/               # 45 магазинов
│   ├── products/             # 100 товаров
│   ├── customers/            # 45+ покупателей
│   └── purchases/            # 200+ покупок
├── scripts/
│   ├── 1_generate_data.py                       # Генератор данных
│   ├── 2_load_to_mongodb.py                     # Загрузка JSON → MongoDB
│   ├── 3_kafka_producer.py                      # MongoDB → Kafka (с шифрованием)
│   ├── 4_kafka_consumer.py                      # Kafka → ClickHouse RAW
│   ├── 5_clickhouse_raw_tables.sql              # Создание RAW таблиц
│   ├── 5_clickhouse_raw_tables_OPTIMIZED.sql    # ⚡ ОПТИМИЗИРОВАННАЯ версия (экономия 40-60% памяти)
│   ├── 6_clickhouse_mart_tables.sql             # Создание MART таблиц
│   ├── 7_data_cleaning_mv.sql                   # Materialized Views для очистки
│   └── 8_pyspark_features.py                    # PySpark ETL (30 признаков)
├── docs/
│   └── CLICKHOUSE_DATA_TYPES_ANALYSIS.md        # 📊 Полный анализ типов данных ClickHouse
├── dags/
│   └── pikcha_daily_etl.py                      # Airflow DAG (10:00 ежедневно)
└── output/                                      # Результаты PySpark
```

## 🚀 Быстрый Старт

### Предварительные требования

- Docker Desktop установлен и запущен
- Python 3.11+ (для локального запуска скриптов)
- Минимум 8GB RAM
- Минимум 20GB свободного места на диске

### Шаг 1: Установка Python зависимостей

```bash
pip install -r requirements.txt
```

### Шаг 2: Запуск всех сервисов

```bash
docker-compose build 
docker-compose up -d
```

Проверка статуса:
```bash
docker-compose ps
```

Должны быть запущены:
- `pikcha-mongodb` (порт 27017)
- `pikcha-zookeeper` (порт 2181)
- `pikcha-kafka` (порт 9092)
- `pikcha-clickhouse` (порты 8123, 9999)
- `pikcha-grafana` (порт 3000)
- `pikcha-minio` (порты 9000, 9001)
- `pikcha-postgres` (порт 5432)
- `pikcha-airflow-webserver` (порт 8080)
- `pikcha-airflow-scheduler`

### Шаг 3: Генерация тестовых данных

```bash
python scripts/1_generate_data.py
```

Результат:
- 45 JSON файлов магазинов (`data/stores/`)
- 100 JSON файлов товаров (`data/products/`)
- 45 JSON файлов покупателей (`data/customers/`)
- 200 JSON файлов покупок (`data/purchases/`)

### Шаг 4: Загрузка данных в MongoDB

```bash
python scripts/2_load_to_mongodb.py
```

Проверка:
```bash
docker exec pikcha-mongodb mongosh -u pikcha_admin -p pikcha_password_2025 --authenticationDatabase admin --eval "use pikcha_data; db.stores.countDocuments()"
```

### Шаг 5: Создание таблиц в ClickHouse

<!-- ```bash
# Подключение к ClickHouse
docker exec -it pikcha-clickhouse clickhouse-client

# Выполнение SQL скриптов
\i /var/lib/clickhouse/scripts/5_clickhouse_raw_tables_OPTIMIZED.sql
\i /var/lib/clickhouse/scripts/6_clickhouse_mart_tables.sql
```
# Вместо базового скрипта
docker exec -it pikcha-clickhouse clickhouse-client < scripts/5_clickhouse_raw_tables.sql

# Используйте оптимизированный:
docker exec -it pikcha-clickhouse clickhouse-client < scripts/5_clickhouse_raw_tables_OPTIMIZED.sql -->

Или через HTTP API:
```bash
cat scripts/5_clickhouse_raw_tables_OPTIMIZED.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
cat scripts/6_clickhouse_mart_tables.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
```
# 1. Удалить оптимизированные таблицы
```bash
docker exec pikcha-clickhouse clickhouse-client --query "DROP DATABASE IF EXISTS pikcha_raw;"
docker exec pikcha-clickhouse clickhouse-client --query "DROP DATABASE IF EXISTS pikcha_mart;"
```

### Шаг 6: Запуск Kafka Producer

```bash
python scripts/3_kafka_producer.py
```

Этот скрипт:
- Читает данные из MongoDB
- Шифрует телефоны и email (Base64)
- Нормализует телефоны к формату `+7XXXXXXXXXX` (из любых вариантов: `8 (903) 123-45-67`, `+7 903 123-45-67` и т.д.)
- Нормализует email (lowercase, trim)
- Отправляет в Kafka топики: `pikcha-stores`, `pikcha-products`, `pikcha-customers`, `pikcha-purchases`, `pikcha-purchase-items`

### Шаг 7: Запуск Kafka Consumer

```bash
python scripts/4_kafka_consumer.py
```

Загружает данные из Kafka в ClickHouse RAW таблицы.

Проверка:
```bash
docker exec -it pikcha-clickhouse clickhouse-client --query "SELECT count() FROM pikcha_raw.purchases"
```

### Шаг 8: Создание Materialized Views для очистки

```bash
cat scripts/7_data_cleaning_mv.sql | docker exec -i pikcha-clickhouse clickhouse-client --multiquery
```

Materialized Views автоматически очищают данные:
- Удаляют дубликаты
- Фильтруют пустые и NULL значения
- Проверяют адекватность дат
- Приводят строки к lowercase

Проверка:
```bash
docker exec -it pikcha-clickhouse clickhouse-client --query "SELECT count() FROM pikcha_mart.purchases_clean"
```

### Шаг 9: Запуск PySpark ETL

```bash
python scripts/8_pyspark_features.py
```

Вычисляет 30 признаков покупательского поведения для каждого покупателя.

Результат: `output/customer_features.csv`

### Шаг 10: Настройка Grafana

1. Откройте Grafana: http://localhost:3000
2. Логин: `pikcha_admin` / Пароль: `grafana_admin_2025`
3. ClickHouse datasource уже настроен автоматически (`ClickHouse-Pikcha`)
4. Создайте дашборд с панелями:

**Панель 1: Количество магазинов**
```sql
SELECT count() as total_stores FROM pikcha_raw.stores
```

**Панель 2: Количество покупок**
```sql
SELECT count() as total_purchases FROM pikcha_raw.purchases
```

**Панель 3: Топ-10 магазинов по количеству покупок**
```sql
SELECT
    store_name,
    count() as purchases_count
FROM pikcha_raw.purchases
GROUP BY store_name
ORDER BY purchases_count DESC
LIMIT 10
```

**Панель 4: Процент дубликатов (для алертинга)**
```sql
SELECT
    count() - count(DISTINCT store_id) as duplicates,
    round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) as duplicate_percentage
FROM pikcha_raw.stores
```

Настройте алерт: если `duplicate_percentage > 50` → отправить в Telegram.

### Шаг 11: Запуск Airflow DAG

1. Откройте Airflow: http://localhost:8080
2. Логин: `pikcha_admin` / Пароль: `airflow_admin_2025`
3. Найдите DAG `pikcha_daily_etl`
4. Включите DAG (toggle справа)
5. Запустите вручную (кнопка "Trigger DAG") или дождитесь 10:00

DAG выполнит полный цикл:
1. MongoDB → Kafka
2. Kafka → ClickHouse RAW
3. Проверка качества данных
4. Проверка MART слоя (MV работают автоматически)
5. PySpark ETL (вычисление признаков)
6. Загрузка результата в MinIO S3
7. Вывод финальной статистики

### Шаг 12: Проверка результата в MinIO

1. Откройте MinIO Console: http://localhost:9001
2. Логин: `pikcha_minio_admin` / Пароль: `minio_password_2025`
3. Перейдите в bucket `pikcha-analytics`
4. Найдите файл `analytic_result_YYYY_MM_DD.csv`

## ⚡ Оптимизация ClickHouse

### Оптимизированные Типы Данных

Проект включает **две версии** SQL схемы для ClickHouse RAW:

1. **`5_clickhouse_raw_tables.sql`** - базовая версия (для простоты понимания)
2. **`5_clickhouse_raw_tables_OPTIMIZED.sql`** - оптимизированная версия (**рекомендуется для продакшена**)

### Ключевые Оптимизации

| Оптимизация | Экономия | Применение |
|-------------|----------|------------|
| `FixedString` вместо `String` | ~40% | ID, телефоны, штрих-коды |
| `LowCardinality(String)` | до 90% | Категории, города, статусы |
| `Decimal32/64(2)` вместо `Float` | 0%* но точнее | **Денежные суммы** (устранение ошибок округления) |
| `UInt8/UInt16` вместо `Int32` | ~50-75% | Маленькие числа (количество, дни) |
| `Date` вместо `DateTime` | ~50% | Даты без времени |

\* *Decimal может быть больше Float, но критично важен для финансовых данных*

### Итоговая Экономия: **40-60% памяти**

### Примеры Оптимизаций

```sql
-- ❌ Было
store_id String                    -- ~15 байт
store_network String               -- ~30 байт
price Float32                      -- 4 байт (ошибки округления!)
expiry_days Int32                  -- 4 байта для 5-30

-- ✅ Стало
store_id FixedString(7)            -- 7 байт (экономия 53%)
store_network LowCardinality(String)  -- ~1 байт (экономия 97%)
price Decimal32(2)                 -- 4 байта (точность для денег!)
expiry_days UInt8                  -- 1 байт (экономия 75%)
```

### 📊 Подробный Анализ

Полный анализ с обоснованием каждого типа данных: [docs/CLICKHOUSE_DATA_TYPES_ANALYSIS.md](docs/CLICKHOUSE_DATA_TYPES_ANALYSIS.md)

Документ включает:
- Детальное обоснование каждого типа данных
- Сравнение String vs FixedString vs LowCardinality
- Проблемы Float для денежных сумм и решение через Decimal
- Выбор правильных индексов (minmax, set, bloom_filter, tokenbf_v1)
- Оценка экономии памяти с примерами расчетов
- Рекомендации для партиционирования и ORDER BY

---

## 🔐 Безопасность

### Шифрование персональных данных

Все телефоны и email шифруются Base64 перед загрузкой в ClickHouse:

```python
import base64
encrypted = base64.b64encode("test@example.com".encode('utf-8')).decode('utf-8')
# Результат: dGVzdEBleGFtcGxlLmNvbQ==
```

Для расшифровки:
```python
decrypted = base64.b64decode(encrypted).decode('utf-8')
```

### Нормализация данных

**Телефоны** приводятся к единому формату `+7XXXXXXXXXX`:
```python
# Примеры:
"+7 (903) 123-45-67"  → "+79031234567"
"8 (903) 123-45-67"   → "+79031234567"
"89031234567"         → "+79031234567"
```

**Email** приводятся к lowercase и убираются пробелы:
```python
"User@Example.COM  " → "user@example.com"
```

### Учетные данные

| Сервис | Пользователь | Пароль |
|--------|-------------|--------|
| MongoDB | `pikcha_admin` | `pikcha_password_2025` |
| ClickHouse | `pikcha_user` | `pikcha_clickhouse_2025` |
| Grafana | `pikcha_admin` | `grafana_admin_2025` |
| Airflow | `pikcha_admin` | `airflow_admin_2025` |
| MinIO | `pikcha_minio_admin` | `minio_password_2025` |
| PostgreSQL (Airflow) | `airflow` | `airflow` |

**⚠️ В продакшене обязательно измените все пароли!**

## 📊 Признаки Покупательского Поведения

PySpark ETL вычисляет 30 признаков:

| № | Признак | Описание |
|---|---------|----------|
| 1 | `bought_milk_last_30d` | Покупал молочные продукты за последние 30 дней |
| 2 | `bought_fruits_last_14d` | Покупал фрукты за последние 14 дней |
| 3 | `not_bought_veggies_14d` | Не покупал овощи за последние 14 дней |
| 4 | `recurrent_buyer` | >2 покупок за последние 30 дней |
| 5 | `inactive_14_30` | Не покупал 14-30 дней |
| 6 | `new_customer` | Зарегистрирован <30 дней назад |
| 7 | `delivery_user` | Пользовался доставкой |
| 8 | `organic_preference` | Купил органический продукт |
| 9 | `bulk_buyer` | Средняя корзина >1000₽ |
| 10 | `low_cost_buyer` | Средняя корзина <200₽ |
| 11 | `buys_bakery` | Покупал хлеб/выпечку |
| 12 | `loyal_customer` | Карта лояльности + ≥3 покупки |
| 13 | `multicity_buyer` | Покупки в разных городах |
| 14 | `bought_meat_last_week` | Покупал мясо/рыбу за неделю |
| 15 | `night_shopper` | Покупки после 20:00 |
| 16 | `morning_shopper` | Покупки до 10:00 |
| 17 | `prefers_cash` | ≥70% оплат наличными |
| 18 | `prefers_card` | ≥70% оплат картой |
| 19 | `weekend_shopper` | ≥60% покупок в выходные |
| 20 | `weekday_shopper` | ≥60% покупок в будни |
| 21 | `single_item_buyer` | ≥50% покупок с 1 товаром |
| 22 | `varied_shopper` | Покупал ≥4 категории |
| 23 | `store_loyal` | Ходит в один магазин |
| 24 | `switching_store` | Ходит в разные магазины |
| 25 | `family_shopper` | Среднее кол-во позиций ≥4 |
| 26 | `early_bird` | Покупки 12:00-15:00 |
| 27 | `no_purchases` | Нет покупок (только регистрация) |
| 28 | `recent_high_spender` | >2000₽ за последние 7 дней |
| 29 | `fruit_lover` | ≥3 покупки фруктов за 30 дней |
| 30 | `vegetarian_profile` | Не купил мясо за 90 дней |

## 🧪 Тестирование

### Проверка данных в ClickHouse

```sql
-- Количество записей в RAW
SELECT 'stores' as table, count() as cnt FROM pikcha_raw.stores
UNION ALL
SELECT 'products', count() FROM pikcha_raw.products
UNION ALL
SELECT 'customers', count() FROM pikcha_raw.customers
UNION ALL
SELECT 'purchases', count() FROM pikcha_raw.purchases;

-- Количество записей в MART
SELECT 'stores_clean' as table, count() as cnt FROM pikcha_mart.stores_clean
UNION ALL
SELECT 'products_clean', count() FROM pikcha_mart.products_clean
UNION ALL
SELECT 'customers_clean', count() FROM pikcha_mart.customers_clean
UNION ALL
SELECT 'purchases_clean', count() FROM pikcha_mart.purchases_clean;

-- Проверка дубликатов
SELECT
    count() as total,
    count(DISTINCT store_id) as unique_stores,
    count() - count(DISTINCT store_id) as duplicates
FROM pikcha_raw.stores;
```

### Проверка Kafka топиков

```bash
# Список топиков
docker exec pikcha-kafka kafka-topics --list --bootstrap-server localhost:9092

# Количество сообщений в топике
docker exec pikcha-kafka kafka-run-class kafka.tools.GetOffsetShell \
    --broker-list localhost:9092 \
    --topic pikcha-stores
```

## 🐛 Устранение Неполадок

### MongoDB не запускается

```bash
docker-compose logs mongodb
docker-compose down -v
docker-compose up -d mongodb
```

### ClickHouse не принимает подключения

```bash
docker exec -it pikcha-clickhouse clickhouse-client
# Проверка пользователей
SELECT name, host_ip FROM system.users;
```

### Kafka Consumer не получает сообщения

```bash
# Проверка consumer groups
docker exec pikcha-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# Проверка lag
docker exec pikcha-kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --group pikcha-consumer-pikcha-stores --describe
```

### Airflow DAG не запускается

```bash
docker-compose logs airflow-scheduler
docker-compose logs airflow-webserver

# Проверка DAG на ошибки
docker exec pikcha-airflow-webserver airflow dags list-import-errors
```

## 📝 Критерии Выполнения

### ✅ Задача 1
- [x] Генератор создает: 45 магазинов, 100 товаров, 45+ покупателей, 200+ покупок
- [x] Все JSON загружены в MongoDB
- [x] Kafka передает данные в ClickHouse RAW
- [x] Телефоны и email зашифрованы Base64
- [x] Телефоны нормализованы к единому формату `+7XXXXXXXXXX`
- [x] Email нормализованы (lowercase, trim)
- [x] Дашборд в Grafana показывает правильные счетчики

### ✅ Задача 2
- [x] Materialized View для автоматической очистки данных
- [x] SQL скрипт проверяет: дубликаты, NULL, пустые строки, даты, lowercase
- [x] Telegram алерт при >50% дубликатов (настраивается в Grafana)

### ✅ Задача 3
- [x] PySpark ETL процесс
- [x] Реализованы все 30 признаков
- [x] Данные берутся из ClickHouse MART

### ✅ Задача 4
- [x] Airflow DAG с расписанием 10:00
- [x] Полная перезагрузка данных (все данные заново)
- [x] Результат загружается в MinIO S3 в формате CSV
- [x] Имя файла: `analytic_result_YYYY_MM_DD.csv`

## 📚 Дополнительные Ресурсы

- [ClickHouse Documentation](https://clickhouse.com/docs)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [Airflow Documentation](https://airflow.apache.org/docs/)
- [Grafana Documentation](https://grafana.com/docs/)

## 🤝 Авторы

Проект разработан для демонстрации полного цикла Data Engineering:
- Генерация данных
- Загрузка в NoSQL
- Стриминг через Kafka
- Хранение в OLAP (ClickHouse)
- ETL с PySpark
- Оркестрация с Airflow
- Визуализация в Grafana

## 📄 Лицензия

MIT License

---

**🎉 Успешного запуска!**



3) Создал скрипт мониторинга дубликатов 8_monitor_duplicates.sql
Что дает алерт о >50% дубликатов:
КРИТИЧНОСТЬ 1: Проблема в Kafka
>50% дубликатов = Consumer читает одно сообщение несколько раз
Причины:
Не работает offset commit - Consumer не сохраняет позицию чтения
at-least-once delivery - Kafka гарантирует доставку минимум 1 раз
Перезапуск Consumer - читает с начала топика
Действия:
Проверить enable_auto_commit=True в Consumer
Проверить group_id - уникальный для каждого Consumer
Проверить логи Kafka - есть ли rebalancing
КРИТИЧНОСТЬ 2: Проблема генерации данных
Дубликаты в MongoDB → дубликаты в Kafka → дубликаты в RAW
Причины:
Генератор создает неуникальные ID
MongoDB содержит дубликаты
Действия:
Проверить уникальность ID в scripts/1_generate_data.py
Проверить MongoDB: db.stores.aggregate([{$group: {_id: "$store_id", count: {$sum: 1}}}, {$match: {count: {$gt: 1}}}])
НЕ КРИТИЧНО: Нормальная ситуация
5-20% дубликатов = нормально для at-least-once Kafka
Причина:
Kafka гарантирует доставку минимум раз
При сбоях Consumer может повторно прочитать сообщение
Действия:
Ничего - ReplacingMergeTree в MART удалит дубликаты
Примеры запросов из скрипта:
-- Проверка дубликатов в RAW
SELECT
    'stores_raw' AS table_name,
    count() AS total_records,
    count(DISTINCT store_id) AS unique_records,
    count() - count(DISTINCT store_id) AS duplicate_records,
    round((count() - count(DISTINCT store_id)) * 100.0 / count(), 2) AS duplicate_percentage
FROM pikcha_raw.stores;

-- Алерт с рекомендациями
SELECT
    table_name,
    duplicate_percentage,
    CASE
        WHEN duplicate_percentage > 50 THEN 'CRITICAL: Проверить Kafka offset commit'
        WHEN duplicate_percentage > 20 THEN 'WARNING: Проверить генератор данных'
        ELSE 'OK'
    END AS alert_level
FROM ...




    host='pikcha-clickhouse',
    port=8123,
