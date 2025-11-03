#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Проверка данных в ClickHouse RAW и MART слоях
Сравнение количества записей, качества очистки данных
"""

import clickhouse_connect

# Настройки подключения
CLICKHOUSE_HOST = 'localhost'
CLICKHOUSE_PORT = 8123
CLICKHOUSE_USER = 'pikcha_user'
CLICKHOUSE_PASSWORD = 'pikcha_clickhouse_2025'


def create_clickhouse_client():
    """Создание клиента ClickHouse"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD
        )
        print("✅ Успешное подключение к ClickHouse")
        return client
    except Exception as e:
        print(f"❌ Ошибка подключения к ClickHouse: {e}")
        exit(1)


def check_database(client, database):
    """Проверка таблиц в базе данных"""
    print(f"\n{'='*80}")
    print(f"📊 База данных: {database}")
    print(f"{'='*80}")

    try:
        # Получаем список таблиц
        tables_query = f"""
        SELECT
            name,
            engine,
            total_rows,
            formatReadableSize(total_bytes) AS size
        FROM system.tables
        WHERE database = '{database}'
          AND engine NOT IN ('MaterializedView')
        ORDER BY name
        """

        result = client.query(tables_query)

        if result.row_count == 0:
            print(f"⚠️  Таблицы не найдены в базе данных '{database}'")
            return

        print(f"\n{'Таблица':<25} {'Engine':<20} {'Строк':<15} {'Размер':<15}")
        print("-" * 80)

        total_rows = 0
        for row in result.result_rows:
            name, engine, rows, size = row
            print(f"{name:<25} {engine:<20} {rows:<15} {size:<15}")
            total_rows += rows

        print("-" * 80)
        print(f"{'ИТОГО':<25} {'':<20} {total_rows:<15}")

        # Проверяем Materialized Views если это RAW база
        if database == 'pikcha_raw':
            print(f"\n📋 Materialized Views (RAW → MART):")
            mv_query = f"""
            SELECT name
            FROM system.tables
            WHERE database = '{database}'
              AND engine = 'MaterializedView'
            ORDER BY name
            """
            mv_result = client.query(mv_query)

            if mv_result.row_count > 0:
                for row in mv_result.result_rows:
                    print(f"  ✓ {row[0]}")
            else:
                print("  ⚠️  Materialized Views не найдены")

    except Exception as e:
        print(f"❌ Ошибка проверки базы данных '{database}': {e}")


def compare_raw_vs_mart(client):
    """Сравнение количества записей RAW vs MART"""
    print(f"\n{'='*80}")
    print(f"🔄 Сравнение RAW vs MART")
    print(f"{'='*80}")

    tables = [
        ('stores', 'stores'),
        ('products', 'products'),
        ('customers', 'customers'),
        ('purchases', 'purchases'),
        ('purchase_items', 'purchase_items')
    ]

    print(f"\n{'Таблица':<20} {'RAW строк':<15} {'MART строк':<15} {'Разница':<15} {'Потеря %':<15} {'Статус':<10}")
    print("-" * 95)

    all_ok = True

    for raw_table, mart_table in tables:
        try:
            # Количество в RAW
            raw_count = client.command(f"SELECT count() FROM pikcha_raw.{raw_table}")

            # Количество в MART
            mart_count = client.command(f"SELECT count() FROM pikcha_mart.{mart_table}")

            # Разница и процент потерь
            diff = raw_count - mart_count
            loss_pct = round((diff * 100.0 / raw_count), 2) if raw_count > 0 else 0

            # Статус
            if diff == 0:
                status = "✅ OK"
            elif loss_pct < 5:
                status = "✅ OK"  # До 5% потерь - норма (дубликаты)
            elif loss_pct < 20:
                status = "⚠️ WARN"  # 5-20% - предупреждение
                all_ok = False
            else:
                status = "❌ ERROR"  # >20% - ошибка
                all_ok = False

            print(f"{raw_table:<20} {raw_count:<15} {mart_count:<15} {diff:<15} {loss_pct:<15.2f} {status:<10}")

        except Exception as e:
            print(f"{raw_table:<20} {'ERROR':<15} {'ERROR':<15} {'ERROR':<15} {'ERROR':<15} ❌ {e}")
            all_ok = False

    print("-" * 95)

    if all_ok:
        print("\n✅ Все таблицы в норме!")
    else:
        print("\n⚠️ Обнаружены проблемы с некоторыми таблицами")


def check_duplicates(client):
    """Проверка дубликатов в RAW слое"""
    print(f"\n{'='*80}")
    print(f"🔍 Проверка дубликатов в RAW")
    print(f"{'='*80}")

    checks = [
        ("stores", "store_id"),
        ("products", "id"),
        ("customers", "customer_id"),
        ("purchases", "purchase_id"),
    ]

    print(f"\n{'Таблица':<20} {'Всего строк':<15} {'Уникальных':<15} {'Дубликатов':<15} {'Дублей %':<15} {'Статус':<10}")
    print("-" * 95)

    for table, id_column in checks:
        try:
            query = f"""
            SELECT
                count() AS total,
                count(DISTINCT {id_column}) AS unique_count,
                count() - count(DISTINCT {id_column}) AS duplicates,
                round((count() - count(DISTINCT {id_column})) * 100.0 / count(), 2) AS dup_pct
            FROM pikcha_raw.{table}
            """

            result = client.query(query)
            row = result.result_rows[0]
            total, unique, duplicates, dup_pct = row

            # Статус
            if dup_pct == 0:
                status = "✅ OK"
            elif dup_pct < 5:
                status = "✅ OK"  # До 5% - норма
            elif dup_pct < 20:
                status = "⚠️ WARN"  # 5-20% - внимание
            elif dup_pct < 50:
                status = "⚠️ HIGH"  # 20-50% - много дубликатов
            else:
                status = "❌ CRITICAL"  # >50% - критично

            print(f"{table:<20} {total:<15} {unique:<15} {duplicates:<15} {dup_pct:<15.2f} {status:<10}")

        except Exception as e:
            print(f"{table:<20} {'ERROR':<15} {'ERROR':<15} {'ERROR':<15} {'ERROR':<15} ❌")

    print("-" * 95)
    print("\n💡 Норма: до 5% дубликатов (at-least-once delivery Kafka)")
    print("⚠️  Если >20% дубликатов - проверить генератор данных")
    print("❌ Если >50% дубликатов - проверить Kafka Consumer offset commit")


def check_data_cleaning(client):
    """Проверка качества очистки данных в MART"""
    print(f"\n{'='*80}")
    print(f"🧹 Проверка качества очистки данных")
    print(f"{'='*80}")

    checks = []

    # 1. Проверка конвертации birth_date: String → Date
    print("\n1️⃣ Конвертация birth_date (String → Date):")
    try:
        raw_query = "SELECT count() FROM pikcha_raw.customers WHERE birth_date != ''"
        mart_query = "SELECT count() FROM pikcha_mart.customers WHERE birth_date IS NOT NULL"

        raw_count = client.command(raw_query)
        mart_count = client.command(mart_query)

        status = "✅" if mart_count > 0 else "❌"
        print(f"   {status} RAW: {raw_count} строк | MART: {mart_count} строк")

        if mart_count == 0 and raw_count > 0:
            print(f"   ❌ ОШИБКА: Все даты рождения стали NULL при конвертации")
        elif mart_count < raw_count * 0.8:
            print(f"   ⚠️  ВНИМАНИЕ: Потеряно >20% записей при конвертации")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")

    # 2. Проверка конвертации registration_date: String → DateTime
    print("\n2️⃣ Конвертация registration_date (String → DateTime):")
    try:
        raw_query = "SELECT count() FROM pikcha_raw.customers WHERE registration_date != ''"
        mart_query = "SELECT count() FROM pikcha_mart.customers WHERE registration_date IS NOT NULL"

        raw_count = client.command(raw_query)
        mart_count = client.command(mart_query)

        status = "✅" if mart_count > 0 else "❌"
        print(f"   {status} RAW: {raw_count} строк | MART: {mart_count} строк")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")

    # 3. Проверка конвертации purchase_datetime: String → DateTime
    print("\n3️⃣ Конвертация purchase_datetime (String → DateTime):")
    try:
        raw_query = "SELECT count() FROM pikcha_raw.purchases WHERE purchase_datetime != ''"
        mart_query = "SELECT count() FROM pikcha_mart.purchases WHERE purchase_datetime IS NOT NULL"

        raw_count = client.command(raw_query)
        mart_count = client.command(mart_query)

        status = "✅" if mart_count > 0 else "❌"
        print(f"   {status} RAW: {raw_count} строк | MART: {mart_count} строк")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")

    # 4. Проверка lowercase в названиях магазинов
    print("\n4️⃣ Проверка lowercase (названия магазинов):")
    try:
        query = """
        SELECT
            sum(if(store_name = lower(store_name), 1, 0)) AS lowercase_count,
            count() AS total_count
        FROM pikcha_mart.stores
        """
        result = client.query(query)
        lowercase_count, total_count = result.result_rows[0]

        if lowercase_count == total_count:
            print(f"   ✅ Все названия в lowercase: {lowercase_count}/{total_count}")
        else:
            print(f"   ⚠️  Не все названия в lowercase: {lowercase_count}/{total_count}")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")

    # 5. Проверка пустых ID (должны быть отфильтрованы)
    print("\n5️⃣ Проверка пустых ID (должны быть отфильтрованы MV):")
    try:
        empty_stores = client.command("SELECT count() FROM pikcha_mart.stores WHERE store_id = ''")
        empty_products = client.command("SELECT count() FROM pikcha_mart.products WHERE id = ''")
        empty_customers = client.command("SELECT count() FROM pikcha_mart.customers WHERE customer_id = ''")

        if empty_stores == 0 and empty_products == 0 and empty_customers == 0:
            print(f"   ✅ Пустых ID не найдено")
        else:
            print(f"   ⚠️  Найдены пустые ID:")
            if empty_stores > 0:
                print(f"      - stores: {empty_stores}")
            if empty_products > 0:
                print(f"      - products: {empty_products}")
            if empty_customers > 0:
                print(f"      - customers: {empty_customers}")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")

    # 6. Проверка валидации цен (должны быть > 0)
    print("\n6️⃣ Проверка валидации цен (price > 0):")
    try:
        zero_price = client.command("SELECT count() FROM pikcha_mart.products WHERE price <= 0")

        if zero_price == 0:
            print(f"   ✅ Все цены > 0")
        else:
            print(f"   ⚠️  Найдено {zero_price} товаров с ценой <= 0")
    except Exception as e:
        print(f"   ❌ Ошибка проверки: {e}")


def show_sample_data(client):
    """Показать примеры данных из MART"""
    print(f"\n{'='*80}")
    print(f"📄 Примеры данных из MART")
    print(f"{'='*80}")

    # Пример покупок из MART
    print("\n💳 Примеры покупок (MART):")
    try:
        query = """
        SELECT
            purchase_id,
            customer_first_name,
            customer_last_name,
            store_name,
            total_amount,
            payment_method,
            purchase_datetime
        FROM pikcha_mart.purchases
        LIMIT 5
        """
        result = client.query(query)

        if result.row_count > 0:
            print(f"\n{'ID':<38} {'Покупатель':<20} {'Магазин':<20} {'Сумма':<10} {'Оплата':<15} {'Дата':<20}")
            print("-" * 130)

            for row in result.result_rows:
                purchase_id, first_name, last_name, store_name, amount, payment, dt = row
                customer_name = f"{first_name} {last_name}"
                print(f"{purchase_id:<38} {customer_name:<20} {store_name[:18]:<20} {amount:<10.2f} {payment:<15} {str(dt):<20}")
        else:
            print("   ⚠️  Нет данных в таблице purchases")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")

    # Пример магазинов из MART
    print("\n🏪 Примеры магазинов (MART):")
    try:
        query = """
        SELECT
            store_id,
            store_name,
            store_network,
            location_city,
            last_inventory_date
        FROM pikcha_mart.stores
        LIMIT 5
        """
        result = client.query(query)

        if result.row_count > 0:
            print(f"\n{'ID':<15} {'Название':<25} {'Сеть':<20} {'Город':<15} {'Инвентаризация':<15}")
            print("-" * 100)

            for row in result.result_rows:
                store_id, name, network, city, inventory_date = row
                print(f"{store_id:<15} {name[:23]:<25} {network[:18]:<20} {city[:13]:<15} {str(inventory_date):<15}")
        else:
            print("   ⚠️  Нет данных в таблице stores")
    except Exception as e:
        print(f"   ❌ Ошибка: {e}")


def main():
    print("=" * 80)
    print("ПРОВЕРКА ДАННЫХ CLICKHOUSE")
    print("Архитектура: RAW (сырые из Kafka) → MART (очищенные через MV)")
    print("=" * 80)

    client = create_clickhouse_client()

    # 1. Проверяем структуру баз данных
    check_database(client, 'pikcha_raw')
    check_database(client, 'pikcha_mart')

    # 2. Сравниваем количество записей RAW vs MART
    compare_raw_vs_mart(client)

    # 3. Проверяем дубликаты в RAW
    check_duplicates(client)

    # 4. Проверяем качество очистки данных
    check_data_cleaning(client)

    # 5. Показываем примеры данных
    show_sample_data(client)

    print("\n" + "=" * 80)
    print("✅ ПРОВЕРКА ЗАВЕРШЕНА")
    print("=" * 80)
    print("\n💡 Для детального мониторинга дубликатов запустите:")
    print("   docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user \\")
    print("     --password pikcha_clickhouse_2025 --queries-file /scripts/8_monitor_duplicates.sql")


if __name__ == "__main__":
    main()
