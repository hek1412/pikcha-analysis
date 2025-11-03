#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kafka Consumer: Kafka → ClickHouse RAW
Читает данные из Kafka топиков и записывает в ClickHouse RAW таблицы
Использует batch insert для производительности
"""

import json
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import clickhouse_connect

# Настройки подключения
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']
CLICKHOUSE_HOST = 'localhost'
CLICKHOUSE_PORT = 8123
CLICKHOUSE_USER = 'pikcha_user'
CLICKHOUSE_PASSWORD = 'pikcha_clickhouse_2025'
CLICKHOUSE_DATABASE = 'pikcha_raw'

# Маппинг топиков на таблицы
TOPICS_TO_TABLES = {
    "pikcha-stores": "stores",
    "pikcha-products": "products",
    "pikcha-customers": "customers",
    "pikcha-purchases": "purchases",
    "pikcha-purchase-items": "purchase_items"
}

# Размер батча для вставки
BATCH_SIZE = 100


def create_clickhouse_client():
    """Создание клиента ClickHouse"""
    try:
        client = clickhouse_connect.get_client(
            host=CLICKHOUSE_HOST,
            port=CLICKHOUSE_PORT,
            username=CLICKHOUSE_USER,
            password=CLICKHOUSE_PASSWORD,
            database=CLICKHOUSE_DATABASE
        )
        print("✅ Успешное подключение к ClickHouse")
        return client
    except Exception as e:
        print(f"❌ Ошибка подключения к ClickHouse: {e}")
        print(f"Убедитесь, что ClickHouse запущен и созданы таблицы")
        exit(1)


def insert_batch_to_clickhouse(client, table, batch):
    """Batch insert в ClickHouse"""
    if not batch:
        return 0

    try:
        # Преобразуем batch в список списков (values)
        columns = list(batch[0].keys())
        values = [[row.get(col) for col in columns] for row in batch]

        # Вставка
        client.insert(table, values, column_names=columns)
        return len(batch)
    except Exception as e:
        print(f"⚠️  Ошибка вставки в таблицу {table}: {e}")
        return 0


def consume_topic(consumer, topic, client, table_name, max_messages=None):
    """
    Чтение сообщений из топика и запись в ClickHouse
    max_messages: максимальное количество сообщений (None = все)
    """
    print(f"\n📥 Чтение из топика '{topic}'...")

    batch = []
    total_inserted = 0
    messages_count = 0

    try:
        for message in consumer:
            try:
                data = json.loads(message.value.decode('utf-8'))
                batch.append(data)
                messages_count += 1

                # Batch insert
                if len(batch) >= BATCH_SIZE:
                    inserted = insert_batch_to_clickhouse(client, table_name, batch)
                    total_inserted += inserted
                    print(f"  ✓ Вставлено {inserted} записей в {table_name} (всего: {total_inserted})")
                    batch = []

                # Ограничение по количеству сообщений
                if max_messages and messages_count >= max_messages:
                    break

            except json.JSONDecodeError as e:
                print(f"⚠️  Ошибка парсинга сообщения: {e}")
            except Exception as e:
                print(f"⚠️  Ошибка обработки сообщения: {e}")

        # Вставляем остаток batch
        if batch:
            inserted = insert_batch_to_clickhouse(client, table_name, batch)
            total_inserted += inserted
            print(f"  ✓ Вставлено {inserted} записей в {table_name} (финальный batch)")

    except KeyboardInterrupt:
        print("\n⚠️  Прервано пользователем")
        # Вставляем остаток
        if batch:
            inserted = insert_batch_to_clickhouse(client, table_name, batch)
            total_inserted += inserted

    print(f"✅ Топик '{topic}' → таблица '{table_name}': {total_inserted} записей")
    return total_inserted


def get_topic_message_count(consumer, topic):
    """Получение количества сообщений в топике"""
    try:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            return 0

        count = 0
        for partition in partitions:
            tp = TopicPartition(topic, partition)
            consumer.assign([tp])
            consumer.seek_to_beginning(tp)
            beginning = consumer.position(tp)
            consumer.seek_to_end(tp)
            end = consumer.position(tp)
            count += (end - beginning)

        return count
    except Exception as e:
        print(f"⚠️  Ошибка подсчета сообщений в топике {topic}: {e}")
        return 0


def main():
    print("=" * 60)
    print("KAFKA CONSUMER: Kafka → ClickHouse RAW")
    print("=" * 60)

    # Подключение к ClickHouse
    clickhouse_client = create_clickhouse_client()

    # Статистика
    total_records = 0

    # Обработка каждого топика
    for topic, table in TOPICS_TO_TABLES.items():
        print(f"\n[{list(TOPICS_TO_TABLES.keys()).index(topic)+1}/{len(TOPICS_TO_TABLES)}] Обработка топика '{topic}'")

        # Создаем consumer для каждого топика
        try:
            consumer = KafkaConsumer(
                topic,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',  # Читаем с начала
                enable_auto_commit=True,
                group_id=f'pikcha-consumer-{topic}',
                value_deserializer=lambda x: x,  # Оставляем bytes, декодируем сами
                consumer_timeout_ms=10000  # Таймаут 10 сек (если нет новых сообщений)
            )

            # Читаем и записываем
            inserted = consume_topic(consumer, topic, clickhouse_client, table, max_messages=None)
            total_records += inserted

            consumer.close()

        except KafkaError as e:
            print(f"❌ Ошибка Kafka для топика {topic}: {e}")
        except Exception as e:
            print(f"❌ Ошибка обработки топика {topic}: {e}")

    # Итоговая статистика
    print("\n" + "=" * 60)
    print("KAFKA CONSUMER ЗАВЕРШЕН")
    print("=" * 60)
    print(f"\n📊 Всего записей в ClickHouse: {total_records}")

    # Проверка данных в ClickHouse
    print("\nПроверка данных в ClickHouse RAW:")
    try:
        for table in TOPICS_TO_TABLES.values():
            result = clickhouse_client.command(f"SELECT count() FROM {table}")
            print(f"  - {table}: {result} записей")
    except Exception as e:
        print(f"⚠️  Ошибка проверки данных: {e}")


if __name__ == "__main__":
    from kafka import TopicPartition  # Для подсчета сообщений
    main()
