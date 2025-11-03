#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Загрузчик JSON файлов в MongoDB
Читает все JSON из директорий data/* и загружает в соответствующие коллекции
"""

import os
import json
from pymongo import MongoClient
from pymongo.errors import BulkWriteError, ConnectionFailure

# Настройки подключения к MongoDB
MONGODB_URI = "mongodb://pikcha_admin:pikcha_password_2025@localhost:27017/"
DATABASE_NAME = "pikcha_data"

# Маппинг директорий на коллекции
COLLECTIONS_MAP = {
    "data/stores": "stores",
    "data/products": "products",
    "data/customers": "customers",
    "data/purchases": "purchases"
}


def connect_to_mongodb():
    """Подключение к MongoDB"""
    try:
        client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000)
        # Проверка подключения
        client.admin.command('ping')
        print("✅ Успешное подключение к MongoDB")
        return client
    except ConnectionFailure as e:
        print(f"❌ Ошибка подключения к MongoDB: {e}")
        print("Убедитесь, что MongoDB запущен: docker-compose up -d mongodb")
        exit(1)


def load_json_files(directory):
    """Загрузка всех JSON файлов из директории"""
    data = []
    if not os.path.exists(directory):
        print(f"⚠️  Директория {directory} не найдена")
        return data

    files = [f for f in os.listdir(directory) if f.endswith('.json')]
    for filename in files:
        filepath = os.path.join(directory, filename)
        try:
            with open(filepath, 'r', encoding='utf-8') as f:
                doc = json.load(f)
                data.append(doc)
        except json.JSONDecodeError as e:
            print(f"⚠️  Ошибка парсинга {filepath}: {e}")
        except Exception as e:
            print(f"⚠️  Ошибка чтения {filepath}: {e}")

    return data


def insert_data_to_collection(collection, data, collection_name):
    """Вставка данных в коллекцию MongoDB"""
    if not data:
        print(f"⚠️  Нет данных для загрузки в коллекцию '{collection_name}'")
        return

    try:
        # Удаляем старые данные (для повторной загрузки)
        collection.delete_many({})

        # Массовая вставка
        result = collection.insert_many(data, ordered=False)
        print(f"✅ Загружено {len(result.inserted_ids)} документов в коллекцию '{collection_name}'")
    except BulkWriteError as e:
        print(f"⚠️  Частичная загрузка в '{collection_name}': {e.details['nInserted']} из {len(data)}")
    except Exception as e:
        print(f"❌ Ошибка загрузки в '{collection_name}': {e}")


def main():
    print("=" * 60)
    print("ЗАГРУЗЧИК JSON → MONGODB")
    print("=" * 60)

    # Подключение к MongoDB
    client = connect_to_mongodb()
    db = client[DATABASE_NAME]

    # Загрузка данных по каждой коллекции
    total_loaded = 0
    for directory, collection_name in COLLECTIONS_MAP.items():
        print(f"\n[{list(COLLECTIONS_MAP.keys()).index(directory)+1}/{len(COLLECTIONS_MAP)}] Загрузка из {directory}...")

        # Читаем JSON файлы
        data = load_json_files(directory)

        if data:
            # Загружаем в MongoDB
            collection = db[collection_name]
            insert_data_to_collection(collection, data, collection_name)
            total_loaded += len(data)
        else:
            print(f"⚠️  Пропуск {collection_name} - нет данных")

    # Вывод статистики
    print("\n" + "=" * 60)
    print("ЗАГРУЗКА ЗАВЕРШЕНА")
    print("=" * 60)
    print(f"\nСтатистика MongoDB:")
    print(f"  📦 Магазинов: {db.stores.count_documents({})}")
    print(f"  🛒 Товаров: {db.products.count_documents({})}")
    print(f"  👤 Покупателей: {db.customers.count_documents({})}")
    print(f"  🧾 Покупок: {db.purchases.count_documents({})}")
    print(f"\n  📊 Всего документов: {total_loaded}")

    # Закрытие соединения
    client.close()
    print("\n✅ Соединение с MongoDB закрыто")


if __name__ == "__main__":
    main()
