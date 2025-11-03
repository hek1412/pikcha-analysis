#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Kafka Producer: MongoDB → Kafka
Читает данные из MongoDB, применяет трансформации и отправляет в Kafka топики
Трансформации:
- Шифрование Base64 для phone и email
- Нормализация телефонов к единому формату +7XXXXXXXXXX
- Нормализация email (lowercase, trim)
- Разворачивание вложенных JSON в плоскую структуру
"""

import base64
import re
import json
from kafka import KafkaProducer
from kafka.errors import KafkaError
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure

# Настройки подключения
MONGODB_URI = "mongodb://pikcha_admin:pikcha_password_2025@localhost:27017/"
DATABASE_NAME = "pikcha_data"
KAFKA_BOOTSTRAP_SERVERS = ['localhost:9092']

# Маппинг коллекций MongoDB на топики Kafka
TOPICS_MAP = {
    "stores": "pikcha-stores",
    "products": "pikcha-products",
    "customers": "pikcha-customers",
    "purchases": "pikcha-purchases"
}


def encrypt_base64(value):
    """Шифрование строки в Base64"""
    if value is None or value == "":
        return ""
    try:
        return base64.b64encode(value.encode('utf-8')).decode('utf-8')
    except Exception as e:
        print(f"⚠️  Ошибка шифрования '{value}': {e}")
        return ""


def normalize_phone(phone):
    """
    Нормализация телефона к формату +7XXXXXXXXXX
    Примеры:
    - +7 (903) 123-45-67 → +79031234567
    - 8 (903) 123-45-67 → +79031234567
    - 89031234567 → +79031234567
    """
    if phone is None:
        return ""
    # Убираем все кроме цифр
    digits_only = re.sub(r'[^\d]', '', phone)

    # Если номер начинается с 8, меняем на 7
    if digits_only.startswith('8') and len(digits_only) == 11:
        digits_only = '7' + digits_only[1:]

    # Если номер уже начинается с 7 и длина 11, добавляем +
    if digits_only.startswith('7') and len(digits_only) == 11:
        return '+' + digits_only

    # Если что-то пошло не так, возвращаем как есть
    return '+' + digits_only if digits_only else ""


def normalize_email(email):
    """Нормализация email: lowercase и trim"""
    if email is None:
        return ""
    return email.strip().lower()


def flatten_store(store):
    """Разворачивание вложенной структуры магазина"""
    return {
        "store_id": store.get("store_id", ""),
        "store_name": store.get("store_name", ""),
        "store_network": store.get("store_network", ""),
        "store_type_description": store.get("store_type_description", ""),
        "type": store.get("type", ""),
        "categories": store.get("categories", []),

        # Manager (с шифрованием)
        "manager_name": store.get("manager", {}).get("name", ""),
        "manager_phone": encrypt_base64(normalize_phone(store.get("manager", {}).get("phone", ""))),
        "manager_email": encrypt_base64(normalize_email(store.get("manager", {}).get("email", ""))),

        # Location
        "location_country": store.get("location", {}).get("country", ""),
        "location_city": store.get("location", {}).get("city", ""),
        "location_street": store.get("location", {}).get("street", ""),
        "location_house": store.get("location", {}).get("house", ""),
        "location_postal_code": store.get("location", {}).get("postal_code", ""),
        "location_latitude": store.get("location", {}).get("coordinates", {}).get("latitude", 0.0),
        "location_longitude": store.get("location", {}).get("coordinates", {}).get("longitude", 0.0),

        # Opening hours
        "opening_hours_mon_fri": store.get("opening_hours", {}).get("mon_fri", ""),
        "opening_hours_sat": store.get("opening_hours", {}).get("sat", ""),
        "opening_hours_sun": store.get("opening_hours", {}).get("sun", ""),

        "accepts_online_orders": store.get("accepts_online_orders", False),
        "delivery_available": store.get("delivery_available", False),
        "warehouse_connected": store.get("warehouse_connected", False),
        "last_inventory_date": store.get("last_inventory_date", "")
    }


def flatten_product(product):
    """Разворачивание вложенной структуры товара"""
    return {
        "id": product.get("id", ""),
        "name": product.get("name", ""),
        "group": product.get("group", ""),
        "description": product.get("description", ""),

        # KBJU
        "kbju_calories": product.get("kbju", {}).get("calories", 0.0),
        "kbju_protein": product.get("kbju", {}).get("protein", 0.0),
        "kbju_fat": product.get("kbju", {}).get("fat", 0.0),
        "kbju_carbohydrates": product.get("kbju", {}).get("carbohydrates", 0.0),

        "price": product.get("price", 0.0),
        "unit": product.get("unit", ""),
        "origin_country": product.get("origin_country", ""),
        "expiry_days": product.get("expiry_days", 0),
        "is_organic": product.get("is_organic", False),
        "barcode": product.get("barcode", ""),

        # Manufacturer
        "manufacturer_name": product.get("manufacturer", {}).get("name", ""),
        "manufacturer_country": product.get("manufacturer", {}).get("country", ""),
        "manufacturer_website": product.get("manufacturer", {}).get("website", ""),
        "manufacturer_inn": product.get("manufacturer", {}).get("inn", "")
    }


def flatten_customer(customer):
    """Разворачивание вложенной структуры покупателя (с шифрованием)"""
    return {
        "customer_id": customer.get("customer_id", ""),
        "first_name": customer.get("first_name", ""),
        "last_name": customer.get("last_name", ""),
        "email": encrypt_base64(normalize_email(customer.get("email", ""))),
        "phone": encrypt_base64(normalize_phone(customer.get("phone", ""))),
        "birth_date": customer.get("birth_date", ""),
        "gender": customer.get("gender", ""),
        "registration_date": customer.get("registration_date", ""),
        "is_loyalty_member": customer.get("is_loyalty_member", False),
        "loyalty_card_number": customer.get("loyalty_card_number", ""),

        # Purchase location
        "purchase_location_store_id": customer.get("purchase_location", {}).get("store_id", ""),
        "purchase_location_store_name": customer.get("purchase_location", {}).get("store_name", ""),
        "purchase_location_store_network": customer.get("purchase_location", {}).get("store_network", ""),
        "purchase_location_store_type_description": customer.get("purchase_location", {}).get("store_type_description", ""),
        "purchase_location_country": customer.get("purchase_location", {}).get("country", ""),
        "purchase_location_city": customer.get("purchase_location", {}).get("city", ""),
        "purchase_location_street": customer.get("purchase_location", {}).get("street", ""),
        "purchase_location_house": customer.get("purchase_location", {}).get("house", ""),
        "purchase_location_postal_code": customer.get("purchase_location", {}).get("postal_code", ""),

        # Delivery address
        "delivery_address_country": customer.get("delivery_address", {}).get("country", ""),
        "delivery_address_city": customer.get("delivery_address", {}).get("city", ""),
        "delivery_address_street": customer.get("delivery_address", {}).get("street", ""),
        "delivery_address_house": customer.get("delivery_address", {}).get("house", ""),
        "delivery_address_apartment": customer.get("delivery_address", {}).get("apartment", ""),
        "delivery_address_postal_code": customer.get("delivery_address", {}).get("postal_code", ""),

        # Preferences
        "preferences_preferred_language": customer.get("preferences", {}).get("preferred_language", ""),
        "preferences_preferred_payment_method": customer.get("preferences", {}).get("preferred_payment_method", ""),
        "preferences_receive_promotions": customer.get("preferences", {}).get("receive_promotions", False)
    }


def flatten_purchase(purchase):
    """
    Разворачивание вложенной структуры покупки
    Возвращает tuple: (основная покупка, список items)
    """
    main_purchase = {
        "purchase_id": purchase.get("purchase_id", ""),

        # Customer info (с шифрованием)
        "customer_id": purchase.get("customer", {}).get("customer_id", ""),
        "customer_first_name": purchase.get("customer", {}).get("first_name", ""),
        "customer_last_name": purchase.get("customer", {}).get("last_name", ""),
        "customer_email": encrypt_base64(normalize_email(purchase.get("customer", {}).get("email", ""))),
        "customer_phone": encrypt_base64(normalize_phone(purchase.get("customer", {}).get("phone", ""))),
        "customer_is_loyalty_member": purchase.get("customer", {}).get("is_loyalty_member", False),
        "customer_loyalty_card_number": purchase.get("customer", {}).get("loyalty_card_number", ""),

        # Store info
        "store_id": purchase.get("store", {}).get("store_id", ""),
        "store_name": purchase.get("store", {}).get("store_name", ""),
        "store_network": purchase.get("store", {}).get("store_network", ""),
        "store_type_description": purchase.get("store", {}).get("store_type_description", ""),
        "store_location_country": purchase.get("store", {}).get("location", {}).get("country", ""),
        "store_location_city": purchase.get("store", {}).get("location", {}).get("city", ""),
        "store_location_street": purchase.get("store", {}).get("location", {}).get("street", ""),
        "store_location_house": purchase.get("store", {}).get("location", {}).get("house", ""),
        "store_location_postal_code": purchase.get("store", {}).get("location", {}).get("postal_code", ""),
        "store_location_latitude": purchase.get("store", {}).get("location", {}).get("coordinates", {}).get("latitude", 0.0),
        "store_location_longitude": purchase.get("store", {}).get("location", {}).get("coordinates", {}).get("longitude", 0.0),

        "total_amount": purchase.get("total_amount", 0.0),
        "payment_method": purchase.get("payment_method", ""),
        "is_delivery": purchase.get("is_delivery", False),

        # Delivery address
        "delivery_address_country": purchase.get("delivery_address", {}).get("country", ""),
        "delivery_address_city": purchase.get("delivery_address", {}).get("city", ""),
        "delivery_address_street": purchase.get("delivery_address", {}).get("street", ""),
        "delivery_address_house": purchase.get("delivery_address", {}).get("house", ""),
        "delivery_address_apartment": purchase.get("delivery_address", {}).get("apartment", ""),
        "delivery_address_postal_code": purchase.get("delivery_address", {}).get("postal_code", ""),

        "purchase_datetime": purchase.get("purchase_datetime", "")
    }

    # Разворачиваем items (массив товаров)
    items = []
    for item in purchase.get("items", []):
        item_flat = {
            "purchase_id": purchase.get("purchase_id", ""),
            "product_id": item.get("product_id", ""),
            "name": item.get("name", ""),
            "category": item.get("category", ""),
            "quantity": item.get("quantity", 0),
            "unit": item.get("unit", ""),
            "price_per_unit": item.get("price_per_unit", 0.0),
            "total_price": item.get("total_price", 0.0),

            # KBJU (опционально)
            "kbju_calories": item.get("kbju", {}).get("calories") if item.get("kbju") else None,
            "kbju_protein": item.get("kbju", {}).get("protein") if item.get("kbju") else None,
            "kbju_fat": item.get("kbju", {}).get("fat") if item.get("kbju") else None,
            "kbju_carbohydrates": item.get("kbju", {}).get("carbohydrates") if item.get("kbju") else None,

            # Manufacturer (опционально)
            "manufacturer_name": item.get("manufacturer", {}).get("name") if item.get("manufacturer") else None,
            "manufacturer_country": item.get("manufacturer", {}).get("country") if item.get("manufacturer") else None,
            "manufacturer_website": item.get("manufacturer", {}).get("website") if item.get("manufacturer") else None,
            "manufacturer_inn": item.get("manufacturer", {}).get("inn") if item.get("manufacturer") else None
        }
        items.append(item_flat)

    return main_purchase, items


def connect_to_mongodb():
    """Подключение к MongoDB"""
    try:
        client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=5000)
        client.admin.command('ping')
        print("✅ Успешное подключение к MongoDB")
        return client
    except ConnectionFailure as e:
        print(f"❌ Ошибка подключения к MongoDB: {e}")
        exit(1)


def create_kafka_producer():
    """Создание Kafka Producer"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
            acks='all',  # Подтверждение от всех реплик
            retries=3,
            max_in_flight_requests_per_connection=1
        )
        print("✅ Kafka Producer создан")
        return producer
    except KafkaError as e:
        print(f"❌ Ошибка создания Kafka Producer: {e}")
        exit(1)


def send_to_kafka(producer, topic, data):
    """Отправка данных в Kafka топик"""
    try:
        future = producer.send(topic, value=data)
        record_metadata = future.get(timeout=10)
        return True
    except KafkaError as e:
        print(f"⚠️  Ошибка отправки в Kafka: {e}")
        return False


def main():
    print("=" * 60)
    print("KAFKA PRODUCER: MongoDB → Kafka")
    print("=" * 60)

    # Подключения
    mongo_client = connect_to_mongodb()
    db = mongo_client[DATABASE_NAME]
    producer = create_kafka_producer()

    total_sent = 0

    # === 1. Загрузка магазинов ===
    print("\n[1/4] Обработка магазинов...")
    stores = list(db.stores.find())
    sent_count = 0
    for store in stores:
        flat_store = flatten_store(store)
        if send_to_kafka(producer, TOPICS_MAP["stores"], flat_store):
            sent_count += 1
    print(f"✅ Отправлено {sent_count}/{len(stores)} магазинов в топик '{TOPICS_MAP['stores']}'")
    total_sent += sent_count

    # === 2. Загрузка товаров ===
    print("\n[2/4] Обработка товаров...")
    products = list(db.products.find())
    sent_count = 0
    for product in products:
        flat_product = flatten_product(product)
        if send_to_kafka(producer, TOPICS_MAP["products"], flat_product):
            sent_count += 1
    print(f"✅ Отправлено {sent_count}/{len(products)} товаров в топик '{TOPICS_MAP['products']}'")
    total_sent += sent_count

    # === 3. Загрузка покупателей ===
    print("\n[3/4] Обработка покупателей...")
    customers = list(db.customers.find())
    sent_count = 0
    for customer in customers:
        flat_customer = flatten_customer(customer)
        if send_to_kafka(producer, TOPICS_MAP["customers"], flat_customer):
            sent_count += 1
    print(f"✅ Отправлено {sent_count}/{len(customers)} покупателей в топик '{TOPICS_MAP['customers']}'")
    total_sent += sent_count

    # === 4. Загрузка покупок (purchases + items) ===
    print("\n[4/4] Обработка покупок...")
    purchases = list(db.purchases.find())
    sent_purchases = 0
    sent_items = 0

    for purchase in purchases:
        main_purchase, items = flatten_purchase(purchase)

        # Отправляем основную покупку
        if send_to_kafka(producer, TOPICS_MAP["purchases"], main_purchase):
            sent_purchases += 1

        # Отправляем items в отдельный топик
        for item in items:
            if send_to_kafka(producer, "pikcha-purchase-items", item):
                sent_items += 1

    print(f"✅ Отправлено {sent_purchases}/{len(purchases)} покупок в топик '{TOPICS_MAP['purchases']}'")
    print(f"✅ Отправлено {sent_items} items в топик 'pikcha-purchase-items'")
    total_sent += sent_purchases + sent_items

    # Завершение
    producer.flush()
    producer.close()
    mongo_client.close()

    print("\n" + "=" * 60)
    print("KAFKA PRODUCER ЗАВЕРШЕН")
    print("=" * 60)
    print(f"\n📊 Всего отправлено: {total_sent} сообщений")
    print(f"\nТопики:")
    print(f"  - {TOPICS_MAP['stores']}: {len(stores)} сообщений")
    print(f"  - {TOPICS_MAP['products']}: {len(products)} сообщений")
    print(f"  - {TOPICS_MAP['customers']}: {len(customers)} сообщений")
    print(f"  - {TOPICS_MAP['purchases']}: {sent_purchases} сообщений")
    print(f"  - pikcha-purchase-items: {sent_items} сообщений")


if __name__ == "__main__":
    main()
