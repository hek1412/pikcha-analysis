#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Генератор данных для проекта "Пикча"
Генерирует:
- 45 магазинов (30 "Большая Пикча" + 15 "Маленькая Пикча")
- 100 товаров (по 20 на каждую из 5 категорий)
- 45 покупателей (минимум по 1 на магазин)
- 200+ покупок
"""

import os
import json
import random
import uuid
from datetime import datetime, timedelta
from faker import Faker

fake = Faker("ru_RU")

# Создание директорий
os.makedirs("data/stores", exist_ok=True)
os.makedirs("data/products", exist_ok=True)
os.makedirs("data/customers", exist_ok=True)
os.makedirs("data/purchases", exist_ok=True)

# Категории продуктов
categories = [
    "🥖 Зерновые и хлебобулочные изделия",
    "🥩 Мясо, рыба, яйца и бобовые",
    "🥛 Молочные продукты",
    "🍏 Фрукты и ягоды",
    "🥦 Овощи и зелень"
]

# Справочник товаров (по 20 на категорию)
product_catalog = {
    "🥖 Зерновые и хлебобулочные изделия": [
        ("Хлеб ржаной", "Традиционный ржаной хлеб", "булка", (180, 250)),
        ("Батон нарезной", "Белый хлеб для бутербродов", "булка", (50, 80)),
        ("Булочка с маком", "Сдобная булочка с маковой начинкой", "шт", (30, 50)),
        ("Круассан классический", "Французская выпечка из слоеного теста", "шт", (80, 120)),
        ("Багет французский", "Длинный хрустящий батон", "шт", (90, 150)),
        ("Лаваш армянский", "Тонкий пресный хлеб", "упаковка", (60, 100)),
        ("Хлеб бородинский", "Заварной ржаной хлеб", "булка", (70, 110)),
        ("Булка сдобная", "Мягкая сладкая булка", "шт", (40, 70)),
        ("Слойка с яблоком", "Слоеное пирожное с яблочной начинкой", "шт", (50, 90)),
        ("Рогалик с повидлом", "Сладкий рогалик", "шт", (35, 60)),
        ("Хлеб белый", "Классический белый хлеб", "булка", (45, 75)),
        ("Хлебцы ржаные", "Хрустящие хлебцы для диеты", "упаковка", (80, 130)),
        ("Кекс ванильный", "Сладкий кекс с ванилью", "шт", (120, 180)),
        ("Бублики традиционные", "Русские баранки", "упаковка", (70, 110)),
        ("Печенье овсяное", "Домашнее овсяное печенье", "упаковка", (90, 150)),
        ("Пряники медовые", "Мягкие медовые пряники", "упаковка", (100, 160)),
        ("Вафли шоколадные", "Хрустящие вафли с шоколадом", "упаковка", (110, 170)),
        ("Торт бисквитный", "Классический бисквитный торт", "шт", (450, 750)),
        ("Пирожное эклер", "Заварное пирожное с кремом", "шт", (80, 130)),
        ("Маффин шоколадный", "Американский кекс с шоколадом", "шт", (90, 140))
    ],
    "🥩 Мясо, рыба, яйца и бобовые": [
        ("Куриная грудка", "Филе куриной грудки охлажденное", "кг", (280, 380)),
        ("Говядина вырезка", "Мраморная говядина премиум", "кг", (650, 950)),
        ("Свинина корейка", "Свиная корейка для жарки", "кг", (380, 520)),
        ("Фарш говяжий", "Охлажденный говяжий фарш", "кг", (320, 450)),
        ("Филе лосося", "Охлажденное филе атлантического лосося", "кг", (890, 1250)),
        ("Тунец консервированный", "Кусочки тунца в собственном соку", "банка", (150, 220)),
        ("Яйца куриные С1", "Свежие куриные яйца категории С1", "10 шт", (80, 120)),
        ("Фасоль красная", "Консервированная красная фасоль", "банка", (70, 110)),
        ("Горох зеленый", "Консервированный зеленый горошек", "банка", (60, 95)),
        ("Чечевица красная", "Сухая красная чечевица", "упаковка", (120, 180)),
        ("Минтай филе", "Замороженное филе минтая", "кг", (220, 320)),
        ("Креветки королевские", "Замороженные очищенные креветки", "упаковка", (450, 650)),
        ("Мидии в ракушках", "Замороженные мидии", "упаковка", (280, 420)),
        ("Бедро куриное", "Куриное бедро без кости", "кг", (230, 330)),
        ("Колбаса докторская", "Вареная колбаса ГОСТ", "кг", (380, 520)),
        ("Сосиски молочные", "Молочные сосиски высшего сорта", "упаковка", (180, 260)),
        ("Индейка филе", "Филе индейки охлажденное", "кг", (420, 580)),
        ("Утиная грудка", "Магре утиное", "кг", (680, 920)),
        ("Нут сухой", "Турецкий горох", "упаковка", (140, 200)),
        ("Соя текстурированная", "Соевое мясо для вегетарианцев", "упаковка", (160, 240))
    ],
    "🥛 Молочные продукты": [
        ("Молоко 3.2%", "Пастеризованное молоко", "л", (70, 110)),
        ("Кефир 2.5%", "Кисломолочный напиток", "л", (65, 100)),
        ("Творог 5%", "Творог из коровьего молока", "упаковка", (80, 130)),
        ("Сметана 20%", "Натуральная сметана", "упаковка", (90, 140)),
        ("Масло сливочное 82.5%", "Натуральное сливочное масло", "упаковка", (180, 260)),
        ("Йогурт питьевой", "Йогурт с фруктовым наполнителем", "бутылка", (50, 85)),
        ("Ряженка 4%", "Топленое молоко заквашенное", "л", (70, 110)),
        ("Сыр российский", "Твердый сыр", "кг", (450, 650)),
        ("Сыр моцарелла", "Мягкий итальянский сыр", "упаковка", (180, 280)),
        ("Сыр пармезан", "Твердый итальянский сыр", "кг", (890, 1200)),
        ("Творожок глазированный", "Сырок в шоколадной глазури", "шт", (30, 55)),
        ("Сливки 20%", "Питьевые сливки", "упаковка", (110, 170)),
        ("Простокваша", "Кисломолочный продукт", "л", (60, 95)),
        ("Айран", "Кисломолочный напиток с солью", "бутылка", (55, 90)),
        ("Сулугуни", "Рассольный сыр", "кг", (520, 720)),
        ("Брынза", "Рассольный сыр из овечьего молока", "кг", (480, 680)),
        ("Плавленый сырок", "Плавленый сыр Дружба", "упаковка", (70, 115)),
        ("Молоко топленое", "Топленое молоко в бутылке", "л", (80, 125)),
        ("Бифидок", "Бифидокефир обогащенный", "л", (75, 115)),
        ("Творожная масса с изюмом", "Сладкая творожная масса", "упаковка", (95, 145))
    ],
    "🍏 Фрукты и ягоды": [
        ("Яблоки Голден", "Сладкие желтые яблоки", "кг", (90, 150)),
        ("Груши Конференция", "Сочные зеленые груши", "кг", (120, 180)),
        ("Бананы", "Спелые бананы из Эквадора", "кг", (80, 130)),
        ("Апельсины", "Сладкие апельсины", "кг", (110, 170)),
        ("Мандарины", "Сочные мандарины без косточек", "кг", (130, 200)),
        ("Киви", "Зеленый киви", "кг", (180, 280)),
        ("Виноград зеленый", "Виноград без косточек", "кг", (220, 350)),
        ("Клубника свежая", "Сладкая клубника", "упаковка", (280, 450)),
        ("Малина свежая", "Лесная малина", "упаковка", (320, 500)),
        ("Черника свежая", "Лесная черника", "упаковка", (380, 580)),
        ("Гранат", "Спелый сочный гранат", "кг", (180, 280)),
        ("Хурма", "Сладкая хурма Королек", "кг", (150, 240)),
        ("Ананас", "Спелый золотой ананас", "шт", (180, 290)),
        ("Манго", "Тропический фрукт манго", "шт", (150, 250)),
        ("Авокадо", "Спелое авокадо Хаас", "шт", (120, 190)),
        ("Персики", "Сочные персики", "кг", (180, 280)),
        ("Нектарины", "Гладкие персики", "кг", (170, 270)),
        ("Слива", "Синяя слива", "кг", (110, 180)),
        ("Черешня", "Сладкая черешня", "кг", (450, 680)),
        ("Голубика замороженная", "Замороженная лесная голубика", "упаковка", (280, 420))
    ],
    "🥦 Овощи и зелень": [
        ("Картофель", "Молодой картофель мытый", "кг", (35, 60)),
        ("Морковь", "Свежая морковь", "кг", (40, 70)),
        ("Лук репчатый", "Желтый репчатый лук", "кг", (30, 55)),
        ("Капуста белокочанная", "Свежая капуста", "кг", (35, 60)),
        ("Огурцы свежие", "Парниковые огурцы", "кг", (120, 180)),
        ("Помидоры", "Красные томаты", "кг", (140, 220)),
        ("Перец болгарский", "Сладкий перец", "кг", (180, 280)),
        ("Баклажаны", "Синие баклажаны", "кг", (110, 170)),
        ("Кабачки", "Молодые кабачки", "кг", (80, 130)),
        ("Брокколи", "Свежая брокколи", "кг", (180, 280)),
        ("Цветная капуста", "Белая цветная капуста", "кг", (120, 190)),
        ("Шпинат", "Свежий шпинат в упаковке", "упаковка", (90, 145)),
        ("Салат айсберг", "Хрустящий салат", "шт", (70, 115)),
        ("Руккола", "Свежая руккола", "упаковка", (80, 130)),
        ("Чеснок", "Озимый чеснок", "кг", (180, 280)),
        ("Свекла", "Столовая свекла", "кг", (40, 70)),
        ("Редис", "Красный редис", "пучок", (45, 75)),
        ("Зеленый лук", "Свежий зеленый лук", "пучок", (35, 60)),
        ("Укроп", "Свежая зелень укропа", "пучок", (30, 55)),
        ("Петрушка", "Свежая петрушка", "пучок", (35, 60))
    ]
}

store_networks = [("Большая Пикча", 30), ("Маленькая Пикча", 15)]
stores = []

print("=" * 60)
print("ГЕНЕРАТОР ДАННЫХ ДЛЯ ПРОЕКТА 'ПИКЧА'")
print("=" * 60)

# === 1. Генерация магазинов ===
print("\n[1/4] Генерация магазинов...")
for network, count in store_networks:
    for i in range(count):
        store_id = f"str-{len(stores)+1:02}"
        city = fake.city()
        store = {
            "store_id": store_id,
            "store_name": f"{network} — Магазин на {fake.street_name()}",
            "store_network": network,
            "store_type_description": f"{'Супермаркет более 200 кв.м.' if network == 'Большая Пикча' else 'Магазин у дома менее 100 кв.м.'} Входит в сеть из {count} магазинов.",
            "type": "offline",
            "categories": categories,
            "manager": {
                "name": fake.name(),
                "phone": fake.phone_number(),
                "email": fake.email()
            },
            "location": {
                "country": "Россия",
                "city": city,
                "street": fake.street_name(),
                "house": str(fake.building_number()),
                "postal_code": fake.postcode(),
                "coordinates": {
                    "latitude": float(fake.latitude()),
                    "longitude": float(fake.longitude())
                }
            },
            "opening_hours": {
                "mon_fri": "09:00-21:00",
                "sat": "10:00-20:00",
                "sun": "10:00-18:00"
            },
            "accepts_online_orders": True,
            "delivery_available": True,
            "warehouse_connected": random.choice([True, False]),
            "last_inventory_date": datetime.now().strftime("%Y-%m-%d")
        }
        stores.append(store)
        with open(f"data/stores/{store_id}.json", "w", encoding="utf-8") as f:
            json.dump(store, f, ensure_ascii=False, indent=2)

print(f"✅ Создано {len(stores)} магазинов:")
print(f"   - Большая Пикча: 30")
print(f"   - Маленькая Пикча: 15")

# === 2. Генерация товаров (100 штук - по 20 на категорию) ===
print("\n[2/4] Генерация товаров...")
products = []
product_counter = 1000

for category, items in product_catalog.items():
    for item_name, description, unit, price_range in items:
        product = {
            "id": f"prd-{product_counter:04}",
            "name": item_name,
            "group": category,
            "description": description,
            "kbju": {
                "calories": round(random.uniform(50, 400), 1),
                "protein": round(random.uniform(0.5, 25), 1),
                "fat": round(random.uniform(0.1, 20), 1),
                "carbohydrates": round(random.uniform(0.5, 60), 1)
            },
            "price": round(random.uniform(price_range[0], price_range[1]), 2),
            "unit": unit,
            "origin_country": random.choice(["Россия", "Беларусь", "Казахстан"]),
            "expiry_days": random.randint(5, 30),
            "is_organic": random.choice([True, False]),
            "barcode": fake.ean(length=13),
            "manufacturer": {
                "name": fake.company(),
                "country": "Россия",
                "website": f"https://{fake.domain_name()}",
                "inn": fake.bothify(text='##########')
            }
        }
        products.append(product)
        with open(f"data/products/{product['id']}.json", "w", encoding="utf-8") as f:
            json.dump(product, f, ensure_ascii=False, indent=2)
        product_counter += 1

print(f"✅ Создано {len(products)} товаров:")
for cat in categories:
    count = len(product_catalog[cat])
    print(f"   - {cat}: {count}")

# === 3. Генерация покупателей (минимум 1 на магазин = 45) ===
print("\n[3/4] Генерация покупателей...")
customers = []
for store in stores:
    customer_id = f"cus-{1000 + len(customers):04}"
    customer = {
        "customer_id": customer_id,
        "first_name": fake.first_name(),
        "last_name": fake.last_name(),
        "email": fake.email(),
        "phone": fake.phone_number(),
        "birth_date": fake.date_of_birth(minimum_age=18, maximum_age=70).isoformat(),
        "gender": random.choice(["male", "female"]),
        "registration_date": (datetime.now() - timedelta(days=random.randint(0, 365))).isoformat(),
        "is_loyalty_member": random.choice([True, False]),
        "loyalty_card_number": f"LOYAL-{uuid.uuid4().hex[:10].upper()}",
        "purchase_location": {
            "store_id": store["store_id"],
            "store_name": store["store_name"],
            "store_network": store["store_network"],
            "store_type_description": store["store_type_description"],
            "country": store["location"]["country"],
            "city": store["location"]["city"],
            "street": store["location"]["street"],
            "house": store["location"]["house"],
            "postal_code": store["location"]["postal_code"]
        },
        "delivery_address": {
            "country": "Россия",
            "city": store["location"]["city"],
            "street": fake.street_name(),
            "house": str(fake.building_number()),
            "apartment": str(random.randint(1, 150)),
            "postal_code": fake.postcode()
        },
        "preferences": {
            "preferred_language": "ru",
            "preferred_payment_method": random.choice(["card", "cash"]),
            "receive_promotions": random.choice([True, False])
        }
    }
    customers.append(customer)
    with open(f"data/customers/{customer_id}.json", "w", encoding="utf-8") as f:
        json.dump(customer, f, ensure_ascii=False, indent=2)

print(f"✅ Создано {len(customers)} покупателей (минимум 1 на магазин)")

# === 4. Генерация покупок (200+) ===
print("\n[4/4] Генерация покупок...")
for i in range(200):
    customer = random.choice(customers)
    store = random.choice(stores)
    items_count = random.randint(1, 5)
    items = random.sample(products, k=items_count)
    purchase_items = []
    total = 0

    for item in items:
        qty = random.randint(1, 3)
        total_price = round(item["price"] * qty, 2)
        total += total_price
        purchase_items.append({
            "product_id": item["id"],
            "name": item["name"],
            "category": item["group"],
            "quantity": qty,
            "unit": item["unit"],
            "price_per_unit": item["price"],
            "total_price": total_price,
            "kbju": item["kbju"],
            "manufacturer": item["manufacturer"]
        })

    purchase = {
        "purchase_id": f"ord-{i+1:05}",
        "customer": {
            "customer_id": customer["customer_id"],
            "first_name": customer["first_name"],
            "last_name": customer["last_name"],
            "email": customer["email"],
            "phone": customer["phone"],
            "is_loyalty_member": customer["is_loyalty_member"],
            "loyalty_card_number": customer["loyalty_card_number"]
        },
        "store": {
            "store_id": store["store_id"],
            "store_name": store["store_name"],
            "store_network": store["store_network"],
            "store_type_description": store["store_type_description"],
            "location": store["location"]
        },
        "items": purchase_items,
        "total_amount": round(total, 2),
        "payment_method": random.choice(["card", "cash", "online_wallet"]),
        "is_delivery": random.choice([True, False]),
        "delivery_address": customer["delivery_address"],
        "purchase_datetime": (datetime.now() - timedelta(days=random.randint(0, 90), hours=random.randint(0, 23), minutes=random.randint(0, 59))).isoformat()
    }
    with open(f"data/purchases/{purchase['purchase_id']}.json", "w", encoding="utf-8") as f:
        json.dump(purchase, f, ensure_ascii=False, indent=2)

print(f"✅ Создано 200 покупок")

print("\n" + "=" * 60)
print("ГЕНЕРАЦИЯ ЗАВЕРШЕНА УСПЕШНО!")
print("=" * 60)
print(f"\nИтоговая статистика:")
print(f"  📦 Магазинов: {len(stores)}")
print(f"  🛒 Товаров: {len(products)}")
print(f"  👤 Покупателей: {len(customers)}")
print(f"  🧾 Покупок: 200")
print(f"\nВсе файлы сохранены в директории 'data/'")
