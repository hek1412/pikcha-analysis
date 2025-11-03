#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
PySpark ETL: Построение витрины с признаками покупательского поведения
Подключается к ClickHouse MART, вычисляет 30 признаков для каждого покупателя
Результат сохраняется в CSV для загрузки в S3
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
from datetime import datetime, timedelta
import os

# Настройки подключения к ClickHouse (из переменных окружения)
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "pikcha_user")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "pikcha_clickhouse_2025")
CLICKHOUSE_DATABASE = os.getenv("CLICKHOUSE_DB_MART", "pikcha_mart")

# Путь для сохранения результата
OUTPUT_PATH = "/opt/airflow/output/customer_features.csv"

print("=" * 80)
print("PYSPARK ETL: ВЫЧИСЛЕНИЕ ПРИЗНАКОВ ПОКУПАТЕЛЬСКОГО ПОВЕДЕНИЯ")
print("=" * 80)

# ===============================================
# ИНИЦИАЛИЗАЦИЯ SPARK
# ===============================================
print("\n[1/5] Инициализация Spark...")
spark = SparkSession.builder \
    .appName("Pikcha Customer Features ETL") \
    .config("spark.driver.memory", "2g") \
    .config("spark.executor.memory", "2g") \
    .getOrCreate()

print("✅ Spark инициализирован")

# ===============================================
# ЗАГРУЗКА ДАННЫХ ИЗ CLICKHOUSE MART
# ===============================================
print("\n[2/5] Загрузка данных из ClickHouse MART...")

# Используем clickhouse-connect через JDBC
jdbc_url = f"jdbc:clickhouse://{CLICKHOUSE_HOST}:{CLICKHOUSE_PORT}/{CLICKHOUSE_DATABASE}"
connection_properties = {
    "user": CLICKHOUSE_USER,
    "password": CLICKHOUSE_PASSWORD,
    "driver": "com.clickhouse.jdbc.ClickHouseDriver"
}

# Альтернативный способ - читаем через HTTP API с помощью requests
# Но для PySpark проще использовать прямой SQL запрос
import clickhouse_connect

client = clickhouse_connect.get_client(
    host=CLICKHOUSE_HOST,
    port=CLICKHOUSE_PORT,
    username=CLICKHOUSE_USER,
    password=CLICKHOUSE_PASSWORD,
    database=CLICKHOUSE_DATABASE
)

# Загружаем данные в Pandas, затем конвертируем в Spark DataFrame
print("  📥 Загрузка purchases...")
purchases_pdf = client.query_df("SELECT * FROM purchases")
purchases_df = spark.createDataFrame(purchases_pdf)

print("  📥 Загрузка purchase_items...")
purchase_items_pdf = client.query_df("SELECT * FROM purchase_items")
purchase_items_df = spark.createDataFrame(purchase_items_pdf)

print("  📥 Загрузка customers...")
customers_pdf = client.query_df("SELECT * FROM customers")
customers_df = spark.createDataFrame(customers_pdf)

print("  📥 Загрузка products...")
products_pdf = client.query_df("SELECT * FROM products")
products_df = spark.createDataFrame(products_pdf)

print(f"✅ Загружено:")
print(f"   - Покупки: {purchases_df.count()}")
print(f"   - Товары в покупках: {purchase_items_df.count()}")
print(f"   - Покупатели: {customers_df.count()}")
print(f"   - Товары: {products_df.count()}")

# ===============================================
# ПОДГОТОВКА ДАННЫХ
# ===============================================
print("\n[3/5] Подготовка данных...")

# Текущая дата
current_date = lit(datetime.now())

# Объединяем purchases с items
full_purchases = purchases_df.join(
    purchase_items_df,
    purchases_df.purchase_id == purchase_items_df.purchase_id,
    "left"
)

# Все покупатели
all_customers = customers_df.select("customer_id").distinct()

print(f"✅ Данные подготовлены. Уникальных покупателей: {all_customers.count()}")

# ===============================================
# ВЫЧИСЛЕНИЕ ПРИЗНАКОВ
# ===============================================
print("\n[4/5] Вычисление 30 признаков покупательского поведения...")

# === 1. bought_milk_last_30d ===
print("  [1/30] bought_milk_last_30d...")
milk_buyers_30d = full_purchases.filter(
    (lower(col("category")).contains("молочн")) &
    (datediff(current_date, col("purchase_datetime")) <= 30)
).select("customer_id").distinct().withColumn("bought_milk_last_30d", lit(True))

# === 2. bought_fruits_last_14d ===
print("  [2/30] bought_fruits_last_14d...")
fruit_buyers_14d = full_purchases.filter(
    (lower(col("category")).contains("фрукт")) &
    (datediff(current_date, col("purchase_datetime")) <= 14)
).select("customer_id").distinct().withColumn("bought_fruits_last_14d", lit(True))

# === 3. not_bought_veggies_14d ===
print("  [3/30] not_bought_veggies_14d...")
veggie_buyers_14d = full_purchases.filter(
    (lower(col("category")).contains("овощ")) &
    (datediff(current_date, col("purchase_datetime")) <= 14)
).select("customer_id").distinct()
not_veggie_buyers = all_customers.join(veggie_buyers_14d, "customer_id", "left_anti") \
    .withColumn("not_bought_veggies_14d", lit(True))

# === 4. recurrent_buyer ===
print("  [4/30] recurrent_buyer...")
recurrent_buyers = full_purchases.filter(
    datediff(current_date, col("purchase_datetime")) <= 30
).groupBy("customer_id").agg(
    countDistinct(purchases_df.purchase_id).alias("purchases_count")
).filter(col("purchases_count") > 2).select("customer_id") \
    .withColumn("recurrent_buyer", lit(True))

# === 5. inactive_14_30 ===
print("  [5/30] inactive_14_30...")
last_purchase = purchases_df.groupBy("customer_id").agg(
    max("purchase_datetime").alias("last_purchase_date")
)
inactive_14_30 = last_purchase.filter(
    (datediff(current_date, col("last_purchase_date")) >= 14) &
    (datediff(current_date, col("last_purchase_date")) <= 30)
).select("customer_id").withColumn("inactive_14_30", lit(True))

# === 6. new_customer ===
print("  [6/30] new_customer...")
new_customers = customers_df.filter(
    datediff(current_date, col("registration_date")) < 30
).select("customer_id").withColumn("new_customer", lit(True))

# === 7. delivery_user ===
print("  [7/30] delivery_user...")
delivery_users = purchases_df.filter(
    col("is_delivery") == True
).select("customer_id").distinct().withColumn("delivery_user", lit(True))

# === 8. organic_preference ===
print("  [8/30] organic_preference...")
# Нужно join с products для проверки is_organic
full_with_products = full_purchases.join(
    products_df.select("id", "is_organic"),
    purchase_items_df.product_id == products_df.id,
    "left"
)
organic_buyers = full_with_products.filter(
    col("is_organic") == True
).select("customer_id").distinct().withColumn("organic_preference", lit(True))

# === 9. bulk_buyer ===
print("  [9/30] bulk_buyer...")
bulk_buyers = purchases_df.groupBy("customer_id").agg(
    avg("total_amount").alias("avg_basket")
).filter(col("avg_basket") > 1000).select("customer_id") \
    .withColumn("bulk_buyer", lit(True))

# === 10. low_cost_buyer ===
print("  [10/30] low_cost_buyer...")
low_cost_buyers = purchases_df.groupBy("customer_id").agg(
    avg("total_amount").alias("avg_basket")
).filter(col("avg_basket") < 200).select("customer_id") \
    .withColumn("low_cost_buyer", lit(True))

# === 11. buys_bakery ===
print("  [11/30] buys_bakery...")
bakery_buyers = full_purchases.filter(
    lower(col("category")).contains("зернов") | lower(col("category")).contains("хлеб")
).select("customer_id").distinct().withColumn("buys_bakery", lit(True))

# === 12. loyal_customer ===
print("  [12/30] loyal_customer...")
loyal_customers = customers_df.filter(
    col("is_loyalty_member") == True
).join(
    purchases_df.groupBy("customer_id").agg(
        count("purchase_id").alias("total_purchases")
    ).filter(col("total_purchases") >= 3),
    "customer_id"
).select("customer_id").withColumn("loyal_customer", lit(True))

# === 13. multicity_buyer ===
print("  [13/30] multicity_buyer...")
multicity_buyers = purchases_df.groupBy("customer_id").agg(
    countDistinct("store_location_city").alias("unique_cities")
).filter(col("unique_cities") > 1).select("customer_id") \
    .withColumn("multicity_buyer", lit(True))

# === 14. bought_meat_last_week ===
print("  [14/30] bought_meat_last_week...")
meat_buyers_week = full_purchases.filter(
    (lower(col("category")).contains("мясо") | lower(col("category")).contains("рыб") | lower(col("category")).contains("яйц")) &
    (datediff(current_date, col("purchase_datetime")) <= 7)
).select("customer_id").distinct().withColumn("bought_meat_last_week", lit(True))

# === 15. night_shopper ===
print("  [15/30] night_shopper...")
night_shoppers = purchases_df.filter(
    hour(col("purchase_datetime")) >= 20
).select("customer_id").distinct().withColumn("night_shopper", lit(True))

# === 16. morning_shopper ===
print("  [16/30] morning_shopper...")
morning_shoppers = purchases_df.filter(
    hour(col("purchase_datetime")) < 10
).select("customer_id").distinct().withColumn("morning_shopper", lit(True))

# === 17. prefers_cash ===
print("  [17/30] prefers_cash...")
prefers_cash = purchases_df.groupBy("customer_id").agg(
    (sum(when(lower(col("payment_method")) == "cash", 1).otherwise(0)) * 100.0 / count("*")).alias("cash_percentage")
).filter(col("cash_percentage") >= 70).select("customer_id") \
    .withColumn("prefers_cash", lit(True))

# === 18. prefers_card ===
print("  [18/30] prefers_card...")
prefers_card = purchases_df.groupBy("customer_id").agg(
    (sum(when(lower(col("payment_method")) == "card", 1).otherwise(0)) * 100.0 / count("*")).alias("card_percentage")
).filter(col("card_percentage") >= 70).select("customer_id") \
    .withColumn("prefers_card", lit(True))

# === 19. weekend_shopper ===
print("  [19/30] weekend_shopper...")
weekend_shoppers = purchases_df.withColumn("is_weekend", dayofweek(col("purchase_datetime")).isin([1, 7])) \
    .groupBy("customer_id").agg(
        (sum(when(col("is_weekend"), 1).otherwise(0)) * 100.0 / count("*")).alias("weekend_percentage")
    ).filter(col("weekend_percentage") >= 60).select("customer_id") \
    .withColumn("weekend_shopper", lit(True))

# === 20. weekday_shopper ===
print("  [20/30] weekday_shopper...")
weekday_shoppers = purchases_df.withColumn("is_weekday", ~dayofweek(col("purchase_datetime")).isin([1, 7])) \
    .groupBy("customer_id").agg(
        (sum(when(col("is_weekday"), 1).otherwise(0)) * 100.0 / count("*")).alias("weekday_percentage")
    ).filter(col("weekday_percentage") >= 60).select("customer_id") \
    .withColumn("weekday_shopper", lit(True))

# === 21. single_item_buyer ===
print("  [21/30] single_item_buyer...")
single_item_buyers = purchase_items_df.groupBy("purchase_id").agg(
    count("product_id").alias("items_count")
).join(purchases_df.select("purchase_id", "customer_id"), "purchase_id") \
    .groupBy("customer_id").agg(
        (sum(when(col("items_count") == 1, 1).otherwise(0)) * 100.0 / count("*")).alias("single_item_percentage")
    ).filter(col("single_item_percentage") >= 50).select("customer_id") \
    .withColumn("single_item_buyer", lit(True))

# === 22. varied_shopper ===
print("  [22/30] varied_shopper...")
varied_shoppers = full_purchases.groupBy("customer_id").agg(
    countDistinct("category").alias("unique_categories")
).filter(col("unique_categories") >= 4).select("customer_id") \
    .withColumn("varied_shopper", lit(True))

# === 23. store_loyal ===
print("  [23/30] store_loyal...")
store_loyal = purchases_df.groupBy("customer_id").agg(
    countDistinct("store_id").alias("unique_stores")
).filter(col("unique_stores") == 1).select("customer_id") \
    .withColumn("store_loyal", lit(True))

# === 24. switching_store ===
print("  [24/30] switching_store...")
switching_store = purchases_df.groupBy("customer_id").agg(
    countDistinct("store_id").alias("unique_stores")
).filter(col("unique_stores") > 1).select("customer_id") \
    .withColumn("switching_store", lit(True))

# === 25. family_shopper ===
print("  [25/30] family_shopper...")
family_shoppers = purchase_items_df.groupBy("purchase_id").agg(
    count("product_id").alias("items_count")
).join(purchases_df.select("purchase_id", "customer_id"), "purchase_id") \
    .groupBy("customer_id").agg(
        avg("items_count").alias("avg_items")
    ).filter(col("avg_items") >= 4).select("customer_id") \
    .withColumn("family_shopper", lit(True))

# === 26. early_bird ===
print("  [26/30] early_bird...")
early_birds = purchases_df.filter(
    (hour(col("purchase_datetime")) >= 12) & (hour(col("purchase_datetime")) <= 15)
).select("customer_id").distinct().withColumn("early_bird", lit(True))

# === 27. no_purchases ===
print("  [27/30] no_purchases...")
# Покупатели без покупок
customers_with_purchases = purchases_df.select("customer_id").distinct()
no_purchases = all_customers.join(customers_with_purchases, "customer_id", "left_anti") \
    .withColumn("no_purchases", lit(True))

# === 28. recent_high_spender ===
print("  [28/30] recent_high_spender...")
recent_high_spenders = purchases_df.filter(
    (col("total_amount") > 2000) &
    (datediff(current_date, col("purchase_datetime")) <= 7)
).select("customer_id").distinct().withColumn("recent_high_spender", lit(True))

# === 29. fruit_lover ===
print("  [29/30] fruit_lover...")
fruit_lovers = full_purchases.filter(
    (lower(col("category")).contains("фрукт")) &
    (datediff(current_date, col("purchase_datetime")) <= 30)
).groupBy("customer_id").agg(
    countDistinct(purchases_df.purchase_id).alias("fruit_purchases")
).filter(col("fruit_purchases") >= 3).select("customer_id") \
    .withColumn("fruit_lover", lit(True))

# === 30. vegetarian_profile ===
print("  [30/30] vegetarian_profile...")
meat_buyers_90d = full_purchases.filter(
    (lower(col("category")).contains("мясо") | lower(col("category")).contains("рыб")) &
    (datediff(current_date, col("purchase_datetime")) <= 90)
).select("customer_id").distinct()
vegetarian_profile = all_customers.join(meat_buyers_90d, "customer_id", "left_anti") \
    .withColumn("vegetarian_profile", lit(True))

print("✅ Все 30 признаков вычислены")

# ===============================================
# СБОРКА ИТОГОВОЙ ТАБЛИЦЫ
# ===============================================
print("\n[5/5] Сборка итоговой таблицы...")

# Собираем все признаки через left join
features_df = all_customers \
    .join(milk_buyers_30d, "customer_id", "left") \
    .join(fruit_buyers_14d, "customer_id", "left") \
    .join(not_veggie_buyers, "customer_id", "left") \
    .join(recurrent_buyers, "customer_id", "left") \
    .join(inactive_14_30, "customer_id", "left") \
    .join(new_customers, "customer_id", "left") \
    .join(delivery_users, "customer_id", "left") \
    .join(organic_buyers, "customer_id", "left") \
    .join(bulk_buyers, "customer_id", "left") \
    .join(low_cost_buyers, "customer_id", "left") \
    .join(bakery_buyers, "customer_id", "left") \
    .join(loyal_customers, "customer_id", "left") \
    .join(multicity_buyers, "customer_id", "left") \
    .join(meat_buyers_week, "customer_id", "left") \
    .join(night_shoppers, "customer_id", "left") \
    .join(morning_shoppers, "customer_id", "left") \
    .join(prefers_cash, "customer_id", "left") \
    .join(prefers_card, "customer_id", "left") \
    .join(weekend_shoppers, "customer_id", "left") \
    .join(weekday_shoppers, "customer_id", "left") \
    .join(single_item_buyers, "customer_id", "left") \
    .join(varied_shoppers, "customer_id", "left") \
    .join(store_loyal, "customer_id", "left") \
    .join(switching_store, "customer_id", "left") \
    .join(family_shoppers, "customer_id", "left") \
    .join(early_birds, "customer_id", "left") \
    .join(no_purchases, "customer_id", "left") \
    .join(recent_high_spenders, "customer_id", "left") \
    .join(fruit_lovers, "customer_id", "left") \
    .join(vegetarian_profile, "customer_id", "left")

# Заполняем NULL → False
feature_columns = [
    "bought_milk_last_30d", "bought_fruits_last_14d", "not_bought_veggies_14d",
    "recurrent_buyer", "inactive_14_30", "new_customer", "delivery_user",
    "organic_preference", "bulk_buyer", "low_cost_buyer", "buys_bakery",
    "loyal_customer", "multicity_buyer", "bought_meat_last_week", "night_shopper",
    "morning_shopper", "prefers_cash", "prefers_card", "weekend_shopper",
    "weekday_shopper", "single_item_buyer", "varied_shopper", "store_loyal",
    "switching_store", "family_shopper", "early_bird", "no_purchases",
    "recent_high_spender", "fruit_lover", "vegetarian_profile"
]

for col_name in feature_columns:
    features_df = features_df.withColumn(col_name, coalesce(col(col_name), lit(False)))

# Показываем пример
print("\n📊 Пример результата (первые 10 строк):")
features_df.show(10, truncate=False)

# Статистика по признакам
print("\n📈 Статистика по признакам:")
for col_name in feature_columns:
    count_true = features_df.filter(col(col_name) == True).count()
    percentage = round(count_true * 100.0 / features_df.count(), 2)
    print(f"  - {col_name}: {count_true} ({percentage}%)")

# ===============================================
# СОХРАНЕНИЕ В CSV
# ===============================================
print(f"\n💾 Сохранение результата в {OUTPUT_PATH}...")
features_df.coalesce(1).write.mode("overwrite").csv(OUTPUT_PATH, header=True)

print(f"✅ Результат сохранен!")

# Завершение
spark.stop()
client.close()

print("\n" + "=" * 80)
print("PYSPARK ETL ЗАВЕРШЕН УСПЕШНО")
print("=" * 80)
print(f"\n📄 Итоговая витрина: {OUTPUT_PATH}")
print(f"📊 Количество покупателей: {features_df.count()}")
print(f"📋 Количество признаков: {len(feature_columns)}")
