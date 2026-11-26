
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, sum as spark_sum
)

spark = (
    SparkSession.builder
    .appName("Pemeriksaan-Kualitas-Dataset")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Membaca dataset
transactions = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("file:///opt/project/data/raw/transaction_data.csv")
    .cache()
)

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("file:///opt/project/data/raw/product.csv")
    .cache()
)

transactions.count()
products.count()

# 1. Pemeriksaan nilai null seluruh kolom
print("\n===== NULL SELURUH KOLOM TRANSAKSI =====")

null_check = transactions.select([
    spark_sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in transactions.columns
])

null_check.show(truncate=False)

print("\n===== NULL SELURUH KOLOM PRODUK =====")

product_null_check = products.select([
    spark_sum(
        when(col(c).isNull(), 1).otherwise(0)
    ).alias(c)
    for c in products.columns
])

product_null_check.show(truncate=False)

# 2. Pemeriksaan quantity nol
print("\n===== DETAIL QUANTITY NOL =====")

zero_quantity = transactions.filter(
    col("QUANTITY") == 0
)

zero_quantity.select(
    "BASKET_ID",
    "PRODUCT_ID",
    "QUANTITY",
    "SALES_VALUE",
    "RETAIL_DISC",
    "COUPON_DISC"
).show(10, truncate=False)

zero_quantity.agg(
    count("*").alias("total_quantity_nol"),
    spark_sum(
        when(col("SALES_VALUE") == 0, 1).otherwise(0)
    ).alias("sales_value_nol")
).show()

# 3. Pemeriksaan jumlah basket
print("\n===== JUMLAH BASKET =====")

print(
    "Jumlah basket unik:",
    transactions.select("BASKET_ID").distinct().count()
)

# 4. Pemeriksaan duplikasi produk dalam basket
print("\n===== DUPLIKASI BASKET DAN PRODUK =====")

duplicate_pairs = (
    transactions
    .groupBy("BASKET_ID", "PRODUCT_ID")
    .count()
    .filter(col("count") > 1)
)

print(
    "Jumlah kombinasi basket-produk duplikat:",
    duplicate_pairs.count()
)

duplicate_pairs.show(10, truncate=False)

# 5. Pemeriksaan produk yang tidak ditemukan
print("\n===== PRODUK TIDAK COCOK =====")

unmatched_products = (
    transactions.select("PRODUCT_ID").distinct()
    .join(
        products.select("PRODUCT_ID").distinct(),
        on="PRODUCT_ID",
        how="left_anti"
    )
)

print(
    "Jumlah PRODUCT_ID tidak ditemukan:",
    unmatched_products.count()
)

unmatched_products.show(10, truncate=False)

print("\n===== PEMERIKSAAN SELESAI =====")

transactions.unpersist()
products.unpersist()

spark.stop()
