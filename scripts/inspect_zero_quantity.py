
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, sum as spark_sum,
    countDistinct
)

spark = (
    SparkSession.builder
    .appName("Pemeriksaan-Quantity-Nol")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

transactions = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("file:///opt/project/data/raw/transaction_data.csv")
)

# 1. Memeriksa quantity nol dengan sales value bukan nol
print("\n===== QUANTITY NOL DAN SALES VALUE BUKAN NOL =====")

special_data = transactions.filter(
    (col("QUANTITY") == 0) &
    (col("SALES_VALUE") != 0)
)

print("Jumlah data:", special_data.count())

special_data.show(100, truncate=False)

# 2. Rekap berdasarkan produk
print("\n===== REKAP PRODUK =====")

special_data.groupBy("PRODUCT_ID").agg(
    count("*").alias("jumlah_data"),
    spark_sum("SALES_VALUE").alias("total_sales")
).orderBy(
    col("jumlah_data").desc()
).show(30, truncate=False)

# 3. Memastikan BASKET_ID tidak digunakan
# oleh lebih dari satu household
print("\n===== VALIDASI BASKET DAN HOUSEHOLD =====")

basket_check = (
    transactions
    .groupBy("BASKET_ID")
    .agg(
        countDistinct("household_key").alias("jumlah_household")
    )
    .filter(col("jumlah_household") > 1)
)

print(
    "Basket dengan lebih dari satu household:",
    basket_check.count()
)

basket_check.show(10, truncate=False)

print("\n===== PEMERIKSAAN SELESAI =====")

spark.stop()
