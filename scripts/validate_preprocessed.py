
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, size, avg, max, min
)

spark = (
    SparkSession.builder
    .appName("Validasi-Preprocessing")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

clean_path = "hdfs://namenode:9000/user/falah/processed/cleaned_transactions"
basket_path = "hdfs://namenode:9000/user/falah/processed/baskets"

clean = spark.read.parquet(clean_path)
basket = spark.read.parquet(basket_path)

print("\n===== VALIDASI DATA PARQUET =====")

print("Jumlah transaksi bersih:", clean.count())
print("Jumlah basket:", basket.count())

print("\n===== VALIDASI STRUKTUR BASKET =====")

basket.printSchema()

print("\n===== STATISTIK ITEM DALAM BASKET =====")

basket.select(
    min(size("items")).alias("minimum_item"),
    max(size("items")).alias("maximum_item"),
    avg(size("items")).alias("rata_rata_item")
).show()

print("\n===== BASKET KOSONG =====")

print(
    "Jumlah basket kosong:",
    basket.filter(size("items") == 0).count()
)

print("\n===== BASKET SATU PRODUK =====")

print(
    "Jumlah basket satu produk:",
    basket.filter(size("items") == 1).count()
)

print("\n===== VALIDASI JUMLAH BASKET =====")

jumlah_grup = (
    clean.select(
        "household_key",
        "BASKET_ID",
        "DAY"
    ).distinct().count()
)

print("Basket dari transaksi bersih:", jumlah_grup)
print("Basket hasil preprocessing:", basket.count())

if jumlah_grup == basket.count():
    print("VALIDASI BASKET: LOLOS")
else:
    print("VALIDASI BASKET: PERLU DIPERIKSA")

print("\n===== VALIDASI SELESAI =====")

spark.stop()
