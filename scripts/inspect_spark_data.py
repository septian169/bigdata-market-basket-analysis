from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when

spark = (
    SparkSession.builder
    .appName("Eksplorasi-Dataset-Dunnhumby")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Lokasi dataset lokal di container Spark
transaction_path = "file:///opt/project/data/raw/transaction_data.csv"
product_path = "file:///opt/project/data/raw/product.csv"

# Membaca dataset transaksi
transactions = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(transaction_path)
)

# Membaca dataset produk
products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(product_path)
)

print("\n===== DATA TRANSAKSI =====")
transactions.printSchema()
print("Jumlah baris:", transactions.count())

print("\n===== DATA PRODUK =====")
products.printSchema()
print("Jumlah baris:", products.count())

print("\n===== PEMERIKSAAN QUANTITY =====")

transactions.select(
    count("*").alias("total_data"),
    count(when(col("QUANTITY") == 0, True)).alias("quantity_nol"),
    count(when(col("QUANTITY") < 0, True)).alias("quantity_negatif"),
    count(when(col("QUANTITY").isNull(), True)).alias("quantity_null")
).show()

print("\n===== CONTOH DATA TRANSAKSI =====")
transactions.show(5, truncate=False)

print("\n===== CONTOH DATA PRODUK =====")
products.show(5, truncate=False)

print("\n===== EKSPLORASI SELESAI =====")

spark.stop()
