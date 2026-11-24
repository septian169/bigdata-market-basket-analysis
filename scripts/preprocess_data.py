
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    collect_set,
    size
)

spark = (
    SparkSession.builder
    .appName("Preprocessing-Dunnhumby-FPGrowth")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.shuffle.partitions", "8")

# ==========================================
# 1. MEMBACA DATASET
# ==========================================

transaction_path = (
    "file:///opt/project/data/raw/transaction_data.csv"
)

product_path = (
    "file:///opt/project/data/raw/product.csv"
)

transactions = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(transaction_path)
)

products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(product_path)
)

print("\n===== JUMLAH DATA AWAL =====")

total_awal = transactions.count()
print("Total transaksi awal:", total_awal)

# ==========================================
# 2. FILTER QUANTITY POSITIF
# ==========================================

print("\n===== PEMBERSIHAN DATA =====")

clean_transactions = transactions.filter(
    col("QUANTITY") > 0
)

total_bersih = clean_transactions.count()

print("Transaksi awal:", total_awal)
print("Transaksi quantity positif:", total_bersih)
print("Transaksi dikeluarkan:", total_awal - total_bersih)

# ==========================================
# 3. JOIN DATA TRANSAKSI DAN PRODUK
# ==========================================

print("\n===== JOIN TRANSAKSI DAN PRODUK =====")

enriched = clean_transactions.join(
    products,
    on="PRODUCT_ID",
    how="left"
)

unmatched = enriched.filter(
    col("COMMODITY_DESC").isNull()
).count()

print("Produk tidak ditemukan:", unmatched)

if unmatched > 0:
    raise ValueError(
        "Terdapat PRODUCT_ID yang tidak cocok. "
        "Periksa kembali data produk sebelum melanjutkan."
    )

# Memilih kolom yang diperlukan
cleaned_data = enriched.select(
    "household_key",
    "BASKET_ID",
    "DAY",
    "PRODUCT_ID",
    "QUANTITY",
    "SALES_VALUE",
    "STORE_ID",
    "DEPARTMENT",
    "BRAND",
    "COMMODITY_DESC",
    "SUB_COMMODITY_DESC"
)

print("\n===== CONTOH DATA HASIL JOIN =====")

cleaned_data.show(10, truncate=False)

# ==========================================
# 4. MEMBENTUK BASKET
# ==========================================

print("\n===== PEMBENTUKAN BASKET =====")

basket_data = (
    cleaned_data
    .groupBy(
        "household_key",
        "BASKET_ID",
        "DAY"
    )
    .agg(
        collect_set(
            col("PRODUCT_ID").cast("string")
        ).alias("items")
    )
    .filter(size(col("items")) > 0)
)

jumlah_basket = basket_data.count()

print("Jumlah basket:", jumlah_basket)

print("\n===== CONTOH BASKET =====")

basket_data.show(10, truncate=False)

# ==========================================
# 5. MENYIMPAN DATA KE LOKAL
# ==========================================

print("\n===== MENYIMPAN DATA LOKAL =====")

cleaned_data.coalesce(8).write \
    .mode("overwrite") \
    .parquet(
        "file:///opt/project/data/processed/cleaned_transactions"
    )

basket_data.coalesce(8).write \
    .mode("overwrite") \
    .parquet(
        "file:///opt/project/data/processed/baskets"
    )

print("Data transaksi bersih berhasil disimpan.")
print("Data basket berhasil disimpan.")

# ==========================================
# 6. MENYIMPAN DATA KE HDFS
# ==========================================

print("\n===== MENYIMPAN DATA KE HDFS =====")

cleaned_data.coalesce(8).write \
    .mode("overwrite") \
    .parquet(
        "hdfs://namenode:9000/user/falah/processed/cleaned_transactions"
    )

basket_data.coalesce(8).write \
    .mode("overwrite") \
    .parquet(
        "hdfs://namenode:9000/user/falah/processed/baskets"
    )

print("Data transaksi bersih berhasil disimpan ke HDFS.")
print("Data basket berhasil disimpan ke HDFS.")

# ==========================================
# 7. RINGKASAN
# ==========================================

print("\n===================================")
print("RINGKASAN PREPROCESSING")
print("===================================")

print("Total transaksi awal:", total_awal)
print("Total transaksi bersih:", total_bersih)
print("Transaksi dikeluarkan:", total_awal - total_bersih)
print("Jumlah produk tidak cocok:", unmatched)
print("Jumlah basket:", jumlah_basket)

print("\nPREPROCESSING SELESAI")

spark.stop()
