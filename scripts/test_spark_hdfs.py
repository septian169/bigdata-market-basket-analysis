
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Pengujian-Integrasi-Spark-HDFS")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("=== PENGUJIAN SPARK KE HDFS ===")

# Data pengujian
data = [
    ("T001", "Laptop", 7000000),
    ("T002", "Mouse", 150000),
    ("T003", "Keyboard", 300000)
]

kolom = ["id_transaksi", "produk", "harga"]

df = spark.createDataFrame(data, kolom)

# Lokasi penyimpanan di HDFS
hdfs_path = "hdfs://namenode:9000/user/falah/spark-test"

# Menulis data ke HDFS
df.write.mode("overwrite").parquet(hdfs_path)

print("\n1. DATA BERHASIL DITULIS KE HDFS")

# Membaca kembali data dari HDFS
hasil = spark.read.parquet(hdfs_path)

print("\n2. DATA BERHASIL DIBACA DARI HDFS")

hasil.show(truncate=False)

print("Jumlah data:", hasil.count())

print("\n=== PENGUJIAN SELESAI ===")

spark.stop()
