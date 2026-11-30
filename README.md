# Big Data Market Basket Analysis

## 1. Identitas Proyek

**Mata Kuliah:** Big Data

**Program Studi:** S1 Teknik Informatika

**Universitas:** Universitas Negeri Surabaya

**Judul Proyek:**

Analisis Pola Pembelian Konsumen Berbasis Big Data Menggunakan Algoritma FP-Growth pada Data Transaksi Retail.

## 2. Deskripsi Proyek

Proyek ini bertujuan untuk menganalisis pola pembelian konsumen
pada data transaksi retail menggunakan pendekatan Big Data.

Algoritma FP-Growth digunakan untuk menemukan frequent itemsets
dan association rules dari kumpulan transaksi pelanggan.

Hasil analisis diharapkan dapat memberikan informasi mengenai
kombinasi produk yang sering dibeli secara bersamaan sehingga
dapat mendukung strategi pemasaran dan pengelolaan produk retail.

## 3. Dataset

**Nama Dataset:** Dunnhumby - The Complete Journey

Dataset berisi informasi transaksi dan perilaku pembelian
konsumen retail.

Dataset disimpan secara lokal dan tidak diunggah ke repository
GitHub karena ukuran file yang besar.

Lokasi dataset:

- data/raw/
- data/processed/

## 4. Teknologi yang Digunakan

- Python
- Apache Hadoop
- HDFS
- Apache Spark
- PySpark
- Spark SQL
- Spark MLlib (FP-Growth)
- Docker
- Git dan GitHub

## 5. Metodologi

Tahapan pengembangan proyek:

1. Pengumpulan dan eksplorasi dataset.
2. Data preprocessing.
3. Penyimpanan dataset pada HDFS.
4. Pengolahan data menggunakan Apache Spark.
5. Analisis data menggunakan Spark SQL atau DataFrame API.
6. Penerapan algoritma FP-Growth.
7. Pembentukan frequent itemsets dan association rules.
8. Evaluasi hasil menggunakan Support, Confidence, dan Lift.
9. Visualisasi dan interpretasi hasil analisis.

## 6. Struktur Direktori

```text
bigdata-market-basket-analysis/
|
|-- data/
|   |-- raw/
|   |-- processed/
|
|-- docker/
|-- notebooks/
|
|-- src/
|   |-- ingestion/
|   |-- preprocessing/
|   |-- analysis/
|   |-- models/
|   |-- evaluation/
|
|-- scripts/
|-- results/
|-- docs/
|-- presentation/
|
|-- docker-compose.yml
|-- requirements.txt
|-- README.md
|-- .gitignore
```

## 7. Pembagian Tim

Proyek dikerjakan oleh lima mahasiswa.

| Anggota | Nama            | Tanggung Jawab            |
| ------- | ------          | ------------------------- |
| 1       | Novanda & Yudis | Dataset dan eksplorasi    |
| 2       | Yudis           | Hadoop dan HDFS           |
| 3       | Falah           | Spark dan preprocessing   |
| 4       |  Dhani          | FP-Growth dan Spark Mlib  |
| 5       | Novanda         | Eksperimen dan Evaluasi   |
| 5       | Fiqih           | Integrasi dan dokumentasi |

## 8. Status Pengembangan

Proyek sedang dalam tahap persiapan lingkungan
dan pengembangan sistem Big Data.

## 9. Catatan

Dataset tidak disertakan dalam repository.
Setiap anggota harus memperoleh dataset yang sama
dan menempatkannya pada direktori data/raw/.
