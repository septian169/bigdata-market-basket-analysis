# Panduan Menjalankan FP-Growth

Panduan ini menjelaskan cara menjalankan preprocessing (hanya bila data HDFS belum tersedia), menjalankan FP-Growth, memeriksa hasil, dan menangani kendala yang sudah ditemui pada setup proyek ini.

> Semua perintah Windows di bawah ditujukan untuk **PowerShell**. Perintah setelah masuk ke prompt `spark@spark:/opt/project$` dijalankan **di dalam container Spark**. Jangan mencampur kedua terminal tersebut.

## 1. Ringkasan konfigurasi proyek

- Folder proyek Windows: `TERGANTUNG FILE MU LEK`
- Spark container: `bigdata-spark` (Spark 3.5.6)
- HDFS NameNode: `hadoop-namenode` (hostname jaringan Docker: `namenode`)
- Dataset lokal di dalam container: `/opt/project/data/raw/`
- CSV input preprocessing: `transaction_data.csv` dan `product.csv`
- Basket HDFS: `hdfs://namenode:9000/user/falah/processed/baskets`
- Transaksi bersih HDFS: `hdfs://namenode:9000/user/falah/processed/cleaned_transactions`
- Hasil FP-Growth HDFS: `hdfs://namenode:9000/user/falah/results/fpgrowth/<nama-run>/`
- Hasil lokal (ter-mount ke folder proyek): `results/fpgrowth/<nama-run>/`

File dataset mentah tidak di-commit ke GitHub. Dataset harus tersedia di folder proyek `data/raw/` agar terlihat di `/opt/project/data/raw/` pada container Spark.

## 2. Siapkan branch dan file proyek

Service Spark ditambahkan pada branch preprocessing. Sebelum menjalankan, pastikan branch yang dipakai memiliki `spark` di Compose dan script `scripts/fpgrowth_analysis.py` tersedia. Di PowerShell, dari folder proyek:

```powershell
cd "C:\Tugas Kuliah S5\Data Gede\Final Project\bigdata-market-basket-analysis"
git branch --show-current
docker compose config --services
```

Daftar service minimal harus menunjukkan `namenode`, `datanode`, dan `spark`. File berikut harus ada:

```powershell
dir scripts\fpgrowth_analysis.py
dir scripts\preprocess_data.py
```

Jika service Spark belum terdaftar, pindah ke branch preprocessing yang punya Compose Spark atau gunakan branch gabungan yang sudah memuat kedua perubahan. Jika script FP-Growth belum ada, branch tersebut belum membawa perubahan Anggota 3; jangan menjalankan `spark-submit` sampai script tersedia.

## 3. Nyalakan dan cek Docker

Di PowerShell, tetap dari folder proyek:

```powershell
docker compose up -d
docker compose ps
```

Pastikan `hadoop-namenode`, `hadoop-datanode`, dan `bigdata-spark` berstatus `Up`. Periksa juga bahwa Spark bisa menemukan NameNode:

```powershell
docker exec bigdata-spark getent hosts namenode
```

Output seharusnya berisi alamat IP dan kata `namenode`. Jika kosong, lihat bagian Troubleshooting.

## 4. Siapkan direktori HDFS dan hak akses (jika HDFS baru diformat)

Langkah ini hanya diperlukan pada HDFS baru/kosong. Jangan memformat ulang HDFS yang sudah berisi data. Jika direktori `/user/falah/processed` sudah ada, lanjut ke langkah pemeriksaan data.

Pada instalasi pertama di Windows, volume NameNode dapat dimiliki `root` sehingga proses Hadoop (user `hadoop`, UID 1000) tidak bisa menulis. Perbaiki kepemilikan volume tanpa menghapus data:

```powershell
docker compose run --rm --no-deps --user 0:0 --entrypoint sh namenode -c "chown -R 1000:100 /hadoop/dfs/name && chmod -R u+rwX /hadoop/dfs/name"
docker compose run --rm --no-deps --user 0:0 --entrypoint sh datanode -c "chown -R 1000:100 /hadoop/dfs/data && chmod -R u+rwX /hadoop/dfs/data"
# Pastikan perintah keluar sukses dan writable sebelum menyalakan services:
docker compose run --rm --no-deps --entrypoint sh namenode -c "id; ls -ld /hadoop/dfs/name; touch /hadoop/dfs/name/write-test && rm /hadoop/dfs/name/write-test && echo writable"
```

Jika NameNode melaporkan `NameNode is not formatted` dan direktori storage memang baru/kosong (belum ada HDFS yang perlu dipertahankan), format **satu kali saja**:

```powershell
docker compose run --rm --no-deps --entrypoint hdfs namenode namenode -format -force
docker compose up -d
docker compose ps
```

Format NameNode membuat namespace HDFS baru. Jangan gunakan `docker compose down -v` untuk mengatasi masalah biasa: opsi `-v` menghapus volume HDFS.

Setelah NameNode siap, buat direktori kerja HDFS dan izin tulis untuk Spark. Ini diperlukan karena Spark mengakses HDFS sebagai user `spark`, sementara direktori root HDFS dimiliki `hadoop`:

```powershell
docker exec hadoop-namenode hdfs dfs -mkdir -p /user/falah/processed
docker exec hadoop-namenode hdfs dfs -chown -R spark:supergroup /user/falah
```

## 5. Pastikan dataset mentah tersedia

Cek dari PowerShell:

```powershell
dir data\raw
```

Minimal harus ada `transaction_data.csv` dan `product.csv`. Pada setup yang diuji, keduanya berada langsung di `data/raw/` (bersama file CSV Dunnhumby lain). Cek dari Spark container:

```powershell
docker exec bigdata-spark ls -l /opt/project/data/raw
```

Jika hanya `.gitkeep` yang tampil, dataset belum ada di folder lokal yang di-mount. Salin/ekstrak dataset ke `data/raw/` terlebih dahulu. Jangan jalankan preprocessing sampai dua file CSV tersebut tampil.

## 6. Periksa apakah hasil preprocessing sudah ada

HDFS output preprocessing tetap tersimpan pada volume selama NameNode tidak diformat ulang. Dari PowerShell:

```powershell
docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed/
```

Cari dua direktori ini:

```text
cleaned_transactions
baskets
```

Jika keduanya ada, **lewati preprocessing** dan lanjut ke bagian 8. Jika tidak ada, jalankan preprocessing sekali seperti di bagian 7.

## 7. Jalankan preprocessing hanya jika output HDFS belum ada

Masuk ke container Spark:

```powershell
docker exec -it bigdata-spark bash
```

Prompt akan berubah menjadi kira-kira `spark@spark:/opt/project$`. Pastikan berada di `/opt/project` dan file dataset ada:

```bash
cd /opt/project
ls /opt/project/data/raw/transaction_data.csv /opt/project/data/raw/product.csv
```

Image Spark yang dipakai tidak menyertakan NumPy dan Pandas. Instalasi ini diperlukan untuk pemanggilan PySpark MLlib dan ekspor CSV. Karena user `spark` tidak punya izin menulis ke home, gunakan `/tmp`:

```bash
python3 -m pip install --target /tmp/python-packages numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"
```

Catatan: perintah pip dapat menampilkan peringatan cache `/home/spark/.cache/pip` tidak writable; itu tidak masalah jika instalasi berakhir dengan `Successfully installed`. Paket di `/tmp` bersifat sementara dan bisa hilang jika container dibuat ulang. Instalasi ulang jika muncul `No module named numpy`, `No module named pandas`, `pytz`, atau `dateutil`.

Jalankan preprocessing:

```bash
/opt/spark/bin/spark-submit --master local[*] scripts/preprocess_data.py
```

Tunggu sampai muncul `PREPROCESSING SELESAI`. Hasil yang diharapkan dari dataset ini:

- Transaksi awal: 2.595.732
- Transaksi quantity positif: 2.581.266
- Produk tidak ditemukan: 0
- Jumlah basket: 275.889

Preprocessing memakai `overwrite` pada output lokal dan HDFS. Jalankan hanya jika output belum ada atau memang sengaja ingin dibangun ulang.

Keluar dari container (`exit`) atau buka PowerShell baru. Verifikasi:

```powershell
docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed/
```

Pastikan `baskets` dan `cleaned_transactions` tampil sebelum lanjut.

## 8. Jalankan baseline FP-Growth

Pastikan container masih hidup. Masuk ke Spark:

```powershell
docker exec -it bigdata-spark bash
```

Di dalam container:

```bash
cd /opt/project
export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.01 \
  --min-confidence 0.4 \
  --num-partitions 8 \
  --run-name baseline
```

`minSupport=0.01` adalah titik awal yang direkomendasikan: pada 275.889 basket, sebuah itemset perlu muncul di sekitar 2.759 basket. `minConfidence=0.4` meminta tingkat confidence minimal 40%. Hasil proyek yang sudah diuji sebelumnya:

- Basket dipakai: 275.889
- Frequent itemsets: 50
- Association rules: 0 pada confidence 0.4
- Waktu fit FP-Growth: sekitar 1,8 detik pada lingkungan pengujian tersebut

Peringatan `FPGrowth: Input data is not cached` bukan kegagalan; proses tetap berhasil. `summary.json` mencatat waktu persiapan, fit, labeling, penyimpanan, dan total.

## 9. Jalankan skenario pembanding

Pada data uji proyek, confidence 0.4 menghasilkan nol aturan. Untuk melihat apakah ada aturan dengan ambang lebih rendah, jalankan skenario kedua dengan nama berbeda agar hasil baseline tidak tertimpa:

```bash
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.01 \
  --min-confidence 0.2 \
  --num-partitions 8 \
  --run-name confidence_02
```

Hasil yang sebelumnya teramati: 50 frequent itemsets dan 2 association rules. Ini skenario pembanding, bukan pengganti diam-diam untuk baseline. Laporkan parameter yang menghasilkan tabel/grafik.

Untuk uji support yang berbeda, ubah parameter dan `--run-name`, misalnya:

```bash
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.005 \
  --min-confidence 0.2 \
  --num-partitions 8 \
  --run-name support_005_confidence_02
```

Opsional: `--min-items-per-basket 2` mengecualikan basket satu produk sebelum menghitung support. Default `1` memakai semua basket; pertahankan nilai yang sama saat membandingkan skenario, kecuali memang sedang menguji pengaruhnya.

## 10. Lokasi dan isi hasil

Script menulis hasil Parquet penuh ke HDFS:

```text
/user/falah/results/fpgrowth/<nama-run>/frequent_itemsets/
/user/falah/results/fpgrowth/<nama-run>/association_rules/
```

Ia juga menulis hingga 500 baris teratas ke folder proyek lokal, yang terlihat di PowerShell karena `results/` di-mount ke container:

```text
results/fpgrowth/<nama-run>/frequent_itemsets.csv
results/fpgrowth/<nama-run>/association_rules.csv
results/fpgrowth/<nama-run>/summary.json
```

Cek dari PowerShell:

```powershell
dir results\fpgrowth\baseline
dir results\fpgrowth\confidence_02
Get-Content results\fpgrowth\confidence_02\summary.json
Import-Csv results\fpgrowth\confidence_02\association_rules.csv | Format-Table
```

`frequent_itemsets.csv` memuat `items_ids`, `items_readable`, dan `freq`. `association_rules.csv` memuat antecedent, consequent, support, confidence, dan lift. Kolom `*_readable` memberi label `PRODUCT_ID - SUB_COMMODITY_DESC` (atau kategori komoditas jika subkategori kosong). File CSV dibatasi `--top-n` (default 500); Parquet di HDFS adalah keluaran lengkap.

## 11. Troubleshooting

### `No such container: bigdata-spark`

Pastikan `docker compose config --services` mencantumkan `spark`, lalu `docker compose up -d`. Jika tidak ada `spark`, branch/file Compose yang aktif belum membawa service Spark.

### `/opt/spark/bin/spark-submit` atau `spark-submit` tidak ditemukan

Gunakan path lengkap: `/opt/spark/bin/spark-submit`.

### `ModuleNotFoundError: No module named 'numpy'` / `pandas` / `pytz` / `dateutil`

Pasang paket ke lokasi writable dan ekspor path lagi di shell container yang sama:

```bash
python3 -m pip install --target /tmp/python-packages numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"
```

### `UnknownHostException: namenode`

Di PowerShell cek bahwa NameNode hidup:

```powershell
docker compose ps
docker exec bigdata-spark getent hosts namenode
```

Jika NameNode `Restarting`, periksa `docker logs --tail 80 hadoop-namenode`. Spark dan NameNode harus terhubung ke network Compose yang sama. Jangan mengubah HDFS path sebagai workaround DNS.

### `storage directory ... not accessible` atau permission denied pada `/hadoop/dfs/name`

Cek izin volume dan jalankan perbaikan owner seperti bagian 4. Jangan langsung menghapus volume.

### `NameNode is not formatted`

Format hanya jika storage masih baru/kosong dan data lama tidak perlu dipertahankan. Format satu kali, lalu start ulang NameNode, sesuai bagian 4.

### `Permission denied ... user=spark ... inode="/"` saat tulis ke HDFS

Buat path dan beri ownership:

```powershell
docker exec hadoop-namenode hdfs dfs -mkdir -p /user/falah/processed
docker exec hadoop-namenode hdfs dfs -chown -R spark:supergroup /user/falah
```

### `/user/falah/processed` atau `baskets` tidak ditemukan

NameNode baru diformat atau preprocessing belum sukses menulis HDFS. Cek keberadaan file mentah, siapkan izin, kemudian jalankan preprocessing (bagian 7). Jangan berasumsi output lokal berarti output HDFS juga berhasil.

### Pandas gagal saat `.toPandas()`

Pastikan instalasi Pandas beserta `pytz`, `python-dateutil`, dan `six` berhasil serta `PYTHONPATH` diekspor sebelum `spark-submit`. Frequent itemsets/rules Parquet mungkin sudah tertulis meskipun ekspor CSV gagal; ulangi run dengan nama sama untuk menulis ulang Parquet dan menyelesaikan ekspor.

### Tidak ada association rules

Itu bukan error: kombinasi yang frequent tetap ditemukan, tetapi belum memenuhi minimum confidence. Turunkan confidence ke `0.2` atau `0.1` dan pilih `--run-name` baru. Jangan menghapus hasil run baseline.

## 12. Checklist selesai

- [ ] `docker compose ps` menunjukkan NameNode, DataNode, dan Spark `Up`.
- [ ] `getent hosts namenode` mengembalikan IP.
- [ ] HDFS berisi `processed/baskets` dan `processed/cleaned_transactions`.
- [ ] FP-Growth mencetak `FP-GROWTH SELESAI`.
- [ ] Folder `results/fpgrowth/<nama-run>/` berisi dua CSV dan `summary.json`.
- [ ] Untuk laporan, catat nilai support, confidence, jumlah basket, frequent itemsets, rules, serta waktu pemrosesan.
