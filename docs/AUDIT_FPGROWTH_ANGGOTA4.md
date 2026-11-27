# Laporan Audit Repository — FP-Growth Market Basket Analysis

**Mode audit:** read-only  
**Lokasi:** `C:\Source-Code\python\bigdata-fp`  
**Commit yang diperiksa:** `2ffaf33` (`main`, `origin/main`)  
**Tanggal audit:** 26 November 2026  
**Peran:** Anggota 4 — Eksperimen dan Evaluasi Hasil

Saya **tidak mengubah, menghapus, menambah, atau me-refactor file apa pun**, dan **tidak menjalankan eksperimen FP-Growth baru**. Pemeriksaan dilakukan dengan membaca file, Git, CSV hasil, serta pembacaan data mentah secara read-only menggunakan Python. Semantik Spark diverifikasi dari source Apache Spark 3.5.6 yang digunakan proyek.

Keterangan status:

- **TERVERIFIKASI** — dicek langsung dari file/data di repository.
- **INFERENSI** — disimpulkan dari kode atau source Spark, tetapi tidak dijalankan ulang.
- **BELUM DIVERIFIKASI** — membutuhkan eksekusi program/Docker/HDFS yang tidak tersedia saat audit.

---

## 0. Ringkasan Eksekutif

1. Repository berisi pipeline **script-based**, bukan notebook-based. Tidak ada satu pun file `.ipynb`, dan folder `notebooks/`, `src/`, `docs/`, `presentation/` yang disebut README **tidak ada**.
2. Implementasi FP-Growth Anggota 3 ada di **`scripts/fpgrowth_analysis.py`** (516 baris), memakai **Spark MLlib `FPGrowth`** dengan input `items: array<string>` dari HDFS. Implementasinya cukup rapi, memiliki CLI, validasi parameter, pemetaan nama produk, penyimpanan HDFS + CSV, dan ringkasan JSON.
3. Artefak hasil yang sudah di-commit baru **dua skenario**, keduanya `minSupport = 0.01`:
   - `baseline`: support 0.01, confidence 0.4 → **50 frequent itemsets, 0 rules**
   - `confidence_02`: support 0.01, confidence 0.2 → **50 frequent itemsets, 2 rules**
4. “50 frequent itemsets” itu **bukan 50 kombinasi produk**: 48 adalah singleton dan hanya **2 pasangan** (milk–bananas). Ini penting untuk cara melaporkan hasil.
5. Temuan paling penting untuk Anggota 4: **`fit` time di `summary.json` bukan waktu total FP-Growth**. Berdasarkan source Spark 3.5.6, ekstraksi seluruh frequent itemsets dan pembentukan association rules bersifat lazy; sebagian besar pekerjaan baru terjadi pada tahap `labeling` dan `collect_rules`. Dokumen panduan menyebut “waktu fit FP-Growth sekitar 1,8 detik” — angka itu benar sebagai waktu pemanggilan `fit()`, tetapi **menyesatkan bila disebut sebagai waktu total algoritma FP-Growth**.
6. Belum ada kerangka eksperimen: tidak ada variasi support, tidak ada pengulangan, tidak ada metadata lingkungan, tidak ada tabel agregat, tidak ada notebook evaluasi.
7. **Docker daemon tidak aktif saat audit**, sehingga HDFS, isi Parquet, versi runtime container, dan reproduksibilitas hasil **tidak dapat diverifikasi**. Hasil lokal di `results/` konsisten secara aritmetika dengan data mentah, tetapi provenance eksekusinya tidak dapat dibuktikan hanya dari repository.
8. Rekomendasi utama: **jangan mengubah `fpgrowth_analysis.py` dulu**. Perlakukan sebagai baseline beku. Bangun lapisan eksperimen baru berupa runner + manifest + notebook analisis, dengan nama run unik, tanpa menimpa `baseline` dan `confidence_02`.

**Verdict:** implementasi Anggota 3 layak dijadikan baseline eksperimen, tetapi **belum memadai sebagai perangkat eksperimen dan evaluasi** untuk tugas Anggota 4. Yang perlu ditambahkan bukan perbaikan algoritma, melainkan orkestrasi skenario, pengukuran yang jujur, metadata, dan analisis.

---

## A. Gambaran Umum Repository

### A.1 Identitas dan status Git

| Aspek | Temuan |
|---|---|
| Path lokal | `C:\Source-Code\python\bigdata-fp` |
| Remote | `https://github.com/septian169/bigdata-market-basket-analysis` |
| Branch aktif | `main` |
| HEAD | `2ffaf33` — `Merge pull request #1 from septian169/anggota-2-preprocessing` |
| Status working tree | Bersih, tidak ada perubahan belum di-commit |
| Commit implementasi FP-Growth | `94b97f5` — `Add FP-Growth analysis script, results, and run guides.` |
| Author commit FP-Growth | `Rissal-10`, 25 November 2026 |
| Remote branch | `origin/anggota-3-FP-Growth` juga menunjuk `94b97f5` |
| `git diff main origin/anggota-3-FP-Growth` | Kosong — isi branch sudah sama dengan `main` |
| Branch remote lain | `origin/anggota-2-preprocessing` juga menunjuk `94b97f5` |

Catatan provenance: branch `anggota-2-preprocessing` dan `anggota-3-FP-Growth` **menunjuk commit yang sama**. Commit FP-Growth kemudian masuk ke `main` lewat merge commit berjudul PR `anggota-2-preprocessing`. Secara teknis kode sudah ada di `main`, tetapi penamaan branch/PR tidak mencerminkan pemisahan tanggung jawab Anggota 2 vs Anggota 3. Untuk laporan, sebutkan commit hash agar tidak ambigu.

### A.2 Struktur folder aktual

```text
bigdata-fp/
├── .gitignore
├── docker-compose.yml
├── README.md
├── requirements.txt
├── struktur-proyek.txt
├── data/
│   ├── raw/                 # dataset Dunnhumby (ignored Git) + .gitkeep
│   └── processed/           # hanya .gitkeep
├── docker/
│   └── hadoop/
│       ├── core-site.xml
│       └── hdfs-site.xml
├── PANDUAN CARA RUN/
│   ├── fpgrowth.md
│   └── panduan-run-fpgrowth.md
├── results/
│   ├── .gitkeep
│   └── fpgrowth/
│       ├── baseline/
│       │   ├── association_rules.csv
│       │   ├── frequent_itemsets.csv
│       │   └── summary.json
│       └── confidence_02/
│           ├── association_rules.csv
│           ├── frequent_itemsets.csv
│           └── summary.json
└── scripts/
    ├── check_basket_products.py
    ├── check_data_quality.py
    ├── fpgrowth_analysis.py
    ├── inspect_dataset.py
    ├── inspect_quantity.py
    ├── inspect_spark_data.py
    ├── inspect_zero_quantity.py
    ├── preprocess_data.py
    ├── test_spark_hdfs.py
    └── validate_preprocessed.py
```

### A.3 Ketidaksesuaian dengan dokumentasi

**TERVERIFIKASI.** README (`README.md:68-96`) dan `struktur-proyek.txt` menggambarkan struktur berikut:

```text
notebooks/
src/ingestion/
src/preprocessing/
src/analysis/
src/models/
src/evaluation/
docs/
presentation/
```

Kenyataannya:

- Tidak ada folder `notebooks/`, `src/`, `docs/`, maupun `presentation/`.
- Tidak ada file `.ipynb` sama sekali.
- Seluruh kode berada di `scripts/`, bukan di `src/`.
- `README.md:110-113` masih menyatakan proyek “dalam tahap persiapan lingkungan”, padahal implementasi FP-Growth dan hasil baseline sudah ada.
- Tabel pembagian tim di `README.md:98-108` menyebut **Anggota 4: FP-Growth dan evaluasi**, sedangkan docstring `scripts/fpgrowth_analysis.py:4` menyebut **Anggota 3: Implementasi Algoritma FP-Growth**. Ini kontradiksi peran yang perlu diluruskan di laporan akhir.
- `README.md` tidak memuat quickstart menjalankan pipeline; instruksi ada di `PANDUAN CARA RUN/`.
- `struktur-proyek.txt` mendaftar folder yang tidak ada.

**Implikasi:** jangan menganggap README sebagai sumber kebenaran struktur. Sumber kebenaran adalah isi filesystem dan commit Git.

### A.4 Lingkungan yang didefinisikan repository

Berdasarkan `docker-compose.yml`:

| Komponen | Konfigurasi |
|---|---|
| NameNode | image `apache/hadoop:3.4.3`, container `hadoop-namenode`, port `9870` dan `9000` |
| DataNode | image `apache/hadoop:3.4.3`, container `hadoop-datanode`, port `9864` |
| Spark | image `apache/spark:3.5.6`, container `bigdata-spark`, port UI `4041:4040` |
| Mode Spark | `local[*]` saat dijalankan lewat `spark-submit`; **bukan cluster Spark standalone/YARN** |
| HDFS replication | `1` (`docker/hadoop/hdfs-site.xml`) |
| Default filesystem | `hdfs://namenode:9000` (`docker/hadoop/core-site.xml`) |
| Volume proyek | `./data`, `./scripts`, `./results` di-mount ke `/opt/project/...` |
| Konfigurasi Hadoop | `core-site.xml` dan `hdfs-site.xml` di-mount ke NameNode/DataNode serta `/opt/spark/conf` |
| `HADOOP_CONF_DIR` | `/opt/spark/conf` |
| Jupyter | **tidak ada service/port Jupyter** |

Ini adalah arsitektur **single-node / pseudo-distributed**: satu NameNode, satu DataNode, satu container Spark, mode `local[*]`. HDFS memang dipakai, tetapi komputasi Spark tidak terdistribusi ke beberapa worker. Untuk laporan, sebutkan ini secara eksplisit agar klaim “big data” tidak berlebihan.

### A.5 Lingkungan host saat audit

| Item | Nilai |
|---|---|
| OS | Windows (PowerShell) |
| CPU | Intel Core i5-12450HX, 8 core / 12 logical |
| RAM | 12.585.784.320 bytes ≈ 12 GB |
| Docker CLI | `29.7.2` |
| Docker Compose | `v5.5.1` |
| Docker daemon | **TIDAK AKTIF** — `docker compose ps` gagal koneksi ke `dockerDesktopLinuxEngine` |
| Python host | 3.14.0 |
| Paket host | `pandas`, `numpy`, `matplotlib` tersedia; **`pyspark` dan `jupyter` tidak tersedia** |
| Java host | tidak ditemukan di PATH |

Karena Docker daemon mati, status container, HDFS, versi Python/JVM di dalam container, dan isi output Parquet **tidak dapat diperiksa**. Ini bukan berarti hasilnya hilang; statusnya **tidak diketahui** sampai Docker dinyalakan.

### A.6 Karakter proyek

- Dataset: Dunnhumby **The Complete Journey**, panel 2.500 rumah tangga.
- Volume mentah yang digunakan: `transaction_data.csv` ≈ 135 MiB, `product.csv` ≈ 6,1 MiB.
- Total seluruh isi `data/raw/`: ≈ **807,8 MiB**.
- Ini bukan volume “big data” raksasa, tetapi cukup untuk demonstrasi pipeline HDFS + Spark. Kejujuran ini penting di laporan.
- Tidak ada train/test split karena association rule mining bersifat **deskriptif/unsupervised**, bukan prediksi berlabel.

---

## B. Implementasi FP-Growth yang Sudah Dibuat Anggota 3

### B.1 File utama

**`scripts/fpgrowth_analysis.py`** — 516 baris, satu-satunya implementasi FP-Growth.

Fungsi dan bagian penting:

| Baris | Bagian | Isi |
|---:|---|---|
| 1–18 | Docstring | Menyebut script sebagai bagian Anggota 3 dan contoh pemakaian |
| 20–38 | Import | `argparse`, `json`, `time`, `pathlib`, `pyspark.ml.fpm.FPGrowth`, fungsi DataFrame |
| 44–53 | Default path | HDFS baskets, cleaned transactions, output, dan `results/fpgrowth` |
| 60–133 | `parse_args()` | 10 argumen CLI |
| 140–161 | `build_product_mapping()` | Memetakan `PRODUCT_ID` → nama produk |
| 164–185 | `load_mapping_or_fallback()` | Fallback jika mapping gagal/kosong |
| 192–231 | `add_readable()` | Menambahkan kolom `*_readable` dan `*_ids` |
| 238–512 | `main()` | Pipeline lengkap |
| 241–246 | Validasi parameter | Support, confidence, minimal item |
| 250–261 | SparkSession | Membuat session dan set log level |
| 283–305 | Baca basket | Parquet HDFS, hitung, filter, cache |
| 312 | Mapping | Memanggil pemetaan produk |
| 322–333 | FP-Growth | Konfigurasi dan `fit()` |
| 345–358 | Frequent itemsets | Labeling, cache, hitung |
| 368–382 | Association rules | Labeling, cache, hitung |
| 392–413 | Simpan HDFS | Parquet itemsets dan rules |
| 421–448 | Simpan CSV | Top-N ke folder lokal |
| 452–483 | Ringkasan | `summary.json` |
| 512 | Stop | `spark.stop()` |

### B.2 Parameter CLI

| Argumen | Default | Validasi | Fungsi |
|---|---:|---|---|
| `--baskets-path` | `hdfs://namenode:9000/user/falah/processed/baskets` | — | Input Parquet basket |
| `--cleaned-path` | `hdfs://namenode:9000/user/falah/processed/cleaned_transactions` | — | Sumber nama produk |
| `--output-path` | `hdfs://namenode:9000/user/falah/results/fpgrowth` | — | Basis output HDFS |
| `--results-dir` | `results/fpgrowth` | — | Basis output lokal |
| `--min-support` | `0.01` | `(0, 1]` | Minimum support itemset |
| `--min-confidence` | `0.4` | `[0, 1]` | Minimum confidence rule |
| `--min-items-per-basket` | `1` | `>= 1` | Filter ukuran basket |
| `--num-partitions` | `0` | tidak divalidasi | Partisi FP-Growth **dan** `spark.sql.shuffle.partitions` bila > 0 |
| `--run-name` | `baseline` | tidak divalidasi | Subfolder output |
| `--top-n` | `500` | tidak divalidasi | Jumlah baris CSV lokal |

Catatan: `--num-partitions 0` berarti Spark memakai partition default untuk FP-Growth, tetapi `spark.sql.shuffle.partitions` **tidak diubah** sehingga join/groupBy labeling memakai default Spark (umumnya 200). Panduan selalu memakai `8`, sehingga dalam run yang terdokumentasi keduanya 8.

### B.3 Alur implementasi

```text
1. Parse argumen dan validasi
2. Buat SparkSession
3. Baca Parquet baskets dari HDFS
4. Hitung total basket
5. Jika min_items_per_basket > 1 → filter size(items) >= nilai
6. Ambil kolom "items" saja → cache → hitung basket yang dipakai
7. Baca cleaned_transactions → bangun mapping PRODUCT_ID → nama
8. FPGrowth(minSupport, minConfidence, itemsCol="items").fit(baskets)
9. Labeli frequent itemsets → cache → hitung jumlah
10. Labeli association rules (dua kolom array) → cache → hitung jumlah
11. Tulis Parquet lengkap ke HDFS
12. Ambil top-N → tulis CSV lokal
13. Tulis summary.json
14. Cetak ringkasan → spark.stop()
```

### B.4 Pembacaan data dan integrasi HDFS

- Input FP-Growth **bukan CSV mentah**, melainkan Parquet hasil preprocessing:
  - `hdfs://namenode:9000/user/falah/processed/baskets`
  - `hdfs://namenode:9000/user/falah/processed/cleaned_transactions`
- Path HDFS di-hardcode di `fpgrowth_analysis.py:44-52`, tetapi dapat dioverride lewat CLI.
- HDFS diakses eksplisit dengan skema `hdfs://namenode:9000`, tidak bergantung pada `fs.defaultFS`, meskipun `core-site.xml` juga mengarah ke sana.
- Spark container mendapat konfigurasi Hadoop melalui mount dan `HADOOP_CONF_DIR` (`docker-compose.yml:45-54`).
- Bila `baskets` tidak ada/tidak bisa dibaca, program gagal. Tidak ada fallback ke data lokal untuk baskets.
- Bila mapping produk gagal, ada fallback: label menjadi `PRODUCT_ID` saja. Namun **status fallback tidak dicatat di `summary.json`**, hanya dicetak ke stdout.

### B.5 Pembentukan mapping nama produk

`build_product_mapping()` (`fpgrowth_analysis.py:140-161`):

```text
cleaned_transactions
  → select PRODUCT_ID (cast string), SUB_COMMODITY_DESC, COMMODITY_DESC
  → groupBy PRODUCT_ID
  → name = coalesce(max(SUB_COMMODITY_DESC), max(COMMODITY_DESC))
```

Konsekuensi:

- Nama yang ditampilkan adalah **sub-komodi**, bukan nama unik produk.
- Banyak `PRODUCT_ID` berbeda punya nama sub-komodi sama. Contoh terverifikasi: **8 produk** berlabel `FLUID MILK WHITE ONLY`, **3 produk** berlabel `MAINSTREAM WHITE BREAD`, dan **2 produk** berlabel `EGGS - LARGE`.
- Label tidak membedakan merek, ukuran, atau varian.
- Mapping dibangun dari 2.581.266 baris `cleaned_transactions`, bukan dari `product.csv` yang hanya 92.353 baris. Ini benar secara hasil, tetapi lebih mahal dari necessary.
- 15 produk di `product.csv` punya deskripsi kosong/spasi, tetapi semuanya hanya muncul pada baris `QUANTITY = 0`, sehingga **tidak masuk** ke `cleaned_transactions` dan tidak memengaruhi hasil. Ini terverifikasi.
- `coalesce(max(...))` tidak akan melakukan fallback bila `SUB_COMMODITY_DESC` berisi string kosong/spasi, karena bukan `NULL`. Saat ini tidak berdampak karena 15 produk tersebut tidak masuk data bersih.

### B.6 `add_readable()`

Fungsi (`fpgrowth_analysis.py:192-231`):

1. Ambil semua kolom selain array target.
2. `explode` array target menjadi baris per `product_id`.
3. Left join ke mapping.
4. Bentuk label `"PRODUCT_ID - NAMA"`, atau hanya `PRODUCT_ID` bila nama null.
5. Group kembali berdasarkan semua kolom lain + array asli.
6. `sort_array(collect_list(label))` → `<kolom>_readable`.
7. `array_join(array_asli, ", ")` → `<kolom>_ids`.

Ini dipanggil untuk `items` (itemsets) dan dua kali untuk `antecedent`, `consequent` (rules).

**Temuan penting:** `*_ids` mempertahankan urutan array asli, sedangkan `*_readable` diurutkan secara leksikografis oleh `sort_array`. Kedua kolom **tidak dijamin sejajar posisi**. Contoh nyata di `results/fpgrowth/confidence_02/frequent_itemsets.csv`:

```text
items_ids      : 995242, 1082185
items_readable : 1082185 - BANANAS, 995242 - FLUID MILK WHITE ONLY
```

Jika pembaca melakukan zip berdasarkan posisi, interpretasinya salah. Untuk analisis, gunakan `*_ids` sebagai kunci dan lookup label per ID, bukan berasumsi urutan sama.

### B.7 Konfigurasi FP-Growth

```python
fpgrowth = FPGrowth(
    minSupport=args.min_support,
    minConfidence=args.min_confidence,
    itemsCol="items",
)
if args.num_partitions > 0:
    fpgrowth.setNumPartitions(args.num_partitions)

model = fpgrowth.fit(baskets)
```

- `itemsCol="items"`; kolom basket lain diabaikan.
- `minSupport` dan `minConfidence` diteruskan ke MLlib.
- `numPartitions` hanya diset bila > 0.
- Model tidak disimpan (`model.save` tidak ada).
- `transform()` tidak dipanggil; yang diambil hanya `freqItemsets` dan `associationRules`.
- Tidak ada `minLift`, `maxPatternLength`, atau filter ukuran itemset.

### B.8 Pembentukan dan penyimpanan hasil

**Frequent itemsets** (`:345-358`):

```python
itemsets = add_readable(model.freqItemsets, "items", mapping).cache()
itemset_count = itemsets.count()
```

- `model.freqItemsets` berisi seluruh frequent itemset yang lolos support, termasuk singleton.
- Kolom akhir: `items`, `freq`, `items_readable`, `items_ids`.
- Jika nol, program hanya memberi saran menurunkan support; **tidak error**.

**Association rules** (`:368-382`):

```python
rules = add_readable(model.associationRules, "antecedent", mapping)
rules = add_readable(rules, "consequent", mapping).cache()
rule_count = rules.count()
```

- Kolom MLlib: `antecedent`, `consequent`, `confidence`, `lift`, `support`.
- Kolom tambahan: `antecedent_readable`, `antecedent_ids`, `consequent_readable`, `consequent_ids`.
- Jika nol, program memberi saran menurunkan confidence; **tidak error**.

**Output HDFS** (`:392-413`):

```text
<output-path>/<run-name>/frequent_itemsets/
<output-path>/<run-name>/association_rules/
```

- Mode `overwrite`.
- Itemsets diurutkan `freq` menurun sebelum ditulis.
- Rules diurutkan `lift` menurun, lalu `confidence` menurun.
- `orderBy` sebelum `write` menambah biaya sort global; tidak menjamin urutan baris di dalam file Parquet, hanya urutan partisi penulisan.
- Nama run yang sama akan **menimpa** output HDFS lama tanpa konfirmasi.

**Output lokal** (`:421-448`):

```text
<results-dir>/<run-name>/frequent_itemsets.csv
<results-dir>/<run-name>/association_rules.csv
<results-dir>/<run-name>/summary.json
```

- CSV hanya **top-N** (default 500), bukan seluruh hasil.
- CSV itemsets: `items_ids, items_readable, freq`
- CSV rules: `antecedent_ids, antecedent_readable, consequent_ids, consequent_readable, support, confidence, lift`
- `summary.json` ditulis setelah `total_time` dihitung.

**Ringkasan** (`:450-487`):

```json
{
  "run_name": "...",
  "parameters": {
    "min_support": 0.01,
    "min_confidence": 0.4,
    "min_items_per_basket": 1,
    "num_partitions": 8
  },
  "data": {
    "baskets_total": 275889,
    "baskets_used": 275889,
    "frequent_itemsets": 50,
    "association_rules": 0
  },
  "timing_seconds": {
    "prepare": 5.044,
    "fit": 1.85,
    "labeling": 1.51,
    "collect_rules": 0.78,
    "write_hdfs": 1.119,
    "total": 12.165
  },
  "paths": { "...": "..." }
}
```

### B.9 Yang sudah baik dari implementasi Anggota 3

- Memakai API resmi **Spark MLlib FP-Growth**, bukan implementasi manual yang tidak teruji.
- Pemisahan preprocessing dan mining jelas: FP-Growth membaca Parquet, bukan CSV mentah.
- CLI eksplisit dan mudah direproduksi.
- Validasi rentang support/confidence/min item.
- Ada penanganan basket kosong dan pesan diagnostik bila itemset/rules nol.
- Menyimpan **hasil lengkap** ke HDFS dan **sampel top-N** ke CSV; ini desain yang tepat.
- Menyimpan `summary.json` dengan parameter, jumlah data, jumlah hasil, dan waktu per tahap.
- Label produk dibuat human-readable tanpa menghilangkan `PRODUCT_ID`.
- `collect_set` pada preprocessing menjamin tidak ada item duplikat dalam satu basket — syarat FP-Growth Spark.
- Cache baskets dan hasil labeling mengurangi recomputasi pada beberapa aksi.
- Dokumentasi runbook cukup rinci dan sudah mencakup troubleshooting umum.

### B.10 Batasan implementasi yang perlu disadari

- Hanya satu Confidence dan satu Support per eksekusi; tidak ada loop skenario.
- Tidak ada mekanisme pencegahan overwrite.
- Tidak ada pencatatan commit, versi Spark, CPU, RAM, image digest, atau timestamp.
- Tidak ada pengulangan pengukuran.
- Tidak ada pemisahan waktu “mining itemset” vs “membentuk rule” yang murni.
- Hanya consequent tunggal (batasan Spark MLlib, bukan bug script).
- `minConfidence` tidak memengaruhi itemset, hanya rule.
- Tidak ada filter lift.
- `fit` time bukan total waktu algoritma (dibahas di E).
- `top_n` tidak membatasi proses mining/labeling, hanya CSV.
- Semua rule dilabeli sebelum diambil top-N, sehingga volume rule besar bisa membebani driver.
- `--results-dir` relatif terhadap current working directory.
- Path HDFS mengandung nama user `falah` yang hardcoded.
- `time.time()` bukan monotonic clock.
- Tidak ada `try/finally` untuk memastikan `spark.stop()` saat error.
- Mapping gagal tidak tercatat di summary.

---

## C. Struktur dan Format Dataset Input

### C.1 File dataset yang tersedia

`data/raw/` berisi 8 CSV, satu `link.txt`, dan `.gitkeep`:

| File | Ukuran | Dipakai pipeline? |
|---|---:|---|
| `transaction_data.csv` | 141.742.346 B ≈ 135,2 MiB | **Ya** |
| `product.csv` | 6.429.896 B ≈ 6,13 MiB | **Ya** |
| `causal_data.csv` | 695.858.427 B ≈ 663,6 MiB | Tidak |
| `coupon.csv` | 2.822.804 B ≈ 2,69 MiB | Tidak |
| `coupon_redempt.csv` | 54.108 B | Tidak |
| `campaign_table.csv` | 95.874 B | Tidak |
| `campaign_desc.csv` | 540 B | Tidak |
| `hh_demographic.csv` | 43.233 B | Tidak |
| `link.txt` | 39 B | Sumber: `https://www.dunnhumby.com/source-files/` |
| **Total** | **807,8 MiB** | Hanya 2 CSV untuk pipeline |

Tidak ada checksum resmi di repository. Fingerprint yang dihitung saat audit (read-only):

```text
transaction_data.csv
  SHA-256: 3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476

product.csv
  SHA-256: 7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949

scripts/fpgrowth_analysis.py
  SHA-256: 913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60

scripts/preprocess_data.py
  SHA-256: 61EC05BFA0789A9B3D5F41FB2DE3047472A0649D92C011EC53E86CC957342777

docker-compose.yml
  SHA-256: 14C12B4BC2C9BABB6E0BFDEDDCD9B28968551588CD4A32F0A68634E6C167D69E
```

Hash ini bukan bagian dari repository; dihitung saat audit. Untuk eksperimen berikutnya, hash dataset dan script sebaiknya dicatat otomatis oleh runner.

### C.2 Skema `transaction_data.csv`

Kolom yang tersedia:

```text
household_key, BASKET_ID, DAY, PRODUCT_ID, QUANTITY, SALES_VALUE,
STORE_ID, RETAIL_DISC, TRANS_TIME, WEEK_NO, COUPON_DISC, COUPON_MATCH_DISC
```

Yang dipakai pipeline: `household_key`, `BASKET_ID`, `DAY`, `PRODUCT_ID`, `QUANTITY` (filter > 0).  
Kolom lain tersedia tetapi tidak masuk fitur FP-Growth. Ini modelling choice yang perlu dinyatakan di laporan.

### C.3 Skema `product.csv`

```text
PRODUCT_ID, MANUFACTURER, DEPARTMENT, BRAND,
COMMODITY_DESC, SUB_COMMODITY_DESC, CURR_SIZE_OF_PRODUCT
```

Yang dipakai: `PRODUCT_ID`, `SUB_COMMODITY_DESC`, dan `COMMODITY_DESC` (fallback label).

### C.4 Hasil verifikasi read-only data mentah

Dibaca dengan Python `csv` (bukan Spark, bukan pipeline):

| Metrik | Nilai | Status |
|---|---:|---|
| Baris transaksi | 2.595.732 | TERVERIFIKASI |
| Baris dengan `QUANTITY > 0` | 2.581.266 | TERVERIFIKASI |
| Baris `QUANTITY = 0` | 14.466 | TERVERIFIKASI |
| Baris `QUANTITY < 0` | 0 | TERVERIFIKASI |
| `BASKET_ID` unik (seluruh baris) | 276.484 | TERVERIFIKASI |
| Basket dengan ≥1 baris positif | **275.889** | TERVERIFIKASI; cocok runbook |
| Basket yang seluruhnya nol | 595 | TERVERIFIKASI |
| Rumah tangga unik | 2.500 | TERVERIFIKASI |
| Produk unik di transaksi (semua) | 92.339 | TERVERIFIKASI |
| Produk unik di transaksi positif | 92.015 | TERVERIFIKASI |
| Produk unik di `product.csv` | 92.353 | TERVERIFIKASI |
| Produk transaksi tidak ada di master | **0** | TERVERIFIKASI |
| Produk master tidak pernah muncul positif | 338 | TERVERIFIKASI |
| Duplikasi pasangan basket–produk positif | **0** | TERVERIFIKASI |
| Basket satu produk | **60.370** (21,88%) | TERVERIFIKASI |
| Basket ≥ 2 produk | **215.519** (78,12%) | TERVERIFIKASI |
| Rata-rata item per basket | 9,356 | TERVERIFIKASI |
| Median item per basket | 5 | TERVERIFIKASI |
| Maksimum item per basket | **168** | TERVERIFIKASI |
| `DAY` | 1–711 | TERVERIFIKASI |
| `WEEK_NO` | 1–102 | TERVERIFIKASI |
| `STORE_ID` unik | 582 | TERVERIFIKASI |
| `QUANTITY` maksimum | 89.638 | TERVERIFIKASI; outlier, tidak memengaruhi support |
| Produk dengan deskripsi kosong | 15 | TERVERIFIKASI |
| Produk deskripsi kosong yang muncul positif | **0** | TERVERIFIKASI |

**Kesimpulan C.4:** angka preprocessing di runbook konsisten dengan data mentah lokal. Ini bukan bukti bahwa HDFS berisi data yang sama, tetapi bukti bahwa data mentah lokal dapat menghasilkan angka tersebut.

### C.5 Definisi basket dan item

Dari `scripts/preprocess_data.py:114-127`:

```python
basket_data = (
    cleaned_data
    .groupBy("household_key", "BASKET_ID", "DAY")
    .agg(collect_set(col("PRODUCT_ID").cast("string")).alias("items"))
    .filter(size(col("items")) > 0)
)
```

- **Satu basket** = kombinasi `(household_key, BASKET_ID, DAY)`.
- **Satu item** = `PRODUCT_ID` yang dikonversi ke string.
- `collect_set` membuat item unik dan menghilangkan urutan.
- Basket kosong dibuang.
- 595 basket `QUANTITY = 0` otomatis hilang.
- Tidak ada pembobotan quantity: 1 atau 100 unit produk yang sama tetap satu item.
- Tidak ada agregasi ke kategori: dua SKU berbeda adalah dua item berbeda.

### C.6 Skema output preprocessing (input FP-Growth)

**`baskets`** — `preprocess_data.py:114-127`:

```text
household_key, BASKET_ID, DAY, items: array<string>
```

`fpgrowth_analysis.py` hanya memakai kolom `items`. Tiga kolom lain tidak dibaca.

**`cleaned_transactions`** — `preprocess_data.py:90-102`:

```text
household_key, BASKET_ID, DAY, PRODUCT_ID, QUANTITY, SALES_VALUE,
STORE_ID, DEPARTMENT, BRAND, COMMODITY_DESC, SUB_COMMODITY_DESC
```

Tipe pastinya **BELUM DIVERIFIKASI** karena Parquet tidak tersedia saat audit.

### C.7 Denominasi support dan implikasi basket satu item

N = **275.889** basket. Ini adalah penyebut support.

- 60.370 basket (21,88%) hanya berisi satu produk.
- Basket satu item tidak bisa membentuk rule antar-produk, tetapi **tetap masuk penyebut** support.
- Jika `--min-items-per-basket 2` dipakai, N berubah menjadi 215.519. Support, lift, dan jumlah itemset **tidak boleh dibandingkan langsung** dengan baseline. Jadikan eksperimen sensitivitas terpisah.

Tabel efektif support count untuk berbagai threshold:

| minSupport | Min count |
|---:|---:|
| 0,010 | 2.759 |
| 0,005 | 1.380 |
| 0,0025 | 690 |
| 0,001 | 276 |
| 0,0005 | 138 |

### C.8 Kualitas data dan keterbatasan yang relevan

- Tidak ada `QUANTITY` negatif; 14.466 baris nol dihapus.
- Produk master unik; join tidak menggandakan baris.
- Tidak ada produk transaksi yang hilang dari master.
- Dataset adalah **panel 2.500 rumah tangga**, bukan seluruh pelanggan retailer.
- Basket dari rumah tangga yang sama sepanjang 711 hari tidak independen secara statistik.
- Support/confidence/lift adalah statistik deskriptif sampel, bukan uji signifikansi.
- Nama item tidak unik secara semantik (8 produk "FLUID MILK WHITE ONLY").
- Dataset mentah tidak di-commit; tidak ada checksum di repo.

---

## D. Alur Eksekusi Program

### D.1 Diagram alur

```text
data/raw/transaction_data.csv ──┐
                                ├──► preprocess_data.py ──► HDFS /user/falah/processed/
data/raw/product.csv ───────────┘                               ├── baskets
                                                                └── cleaned_transactions
                                                                          │
                                                                          ▼
                                                                fpgrowth_analysis.py
                                                                          │
                                              ┌───────────────────────────┼───────────────────────┐
                                              ▼                           ▼                       ▼
                                   HDFS frequent_itemsets      HDFS association_rules   results/<run>/*.csv
                                                                                           + summary.json
```

### D.2 Prasyarat

1. Docker Desktop berjalan (saat audit: **tidak aktif**).
2. Tiga container aktif: `hadoop-namenode`, `hadoop-datanode`, `bigdata-spark`.
3. Dataset mentah ada di `data/raw/`.
4. HDFS sudah diformat dan direktori `/user/falah/processed` dapat ditulis.
5. Di container Spark tersedia `numpy`, `pandas`, `pytz`, `python-dateutil`, `six`.
6. Preprocessing sudah menghasilkan `baskets` dan `cleaned_transactions` di HDFS.

### D.3 Langkah menjalankan sesuai runbook

```powershell
# 1. Nyalakan environment
docker compose up -d
docker compose ps
docker exec bigdata-spark getent hosts namenode

# 2. Siapkan HDFS bila baru
docker exec hadoop-namenode hdfs dfs -mkdir -p /user/falah/processed
docker exec hadoop-namenode hdfs dfs -chown -R spark:supergroup /user/falah

# 3. Cek output preprocessing
docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed/
```

```bash
# 4. Pasang dependensi Python di container
docker exec -it bigdata-spark bash
cd /opt/project
python3 -m pip install --target /tmp/python-packages \
  numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"

# 5. Jalankan FP-Growth (run name BARU, bukan "baseline")
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.01 \
  --min-confidence 0.4 \
  --num-partitions 8 \
  --run-name exp_repro_s0p010_c0p40_r01
```

### D.4 Titik rawan eksekusi

| Titik | Dampak | Mitigasi |
|---|---|---|
| Docker daemon mati | Semua perintah gagal | Nyalakan Docker Desktop; cek `docker compose ps` |
| Container dibuat ulang | `/tmp/python-packages` hilang | Pasang ulang paket |
| `PYTHONPATH` tidak diexport | `ModuleNotFoundError: pandas` | Export di shell yang sama |
| Bekerja bukan dari `/opt/project` | `results/` ditulis ke lokasi lain | Gunakan `--results-dir` absolut |
| HDFS belum diformat | NameNode gagal start | Ikuti panduan; format hanya bila data lama tidak diperlukan |
| Nama run sudah ada | HDFS dan CSV lama **tertimpa** | Gunakan run name unik |
| Support terlalu rendah | Itemset/rule meledak, OOM | Pilot bertahap; pantau Spark UI |
| Zero rules | Bukan error | Turunkan confidence; dokumentasikan |

### D.5 Status eksekusi saat audit

- Tidak ada `spark-submit` atau eksperimen baru yang dijalankan.
- `docker compose ps` gagal karena daemon tidak aktif; bukan bukti container bermasalah.
- `data/processed/` hanya berisi `.gitkeep`.
- HDFS **tidak dapat diperiksa** — BELUM DIVERIFIKASI.
- Host Python 3.14; `pyspark` 3.5.6 kemungkinan tidak kompatibel. Gunakan container.

---

## E. Parameter dan Metrik Evaluasi

### E.1 Parameter yang benar-benar dipakai

| Parameter | Default script | Nilai pada artefak | Dampak |
|---|---:|---:|---|
| `minSupport` | 0.01 | 0.01 | Ambang frequent itemset |
| `minConfidence` | 0.4 | 0.4 dan 0.2 | Ambang rule; tidak mengubah itemset |
| `minItemsPerBasket` | 1 | 1 | Menentukan penyebut N |
| `numPartitions` | 0 (CLI), 8 (run) | 8 | Partisi FP-Growth + shuffle |
| `topN` | 500 | 500 | Jumlah baris CSV lokal |

### E.2 Rumus metrik

Untuk N = 275.889:

```
Support itemset I      = freq(I) / N
Support rule A → B     = freq(A ∪ B) / N
Confidence A → B       = freq(A ∪ B) / freq(A)
Lift A → B             = Confidence(A → B) / Support(B)
                       = N × freq(A ∪ B) / (freq(A) × freq(B))
```

Rumus turunan aman dari CSV:

```
antecedent_support = support / confidence    (confidence > 0)
consequent_support = confidence / lift       (lift > 0)
```

### E.3 Metrik yang tersedia di output

| Metrik | Tersedia? | Lokasi | Catatan |
|---|---|---|---|
| `freq` itemset | Ya | `frequent_itemsets.csv`, Parquet | Jumlah basket |
| Support itemset | Tidak langsung | Turunkan `freq / N` | N ada di summary |
| Support rule | Ya | `association_rules.csv` | Support union |
| Confidence rule | Ya | CSV | — |
| Lift rule | Ya | CSV | — |
| Panjang itemset | Tidak | — | Turunkan dari array |
| Filter lift | Tidak | — | Lakukan post-hoc |
| Leverage / conviction | Tidak | — | Hitung dari support |
| Uji signifikansi | Tidak | — | Tidak ada |

### E.4 Batasan struktural Spark MLlib yang wajib dilaporkan

Berdasarkan source Apache Spark 3.5.6 `AssociationRules.scala`:

> *"This method only generates association rules which have a single item as the consequent."*

Implikasi:

- Rule selalu berbentuk `antecedent (array) → consequent (satu item)`.
- Itemset `{A,B,C}` hanya menghasilkan `{A,B}→C`, `{A,C}→B`, `{B,C}→A`; tidak `{A}→{B,C}`.
- Ini bukan bug Anggota 3; ini batasan MLlib yang harus masuk metodologi laporan.

### E.5 Pengaruh parameter pada hasil

| Perubahan | Frequent itemsets | Association rules | Nilai metrik rule |
|---|---|---|---|
| `minSupport` turun | **Bertambah** | Bertambah | Rule baru muncul; nilai lama tidak berubah |
| `minConfidence` turun | **Tidak berubah** | Bertambah | Nilai lama tidak berubah; hanya filter |
| `minItemsPerBasket` naik | Bisa berubah | Bisa berubah | **N berubah**; semua metrik berubah |
| `numPartitions` berubah | Tidak | Tidak | Hanya performa |
| `topN` berubah | Tidak | Tidak | Hanya CSV lokal |

Konsekuensi penting:

- Pada support tetap, itemset untuk confidence 0.4 dan 0.2 **harus identik** → terverifikasi (hash sama).
- Jumlah rule monoton tidak menurun ketika confidence diturunkan → gunakan sebagai uji validitas.
- Jangan membandingkan support/lift lintas `minItemsPerBasket` tanpa penanda denominator berubah.

### E.6 Hasil terukur yang tersedia

**Frequent itemsets:**

| Run | Support | Confidence | Jumlah | Komposisi |
|---|---:|---:|---:|---|
| `baseline` | 0,01 | 0,4 | 50 | 48 singleton + 2 pasangan |
| `confidence_02` | 0,01 | 0,2 | 50 | 48 singleton + 2 pasangan |

Kedua CSV itemset identik byte-for-byte (SHA-256 `85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB`).

**Itemset teratas (N = 275.889):**

| PRODUCT_ID | Label | Freq | Support |
|---|---|---:|---:|
| 1082185 | BANANAS | 29.757 | 0,107859 |
| 6534178 | GASOLINE-REG UNLEADED | 19.820 | 0,071840 |
| 1029743 | FLUID MILK WHITE ONLY | 14.405 | 0,052213 |
| 995242 | FLUID MILK WHITE ONLY | 12.528 | 0,045410 |
| 1106523 | FLUID MILK WHITE ONLY | 9.791 | 0,035489 |
| 981760 | EGGS - X-LARGE | 9.119 | 0,033053 |
| 1133018 | FLUID MILK WHITE ONLY | 7.305 | 0,026478 |
| 883404 | MAINSTREAM WHITE BREAD | 6.897 | 0,024999 |
| 951590 | MAINSTREAM WHITE BREAD | 6.125 | 0,022201 |
| 826249 | HAMBURGER BUNS | 5.502 | 0,019943 |

**Dua pasangan frequent:**

| Itemset | Freq | Support |
|---|---:|---:|
| {1029743, 1082185} = milk + bananas | 3.442 | 0,012476 |
| {995242, 1082185} = milk + bananas | 2.987 | 0,010827 |

**Association rules pada `confidence_02`:**

| Antecedent | Consequent | Support | Confidence | Lift |
|---|---|---:|---:|---:|
| 1029743 (milk) | 1082185 (bananas) | 0,012476032 | 0,238944811 | 2,215352519 |
| 995242 (milk) | 1082185 (bananas) | 0,010826818 | 0,238425926 | 2,210541731 |

**Verifikasi aritmetika (TERVERIFIKASI):**

```
Rule 1:
  antecedent 1029743 = 14.405 basket
  union              =  3.442 basket
  consequent 1082185 = 29.757 basket
  N                  = 275.889

  support    = 3.442 / 275.889 = 0,012476032027373327  ✔
  confidence = 3.442 / 14.405 = 0,23894481082957306   ✔
  lift       = 0,23894... / (29.757 / 275.889)
             = 2,215352519237829                       ✔

Rule 2:
  support    = 2.987 / 275.889 = 0,010826818031889637  ✔
  confidence = 2.987 / 12.528 = 0,23842592592592593   ✔
  lift       = 2,210541730610538                       ✔
```

**Mengapa baseline 0 rule?** Confidence kedua rule ≈ 0,239 — di bawah ambang 0,4. Ini valid, bukan kegagalan.

**Catatan aritmetika (belum dijalankan):** pada `minConfidence=0,1`, arah sebaliknya juga lolos:

```
bananas → 1029743 : 3.442 / 29.757 = 0,11567
bananas → 995242  : 2.987 / 29.757 = 0,10038
```

Artinya secara matematis ada 4 rule pada confidence 0,1 dan support 0,01. Ini **hipotesis pilot**, bukan hasil.

### E.7 Timing: bagian yang paling perlu dikoreksi

Berdasarkan source Spark 3.5.6 dan alur script:

| Field | Sebenarnya mencakup | Bukan |
|---|---|---|
| `prepare` | Baca baskets, filter/cache, baca cleaned_tx, mapping | Startup SparkSession |
| `fit` | Pemanggilan `FPGrowth.fit()`: hitung single items, build itemset RDD secara **lazy** | Ekstraksi seluruh itemsets |
| `labeling` | `add_readable(freqItemsets)`, cache, **count** — ini yang memicu ekstraksi | Hanya "labeling" |
| `collect_rules` | Akses `associationRules` (lazy), labeling, cache, count — termasuk pembentukan rule | Hanya "collect" |
| `write_hdfs` | `orderBy` + tulis Parquet ke HDFS | Tulis CSV lokal |
| `total` | Dari sebelum SparkSession sampai setelah CSV lokal | summary.json write, spark.stop() |

**Untuk laporan:** jangan menulis "FP-Growth membutuhkan 1,85 detik". Tulis: *"Pemanggilan `FPGrowth.fit()` mencatat 1,85 detik; ekstraksi seluruh frequent itemsets terjadi pada tahap `labeling` (1,51 detik), dan pembentukan association rules pada `collect_rules` (0,78 detik), sehingga total internal aplikasi 12,17 detik."*

**Timing artefak:**

| Stage | baseline (s) | confidence_02 (s) |
|---|---:|---:|
| prepare | 5,044 | 4,932 |
| fit | 1,850 | 1,806 |
| labeling | 1,510 | 1,534 |
| collect_rules | 0,780 | 1,020 |
| write_hdfs | 1,119 | 1,119 |
| total | 12,165 | 12,277 |

Catatan: `write_hdfs` identik persis 1,119 pada dua run — provenance tidak dapat dibuktikan. Perbedaan `fit` 0,044 detik adalah noise, bukan efek parameter. Selisih `collect_rules` 0,240 detik berasal dari satu run; tidak cukup untuk menyimpulkan pengaruh confidence.

---

## F. File dan Output yang Dihasilkan

### F.1 Artefak yang di-commit

```text
results/fpgrowth/baseline/
├── association_rules.csv        95 B  (header saja; 0 rule)
├── frequent_itemsets.csv     2.188 B  (50 itemset)
└── summary.json                808 B

results/fpgrowth/confidence_02/
├── association_rules.csv       345 B  (2 rule)
├── frequent_itemsets.csv     2.188 B  (50 itemset, identik dengan baseline)
└── summary.json                830 B
```

### F.2 Skema CSV

**`frequent_itemsets.csv`**

```csv
items_ids,items_readable,freq
1082185,1082185 - BANANAS,29757
...
1029743, 1082185,"1029743 - FLUID MILK WHITE ONLY, 1082185 - BANANAS",3442
```

- Tidak ada kolom support; turunkan dengan `freq / 275889`.
- Tidak ada kolom panjang itemset.
- Urutan label `*_readable` **tidak sejajar** dengan urutan `*_ids`.

**`association_rules.csv`**

```csv
antecedent_ids,antecedent_readable,consequent_ids,consequent_readable,support,confidence,lift
```

- Tidak ada `freq` union, antecedent count, consequent count, atau panjang rule.
- Tidak ada timestamp atau metadata run.

### F.3 Field `summary.json` yang ada vs tidak ada

**Ada:**

```text
run_name, parameters.{min_support, min_confidence, min_items, num_partitions},
data.{baskets_total, baskets_used, frequent_itemsets, association_rules},
timing_seconds.{prepare, fit, labeling, collect_rules, write_hdfs, total},
paths.{baskets_input, itemsets_hdfs, rules_hdfs, csv_dir}
```

**Tidak ada (gap untuk reproducibility):**

```text
timestamp, commit hash, script hash, dataset hash,
Spark/Python/Java version, master URL, driver memory,
spark.sql.shuffle.partitions, top_n, mapping success/fail,
itemset length distribution, lift/confidence statistics,
exit code, hostname
```

### F.4 Output HDFS yang diharapkan (INFERENSI)

```text
/user/falah/results/fpgrowth/<run-name>/
├── frequent_itemsets/   part-*.parquet
└── association_rules/   part-*.parquet
```

Schema Parquet berdasarkan kode (urutan kolom pastinya **BELUM DIVERIFIKASI**):

```text
frequent_itemsets: items:array<string>, freq:long, items_readable:string, items_ids:string
association_rules: antecedent:array<string>, consequent:array<string>,
                   confidence:double, lift:double, support:double,
                   antecedent_readable:string, antecedent_ids:string,
                   consequent_readable:string, consequent_ids:string
```

### F.5 Full vs top-N

- HDFS = **seluruh** frequent itemsets dan rules.
- CSV lokal = **maksimal `top_n`** (default 500), diurutkan freq/lift menurun.
- Pada dua run saat ini, jumlah < 500 sehingga CSV **lengkap**. Ini terverifikasi dari summary.
- Pada support lebih rendah, jumlah bisa > 500. Jangan hitung total dari CSV; gunakan `summary.json` atau Parquet.

### F.6 Provenance hasil yang ada

**Dapat dikatakan:**

- File konsisten dengan parameter di `summary.json`.
- Aritmetika support/confidence/lift persis cocok dengan freq dan N = 275.889.
- Angka N dan frekuensi konsisten dengan data mentah yang dibaca ulang secara independen.

**Tidak dapat dikatakan:**

- Hasil itu dihasilkan oleh commit script yang sekarang, di mesin ini, pada waktu tertentu.
- HDFS saat ini masih berisi output yang sama.
- Timing 12,165 detik dapat direproduksi.
- Tidak ada log asli yang di-commit.

**Status provenance: konsisten secara internal, tetapi BELUM DIVERIFIKASI secara eksekusi.**

---

## G. Kekurangan atau Kendala yang Ditemukan

### G.1 Prioritas tinggi (menghambat tugas Anggota 4)

| # | Temuan | Dampak |
|---:|---|---|
| G1 | Belum ada variasi minimum support | Tidak bisa menjawab pengaruh support |
| G2 | `fit` time bukan waktu total FP-Growth | Laporan bisa salah metodologi |
| G3 | Tidak ada pengulangan pengukuran | Noise tidak diketahui; selisih kecil tidak signifikan |
| G4 | Tidak ada metadata lingkungan | Tidak reproducible |
| G5 | HDFS tidak dapat diverifikasi | Status data input dan Parquet tidak diketahui |
| G6 | Tidak ada notebook/harness eksperimen | Tugas Anggota 4 belum punya artefak |
| G7 | Tidak ada pengaman overwrite | Risiko kehilangan baseline/HDFS output |

### G.2 Metodologis

| # | Temuan | Dampak |
|---:|---|---|
| G8 | Hanya single-item consequent (batasan MLlib) | Jumlah rule tidak sebanding dengan definisi ARM umum |
| G9 | Basket satu item masuk penyebut support | Support/lift dipengaruhi basket yang tak bisa membentuk rule |
| G10 | Label produk ambigu (8 produk "FLUID MILK WHITE ONLY") | Rule tampak duplikat; jangan agregasi berdasarkan label |
| G11 | `items_ids` dan `items_readable` tidak sejajar | Salah interpretasi jika di-zip posisional |
| G12 | Tidak ada filter lift | Rule lift < 1 bisa masuk; evaluasi harus post-hoc |
| G13 | Tidak ada statistik kualitas rule | Tidak bisa membandingkan kekuatan rule antar-skenario |
| G14 | 50 itemset didominasi singleton (48 dari 50) | Count total menyesatkan tanpa breakdown panjang |
| G15 | Top-N CSV tidak menjamin kelengkapan | Pada lower support, CSV bukan populasi |
| G16 | `minConfidence` tidak memengaruhi itemset | Tabel harus dipisah; jangan klaim confidence mengubah itemset |
| G17 | Panel 2.500 rumah tangga; basket tidak independen | Lift/confidence hanya deskriptif, bukan inferensial |

### G.3 Teknis / performa

| # | Temuan | Dampak |
|---:|---|---|
| G21 | `model.freqItemsets` tidak dipersist | Berpotensi mining ulang saat rules; cek Spark UI — BELUM DIVERIFIKASI |
| G22 | Labeling seluruh result sebelum top-N | Memori/waktu meledak pada support rendah |
| G23 | Dua `orderBy` terpisah | Sort mahal dua kali |
| G24 | `write_hdfs` identik 1,119 pada dua run | Tidak bisa disimpulkan tanpa log |
| G25 | Default driver memory tidak dicatat | Risiko OOM; reproducibility buruk |
| G26 | `--num-partitions 0` mencampur dua konfigurasi | Jika diubah, efek tidak terisolasi |
| G27 | Tidak ada validasi `num_partitions`, `top_n`, `run_name` | Nilai aneh bisa menyebabkan error/overwrite |
| G28 | `--results-dir` relatif | Output bisa salah lokasi bila cwd bukan `/opt/project` |
| G29 | Path HDFS hardcoded `/user/falah` | Portabilitas rendah |
| G30 | `time.time()` bukan monotonic | Risiko lompatan clock kecil |
| G31 | Tidak ada `try/finally` stop | SparkSession bisa tidak berhenti bersih saat error |
| G35 | Dependensi pandas/numpy manual & ephemeral | Container recreate → paket hilang |

### G.4 Dokumentasi

| # | Temuan | Dampak |
|---:|---|---|
| G41 | README menyebut folder yang tidak ada | Membingungkan |
| G42 | Status README "persiapan" | Tidak mencerminkan progres |
| G43 | Peran Anggota 3/4 kontradiktif | Risiko salah atribusi |
| G44 | `inspect_dataset.py` path salah | Script gagal `FileNotFoundError` |
| G45 | `inspect_quantity.py` path salah | Gagal |
| G46 | `check_basket_products.py` path salah | Gagal |
| G47 | Runbook menyebut "waktu fit FP-Growth 1,8 detik" | Menyesatkan secara metodologis |

### G.5 Hal yang tampak seperti masalah tetapi bukan

- **0 association rules pada baseline** → valid; confidence rule ≈ 0,239 < 0,4.
- **Peringatan `FPGrowth: Input data is not cached`** → bukan kegagalan; hasil tetap benar.
- **Jumlah itemset sama pada confidence 0,4 dan 0,2** → perilaku yang benar.
- **Dua rule dengan consequent sama (bananas)** → antecedent-nya berbeda (dua PRODUCT_ID milk berbeda).
- **Tidak ada akurasi/F1** → ARM tidak memiliki label ground truth.

---

## H. Rekomendasi Rancangan Eksperimen

### H.1 Tujuan eksperimen

1. Bagaimana `minSupport` memengaruhi jumlah dan komposisi frequent itemsets?
2. Bagaimana `minConfidence` memengaruhi jumlah dan kualitas association rules (support tetap)?
3. Bagaimana kombinasi keduanya memengaruhi trade-off cakupan, kekuatan asosiasi, dan waktu?
4. Pada titik mana penurunan threshold menghasilkan lebih banyak noise daripada insight?
5. Rule apa yang paling layak direkomendasikan untuk analisis bisnis?

### H.2 Hipotesis

- **H1:** Menurunkan `minSupport` meningkatkan frequent itemsets (terutama panjang ≥ 2) dan waktu mining.
- **H2:** Menurunkan `minConfidence` pada support tetap **tidak mengubah** itemset, tetapi meningkatkan rule.
- **H3:** Rule dengan lift tinggi cenderung punya support lebih rendah (trade-off).
- **H4:** Penurunan support di bawah titik tertentu menghasilkan pertumbuhan pola tidak proporsional.
- **H5:** Baseline 0,01/0,4 terlalu konservatif; confidence 0,2 sudah cukup untuk rule lift > 2.

### H.3 Desain bertahap

#### Tahap 0 — Reproduksi baseline (wajib sebelum grid)

```text
exp_repro_s0p010_c0p40_r01   → ekspektasi: 50 itemsets, 0 rules
exp_repro_s0p010_c0p20_r01   → ekspektasi: 50 itemsets, 2 rules
```

Jika berbeda dari artefak, **stop** dan investigasi sebelum lanjut.

#### Tahap 1 — Pilot support rendah (satu repetisi, confidence 0,2)

| Pilot | minSupport | Min count |
|---|---:|---:|
| P1 | 0,0050 | 1.380 |
| P2 | 0,0025 | 690 |
| P3 | 0,0010 | 276 |
| P4 (opsional) | 0,0005 | 138 |

Hentikan bila: wall-clock melampaui batas, OOM, output tidak lengkap, atau Spark UI menunjukkan recompute berulang.

#### Tahap 2 — Grid utama

**Minimum viable (waktu terbatas):**

- Support: `0,010`, `0,005`, `0,0025`
- Confidence: `0,40`, `0,20`
- 6 skenario × 3 repetisi = 18 run

**Rekomendasi:**

- Support: `0,010`, `0,005`, `0,0025`, `0,0010`
- Confidence: `0,50`, `0,40`, `0,30`, `0,20`, `0,10`
- 20 skenario; 3 rep untuk anchor, 1 rep untuk lainnya (tandai "indikatif")

#### Tahap 3 — Sensitivitas `min-items-per-basket`

Satu konfigurasi stabil, bandingkan `min_items=1` vs `min_items=2`. Laporkan N berubah (275.889 → 215.519) secara eksplisit.

### H.4 Variabel yang dikendalikan

| Faktor | Nilai |
|---|---|
| Script | `fpgrowth_analysis.py` commit `94b97f5` |
| Dataset | Hash terverifikasi |
| `min_items_per_basket` | 1 (kecuali tahap sensitivitas) |
| `num_partitions` | 8 |
| Spark master | `local[*]` |
| Driver memory | Catat dan samakan semua run |
| Container image | Sama dan catat digest |
| `top_n` | 500 |
| Warm-up | 1 run dibuang sebelum repetisi terukur |

### H.5 Rancangan tabel perbandingan

**Tabel 1 — Parameter dan volume hasil**

| Run | Min Support | Min Count | Min Confidence | Basket | Itemset | Len 1 | Len 2 | Len ≥3 | Rule |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|

**Tabel 2 — Kualitas rule**

| Run | Rule | Lift > 1 | Lift ≥ 1,2 | Lift ≥ 2 | Lift Maks | Lift Median | Conf Median |
|---|---:|---:|---:|---:|---:|---:|---:|

**Tabel 3 — Waktu**

| Run | Rep | Fit (s) | Materialize Itemset (s) | Form Rules (s) | Write HDFS (s) | Total Internal (s) | Wall-clock (s) |
|---|---:|---:|---:|---:|---:|---:|---:|

**Tabel 4 — Top rule per skenario**

| Run | Antecedent IDs | Consequent ID | Support | Confidence | Lift |
|---|---|---|---:|---:|---:|

**Tabel 5 — Sensitivitas min_items**

| Skenario | N | Itemset | Rule | Support rule | Confidence | Lift |
|---|---:|---:|---:|---:|---:|---:|

### H.6 Grafik yang disarankan (4–6)

1. Jumlah frequent itemsets vs minSupport, garis per panjang.
2. Jumlah association rules vs minConfidence, garis per support.
3. Runtime vs minSupport (median + min-max), skala log.
4. Distribusi lift rule (boxplot) untuk beberapa skenario.
5. Scatter support × confidence per rule, warna = lift.
6. Heatmap jumlah rule (support × confidence), jika grid penuh.

### H.7 Cara membaca hasil

- **Support turun** → lebih banyak pola, waktu naik, support rule baru lebih rendah. Bukan berarti kualitas naik.
- **Confidence turun** → hanya rule bertambah; itemset tetap.
- **Lift** → pisahkan asosiasi nyata dari kebetulan. Confidence tinggi + lift ≈ 1 hanya menangkap produk umum.
- **Support count** → rule 276 basket sangat berbeda stabilitasnya dari 2.759 basket.
- **Trade-off** → tetapkan kriteria sebelum melihat hasil:
  - support count ≥ 500
  - lift ≥ 1,2
  - confidence ≥ 0,25
  - runtime ≤ batas yang disepakati
  - jumlah rule 10–100 untuk interpretasi

### H.8 Pengukuran waktu yang disarankan

1. **Internal script** (`summary.json`): untuk reproduksi artefak; `fit` ≠ total FP-Growth.
2. **Wall-clock runner**: waktu dari `spark-submit` sampai proses selesai; mencakup JVM startup/shutdown.
3. **Benchmark analitik opsional**: script terpisah mengukur aksi `freqItemsets.count()` dan `associationRules.count()` tanpa labeling/top-N; gunakan hanya untuk analisis algoritma.

Aturan pelaporan: sebutkan alat ukur, cakupan, jumlah repetisi, statistik (median + min-max). Jangan membandingkan angka dari mesin berbeda. Tandai skenario 1 rep sebagai "indikatif, bukan benchmark".

### H.9 Yang tidak boleh dilakukan

- Jangan mengubah `min_items_per_basket` di tengah grid utama.
- Jangan membandingkan `fit` antar-skenario sebagai "waktu FP-Growth".
- Jangan menghitung jumlah rule dari CSV top-N bila total > 500.
- Jangan menyimpulkan skenario dengan rule terbanyak adalah terbaik.
- Jangan menimpa `results/fpgrowth/baseline` dan `confidence_02`.
- Jangan mengklaim kausalitas dari lift.
- Jangan mengklaim performa cluster dari mode `local[*]`.
- Jangan menganggap 0 rule = program gagal.
- Jangan menganggap 50 itemset = 50 kombinasi produk.

---

## I. Rekomendasi Struktur Notebook Eksperimen

### I.1 Arsitektur yang disarankan

**Pisahkan eksekusi dari analisis:**

```text
scripts/run_fpgrowth_experiments.py     ← orkestrasi & eksekusi (baru; additive)
experiments/fpgrowth_scenarios.csv      ← manifest skenario (baru)
notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb ← analisis (baru; tidak retrain)
results/fpgrowth/<run>/...              ← output script Anggota 3 (tidak diubah)
results/fpgrowth/_summary/...           ← aggregate (baru)
```

Notebook **tidak** perlu mengakses HDFS langsung dan **tidak** import PySpark. Notebook membaca `summary.json` + CSV + agregat dari `_summary/`.

> **Kendala:** host saat ini tidak punya `jupyter` dan Compose tidak punya service Jupyter. Perlu install di venv host, atau tambahkan service Jupyter terpisah. Jangan jalankan Spark dari host Python 3.14.

### I.2 Struktur sel notebook

| Cell | Konten |
|---|---|
| 1 | Judul + metadata (commit, hash script/dataset, tanggal, environment) |
| 2 | Tujuan dan pertanyaan evaluasi (Markdown; tulis sebelum kode) |
| 3 | Import + konfigurasi path (pandas, numpy, matplotlib; tidak PySpark) |
| 4 | Desain eksperimen + tabel skenario (Markdown) |
| 5 | Muat dan validasi manifest `fpgrowth_scenarios.csv` |
| 6 | Muat semua `summary.json` + `_meta.json` → `runs_df` |
| 7 | Validasi integritas: N sama, monotonicity, aritmetika metrik |
| 8 | Tabel utama perbandingan → ekspor `tabel_utama.csv` |
| 9 | Analisis frequent itemsets (distribusi panjang, top itemset) |
| 10 | Analisis association rules (distribusi lift/confidence, bucket) |
| 11 | Pengaruh support (grafik itemset + rule + runtime vs support) |
| 12 | Pengaruh confidence (grafik rule vs confidence; tunjukkan itemset konstan) |
| 13 | Interaksi support × confidence (heatmap + scatter) |
| 14 | Kualitas rule dan interpretasi bisnis (top rule, label ambigu, batasan) |
| 15 | Waktu pemrosesan (tabel + grafik; jelaskan fit vs labeling vs collect_rules) |
| 16 | Sensitivitas min_items_per_basket (denominator berubah) |
| 17 | Kesimpulan (jawab pertanyaan evaluasi; rekomendasikan parameter; tulis keterbatasan) |
| 18 | Ekspor tabel + gambar ke `_summary/` |
| 19 | Lampiran (perintah, commit, environment, catatan kegagalan run) |

### I.3 Aturan notebook

- Jangan hardcode angka hasil di markdown; gunakan f-string dari DataFrame.
- Gunakan `run_name` sebagai kunci, bukan urutan baris.
- Bedakan **hasil terukur** dan **interpretasi**.
- Tandai setiap klaim yang belum diverifikasi.
- Jangan mengubah `results/fpgrowth/baseline` dari notebook.
- Jalankan `Restart & Run All` pada lingkungan bersih sebelum submisi.

### I.4 Runner yang disarankan

**`scripts/run_fpgrowth_experiments.py`** — tanggung jawab:

1. Baca manifest CSV.
2. Preflight: Docker aktif, container hidup, namenode resolve, HDFS baskets ada, dependensi container tersedia.
3. Cek run name unik; tolak bila sudah ada atau nama `baseline`/`confidence_02`.
4. Jalankan `docker exec bigdata-spark /opt/spark/bin/spark-submit ...`.
5. Tangkap stdout/stderr, exit code, wall-clock.
6. Tulis `_meta.json` per run (command, timestamp, commit, hash script/dataset, versi, hostname, CPU, RAM, exit code, wall-clock).
7. Perbarui `_summary/experiment_runs.csv`.
8. Berhenti bila reproduksi baseline tidak cocok.
9. **Tidak mengubah `fpgrowth_analysis.py`**.

### I.5 Manifest skenario

```csv
run_name,min_support,min_confidence,min_items_per_basket,num_partitions,repetition,note
exp_s0p010_c0p40_r01,0.01,0.4,1,8,1,baseline reference
exp_s0p010_c0p40_r02,0.01,0.4,1,8,2,baseline reference
exp_s0p010_c0p40_r03,0.01,0.4,1,8,3,baseline reference
exp_s0p005_c0p20_r01,0.005,0.2,1,8,1,main grid
sens_s0p005_c0p20_min2_r01,0.005,0.2,2,8,1,sensitivity min basket 2
```

Gunakan `0p` bukan `0.` di nama agar aman di shell/path.

### I.6 Struktur output

```text
results/fpgrowth/
├── baseline/                    ← JANGAN DIUBAH
├── confidence_02/               ← JANGAN DIUBAH
├── exp_s0p010_c0p40_r01/
│   ├── summary.json
│   ├── _meta.json              ← tambahan runner
│   ├── frequent_itemsets.csv
│   └── association_rules.csv
└── _summary/
    ├── experiment_runs.csv
    ├── tabel_utama.csv
    ├── tabel_kualitas_rule.csv
    ├── tabel_waktu.csv
    ├── top_rules.csv
    ├── manifest_used.csv
    ├── environment.json
    └── figures/
        ├── itemset_vs_support.png
        ├── rules_vs_confidence.png
        ├── runtime_vs_support.png
        ├── lift_distribution.png
        └── rule_scatter.png
```

### I.7 Kebijakan Git

- Buat branch `anggota-4-eksperimen` dari commit `2ffaf33`.
- Jangan commit langsung ke `main`.
- Commit yang disarankan:
  1. `experiments/fpgrowth_scenarios.csv` + runner.
  2. Aggregate `_summary/` (tabel, metadata, ringkasan).
  3. Notebook + gambar.
  4. Dokumen interpretasi.
- Jangan commit Parquet penuh (sudah diabaikan `.gitignore`).
- Jika ingin log eksekusi masuk Git, gunakan `.txt`/`.json` (bukan `.log` yang diabaikan).

### I.8 Deliverable wajib Anggota 4

1. `experiments/fpgrowth_scenarios.csv`
2. `scripts/run_fpgrowth_experiments.py`
3. `results/fpgrowth/_summary/experiment_runs.csv`
4. `results/fpgrowth/_summary/tabel_utama.csv`
5. `results/fpgrowth/_summary/tabel_kualitas_rule.csv`
6. `results/fpgrowth/_summary/tabel_waktu.csv`
7. `results/fpgrowth/_summary/top_rules.csv`
8. `results/fpgrowth/_summary/environment.json`
9. `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb`
10. Bagian laporan: metodologi, hasil, pembahasan, keterbatasan.

### I.9 Checklist validasi notebook

- [ ] Tidak ada angka hasil yang di-hardcode di markdown.
- [ ] Semua tabel dapat diregenerasi dari `_summary` + `summary.json`.
- [ ] Counts dari `summary.json` divalidasi ulang terhadap Parquet/CSV.
- [ ] Perbedaan `min_items_per_basket` diberi penanda denominator berubah.
- [ ] Grafik waktu menyertakan satuan, jumlah rep, keterangan stage.
- [ ] Tidak ada klaim "fit = total FP-Growth" tanpa penjelasan.
- [ ] Tidak ada klaim kausalitas dari lift.
- [ ] Skenario yang gagal/timeout tetap ditampilkan.
- [ ] Kesimpulan menyebut batasan single-node, single-consequent, item = PRODUCT_ID.
- [ ] Notebook berjalan `Restart & Run All` tanpa error.

---

## J. Langkah Pengerjaan Selanjutnya

### J.0 Prinsip urutan

Jangan mulai dari 20 skenario. Mulai dari **memastikan baseline dapat direproduksi**, lalu **pilot support**, baru **grid penuh**.

### J.1 Fase 0 — Bekukan baseline dan koordinasi

1. Catat commit `2ffaf33` dan hash script `913070F9...`.
2. Catat hash dataset `transaction_data.csv: 3A685C07...`, `product.csv: 7ECBCEC4...`.
3. Buat branch `anggota-4-eksperimen`.
4. Koordinasi dengan Anggota 3: konfirmasi item = `PRODUCT_ID`, consequent tunggal, baseline resmi 0,01/0,4, script dibekukan selama eksperimen.
5. Koordinasi dengan Anggota 2: HDFS tidak akan direset selama eksperimen.
6. Catat di laporan: "Eksperimen dijalankan pada commit ... dengan script hash ... dan dataset hash ..."

### J.2 Fase 1 — Verifikasi lingkungan dan reproduksi baseline

```powershell
# Nyalakan Docker
docker compose up -d
docker compose ps
docker exec bigdata-spark getent hosts namenode
docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed
```

```bash
# Pasang dependensi container
python3 -m pip install --target /tmp/python-packages \
  numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"

# Reproduksi baseline (nama baru!)
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.01 --min-confidence 0.4 \
  --num-partitions 8 --run-name exp_repro_s0p010_c0p40_r01

# Reproduksi confidence_02 (nama baru!)
/opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
  --min-support 0.01 --min-confidence 0.2 \
  --num-partitions 8 --run-name exp_repro_s0p010_c0p20_r01
```

Ekspektasi: 50/0 dan 50/2. Jika berbeda, **stop** dan investigasi.

**Kriteria selesai:** dua reproduksi cocok; baseline asli tidak tersentuh.

### J.3 Fase 2 — Buat manifest dan runner

1. Buat `experiments/fpgrowth_scenarios.csv`.
2. Buat `scripts/run_fpgrowth_experiments.py` dengan preflight dan metadata.
3. Uji dengan **satu** skenario reproduksi baru.
4. Pastikan runner menolak nama `baseline`/`confidence_02` untuk run baru.

**Kriteria selesai:** satu run menghasilkan `summary.json`, `_meta.json`, log, baris aggregate.

### J.4 Fase 3 — Pilot support rendah

Jalankan berurutan, satu repetisi, confidence 0,2:

```
0,0050 / 0,20
0,0025 / 0,20
0,0010 / 0,20
```

Catat: wall-clock, jumlah itemset per panjang, jumlah rule, kegagalan/OOM, ukuran Parquet, Spark UI dominan stage.

Jika 0,001 meledak, tetapkan 0,0025 sebagai batas bawah dan tulis alasannya.

**Kriteria selesai:** batas bawah support yang aman ditetapkan berdasarkan bukti.

### J.5 Fase 4 — Grid utama dan repetisi

- Support dan confidence dari grid yang lolos pilot.
- Warm-up 1 run dibuang.
- 3 repetisi untuk anchor; 1 rep untuk lainnya (tandai "indikatif").
- Acak urutan; catat urutan aktual.
- Jangan jalankan dua eksperimen paralel.
- Pantau Spark UI di `http://localhost:4041` pada run pertama tiap support.

**Kriteria selesai:** semua skenario utama punya hasil; kegagalan terdokumentasi; baseline utuh.

### J.6 Fase 5 — Agregasi dan pembacaan hasil penuh

1. Agregasi `summary.json` → `experiment_runs.csv`.
2. Hitung statistik timing: median, min, max, IQR.
3. Baca Parquet HDFS penuh untuk distribusi panjang itemset, distribusi lift/confidence, top rules, cek duplikat semantik.
4. Jangan hitung distribusi dari CSV bila `total > top_n`.
5. Ekspor tabel ke `_summary/`.

**Kriteria selesai:** tidak ada angka laporan dari CSV terpotong; semua count cocok summary/Parquet.

### J.7 Fase 6 — Notebook analisis

1. Buat `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` sesuai struktur I.
2. Buat tabel utama, tabel kualitas, tabel waktu.
3. Buat 4–6 grafik.
4. Tulis interpretasi di sel Markdown.
5. Ekspor tabel dan gambar ke `_summary/figures/`.
6. Jalankan `Restart & Run All`; perbaiki semua error.

**Kriteria selesai:** notebook bersih; hasil dapat ditelusuri ke run name.

### J.8 Fase 7 — Penulisan laporan dan review

1. Tulis metodologi: dataset, basket, item, Spark/HDFS/local mode, definisi metrik, batasan single consequent, skenario dan repetisi.
2. Tulis hasil: Tabel 1–5.
3. Tulis pembahasan: pengaruh support, pengaruh confidence, interaksi, trade-off.
4. Tulis keterbatasan: single-node, `PRODUCT_ID` granularity, label ambigu, basket satu item, single consequent, tidak ada validasi bisnis, waktu environment-specific.
5. Review silang: Anggota 3 (kebenaran implementasi), Anggota 2 (HDFS), Anggota 5 (konsistensi).
6. Pastikan setiap angka dapat dilacak ke run name + file.

### J.9 Acceptance checklist eksperimen

**Reproduksi:**

- [ ] Baseline 0,01/0,4 → 50 itemsets, 0 rules.
- [ ] Pembanding 0,01/0,2 → 50 itemsets, 2 rules.
- [ ] Hash CSV itemset sama dengan artefak.
- [ ] Nilai support/confidence/lift dua rule cocok hitungan manual.

**Konsistensi parameter:**

- [ ] Itemset identik untuk semua confidence pada support yang sama.
- [ ] Itemset tidak menurun saat support diturunkan.
- [ ] Rule tidak menurun saat confidence diturunkan.
- [ ] Semua itemset `freq >= ceil(minSupport × N)`.
- [ ] Semua rule `confidence >= minConfidence`.
- [ ] Semua rule consequent tepat 1 item.
- [ ] `lift = confidence / consequent_support` dalam toleransi numerik.
- [ ] N sama untuk semua run grid utama.

**Kelengkapan output:**

- [ ] Setiap run punya `summary.json`, log, exit code, metadata environment.
- [ ] Parquet HDFS lengkap; CSV tidak dianggap lengkap bila `total > top_n`.
- [ ] Run gagal tercatat, tidak dihapus.
- [ ] Baseline asli tidak berubah.

**Pelaporan:**

- [ ] Tabel menyebut support, confidence, jumlah basket, effective support count.
- [ ] Timing menyebut cakupan (internal/wall-clock) dan jumlah repetisi/statistik.
- [ ] Tidak ada klaim kausalitas.
- [ ] Tidak ada klaim skalabilitas cluster.
- [ ] Batasan Spark single consequent ditulis.
- [ ] Peran Anggota 3 vs 4 diluruskan.

---

## Rekomendasi Konkret untuk Melanjutkan Tanpa Merusak Kode Anggota 3

### 1. Perlakukan `fpgrowth_analysis.py` sebagai baseline beku

Jangan edit, refactor, rename, atau pindahkan. Semua pekerjaan Anggota 4 ditambahkan sebagai file baru:

```text
✅ BOLEH DITAMBAHKAN
  experiments/fpgrowth_scenarios.csv
  scripts/run_fpgrowth_experiments.py
  scripts/aggregate_fpgrowth_results.py
  notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb
  results/fpgrowth/_summary/...

❌ JANGAN DIUBAH TANPA PERSETUJUAN
  scripts/fpgrowth_analysis.py
  scripts/preprocess_data.py
  docker-compose.yml
  docker/hadoop/*.xml
  results/fpgrowth/baseline/*
  results/fpgrowth/confidence_02/*
```

### 2. Jangan menimpa baseline

- Jangan jalankan `--run-name baseline` atau `--run-name confidence_02` lagi.
- Gunakan prefix `exp_` atau `sens_`.
- Runner harus menolak run name yang sudah ada atau nama cadangan.

### 3. Reproduksi dulu, baru bereksperimen

Urutan wajib:

1. 0,01/0,4 → 50/0 ✓
2. 0,01/0,2 → 50/2 ✓
3. Pilot support
4. Grid
5. Analisis

Jika langkah 1–2 gagal, seluruh grid tidak valid.

### 4. Gunakan `summary.json` untuk count, Parquet untuk kualitas

Jangan hitung distribusi dari CSV bila total > top_n. Gunakan Parquet HDFS melalui runner/script terpisah di dalam container.

### 5. Ukur waktu secara jujur

Gunakan label yang tepat di laporan:

| Label laporan | Yang dimaksud |
|---|---|
| "Pemanggilan model fit" | field `fit` |
| "Materialisasi + labeling itemsets" | field `labeling` |
| "Pembentukan + labeling rules" | field `collect_rules` |
| "Sort + tulis HDFS" | field `write_hdfs` |
| "Total internal aplikasi" | field `total` |
| "Waktu total dari host" | wall-clock runner |

Jangan menyebut `fit` sebagai "waktu FP-Growth" tanpa kualifikasi.

### 6. Jalankan pilot sebelum grid penuh

`add_readable()` memproses **seluruh** itemset/rule sebelum `top_n`. Pada support rendah, volume bisa meledak dan membebani driver. Pilot wajib sebelum grid.

### 7. Utamakan tiga tabel, bukan puluhan grafik

Prioritaskan Tabel 1 (parameter vs jumlah), Tabel 2 (kualitas rule), Tabel 3 (waktu). Grafik pendukung cukup 4–6.

### 8. Tulis batasan sejak awal

Batasan yang harus masuk laporan:

- Single-node Docker, Spark `local[*]`, HDFS replication 1.
- Dataset panel 2.500 rumah tangga; bukan populasi umum.
- Item = `PRODUCT_ID`; bukan kategori.
- 21,88% basket hanya satu item.
- Spark hanya menghasilkan rule dengan consequent satu item.
- Label produk tidak unik.
- Tidak ada validasi bisnis/ground truth.
- Waktu sangat bergantung lingkungan.
- Baseline 0,4 → 0 rule adalah hasil valid, bukan kegagalan.

### 9. Jangan mengubah denominator di tengah perbandingan

Untuk grid utama: `--min-items-per-basket 1` selalu. Sensitivitas `2` dijalankan terpisah dengan label jelas.

### 10. Koordinasikan atribusi kontribusi

Sepakati dan perbarui README sebelum laporan dikumpulkan:

| Kontribusi | Anggota |
|---|---|
| Implementasi pipeline FP-Growth | Anggota 3 |
| Eksperimen, evaluasi, notebook | Anggota 4 |
| HDFS/environment/preprocessing | Anggota 2 |
| Dokumentasi/integrasi | Anggota 5 |

---

## Penutup Audit

**Status akhir:**

- Repository diaudit secara **read-only**; tidak ada file yang diubah, ditambah, dihapus, atau di-refactor.
- Tidak ada eksperimen FP-Growth baru yang dijalankan.
- Implementasi Anggota 3 layak sebagai baseline.
- Seluruh angka hasil diverifikasi konsisten secara aritmetika.
- Data mentah diverifikasi konsisten dengan angka preprocessing yang didokumentasikan.
- HDFS, container runtime, dan reproduksibilitas waktu **BELUM DIVERIFIKASI** karena Docker daemon tidak aktif.

**Kesimpulan satu baris:** jangan mengubah implementasi FP-Growth yang ada; bangun runner eksperimen, manifest, metadata, dan notebook analisis di sekitarnya, mulai dari reproduksi baseline 50/0 dan 50/2, lalu pilot support sebelum grid penuh.

---

*Dokumen ini dibuat oleh Antigravity Agent pada 26 November 2026 berdasarkan audit read-only commit `2ffaf33`. Tidak ada file di repository yang dimodifikasi selama proses audit.*
