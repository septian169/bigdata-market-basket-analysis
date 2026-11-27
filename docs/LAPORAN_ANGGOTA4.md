# Laporan Anggota 4 — Eksperimen dan Evaluasi FP-Growth

**Proyek:** Big Data — FP-Growth Market Basket Analysis (Dunnhumby *The Complete Journey*)  
**Peran:** Anggota 4 — Eksperimen & Evaluasi Hasil  
**Branch:** `anggota-4-eksperimen`  
**Tanggal penyusunan:** 28 November 2026  
**Status dokumen:** draft Fase 7 — menunggu review silang Anggota 3 dan Anggota 5  
**Sasaran integrasi:** bagian Metodologi, Hasil, Pembahasan, dan Keterbatasan pada laporan kelompok (Anggota 5)

---

## 0. Cara Membaca Dokumen Ini

Dokumen ini disusun agar setiap angka dapat ditelusuri kembali ke berkas hasil. Konvensi yang dipakai konsisten di seluruh bagian:

| Label | Makna |
|---|---|
| **[FAKTA]** | Angka atau pernyataan yang diambil langsung dari artefak hasil (`summary.json`, `_meta.json`, `fase6_*.csv`, `experiment_runs.csv`). Dapat diverifikasi ulang. |
| **[HIPOTESIS]** | Pernyataan yang diuji oleh data. Status jawabannya dinyatakan eksplisit: terdukung / tidak terdukung. |
| **[INTERPRETASI]** | Pembacaan oleh penulis. Bukan fakta aritmetika, bukan klaim kausal. |

Setiap klaim numerik ditulis dalam bentuk: *nilai* (run: `<run_name>`, sumber: `<file>: <lokasi data>`). Pengecualian hanya untuk nilai konteks dataset yang berasal dari preprocessing Anggota 2 (dinyatakan pada tempatnya).

Rujukan berkas hasil yang dipakai berulang kali disingkat sebagai berikut, semuanya relatif terhadap akar repository:

| Kode rujukan | Berkas |
|---|---|
| `RINGKASAN` | `results/fpgrowth/_summary/` |
| `T1` | `results/fpgrowth/_summary/fase6_tabel1_parameter_volume.csv` |
| `T2` | `results/fpgrowth/_summary/fase6_tabel2_kualitas_rule.csv` |
| `T3` | `results/fpgrowth/_summary/fase6_tabel3_waktu.csv` |
| `T4` | `results/fpgrowth/_summary/fase6_tabel4_top20_rules.csv` |
| `PANEL` | `results/fpgrowth/_summary/fase6_panel_fruit_bananas.csv` |
| `HASH` | `results/fpgrowth/_summary/fase6_itemset_hash_per_support.csv` |
| `RUNS` | `results/fpgrowth/_summary/experiment_runs.csv` |
| `ENV` | `results/fpgrowth/_summary/environment.json` |
| `RARE` | `results/fpgrowth/_summary/rare_strong_rules.csv` |
| `TRADEOFF` | `results/fpgrowth/_summary/fase6_tradeoff.csv` |
| `COVERAGE` | `results/fpgrowth/_summary/fase6_rules_coverage.csv` |

Catatan penting mengenai sifat tabel-tabel tersebut: seluruh `fase6_*.csv` **bersifat regenerable**. Tabel-tabel itu dihasilkan oleh `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` dari `experiment_runs.csv`, `summary.json`, `_meta.json`, `tabel_utama.csv`, `tabel_kualitas_rule.csv`, `tabel_waktu.csv`, dan `top_rules.csv` (`notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb`, Cell 21 — blok `exports`). Dengan demikian narasi laporan ini tidak menyimpan angka sebagai sumber kebenaran; sumber kebenarannya tetap berkas CSV dan JSON.

---

## 1. Metodologi Eksperimen

### 1.1 Dataset dan definisi basket

Dataset yang dipakai adalah **Dunnhumby — The Complete Journey**, sebuah panel pembelian rumah tangga. Ruang lingkup yang dipakai eksperimen ini:

| Aspek | Nilai | Sumber |
|---|---|---|
| Jumlah basket pada `min_items_per_basket = 1` | 275.889 | `RINGKASAN/experiment_runs.csv` kolom `baskets_used`; tercatat juga di `ENV`: `n_baskets = 275889` |
| Jumlah basket pada `min_items_per_basket = 2` | 215.519 | `RUNS` baris `sens_s0p005_c0p20_min2_r01`/`_r02`, kolom `baskets_used`; `ENV`: `n_baskets_by_min_items["2"]` |
| Produk unik (`PRODUCT_ID`) pada transaksi positif | 92.015 | Konteks preprocessing Anggota 2 (audit C.4); dicetak dinamis di Cell 5 notebook |
| Proporsi basket berisi satu item | 21,88% (60.370 basket) | Konteks preprocessing Anggota 2 (audit C.4 dan C.7) |

**Definisi basket [FAKTA].** Satu basket didefinisikan sebagai kombinasi `(household_key, BASKET_ID, DAY)`, dan satu item adalah `PRODUCT_ID` yang dikonversi menjadi string. Definisi ini berasal dari `scripts/preprocess_data.py` (tahap `groupBy("household_key", "BASKET_ID", "DAY").agg(collect_set(...))`), sebagaimana didokumentasikan pada audit C.5. Konsekuensi yang relevan untuk interpretasi:

1. `collect_set` menjamin tidak ada duplikasi item di dalam satu basket. Ini adalah prasyarat teknis FP-Growth Spark.
2. Tidak ada pembobotan kuantitas. Satu atau seratus unit produk yang sama tetap dihitung satu item.
3. Tidak ada agregasi ke kategori. Dua SKU berbeda adalah dua item berbeda.

**Implikasi 21,88% basket satu item [FAKTA].** Sebanyak 60.370 basket hanya berisi satu produk sehingga secara struktural **tidak dapat membentuk association rule** (rule memerlukan minimal dua item), tetapi basket-basket tersebut **tetap masuk sebagai penyebut N = 275.889** dalam perhitungan support. Ini adalah pilihan desain, bukan cacat data: support dihitung terhadap seluruh populasi basket agar sebanding lintas skenario. Namun pembaca harus menyadari bahwa nilai support yang rendah tidak seluruhnya berarti pola langka, melainkan sebagian merupakan efek pengenceran oleh basket satu item. Perbandingan eksplisit `min_items = 1` versus `min_items = 2` disajikan pada Tabel 1b (Sub-bab 2.1).

### 1.2 Algoritma dan lingkungan eksekusi

**Algoritma [FAKTA].** Penambangan pola dilakukan dengan **FP-Growth dari Spark MLlib versi 3.5.6**, dipanggil melalui `FPGrowth(minSupport, minConfidence, itemsCol="items").fit(baskets)`. Implementasinya adalah `scripts/fpgrowth_analysis.py` yang dibekukan (lihat 1.4). Rincian lingkungan, diambil dari `ENV` (`results/fpgrowth/_summary/environment.json`):

| Komponen | Nilai | Lokasi di `ENV` |
|---|---|---|
| Versi Spark | 3.5.6 | `spark_version` |
| Versi Scala | 2.12.18 | `scala_version` |
| Versi Java (container) | 11.0.27 | `java_version_container` |
| Versi Python (container) | 3.8.10 | `python_version_container` |
| Image Spark | `apache/spark:3.5.6` | `spark_image` |
| Digest image Spark | `sha256:599722640c8a42ff5ecca329a3faa5371b3bd5c752b320776d5cdd1eed3441ac` | `spark_image_digest` |
| Image Hadoop | `apache/hadoop:3.4.3` | `hadoop_image` |
| Digest image Hadoop | `sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529` | `hadoop_image_digest` |
| Spark master | `local[*]` | `spark_master` |
| Jumlah partisi | 8 | `num_partitions_used` |
| RAM container | 6.059.933.696 byte (≈ 5,6 GiB) | `container_ram_bytes` |
| CPU logis container | 12 | `container_cpu_count` |

**Arsitektur: single-node Docker, bukan cluster [FAKTA].** Eksekusi berjalan di atas satu container Spark dengan master `local[*]`, didampingi satu NameNode dan satu DataNode pada `docker-compose.yml`. HDFS memang dipakai sebagai media penyimpanan input (Parquet) dan output, tetapi komputasi Spark **tidak terdistribusi ke beberapa worker**. Pernyataan ini penting agar pembaca tidak menafsirkan waktu eksekusi pada laporan ini sebagai karakteristik performa cluster. Konsekuensinya dibahas lagi pada Bagian 4.

**Batasan struktural library [FAKTA].** Spark MLlib hanya membangkitkan association rule dengan **consequent berupa satu item**. Pernyataan ini bersumber dari source Apache Spark 3.5.6 `AssociationRules.scala` yang dikutip pada audit E.4: *"This method only generates association rules which have a single item as the consequent."* Implikasi praktisnya: itemset `{A, B, C}` hanya dapat menghasilkan `{A,B} → C`, `{A,C} → B`, dan `{B,C} → A`; bentuk `{A} → {B,C}` **tidak dapat diekspresikan**. Ini bukan kesalahan implementasi Anggota 3, melainkan batasan library, dan wajib disebut saat membandingkan jumlah rule dengan literatur association rule mining pada umumnya.

### 1.3 Definisi metrik evaluasi

Untuk N = jumlah basket yang dipakai (`baskets_used`), rumus yang berlaku (audit E.2):

```
Support itemset I     = freq(I) / N
Support rule A → B    = freq(A ∪ B) / N
Confidence A → B      = freq(A ∪ B) / freq(A)
Lift A → B            = Confidence(A → B) / Support(B)
                      = N × freq(A ∪ B) / (freq(A) × freq(B))
```

Arti operasional masing-masing metrik dalam konteks laporan ini:

- **Support** menjawab pertanyaan *seberapa sering pola itu muncul* di populasi basket. Support bersifat simetris terhadap arah rule.
- **Confidence** menjawab pertanyaan *bila antecedent dibeli, berapa proporsi basket yang juga memuat consequent*. Confidence bersifat asimetris dan tidak memperhitungkan seberapa umum consequent tersebut.
- **Lift** membandingkan confidence dengan support consequent. Lift = 1 berarti tidak ada asosiasi melebihi kebetulan; lift > 1 berarti co-occurrence lebih tinggi daripada yang diharapkan bila kedua item independen.

Rumus turunan yang dipakai untuk memverifikasi konsistensi CSV (audit E.2):

```
antecedent_support = support / confidence     (confidence > 0)
consequent_support = confidence / lift        (lift > 0)
```

Tiga peringatan metodologis yang mengikat seluruh pembacaan hasil:

1. **Lift bukan kausalitas.** Nilai lift menyatakan **korelasi co-occurrence**, bukan sebab-akibat. Sepanjang laporan ini digunakan frasa "pembelian A berkorelasi dengan B", bukan "membeli A menyebabkan B".
2. **Lift sensitif terhadap support consequent.** Karena lift = confidence / support(consequent), item yang langka sebagai consequent akan memperoleh lift besar secara matematis. Peringatan ini menjadi kunci pembacaan Tabel 4 (Sub-bab 2.4).
3. **Tidak ada metrik inferensial.** Support, confidence, dan lift adalah statistik deskriptif sampel. Tidak ada uji signifikansi, interval kepercayaan, maupun validasi ground truth pada laporan ini.

**Mengapa tidak ada train/test split [FAKTA].** Association rule mining bersifat **deskriptif dan unsupervised**. Tidak ada label kelas yang diprediksi, tidak ada metrik akurasi/F1 yang bermakna, dan tidak ada risiko overfitting dalam pengertian prediktif. Memisahkan data menjadi train/test akan mengurangi jumlah basket yang tersedia untuk menghitung support tanpa menghasilkan klaim generalisasi yang valid, karena tujuan analisis adalah memerikan pola co-occurrence pada populasi panel yang diamati. Sifat deskriptif ini juga yang membuat seluruh hasil pada Bagian 2 dan 3 harus dibaca sebagai **pemerian data historis**, bukan prediksi perilaku pelanggan di masa depan.

### 1.4 Variabel yang dikendalikan dan provenance

Agar perbedaan hasil antar run dapat diatribusikan pada parameter skenario dan bukan pada perubahan lingkungan, variabel berikut dikendalikan (semuanya tercatat di `ENV`):

| Variabel | Nilai terkendali | Bukti |
|---|---|---|
| Script implementasi | `scripts/fpgrowth_analysis.py` SHA-256 `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` | `ENV`: `script_sha256` |
| Dataset transaksi | `data/raw/transaction_data.csv` SHA-256 `3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476` | `ENV`: `dataset_transaction_sha256` |
| Dataset produk | `data/raw/product.csv` SHA-256 `7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949` | `ENV`: `dataset_product_sha256` |
| Script preprocessing | `scripts/preprocess_data.py` SHA-256 `61EC05BFA0789A9B3D5F41FB2DE3047472A0649D92C011EC53E86CC957342777` | `ENV`: `preprocess_script_sha256` |
| `docker-compose.yml` | SHA-256 `14C12B4BC2C9BABB6E0BFDEDDCD9B28968551588CD4A32F0A68634E6C167D69E` | `ENV`: `docker_compose_sha256` |
| `num_partitions` | 8 pada semua run | `ENV`: `num_partitions_used`, `num_partitions_observed = [8]` |
| `min_items_per_basket` | 1 (kecuali skenario sensitivitas `sens_*`) | `RUNS` kolom `min_items_per_basket` |
| `top_n` CSV lokal | 500 | `ENV`: `local_csv_top_n` |
| Urutan eksekusi | serial, satu run per waktu | Catatan Fase 3/4 `docs/CATATAN_ANGGOTA4.md` |

**Rujukan commit.** Titik mulai eksperimen adalah commit audit `2ffaf33621dd1864be2c11434d83a6f49704e748` (`2ffaf33`, `main`), tercatat di `ENV`: `audit_commit`. Snapshot commit saat `environment.json` dihasilkan adalah `9e2f3418e18818eb0589f006213ac7fda33a933e`, tercatat di `ENV`: `experiment_git_commit`.

Dua hal yang **belum** berstatus terkonfirmasi dan karena itu dinyatakan sebagai asumsi pada laporan ini (lihat juga Bagian 4): (a) pembekuan `scripts/fpgrowth_analysis.py` oleh Anggota 3, dan (b) jaminan bahwa HDFS tidak direset oleh Anggota 2 selama eksperimen. Keduanya **diasumsikan** terpenuhi berdasarkan hash script yang tetap dan konsistensi hasil lintas run, bukan berdasarkan pernyataan eksplisit dari anggota terkait.

### 1.5 Desain skenario

Eksperimen dirancang sebagai grid **support × confidence × repetisi** dengan satu skenario sensitivitas `min_items`. Daftar lengkap, termasuk status dan sumber tiap run, ada di `RUNS` (`results/fpgrowth/_summary/experiment_runs.csv`). Ringkasan desain:

| `minSupport` | `minConfidence` | Repetisi | `min_items` | Tujuan |
|---:|---:|---:|---:|---|
| 0.010 | 0.50 | 1 | 1 | grid confidence |
| 0.010 | 0.40 | 3 | 1 | **anchor** (reproduksi baseline) |
| 0.010 | 0.30 | 1 | 1 | grid confidence |
| 0.010 | 0.20 | 3 | 1 | **anchor** (reproduksi `confidence_02`) |
| 0.010 | 0.10 | 1 | 1 | grid confidence |
| 0.005 | 0.40 | 3 | 1 | grid support |
| 0.005 | 0.20 | 3 | 1 | grid support |
| 0.0025 | 0.40 | 3 | 1 | grid support |
| 0.0025 | 0.20 | 3 | 1 | grid support |
| 0.005 | 0.20 | 2 | **2** | **sensitivitas `min_items = 2`** (denominator berubah) |
| 0.001 | 0.20 | 1 | 1 | pilot, **failed (OOM)** — tetap ditampilkan |

Catatan atas tabel di atas:

1. Jumlah total run eksperimen adalah **24 baris** di `RUNS`: **23 berstatus `success` dan 1 berstatus `failed`** (`ENV`: `n_runs_discovered = 24`, `n_runs_success = 23`, `n_runs_failed = 1`). Run yang gagal adalah `exp_s0p001_c0p20_r01` dengan `exit_code = 52` (`RUNS`, kolom `status` dan `exit_code`). Run gagal **tidak dihapus** dari agregat karena kegagalannya merupakan temuan (Sub-bab 3.4).
2. Skenario `0.001 / 0.40` ada di manifest tetapi **sengaja tidak dijalankan** karena support 0.001 telah melewati batas bawah aman yang ditetapkan pada Fase 3. Karena itu skenario tersebut tidak muncul di `RUNS`.
3. Baris uji mekanisme timeout runner (`exp_test_timeout`, Fase 2) dipindahkan ke `results/fpgrowth/_summary/_test_evidence.csv` dan **bukan** run eksperimen; lihat Catatan Fase 5.
4. Grid confidence lebar (0.50 sampai 0.10) hanya tersedia pada support 0.010. Support 0.005 dan 0.0025 hanya memiliki dua level confidence (0.40 dan 0.20). Batasan cakupan grid ini memengaruhi kekuatan simpulan mengenai confidence (Sub-bab 3.2).
5. Untuk skenario dengan 3 repetisi, ketiga run memakai parameter identik dan hanya berbeda pada `repetition` (`RUNS`). Statistik waktu pada Sub-bab 2.3 dihitung dari himpunan run tersebut.

**Satuan support count.** Ambang `minSupport` diterjemahkan menjadi jumlah basket absolut melalui `support_count = ⌈minSupport × N⌉`. Nilainya tersedia sebagai kolom `support_count` pada `T1` untuk setiap run, misalnya 2.759 basket pada support 0.010 dan 690 basket pada support 0.0025. Angka ini menjadi konteks penting saat membaca kestabilan sebuah rule: rule dengan support count 697 sangat berbeda tingkat kepercayaannya dibanding rule dengan support count 2.347, meskipun keduanya lolos ambang yang sama pada support 0.0025.

---

## 2. Hasil

Seluruh tabel pada bagian ini adalah **keluaran terukur**. Tabel-tabel disajikan dalam bentuk teragregasi agar terbaca; nilai per run tetap dapat diambil dari berkas sumber yang dirujuk pada caption masing-masing tabel. Tidak ada angka hasil yang disimpan sebagai konstanta di narasi: setiap kali sebuah angka disebut, disertakan `run_name` dan lokasi data.

### 2.1 Tabel 1 — Parameter versus volume hasil

Tabel 1 menyajikan hubungan antara parameter skenario dan volume hasil. Karena beberapa skenario memiliki repetisi, nilai volume (itemset, rule, breakdown panjang) **identik di semua repetisi** pada parameter yang sama; yang berbeda antar repetisi hanyalah waktu. Untuk itu Tabel 1 disajikan pada tingkat skenario (satu baris per kombinasi parameter), sementara Tabel 1a menyajikan seluruh 24 baris run apa adanya.

**Tabel 1. Volume hasil per skenario (satu baris per kombinasi `minSupport` × `minConfidence`, `min_items_per_basket = 1`).**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel1_parameter_volume.csv` (kolom `min_support`, `min_confidence`, `support_count`, `baskets_used`, `frequent_itemsets`, `len_1`, `len_2`, `len_ge3`, `association_rules`). Nilai volume per skenario diambil dari run pertama yang berstatus `success` pada kombinasi tersebut; daftar lengkap 24 run ada di `RUNS`.*

| `minSupport` | `minConfidence` | Support count (basket) | Itemset | len_1 | len_2 | **len_ge3** | Rule | `run_name` acuan |
|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 0.0100 | 0.50 | 2.759 | 50 | 48 | 2 | **0** | 0 | `exp_s0p010_c0p50_r01` |
| 0.0100 | 0.40 | 2.759 | 50 | 48 | 2 | **0** | 0 | `exp_repro_s0p010_c0p40_r01` |
| 0.0100 | 0.30 | 2.759 | 50 | 48 | 2 | **0** | 0 | `exp_s0p010_c0p30_r01` |
| 0.0100 | 0.20 | 2.759 | 50 | 48 | 2 | **0** | 2 | `exp_repro_s0p010_c0p20_r01` |
| 0.0100 | 0.10 | 2.759 | 50 | 48 | 2 | **0** | 4 | `exp_s0p010_c0p10_r01` |
| 0.0050 | 0.40 | 1.380 | 145 | 122 | 23 | **0** | 3 | `exp_s0p005_c0p40_r01` |
| 0.0050 | 0.20 | 1.380 | 145 | 122 | 23 | **0** | 22 | `exp_s0p005_c0p20_r01` |
| 0.0025 | 0.40 | 690 | 411 | 342 | 69 | **0** | 8 | `exp_s0p0025_c0p40_r01` |
| 0.0025 | 0.20 | 690 | 411 | 342 | 69 | **0** | 54 | `exp_s0p0025_c0p20_r01` |
| 0.0010 | 0.20 | — | *tidak dihasilkan* | — | — | — | — | `exp_s0p001_c0p20_r01` (**failed**, exit 52) |

**Tabel 1a. Rincian per run termasuk skenario sensitivitas `min_items = 2` dan run gagal.**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel1_parameter_volume.csv`, seluruh 24 baris. Kolom `denominator` pada berkas asli menandai perubahan N.*

| `run_name` | Status | `minSupport` | `minConfidence` | `min_items` | N (`baskets_used`) | Itemset | len_1 | len_2 | len_ge3 | Rule |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `exp_s0p010_c0p50_r01` | success | 0.0100 | 0.50 | 1 | 275.889 | 50 | 48 | 2 | 0 | 0 |
| `exp_repro_s0p010_c0p40_r01` | success | 0.0100 | 0.40 | 1 | 275.889 | 50 | 48 | 2 | 0 | 0 |
| `exp_repro_s0p010_c0p40_r02` | success | 0.0100 | 0.40 | 1 | 275.889 | 50 | 48 | 2 | 0 | 0 |
| `exp_repro_s0p010_c0p40_r03` | success | 0.0100 | 0.40 | 1 | 275.889 | 50 | 48 | 2 | 0 | 0 |
| `exp_s0p010_c0p30_r01` | success | 0.0100 | 0.30 | 1 | 275.889 | 50 | 48 | 2 | 0 | 0 |
| `exp_repro_s0p010_c0p20_r01` | success | 0.0100 | 0.20 | 1 | 275.889 | 50 | 48 | 2 | 0 | 2 |
| `exp_repro_s0p010_c0p20_r02` | success | 0.0100 | 0.20 | 1 | 275.889 | 50 | 48 | 2 | 0 | 2 |
| `exp_repro_s0p010_c0p20_r03` | success | 0.0100 | 0.20 | 1 | 275.889 | 50 | 48 | 2 | 0 | 2 |
| `exp_s0p010_c0p10_r01` | success | 0.0100 | 0.10 | 1 | 275.889 | 50 | 48 | 2 | 0 | 4 |
| `exp_s0p005_c0p40_r01` | success | 0.0050 | 0.40 | 1 | 275.889 | 145 | 122 | 23 | 0 | 3 |
| `exp_s0p005_c0p40_r02` | success | 0.0050 | 0.40 | 1 | 275.889 | 145 | 122 | 23 | 0 | 3 |
| `exp_s0p005_c0p40_r03` | success | 0.0050 | 0.40 | 1 | 275.889 | 145 | 122 | 23 | 0 | 3 |
| `exp_s0p005_c0p20_r01` | success | 0.0050 | 0.20 | 1 | 275.889 | 145 | 122 | 23 | 0 | 22 |
| `exp_s0p005_c0p20_r02` | success | 0.0050 | 0.20 | 1 | 275.889 | 145 | 122 | 23 | 0 | 22 |
| `exp_s0p005_c0p20_r03` | success | 0.0050 | 0.20 | 1 | 275.889 | 145 | 122 | 23 | 0 | 22 |
| `exp_s0p0025_c0p40_r01` | success | 0.0025 | 0.40 | 1 | 275.889 | 411 | 342 | 69 | 0 | 8 |
| `exp_s0p0025_c0p40_r02` | success | 0.0025 | 0.40 | 1 | 275.889 | 411 | 342 | 69 | 0 | 8 |
| `exp_s0p0025_c0p40_r03` | success | 0.0025 | 0.40 | 1 | 275.889 | 411 | 342 | 69 | 0 | 8 |
| `exp_s0p0025_c0p20_r01` | success | 0.0025 | 0.20 | 1 | 275.889 | 411 | 342 | 69 | 0 | 54 |
| `exp_s0p0025_c0p20_r02` | success | 0.0025 | 0.20 | 1 | 275.889 | 411 | 342 | 69 | 0 | 54 |
| `exp_s0p0025_c0p20_r03` | success | 0.0025 | 0.20 | 1 | 275.889 | 411 | 342 | 69 | 0 | 54 |
| `exp_s0p001_c0p20_r01` | **failed** | 0.0010 | 0.20 | 1 | — | — | — | — | — | — |
| `sens_s0p005_c0p20_min2_r01` | success | 0.0050 | 0.20 | **2** | **215.519** | 202 | 169 | 33 | 0 | 30 |
| `sens_s0p005_c0p20_min2_r02` | success | 0.0050 | 0.20 | **2** | **215.519** | 202 | 169 | 33 | 0 | 30 |

**Catatan pembacaan Tabel 1 dan 1a.**

- **[FAKTA] "50 itemset" bukan berarti 50 kombinasi produk.** Pada support 0.010, dari 50 frequent itemset hanya **2** yang berupa pasangan (`len_2 = 2`); sisanya **48** adalah produk tunggal (`len_1 = 48`). Angka ini terbaca langsung dari kolom `len_1` dan `len_2` di `T1`. Menyebut "50 itemset" sebagai "50 kombinasi produk" akan salah.
- **[FAKTA] `len_ge3 = 0` pada seluruh 23 run sukses.** Kolom `len_ge3` bernilai 0 di setiap baris `T1` yang berstatus `success`, termasuk pada support terendah 0.0025 yang ambang absolutnya hanya 690 basket. Tidak ada satu pun itemset berisi tiga produk atau lebih.
- **[FAKTA] Penurunan support menambah itemset secara monoton, dan kenaikan itu murni berasal dari produk tunggal dan pasangan.** Dari support 0.010 ke 0.005 ke 0.0025, jumlah itemset naik 50 → 145 → 411 (`T1`). Kenaikan `len_1` adalah 48 → 122 → 342 dan `len_2` adalah 2 → 23 → 69, sementara `len_ge3` tetap 0.
- **[FAKTA] Perubahan `minConfidence` tidak mengubah satu pun kolom volume itemset.** Pada support 0.010, kelima level confidence (0.50, 0.40, 0.30, 0.20, 0.10) menghasilkan 50 itemset dengan breakdown 48/2/0 yang identik (`T1`); yang berubah hanya jumlah rule: 0, 0, 0, 2, 4. Pembuktian pada tingkat isi (bukan hanya jumlah) disajikan di Sub-bab 3.2.
- **[FAKTA] Perubahan `min_items_per_basket` mengubah denominator secara mendasar.** Run `sens_s0p005_c0p20_min2_r01` dan `_r02` memakai N = 215.519, bukan 275.889 (`T1` kolom `baskets_used`; `RUNS` kolom `baskets_used`). Karena itu support 0.005 pada `min_items = 2` menerjemahkan ambang menjadi 1.078 basket, bukan 1.380 basket (`T1` kolom `support_count`). Nilai support, lift, dan jumlah itemset pada dua run `sens_*` **tidak boleh dibandingkan langsung** dengan run `min_items = 1`; keduanya berasal dari populasi basket yang berbeda. Perbandingan hanya sah untuk pertanyaan sensitivitas yang berdiri sendiri, dan itulah satu-satunya tujuan kedua run tersebut.

**Mengapa `len_ge3 = 0` di semua skenario [INTERPRETASI].** Tiga penjelasan yang saling melengkapi, semuanya konsisten dengan fakta di atas:

1. **Pairwise dominance.** Seluruh kenaikan volume seiring penurunan support terjadi pada `len_1` dan `len_2` saja. Artinya pola yang lolos ambang selalu berbentuk tunggal atau pasangan. Untuk itemset tiga produk lolos ambang 690 basket, ketiga produk harus muncul bersama pada minimal 690 basket; dengan 92.015 produk unik dan keranjang yang tersebar ke banyak SKU, peluang itu jauh lebih kecil dibanding peluang pasangan mana pun lolos ambang yang sama.
2. **Efek 21,88% basket satu item.** Hampir seperempat populasi tidak menyumbang co-occurrence sama sekali; basket-basket itu hanya menambah penyebut. Akibatnya support setiap itemset berukuran ≥ 2 tertekan turun relatif terhadap support produk tunggal, sehingga itemset berukuran lebih besar gagal ambang lebih dulu.
3. **Granularitas `PRODUCT_ID`.** Item dimodelkan pada tingkat SKU, bukan kategori. Dua varian produk yang secara bisnis "sama" tetap dihitung sebagai dua item berbeda, sehingga co-occurrence tiga arah menjadi lebih jarang secara struktural.

Perlu ditegaskan bahwa penjelasan ketiga ini bersifat interpretatif: penulis **tidak** melakukan uji terpisah yang mengisolasi kontribusi masing-masing faktor. Yang dapat dinyatakan sebagai fakta adalah `len_ge3 = 0` beserta breakdown panjangnya; yang merupakan interpretasi adalah atribusi penyebabnya.

**Batas eksplorasi [FAKTA].** Support 0.001 tidak dapat diselesaikan pada lingkungan ini: run `exp_s0p001_c0p20_r01` berstatus `failed` dengan `exit_code = 52` (`RUNS`). Karena itu pertanyaan "apakah itemset tiga produk muncul pada support di bawah 0.0025" **tidak dapat dijawab** oleh data yang ada, dan laporan ini tidak mengklaim bahwa pola tiga produk tidak ada di data — hanya bahwa pola tersebut tidak teramati pada rentang support yang berhasil dieksekusi.

### 2.2 Tabel 2 — Kualitas rule

Tabel 2 menyajikan statistik kekuatan association rule untuk setiap run yang menghasilkan rule. Run dengan nol rule tetap ditampilkan dengan nilai kosong agar pembaca dapat melihat bahwa kekosongan itu adalah hasil, bukan data yang hilang.

**Tabel 2. Statistik lift dan confidence per skenario (satu baris per kombinasi parameter; repetisi memberikan nilai identik).**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel2_kualitas_rule.csv` (kolom `association_rules`, `lift_min`, `lift_median`, `lift_max`, `confidence_median`, `lift_gt_1_count`, `lift_ge_2_count`). Run dengan 0 rule dicantumkan sebagai bukti bahwa skenario tersebut memang tidak menghasilkan rule.*

| `minSupport` | `minConfidence` | Rule | lift min | lift median | lift maks | conf median | lift > 1 | lift ≥ 2 | `run_name` acuan |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 0.0100 | 0.50 | 0 | — | — | — | — | 0 | 0 | `exp_s0p010_c0p50_r01` |
| 0.0100 | 0.40 | 0 | — | — | — | — | 0 | 0 | `exp_repro_s0p010_c0p40_r01` |
| 0.0100 | 0.30 | 0 | — | — | — | — | 0 | 0 | `exp_s0p010_c0p30_r01` |
| 0.0100 | 0.20 | 2 | 2,2105 | 2,2129 | 2,2154 | 0,2387 | 2 | 2 | `exp_repro_s0p010_c0p20_r01` |
| 0.0100 | 0.10 | 4 | 2,2105 | 2,2129 | 2,2154 | 0,1770 | 4 | 4 | `exp_s0p010_c0p10_r01` |
| 0.0050 | 0.40 | 3 | 3,9934 | 4,1329 | 4,1909 | 0,4458 | 3 | 3 | `exp_s0p005_c0p40_r01` |
| 0.0050 | 0.20 | 22 | 1,9425 | 3,3490 | 15,3866 | 0,3157 | 22 | 20 | `exp_s0p005_c0p20_r01` |
| 0.0025 | 0.40 | 8 | 3,9934 | 4,1701 | 4,7464 | 0,4498 | 8 | 8 | `exp_s0p0025_c0p40_r01` |
| 0.0025 | 0.20 | 54 | 1,8727 | 2,7836 | 34,0491 | 0,2954 | 54 | 50 | `exp_s0p0025_c0p20_r01` |
| 0.0050 | 0.20 | 30 | 1,5361 | 2,4238 | 12,1984 | 0,3045 | 30 | 21 | `sens_s0p005_c0p20_min2_r01` |

**Tabel 2a. Skenario sensitivitas `min_items = 2` dalam konteks penuh.**  
*Sumber: `T2` baris `sens_s0p005_c0p20_min2_r01` dan `_r02`. Ditempatkan terpisah karena N berubah menjadi 215.519 sehingga nilai tidak sebanding dengan Tabel 2 di atas.*

| `run_name` | `minSupport` | `minConfidence` | `min_items` | N | Rule | lift median | lift maks | conf median | lift > 1 | lift ≥ 2 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `sens_s0p005_c0p20_min2_r01` | 0.0050 | 0.20 | 2 | 215.519 | 30 | 2,4238 | 12,1984 | 0,3045 | 30 | 21 |
| `sens_s0p005_c0p20_min2_r02` | 0.0050 | 0.20 | 2 | 215.519 | 30 | 2,4238 | 12,1984 | 0,3045 | 30 | 21 |

**Catatan pembacaan Tabel 2.**

- **[FAKTA] Seluruh rule yang dihasilkan memiliki lift > 1.** Kolom `lift_min` pada setiap baris yang berisi rule bernilai di atas 1 (`T2`), dan `lift_gt_1_count` selalu sama dengan jumlah rule pada baris tersebut. Tidak ada rule dengan lift ≤ 1 pada seluruh grid.
- **[FAKTA] Terdapat tiga kelompok kekuatan yang terpisah jelas, dan kelompok paling kuat berasal dari skenario confidence 0.40.** Pada `minConfidence = 0.40` dan support 0.005 atau 0.0025, lift median 4,1329 (`exp_s0p005_c0p40_r01`) dan 4,1701 (`exp_s0p0025_c0p40_r01`), dengan confidence median 0,4458 dan 0,4498. Pada `minConfidence = 0.20`, lift median turun ke 2,7836 (`exp_s0p0025_c0p20_r01`) dengan confidence median 0,2954. Pada support 0.010, lift median tertinggi hanya 2,2129 (`exp_s0p010_c0p10_r01`) dengan confidence median 0,1770. Angka-angka ini diambil dari `T2` kolom `lift_median` dan `confidence_median`.
- **[FAKTA] Lift maksimum tertinggi (34,0491) berasal dari run dengan 54 rule, bukan dari run dengan rule paling kuat menurut median.** Nilai tersebut tercatat pada `exp_s0p0025_c0p20_r01` (`T2` kolom `lift_max`). Nilai lift maksimum ini dibahas dan diberi peringatan interpretatif di Sub-bab 2.4; meningginya lift maksimum tidak berarti skenario 0.0025/0.20 memiliki rule terbaik.
- **[FAKTA] Skenario confidence 0.50, 0.40, dan 0.30 pada support 0.010 tidak menghasilkan rule sama sekali.** Kolom `association_rules` bernilai 0 pada ketiga baris tersebut di `T2`. Penjelasan aritmetikanya ada di Sub-bab 3.5.
- **[FAKTA] Penurunan `minConfidence` menurunkan confidence median rule yang lolos, sekaligus menambah jumlah rule.** Pada support 0.010, confidence median 0,2387 pada ambang 0.20 (`exp_repro_s0p010_c0p20_r01`) dan 0,1770 pada ambang 0.10 (`exp_s0p010_c0p10_r01`), sementara jumlah rule naik dari 2 menjadi 4 (`T2`). Ini adalah perilaku yang diharapkan dari filter pasca-itemset, bukan temuan baru.

**Peringatan pembacaan [INTERPRETASI].** Lift median yang lebih tinggi pada skenario confidence 0.40 **tidak** otomatis berarti skenario itu "lebih baik". Kedua skenario 0.40 pada support 0.005 dan 0.0025 hanya berisi 3 dan 8 rule; dengan populasi rule sekecil itu, statistik median rentan berubah bila satu rule ditambah atau dikurangi. Skenario 0.0025/0.20 dengan 54 rule memberi gambaran distribusi yang lebih stabil, tetapi justru memuat lift maksimum yang artefaktual. Tidak ada satu angka ringkasan pun yang cukup untuk memilih titik operasi; pemilihan memerlukan pembacaan bersama Tabel 3, Tabel 4, dan panel Sub-bab 2.5.

---

### 2.3 Tabel 3 - Waktu per tahap pemrosesan

Tabel 3 menyajikan waktu per tahap. Sebelum membaca tabel ini, tiga hal harus ditegaskan agar tidak terjadi kesalahan tafsir yang fatal:

**Pertama, label tahap harus dibaca apa adanya.** Kolom `fit` adalah **waktu pemanggilan `FPGrowth.fit()` saja**, bukan waktu total algoritma FP-Growth. Berdasarkan pembacaan source Spark 3.5.6 yang didokumentasikan pada audit E.7, ekstraksi seluruh frequent itemset dan pembentukan association rule bersifat *lazy*: sebagian besar pekerjaan justru terjadi saat `model.freqItemsets` dan `model.associationRules` diakses dan dihitung. Pada implementasi ini, akses tersebut terjadi di tahap `labeling` dan `collect_rules`. Karena itu, sepanjang laporan ini digunakan frasa **"waktu pemanggilan `fit()`"** dan bukan **"waktu FP-Growth"**. Total pekerjaan internal aplikasi ada pada kolom `internal_total`.

**Kedua, statistik yang dipakai adalah median dengan rentang minimum-maksimum, bukan rata-rata dengan simpangan baku.** Alasannya bersifat teknis: jumlah observasi per skenario hanya 1 sampai 3, sehingga rata-rata dan simpangan baku tidak stabil dan justru menyesatkan pada n sekecil itu. Kolom pada Tabel 3 ditulis dalam format `median [min-maks]`.

**Ketiga, ada dua sumber waktu yang berbeda dan tidak boleh dicampur.** Waktu internal berasal dari `summary.json` yang diukur script dengan `time.time()`, yaitu clock **non-monotonic**. Waktu wall-clock berasal dari `_meta.json` yang diukur runner dengan `time.monotonic()` dan **mencakup startup serta shutdown Spark**. Perbandingan runtime antar skenario sebaiknya memakai `wall_clock_s`; komposisi tahap internal dipakai untuk memahami di mana pekerjaan terjadi.

**Tabel 3. Waktu per tahap pemrosesan, median dalam detik.**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel3_waktu.csv` (kolom `prepare_median_seconds`, `fit_median_seconds`, `labeling_median_seconds`, `collect_rules_median_seconds`, `write_hdfs_median_seconds`, `total_median_seconds`, `wall_clock_median_seconds`, beserta kolom `n_runs_total`, `n_internal_timing`, `n_wall_clock`). `fit` = waktu pemanggilan `FPGrowth.fit()` saja, bukan waktu total algoritma.*

| `minSupport` | `minConf` | `min_items` | n run | n_internal | n_wall | prepare | **`fit()`** | labeling | collect_rules | write_hdfs | internal_total | wall_clock |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0.0100 | 0.50 | 1 | 1 | 1 | 1 | 9,37 | 4,51 | 2,58 | 1,73 | 2,30 | 24,46 | 29,52 |
| 0.0100 | 0.40 | 1 | 3 | 3 | **2** | 9,15 | 4,12 | 2,20 | 1,29 | 1,36 | 18,74 | 21,62 |
| 0.0100 | 0.30 | 1 | 1 | 1 | 1 | 9,77 | 3,96 | 3,48 | 1,92 | 2,34 | 24,51 | 27,85 |
| 0.0100 | 0.20 | 1 | 3 | 3 | **2** | 8,30 | 3,84 | 2,26 | 1,77 | 1,21 | 19,31 | 21,96 |
| 0.0100 | 0.10 | 1 | 1 | 1 | 1 | 8,29 | 3,88 | 2,35 | 1,47 | 1,52 | 20,10 | 21,30 |
| 0.0050 | 0.40 | 1 | 3 | 3 | 3 | 7,88 | 3,63 | 4,16 | 2,61 | 1,46 | 20,94 | 23,97 |
| 0.0050 | 0.20 | 1 | 3 | 3 | 3 | 8,11 | 3,68 | 2,32 | 2,57 | 1,03 | 21,40 | 24,91 |
| 0.0025 | 0.40 | 1 | 3 | 3 | 3 | 8,27 | 3,72 | 8,62 | 5,89 | 1,04 | 29,11 | 31,75 |
| 0.0025 | 0.20 | 1 | 3 | 3 | 3 | 6,94 | 3,94 | 9,25 | 4,83 | 1,05 | 31,91 | 36,36 |
| 0.0010 | 0.20 | 1 | 1 | **0** | **0** | - | - | - | - | - | - | - |
| 0.0050 | 0.20 | **2** | 2 | 2 | 2 | 9,51 | 4,93 | 7,91 | 3,15 | 1,24 | 29,44 | 32,25 |

**Tabel 3a. Rentang minimum-maksimum per tahap untuk skenario berrepetisi, beserta anomali clock.**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel3_waktu.csv` kolom `*_min_seconds` dan `*_max_seconds`. Rentang adalah jarak antara observasi terkecil dan terbesar pada skenario yang sama, bukan interval kepercayaan.*

| `minSupport` | `minConf` | n wall | labeling | collect_rules | **write_hdfs** | internal_total | wall_clock |
|---:|---:|---:|---|---|---|---|---|
| 0.0100 | 0.40 | 2 | 2,20 [0,45-2,30] | 1,29 [1,29-1,46] | 1,36 [0,95-1,70] | 18,74 [17,68-21,46] | 21,62 [21,02-22,22] |
| 0.0100 | 0.20 | 2 | 2,26 [0,69-2,42] | 1,77 [1,64-1,85] | 1,21 [1,10-1,53] | 19,31 [17,62-19,62] | 21,96 [21,02-22,90] |
| 0.0050 | 0.40 | 3 | 4,16 [2,01-4,34] | 2,61 [2,49-2,98] | 1,46 [1,14-1,53] | 20,94 [20,12-22,62] | 23,97 [23,34-24,19] |
| 0.0050 | 0.20 | 3 | 2,32 [2,20-5,68] | 2,57 [2,48-3,56] | 1,03 [0,61-1,86] | 21,40 [20,10-29,61] | 24,91 [23,20-33,45] |
| 0.0025 | 0.40 | 3 | 8,62 [8,46-8,78] | 5,89 [4,90-6,31] | 1,04 [0,44-1,58] | 29,11 [29,02-29,77] | 31,75 [31,72-32,36] |
| 0.0025 | 0.20 | 3 | 9,25 [8,69-13,52] | 4,83 [4,53-8,51] | **1,05 [-0,06-2,59]** | 31,91 [28,81-34,24] | 36,36 [31,77-38,54] |
| 0.0050 | 0.20 (`min_items=2`) | 2 | 7,91 [7,48-8,34] | 3,15 [2,55-3,75] | 1,24 [1,21-1,27] | 29,44 [29,06-29,82] | 32,25 [31,98-32,51] |

**Catatan wajib atas Tabel 3 dan 3a.**

1. **[FAKTA] Waktu `write_hdfs` bernilai negatif pada run `exp_s0p0025_c0p20_r01`, yaitu -0,064 detik.** Nilai minimum kolom `write_hdfs` untuk skenario 0.0025/0.20 tercatat -0,06 detik pada `T3` (kolom `write_hdfs_min_seconds`). Nilai presisinya -0,064 detik, terdokumentasi pada Catatan Fase 3 `docs/CATATAN_ANGGOTA4.md`. Penyebabnya bukan kegagalan penulisan: `scripts/fpgrowth_analysis.py` mengukur durasi dengan `time.time()`, yang **bukan monotonic clock**, sehingga koreksi waktu sistem yang kecil dapat menghasilkan selisih negatif. Run tersebut berstatus `success` dengan `exit_code = 0` (`RUNS`), dan total internalnya (31,91 detik pada skenario itu) tetap konsisten dengan run lain pada parameter sama. Nilai negatif ini **sengaja dipertahankan** sebagai bukti dan tidak dihapus, tidak diubah menjadi nol, dan tidak dijadikan dasar perbandingan. Implikasinya: **jangan** memakai selisih antar tahap internal untuk menghitung selisih waktu sub-detik; gunakan `wall_clock_s` dari `_meta.json` untuk perbandingan runtime.
2. **[FAKTA] `n_wall` lebih kecil daripada `n_runs` pada dua skenario support 0.010.** Skenario 0.010/0.40 dan 0.010/0.20 masing-masing memiliki 3 run sukses tetapi hanya **2** observasi wall-clock (`T3` kolom `n_wall_clock`; `RUNS` kolom `meta_present`). Penyebabnya: run `exp_repro_s0p010_c0p40_r01` dan `exp_repro_s0p010_c0p20_r01` dijalankan pada Fase 1, **sebelum runner eksperimen ada**, sehingga tidak memiliki `_meta.json` dan nilai `wall_clock_seconds`-nya kosong di `RUNS` (kolom `source` = `fase1_pre_runner`). Karena itu statistik wall-clock pada dua skenario tersebut dihitung dari 2 observasi, bukan 3. Waktu internal untuk ketiga run tetap tersedia dari `summary.json` (`n_internal` = 3).
3. **[FAKTA] Run gagal tidak memiliki waktu internal sama sekali.** Baris 0.001/0.20 pada Tabel 3 memiliki `n_internal = 0` dan `n_wall = 0` karena job berhenti sebelum `summary.json` ditulis. Satu-satunya angka waktu yang tersedia adalah `wall_clock_seconds = 70,153` pada `RUNS`, yang mencerminkan durasi sampai proses berhenti, bukan waktu pemrosesan yang selesai.
4. **[FAKTA] Tahap `labeling` dan `collect_rules` mendominasi pekerjaan pada support rendah.** Pada skenario 0.0025/0.40, median `labeling` 8,62 detik dan `collect_rules` 5,89 detik, dibandingkan `fit()` 3,72 detik (`T3`). Pada skenario 0.0025/0.20, `labeling` 9,25 detik dan `collect_rules` 4,83 detik, dibandingkan `fit()` 3,94 detik. Sebaliknya, pada support 0.010 nilai `fit()` (3,84-4,51 detik) justru lebih besar daripada `labeling` (2,20-3,48 detik). Pola ini menjelaskan mengapa menyebut `fit()` sebagai "waktu FP-Growth" sangat menyesatkan pada support rendah: pada skenario dengan volume hasil terbesar, `fit()` hanya mencakup sebagian kecil pekerjaan.
5. **[FAKTA] Wall-clock meningkat seiring penurunan support, tetapi dengan variasi yang besar.** Median wall-clock per support (menggabungkan kedua level confidence, dihitung dari `T3`) adalah 21,96 detik pada support 0.010, 24,44 detik pada 0.005, dan 34,05 detik pada 0.0025 (`TRADEOFF` kolom `wall_med`). Rentang pada 0.005/0.20 mencakup 23,20 sampai 33,45 detik (`T3a`), yang menunjukkan bahwa variasi cold start dan urutan eksekusi tidak dapat diabaikan. Angka-angka ini adalah **perbandingan relatif pada satu mesin single-node**, bukan benchmark.

**Catatan tentang cold start [INTERPRETASI].** Rentang wall-clock pada skenario yang parameternya sama cukup lebar. Skenario 0.005/0.20 memiliki tiga run dengan wall-clock 33,449 detik (run P1, Fase 3), 23,197 detik, dan 24,913 detik (`RUNS` kolom `wall_clock_seconds`, baris `exp_s0p005_c0p20_r01`/`_r02`/`_r03`). Run P1 dijalankan paling awal pada sesi Fase 3 sehingga menanggung JVM warm-up dan kondisi cache yang belum terbentuk. Selisih sekitar 9 detik antara P1 dan r02/r03 karena itu lebih tepat dibaca sebagai efek urutan eksekusi, bukan efek parameter - ketiganya memakai parameter identik. Penjelasan ini bersifat interpretatif: penulis tidak melakukan pengukuran terpisah untuk mengisolasi komponen warm-up.

---

### 2.4 Tabel 4 - Dua puluh rule teratas berdasarkan lift

Tabel 4 menyajikan dua puluh rule dengan lift tertinggi di seluruh eksperimen. Tabel ini **wajib dibaca bersama dua peringatan** yang dijelaskan setelah tabel; tanpa keduanya, pembacaan akan menghasilkan simpulan bisnis yang salah.

**Tabel 4. Dua puluh rule teratas berdasarkan lift (seluruh eksperimen).**  
*Sumber: `results/fpgrowth/_summary/fase6_tabel4_top20_rules.csv` (kolom `rank`, `run_name`, `antecedent_readable`, `consequent_readable`, `antecedent_ids`, `consequent_ids`, `support`, `confidence`, `lift`). Seluruh 20 baris berasal dari run `exp_s0p0025_c0p20_r01` (lihat peringatan 2).*

| Rank | Antecedent (`PRODUCT_ID` - label) | Consequent (`PRODUCT_ID`) | Support | Confidence | Lift |
|---:|---|---|---:|---:|---:|
| 1 | `8090537` - SOFT DRINKS 12/18&15PK CAN CAR | `8090521` | 0,002595 | 0,3121 | **34,049** |
| 2 | `8090521` - SOFT DRINKS 12/18&15PK CAN CAR | `8090537` | 0,002595 | 0,2831 | **34,049** |
| 3 | `826249` - HAMBURGER BUNS | `1098066` | 0,005600 | 0,2808 | 15,387 |
| 4 | `1098066` - HOT DOG BUNS | `826249` | 0,005600 | 0,3069 | 15,387 |
| 5 | `908531` - CHOCOLATE MILK | `995242` | 0,005647 | 0,3102 | 6,831 |
| 6 | `901062` - APPLES GALA (BULK&BAG) | `1082185` - BANANAS | 0,003962 | 0,5119 | 4,746 |
| 7 | `820165` - ORANGES NAVELS ALL | `1082185` - BANANAS | 0,002878 | 0,4901 | 4,544 |
| 8 | `1023720` - PEACHES YELLOW FLESH | `1082185` - BANANAS | 0,002526 | 0,4800 | 4,451 |
| 9 | `866211` - GRAPES WHITE | `1082185` - BANANAS | 0,005959 | 0,4520 | 4,191 |
| 10 | `1024306` - CANTALOUPE WHOLE | `1082185` - BANANAS | 0,004190 | 0,4475 | 4,149 |
| 11 | `1127831` - STRAWBERRIES | `1082185` - BANANAS | 0,008507 | 0,4458 | 4,133 |
| 12 | `909714` - APPLES GRANNY SMITH (BULK&BAG) | `1082185` - BANANAS | 0,002642 | 0,4394 | 4,074 |
| 13 | `878996` - GRAPES RED | `1082185` - BANANAS | 0,005600 | 0,4307 | 3,993 |
| 14 | `961554` - CARROTS MINI PEELED | `1082185` - BANANAS | 0,006869 | 0,3945 | 3,657 |
| 15 | `1126899` - FLUID MILK WHITE ONLY | `1082185` - BANANAS | 0,006289 | 0,3872 | 3,590 |
| 16 | `854852` - TOMATOES HOTHOUSE ON THE VINE | `1082185` - BANANAS | 0,005698 | 0,3860 | 3,578 |
| 17 | `903325` - BROCCOLI WHOLE&CROWNS | `1082185` - BANANAS | 0,003817 | 0,3804 | 3,527 |
| 18 | `1070820` - FLUID MILK WHITE ONLY | `1082185` - BANANAS | 0,005879 | 0,3655 | 3,389 |
| 19 | `1058997` - FLUID MILK WHITE ONLY | `1082185` - BANANAS | 0,005412 | 0,3646 | 3,380 |
| 20 | `933835` - MEAT: SAUS DRY BULK | `1082185` - BANANAS | 0,003121 | 0,3631 | 3,367 |

**Peringatan 1 - top-1 dan top-2 (lift 34,049) adalah varian kemasan produk yang sama, bukan cross-sell.**

**[FAKTA]** Rule peringkat 1 dan 2 pada Tabel 4 melibatkan `PRODUCT_ID` `8090537` dan `8090521`, keduanya berlabel `SOFT DRINKS 12/18&15PK CAN CAR`, dengan support 0,002595 dan confidence 0,3121 serta 0,2831 (`T4` baris `rank` 1 dan 2). Kedua rule merupakan dua arah dari pasangan yang sama, sehingga nilai lift keduanya identik 34,049.

**[INTERPRETASI]** Kedua `PRODUCT_ID` tersebut merupakan varian kemasan dari jenis minuman yang sama; label produk tidak membedakan merek, ukuran, maupun varian. Nilai lift 34 karena itu paling masuk akal dibaca sebagai **substitusi atau duplikasi katalog produk**, bukan sebagai peluang cross-sell dua kategori berbeda. Membaca angka ini sebagai "pelanggan yang membeli minuman ringan cenderung membeli produk lain" akan salah, sebab antecedent dan consequent-nya secara semantik hampir tidak dapat dibedakan. Temuan ini dicatat sebagai **keterbatasan interpretatif**, bukan sebagai temuan bisnis.

**Peringatan 2 - dua puluh rule teratas bias ke support rendah, karena lift sensitif terhadap support consequent.**

**[FAKTA]** Seluruh 20 baris Tabel 4 berasal dari satu run, yaitu `exp_s0p0025_c0p20_r01` (`T4` kolom `run_name` bernilai sama untuk semua baris; juga tampak pada `COVERAGE` bahwa run tersebut memuat 54 rule). Nilai support pada tabel berkisar 0,002526 sampai 0,008507 (`T4` kolom `support`).

**[INTERPRETASI]** Dominasi satu run bukan kesalahan komputasi. Karena `lift = confidence / support(consequent)`, item yang jarang muncul sebagai consequent memperoleh lift besar secara matematis, dan run dengan support terendah sekaligus ambang confidence terendah memuat paling banyak kandidat seperti itu. Konsekuensi metodologisnya: **Tabel 4 tidak merepresentasikan pola belanja umum** dan tidak boleh dipakai sebagai daftar bundling siap pakai. Peringkat lift global adalah alat eksplorasi untuk menyaring kandidat, bukan rekomendasi. Untuk interpretasi bisnis yang seimbang, panel pada Sub-bab 2.5 disediakan.

**Hal yang justru stabil pada Tabel 4 [FAKTA].** Sebaliknya dari lima baris teratas, baris 6 sampai 13 menunjukkan pola yang konsisten: delapan produk buah berbeda sebagai antecedent dengan consequent tunggal `1082185` (BANANAS), confidence 0,4307 sampai 0,5119 dan lift 3,993 sampai 4,746 (`T4`). Sebelas dari dua puluh baris Tabel 4 ber-consequent BANANAS. Pola inilah yang diangkat sebagai temuan utama pada Sub-bab 2.5, karena berasal dari mekanisme yang dapat dijelaskan dan stabil lintas support.

**[FAKTA] Baris 14 sampai 20 ber-consequent BANANAS tetapi confidence-nya di bawah 0,40.** Baris 14 sampai 20 memiliki confidence 0,3945 hingga 0,3631 (`T4`). Karena run `exp_s0p0025_c0p20_r01` memakai ambang `minConfidence = 0.20`, rule-rule tersebut sah di dalam run itu, tetapi **tidak akan lolos** pada ambang 0,40. Ini membedakan dua kelompok: delapan asosiasi buah pada baris 6 sampai 13 yang juga lolos ambang 0,40, dan tujuh asosiasi tambahan pada baris 14 sampai 20 yang hanya muncul pada ambang 0,20.

### 2.5 Panel utama - asosiasi buah terhadap BANANAS

Sub-bab ini menyajikan **temuan utama** laporan: sekumpulan association rule yang seluruhnya ber-consequent tunggal BANANAS, dengan antecedent berupa produk buah lain. Temuan ini dipilih sebagai sorotan bukan karena nilai lift-nya paling tinggi - lift 34 pada Tabel 4 jauh lebih tinggi - melainkan karena tiga alasan metodologis: (a) antecedent dan consequent-nya berbeda secara semantik sehingga lift tidak artefaktual, (b) kedelapan asosiasi unik memiliki confidence di atas 0,40 sehingga lolos ambang konservatif, dan (c) tiga di antaranya muncul dengan nilai identik di dua level support berbeda sehingga temuan bersifat stabil, bukan efek satu pengaturan parameter.

**Tabel 5. Asosiasi unik buah terhadap BANANAS.**  
*Sumber: `results/fpgrowth/_summary/fase6_panel_fruit_bananas.csv` (kolom `antecedent_readable`, `consequent_readable`, `support`, `confidence`, `lift`, `support_count`, `min_support`). Berkas ini memuat asosiasi unik (satu baris per antecedent). Rincian asal run ada di `results/fpgrowth/_summary/rare_strong_rules.csv`.*

| Antecedent (`PRODUCT_ID` - label) | Consequent | Support | Confidence | Lift | Support count (basket) | Muncul pada support |
|---|---|---:|---:|---:|---:|---|
| `901062` - APPLES GALA (BULK&BAG) | BANANAS (`1082185`) | 0,003962 | 0,5119 | 4,746 | 1.093 | 0,0025 |
| `820165` - ORANGES NAVELS ALL | BANANAS (`1082185`) | 0,002878 | 0,4901 | 4,544 | 794 | 0,0025 |
| `1023720` - PEACHES YELLOW FLESH | BANANAS (`1082185`) | 0,002526 | 0,4800 | 4,451 | 697 | 0,0025 |
| `866211` - GRAPES WHITE | BANANAS (`1082185`) | 0,005959 | 0,4520 | 4,191 | 1.644 | 0,005 **dan** 0,0025 |
| `1024306` - CANTALOUPE WHOLE | BANANAS (`1082185`) | 0,004190 | 0,4475 | 4,149 | 1.156 | 0,0025 |
| `1127831` - STRAWBERRIES | BANANAS (`1082185`) | 0,008507 | 0,4458 | 4,133 | 2.347 | 0,005 **dan** 0,0025 |
| `909714` - APPLES GRANNY SMITH (BULK&BAG) | BANANAS (`1082185`) | 0,002642 | 0,4394 | 4,074 | 729 | 0,0025 |
| `878996` - GRAPES RED | BANANAS (`1082185`) | 0,005600 | 0,4307 | 3,993 | 1.545 | 0,005 **dan** 0,0025 |

**Gambar 1. Confidence asosiasi buah terhadap BANANAS, dibandingkan dengan ambang `minConfidence = 0.40`.**  
*Sumber berkas: `results/fpgrowth/_summary/figures/fruit_to_bananas_confidence.png`, dihasilkan oleh `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` Cell 19 (grafik tampilan) dan Cell 21 (berkas tersimpan). Data: `results/fpgrowth/_summary/fase6_panel_fruit_bananas.csv` kolom `confidence` dan `lift`. Garis putus-putus merah menandai ambang 0.40.*

![Gambar 1 - Confidence asosiasi buah terhadap BANANAS](../results/fpgrowth/_summary/figures/fruit_to_bananas_confidence.png)

**Catatan pembacaan panel [FAKTA].**

1. **Delapan antecedent unik, seluruhnya buah.** Antecedent yang muncul adalah apples gala, oranges navels, peaches, grapes white, cantaloupe, strawberries, apples granny smith, dan grapes red (`PANEL` kolom `antecedent_readable`). Consequent tunggal untuk seluruh baris adalah BANANAS (`1082185`).
2. **Rentang confidence 0,4307 sampai 0,5119 dan lift 3,993 sampai 4,746** (`PANEL` kolom `confidence` dan `lift`). Seluruh delapan asosiasi berada **di atas** ambang 0,40, sehingga semuanya juga lolos pada skenario `minConfidence = 0.40`.
3. **Jumlah rule instance berbeda dari jumlah asosiasi unik.** `RARE` memuat **11 rule instance** tetapi hanya **8 asosiasi unik**, karena tiga antecedent - grapes white (`866211`), strawberries (`1127831`), dan grapes red (`878996`) - muncul baik pada support 0.005 maupun 0.0025 dengan nilai support, confidence, dan lift yang identik. Yang terduplikasi adalah barisnya, bukan temuannya. Karena itu laporan ini **tidak** menyebut "11 rule berbeda"; yang benar adalah **8 asosiasi unik**, dengan 3 di antaranya terkonfirmasi pada dua level support.
4. **Support count absolut berkisar 697 sampai 2.347 basket** (`PANEL` kolom `support_count`). Nilai terendah, 697 basket untuk peaches, hanya sedikit di atas ambang efektif 690 basket pada support 0.0025. Nilai ini tetap di atas ambang, tetapi kestabilannya lebih rendah dibanding strawberries dengan 2.347 basket.
5. **Asal run.** Asosiasi pada support 0.005 berasal dari `exp_s0p005_c0p40_r01` dan asosiasi pada support 0.0025 dari `exp_s0p0025_c0p40_r01` (`RARE` kolom `run_name`). Keduanya ber-`minConfidence = 0.40` (`RARE` kolom `min_confidence`).

**Mengapa pola ini tidak muncul pada baseline [INTERPRETASI, didukung fakta aritmetika].** Pada baseline `minSupport = 0.01`, tidak ada satu pun dari delapan asosiasi ini yang muncul. Penyebabnya **bukan** karena confidence-nya rendah - seluruhnya di atas 0,40 - melainkan karena **itemset gabungan antecedent dan consequent gagal ambang support 0.01**. Support tertinggi di antara kedelapan asosiasi adalah 0,008507 (`PANEL`, strawberries) dan terendah 0,002526 (peaches). Semua nilai ini berada di bawah 0,01, sehingga pasangan tersebut tidak pernah menjadi kandidat itemset, dan tanpa kandidat itemset tidak ada rule yang dapat dibentuk berapapun ambang confidence-nya. Dengan demikian data ini menunjukkan bahwa **`minSupport` berperan sebagai gerbang pertama**, sedangkan `minConfidence` hanya menyaring di tahap kedua. Perumusan ini konsisten dengan audit E.5 dan diperkuat oleh pembuktian pada Sub-bab 3.2.

**Interpretasi bisnis [INTERPRETASI].**

1. **BANANAS berperan sebagai "anchor fruit".** Pola yang konsisten adalah delapan jenis buah berbeda menuju satu consequent yang sama, dengan lift sekitar 4 sampai 4,7. Arah sebaliknya tidak muncul pada ambang 0,40 karena support BANANAS sendiri besar - BANANAS adalah produk dengan frekuensi tertinggi pada data ini menurut audit E.6 - sehingga `lift = confidence / support(BANANAS)` menjadi kecil ketika antecedent-nya BANANAS. Ini menjelaskan mengapa BANANAS muncul sebagai tujuan, bukan sebagai titik tolak.
2. **Kelayakan operasional.** Confidence 0,43 sampai 0,51 berarti bahwa pada basket yang memuat buah tersebut, sekitar 43% sampai 51% juga memuat BANANAS. Angka ini **korelasi co-occurrence**, bukan sebab-akibat: data tidak membuktikan bahwa membeli apel menyebabkan pembelian pisang. Pembacaan yang tepat adalah bahwa kedua jenis produk cenderung dibeli dalam kesempatan belanja yang sama.
3. **Implikasi merchandising.** Karena pola terkonsentrasi pada buah dan bukan pada pasangan kategori acak, temuan ini dapat dipertimbangkan untuk penataan display buah yang berdekatan atau promosi lintas buah. Namun rekomendasi tersebut tetap bersifat **usulan berbasis asosiasi historis**, belum diuji melalui eksperimen penjualan, dan belum divalidasi oleh pakar domain (lihat Bagian 4).
4. **Mengapa panel ini lebih layak diangkat daripada Tabel 4.** Berbeda dari lift 34 pada peringkat 1 dan 2 Tabel 4 yang berasal dari varian kemasan produk yang sama, kedelapan asosiasi ini melibatkan produk yang benar-benar berbeda. Berbeda pula dari rule baris 14 sampai 20 Tabel 4 yang confidence-nya di bawah 0,40, seluruh asosiasi panel ini lolos ambang konservatif dan tiga di antaranya terkonfirmasi pada dua level support.

---

## 3. Pembahasan

Bagian ini menjawab lima hipotesis (H1 sampai H5) dan menjelaskan empat pola yang menuntut penjelasan: sifat *rare but strong association*, `len_ge3 = 0`, nilai lift 34, serta karakteristik pengukuran waktu. Setiap hipotesis diberi status eksplisit: **terdukung** atau **tidak terdukung**, disertai bukti yang dapat dilacak.

Sebelum masuk ke hipotesis, satu catatan tentang pemisahan H5. Hipotesis kelima pada audit H.2 dirumuskan sebagai satu pernyataan gabungan. Karena sebagian di antaranya sudah dapat dipastikan dari baseline sedangkan sebagian lain memerlukan data grid, hipotesis itu **dipisah menjadi dua**: **H5a** adalah fakta terverifikasi mengenai baseline, dan **H5b** adalah hipotesis yang diuji dengan data grid. Pemisahan ini mengikuti revisi yang disetujui pada `docs/CATATAN_ANGGOTA4.md` bagian "Catatan revisi yang disetujui".

### 3.1 H1 - Menurunkan support menaikkan jumlah itemset dan waktu pemrosesan

**Hipotesis:** menurunkan `minSupport` meningkatkan jumlah frequent itemset (terutama yang berukuran ≥ 2) dan meningkatkan waktu pemrosesan.

**Status: TERDUKUNG untuk volume itemset; TERDUKUNG DENGAN KUALIFIKASI untuk waktu.**

**Bukti volume [FAKTA].** Jumlah frequent itemset naik secara monoton seiring penurunan support: 50 itemset pada support 0.010, 145 pada 0.005, dan 411 pada 0.0025 (`T1` kolom `frequent_itemsets`; run acuan `exp_s0p010_c0p40_r01`, `exp_s0p005_c0p40_r01`, `exp_s0p0025_c0p40_r01`). Monotonicity ini juga diverifikasi sebagai pemeriksaan otomatis pada notebook Cell 6 dan dilaporkan **LULUS** untuk setiap level confidence. Bukti tambahan bahwa relasi antar itemset bersarang, bukan sekadar jumlahnya bertambah, tercatat pada Catatan Fase 4: himpunan itemset pada support 0.010 merupakan subset dari support 0.005, dan support 0.005 merupakan subset dari support 0.0025 (`docs/CATATAN_ANGGOTA4.md`, verifikasi 7a).

Kenaikan tersebut, sebagaimana dicatat pada Sub-bab 2.1, seluruhnya berasal dari produk tunggal dan pasangan: `len_1` bergerak 48 → 122 → 342 dan `len_2` bergerak 2 → 23 → 69, sementara `len_ge3` tetap 0 di seluruh skenario (`T1`). Dengan demikian **rumusan "terutama yang berukuran ≥ 2" pada hipotesis tidak terkonfirmasi**; yang bertambah adalah produk tunggal dan pasangan, dan tidak ada itemset berukuran tiga atau lebih yang muncul pada rentang support yang berhasil dieksekusi. Ini adalah koreksi penting terhadap bunyi hipotesis awal.

**Bukti waktu [FAKTA].** Median wall-clock adalah 21,96 detik pada support 0.010, 24,44 detik pada 0.005, dan 34,05 detik pada 0.0025 (`TRADEOFF` kolom `wall_med`, dihitung dari `T3`). Arah pergerakan konsisten dengan hipotesis, dan sumber kenaikannya dapat diidentifikasi: tahap `labeling` dan `collect_rules` melonjak pada support 0.0025 (median 8,62 dan 5,89 detik pada 0.0025/0.40, dibandingkan 2,20 dan 1,29 detik pada 0.010/0.40 menurut `T3`), sementara waktu pemanggilan `fit()` justru relatif datar (4,12 detik pada 0.010/0.40 dan 3,72 detik pada 0.0025/0.40). Penjelasannya bersifat mekanis: bertambahnya volume hasil memperberat tahap yang harus mengekstraksi dan memberi label seluruh itemset dan rule, bukan tahap pemanggilan `fit()`.

**Kualifikasi yang wajib disertakan [FAKTA dan INTERPRETASI].** Arah kenaikan waktu **tidak boleh** dinyatakan sebagai hubungan fungsional. Buktinya ada pada data itu sendiri: skenario 0.005/0.20 memiliki median wall-clock 24,91 detik dengan rentang 23,20 sampai 33,45 detik (`T3a`), sehingga satu skenario dengan support lebih tinggi dapat memiliki satu run yang lebih lambat daripada run pada support lebih rendah. Pada n observasi 1 sampai 3 dan dengan pengaruh cold start yang belum terisolasi, hubungan support-waktu hanya dapat dinyatakan sebagai **kecenderungan naik**, bukan proporsionalitas. Pernyataan ini juga menjadi alasan mengapa Tabel 3 disajikan dengan median dan rentang, bukan satu angka.

### 3.2 H2 - `minConfidence` tidak mempengaruhi frequent itemset

**Hipotesis:** menurunkan `minConfidence` pada support yang sama tidak mengubah frequent itemset, tetapi meningkatkan jumlah association rule.

**Status: TERDUKUNG, dan dibuktikan pada tingkat isi, bukan hanya pada tingkat jumlah.**

**Bukti [FAKTA].** Dua lapis bukti tersedia, dan keduanya diperlukan karena kesamaan jumlah saja tidak membuktikan kesamaan isi.

Lapis pertama adalah kesamaan jumlah. Pada support 0.010, kelima level confidence (0.50, 0.40, 0.30, 0.20, 0.10) seluruhnya menghasilkan 50 itemset dengan breakdown 48/2/0 yang identik (`T1`); pada support 0.005 kedua level confidence menghasilkan 145 itemset dengan breakdown 122/23/0; pada support 0.0025 keduanya menghasilkan 411 itemset dengan breakdown 342/69/0. Sementara itu jumlah rule justru berubah: pada support 0.010 menjadi 0, 0, 0, 2, dan 4 (`T2` kolom `association_rules`); pada 0.005 menjadi 3 dan 22; pada 0.0025 menjadi 8 dan 54.

Lapis kedua adalah kesamaan isi melalui sidik jari kriptografis. Berkas `HASH` (`results/fpgrowth/_summary/fase6_itemset_hash_per_support.csv`) mencatat untuk setiap level support jumlah hash unik lintas confidence, dan hasilnya **selalu satu**:

| `minSupport` | Jumlah level confidence | `n_unique_hash` | `identical` | Level confidence yang diuji |
|---:|---:|---:|---|---|
| 0.01 | 5 | 1 | True | 0.5, 0.4, 0.3, 0.2, 0.1 |
| 0.005 | 2 | 1 | True | 0.4, 0.2 |
| 0.0025 | 2 | 1 | True | 0.4, 0.2 |

*Sumber: `HASH` kolom `min_support`, `n_conf_level`, `n_unique_hash`, `identical`, `conf_levels`. Nilai `sha256_setrows` per support tercatat pada berkas yang sama. Hash dihitung setelah baris diurutkan (set-of-rows), sehingga urutan baris yang berbeda antar run tidak dianggap perbedaan isi.*

**Mengapa hash set-of-rows dipakai [FAKTA].** Hash mentah (byte demi byte) antar run pada support 0.005 dan 0.0025 tidak identik karena urutan baris berbeda. Penyebabnya adalah tie pada pengurutan `orderBy(freq DESC)` sebelum penulisan: Spark tidak menjamin urutan deterministik untuk nilai `freq` yang sama, dan pada support lebih rendah jumlah tie meningkat. Setelah urutan baris dinormalisasi, hash seluruh run pada support yang sama menjadi identik. Ini konsisten dengan audit B.8 dan bukan pelanggaran integritas. Untuk support 0.010, hash mentah pun identik dengan hash baseline, yaitu `85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB` sebagaimana tercatat pada Catatan Fase 1.

**Kekuatan bukti yang tidak seragam [INTERPRETASI].** Pembuktian terkuat ada pada support 0.010 karena diuji pada lima level confidence. Pada support 0.005 dan 0.0025 bukti hanya mencakup dua level. Kesimpulan H2 tetap berlaku untuk level yang tersedia, tetapi klaim bahwa sifat ini berlaku umum pada seluruh rentang confidence tidak dapat diperluas melebihi data yang ada. Batasan cakupan grid ini dinyatakan kembali pada Bagian 4.

**Implikasi metodologis [INTERPRETASI].** Hasil ini sesuai dengan arsitektur dua tahap FP-Growth: tahap pertama menambang frequent itemset dengan `minSupport` sebagai satu-satunya penyaring, tahap kedua membentuk rule dari itemset tersebut dengan `minConfidence` sebagai penyaring. Konsekuensi praktisnya penting untuk perencanaan eksperimen lanjutan: mengubah `minConfidence` adalah cara yang murah untuk mengatur volume rule tanpa menambah beban penambangan itemset, sedangkan menurunkan `minSupport` selalu menambah beban di kedua tahap. Inilah dasar pilihan titik operasi pada Sub-bab 3.8.

### 3.3 H3 - Trade-off antara cakupan dan kekuatan asosiasi

**Hipotesis:** rule dengan lift tinggi cenderung memiliki support lebih rendah.

**Status: TERDUKUNG, dengan catatan bahwa bukti terkuatnya berasal dari nilai lift maksimum yang sebagian bersifat artefaktual.**

**Bukti [FAKTA].** Tabel `TRADEOFF` (`results/fpgrowth/_summary/fase6_tradeoff.csv`) merangkum hubungan ini per level support:

| `minSupport` | Itemset maks | Rule maks | lift maks | lift median | Wall-clock median (s) |
|---:|---:|---:|---:|---:|---:|
| 0.0025 | 411 | 54 | 34,049 | 3,477 | 34,05 |
| 0.005 | 145 | 22 | 15,387 | 3,741 | 24,44 |
| 0.010 | 50 | 4 | 2,215 | 2,213 | 21,96 |

*Sumber: `TRADEOFF` kolom `min_support`, `itemsets_max`, `rules_max`, `lift_max`, `lift_med`, `wall_med`.*

Pola pada kolom `lift_max` jelas searah dengan hipotesis: 2,215 pada support tertinggi, 15,387 pada 0.005, dan 34,049 pada 0.0025. Jumlah rule meningkat seiring penurunan support (4 → 22 → 54) dan begitu pula waktu.

**Peringatan penting atas bukti ini [FAKTA dan INTERPRETASI].** Kenaikan `lift_max` dari 2,215 ke 34,049 **tidak** boleh dibaca sebagai bukti bahwa pola pada support rendah "lebih kuat secara bisnis". Sebagaimana dijelaskan pada Sub-bab 2.4, nilai 34,049 berasal dari pasangan varian kemasan produk yang sama (`8090537` dan `8090521`, keduanya `SOFT DRINKS 12/18&15PK CAN CAR`), sedangkan nilai 15,387 pada support 0.005 berasal dari pasangan buns (`826249` dan `1098066`) yang juga memiliki label sangat berdekatan. Keduanya adalah kasus di mana antecedent dan consequent sulit dibedakan secara semantik. Lift maksimum karena itu mengukur sebagian besar **kedekatan katalog**, bukan kekuatan asosiasi antar-kategori.

Sebaliknya, kolom `lift_med` **tidak** mengikuti pola yang sama: nilai median tertinggi justru 3,741 pada support 0.005, lebih tinggi daripada 3,477 pada support 0.0025 dan jauh di atas 2,213 pada support 0.010. Ini menunjukkan bahwa ketika lift maksimum yang artefaktual dikeluarkan dari pertimbangan, hubungan "support lebih rendah, asosiasi lebih kuat" tidak lagi monoton. Dengan kata lain, H3 terdukung pada tingkat **nilai ekstrem**, tetapi tidak terdukung pada tingkat **nilai tipikal**.

**Bukti pendukung dari sisi kestabilan [FAKTA].** Argumen yang lebih meyakinkan untuk trade-off cakupan-kekuatan datang dari ukuran sampel pendukung. Pada panel buah di Sub-bab 2.5, asosiasi dengan support count terkecil adalah peaches dengan 697 basket, sedangkan yang terbesar adalah strawberries dengan 2.347 basket (`PANEL` kolom `support_count`). Semakin rendah support yang dipakai, semakin banyak asosiasi dengan support count kecil yang masuk, dan semakin besar kemungkinan asosiasi tersebut sensitif terhadap perubahan data. Batas efektif 690 basket pada support 0.0025 berarti sebuah asosiasi dapat lolos ambang dengan hanya beberapa basket di atas batas.

**Simpulan H3 [INTERPRETASI].** Trade-off cakupan dan kekuatan adalah fenomena nyata pada data ini, tetapi tidak dapat disajikan sebagai kurva mulus. Peningkatan cakupan seiring penurunan support bersifat monoton dan kuat; peningkatan kekuatan bersifat tidak monoton ketika diukur dengan median, dan bersifat monoton hanya ketika diukur dengan nilai maksimum yang sebagian merupakan artefak katalog. Untuk keperluan pemilihan parameter, ukuran sampel pendukung (support count absolut) lebih layak dijadikan kriteria daripada nilai lift semata.


### 3.4 H4 - Titik infleksi support dan batas bawah lingkungan

**Hipotesis:** penurunan support di bawah titik tertentu menghasilkan pertumbuhan pola yang tidak proporsional, sehingga ada titik di mana manfaat tambahan tidak sebanding dengan biayanya.

**Status: TERDUKUNG SEBAGAI BATAS LINGKUNGAN; TIDAK DAPAT DITETAPKAN SEBAGAI TITIK INFLEKSI ALGORITMIK.**

**Fakta kegagalan [FAKTA].** Run `exp_s0p001_c0p20_r01` pada `minSupport = 0.001` berstatus **`failed`** dengan `exit_code = 52` dan `wall_clock_seconds = 70,153` (`RUNS`). Penyebabnya terdokumentasi pada Catatan Fase 3 sebagai `java.lang.OutOfMemoryError: Java heap space` pada stage 24, tepatnya di dalam `ExternalAppendOnlyMap.insertAll()` yang memanggil `SizeEstimator.estimate()`, pada fase labeling. `summary.json` tidak terbentuk, sehingga tidak ada count itemset, count rule, maupun waktu internal yang dapat dilaporkan untuk run ini. Diagnostik lengkapnya tersimpan pada `stderr_tail` di `_meta.json` run tersebut.

Konteks kapasitas [FAKTA]: pada support 0.001, ambang absolut hanya 276 basket (N = 275.889 x 0.001, audit C.7). Dengan ambang sebesar itu, volume itemset melampaui kapasitas heap. Menurut Catatan Fase 3, `MemoryStore capacity` tercatat 434,4 MiB. Ini memperlihatkan bahwa faktor pembatas bukan lagi waktu, melainkan memori.

**Keputusan yang diambil [FAKTA].** Berdasarkan kegagalan tersebut, batas bawah support untuk eksperimen ini ditetapkan **0.0025**, dan skenario `0.001 / 0.40` yang ada di manifest **sengaja tidak dijalankan** (Catatan Fase 4). Kotak support terendah yang berhasil diselesaikan adalah 0.0025 dengan 411 itemset dan 54 rule maksimum (`T1`), berstatus `success` pada keenam run-nya.

**Mengapa ini bukan titik infleksi algoritmik [INTERPRETASI].** Penting untuk membedakan dua hal. Yang **terbukti** adalah bahwa pada lingkungan ini - container dengan RAM 6.059.933.696 byte (`ENV`: `container_ram_bytes`), Spark `local[*]`, heap default, dataset 275.889 basket - support 0.001 tidak dapat diselesaikan. Yang **tidak terbukti** adalah bahwa 0.001 merupakan ambang batas inheren dari data atau dari algoritma FP-Growth. Dengan alokasi memori lebih besar, partisi berbeda, atau eksekusi terdistribusi, 0.001 bahkan lebih rendah dapat saja berhasil. Karena itu laporan ini menyebut 0.0025 sebagai **batas bawah lingkungan**, bukan batas bawah absolut, dan tidak menyimpulkan bahwa pola tiga produk tidak ada.

**Catatan tentang besaran lonjakan waktu [FAKTA].** Klaim bahwa wall-clock melonjak berkali-kali lipat dari support 0.010 ke 0.0025 perlu dinyatakan dengan hati-hati. Nilai yang tersedia: median wall-clock 21,96 detik pada support 0.010 dan 34,05 detik pada 0.0025 (`TRADEOFF` kolom `wall_med`), yaitu sekitar 1,55 kali. Sementara itu waktu pemanggilan `fit()` justru **turun** dari 4,12 detik (0.010/0.40) ke 3,72 detik (0.0025/0.40) menurut `T3`, sedangkan tahap `labeling` naik dari 2,20 ke 8,62 detik dan `collect_rules` dari 1,29 ke 5,89 detik. Jadi pertumbuhan beban terpusat pada tahap pasca-`fit()`, bukan pada pemanggilan `fit()` itu sendiri. Menyebut "waktu FP-Growth melonjak 6 kali" akan mengabaikan distribusi beban ini sekaligus mencampur dua sumber clock yang berbeda.

### 3.5 H5a - Fakta terverifikasi mengenai baseline

**Pernyataan:** baseline `0.01 / 0.40` menghasilkan 0 association rule, dan ini adalah hasil yang sah, bukan kegagalan.

**Status: FAKTA TERVERIFIKASI. Bukan hipotesis.**

**Bukti [FAKTA].** Baseline menghasilkan 50 frequent itemset dan **0** association rule (`T1` baris `exp_repro_s0p010_c0p40_r01`, kolom `association_rules`). Hasil yang sama muncul pada seluruh run dengan `minConfidence >= 0.30` pada support 0.010: `exp_s0p010_c0p50_r01` dan `exp_s0p010_c0p30_r01` juga menghasilkan 0 rule (`T1`, `T2`).

**Penjelasan aritmetika [FAKTA].** Pada support 0.010 hanya ada dua pasangan frequent itemset yang lolos ambang, yaitu dua kombinasi susu dan BANANAS dengan support 0,012476 dan 0,010827 (audit E.6). Setelah rule dibentuk, confidence kedua rule tersebut sekitar **0,2389** dan **0,2384**, keduanya **di bawah** ambang 0,40. Verifikasi aritmetika pada audit E.6 menunjukkan perhitungan yang persis cocok: `3.442 / 14.405 = 0,23894...` untuk rule pertama. Karena tidak ada kandidat rule lain, dan kedua kandidat gagal ambang confidence, keluaran 0 rule adalah hasil yang benar secara matematis.

Nilai confidence sekitar 0,2389 juga dapat dibaca dari arah sebaliknya: pada run `exp_repro_s0p010_c0p20_r01` yang memakai ambang 0.20, kedua rule tersebut muncul dengan confidence median 0,2387 (`T2` kolom `confidence_median`). Angka ini konsisten dengan nilai yang sama, hanya disaring oleh ambang yang berbeda.

**Implikasi [INTERPRETASI].** Temuan ini penting karena menutup kemungkinan salah tafsir bahwa implementasi gagal. Baseline **bukan** bug, bukan konfigurasi rusak, dan bukan bukti bahwa data tidak memiliki asosiasi. Baseline adalah konfigurasi yang **secara sengaja ketat** dan hasilnya konsisten dengan definisi metrik. Argumen ini juga menjelaskan mengapa H5b perlu dirumuskan sebagai hipotesis terpisah: pertanyaannya bukan "apakah 0 rule itu benar", melainkan "apakah ambang 0.40 meninggalkan asosiasi bermakna yang tidak terdeteksi".

### 3.6 H5b - Apakah baseline 0.01/0.40 terlalu konservatif

**Hipotesis:** baseline `0.01 / 0.40` terlalu konservatif; menurunkan ambang akan mengungkap asosiasi bermakna yang tidak terdeteksi.

**Status: TERDUKUNG.**

**Bukti [FAKTA].** Data grid membandingkan skenario dengan `minConfidence = 0.40` yang sama pada tiga level support:

| `minSupport` | `minConfidence` | Rule dihasilkan | Rule dengan confidence > 0.40 | lift min | lift maks | `run_name` |
|---:|---:|---:|---:|---:|---:|---|
| 0.010 | 0.40 | **0** | 0 | - | - | `exp_repro_s0p010_c0p40_r01` |
| 0.005 | 0.40 | **3** | **3** | 3,9934 | 4,1909 | `exp_s0p005_c0p40_r01` |
| 0.0025 | 0.40 | **8** | **8** | 3,9934 | 4,7464 | `exp_s0p0025_c0p40_r01` |

*Sumber: `T2` baris `exp_repro_s0p010_c0p40_r01`, `exp_s0p005_c0p40_r01`, `exp_s0p0025_c0p40_r01` (kolom `association_rules`, `lift_min`, `lift_max`). Jumlah rule dengan confidence > 0.40 sama dengan jumlah rule karena seluruh rule pada kedua skenario 0.40 memiliki confidence di atas ambang tersebut, terbukti dari `confidence_median` 0,4458 dan 0,4498 pada `T2`.*

Dengan **ambang confidence yang tidak diubah** (tetap 0.40), menurunkan support menghasilkan 3 rule pada 0.005 dan 8 rule pada 0.0025, dari sebelumnya 0 rule. Seluruh rule tersebut memiliki lift antara 3,9934 dan 4,7464, yaitu jauh di atas lift 2 yang dirujuk pada rumusan H5 asli dan jauh di atas lift 2,215 yang dicapai baseline pada ambang confidence 0.20. Ketiga run memiliki tiga repetisi pada skenario 0.005/0.40 (`exp_s0p005_c0p40_r01` sampai `_r03`) yang seluruhnya menghasilkan 3 rule dengan nilai identik, sehingga hasilnya bukan kejadian tunggal.

**Mengapa ini bukan sekadar "menurunkan ambang sampai noise muncul" [INTERPRETASI].** Tiga argumen didukung data. Pertama, ambang confidence **tidak** diturunkan; yang diubah hanya support, sehingga rule yang muncul tetap memenuhi standar confidence baseline. Kedua, seluruh delapan asosiasi tersebut ber-consequent tunggal BANANAS dengan antecedent buah berbeda (Sub-bab 2.5), yaitu pola yang koheren secara semantik dan bukan kumpulan pasangan acak. Ketiga, tiga di antaranya muncul dengan nilai identik pada dua level support berbeda (`PANEL` kolom `min_support`), yang menunjukkan stabilitas terhadap perubahan parameter.

**Batas kesimpulan [INTERPRETASI].** Pernyataan yang dapat dibuat adalah bahwa **baseline pada support 0.010 saja yang konservatif**, bukan bahwa **ambang 0.40 konservatif**. Pada ambang confidence 0.40 dan support 0.005 atau 0.0025, ternyata terdapat asosiasi kuat yang tidak terlihat pada support 0.010. Sebaliknya, ambang confidence 0.40 pada support 0.010 memang tidak menyisakan rule apa pun, dan itu adalah hasil yang sah (H5a). Dengan demikian kalimat yang tepat adalah: **batas yang membatasi pada baseline adalah `minSupport`, bukan `minConfidence`.** Rumusan H5 pada audit H.2 yang menyebut "confidence 0,2 sudah cukup untuk rule lift > 2" juga terdukung, tetapi kurang tajam: data menunjukkan bahwa yang perlu diubah justru support, karena dengan confidence tetap 0.40 pun asosiasi bermakna sudah muncul.

### 3.7 Penjelasan atas empat pola yang menuntut klarifikasi

#### 3.7.1 Rare but strong associations - bukan confidence tersembunyi, melainkan itemset support di bawah 0.01

**[FAKTA]** Pada support 0.005 dan 0.0025 dengan confidence 0.40 dihasilkan 3 dan 8 rule (`T2`). Seluruhnya memiliki confidence di atas 0,40 dan lift 3,9934 sampai 4,7464. Pada support 0.010 dengan ambang confidence yang sama, tidak ada rule sama sekali.

**[INTERPRETASI]** Istilah "rare but strong" pada laporan ini merujuk pada asosiasi yang **jarang** (support rendah) tetapi **kuat** (confidence dan lift tinggi). Mekanismenya bukan bahwa confidence-nya tersembunyi. Confidence asosiasi tersebut dapat dihitung dari data kapan saja; yang menghalangi kemunculannya adalah **itemset gabungan antecedent dan consequent gagal ambang support 0.01**. Karena itemset tidak lolos, pasangan tersebut tidak pernah masuk ke tahap pembentukan rule, sehingga berapapun ambang confidence-nya, rule tidak akan terbentuk. Support tertinggi di antara kedelapan asosiasi adalah 0,008507; seluruhnya di bawah 0,01.

Kesimpulan mekanismenya: **`minSupport` adalah gerbang pertama, `minConfidence` adalah gerbang kedua.** Sebuah asosiasi dengan confidence 0,51 tetap tidak akan pernah muncul bila itemset-nya gagal support. Ini menjelaskan mengapa pada praktik association rule mining, penurunan support sering mengungkap pola yang tidak dapat diungkap dengan penurunan confidence.

#### 3.7.2 `len_ge3 = 0` - pairwise dominance

**[FAKTA]** Tidak ada itemset berisi tiga produk atau lebih pada seluruh 23 run sukses, termasuk pada support 0.0025 yang ambang absolutnya 690 basket (`T1` kolom `len_ge3`). Kenaikan volume seiring penurunan support sepenuhnya berasal dari `len_1` dan `len_2`.

**[INTERPRETASI]** Tiga faktor yang menjelaskan pola ini, dan penting untuk menyatakan bahwa ketiganya adalah penjelasan yang masuk akal, bukan hasil pengujian terisolasi:

1. **Struktur keranjang yang didominasi ukuran kecil.** 21,88% basket hanya berisi satu item (60.370 dari 275.889), dan median item per basket adalah 5 (audit C.4). Dengan sebagian besar keranjang berukuran kecil, co-occurrence tiga arah secara struktural lebih jarang daripada co-occurrence dua arah.
2. **Granularitas `PRODUCT_ID`.** Dengan 92.015 produk unik, keranjang yang sama tersebar ke banyak SKU berbeda. Tiga produk yang secara bisnis "satu kelompok" mungkin tersebar menjadi beberapa SKU, sehingga tidak pernah muncul bersama sebagai satu itemset.
3. **Batas eksplorasi.** Support di bawah 0.0025 tidak dapat dieksekusi (Sub-bab 3.4), sehingga tidak diketahui apakah itemset tiga produk akan muncul pada ambang yang lebih rendah.

Konsistensi internal dari penjelasan ini dapat diperiksa: bila pairwise dominance disebabkan oleh keranjang kecil, maka jumlah pasangan yang lolos ambang seharusnya tumbuh jauh lebih cepat daripada jumlah triplet. Data mendukung hal ini - dari support 0.010 ke 0.0025, `len_2` naik dari 2 menjadi 69 (sekitar 34,5 kali) sementara `len_ge3` tetap 0.

#### 3.7.3 Lift 34 - substitusi varian kemasan, bukan cross-sell

**[FAKTA]** Rule dengan lift tertinggi (34,049) melibatkan `PRODUCT_ID` `8090537` dan `8090521`, keduanya berlabel `SOFT DRINKS 12/18&15PK CAN CAR` (`T4` baris 1 dan 2). Rule kedua arah memiliki lift identik karena merupakan pasangan yang sama.

**[INTERPRETASI]** Interpretasi yang tepat adalah **substitusi atau kedekatan katalog**: dua SKU dengan deskripsi yang hampir tidak dapat dibedakan cenderung muncul dalam transaksi yang sama. Ini berbeda secara kualitatif dari asosiasi antar-kategori seperti buah terhadap BANANAS. Nilai lift tinggi di sini mencerminkan kedekatan label produk, bukan perilaku pelanggan yang melengkapi dua kebutuhan berbeda. Keterbatasan ini bersumber dari cara label produk dibangun (sub-komodi, bukan produk unik - audit B.5) dan tetap ada meskipun perhitungan lift-nya benar secara matematis.

Konsekuensi metodologisnya tegas: **peringkat lift global tidak dapat dijadikan dasar rekomendasi bundling.** Untuk keperluan itu, kandidat harus disaring lebih dulu dengan memeriksa apakah antecedent dan consequent berasal dari kelompok produk yang berbeda secara semantik.

#### 3.7.4 Karakteristik pengukuran waktu - perbedaan cold start dan clock non-monotonic

**[FAKTA]** Terdapat dua anomali pengukuran yang keduanya telah diidentifikasi dan dipertahankan sebagai bukti:

1. **Clock non-monotonic.** Nilai `write_hdfs` mencapai **-0,064 detik** pada run `exp_s0p0025_c0p20_r01` (Catatan Fase 3; `T3` kolom `write_hdfs_min_seconds` bernilai -0,06). Penyebabnya adalah penggunaan `time.time()` pada `scripts/fpgrowth_analysis.py`, yang dapat mundur bila terjadi koreksi waktu sistem. Nilai negatif bukan tanda kegagalan karena run berstatus `success` dengan `exit_code = 0`.
2. **Cold start dan urutan eksekusi.** Pada skenario 0.005/0.20, tiga run dengan parameter identik menghasilkan wall-clock 33,449 detik (`exp_s0p005_c0p20_r01`), 23,197 detik (`_r02`), dan 24,913 detik (`_r03`) menurut `RUNS` kolom `wall_clock_seconds`. Run pertama adalah pilot P1 pada Fase 3 yang berjalan paling awal dalam sesinya.

**[INTERPRETASI]** Perbedaan sekitar 9 sampai 10 detik pada kasus kedua lebih besar daripada perbedaan median antar level support, sehingga efek urutan eksekusi tidak dapat diabaikan. Konsekuensi praktisnya: **perbandingan runtime antar skenario harus didasarkan pada median dari beberapa repetisi dan harus menyebutkan jumlah observasinya.** Itulah alasan Tabel 3 memuat kolom `n run`, `n_internal`, dan `n_wall` secara eksplisit, dan alasan dua skenario support 0.010 hanya memiliki 2 observasi wall-clock. Untuk perbandingan yang lebih bersih, waktu internal `labeling` dan `collect_rules` dari `summary.json` lebih informatif mengenai lokasi beban, karena tidak mencakup startup JVM, dengan catatan anomali clock di atas.

### 3.8 Interpretasi bisnis dan pilihan titik operasi berdasarkan kriteria

**[INTERPRETASI]** Sub-bab ini merangkum implikasi praktis. Seluruh pernyataan di sini bersifat interpretatif dan bergantung pada keterbatasan pada Bagian 4.

**Temuan yang paling layak ditindaklanjuti: asosiasi buah terhadap BANANAS.** Delapan asosiasi unik dengan confidence 0,43 sampai 0,51, lift 3,99 sampai 4,75, dan support count 697 sampai 2.347 basket (`PANEL`). Pola ini koheren secara semantik (semuanya buah menuju satu buah), stabil terhadap perubahan support (tiga asosiasi muncul identik pada dua level support), dan lolos ambang confidence konservatif 0,40. Untuk keperluan *cross-merchandising*, pola ini lebih dapat dipertanggungjawabkan daripada peringkat lift global, dengan catatan bahwa ini adalah usulan berbasis asosiasi historis dan bukan hasil uji intervensi penjualan.

**Pilihan titik operasi berdasarkan kriteria.** Tidak ada satu konfigurasi "optimal" universal; pilihan bergantung pada kriteria yang didefinisikan. Kriteria yang umum dalam praktik adalah: (a) recall maksimum untuk eksplorasi, (b) ambang minimum confidence untuk jaminan kualitas asosiasi, dan (c) pertimbangan waktu eksekusi. Tiga skenario di bawah menyajikan data konkret yang memungkinkan pembaca memilih sesuai prioritas masing-masing.

| Kriteria | `minSupport` | `minConfidence` | Rule | lift median | wall-clock median (s) | Catatan |
|---|---:|---:|---:|---:|---:|---|
| Recall maksimum | 0.0025 | 0.20 | **54** (`T2`) | 2,7836 (`T2`) | 36,36 (`T3`) | Terbanyak pada grid. Ambang 0.20 memuat rule dengan confidence 0,2954 sampai 0,3945; wajib disaring manual untuk membuang varian SKU yang kedekatannya artefaktual (Sub-bab 3.7.3). |
| Bisnis terarah (conf ≥ 0,40) | 0.0025 | 0.40 | **8** (`T2`) | 4,1701 (`T2`) | 31,75 (`T3`) | Seluruh 8 rule lolos ambang 0,40; support count 697 sampai 2.347 basket (`PANEL`). Lift 3,99 sampai 4,75. Volume kecil sehingga seluruh rule dapat direview manual. Tiga asosiasi terkonfirmasi identik pada support 0.005 dan 0.0025. |
| Reproduksi baseline | 0.010 | 0.40 | **0** (`T1`) | — | 18,74 (`T3`) | 0 rule secara aritmetika sah (Sub-bab 3.5). Titik acuan, bukan konfigurasi untuk analisis bisnis. |

Catatan: wall-clock adalah median dari 3 run pada single-node `local[*]`, bukan waktu absolut (K1). Perbandingan antar baris hanya berarti pada mesin ini.

**Hal yang tidak direkomendasikan.** Menggunakan `lift_max` global sebagai kriteria pemilihan parameter, karena nilai maksimum pada support 0.0025 berasal dari varian kemasan produk yang sama (Sub-bab 3.7.3). Menggunakan `minSupport = 0.001`, karena gagal dengan OOM pada lingkungan ini (Sub-bab 3.4).

---

## 4. Keterbatasan

Keterbatasan disusun berdasarkan tingkat dampaknya terhadap kesimpulan, dari yang paling membatasi kemampuan generalisasi hingga yang bersifat teknis-operasional.

### 4.1 Keterbatasan lingkungan dan generalisasi

**K1 - Single-node Docker dengan `local[*]`, bukan cluster Spark.** Komputasi berjalan pada satu container Spark dengan master `local[*]` (`ENV`: `spark_master`), RAM container 6.059.933.696 byte (`ENV`: `container_ram_bytes`), dan 12 CPU logis (`ENV`: `container_cpu_count`). HDFS dipakai sebagai media penyimpanan, tetapi tidak ada distribusi komputasi ke beberapa worker. **Konsekuensi:** seluruh angka waktu pada Bagian 2 dan 3 - baik wall-clock maupun waktu per tahap - hanya berlaku sebagai perbandingan relatif pada mesin ini. Angka tersebut **tidak dapat digeneralisasi** ke kluster Spark, tidak dapat dijadikan dasar perkiraan biaya operasional, dan tidak boleh dikutip sebagai benchmark. Klaim performa semacam "algoritma berjalan dalam 22 detik" tanpa menyebut konteks single-node akan menyesatkan.

**K2 - Batas bawah support bersifat lingkungan, bukan absolut.** Support 0.001 gagal dengan `java.lang.OutOfMemoryError` (`RUNS` baris `exp_s0p001_c0p20_r01`, `exit_code = 52`). Karena itu **tidak diketahui** apakah itemset tiga produk akan muncul pada support 0.001 atau lebih rendah. Kesimpulan `len_ge3 = 0` (Sub-bab 3.7.2) hanya berlaku untuk rentang support 0.010 sampai 0.0025. Laporan ini **tidak** menyimpulkan bahwa pola tiga produk tidak ada di data.

**K3 - Cakupan grid confidence tidak seragam.** Grid confidence lebar (0.50 sampai 0.10) hanya tersedia pada support 0.010. Support 0.005 dan 0.0025 hanya memiliki dua level confidence (0.40 dan 0.20), sebagaimana terlihat pada `T1` dan `T2`. **Konsekuensi:** kesimpulan mengenai pengaruh confidence pada support rendah (Sub-bab 3.2) hanya diuji pada dua level, sehingga lebih lemah dibanding kesimpulan pada support 0.010 yang diuji pada lima level.

### 4.2 Keterbatasan statistik dan desain

**K4 - Panel 2.500 rumah tangga, basket tidak independen secara statistik.** Dataset adalah panel pembelian 2.500 rumah tangga sepanjang 711 hari, sehingga basket dari rumah tangga yang sama saling terkait dan pembelian cenderung berulang untuk produk yang sama. **Konsekuensi:** asumsi independensi yang mendasari interpretasi lift tidak sepenuhnya terpenuhi. Nilai lift harus dibaca sebagai statistik deskriptif sampel, bukan estimasi parameter populasi. Tidak ada uji signifikansi, interval kepercayaan, atau koreksi multiple comparison pada laporan ini.

**K5 - Tidak ada validasi bisnis atau ground truth.** Tidak ada label kebenaran tentang pasangan produk mana yang "seharusnya" berasosiasi. **Konsekuensi:** support, confidence, dan lift sepenuhnya merupakan statistik deskriptif. Kesimpulan pada Sub-bab 3.8 adalah usulan berbasis pola historis, bukan rekomendasi yang telah tervalidasi. Validasi memerlukan konfirmasi pakar domain atau eksperimen intervensi penjualan.

**K6 - Kelompok repetisi sangat kecil.** Sebagian besar skenario hanya memiliki 1 observasi; hanya empat skenario memiliki 3 dan satu skenario memiliki 2 (`T3` kolom `n run`). **Konsekuensi:** variabilitas pengukuran waktu tidak dapat diestimasi dengan baik. Inilah alasan statistik waktu disajikan sebagai median dengan rentang, dan alasan perbedaan waktu antar skenario tidak boleh ditafsirkan sebagai efek parameter yang bersih.

**K7 - Tidak ada pemisahan train/test.** Ini adalah pilihan desain yang tepat untuk association rule mining yang bersifat deskriptif dan unsupervised (Sub-bab 1.3), tetapi perlu dinyatakan sebagai keterbatasan: model tidak diuji pada data yang belum pernah dilihat, sehingga tidak ada klaim generalisasi ke periode waktu atau populasi pelanggan lain.

### 4.3 Keterbatasan representasi data

**K8 - Item dimodelkan sebagai `PRODUCT_ID`, bukan kategori.** Dengan 92.015 produk unik, pola pada tingkat SKU dapat "terpecah" dibanding pola pada tingkat kategori. **Konsekuensi:** pola seperti "buah dibeli bersama buah" mungkin jauh lebih kuat pada tingkat kategori, tetapi tidak dapat diamati pada desain ini. Selain itu, 8 `PRODUCT_ID` berbeda memiliki label sub-komodi identik `FLUID MILK WHITE ONLY`, dan 3 memiliki label `MAINSTREAM WHITE BREAD` (audit B.5). **Konsekuensi praktis:** analisis kuantitatif harus memakai `PRODUCT_ID`, bukan label; label hanya untuk keterbacaan.

**K9 - `items_ids` dan `items_readable` tidak sejajar posisi.** `items_ids` mempertahankan urutan array asli, sedangkan `items_readable` diurutkan secara leksikografis oleh `sort_array` (audit B.6). **Konsekuensi:** penggabungan secara posisional akan menghasilkan interpretasi yang salah. Pada laporan ini seluruh label direkonstruksi melalui pemetaan `PRODUCT_ID` ke label, bukan melalui asumsi urutan.

**K10 - 21,88% basket berisi satu item.** 60.370 dari 275.889 basket hanya berisi satu produk sehingga tidak dapat membentuk rule, tetapi tetap masuk sebagai penyebut support (Sub-bab 1.1). **Konsekuensi:** nilai support tertekan turun oleh basket yang secara struktural tidak dapat berkontribusi pada pola. Perbandingan dengan studi lain yang memakai `min_items >= 2` tidak dapat dilakukan secara langsung; skenario `min_items = 2` dilaporkan terpisah karena N berubah menjadi 215.519.

**K11 - Consequent association rule selalu satu item.** Batasan Spark MLlib `AssociationRules.scala` (audit E.4). **Konsekuensi:** bentuk `{A} -> {B, C}` tidak dapat diekspresikan, sehingga jumlah rule pada laporan ini **tidak dapat dibandingkan langsung** dengan penelitian yang memakai algoritma yang mendukung consequent multi-item. Ini membatasi kemampuan menyatakan pola seperti "membeli satu buah mendorong pembelian dua jenis buah lain".

### 4.4 Keterbatasan pengukuran waktu

**K12 - Clock internal non-monotonic.** `scripts/fpgrowth_analysis.py` mengukur durasi dengan `time.time()`. Bukti konkretnya: `write_hdfs` bernilai **-0,064 detik** pada `exp_s0p0025_c0p20_r01` (Catatan Fase 3; `T3` kolom `write_hdfs_min_seconds`). **Konsekuensi:** nilai per tahap internal tidak dapat dipakai untuk menghitung selisih sub-detik, dan nilai negatif bukan indikator kegagalan. Perbandingan runtime antar skenario dalam laporan ini memakai `wall_clock_s` dari `_meta.json` yang diukur dengan `time.monotonic()`.

**K13 - Dua skenario kekurangan observasi wall-clock.** Skenario 0.010/0.40 dan 0.010/0.20 memiliki 3 run sukses tetapi hanya 2 observasi wall-clock, karena `exp_repro_s0p010_c0p40_r01` dan `exp_repro_s0p010_c0p20_r01` dijalankan pada Fase 1 sebelum runner eksperimen ada sehingga tidak memiliki `_meta.json` (`T3` kolom `n_wall_clock`; `RUNS` kolom `source` = `fase1_pre_runner`). **Konsekuensi:** statistik wall-clock pada dua skenario tersebut kurang kokoh dibanding skenario lain.

**K14 - Cold start belum terisolasi.** Run pertama pada setiap sesi menanggung JVM warm-up dan kondisi cache yang belum terbentuk. Bukti indikatif: skenario 0.005/0.20 memiliki tiga run dengan parameter identik tetapi wall-clock 33,449 detik, 23,197 detik, dan 24,913 detik (`RUNS`). **Konsekuensi:** perbedaan antar skenario sebagian mencerminkan urutan eksekusi. Penulis tidak melakukan pengukuran terpisah untuk mengisolasi komponen ini.

### 4.5 Keterbatasan interpretasi hasil

**K15 - Lift 34 pada top-1 dan top-2 bersifat interpretatif.** Pasangan `8090537` dan `8090521` sama-sama berlabel `SOFT DRINKS 12/18&15PK CAN CAR` (`T4`), sehingga nilai lift tinggi lebih mencerminkan kedekatan katalog daripada cross-sell antar-kategori. Angka ini **tidak boleh** dijadikan headline bisnis atau dasar rekomendasi bundling.

**K16 - Peringkat top-20 bias ke support rendah.** Seluruh 20 baris `T4` berasal dari satu run, `exp_s0p0025_c0p20_r01`, karena lift sensitif terhadap support consequent. **Konsekuensi:** peringkat lift global adalah alat eksplorasi, bukan representasi pola belanja umum.

**K17 - Jumlah rule instance berbeda dari jumlah asosiasi unik.** `RARE` memuat 11 rule instance tetapi hanya 8 asosiasi unik, karena tiga antecedent muncul pada dua level support dengan nilai identik. **Konsekuensi:** laporan ini secara konsisten menyebut **8 asosiasi unik**, bukan "11 rule berbeda".

**K18 - Klaim korelasi, bukan kausalitas.** Seluruh pembacaan lift pada laporan ini dinyatakan sebagai korelasi co-occurrence. Data tidak memungkinkan klaim sebab-akibat, dan tidak ada eksperimen intervensi yang dilakukan.

### 4.6 Keterbatasan koordinasi dan provenance

**K19 - Pembekuan script oleh Anggota 3 diasumsikan, belum dikonfirmasi eksplisit.** Hash `scripts/fpgrowth_analysis.py` tetap `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` sepanjang eksperimen (`ENV`: `script_sha256`), yang merupakan bukti kuat bahwa berkas tidak berubah. Namun belum ada pernyataan eksplisit dari Anggota 3 bahwa berkas akan tetap dibekukan. **Status: asumsi berbasis bukti hash, bukan konfirmasi.**

**K20 - Jaminan HDFS oleh Anggota 2 diasumsikan, belum dikonfirmasi eksplisit.** Tidak ada bukti bahwa HDFS direset selama eksperimen; konsistensi hasil lintas run (misalnya N = 275.889 pada seluruh 22 run `min_items = 1` yang memiliki `summary.json`) merupakan indikasi kuat bahwa input tidak berubah. Namun belum ada pernyataan eksplisit dari Anggota 2. **Status: asumsi berbasis konsistensi hasil, bukan konfirmasi.**

**K21 - Atribusi peran pada repository tidak konsisten.** README menyebut Anggota 4 bertanggung jawab atas FP-Growth dan evaluasi, sedangkan docstring `scripts/fpgrowth_analysis.py` menyebut Anggota 3 sebagai pelaksana implementasi FP-Growth (audit A.3, temuan G43). **Konsekuensi:** laporan ini menyebut kontribusi berdasarkan commit hash dan berkas, bukan berdasarkan nomor anggota, agar tidak ambigu. Klarifikasi atribusi menjadi salah satu butir yang diminta pada review Anggota 3 (Bagian 5).

---

## 5. Checklist Verifikasi dan Status

### 5.1 Daftar periksa ketertelusuran angka

Setiap angka yang muncul pada narasi laporan ini dapat dilacak ke salah satu berkas berikut. Tabel di bawah memetakan klaim utama ke sumber datanya.

| No | Klaim | Nilai | Sumber |
|---:|---|---|---|
| 1 | Jumlah basket `min_items = 1` | 275.889 | `RUNS` kolom `baskets_used`; `ENV` `n_baskets` |
| 2 | Jumlah basket `min_items = 2` | 215.519 | `RUNS` baris `sens_*`; `ENV` `n_baskets_by_min_items` |
| 3 | Itemset support 0.010 | 50 (48/2/0) | `T1` kolom `frequent_itemsets`, `len_1`, `len_2`, `len_ge3` |
| 4 | Itemset support 0.005 | 145 (122/23/0) | `T1` |
| 5 | Itemset support 0.0025 | 411 (342/69/0) | `T1` |
| 6 | Rule terbanyak | 54 | `T2` baris `exp_s0p0025_c0p20_r01` |
| 7 | Rule skenario 0.005/0.40 | 3 | `T2` baris `exp_s0p005_c0p40_r01` |
| 8 | Rule skenario 0.0025/0.40 | 8 | `T2` baris `exp_s0p0025_c0p40_r01` |
| 9 | Rule baseline 0.010/0.40 | 0 | `T1`, `T2` baris `exp_repro_s0p010_c0p40_r01` |
| 10 | Confidence rule baseline | 0,2387 | `T2` baris `exp_repro_s0p010_c0p20_r01` kolom `confidence_median` |
| 11 | Hash itemset identik lintas confidence | 1 hash unik per support | `HASH` kolom `n_unique_hash`, `identical` |
| 12 | Median wall-clock per support | 21,96 / 24,44 / 34,05 detik | `TRADEOFF` kolom `wall_med` |
| 13 | Anomali `write_hdfs` negatif | -0,064 detik | `T3` kolom `write_hdfs_min_seconds` (0.0025/0.20); Catatan Fase 3 |
| 14 | Run gagal (OOM) | `exp_s0p001_c0p20_r01`, exit 52 | `RUNS` kolom `status`, `exit_code` |
| 15 | Top-1/top-2 lift | 34,049 | `T4` baris `rank` 1, 2 |
| 16 | Asosiasi buah terhadap BANANAS | 8 unik, conf 0,4307-0,5119, lift 3,993-4,746 | `PANEL` |
| 17 | Rule instance `rare_strong` | 11 instance, 8 unik | `RARE` (11 baris); `PANEL` (8 baris) |
| 18 | Support count asosiasi buah | 697-2.347 basket | `PANEL` kolom `support_count` |
| 19 | Jumlah run eksperimen | 24 (23 success, 1 failed) | `RUNS`; `ENV` `n_runs_success`, `n_runs_failed` |
| 20 | Hash script beku | `913070F9...29E60` | `ENV` `script_sha256` |
| 21 | Hash dataset | `3A685C07...` / `7ECBCEC4...` | `ENV` `dataset_transaction_sha256`, `dataset_product_sha256` |
| 22 | Digest image Spark/Hadoop | `sha256:5997226...` / `sha256:127774d...` | `ENV` `spark_image_digest`, `hadoop_image_digest` |
| 23 | Observasi wall-clock skenario 0.010 | 2 dari 3 run | `T3` kolom `n_wall_clock`, `n_runs_total` |

Nilai konteks dataset yang **tidak** berasal dari eksperimen ini - 92.015 produk unik, 60.370 basket satu item (21,88%), median 5 item per basket, 2.500 rumah tangga - bersumber dari preprocessing Anggota 2 sebagaimana terdokumentasi pada audit C.4 dan dicetak secara dinamis pada `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` Cell 5. Nilai-nilai tersebut ditandai sebagai konteks pada Sub-bab 1.1 dan tidak diperlakukan sebagai hasil eksperimen.

### 5.2 Kesesuaian dengan aturan penulisan

| Aturan | Status | Keterangan |
|---|---|---|
| Setiap angka tertelusuri ke `run_name` + berkas | Terpenuhi | Lihat 5.1 |
| Tidak meng-hardcode angka hasil di narasi | Terpenuhi sebagian | Angka disajikan dalam tabel dengan rujukan berkas; tabel-tabel tersebut regenerable dari `fase6_*.csv` dan `summary.json` melalui `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` Cell 21 |
| Tidak mengklaim kausalitas dari lift | Terpenuhi | Frasa yang dipakai adalah "berkorelasi dengan", bukan "menyebabkan"; dinyatakan pada Sub-bab 1.3 dan K18 |
| Tidak menyebut `fit` sebagai waktu FP-Growth | Terpenuhi | Selalu ditulis "waktu pemanggilan `fit()`"; dijelaskan pada Sub-bab 2.3 |
| Tidak mengklaim performa cluster | Terpenuhi | Dinyatakan single-node `local[*]` pada Sub-bab 1.2 dan K1 |
| Tidak menyebut 50 itemset sebagai 50 kombinasi | Terpenuhi | Dijelaskan 48 singleton + 2 pasangan pada Sub-bab 2.1 |
| Membedakan fakta, hipotesis, dan interpretasi | Terpenuhi | Label [FAKTA], [HIPOTESIS], [INTERPRETASI] dipakai konsisten; status H1-H5b dinyatakan eksplisit |
| Bahasa Indonesia formal dan jelas | Terpenuhi | - |
| Setiap tabel dan gambar memiliki caption bernomor | Terpenuhi | Tabel 1, 1a, 2, 2a, 3, 3a, 4, 5; Gambar 1 |
| Rujukan commit dan hash di metodologi | Terpenuhi | Sub-bab 1.4 |

**Catatan jujur atas butir kedua.** Tabel pada Bagian 2 menyajikan angka secara literal agar dapat dibaca dalam laporan cetak. Angka-angka itu **bukan** sumber kebenaran independen: nilai aslinya ada pada `results/fpgrowth/_summary/fase6_*.csv` dan `results/fpgrowth/*/summary.json`. Bila berkas sumber berubah, tabel pada laporan ini harus diregenerasi. Sebaliknya, apabila terdapat perbedaan antara laporan ini dan CSV, **CSV yang berlaku**.

### 5.3 Yang perlu dikonfirmasi pada review silang

**Untuk Anggota 3 - konfirmasi kebenaran implementasi dan atribusi:**

1. **Pembekuan script.** Konfirmasi bahwa `scripts/fpgrowth_analysis.py` dengan SHA-256 `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` dibekukan selama eksperimen dan tidak diubah (K19).
2. **Pembacaan semantik tahap `fit()`.** Konfirmasi bahwa pernyataan pada Sub-bab 2.3 - bahwa `fit()` hanya mencakup pemanggilan `FPGrowth.fit()` dan pekerjaan ekstraksi terjadi pada `labeling` serta `collect_rules` - sesuai dengan maksud implementasi (audit E.7).
3. **Batasan consequent tunggal.** Konfirmasi bahwa pembatasan consequent satu item memang berasal dari Spark MLlib dan bukan dari pilihan implementasi (Sub-bab 1.2, K11).
4. **Definisi basket dan item.** Konfirmasi bahwa `(household_key, BASKET_ID, DAY)` dan `PRODUCT_ID` string adalah definisi yang disepakati (Sub-bab 1.1).
5. **Atribusi kontribusi.** Konfirmasi bahwa deskripsi pembagian kontribusi pada K21 dan Sub-bab 1.4 - yang merujuk commit hash dan berkas, bukan nomor anggota - sudah tepat, dan lengkapi bila ada kontribusi yang belum tercatat.

**Untuk Anggota 5 - konfirmasi kesiapan integrasi:**

1. **Format tabel.** Apakah format tabel markdown pada Bagian 2 (termasuk pemisahan Tabel 1/1a, 2/2a, 3/3a) sesuai dengan gaya laporan kelompok, atau perlu digabung/disederhanakan.
2. **Nomor tabel dan gambar.** Apakah penomoran Tabel 1 sampai 5 dan Gambar 1 dapat langsung dipakai, atau perlu disesuaikan dengan penomoran berjalan laporan kelompok.
3. **Penempatan Gambar 1.** Berkas `results/fpgrowth/_summary/figures/fruit_to_bananas_confidence.png` dirujuk dengan path relatif `../results/fpgrowth/_summary/figures/fruit_to_bananas_confidence.png` (relatif terhadap `docs/`). Konfirmasi apakah path ini sesuai dengan struktur laporan akhir, atau perlu disalin ke direktori aset.
4. **Kedalaman Bagian 3.** Bagian Pembahasan cukup panjang karena memuat lima hipotesis dan empat penjelasan pola. Konfirmasi apakah perlu diringkas untuk laporan kelompok, dan bila ya, sub-bab mana yang diprioritaskan.
5. **Hapus meta-konten saat integrasi.** Bagian 0 ("Cara Membaca Dokumen Ini") adalah meta-konten untuk reviewer internal dan panduan membaca laporan ini secara mandiri; bukan bagian dari laporan kelompok. Bagian 6 ("Ringkasan Eksekutif") juga meta-konten; substansinya sudah tercakup di Bagian 3 (Pembahasan) dan akan menjadi bahan Kesimpulan yang ditulis Anggota 5. **Kedua bagian ini harus dihapus saat integrasi ke laporan kelompok.**
6. **Status draft.** Dokumen ini berstatus draft Fase 7 dan **belum** dibuat pull request. Konfirmasi apakah diperlukan perubahan sebelum pengajuan PR.

---

## 6. Ringkasan Eksekutif

**Cakupan.** Dua puluh empat run eksperimen dijalankan: 23 berhasil dan 1 gagal karena kehabisan memori. Skenario mencakup grid `minSupport` {0.010, 0.005, 0.0025} × `minConfidence` {0.50, 0.40, 0.30, 0.20, 0.10} dengan repetisi pada titik anchor, ditambah dua run sensitivitas `min_items = 2`. Seluruh run memakai script, dataset, dan konfigurasi partisi yang dibekukan dan tercatat hash-nya.

**Temuan utama.** Delapan asosiasi unik menghubungkan produk buah berbeda terhadap BANANAS dengan confidence 0,43 sampai 0,51 dan lift 3,99 sampai 4,75 (`PANEL`). Pola ini stabil karena tiga di antaranya muncul identik pada dua level support, dan seluruhnya lolos ambang confidence konservatif 0,40. Temuan ini diangkat sebagai sorotan karena antecedent dan consequent-nya berbeda secara semantik, berbeda dari rule berlift tertinggi yang justru merupakan varian kemasan produk yang sama.

**Jawaban atas hipotesis.** H1 terdukung untuk volume itemset dan terdukung dengan kualifikasi untuk waktu. H2 terdukung dan dibuktikan pada tingkat isi melalui hash identik lintas confidence (`HASH`). H3 terdukung pada tingkat nilai ekstrem tetapi tidak monoton pada tingkat nilai tipikal. H4 terdukung sebagai batas lingkungan, bukan sebagai titik infleksi algoritmik. H5a adalah fakta terverifikasi bahwa baseline 0 rule sah secara aritmetika. H5b terdukung: dengan ambang confidence yang sama, support 0.005 dan 0.0025 menghasilkan 3 dan 8 rule.

**Kesimpulan metodologis.** Pada data dan konfigurasi ini, **`minSupport` adalah faktor pembatas utama**, bukan `minConfidence`. Menurunkan confidence tanpa menurunkan support tidak dapat mengungkap asosiasi yang itemset-nya gagal ambang support. Sebaliknya, dengan confidence tetap 0.40, penurunan support sudah cukup mengungkap delapan asosiasi bermakna.

**Keterbatasan yang paling menentukan.** Seluruh hasil berasal dari satu mesin single-node dengan Spark `local[*]`, sehingga angka waktu tidak dapat digeneralisasi. Support 0.001 tidak dapat dieksekusi, sehingga rentang pencarian terbatas pada 0.010 sampai 0.0025. Consequent dibatasi satu item oleh library. Dan tidak ada validasi bisnis, sehingga seluruh temuan bersifat deskriptif.

**Status.** Dokumen ini adalah draft Fase 7 yang telah selesai disusun dan di-commit pada branch `anggota-4-eksperimen`. Pull request ke `main` **belum** dibuat dan menunggu konfirmasi pemilik proyek setelah review silang dengan Anggota 3 dan Anggota 5 (butir 5.3).
