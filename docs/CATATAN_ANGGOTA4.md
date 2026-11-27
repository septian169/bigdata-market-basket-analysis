# Catatan Anggota 4 — Eksperimen FP-Growth

## Fase 0 — Pembekuan Baseline & Koordinasi

**Tanggal:** 27 November 2026  
**Branch eksperimen:** `anggota-4-eksperimen`  
**Commit baseline / titik mulai:** `2ffaf33621dd1864be2c11434d83a6f49704e748` (`2ffaf33`, `main`, `origin/main`)

### Hash baseline yang diverifikasi

| File | SHA-256 lokal | Hasil |
|---|---|---|
| `data/raw/transaction_data.csv` | `3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476` | COCOK |
| `data/raw/product.csv` | `7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949` | COCOK |
| `scripts/fpgrowth_analysis.py` | `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` | COCOK |
| `results/fpgrowth/baseline/frequent_itemsets.csv` | `85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB` | COCOK |
| `results/fpgrowth/confidence_02/frequent_itemsets.csv` | `85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB` | COCOK |

Verifikasi tambahan:

- `git diff -- results/fpgrowth/baseline results/fpgrowth/confidence_02` menghasilkan diff kosong.
- `git diff -- scripts/fpgrowth_analysis.py scripts/preprocess_data.py docker-compose.yml` menghasilkan diff kosong.
- Baseline resmi: `minSupport=0.01`, `minConfidence=0.4` → 50 frequent itemsets, 0 rules.
- Item mining adalah `PRODUCT_ID` bertipe string; consequent association rule dibatasi satu item oleh Spark MLlib.

### Koordinasi yang diperlukan

Status berikut masih memerlukan konfirmasi langsung dari anggota terkait:
- **Anggota 3:** menjaga `scripts/fpgrowth_analysis.py` tetap beku selama eksperimen; mengonfirmasi item = `PRODUCT_ID` string, consequent satu item, serta baseline resmi 50/0.
- **Anggota 2:** tidak mereset HDFS atau mengganti output `/user/falah/processed` selama eksperimen.

Kedua konfirmasi di atas dicatat sebagai **pending** dan belum boleh dianggap terkonfirmasi. Repository GitHub mengidentifikasi akun `Rissal-10` sebagai author's commit FP-Growth dan `falahalkhalimi` sebagai author's commit preprocessing, tetapi authorship commit bukan konfirmasi eksplisit. Kanal komunikasi tim di luar repository tidak tersedia pada sesi ini, sehingga eksekusi tetap berhenti setelah Fase 0 sampai konfirmasi tim diterima.

### Catatan revisi yang disetujui dan akan diterapkan pada fase terkait

- **Fase 2:** timeout memakai run name khusus `exp_test_timeout`, bukan `exp_repro_*_r02`; folder `exp_test_timeout/` dihapus setelah verifikasi.
- **Fase 5:** script langsung dijalankan dari mount `/opt/project/scripts` tanpa `docker cp`; bila `coalesce(1).write.csv` lambat/OOM untuk rules besar, fallback ke `repartition` lalu merge part files.
- **Fase 7:** sebelum `git add results/fpgrowth/_summary/full/`, cek ukuran total. Jika > 50 MB, jangan commit; tambahkan ke `.gitignore` dan gunakan script regenerate.
- **Fase 7:** pisahkan H5 menjadi **H5a** (terkonfirmasi baseline: 2 rules memiliki lift > 2 pada confidence 0.2) dan **H5b** (perlu data grid).

---

## Fase 1 — Verifikasi Lingkungan & Reproduksi Baseline

### Caveat Fase 1 yang disetujui

1. **Volume HDFS baru = initialization, bukan reset data lama.** Volume NameNode/DataNode yang pertama kali dipakai pada sesi ini belum terformat; formatting volume kosong tersebut adalah initialization namespace. Setelah preprocessing dijalankan kembali, artefak hasil normalisasi (`baskets` dan `cleaned_transactions`) diverifikasi cocok dengan spesifikasi yang diharapkan.
2. **Interpretasi timing cold-start.** Wall-clock Fase 1 mencakup cold start, initialization volume HDFS baru, JVM warm-up, dan kondisi OS cache yang belum terbentuk. Angka timing artefak baseline tidak boleh disajikan sebagai waktu runtime FP-Growth yang representatif untuk run berikutnya.
3. **Semantik hash itemset empat arah.** Keempat file `frequent_itemsets.csv` (baseline, confidence_02, r01 baseline, r01 confidence_02) diuji kesamaannya setelah normalisasi line ending ke CRLF; hasil yang cocok adalah kesamaan setelah normalisasi tersebut, bukan klaim perbandingan raw-byte sebelum normalisasi.

**Tanggal:** 27 November 2026
**Branch eksperimen:** `anggota-4-eksperimen`
**Commit dokumen:** `17ffb3c` (guard diff terhadap baseline `2ffaf33`)

### Lingkungan yang diverifikasi

| Komponen | Nilai / status |
|---|---|
| Compose | `bigdata-spark`, `hadoop-namenode`, dan `hadoop-datanode` seluruhnya **Up** |
| NameNode image | `apache/hadoop:3.4.3`, image ID `sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529` |
| Spark image | `apache/spark:3.5.6`, image ID `sha256:599722640c8a42ff5ecca329a3faa5371b3bd5c752b320776d5cdd1eed3441ac` |
| Runtime | Python 3.8.10; Spark 3.5.6; Scala 2.12.18; OpenJDK 11.0.27 |
| DNS Spark → NameNode | `namenode` resolve ke `172.21.0.2` |
| Dependensi | `PYTHONPATH=/tmp/python-packages`; `import pandas, numpy` → `deps OK` |

Volume HDFS yang dipakai adalah volume baru yang sebelumnya belum terformat. Setelah dipastikan masih kosong, namespace HDFS diformat sekali, lalu preprocessing dijalankan untuk membuat input yang sebelumnya tidak ada:

- `/user/falah/processed/baskets`: 1 direktori, 9 file, 9.821.075 byte (8 part Parquet + `_SUCCESS`).
- `/user/falah/processed/cleaned_transactions`: 1 direktori, 9 file, 24.258.055 byte (8 part Parquet + `_SUCCESS`).
- Ownership HDFS `/user/falah`: `spark:supergroup`.

### Hasil reproduksi

| Run | minSupport | minConfidence | Partitions | Basket | Itemsets | Rules | Wall-clock host | `summary.json` total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `exp_repro_s0p010_c0p40_r01` | 0.01 | 0.40 | 8 | 275.889 | 50 | 0 | 25,8366 detik | 21,465 detik |
| `exp_repro_s0p010_c0p20_r01` | 0.01 | 0.20 | 8 | 275.889 | 50 | 2 | 23,1181 detik | 19,616 detik |

Kedua run menghasilkan exit code 0, tidak mengalami OOM/timeout/crash, dan tidak meninggalkan proses `spark-submit` yang aktif.

### Verifikasi hash itemset

Keempat file berikut memiliki SHA-256 yang sama **setelah line ending dinormalisasi ke CRLF untuk perbandingan**:

`85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB`

- `results/fpgrowth/exp_repro_s0p010_c0p40_r01/frequent_itemsets.csv`
- `results/fpgrowth/exp_repro_s0p010_c0p20_r01/frequent_itemsets.csv`
- `results/fpgrowth/baseline/frequent_itemsets.csv`
- `results/fpgrowth/confidence_02/frequent_itemsets.csv`

Hash di atas adalah bukti kesamaan **setelah normalisasi**, bukan klaim bahwa keempat file identik byte-for-byte sebelum normalisasi.

### Integritas baseline dan guard perubahan

- `git diff --exit-code -- results/fpgrowth/baseline results/fpgrowth/confidence_02` → exit code 0 (`BASELINE_DIFF=EMPTY`).
- `git diff --stat 2ffaf33..17ffb3c` hanya memuat tiga file `docs/*.md`.
- Pemeriksaan nama file pada rentang commit tersebut menghasilkan `FORBIDDEN_CHANGES=NONE`.
- `scripts/fpgrowth_analysis.py` tetap beku; tidak ada perubahan kode pada Fase 1.

**Status Fase 1:** selesai dan terverifikasi. Fase 2 belum dimulai dan tetap memerlukan konfirmasi terpisah.

---

## Fase 2 — Manifest Skenario & Runner Eksperimen

### Artefak yang dibuat

- `experiments/fpgrowth_scenarios.csv` — manifest 25 skenario (reproduksi, pilot support rendah, grid confidence, repetisi grid support, dan sensitivitas `min_items_per_basket=2`).
- `scripts/run_fpgrowth_experiments.py` — runner dengan preflight, guard nama run, guard folder output yang sudah ada, penanganan timeout, penulisan `_meta.json`, dan update `results/fpgrowth/_summary/experiment_runs.csv`.
- `results/fpgrowth/_summary/phase2_evidence.json` — snapshot metadata normal/timeout, hasil guard, aggregate, hash, dan bukti integritas sebelum folder timeout dihapus.
- Commit implementasi Fase 2: `4a11dc8` (`feat(anggota4): tambah manifest skenario dan runner eksperimen`).

### Bukti uji runner

- **Dry-run & guard nama terlarang**
  - `python scripts/run_fpgrowth_experiments.py --run exp_repro_s0p010_c0p40_r02 --dry-run` → exit 0 dan menampilkan perintah `spark-submit`.
  - `--run baseline` → exit 2 dengan pesan `ERROR: nama run terlarang: baseline. ...`
  - `--run confidence_02` → exit 2 dengan pesan `ERROR: nama run terlarang: confidence_02. ...`
  - `--run exp_repro_s0p010_c0p40_r01 --dry-run` → exit 2 dengan pesan folder output sudah ada.
- **Run normal `exp_repro_s0p010_c0p40_r02`**
  - `summary.json` menghasilkan `frequent_itemsets: 50`, `association_rules: 0`.
  - `_meta.json`: `status=success`, `exit_code=0`, `timeout_seconds=1800`, `wall_clock_seconds=22.222`.
  - `results/fpgrowth/_summary/experiment_runs.csv` memiliki baris `success` untuk run ini.
- **Uji timeout `exp_test_timeout --timeout-seconds 5`**
  - `_meta.json`: `status=timeout`, `exit_code=null`, `timeout_seconds=5`, `wall_clock_seconds=6.481`, `spark_processes_after_timeout=none`.
  - `timeout_cleanup_commands` mencatat dua perintah pkill (`pkill -9 -f spark-submit || true` dan `pkill -9 -f org.apache.spark.deploy.SparkSubmit || true`).
  - Setelah inspeksi metadata, folder `results/fpgrowth/exp_test_timeout/` dihapus; baris `timeout` tetap tercatat di `experiment_runs.csv`.
- **Hash & integritas**
  - `scripts/preprocess_data.py` SHA-256 = `61EC05BFA0789A9B3D5F41FB2DE3047472A0649D92C011EC53E86CC957342777` (sesuai, tidak ada version mismatch).
  - `scripts/fpgrowth_analysis.py` tetap beku di `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60`.
  - `git diff` terhadap `results/fpgrowth/baseline` dan `results/fpgrowth/confidence_02` tetap kosong.
  - `git show --stat 36dc568` mengonfirmasi file reproduksi CSV itemset dari Fase 1 sudah masuk commit tersebut.

**Status Fase 2:** selesai. Fase 3 belum dimulai dan menunggu konfirmasi terpisah.
