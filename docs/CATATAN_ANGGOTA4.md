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

Keempat file berikut memiliki SHA-256 yang sama:

`85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB`

- `results/fpgrowth/exp_repro_s0p010_c0p40_r01/frequent_itemsets.csv`
- `results/fpgrowth/exp_repro_s0p010_c0p20_r01/frequent_itemsets.csv`
- `results/fpgrowth/baseline/frequent_itemsets.csv`
- `results/fpgrowth/confidence_02/frequent_itemsets.csv`

### Integritas baseline dan guard perubahan

- `git diff --exit-code -- results/fpgrowth/baseline results/fpgrowth/confidence_02` → exit code 0 (`BASELINE_DIFF=EMPTY`).
- `git diff --stat 2ffaf33..17ffb3c` hanya memuat tiga file `docs/*.md`.
- Pemeriksaan nama file pada rentang commit tersebut menghasilkan `FORBIDDEN_CHANGES=NONE`.
- `scripts/fpgrowth_analysis.py` tetap beku; tidak ada perubahan kode pada Fase 1.

**Status Fase 1:** selesai dan terverifikasi. Fase 2 belum dimulai dan tetap memerlukan konfirmasi terpisah.
