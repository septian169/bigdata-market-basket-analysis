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

---

## Fase 3 — Pilot Support Rendah

**Tanggal:** 27 November 2026
**Branch eksperimen:** `anggota-4-eksperimen`
**Commit runner (saat dijalankan):** `e4560573c75dae113803965e09ce4540eb87f826`

### Kondisi pra-pilot

| Komponen | Nilai |
|---|---|
| Docker & 3 container | ✅ Up (`bigdata-spark`, `hadoop-namenode`, `hadoop-datanode`) |
| DNS Spark → NameNode | `namenode` → `172.21.0.2` ✅ |
| HDFS baskets | `/user/falah/processed/baskets` ✅ |
| HDFS cleaned | `/user/falah/processed/cleaned_transactions` ✅ |
| Spark UI | `http://localhost:4041` (aktif saat job berlangsung) ✅ |
| Orphan spark-submit (pra-pilot) | `none` ✅ |
| Baseline diff | `git diff` kosong, exit 0 ✅ |

Semua tiga folder target pilot belum ada sebelum eksekusi — guard folder berlaku.

---

### Pilot P1 — `exp_s0p005_c0p20_r01` (minSupport=0.005, minConfidence=0.2)

| Field | Nilai |
|---|---|
| **Status** | `success` |
| exit_code | `0` |
| **wall_clock_seconds** | **33.449 s** |
| timeout_seconds | 1800 |
| frequent_itemsets | **145** |
| association_rules | **22** |
| baskets_used | 275.889 |

**Timing internal (`summary.json`):**

| Stage | Detik |
|---|---|
| prepare | 11.869 |
| fit | 4.076 |
| labeling | 5.677 |
| collect_rules | 3.557 |
| write_hdfs | 0.606 |
| **total** | **29.605** |

**Orphan spark-submit setelah P1:** `none` ✅

**Checkpoint P1:**
- `itemset=145` ← jauh di bawah 50.000 → ✅ tidak stop
- `wall_clock=33.4 s` ← jauh di bawah 10 menit → ✅ tidak stop
- **→ Lanjut ke P2**

---

### Pilot P2 — `exp_s0p0025_c0p20_r01` (minSupport=0.0025, minConfidence=0.2)

| Field | Nilai |
|---|---|
| **Status** | `success` |
| exit_code | `0` |
| **wall_clock_seconds** | **36.357 s** |
| timeout_seconds | 1800 |
| frequent_itemsets | **411** |
| association_rules | **54** |
| baskets_used | 275.889 |

**Timing internal (`summary.json`):**

| Stage | Detik |
|---|---|
| prepare | 6.942 |
| fit | 3.915 |
| labeling | 9.253 |
| collect_rules | 8.514 |
| write_hdfs | −0.064 ⚠️ |
| **total** | **31.915** |

> **Anomali `write_hdfs = −0.064 s`:** `fpgrowth_analysis.py` menggunakan `time.time()` (non-monotonic). Lompatan kecil clock menghasilkan delta negatif. Ini bukan kegagalan; exit code 0, total 31.9 s konsisten. Sudah dicatat sebagai temuan G30 dalam audit.

**Stderr:** Tidak ada pesan GC overhead, shuffle spill, OOM, atau ExecutorLost.
**Orphan spark-submit setelah P2:** `none` ✅

**Checkpoint P2:**
- `wall_clock=36.4 s` ← jauh di bawah 20 menit → ✅ tidak stop
- Spark UI / stderr bersih dari GC overhead / shuffle spill → ✅ tidak stop
- **→ Lanjut ke P3**

---

### Pilot P3 — `exp_s0p001_c0p20_r01` (minSupport=0.001, minConfidence=0.2)

| Field | Nilai |
|---|---|
| **Status** | `failed` |
| exit_code | `52` |
| **wall_clock_seconds** | **70.153 s** |
| timeout_seconds | 1800 |
| frequent_itemsets | — (tidak dihasilkan; job aborted) |
| association_rules | — |
| Output lokal | Hanya `_meta.json` (tidak ada `summary.json`, `frequent_itemsets.csv`, `association_rules.csv`) |

**Symptom eksplisit (dari `stderr_tail` di `_meta.json`):**

```
ERROR SparkUncaughtExceptionHandler: Uncaught exception in thread
  [Executor task launch worker for task 6.0 in stage 24.0 (TID 107)]
java.lang.OutOfMemoryError: Java heap space
  at java.base/java.util.IdentityHashMap.resize(Unknown Source)
  ...
  at org.apache.spark.util.SizeEstimator$.estimate(SizeEstimator.scala:201)
  at org.apache.spark.util.collection.SizeTracker.takeSample
  at org.apache.spark.util.collection.ExternalAppendOnlyMap.insertAll
  at org.apache.spark.Aggregator.combineCombinersByKey

ERROR TaskSetManager: Task 3 in stage 24.0 failed 1 times; aborting job
WARN  TaskSetManager: Lost task 2.0 in stage 24.0 (TID 103): TaskKilled
        (Stage cancelled: ...OutOfMemoryError: Java heap space...)
```

**Diagnosis:** OOM terjadi di stage 24 selama fase `labeling`/`collect_rules` FP-Growth — tepatnya pada saat Spark mencoba mengestimasi ukuran append-only map di dalam `ExternalAppendOnlyMap.insertAll()`. Dengan minSupport=0.001, min count efektif hanya 276 basket (N=275.889 × 0.001), sehingga volume frequent itemsets meledak melampaui kapasitas heap driver/executor (`MemoryStore capacity 434.4 MiB`).

**Orphan spark-submit setelah P3:** `none` ✅
**Baris di `experiment_runs.csv`:** tercatat dengan `status=failed, exit_code=52` — **tidak dihapus**.

**Keputusan checkpoint P3: "0.001 not feasible" — TIDAK dipaksa lanjut.**

---

### Keputusan Batas Bawah Support — Fase 3

**Batas bawah support yang ditetapkan: `minSupport = 0.0025`**

**Alasan konkret:**

1. **P1 (0.005):** 145 itemsets, 22 rules, wall-clock 33.4 s — aman, overhead minimal.
2. **P2 (0.0025):** 411 itemsets, 54 rules, wall-clock 36.4 s — masih aman, labeling dan collect_rules mulai terasa (masing-masing ~9 s), tetapi tidak ada tanda distress memori.
3. **P3 (0.001):** `java.lang.OutOfMemoryError: Java heap space` di stage 24 (fase labeling/shuffle). Min count efektif 276 basket tidak cukup bagi heap 434.4 MiB (`MemoryStore`) milik container. Exit code 52 (bukan timeout) — kegagalan nyata, bukan fluke.

**Kesimpulan:** support 0.001 tidak layak pada mesin ini (Intel i5-12450HX, RAM container ≈ 5.6 GB, heap Spark default). Batas bawah aman adalah **0.0025** (min count ≈ 690 basket, itemsets terkontrol di 411).

Grid utama Fase 4 boleh menggunakan support `{0.010, 0.005, 0.0025}` dengan aman.

---

### Tabel Timing 3 Pilot

| Pilot | minSupport | Min count | itemsets | rules | wall-clock (s) | total internal (s) | Status |
|---|---:|---:|---:|---:|---:|---:|---|
| P1 `exp_s0p005_c0p20_r01` | 0.005 | 1.380 | 145 | 22 | **33.449** | 29.605 | ✅ success |
| P2 `exp_s0p0025_c0p20_r01` | 0.0025 | 690 | 411 | 54 | **36.357** | 31.915 | ✅ success |
| P3 `exp_s0p001_c0p20_r01` | 0.001 | 276 | — | — | **70.153** | — | ❌ failed (OOM) |

> Wall-clock mencakup JVM startup, HDFS I/O, shutdown. `total` adalah waktu internal skrip (`summary.json`).
> Min count = ⌈minSupport × N⌉, N = 275.889.

---

### Verifikasi integritas pasca-Fase 3

- `git diff -- results/fpgrowth/baseline results/fpgrowth/confidence_02` → **kosong, exit 0** ✅
- `scripts/fpgrowth_analysis.py` SHA-256 tetap `913070F9...9E60` ✅
- Orphan spark-submit setelah seluruh pilot: **none** ✅
- `experiment_runs.csv` berisi 5 baris: r02 (success), exp_test_timeout (timeout), P1 (success), P2 (success), P3 (failed) — semua tercatat.

**Status Fase 3:** selesai. Batas bawah support ditetapkan `0.0025`. Fase 4 belum dimulai dan menunggu konfirmasi terpisah.

---

## Fase 4 — Grid Utama & Repetisi

**Tanggal:** 27 November 2026
**Branch eksperimen:** `anggota-4-eksperimen`

### Kondisi pra-grid

| Pemeriksaan | Hasil |
|---|---|
| Docker & 3 container | ✅ Up |
| DNS Spark → NameNode | `namenode` → `172.21.0.2` ✅ |
| HDFS baskets + cleaned_transactions | ✅ ada |
| Dependensi container (`PYTHONPATH=/tmp/python-packages`) | ✅ `deps OK` |
| Orphan spark-submit sebelum grid | `none` (tidak ada proses java) ✅ |
| Spark UI `http://localhost:4041` sebelum grid | tidak ada app aktif (bersih) ✅ |
| Hash script `fpgrowth_analysis.py` | tetap `913070F9...9E60` ✅ |

### Identifikasi run belum dijalankan (dry-run `--batch --skip-existing --dry-run`)

Dry-run mengembalikan **19 skenario** belum dijalankan. Dari 25 skenario manifest:

- Sudah dijalankan lebih awal: `exp_repro_s0p010_c0p40_r01/r02`, `exp_repro_s0p010_c0p20_r01`, `exp_s0p005_c0p20_r01` (P1), `exp_s0p0025_c0p20_r01` (P2), `exp_s0p001_c0p20_r01` (P3, **failed**).
- **Dilewati dengan sengaja:** `exp_s0p001_c0p40_r01` — support 0.001 berada di bawah batas bawah (0.0025) yang ditetapkan Fase 3 karena P3 OOM. Tidak dijalankan ulang, tidak dihapus dari manifest.
- **Dijalankan Fase 4: 18 run** satu-satu via `--run <name>` (tanpa `--batch`), urutan: support 0.01 (conf 0.5 → 0.3 → 0.1, lalu rep anchor) → support 0.005 (conf 0.4 rep 1–3, lalu conf 0.2 rep 2–3) → support 0.0025 (conf 0.4 rep 1–3, lalu conf 0.2 rep 2–3) → sensitivitas `min_items=2` paling akhir.

**CEK aturan conf 0.1:** manifest **tidak** berisi kombinasi `0.0025 + 0.1` maupun `0.005 + 0.1`. Satu-satunya conf 0.1 ada pada support 0.01 (`exp_s0p010_c0p10_r01`) yang dijalankan pada grup pertama (anchor warm-up, volume kecil: 50 itemsets). Hasilnya **tidak OOM** — 4 rules, exit 0.

### Spark UI antar support level

Sebelum memulai support 0.005, 0.0025, dan tahap sensitivitas, diverifikasi: tidak ada proses java/spark-submit aktif dan `http://localhost:4041` tidak melayani app (HTTP 000) → **bersih, tidak ada lingering jobs**.

### Tabel hasil grid (semua run Fase 4, `min_items_per_basket=1` kecuali sens_)

| run_name | support | confidence | rep | status | itemsets | rules | wall_clock (s) | N (baskets_used) |
|---|---:|---:|---:|---|---:|---:|---:|---:|
| `exp_s0p010_c0p50_r01` | 0.010 | 0.50 | 1 | success | 50 | 0 | 29.521 | 275.889 |
| `exp_s0p010_c0p30_r01` | 0.010 | 0.30 | 1 | success | 50 | 0 | 27.853 | 275.889 |
| `exp_s0p010_c0p10_r01` | 0.010 | 0.10 | 1 | success | 50 | 4 | 21.299 | 275.889 |
| `exp_repro_s0p010_c0p40_r03` | 0.010 | 0.40 | 3 | success | 50 | 0 | 21.019 | 275.889 |
| `exp_repro_s0p010_c0p20_r02` | 0.010 | 0.20 | 2 | success | 50 | 2 | 21.019 | 275.889 |
| `exp_repro_s0p010_c0p20_r03` | 0.010 | 0.20 | 3 | success | 50 | 2 | 22.898 | 275.889 |
| `exp_s0p005_c0p40_r01` | 0.005 | 0.40 | 1 | success | 145 | 3 | 24.188 | 275.889 |
| `exp_s0p005_c0p40_r02` | 0.005 | 0.40 | 2 | success | 145 | 3 | 23.342 | 275.889 |
| `exp_s0p005_c0p40_r03` | 0.005 | 0.40 | 3 | success | 145 | 3 | 23.966 | 275.889 |
| `exp_s0p005_c0p20_r02` | 0.005 | 0.20 | 2 | success | 145 | 22 | 23.197 | 275.889 |
| `exp_s0p005_c0p20_r03` | 0.005 | 0.20 | 3 | success | 145 | 22 | 24.913 | 275.889 |
| `exp_s0p0025_c0p40_r01` | 0.0025 | 0.40 | 1 | success | 411 | 8 | 31.750 | 275.889 |
| `exp_s0p0025_c0p40_r02` | 0.0025 | 0.40 | 2 | success | 411 | 8 | 32.364 | 275.889 |
| `exp_s0p0025_c0p40_r03` | 0.0025 | 0.40 | 3 | success | 411 | 8 | 31.716 | 275.889 |
| `exp_s0p0025_c0p20_r02` | 0.0025 | 0.20 | 2 | success | 411 | 54 | 31.770 | 275.889 |
| `exp_s0p0025_c0p20_r03` | 0.0025 | 0.20 | 3 | success | 411 | 54 | 38.537 | 275.889 |
| `sens_s0p005_c0p20_min2_r01` | 0.005 | 0.20 | 1 (min_items=2) | success | 202 | 30 | 31.984 | **215.519** |
| `sens_s0p005_c0p20_min2_r02` | 0.005 | 0.20 | 2 (min_items=2) | success | 202 | 30 | 32.506 | **215.519** |

Catatan: run rep 1 untuk `0.010/0.40` (`exp_repro_s0p010_c0p40_r01`, 50/0, 25.837 s), `0.010/0.20` (`exp_repro_s0p010_c0p20_r01`, 50/2, 23.118 s), `0.005/0.20` (P1, 145/22, 33.449 s), dan `0.0025/0.20` (P2, 411/54, 36.357 s) dijalankan pada Fase 1/3 dan tetap dihitung sebagai rep 1 skenario masing-masing.

### Wall-clock median + range per skenario (min_items=1)

| Skenario (support × conf) | n | median (s) | range (s) |
|---|---:|---:|---|
| 0.010 × 0.50 | 1 | 29.521 | [29.521, 29.521] |
| 0.010 × 0.40 | 3 (r01–r03) | 22.222 | [21.019, 25.837] |
| 0.010 × 0.30 | 1 | 27.853 | [27.853, 27.853] |
| 0.010 × 0.20 | 3 (r01–r03) | 22.898 | [21.019, 23.118] |
| 0.010 × 0.10 | 1 | 21.299 | [21.299, 21.299] |
| 0.005 × 0.40 | 3 | 23.966 | [23.342, 24.188] |
| 0.005 × 0.20 | 3 | 24.913 | [23.197, 33.449] |
| 0.0025 × 0.40 | 3 | 31.750 | [31.716, 32.364] |
| 0.0025 × 0.20 | 3 | 36.357 | [31.770, 38.537] |
| 0.005 × 0.20, min_items=2 | 2 | 32.245 | [31.984, 32.506] |

### Run yang failed / tidak dijalankan

| run_name | status | symptom |
|---|---|---|
| `exp_s0p001_c0p20_r01` (Fase 3, P3) | `failed`, exit 52, wall 70.153 s | `java.lang.OutOfMemoryError: Java heap space` di stage 24 saat labeling (`ExternalAppendOnlyMap.insertAll` → `SizeEstimator.estimate`); min count 276 melampaui heap ~434 MiB |
| `exp_s0p001_c0p40_r01` | **tidak dijalankan** | support 0.001 di bawah batas bawah 0.0025 (keputusan Fase 3); sengaja tidak dipaksa |

**Tidak ada run baru yang failed/OOM pada Fase 4.** Semua 18 run exit code 0. Runner otomatis stop saat ada failure (tanpa `--continue-on-error`), dan memang tidak ada failure sehingga grid berjalan penuh.

### Verifikasi monotonicity & integritas (setelah grid)

| Check | Hasil | Bukti |
|---|---|---|
| 7a itemsets: 0.01 ⊆ 0.005 ⊆ 0.0025 | **LULUS** | count 50 ≤ 145 ≤ 411; subset check via `items_ids`: itemsets(0.01) ⊆ itemsets(0.005) = True, itemsets(0.005) ⊆ itemsets(0.0025) = True |
| 7b rules per support, conf 0.5→0.1 tidak turun | **LULUS** | 0.01: 0 ≤ 0 ≤ 0 ≤ 2 ≤ 4; 0.005: 3 ≤ 22; 0.0025: 8 ≤ 54 |
| 7c itemset identik untuk semua conf pada support sama | **LULUS** (sebagai set baris) | hash baris-terurut per support: 0.01 = `16A656AE...`, 0.005 = `C72ECB8E...`, 0.0025 = `694F3FA7...`, masing-masing satu hash untuk semua run/conf pada support itu. Lihat catatan di bawah tentang raw-byte |
| 7d N konsisten | **LULUS** | semua min_items=1 → `baskets_used=275.889`; min_items=2 → `215.519` |
| 7e baseline diff | **EMPTY** | `git diff --exit-code -- results/fpgrowth/baseline results/fpgrowth/confidence_02` → exit 0 |
| Script beku | ✅ | `fpgrowth_analysis.py` SHA-256 tetap `913070F9...9E60` |
| Orphan spark-submit setelah grid | **none** | tidak ada proses java di container saat grid selesai |

**Catatan 7c (raw-byte vs set):** pada support 0.01, hash raw (CRLF-normalized) semua run = `85D036C184416130...E16BB`, **identik dengan hash baseline** Fase 1. Pada support 0.005 dan 0.0025, hash raw antar run berbeda, tetapi hash baris-terurut (set-of-rows) **identik** untuk semua conf pada support yang sama → itemset memang identik (audit E.5 terpenuhi); perbedaan raw hanya urutan baris karena tie pada `orderBy(freq DESC)` (Spark tidak menjamin urutan tie — konsisten dengan audit B.8). Ini bukan pelanggaran.

**Hipotesis audit E.6 terkonfirmasi:** pada 0.01/0.1 memang ada tepat **4 rules** (2 arah milk→bananas + 2 arah bananas→milk), sesuai prediksi aritmetika (conf 0.1157 dan 0.1004).

**Status Fase 4:** selesai. Semua skenario grid utama punya `summary.json` + `_meta.json`, anchor 0.01 punya 3 rep, monotonicity LULUS, baseline utuh. Fase 5 **belum dimulai** dan menunggu konfirmasi terpisah.

---

## Fase 5 — Agregasi Hasil & Pembacaan Parquet Penuh

**Tanggal:** 27 November 2026
**Branch eksperimen:** `anggota-4-eksperimen`
**Commit sebelum agregasi:** `c55125b` (`docs(anggota4): catat hasil grid Fase 4, monotonicity, hash itemset, dan verifikasi integritas`)
**Commit script Fase 5:** `e76726f` (`feat(anggota4): tambah script agregasi dan inspeksi Parquet`)
**Commit hasil agregasi:** `973dfb9` (`results(anggota4): aggregate Fase 5 dan rare strong rules`)

### Housekeeping WAJIB sebelum agregasi

Housekeeping dilakukan **sekali di awal Fase 5**, sebelum tabel agregat dibuat:

1. `experiment_runs.csv` semula berisi **23 baris** data. `run_name` awal:
   `exp_repro_s0p010_c0p40_r02`, `exp_test_timeout`, `exp_s0p005_c0p20_r01`, `exp_s0p0025_c0p20_r01`, `exp_s0p001_c0p20_r01`, `exp_s0p010_c0p50_r01`, `exp_s0p010_c0p30_r01`, `exp_s0p010_c0p10_r01`, `exp_repro_s0p010_c0p40_r03`, `exp_repro_s0p010_c0p20_r02`, `exp_repro_s0p010_c0p20_r03`, `exp_s0p005_c0p40_r01`, `exp_s0p005_c0p40_r02`, `exp_s0p005_c0p40_r03`, `exp_s0p005_c0p20_r02`, `exp_s0p005_c0p20_r03`, `exp_s0p0025_c0p40_r01`, `exp_s0p0025_c0p40_r02`, `exp_s0p0025_c0p40_r03`, `exp_s0p0025_c0p20_r02`, `exp_s0p0025_c0p20_r03`, `sens_s0p005_c0p20_min2_r01`, dan `sens_s0p005_c0p20_min2_r02`.
2. `exp_repro_s0p010_c0p40_r01` dan `exp_repro_s0p010_c0p20_r01` **belum ada** di CSV. Keduanya dibackfill dari `summary.json` dengan `source=fase1_pre_runner`; field yang bersumber dari `_meta.json` (`exit_code`, `timeout_seconds`, `wall_clock_seconds`, `timestamp_utc`, dan `git_commit`) dibiarkan null/kosong.
3. Baris uji `exp_test_timeout` dipindahkan dari `experiment_runs.csv` ke `results/fpgrowth/_summary/_test_evidence.csv`. Folder run uji tetap tidak ada dan bukti timeout tidak hilang.
4. Baris P3 `exp_s0p001_c0p20_r01` **tetap ada** di aggregate dengan `status=failed` dan `exit_code=52` sebagai dokumentasi OOM.
5. Final `experiment_runs.csv` berisi **24 baris**: 23 run sukses + 1 run failed. `exp_test_timeout` tidak lagi dihitung sebagai run eksperimen.

### Script dan sumber data

- `scripts/aggregate_fpgrowth_results.py` berjalan di **host** dan hanya memakai pandas + standard library (tanpa PySpark). Sumber utama adalah pemindaian folder `results/fpgrowth/*/summary.json` + `_meta.json`.
- `scripts/inspect_parquet_results.py` berjalan **di container Spark** dan membaca Parquet HDFS penuh, mencetak count total serta distribusi panjang itemset, lalu dapat mengekspor seluruh rules/itemsets ke satu CSV host-mounted.
- Aturan anti-truncation: CSV lokal hanya boleh dipakai bila total hasil `<= top_n=500`. Jika total lebih besar, agregator berhenti dengan permintaan ekspor penuh Parquet `rules_full_<run_name>.csv`/`itemsets_full_<run_name>.csv`.
- Pada Fase 5 ini **tidak ada run dengan itemsets atau rules > 500**. Volume maksimum yang sukses adalah 411 itemsets dan 54 rules. Karena itu folder `_summary/full/` tidak dibuat dan tidak ada CSV penuh yang perlu di-commit.

### Validasi pembacaan Parquet penuh

Inspection Spark di dalam container (`spark-submit`, `local[*]`) memvalidasi count HDFS penuh terhadap `summary.json`:

| Run | Itemsets Parquet penuh | Rules Parquet penuh | Distribusi panjang | Hasil |
|---|---:|---:|---|---|
| `exp_s0p005_c0p40_r01` | 145 | 3 | len 1 = 122; len 2 = 23 | count cocok |
| `exp_s0p0025_c0p40_r01` | 411 | 8 | len 1 = 342; len 2 = 69 | count cocok |
| `exp_s0p0025_c0p20_r01` | 411 | 54 | len 1 = 342; len 2 = 69 | count cocok |

Skrip ekspor penuh juga diuji di container: untuk run 0.005/0.40, ekspor penuh menghasilkan 3 rules dan 145 itemsets (tanpa top-N), lalu part-file Spark digabungkan menjadi satu CSV. Test ini memakai `/tmp` container dan tidak menambah artefak ke `_summary/full/`.

### Agregat yang dihasilkan

| File | Isi |
|---|---|
| `experiment_runs.csv` | 24 run eksperimen; 23 sukses, P3 failed; `source` dan keberadaan `summary.json`/`_meta.json` diaudit |
| `tabel_utama.csv` | 24 baris; parameter, support count efektif, N, itemsets, rules, dan breakdown panjang |
| `tabel_kualitas_rule.csv` | 23 run sukses; lift min/median/max, confidence median, count lift > 1 dan lift ≥ 2 |
| `tabel_waktu.csv` | 11 skenario; median + min/max + jumlah observasi untuk setiap stage dan wall-clock |
| `top_rules.csv` | 20 rule global berbeda secara semantik, diurutkan lift menurun |
| `rare_strong_rules.csv` | 3 rule 0.005/0.40 + 8 rule 0.0025/0.40, termasuk support count absolut |
| `environment.json` | audit commit, branch, hash script/data, image + digest, versi runtime, host, partitions, dan N |

Breakdown panjang itemset pada grid utama konsisten: support 0.01 → 48 len-1 + 2 len-2; support 0.005 → 122 len-1 + 23 len-2; support 0.0025 → 342 len-1 + 69 len-2. Tidak ada itemset len ≥ 3.

### Catatan timing variance

- Timing internal `summary.json` menggunakan `time.time()` dan **tidak monotonic**. Anomali `write_hdfs=-0.064 s` pada P2 (`exp_s0p0025_c0p20_r01`) tetap dipertahankan sebagai bukti, bukan dihapus atau dipaksa menjadi positif.
- Wall-clock yang dipakai untuk perbandingan runtime berasal dari `_meta.json`, yang diukur runner dengan `time.monotonic()`/clock perf counter dan mencakup startup/shutdown Spark. Dua run Fase 1 tidak memiliki `_meta.json`, sehingga wall-clock mereka sengaja null dan `n_wall_clock` skenario 0.01/0.40 serta 0.01/0.20 adalah 2 dari 3 run.
- Rentang wall-clock menunjukkan variance cold-start dan urutan run: 0.005/0.20 = 24.913 s median [23.197–33.449], 0.0025/0.40 = 31.750 s [31.716–32.364], 0.0025/0.20 = 36.357 s [31.770–38.537], dan sensitivitas min_items=2 = 32.245 s [31.984–32.506]. Angka ini bukan benchmark produksi; JVM warm-up, cache OS/HDFS, dan urutan eksekusi memengaruhi hasil.

### Temuan ilmiah: rare but strong associations

- Baseline `0.01/0.40` menghasilkan **0 rules**.
- `0.005/0.40` menghasilkan **3 rules**, semuanya `confidence > 0.4`, dengan lift 3.993–4.191 dan support count absolut 1.545–2.347 basket.
- `0.0025/0.40` menghasilkan **8 rules**, semuanya `confidence > 0.4`, dengan lift 3.993–4.746 dan support count absolut 697–2.347 basket. Support count 697 hanya sedikit di atas batas efektif 690 basket pada support 0.0025.
- Detail antecedent, consequent, support, confidence, lift, dan support count absolut disimpan di `results/fpgrowth/_summary/rare_strong_rules.csv`.

**Temuan: menurunkan support menghasilkan rare but strong associations (conf > 0.4) yang tidak terdeteksi di baseline**

Interpretasi ini bersifat deskriptif: basket berasal dari panel 2.500 rumah tangga, item adalah `PRODUCT_ID`, dan Spark MLlib hanya menghasilkan consequent satu item. Lift bukan klaim kausalitas.

### Quick check Fase 0 (pra-Fase 6) — klarifikasi "rare but strong"

**a. Distribusi consequent pada rare rules.** Grup `consequent_ids` pada `association_rules.csv`:

| Run | Consequent unik | Jumlah rule |
|---|---|---:|
| `exp_s0p005_c0p40_r01` | hanya `1082185` (BANANAS) | 3 |
| `exp_s0p0025_c0p40_r01` | hanya `1082185` (BANANAS) | 8 |

**Tidak ada consequent lain.** Seluruh 11 rule instance ber-consequent BANANAS (`1082185`).

**b. Duplikasi semantik `rare_strong_rules.csv`.** Tiga antecedent (`866211` GRAPES WHITE, `1127831` STRAWBERRIES, `878996` GRAPES RED) muncul pada **dua** support (0.005 **dan** 0.0025), sehingga berkas berisi **11 rule instances** tetapi hanya **8 unique associations**. Ini **bukan konflik data**: nilai support/confidence/lift ketiganya identik di kedua skenario, jadi yang terduplikasi adalah baris, bukan temuan. Delapan antecedent unik:
`820165` (ORANGES NAVELS ALL), `866211` (GRAPES WHITE), `878996` (GRAPES RED), `901062` (APPLES GALA BULK&BAG), `909714` (APPLES GRANNY SMITH BULK&BAG), `1023720` (PEACHES YELLOW FLESH), `1024306` (CANTALOUPE WHOLE), `1127831` (STRAWBERRIES) — semua → BANANAS.

### Lima klarifikasi framing (revisi CATATAN Fase 5)

1. **Koreksi framing "rare but strong".** Bukan karena confidence rendah yang tersembunyi, tetapi karena **itemset support** di bawah 0.01 sehingga tidak pernah menjadi kandidat rule di baseline. *"Rule ini tidak dapat dihasilkan di baseline karena itemset antecedent+consequent gagal support threshold 0.01, meskipun confidence > 0.4. Ini mengonfirmasi minSupport sebagai gate pertama, bukan minConfidence."*

2. **Flag top-1/top-2 lift ≈ 34.** `PRODUCT_ID` 8090537 dan 8090521 adalah varian soft drinks kemasan yang secara semantik hampir identik. Lift 34 **bukan** cross-sell bisnis, tetapi **substitusi/duplikasi produk** — dicatat sebagai *interpretive limitation*.

3. **Highlight temuan fruit → bananas.** Seluruh 11 rule instance (`rare_strong_rules.csv`) ber-consequent BANANAS (`1082185`). Delapan antecedent unik adalah buah (apples gala, oranges, peaches, grapes white, cantaloupe, strawberries, apples granny, grapes red). Bananas berperan sebagai **hub/anchor fruit** pada data ini. Confidence 0.43–0.51, lift 3.99–4.75.

4. **Highlight `len_ge3 = 0` di SEMUA skenario.** Tidak ada itemset 3+ produk bahkan pada support 0.0025 (690 basket). **Pairwise dominance** — konsisten dengan 21,88% basket 1 item dan granularitas `PRODUCT_ID` (92.015 produk unik).

5. **Flag bias top-20.** Ke-20 top rules berasal dari `exp_s0p0025_c0p20_r01` karena lift sensitif terhadap support consequent. Ini matematis konsisten (bukan bug). Untuk interpretasi bisnis yang seimbang, gunakan panel fruit → bananas, bukan top-20 semata.

### Verifikasi integritas dan status akhir Fase 5

- `git diff --exit-code -- results/fpgrowth/baseline results/fpgrowth/confidence_02` → **kosong, exit 0**.
- `scripts/fpgrowth_analysis.py` tetap SHA-256 `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60`; `scripts/preprocess_data.py` dan `docker-compose.yml` tidak diubah.
- Semua CSV agregat Fase 5 berukuran kecil (masing-masing < 4,5 KB); tidak ada file `_summary/full/` dan tidak ada perubahan `.gitignore` yang diperlukan.
- `environment.json` mencatat Spark `3.5.6`, Scala `2.12.18`, Java `11.0.27`, Python container `3.8.10`, image Spark/Hadoop beserta digest, host i5-12450HX/12 logical CPU/RAM, `num_partitions=8`, serta N = 275.889 (dan 215.519 untuk min_items=2).

**Status Fase 5:** selesai. Fase 6 **belum dimulai** dan tetap menunggu konfirmasi terpisah.
