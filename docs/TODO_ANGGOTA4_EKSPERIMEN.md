# TO-DO LIST ANGGOTA 4 — Eksperimen & Evaluasi FP-Growth

> **Prinsip:** Semua pekerjaan bersifat ADDITIVE. Tidak ada file lama yang dimodifikasi. Semua run baru memakai prefix `exp_` atau `sens_`. Urutan WAJIB dipatuhi: Fase 0 → 1 → 2 → 3 → 4 → 5 → 6 → 7.
>
> **Sumber kebenaran:** `docs/AUDIT_FPGROWTH_ANGGOTA4.md` (commit `2ffaf33`, 26 November 2026)
>
> **Dibuat oleh:** Anggota 4 — Eksperimen & Evaluasi

---

## Fase 0 — Pembekuan Baseline & Koordinasi

**Prasyarat:** Sudah `git pull`, working tree bersih.  
**Kriteria selesai:** Branch baru ada, hash tercatat, koordinasi tim terkonfirmasi.  
**Risiko:** Skip fase ini → eksperimen tidak traceable, baseline bisa tertimpa.

### To-Do

- [ ] **[WAJIB]** Verifikasi HEAD commit dan status working tree:
  ```powershell
  cd C:\Source-Code\python\bigdata-fp
  git log --oneline -5
  git status
  ```
  → Ekspektasi: HEAD = `2ffaf33`, working tree bersih. Jika berbeda → **STOP**, laporkan.

- [ ] **[WAJIB]** Buat branch kerja baru dari `2ffaf33`:
  ```powershell
  git checkout -b anggota-4-eksperimen
  git log --oneline -1
  ```
  → Ekspektasi: branch baru aktif, HEAD tetap `2ffaf33`.

- [ ] **[WAJIB]** Catat hash file kritis di dokumen pribadi:

  | File | Hash (dari audit) |
  |---|---|
  | `transaction_data.csv` | `3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476` |
  | `product.csv` | `7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949` |
  | `scripts/fpgrowth_analysis.py` | `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` |

  > **Verifikasi ulang hash lokal** (opsional tapi dianjurkan):
  ```powershell
  Get-FileHash data\raw\transaction_data.csv -Algorithm SHA256
  Get-FileHash data\raw\product.csv -Algorithm SHA256
  Get-FileHash scripts\fpgrowth_analysis.py -Algorithm SHA256
  ```
  → Jika hash berbeda dari audit → **STOP**, koordinasi dengan Anggota 1/3.

- [ ] **[WAJIB]** Commit `docs/AUDIT_FPGROWTH_ANGGOTA4.md` ke repo (saat ini untracked):
  ```powershell
  git add docs\AUDIT_FPGROWTH_ANGGOTA4.md
  git commit -m "docs: tambah audit Anggota 4 (read-only reference)"
  ```

- [ ] **[WAJIB]** Koordinasi dengan Anggota 3 — konfirmasi:
  - `fpgrowth_analysis.py` dibekukan selama eksperimen Anggota 4
  - Item = `PRODUCT_ID` string, bukan kategori
  - Consequent = selalu 1 item (batasan MLlib)
  - Baseline resmi: `0.01/0.4` → 50 itemsets, 0 rules

- [ ] **[WAJIB]** Koordinasi dengan Anggota 2 — konfirmasi HDFS tidak akan direset selama eksperimen

- [ ] **[NICE-TO-HAVE]** Buat `docs/CATATAN_ANGGOTA4.md` mencatat:
  - Commit eksperimen mulai dari mana
  - Hash dataset dan script
  - Kesepakatan tim yang sudah dikonfirmasi

**Checkpoint Fase 0:**
- ✅ Lanjut ke Fase 1 jika: branch ada, hash cocok, baseline file tidak berubah
- 🛑 STOP jika: hash file berbeda dari audit, ada file di `results/fpgrowth/baseline/` atau `confidence_02/` yang berubah

---

## Fase 1 — Verifikasi Lingkungan & Reproduksi Baseline

**Prasyarat:** Fase 0 selesai, Docker Desktop terinstal.  
**Kriteria selesai:** Dua run reproduksi menghasilkan 50/0 dan 50/2; baseline asli tidak tersentuh.  
**Risiko utama:** Docker daemon mati (saat audit kondisi ini terjadi); HDFS belum siap; `/tmp/python-packages` hilang setelah container restart.

### To-Do: Verifikasi Lingkungan

- [ ] **[WAJIB]** Nyalakan Docker Desktop, lalu verifikasi container aktif:
  ```powershell
  docker compose up -d
  docker compose ps
  ```
  → Ekspektasi: `hadoop-namenode`, `hadoop-datanode`, `bigdata-spark` semua `Up`.

- [ ] **[WAJIB]** Verifikasi konektivitas namenode dari container Spark:
  ```powershell
  docker exec bigdata-spark getent hosts namenode
  ```
  → Ekspektasi: ada IP yang resolve. Jika kosong → `docker compose restart`

- [ ] **[WAJIB]** Verifikasi HDFS siap dan output preprocessing ada:
  ```powershell
  docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed
  ```
  → Ekspektasi: ada `baskets` dan `cleaned_transactions`. Jika tidak ada → **STOP**, koordinasi Anggota 2 untuk re-run preprocessing.

- [ ] **[WAJIB]** Verifikasi ukuran/jumlah file Parquet baskets (sanity check):
  ```powershell
  docker exec hadoop-namenode hdfs dfs -ls /user/falah/processed/baskets
  docker exec hadoop-namenode hdfs dfs -count /user/falah/processed/baskets
  ```
  → Catat jumlah file part dan total bytes; simpan di catatan eksperimen.

- [ ] **[WAJIB]** Catat versi image container (satu kali, simpan ke `results/fpgrowth/_summary/environment.json` nanti):
  ```powershell
  docker inspect apache/hadoop:3.4.3 --format "{{.Id}}"
  docker inspect apache/spark:3.5.6 --format "{{.Id}}"
  docker exec bigdata-spark python3 --version
  docker exec bigdata-spark /opt/spark/bin/spark-submit --version
  ```

- [ ] **[WAJIB]** Pasang dependensi Python di container Spark (tiap session baru):
  ```bash
  docker exec -it bigdata-spark bash
  cd /opt/project
  python3 -m pip install --target /tmp/python-packages \
    numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
  export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"
  ```
  > ⚠️ `/tmp/python-packages` **hilang** saat container di-restart. Langkah ini wajib diulang setiap sesi baru.

### To-Do: Reproduksi Baseline

- [ ] **[WAJIB]** Jalankan reproduksi baseline (nama run `exp_repro_s0p010_c0p40_r01`, **bukan** `baseline`):
  ```bash
  # Dari dalam container, di /opt/project
  /opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
    --min-support 0.01 \
    --min-confidence 0.4 \
    --num-partitions 8 \
    --run-name exp_repro_s0p010_c0p40_r01
  ```
  → Ekspektasi: `frequent_itemsets: 50`, `association_rules: 0`
  → Output lokal: `results/fpgrowth/exp_repro_s0p010_c0p40_r01/`

- [ ] **[WAJIB]** Jalankan reproduksi confidence_02 (nama run `exp_repro_s0p010_c0p20_r01`):
  ```bash
  /opt/spark/bin/spark-submit --master local[*] scripts/fpgrowth_analysis.py \
    --min-support 0.01 \
    --min-confidence 0.2 \
    --num-partitions 8 \
    --run-name exp_repro_s0p010_c0p20_r01
  ```
  → Ekspektasi: `frequent_itemsets: 50`, `association_rules: 2`

- [ ] **[WAJIB]** Verifikasi hasil reproduksi cocok dengan artefak baseline:
  ```powershell
  # Bandingkan jumlah baris CSV itemset
  (Get-Content results\fpgrowth\exp_repro_s0p010_c0p40_r01\frequent_itemsets.csv).Count
  (Get-Content results\fpgrowth\baseline\frequent_itemsets.csv).Count
  # Ekspektasi: keduanya 51 (50 baris + 1 header)

  # Bandingkan summary.json
  Get-Content results\fpgrowth\exp_repro_s0p010_c0p40_r01\summary.json
  Get-Content results\fpgrowth\baseline\summary.json
  # Ekspektasi: frequent_itemsets=50, association_rules=0 pada kedua file
  ```

- [ ] **[WAJIB]** Verifikasi **hash CSV itemset** keempat run (2 reproduksi + 2 baseline). Audit mencatat kedua CSV itemset baseline **identik byte-for-byte**:
  ```
  SHA-256: 85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB
  ```
  ```powershell
  Get-FileHash results\fpgrowth\exp_repro_s0p010_c0p40_r01\frequent_itemsets.csv -Algorithm SHA256
  Get-FileHash results\fpgrowth\exp_repro_s0p010_c0p20_r01\frequent_itemsets.csv -Algorithm SHA256
  Get-FileHash results\fpgrowth\baseline\frequent_itemsets.csv -Algorithm SHA256
  Get-FileHash results\fpgrowth\confidence_02\frequent_itemsets.csv -Algorithm SHA256
  ```
  → Ekspektasi: **keempat hash = `85D036C1...E16BB`**. Jika salah satu berbeda → **STOP**, investigasi (kemungkinan urutan baris berbeda, beda jumlah itemset, atau data HDFS berubah). Catat hash aktual di `docs/CATATAN_ANGGOTA4.md`.

- [ ] **[WAJIB]** Verifikasi baseline asli tidak tersentuh:
  ```powershell
  git diff results\fpgrowth\baseline\
  git diff results\fpgrowth\confidence_02\
  ```
  → Ekspektasi: `git diff` kosong (tidak ada perubahan).

- [ ] **[NICE-TO-HAVE]** Catat wall-clock reproduksi:
  ```powershell
  $start = Get-Date
  docker exec bigdata-spark /opt/spark/bin/spark-submit --master local[*] `
    /opt/project/scripts/fpgrowth_analysis.py `
    --min-support 0.01 --min-confidence 0.4 `
    --num-partitions 8 `
    --run-name exp_repro_s0p010_c0p40_r01
  $elapsed = (Get-Date) - $start
  Write-Host "Wall-clock: $($elapsed.TotalSeconds) detik"
  ```

**Checkpoint Fase 1:**
- ✅ **TERPENUHI (27 November 2026):** `exp_repro_s0p010_c0p40_r01` menghasilkan 50/0 dan `exp_repro_s0p010_c0p20_r01` menghasilkan 50/2; baseline asli `git diff` kosong.
- ✅ Lanjut ke Fase 2 jika: 50/0 dan 50/2 terkonfirmasi, baseline asli `git diff` kosong
- 🛑 STOP dan investigasi jika: itemset bukan 50 (koordinasi Anggota 2 tentang HDFS), rules bukan 0/2 (cek parameter), baseline file berubah (rollback segera)
- 🛑 STOP jika: OOM atau Spark crash pada skenario 0.01 (catat error)

> **Status 27 November 2026:** environment Docker/HDFS terverifikasi, kedua run selesai tanpa OOM/timeout/crash, keempat hash itemset cocok dengan `85D036C184416130F223839A8099C25D4C19B43E547283318285D5AABF3E16BB`, dan wall-clock tercatat di `docs/CATATAN_ANGGOTA4.md`. **Fase 2 tetap belum dimulai dan menunggu konfirmasi terpisah.**

---

## Fase 2 — Buat Manifest Skenario & Runner Eksperimen

**Prasyarat:** Fase 1 selesai, reproduksi baseline terkonfirmasi.  
**Kriteria selesai:** Runner berjalan dengan satu skenario, menghasilkan `summary.json` + `_meta.json` + baris aggregate.  
**Risiko:** Runner salah nama run → overwrite baseline; path `--results-dir` relatif → output di tempat salah.

### To-Do: Buat Manifest Skenario

- [ ] **[WAJIB]** Buat folder `experiments/`:
  ```powershell
  New-Item -ItemType Directory -Path experiments
  ```

- [ ] **[WAJIB]** Buat file `experiments/fpgrowth_scenarios.csv` dengan isi berikut:
  > Path: `C:\Source-Code\python\bigdata-fp\experiments\fpgrowth_scenarios.csv`

  ```csv
  run_name,min_support,min_confidence,min_items_per_basket,num_partitions,repetition,note
  exp_repro_s0p010_c0p40_r01,0.010,0.40,1,8,1,reproduksi baseline
  exp_repro_s0p010_c0p40_r02,0.010,0.40,1,8,2,reproduksi baseline
  exp_repro_s0p010_c0p40_r03,0.010,0.40,1,8,3,reproduksi baseline
  exp_repro_s0p010_c0p20_r01,0.010,0.20,1,8,1,reproduksi confidence_02
  exp_repro_s0p010_c0p20_r02,0.010,0.20,1,8,2,reproduksi confidence_02
  exp_repro_s0p010_c0p20_r03,0.010,0.20,1,8,3,reproduksi confidence_02
  exp_s0p005_c0p40_r01,0.005,0.40,1,8,1,pilot support rendah
  exp_s0p005_c0p20_r01,0.005,0.20,1,8,1,pilot support rendah
  exp_s0p0025_c0p40_r01,0.0025,0.40,1,8,1,pilot support rendah
  exp_s0p0025_c0p20_r01,0.0025,0.20,1,8,1,pilot support rendah
  exp_s0p001_c0p40_r01,0.001,0.40,1,8,1,pilot support rendah - pantau OOM
  exp_s0p001_c0p20_r01,0.001,0.20,1,8,1,pilot support rendah - pantau OOM
  exp_s0p010_c0p50_r01,0.010,0.50,1,8,1,grid confidence
  exp_s0p010_c0p30_r01,0.010,0.30,1,8,1,grid confidence
  exp_s0p010_c0p10_r01,0.010,0.10,1,8,1,grid confidence
  exp_s0p005_c0p40_r02,0.005,0.40,1,8,2,grid support 2 rep
  exp_s0p005_c0p40_r03,0.005,0.40,1,8,3,grid support 3 rep
  exp_s0p005_c0p20_r02,0.005,0.20,1,8,2,grid support 2 rep
  exp_s0p005_c0p20_r03,0.005,0.20,1,8,3,grid support 3 rep
  exp_s0p0025_c0p40_r02,0.0025,0.40,1,8,2,grid support 2 rep
  exp_s0p0025_c0p40_r03,0.0025,0.40,1,8,3,grid support 3 rep
  exp_s0p0025_c0p20_r02,0.0025,0.20,1,8,2,grid support 2 rep
  exp_s0p0025_c0p20_r03,0.0025,0.20,1,8,3,grid support 3 rep
  sens_s0p005_c0p20_min2_r01,0.005,0.20,2,8,1,sensitivitas min_items=2
  sens_s0p005_c0p20_min2_r02,0.005,0.20,2,8,2,sensitivitas min_items=2
  ```
  > **Catatan:** Gunakan `0p` bukan `0.` di nama agar aman di shell/path.

### To-Do: Buat Runner

- [ ] **[WAJIB]** Buat `scripts/run_fpgrowth_experiments.py`
  > Path: `C:\Source-Code\python\bigdata-fp\scripts\run_fpgrowth_experiments.py`

  Script ini harus melakukan:
  1. **Preflight check**: Docker aktif, 3 container Up, namenode resolve dari Spark, HDFS baskets tersedia
  2. **Baca manifest** `experiments/fpgrowth_scenarios.csv`
  3. **Tolak run name terlarang**: `baseline`, `confidence_02`
  4. **Tolak run yang sudah ada** (folder output sudah ada di `results/fpgrowth/<run-name>/`)
  5. **Jalankan** `docker exec bigdata-spark /opt/spark/bin/spark-submit ...` per skenario
  6. **Tangkap** stdout, stderr, exit code, wall-clock
  7. **Timeout handling**: flag `--timeout-seconds` (**default `1800`** = 30 menit). Jalankan subprocess dengan `timeout=args.timeout_seconds`. Tangkap `subprocess.TimeoutExpired` → panggil `pkill -9 -f spark-submit` di container, lalu catat `status: "timeout"` (bukan crash biasa).
  8. **Tulis** `results/fpgrowth/<run-name>/_meta.json`:
     ```json
     {
       "run_name": "...",
       "command": "...",
       "timestamp_utc": "...",
       "git_commit": "...",
       "script_sha256": "...",
       "dataset_transaction_sha256": "3A685C07...",
       "dataset_product_sha256": "7ECBCEC4...",
       "spark_image": "...",
       "hostname": "...",
       "cpu_count": ...,
       "ram_bytes": ...,
       "status": "success | timeout | failed",
       "exit_code": ...,
       "timeout_seconds": ...,
       "wall_clock_seconds": ...,
       "stdout_tail": "...",
       "stderr_tail": "..."
     }
     ```
     > Aturan `status`: `success` bila exit code 0; `timeout` bila `TimeoutExpired`; `failed` untuk exit code non-zero lainnya.
  9. **Update** `results/fpgrowth/_summary/experiment_runs.csv` (append baris baru) dengan kolom `status` (`success`/`timeout`/`failed`). Run `timeout`/`failed` **tetap dicatat**, tidak dihapus.
  10. **Hentikan** loop jika `status != success` (dengan flag `--continue-on-error` untuk override)
  11. **Tidak mengubah** `fpgrowth_analysis.py`

- [ ] **[WAJIB]** Buat folder `results/fpgrowth/_summary/`:
  ```powershell
  New-Item -ItemType Directory -Path results\fpgrowth\_summary
  New-Item -ItemType Directory -Path results\fpgrowth\_summary\figures
  ```

- [ ] **[WAJIB]** Uji runner dengan satu skenario baru (misal `exp_repro_s0p010_c0p40_r02`):
  ```powershell
  python scripts\run_fpgrowth_experiments.py `
    --scenarios experiments\fpgrowth_scenarios.csv `
    --run exp_repro_s0p010_c0p40_r02 `
    --dry-run
  # Periksa output dry-run, baru hapus flag dan jalankan sungguhan
  ```

- [ ] **[WAJIB]** Verifikasi output runner:
  - `results/fpgrowth/exp_repro_s0p010_c0p40_r02/summary.json` ada dan berisi `frequent_itemsets: 50`
  - `results/fpgrowth/exp_repro_s0p010_c0p40_r02/_meta.json` ada dan berisi `exit_code: 0`, `wall_clock_seconds`
  - `results/fpgrowth/_summary/experiment_runs.csv` berisi baris baru

- [ ] **[WAJIB]** Uji bahwa runner menolak nama terlarang:
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run baseline
  # Ekspektasi: error "nama run terlarang", program berhenti
  ```

- [ ] **[WAJIB]** Uji penanganan timeout (simulasi dengan batas sangat kecil, tanpa perlu run sungguhan):
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_repro_s0p010_c0p40_r02 --timeout-seconds 5
  ```
  → Ekspektasi: runner **menangkap** `TimeoutExpired`, memanggil `pkill -9 -f spark-submit` di container, dan menulis `_meta.json` + baris `experiment_runs.csv` dengan `status: "timeout"` (bukan crash/traceback). Verifikasi `pkill` tidak menyisakan proses:
  ```powershell
  docker exec bigdata-spark bash -c "pgrep -f spark-submit || echo 'no spark-submit process'"
  ```

- [ ] **[NICE-TO-HAVE]** Buat `scripts/setup_container_deps.sh`:
  ```bash
  #!/bin/bash
  python3 -m pip install --target /tmp/python-packages \
    numpy==1.24.4 pandas==2.0.3 pytz python-dateutil six
  export PYTHONPATH="/tmp/python-packages:$PYTHONPATH"
  echo "Dependencies ready. PYTHONPATH=$PYTHONPATH"
  ```

**Checkpoint Fase 2:**
- ✅ Lanjut ke Fase 3 jika: satu skenario baru menghasilkan `summary.json` + `_meta.json` valid; runner menolak nama terlarang
- 🛑 STOP jika: runner menghasilkan run dengan nama yang sudah ada dan tidak ada guard; PYTHONPATH hilang di tengah jalan

---

## Fase 3 — Pilot Support Rendah

**Prasyarat:** Fase 2 selesai, runner berfungsi, dependensi container terpasang.  
**Kriteria selesai:** Batas bawah support yang aman ditetapkan berdasarkan hasil aktual.  
**Risiko utama:** OOM driver Spark (terutama pada support 0.001); `add_readable()` memproses seluruh result sebelum top-N.

### To-Do

- [ ] **[WAJIB]** Buka Spark UI di browser sebelum menjalankan pilot:
  - URL: `http://localhost:4041`
  - Pantau stage yang sedang berjalan, executors, storage

- [ ] **[WAJIB]** Jalankan Pilot P1 (`support=0.005, confidence=0.2`, 1 repetisi):
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_s0p005_c0p20_r01
  ```
  → Catat: wall-clock, `frequent_itemsets`, `association_rules`, `labeling` time, `collect_rules` time

- [ ] **[WAJIB]** Checkpoint P1: jika `frequent_itemsets > 50.000` atau wall-clock > 10 menit → **STOP**, tetapkan 0.005 sebagai batas bawah. Jika normal → lanjut P2.

- [ ] **[WAJIB]** Jalankan Pilot P2 (`support=0.0025, confidence=0.2`):
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_s0p0025_c0p20_r01
  ```

- [ ] **[WAJIB]** Checkpoint P2: jika wall-clock > 20 menit atau Spark UI menunjukkan GC overhead / shuffle spill → **STOP di P3**, dokumentasikan 0.0025 sebagai batas bawah.

- [ ] **[WAJIB]** Jalankan Pilot P3 (`support=0.001, confidence=0.2`) dengan timeout eksplisit:
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_s0p001_c0p20_r01 --timeout-seconds 1800
  ```
  → Jika berakhir `status: "timeout"`, ini **bukti sah** bahwa 0.001 di luar batas aman mesin ini (bukan crash acak). Catat di `docs/CATATAN_ANGGOTA4.md`.
  > ⚠️ Min count hanya 276 basket. Volume itemset bisa sangat besar. Pantau Spark UI dengan serius.
  > Jika proses terlihat hang dan ingin dihentikan manual (perintah bash di dalam container, **bukan** sub-expression PowerShell):
  ```powershell
  docker exec bigdata-spark bash -c "pkill -9 -f spark-submit"
  ```
  > Runner otomatis menjalankan `pkill` yang sama saat timeout — kill manual hanya untuk intervensi di luar runner.

- [ ] **[WAJIB]** Setelah pilot selesai, **tetapkan batas bawah support** dan dokumentasikan di `docs/CATATAN_ANGGOTA4.md`:
  ```
  Batas bawah aman: minSupport = X.XXXX
  Alasan: wall-clock / OOM / jumlah itemset
  Pilot yang gagal: jika ada, catat run_name dan symptom
  ```

- [ ] **[NICE-TO-HAVE]** Jalankan `support=0.005, confidence=0.4`:
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_s0p005_c0p40_r01
  ```

**Checkpoint Fase 3:**
- ✅ Lanjut ke Fase 4 jika: batas bawah ditetapkan, semua pilot yang selesai punya `summary.json` + `_meta.json`
- 🛑 STOP di P2 jika P3 diperkirakan OOM — jangan paksa; tulis keterbatasan
- 🛑 STOP seluruh Fase 3 jika P1 sudah OOM — berarti support 0.005 sudah tidak aman di mesin ini

---

## Fase 4 — Grid Utama & Repetisi

**Prasyarat:** Fase 3 selesai, batas bawah ditetapkan.  
**Kriteria selesai:** Semua skenario grid utama (support × confidence) punya minimal 1 run; skenario anchor (baseline support) punya 3 repetisi.  
**Risiko:** Container restart antara run → PYTHONPATH hilang; urutan run memengaruhi cache JVM.

### To-Do: Persiapan Grid

- [ ] **[WAJIB]** Tentukan grid final berdasarkan hasil pilot. Template grid minimum:

  | Support | Confidence | Rep | Note |
  |---:|---:|---:|---|
  | 0.010 | 0.50 | 1 | grid confidence |
  | 0.010 | 0.40 | 3 | anchor (reproduksi) |
  | 0.010 | 0.30 | 1 | grid confidence |
  | 0.010 | 0.20 | 3 | anchor (reproduksi) |
  | 0.010 | 0.10 | 1 | grid confidence |
  | 0.005 | 0.40 | 3 | grid support |
  | 0.005 | 0.20 | 3 | grid support |
  | 0.0025 | 0.40 | 3 | grid support (jika aman) |
  | 0.0025 | 0.20 | 3 | grid support (jika aman) |
  | 0.001 | 0.20 | 1 | indikatif (jika aman) |

- [ ] **[WAJIB]** Verifikasi `experiments/fpgrowth_scenarios.csv` sudah berisi semua run name grid final.

- [ ] **[WAJIB]** Verifikasi `PYTHONPATH` aktif sebelum grid dimulai:
  ```powershell
  docker exec bigdata-spark python3 -c "import pandas; print(pandas.__version__)"
  ```
  Jika error → pasang ulang deps.

### To-Do: Jalankan Grid

- [ ] **[WAJIB]** Jalankan grid **satu per satu** (tidak paralel), urutan dari support tinggi ke rendah:
  ```powershell
  python scripts\run_fpgrowth_experiments.py --run exp_s0p010_c0p50_r01
  python scripts\run_fpgrowth_experiments.py --run exp_s0p010_c0p30_r01
  python scripts\run_fpgrowth_experiments.py --run exp_s0p010_c0p10_r01
  # ... ulangi untuk setiap run name di manifest
  ```
  > **Atau** jalankan semua sekaligus dengan flag batch:
  ```powershell
  python scripts\run_fpgrowth_experiments.py --batch --skip-existing
  ```

- [ ] **[WAJIB]** Setiap kali support level berbeda dimulai, verifikasi Spark UI bersih (tidak ada job tergantung).

- [ ] **[WAJIB]** Validasi monotonicity setelah grid selesai:
  - Jumlah itemset TIDAK boleh menurun saat support diturunkan
  - Jumlah rules TIDAK boleh menurun saat confidence diturunkan (support tetap)
  - Itemset harus identik untuk semua confidence pada support yang sama

  ```powershell
  python -c "
  import json, pathlib
  runs = []
  for p in pathlib.Path('results/fpgrowth').glob('*/summary.json'):
      with open(p) as f:
          d = json.load(f)
      if d['run_name'].startswith(('exp_', 'sens_')):
          runs.append(d)
  for r in sorted(runs, key=lambda x: x['parameters']['min_support']):
      print(r['run_name'], r['data']['frequent_itemsets'], r['data']['association_rules'])
  "
  ```

- [ ] **[WAJIB]** Verifikasi baseline asli masih tidak berubah setelah grid selesai:
  ```powershell
  git diff results\fpgrowth\baseline\ results\fpgrowth\confidence_02\
  ```

**Checkpoint Fase 4:**
- ✅ Lanjut ke Fase 5 jika: semua skenario punya `summary.json` + `_meta.json`; monotonicity terpenuhi; baseline utuh
- 🛑 STOP jika: monotonicity dilanggar (bug serius — koordinasi Anggota 3)
- 🛑 Dokumentasikan (jangan hapus) run yang gagal; tandai `failed=true` di `experiment_runs.csv`

---

## Fase 5 — Agregasi Hasil & Pembacaan Parquet Penuh

**Prasyarat:** Fase 4 selesai, semua summary.json ada.  
**Kriteria selesai:** Semua tabel agregat ada di `results/fpgrowth/_summary/`; tidak ada angka dari CSV terpotong.  
**Risiko:** Menggunakan CSV untuk distribusi itemset padahal `total > top_n` → angka salah.

### To-Do: Buat Script Agregasi

- [ ] **[WAJIB]** Buat `scripts/aggregate_fpgrowth_results.py`:
  > Path: `C:\Source-Code\python\bigdata-fp\scripts\aggregate_fpgrowth_results.py`

  Script ini harus (di **host**, pakai pandas saja — bukan PySpark):
  1. Baca semua `results/fpgrowth/*/summary.json` (kecuali `baseline` dan `confidence_02` sebagai kolom referensi)
  2. Baca semua `results/fpgrowth/*/_meta.json`
  3. Hitung per run: `support_count = ceil(min_support × baskets_used)`
  4. Ekspor **`results/fpgrowth/_summary/experiment_runs.csv`**
  5. Ekspor **`results/fpgrowth/_summary/tabel_utama.csv`** (Tabel 1 dari audit H.5)
  6. Ekspor **`results/fpgrowth/_summary/tabel_kualitas_rule.csv`** (Tabel 2 dari audit H.5)
  7. Ekspor **`results/fpgrowth/_summary/tabel_waktu.csv`** (Tabel 3 dari audit H.5)

- [ ] **[WAJIB]** Jalankan agregasi:
  ```powershell
  python scripts\aggregate_fpgrowth_results.py
  ```

- [ ] **[WAJIB]** Untuk skenario dengan `frequent_itemsets > 500` atau `association_rules > 500` — baca dari Parquet HDFS, **bukan** CSV lokal.

  > ⚠️ **Jangan pakai heredoc (`python3 - <<'EOF'`)**. PowerShell tidak mendukung sintaks itu, dan `docker exec` tidak meneruskan stdin seperti shell POSIX. Pola yang benar: **tulis file script di host → `docker cp` ke container → jalankan dengan `spark-submit`.**

- [ ] **[WAJIB]** Buat `scripts/inspect_parquet_results.py` (dijalankan **di dalam container**, boleh import PySpark):
  > Path: `C:\Source-Code\python\bigdata-fp\scripts\inspect_parquet_results.py`

  Argumen CLI minimal:
  - `--run-name <run>` — nama run (wajib)
  - `--base-path hdfs://namenode:9000/user/falah/results/fpgrowth` — basis output HDFS
  - `--export-full-rules <path>` — opsional: tulis **seluruh** rules ke CSV (bukan top-N) di path host-mounted
  - `--export-full-itemsets <path>` — opsional: tulis seluruh itemsets ke CSV

  Perilaku:
  1. Baca `<base-path>/<run-name>/frequent_itemsets` dan `<base-path>/<run-name>/association_rules` sebagai Parquet.
  2. Cetak `count()` total itemsets dan rules, plus distribusi panjang itemset:
     ```python
     df.groupBy(F.size("items").alias("len")).count().orderBy("len").show()
     ```
  3. Jika `--export-full-rules` diisi, tulis **seluruh** rules (`coalesce(1).write.csv(..., header=True)`) ke path tersebut — bukan `top_n`.
  4. Jika `--export-full-itemsets` diisi, lakukan hal sama untuk itemsets.
  5. `spark.stop()` di blok `finally`.

- [ ] **[WAJIB]** Salin dan jalankan script inspeksi dari host (pola yang benar, tanpa heredoc):
  ```powershell
  # 1) Copy script ke container (idempoten, aman diulang)
  docker cp scripts\inspect_parquet_results.py bigdata-spark:/opt/project/scripts/inspect_parquet_results.py

  # 2) Jalankan di dalam container dengan spark-submit
  docker exec bigdata-spark /opt/spark/bin/spark-submit `
    --master local[*] `
    /opt/project/scripts/inspect_parquet_results.py `
    --run-name exp_s0p005_c0p20_r01
  ```

- [ ] **[WAJIB]** **Ekspor full rules per run** ke `results/fpgrowth/_summary/full/` untuk setiap skenario yang `association_rules > top_n` (default 500). Tanpa langkah ini, scatter plot di Fase 6 (cell 14) akan memakai data terpotong.
  ```powershell
  # Ulangi untuk SETIAP run yang total rules > 500
  docker cp scripts\inspect_parquet_results.py bigdata-spark:/opt/project/scripts/inspect_parquet_results.py

  docker exec bigdata-spark mkdir -p /opt/project/results/fpgrowth/_summary/full

  docker exec bigdata-spark /opt/spark/bin/spark-submit `
    --master local[*] `
    /opt/project/scripts/inspect_parquet_results.py `
    --run-name exp_s0p005_c0p20_r01 `
    --export-full-rules /opt/project/results/fpgrowth/_summary/full/rules_full_exp_s0p005_c0p20_r01.csv
  ```
  > Karena `results/` di-mount ke `/opt/project/results` (`docker-compose.yml`), CSV yang ditulis di dalam container **langsung muncul** di host. Tidak perlu `docker cp` balik.
  >
  > **Naming convention wajib:** `rules_full_<run_name>.csv`. Notebook Fase 6 akan mencari nama ini secara otomatis.
  >
  > Catatan: `coalesce(1).write.csv` menghasilkan **folder** berisi `part-*.csv`. Runner/agregasi harus meratakan (rename) menjadi satu file `rules_full_<run_name>.csv`, atau notebook membaca `glob("part-*.csv")`. Pilih satu konvensi dan konsisten.

- [ ] **[WAJIB]** Verifikasi bahwa setiap run dengan `association_rules > 500` punya file full-nya:
  ```powershell
  python -c "
  import json, pathlib
  for p in pathlib.Path('results/fpgrowth').glob('*/summary.json'):
      d = json.load(open(p))
      n = d['data']['association_rules']
      full = pathlib.Path('results/fpgrowth/_summary/full') / ('rules_full_' + d['run_name'] + '.csv')
      if n > 500:
          print(d['run_name'], n, 'FULL:', 'OK' if full.exists() else 'MISSING')
  "
  ```
  → Semua baris `MISSING` harus diselesaikan sebelum lanjut ke Fase 6.

- [ ] **[WAJIB]** Buat `results/fpgrowth/_summary/top_rules.csv`:
  - Baca `association_rules.csv` dari semua run (atau Parquet jika > 500 rules)
  - Ambil top-20 rule global berdasarkan lift
  - Kolom: `run_name`, `antecedent_ids`, `consequent_ids`, `antecedent_readable`, `support`, `confidence`, `lift`

- [ ] **[WAJIB]** Buat `results/fpgrowth/_summary/environment.json`:
  ```json
  {
    "audit_commit": "2ffaf33",
    "experiment_branch": "anggota-4-eksperimen",
    "script_sha256": "913070F9...",
    "dataset_transaction_sha256": "3A685C07...",
    "dataset_product_sha256": "7ECBCEC4...",
    "spark_image": "apache/spark:3.5.6",
    "spark_image_digest": "...",
    "hadoop_image": "apache/hadoop:3.4.3",
    "hadoop_image_digest": "...",
    "spark_version": "3.5.6",
    "python_version_container": "...",
    "host_os": "Windows 11",
    "host_cpu": "Intel Core i5-12450HX",
    "host_cpu_logical": 12,
    "host_ram_bytes": 12585784320,
    "num_partitions_used": 8,
    "n_baskets": 275889
  }
  ```

- [ ] **[NICE-TO-HAVE]** Hitung distribusi panjang itemset per skenario dari Parquet dan ekspor ke `tabel_utama.csv` kolom `len_1`, `len_2`, `len_ge3`.

**Checkpoint Fase 5:**
- ✅ Lanjut ke Fase 6 jika: semua tabel CSV ada di `_summary/`; **setiap run dengan `association_rules > 500` punya `_summary/full/rules_full_<run_name>.csv`**; tidak ada angka yang diambil dari CSV terpotong
- 🛑 STOP jika: `experiment_runs.csv` menunjukkan run dengan itemset count berbeda dari `summary.json` (data corruption)
- 🛑 STOP jika: ada baris `MISSING` pada verifikasi full-rules di atas (scatter plot Fase 6 akan salah)

---

## Fase 6 — Notebook Analisis

**Prasyarat:** Fase 5 selesai, semua tabel agregat di `_summary/` valid.  
**Kriteria selesai:** Notebook berjalan `Restart & Run All` tanpa error; semua tabel dan grafik terbentuk.  
**Risiko:** `jupyter` tidak ada di host Python 3.14 dan tidak ada di Docker Compose → perlu install dulu.

### To-Do: Setup Jupyter

- [ ] **[WAJIB]** Install `jupyter` di venv host (bukan global, bukan container):
  ```powershell
  python -m venv venv_nb
  .\venv_nb\Scripts\Activate.ps1
  pip install jupyter pandas numpy matplotlib seaborn
  ```
  > ⚠️ JANGAN install `pyspark` di venv ini. Notebook tidak butuh PySpark.

- [ ] **[WAJIB]** Buat folder `notebooks/`:
  ```powershell
  New-Item -ItemType Directory -Path notebooks
  ```

### To-Do: Buat Notebook

- [ ] **[WAJIB]** Buat `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` dengan struktur sel berikut:

  | Cell | Tipe | Konten Minimal |
  |---|---|---|
  | 1 | Markdown | Judul, commit, hash script/dataset, tanggal, nama anggota |
  | 2 | Markdown | Tujuan analisis dan 5 pertanyaan evaluasi |
  | 3 | Code | `import pandas, numpy, matplotlib, pathlib, json` — **NO PySpark** |
  | 4 | Markdown | Desain eksperimen, tabel skenario |
  | 5 | Code | Muat dan validasi `experiment_runs.csv` + semua `summary.json`. Muat rules: **prioritaskan** `results/fpgrowth/_summary/full/rules_full_<run>.csv` bila ada; fallback ke `association_rules.csv` per run bila total ≤ 500 (jangan pernah pakai CSV lokal bila total > 500). |
  | 6 | Code | Validasi integritas: N=275889 semua run, monotonicity check |
  | 7 | Code | **Tabel 1** — parameter vs volume (itemset, rule, breakdown panjang) |
  | 8 | Code | **Tabel 2** — kualitas rule (lift min/max/median, confidence median) |
  | 9 | Code | **Tabel 3** — waktu (fit, labeling, collect_rules, total; median ± range) |
  | 10 | Code | **Grafik 1** — itemset count vs minSupport, garis per panjang |
  | 11 | Code | **Grafik 2** — rule count vs minConfidence, garis per support |
  | 12 | Code | **Grafik 3** — runtime vs minSupport (median + min-max), skala log |
  | 13 | Code | **Grafik 4** — distribusi lift rule (boxplot per skenario) |
  | 14 | Code | **Grafik 5** — scatter support × confidence per rule, warna = lift. Sumber: data rules lengkap dari cell 5. Bila untuk suatu run hanya tersedia CSV terpotong (total > 500 dan `rules_full_*.csv` tidak ada) → **skip run itu dengan `warnings.warn`**, jangan plot dari data terpotong. |
  | 15 | Markdown | Interpretasi pengaruh support terhadap hasil |
  | 16 | Markdown | Interpretasi pengaruh confidence terhadap hasil |
  | 17 | Markdown | Trade-off cakupan vs kekuatan rule; rekomendasi parameter terbaik |
  | 18 | Code | **Tabel 4** — top rules global (dari `top_rules.csv`) |
  | 19 | Markdown | Interpretasi bisnis 2 rule yang ada; label ambigu; batasan |
  | 20 | Code | Ekspor semua tabel ke `_summary/` dan gambar ke `_summary/figures/` |
  | 21 | Markdown | Kesimpulan: jawab 5 pertanyaan evaluasi |
  | 22 | Markdown | Keterbatasan: single-node, single-consequent, panel 2500 HH, dll. |
  | 23 | Markdown | Lampiran: perintah, commit, environment, catatan kegagalan run |

- [ ] **[WAJIB]** Aturan keras di notebook:
  - Jangan hardcode angka hasil di markdown — gunakan f-string dari DataFrame
  - Gunakan `run_name` sebagai kunci join, bukan urutan baris
  - Bedakan **hasil terukur** dan **interpretasi**
  - Jangan menyebut `fit = waktu FP-Growth` tanpa kualifikasi
  - Semua angka laporan harus bisa ditelusuri ke `run_name` + `summary.json`

- [ ] **[WAJIB]** Jalankan `Restart & Run All` di lingkungan bersih — semua cell harus berhasil tanpa error.

- [ ] **[WAJIB]** Verifikasi checklist notebook (dari audit I.9):
  - [ ] Tidak ada angka hasil yang di-hardcode di markdown
  - [ ] Semua tabel bisa diregenerasi dari `_summary/` + `summary.json`
  - [ ] Counts dari `summary.json` divalidasi ulang
  - [ ] Perbedaan `min_items_per_basket` diberi penanda denominator berubah
  - [ ] Grafik waktu menyertakan satuan, jumlah rep, keterangan stage
  - [ ] Tidak ada klaim "fit = total FP-Growth" tanpa penjelasan
  - [ ] Tidak ada klaim kausalitas dari lift
  - [ ] Skenario gagal/timeout tetap ditampilkan
  - [ ] Kesimpulan menyebut single-node, single-consequent, item = PRODUCT_ID
  - [ ] `Restart & Run All` tanpa error

- [ ] **[NICE-TO-HAVE]** Ekspor notebook ke HTML:
  ```powershell
  jupyter nbconvert --to html notebooks\04_eksperimen_evaluasi_fpgrowth.ipynb
  ```

**Checkpoint Fase 6:**
- ✅ Lanjut ke Fase 7 jika: notebook bersih, semua tabel dan grafik terbentuk, `Restart & Run All` berhasil
- 🛑 Perbaiki dulu jika ada cell error, sebelum lanjut ke penulisan laporan

---

## Fase 7 — Penulisan Bagian Laporan & Review

**Prasyarat:** Fase 6 selesai, notebook bersih.  
**Kriteria selesai:** Bagian metodologi, hasil, pembahasan, keterbatasan selesai; review silang dengan Anggota 3 dan 5 dilakukan.

### To-Do: Penulisan

- [ ] **[WAJIB]** Tulis **Metodologi**:
  - Dataset: Dunnhumby, 275.889 basket, 92.015 produk unik
  - Definisi basket: `(household_key, BASKET_ID, DAY)`, item = `PRODUCT_ID`
  - 21,88% basket satu item (ikut penyebut N, tidak bisa membentuk rule)
  - FP-Growth via Spark MLlib 3.5.6, mode `local[*]`, single-node Docker
  - Batasan: consequent selalu 1 item (sumber: `AssociationRules.scala`)
  - Deskripsi skenario: tabel support × confidence × repetisi
  - Variabel dikendalikan: script hash, dataset hash, `num_partitions=8`

- [ ] **[WAJIB]** Tulis **Hasil** (tabel 1–5 dari notebook, referensikan ke `run_name`):
  - Tabel 1: parameter vs volume
  - Tabel 2: kualitas rule
  - Tabel 3: waktu (dengan label yang benar — bukan "fit = waktu FP-Growth")
  - Tabel 4: top rules
  - Tabel 5: sensitivitas `min_items`

- [ ] **[WAJIB]** Tulis **Pembahasan**:
  - Pengaruh support: H1 terbukti/tidak (dengan data)
  - Pengaruh confidence: H2 terbukti (itemset tidak berubah — wajib disebutkan)
  - Trade-off cakupan vs kekuatan (H3)
  - Titik infleksi support (H4)
  - **Fakta terverifikasi (bukan hipotesis):** Baseline `0.01/0.4 → 0 rules` adalah hasil **valid**, karena confidence kedua rule ≈ 0,239 < 0,4 (audit E.6, aritmetika terverifikasi).
  - **H5 (hipotesis dari audit H.2, harus dijawab dengan data eksperimen):** "Baseline `0.01/0.4` terlalu konservatif; confidence 0,2 sudah cukup untuk menghasilkan rule dengan lift > 2." → evaluasi: apakah data grid mendukung hipotesis ini? Jangan tulis sebagai fakta sebelum data membuktikannya.

- [ ] **[WAJIB]** Tulis **Keterbatasan**:
  - Single-node Docker, `local[*]`, bukan cluster sesungguhnya
  - Hanya 2.500 rumah tangga; basket tidak independen
  - Item = `PRODUCT_ID`; bukan kategori; label ambigu (8 produk "FLUID MILK WHITE ONLY")
  - Spark MLlib: consequent selalu 1 item
  - Tidak ada validasi bisnis / ground truth
  - Waktu sangat bergantung lingkungan; tidak bisa diklaim sebagai benchmark produksi

- [ ] **[WAJIB]** Review silang:
  - **Anggota 3**: konfirmasi kebenaran implementasi, parameter, dan atribusi kontribusi
  - **Anggota 5**: pastikan tabel dan grafik yang dikirim kompatibel dengan format laporan

- [ ] **[WAJIB]** Verifikasi setiap angka di laporan bisa dilacak ke `run_name` + file:
  ```
  Contoh klaim yang benar:
  "Support 0.01 menghasilkan 50 frequent itemset (run: exp_s0p010_c0p40_r01,
   summary.json: data.frequent_itemsets=50)"
  ```

- [ ] **[NICE-TO-HAVE]** Update `README.md` repo (koordinasi semua anggota):
  - Perbaiki folder yang disebutkan (`notebooks/`, `experiments/` sekarang ada)
  - Update status: bukan lagi "tahap persiapan"
  - Luruskan peran Anggota 3 vs 4

### To-Do: Commit & PR

- [ ] **[WAJIB]** Commit semua deliverable ke branch `anggota-4-eksperimen` (urutan commit penting, jangan digabung):
  ```powershell
  # Commit 1 (Fase 2): manifest + runner saja
  git add experiments\fpgrowth_scenarios.csv scripts\run_fpgrowth_experiments.py
  git commit -m "feat(anggota4): tambah manifest skenario dan runner eksperimen"

  # Commit 2 (Fase 5): script agregasi
  git add scripts\aggregate_fpgrowth_results.py scripts\inspect_parquet_results.py
  git commit -m "feat(anggota4): tambah script agregasi dan inspeksi Parquet"

  # Commit 3: CSV itemset dan rules per run eksperimen (untuk verifikasi ulang oleh Anggota 5 & reviewer)
  git add results\fpgrowth\exp_*\ results\fpgrowth\sens_*\ results\fpgrowth\_summary\full\
  git commit -m "results(anggota4): CSV itemset dan rules per run eksperimen"

  # Commit 4: hasil aggregate
  git add results\fpgrowth\_summary\experiment_runs.csv `
          results\fpgrowth\_summary\tabel_utama.csv `
          results\fpgrowth\_summary\tabel_kualitas_rule.csv `
          results\fpgrowth\_summary\tabel_waktu.csv `
          results\fpgrowth\_summary\top_rules.csv `
          results\fpgrowth\_summary\environment.json
  git commit -m "results(anggota4): aggregate summary, tabel utama, kualitas, waktu, top rules"

  # Commit 5: notebook dan gambar
  git add notebooks\
  git commit -m "notebook(anggota4): analisis eksperimen FP-Growth (04_eksperimen_evaluasi)"

  # Commit 6: dokumen
  git add docs\
  git commit -m "docs(anggota4): audit, catatan, dan environment.json"
  ```
  > ⚠️ **Jangan** pakai `git add results\fpgrowth\` tanpa filter — itu bisa ikut menambahkan Parquet/artifact tak terduga. Selalu pakai path spesifik seperti di atas.
  >
  > ⚠️ `git add results\fpgrowth\exp_*` sengaja **tidak** menyertakan `baseline/` dan `confidence_02/` — keduanya sudah ada di repo dan tidak boleh disentuh.

- [ ] **[WAJIB]** Buat PR dari `anggota-4-eksperimen` ke `main` setelah semua anggota setuju.

**Checkpoint Fase 7:**
- ✅ Selesai jika: semua deliverable ada, laporan terkonfirmasi, PR dibuat
- ✅ Acceptance checklist J.9 di audit dicentang semua

---

## Deliverables Final — Checklist

Berdasarkan audit I.8 dan tugas Anggota 4:

### File Wajib (Blocker)
- [ ] `experiments/fpgrowth_scenarios.csv` — manifest semua skenario
- [ ] `scripts/run_fpgrowth_experiments.py` — runner dengan preflight + metadata + `--timeout-seconds` + kolom `status`
- [ ] `scripts/inspect_parquet_results.py` — inspeksi Parquet HDFS + ekspor full rules/itemsets (pengganti heredoc)
- [ ] `scripts/aggregate_fpgrowth_results.py` — script agregasi summary.json → CSV
- [ ] `results/fpgrowth/_summary/experiment_runs.csv` — semua run, semua field, termasuk kolom `status` (`success`/`timeout`/`failed`)
- [ ] `results/fpgrowth/_summary/tabel_utama.csv` — Tabel 1 (parameter vs volume)
- [ ] `results/fpgrowth/_summary/tabel_kualitas_rule.csv` — Tabel 2 (lift/conf stats)
- [ ] `results/fpgrowth/_summary/tabel_waktu.csv` — Tabel 3 (timing per stage)
- [ ] `results/fpgrowth/_summary/top_rules.csv` — Tabel 4 (top rule global)
- [ ] `results/fpgrowth/_summary/environment.json` — metadata lingkungan
- [ ] `results/fpgrowth/_summary/full/rules_full_<run_name>.csv` — **wajib untuk setiap run dengan `association_rules > 500`** (sumber scatter plot lengkap)
- [ ] `notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb` — notebook analisis bersih
- [ ] Bagian laporan: **Metodologi** (skenario, parameter, batasan)
- [ ] Bagian laporan: **Hasil** (Tabel 1–5)
- [ ] Bagian laporan: **Pembahasan** (H1–H5; fakta 0,239 dipisah dari hipotesis H5)
- [ ] Bagian laporan: **Keterbatasan**

### File Nice-to-Have
- [ ] `results/fpgrowth/_summary/figures/itemset_vs_support.png`
- [ ] `results/fpgrowth/_summary/figures/rules_vs_confidence.png`
- [ ] `results/fpgrowth/_summary/figures/runtime_vs_support.png`
- [ ] `results/fpgrowth/_summary/figures/lift_distribution.png`
- [ ] `results/fpgrowth/_summary/figures/rule_scatter.png`
- [ ] `scripts/setup_container_deps.sh`
- [ ] `docs/CATATAN_ANGGOTA4.md`
### File Yang TIDAK BOLEH Berubah
- [ ] `scripts/fpgrowth_analysis.py` — hash harus tetap `913070F9...`
- [ ] `scripts/preprocess_data.py` — tidak diubah
- [ ] `docker-compose.yml` — tidak diubah
- [ ] `docker/hadoop/*.xml` — tidak diubah
- [ ] `results/fpgrowth/baseline/*` — `git diff` harus kosong
- [ ] `results/fpgrowth/confidence_02/*` — `git diff` harus kosong

---

## Urutan Eksekusi Cepat — Versi 1 Hari

Kalau waktu sangat terbatas, ini 10 langkah esensial:

```
1. [30 menit]  Fase 0: git checkout branch, verifikasi hash, koordinasi tim
2. [30 menit]  Fase 1a: docker up, cek HDFS, pasang deps container
3. [20 menit]  Fase 1b: 2 run reproduksi (exp_repro_s0p010_c0p40_r01 dan _c0p20_r01)
               → STOP total jika bukan 50/0 dan 50/2
4. [45 menit]  Fase 2: buat experiments/fpgrowth_scenarios.csv + run_fpgrowth_experiments.py
5. [60 menit]  Fase 3: pilot P1 (0.005) → pantau Spark UI → P2 (0.0025) → opsional P3
               → tetapkan batas bawah support
6. [90 menit]  Fase 4: grid utama — support {0.01, 0.005, 0.0025} × confidence {0.4, 0.2}
               minimal 1 rep each; 3 rep untuk support 0.01 (anchor)
7. [30 menit]  Fase 5: jalankan aggregate_fpgrowth_results.py → 4 tabel CSV di _summary/
8. [60 menit]  Fase 6: buat notebook minimal (cell 1–9 wajib: load data, validasi, 3 tabel,
               grafik itemset vs support, grafik rule vs confidence)
               → Restart & Run All harus bersih
9. [45 menit]  Fase 7a: tulis metodologi + hasil + keterbatasan untuk laporan
10. [30 menit] Fase 7b: commit semua ke branch, kirim ke Anggota 5
```

> **Total estimasi:** ~7,5 jam aktif (tidak termasuk waktu tunggu spark-submit).  
> Jika Spark-submit tiap run ~5 menit dan ada 15 run → tambah ~75 menit tunggu.  
> Prioritaskan: reproduksi → pilot → grid minimum → notebook minimum → laporan. Grafik dan repetisi ke-3 bisa dikerjakan belakangan.