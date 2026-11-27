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
