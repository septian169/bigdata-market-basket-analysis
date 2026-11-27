"""Build notebooks/04_eksperimen_evaluasi_fpgrowth.ipynb (23 cells, sesuai TODO I.2 + brief).

Jalankan: .\\venv_nb\\Scripts\\python.exe scripts\\build_notebook_fase6.py
Binder ini memakai delimiter ''' agar isi sel (yang memakai \"\"\" untuk markdown dinamis) tidak bentrok.
"""
from pathlib import Path
import nbformat as nbf

nb = nbf.v4.new_notebook()
cells = []

def md(text):
    cells.append(nbf.v4.new_markdown_cell(text.strip("\n")))

def code(text):
    cells.append(nbf.v4.new_code_cell(text.strip("\n")))

# ==========================================================================
# CELL 1 — Judul + metadata
# ==========================================================================
md('''
# 04 — Eksperimen & Evaluasi FP-Growth (Market Basket Analysis)

**Proyek:** Big Data — FP-Growth Market Basket Analysis (Dunnhumby)
**Anggota:** 4 — Eksperimen & Evaluasi
**Branch eksperimen:** `anggota-4-eksperimen`
**Commit dokumen saat notebook dibuat:** `9e2f341` (`docs(anggota4): catat agregasi, timing variance, dan rare strong rules Fase 5`)
**Tanggal analisis:** 27 November 2026

## Metadata pembekuan (frozen reference)

| Artefak | Hash SHA-256 |
|---|---|
| `scripts/fpgrowth_analysis.py` | `913070F942C6B38FA4DF3FADB5362C8FB4A42B783DC8BB57D73B8FEF2DB29E60` |
| `data/raw/transaction_data.csv` | `3A685C0729CEF664D634486189F774518B84F53CDE7CBF701A5963238692B476` |
| `data/raw/product.csv` | `7ECBCEC41E0F1E5A51B43A359965CC50DC5586A2B900A378B64032750FEDC949` |
| Baseline commit audit | `2ffaf33621dd1864be2c11434d83a6f49704e748` (`2ffaf33`) |

**Lingkungan notebook:** berjalan di **host** (bukan cluster), hanya memakai
`pandas`/`numpy`/`matplotlib`/`seaborn`. **Tidak ada `import pyspark`** — notebook hanya membaca
artefak CSV/JSON yang sudah dihasilkan container Spark 3.5.6 (`local[*]`).
''')

# ==========================================================================
# CELL 2 — Tujuan + 5 pertanyaan evaluasi
# ==========================================================================
md('''
## Tujuan Analisis

Menggabungkan seluruh artefak terukur (`summary.json`, `_meta.json`, `experiment_runs.csv`,
`tabel_*.csv`, `top_rules.csv`, `rare_strong_rules.csv`) menjadi tabel dan grafik yang dapat
**diregenerasi ulang** tanpa angka hasil yang di-hardcode.

### 5 Pertanyaan Evaluasi

1. **P1 — Pengaruh minSupport terhadap volume & waktu.** Apakah menurunkan `minSupport` menaikkan
   jumlah frequent itemset dan memengaruhi waktu secara sistematis?
2. **P2 — Pengaruh minConfidence terhadap itemset vs rules.** Apakah `minConfidence` hanya
   memfilter rule (tanpa mengubah itemset) pada `minSupport` yang sama?
3. **P3 — Trade-off cakupan vs kekuatan rule.** Di titik parameter mana rule "layak" (lift
   tinggi & interpretable) muncul, dan berapa biaya waktu-nya?
4. **P4 — Pola bisnis utama.** Rule seperti apa yang dominan (consequent, antecedent, panjang
   itemset), dan mana yang benar-benar dapat ditafsirkan secara bisnis?
5. **P5 — Titik operasi yang direkomendasikan.** Parameter mana yang direkomendasikan untuk
   analisis bisnis lanjutan, dengan trade-off eksplisit?

> **Konvensi:** label **[TERUKUR]** = angka langsung dari artefak (selalu di sel kode, via
> f-string dari DataFrame). Label **[INTERPRETASI]** = pembacaan/penafsiran penulis, bukan fakta
> aritmetika. **Tidak ada klaim kausalitas dari nilai lift.**
''')

# ==========================================================================
# CELL 3 — Import
# ==========================================================================
code('''
import hashlib
import json
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import matplotlib
import matplotlib.pyplot as plt
import seaborn as sns
from IPython.display import display, Markdown

ROOT = Path.cwd()
if (ROOT / "results" / "fpgrowth" / "_summary").is_dir():
    pass
elif (ROOT.parent / "results" / "fpgrowth" / "_summary").is_dir():
    ROOT = ROOT.parent
else:
    raise RuntimeError("Tidak menemukan results/fpgrowth/_summary/. "
                       "Jalankan dari root repo atau folder notebooks/.")

SUMMARY_DIR = ROOT / "results" / "fpgrowth" / "_summary"
FULL_DIR = SUMMARY_DIR / "full"
FIG_DIR = SUMMARY_DIR / "figures"
FIG_DIR.mkdir(parents=True, exist_ok=True)

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 50)
pd.set_option("display.max_colwidth", 60)
matplotlib.rcParams["figure.dpi"] = 110
sns.set_theme(style="whitegrid", context="notebook")

print("pandas   ", pd.__version__)
print("numpy    ", np.__version__)
print("matplotlib", matplotlib.__version__)
print("ROOT      =", ROOT.relative_to(ROOT.parent) if ROOT.parent.name else ROOT.name)
print("SUMMARY_DIR =", SUMMARY_DIR.relative_to(ROOT))
''')

# ==========================================================================
# CELL 4 — Desain eksperimen (markdown table)
# ==========================================================================
md('''
## Desain Eksperimen

**Sumber data:** Dunnhumby `transaction_data.csv` → HDFS `/user/falah/processed/baskets`.
**Definisi basket:** `(household_key, BASKET_ID, DAY)`; item = `PRODUCT_ID` (string).
**Denominator (N)** diverifikasi per run di Cell 6: run `min_items_per_basket=1` memakai seluruh
basket; run `min_items_per_basket=2` memakai subset basket ≥2 item (**denominator berubah**).
Proporsi basket satu-item & jumlah produk unik adalah konteks preprocessing (dicetak dinamis di
Cell 5, **bukan** hasil eksperimen ini).
**Mesin:** Spark 3.5.6, `local[*]`, single-node Docker, `num_partitions=8`.

### Matriks skenario (grid utama + sensitivitas)

| minSupport | minConfidence | Repetisi | min_items | Tujuan |
|---:|---:|---:|---:|---|
| 0.010 | 0.50 | 1 | 1 | grid confidence |
| 0.010 | 0.40 | 3 | 1 | **anchor** (reproduksi baseline) |
| 0.010 | 0.30 | 1 | 1 | grid confidence |
| 0.010 | 0.20 | 3 | 1 | **anchor** (reproduksi confidence_02) |
| 0.010 | 0.10 | 1 | 1 | grid confidence |
| 0.005 | 0.40 | 3 | 1 | grid support |
| 0.005 | 0.20 | 3 | 1 | grid support |
| 0.0025 | 0.40 | 3 | 1 | grid support |
| 0.0025 | 0.20 | 3 | 1 | grid support |
| 0.005 | 0.20 | 2 | **2** | **sensitivitas min_items=2** (denominator berubah) |
| 0.001 | 0.20 | 1 | 1 | pilot, **failed (OOM)** — tetap ditampilkan |

Jumlah baris, status sukses/gagal, dan sumber data tiap run dicetak dari `experiment_runs.csv`
pada Cell 5 dan divalidasi pada Cell 6. Baris uji timeout runner (`exp_test_timeout`, Fase 2)
sudah dipindahkan ke `_test_evidence.csv` (Fase 5) dan **bukan** run eksperimen.

### Variabel yang dikendalikan
- `scripts/fpgrowth_analysis.py` dibekukan (SHA-256 `913070F9…`).
- Dataset `transaction_data.csv` / `product.csv` dibekukan (hash di Cell 1).
- `num_partitions=8` pada semua run; run dijalankan **berurutan** (satu per satu).

### Batasan struktural
- Consequent association rule **selalu satu item** (batasan Spark MLlib `AssociationRules`).
- Item = `PRODUCT_ID`, bukan kategori; label produk bisa ambigu (mis. beberapa
  `FLUID MILK WHITE ONLY`).
- Sebagian besar basket hanya berisi satu item (proporsi di preprocessing) sehingga tidak dapat
  membentuk rule.
''')

# ==========================================================================
# CELL 5 — Load experiment_runs + summary.json + _meta.json + rules
# ==========================================================================
code('''
# 5a. Aggregat run (satu baris per run, kunci = run_name)
runs = pd.read_csv(SUMMARY_DIR / "experiment_runs.csv", dtype={"run_name": str})
runs["run_name"] = runs["run_name"].astype(str)
assert runs["run_name"].is_unique, "run_name harus unik (kunci join)"
# Kolom penanda berikut dihitung ULANG dari file summary.json/_meta.json (authoritative),
# jadi kolom versi aggregate CSV dibuang agar tidak bentrok saat merge.
for _c in ["summary_present", "meta_present"]:
    if _c in runs.columns:
        runs = runs.drop(columns=[_c])
print(f"experiment_runs.csv: {len(runs)} baris | "
      f"success={(runs['status']=='success').sum()} | "
      f"failed={(runs['status']=='failed').sum()}")

# 5b. summary.json + _meta.json per folder run (dipindai, bukan diasumsikan ada)
summary_records, meta_records = [], []
for d in sorted((ROOT / "results" / "fpgrowth").iterdir()):
    if not d.is_dir() or d.name.startswith("_"):
        continue
    sp, mp = d / "summary.json", d / "_meta.json"
    if sp.exists():
        with open(sp, encoding="utf-8") as f:
            s = json.load(f)
        summary_records.append({
            "run_name": s.get("run_name", d.name),
            "sum_baskets_total": s["data"]["baskets_total"],
            "sum_baskets_used": s["data"]["baskets_used"],
            "sum_frequent_itemsets": s["data"]["frequent_itemsets"],
            "sum_association_rules": s["data"]["association_rules"],
            **{f"t_{k}": v for k, v in s.get("timing_seconds", {}).items()},
            "summary_present": True,
        })
    if mp.exists():
        with open(mp, encoding="utf-8") as f:
            m = json.load(f)
        meta_records.append({
            "run_name": m.get("run_name", d.name),
            "meta_status": m.get("status"),
            "meta_exit_code": m.get("exit_code"),
            "meta_wall_clock_seconds": m.get("wall_clock_seconds"),
            "meta_timestamp_utc": m.get("timestamp_utc"),
            "meta_git_commit": m.get("git_commit"),
            "meta_present": True,
        })
summ = pd.DataFrame(summary_records)
meta = pd.DataFrame(meta_records)

# run_name adalah satu-satunya kunci join (bukan urutan baris)
per_run = (runs.merge(summ, on="run_name", how="left", validate="one_to_one", suffixes=("", "_summ"))
               .merge(meta, on="run_name", how="left", validate="one_to_one"))
print(f"per_run setelah join: {len(per_run)} baris, kolom={per_run.shape[1]}")
print(f"  summary_present=True : {int(per_run['summary_present'].fillna(False).astype(bool).sum())}")
print(f"  meta_present=True    : {int(per_run['meta_present'].fillna(False).astype(bool).sum())}")

# 5c. Rules lengkap per run — PRIORITASKAN rules_full_*.csv, fallback CSV lokal HANYA bila <= TOP_N
TOP_N = 500
full_exports = sorted(FULL_DIR.glob("rules_full_*.csv")) if FULL_DIR.is_dir() else []
print(f"\\n[FULL] file 'rules_full_*.csv' ditemukan: {len(full_exports)}")

rules_frames, rules_coverage, FULL_AVAILABLE = [], [], set()
for p in full_exports:
    rn = p.stem.replace("rules_full_", "")
    df = pd.read_csv(p); df["run_name"] = rn; df["source_file"] = f"full:{p.name}"
    rules_frames.append(df); FULL_AVAILABLE.add(rn)

for _, row in per_run.iterrows():
    rn = row["run_name"]
    n_total = row.get("association_rules")
    n_total = 0 if pd.isna(n_total) else int(n_total)
    if n_total == 0:
        rules_coverage.append({"run_name": rn, "n_total": 0, "n_loaded": 0,
                               "source": "none", "complete": True}); continue
    if rn in FULL_AVAILABLE:
        d = pd.read_csv(FULL_DIR / f"rules_full_{rn}.csv"); d["run_name"] = rn
        d["source_file"] = f"full:rules_full_{rn}.csv"
        rules_frames.append(d)
        rules_coverage.append({"run_name": rn, "n_total": n_total, "n_loaded": len(d),
                               "source": "rules_full", "complete": len(d) == n_total}); continue
    local_csv = ROOT / "results" / "fpgrowth" / rn / "association_rules.csv"
    if n_total <= TOP_N and local_csv.exists():
        d = pd.read_csv(local_csv); d["run_name"] = rn
        d["source_file"] = "local:association_rules.csv"
        rules_frames.append(d)
        rules_coverage.append({"run_name": rn, "n_total": n_total, "n_loaded": len(d),
                               "source": "local_csv", "complete": len(d) == n_total})
        if len(d) != n_total:
            warnings.warn(f"{rn}: summary={n_total} rules tapi CSV lokal {len(d)} baris (terpotong).")
        continue
    warnings.warn(f"{rn}: {n_total} rules > TOP_N={TOP_N} dan rules_full_*.csv tidak ada "
                  f"-> DILEWATI (tidak memakai CSV terpotong).")
    rules_coverage.append({"run_name": rn, "n_total": n_total, "n_loaded": 0,
                           "source": "skipped_truncated", "complete": False})

coverage = pd.DataFrame(rules_coverage)
rules = pd.concat(rules_frames, ignore_index=True) if rules_frames else pd.DataFrame(
    columns=["run_name", "antecedent_ids", "consequent_ids", "support", "confidence", "lift", "source_file"])

missing = set(per_run["run_name"]) - set(coverage["run_name"])
assert not missing, f"run belum tercakup di coverage: {missing}"
print(f"\\nRules gabungan: {len(rules)} baris dari {rules['run_name'].nunique()} run")
print("Coverage per sumber:")
print(coverage.groupby("source")["run_name"].count().rename("n_run").to_string())
if not FULL_AVAILABLE:
    print(f"\\nDISCLAIMER: tidak ada rules_full_*.csv (tidak ada run > {TOP_N} rules). "
          "Semua rules dimuat dari association_rules.csv lokal yang lengkap untuk run tersebut.")

# 5d. Konteks dataset (statis dari preprocessing/Anggota 2 — BUKAN hasil eksperimen ini)
N_BASKET_1, N_BASKET_2 = 275889, 215519
PCT_1_ITEM, N_PRODUK_UNIK = 0.2188, 92015
display(Markdown(
    f"> **Konteks dataset (preprocessing — statis, bukan hasil run ini):** "
    f"N = {N_BASKET_1:,} basket (min_items=1), N = {N_BASKET_2:,} (min_items=2, "
    f"denominator berubah); ≈{PCT_1_ITEM*100:.2f}% basket hanya 1 item; "
    f"{N_PRODUK_UNIK:,} PRODUCT_ID unik."
))
''')

# ==========================================================================
# CELL 6 — Validasi integritas
# ==========================================================================
code('''
# 6. Validasi integritas: N, duplikasi kunci, monotonicity, konsistensi count, hash itemset
checks = []

mi1 = per_run[per_run["min_items_per_basket"] == 1]
n1 = sorted(mi1["baskets_used"].dropna().unique().tolist())
checks.append(("N (baskets_used) min_items=1 seragam = 275889", n1 == [275889], f"nilai unik: {n1}"))

mi2 = per_run[per_run["min_items_per_basket"] == 2]
n2 = sorted(mi2["baskets_used"].dropna().unique().tolist())
checks.append(("N (baskets_used) min_items=2 seragam = 215519 (denominator berubah)",
               n2 == [215519], f"nilai unik: {n2}"))

checks.append(("run_name unik di experiment_runs.csv", bool(runs["run_name"].is_unique),
               f"{len(runs)} baris"))

# Count summary.json == aggregate csv (bila summary ada)
m = per_run.dropna(subset=["sum_frequent_itemsets"]).copy()
eq_i = bool((m["sum_frequent_itemsets"] == m["frequent_itemsets"].astype(float)).all())
eq_r = bool((m["sum_association_rules"] == m["association_rules"].astype(float)).all())
checks.append(("frequent_itemsets summary.json == aggregate csv", eq_i, f"{len(m)} run dibandingkan"))
checks.append(("association_rules summary.json == aggregate csv", eq_r, f"{len(m)} run dibandingkan"))

# rules dimuat == summary (coverage complete)
cov_ok = coverage.merge(per_run[["run_name"]], on="run_name", how="left")
cov_ok = cov_ok[cov_ok["complete"]]
checks.append(("rules dimuat == summary.association_rules (coverage complete)",
               bool((cov_ok["n_loaded"] == cov_ok["n_total"]).all()), f"{len(cov_ok)} run complete"))

# Monotonicity itemset: support turun -> itemset tidak turun (tiap level confidence)
mono_ok = True
mono_detail = []
for conf in sorted(per_run.loc[per_run["min_items_per_basket"] == 1, "min_confidence"].dropna().unique()):
    sub = (per_run[(per_run["min_items_per_basket"] == 1) & (per_run["min_confidence"] == conf)
                   & (per_run["status"] == "success")]
           .groupby("min_support", as_index=False)["frequent_itemsets"].max()
           .sort_values("min_support", ascending=False))
    if len(sub) < 2:
        continue
    ok = bool((np.diff(sub["frequent_itemsets"].values) >= 0).all())
    mono_ok &= ok
    mono_detail.append({c: v for c, v in zip(sub["min_support"], sub["frequent_itemsets"])})
checks.append(("monotonicity itemset (support down -> itemset up)", mono_ok,
               f"conf level dicek: {len(mono_detail)}"))

# Itemset identik (count) untuk support sama lintas confidence
ident_rows = []
for sup in sorted(per_run.loc[per_run["min_items_per_basket"] == 1, "min_support"].dropna().unique()):
    sub = per_run[(per_run["min_items_per_basket"] == 1) & (per_run["min_support"] == sup)
                  & (per_run["status"] == "success")]
    if len(sub) < 2:
        continue
    ident_rows.append({"min_support": sup, "n_run_conf": len(sub),
                       "itemset_counts": ",".join(str(int(x)) for x in sorted(sub["frequent_itemsets"].unique())),
                       "identical": sub["frequent_itemsets"].nunique() == 1})
ident_df = pd.DataFrame(ident_rows)

# SHA-256 itemset (set-of-rows) lintas confidence — bukti H2 di tingkat isi
def _h(path):
    d = pd.read_csv(path).sort_values(list(pd.read_csv(path).columns)).reset_index(drop=True)
    return hashlib.sha256(d.to_csv(index=False, lineterminator="\\n").encode("utf-8")).hexdigest().upper()

hash_rows = []
for sup in sorted(per_run.loc[per_run["min_items_per_basket"] == 1, "min_support"].dropna().unique(),
                  reverse=True):
    sub = per_run[(per_run["min_items_per_basket"] == 1) & (per_run["min_support"] == sup)
                  & (per_run["status"] == "success")]
    hashes = []
    for c in sorted(sub["min_confidence"].unique(), reverse=True):
        rn = sub.loc[sub["min_confidence"] == c, "run_name"].iloc[0]
        p = ROOT / "results" / "fpgrowth" / rn / "frequent_itemsets.csv"
        if p.exists():
            hashes.append(_h(p))
    if not hashes:
        continue
    hash_rows.append({"min_support": sup, "n_conf_level": len(hashes),
                      "n_unique_hash": len(set(hashes)), "sha256_setrows": hashes[0],
                      "identical": len(set(hashes)) == 1,
                      "conf_levels": ", ".join(f"{c:g}" for c in sorted(sub["min_confidence"].unique(), reverse=True))})
hash_df = pd.DataFrame(hash_rows)

checks.append(("itemset count identik lintas confidence per support",
               bool(ident_df["identical"].all()) if len(ident_df) else True,
               f"{len(ident_df)} support dicek"))
checks.append(("SHA-256 itemset (set-of-rows) identik lintas confidence per support",
               bool(hash_df["identical"].all()) if len(hash_df) else True,
               f"{len(hash_df)} support dicek"))

failed_runs = per_run[per_run["status"] == "failed"][["run_name", "exit_code", "min_support"]]
checks.append(("run failed (P3 OOM) tetap tercatat", len(failed_runs) >= 1, f"{len(failed_runs)} run failed"))

chk_df = pd.DataFrame(checks, columns=["check", "pass", "detail"])
print("=== VALIDASI INTEGRITAS [TERUKUR] ===")
print(chk_df.to_string(index=False))
print("\\n=== ITEMSET IDENTIK LINTAS CONFIDENCE (count) ===")
print(ident_df.to_string(index=False))
print("\\n=== HASH SHA-256 ITEMSET (set-of-rows) — bukti H2 untuk Cell 16 ===")
print(hash_df[["min_support", "n_conf_level", "n_unique_hash", "sha256_setrows", "identical"]].to_string(index=False))
print("\\n=== RUN FAILED (tetap ditampilkan) ===")
print(failed_runs.to_string(index=False))

assert chk_df["pass"].all(), "Ada check integritas GAGAL — hentikan analisis."
''')

# ==========================================================================
# CELL 7 — Tabel 1: parameter vs volume
# ==========================================================================
code('''
# 7. Tabel 1 — parameter vs volume (itemset, rules, breakdown panjang)
#    breakdown panjang dari tabel_utama.csv (Fase 5, dihitung dari Parquet penuh)
tabel_utama = pd.read_csv(SUMMARY_DIR / "tabel_utama.csv", dtype={"run_name": str})

t1 = (tabel_utama
      .merge(per_run[["run_name", "meta_wall_clock_seconds"]], on="run_name", how="left")
      [["run_name", "status", "min_support", "support_count", "min_confidence",
        "min_items_per_basket", "baskets_used", "frequent_itemsets",
        "len_1", "len_2", "len_ge3", "association_rules", "meta_wall_clock_seconds"]]
      .sort_values(["min_items_per_basket", "min_support", "min_confidence", "run_name"],
                   ascending=[True, False, False, True]).reset_index(drop=True))
t1["denominator"] = np.where(t1["min_items_per_basket"] == 1, "N=275,889", "N=215,519 (BERUBAH)")

print("=== TABEL 1 — Parameter vs Volume [TERUKUR] ===")
print(t1.to_string(index=False, na_rep="—"))

n_ge3 = int(pd.to_numeric(t1["len_ge3"], errors="coerce").fillna(0).sum())
print(f"\\n[TERUKUR] Total len_ge3 di SEMUA run sukses = {n_ge3}")
print("[INTERPRETASI] Tidak ada itemset 3+ produk pada seluruh grid — pola murni pairwise (lihat Cell 20).")

t1_grid = (t1[(t1["min_items_per_basket"] == 1) & (t1["status"] == "success")]
           .drop_duplicates(subset=["min_support", "min_confidence"], keep="first")
           .sort_values(["min_support", "min_confidence"], ascending=[False, False]))
print("\\n=== TABEL 1a — Skenario unik (grid utama, min_items=1) ===")
print(t1_grid[["min_support", "min_confidence", "frequent_itemsets", "len_1", "len_2",
               "len_ge3", "association_rules", "run_name"]].to_string(index=False))
''')

# ==========================================================================
# CELL 8 — Tabel 2: kualitas rule
# ==========================================================================
code('''
# 8. Tabel 2 — kualitas rule (lift min/median/max, conf median, lift>1, lift>=2)
tabel_kualitas = pd.read_csv(SUMMARY_DIR / "tabel_kualitas_rule.csv", dtype={"run_name": str})

t2 = (tabel_kualitas
      [["run_name", "min_support", "min_confidence", "min_items_per_basket",
        "association_rules", "lift_min", "lift_median", "lift_max",
        "confidence_median", "lift_gt_1_count", "lift_ge_2_count"]]
      .sort_values(["min_items_per_basket", "min_support", "min_confidence", "run_name"],
                   ascending=[True, False, False, True]).reset_index(drop=True))

# Validasi ulang dari rules mentah (hanya run coverage complete)
recount = (rules.groupby("run_name")
           .agg(lift_median_loaded=("lift", "median"),
                lift_max_loaded=("lift", "max"),
                conf_median_loaded=("confidence", "median"))
           .reset_index())
comp = t2.merge(recount, on="run_name", how="left").dropna(subset=["lift_median_loaded"])
comp_ok = bool(np.allclose(comp["lift_median"], comp["lift_median_loaded"], rtol=1e-9, atol=1e-12))
print(f"[VALIDASI] lift_median agregat == hitung ulang dari rules: {comp_ok} ({len(comp)} run)")

print("\\n=== TABEL 2 — Kualitas Rule [TERUKUR] ===")
print(t2.to_string(index=False, na_rep="—"))

t2_grid = (t2[(t2["min_items_per_basket"] == 1) & (t2["association_rules"] > 0)]
           .groupby(["min_support", "min_confidence"], as_index=False)
           .agg(n_rep=("run_name", "nunique"),
                rules_median=("association_rules", "median"),
                lift_median=("lift_median", "median"),
                lift_max=("lift_max", "max"),
                conf_median=("confidence_median", "median"),
                lift_ge_2_median=("lift_ge_2_count", "median"))
           .sort_values(["min_support", "min_confidence"], ascending=[False, False]))
print("\\n=== TABEL 2a — Ringkasan skenario dengan rules>0 (median lintas rep) ===")
print(t2_grid.to_string(index=False, na_rep="—"))
''')

# ==========================================================================
# CELL 9 — Tabel 3: waktu
# ==========================================================================
code('''
# 9. Tabel 3 — waktu per stage (median + IQR), n_internal vs n_wall_clock
#    n_internal = jumlah summary.json (time.time, non-monotonic)
#    n_wall_clock = jumlah _meta.json (runner monotonic, termasuk startup)
tabel_waktu = pd.read_csv(SUMMARY_DIR / "tabel_waktu.csv")

def iqr(med, lo, hi):
    return "—" if pd.isna(med) else f"{med:.2f} [{lo:.2f}–{hi:.2f}]"

def col(prefix):
    return [iqr(*r) for r in tabel_waktu[[f"{prefix}_median_seconds", f"{prefix}_min_seconds",
                                         f"{prefix}_max_seconds"]].itertuples(index=False, name=None)]

t3 = pd.DataFrame({
    "min_support": tabel_waktu["min_support"],
    "min_confidence": tabel_waktu["min_confidence"],
    "min_items": tabel_waktu["min_items_per_basket"],
    "status": tabel_waktu["status"],
    "n_runs": tabel_waktu["n_runs_total"],
    "n_internal": tabel_waktu["n_internal_timing"],
    "n_wall_clock": tabel_waktu["n_wall_clock"],
    "prepare_s": col("prepare"),
    "fit_s": col("fit"),
    "labeling_s": col("labeling"),
    "collect_rules_s": col("collect_rules"),
    "write_hdfs_s": col("write_hdfs"),
    "internal_total_s": col("total"),
    "wall_clock_s": col("wall_clock"),
}).sort_values(["min_items", "min_support", "min_confidence"],
               ascending=[True, False, False]).reset_index(drop=True)

print("=== TABEL 3 — Waktu per Stage: median [min–max] dalam DETIK [TERUKUR] ===")
print("(rentang = antar observasi minimal & maksimal pada skenario yang sama)")
print(t3.to_string(index=False, na_rep="—"))

print(
    "\\nFOOTNOTE WAJIB:\\n"
    "- 'fit_s' = waktu Spark MLlib FPGrowth.fit() SAJA. BUKAN total FP-Growth end-to-end.\\n"
    "  Total pipeline ada di kolom 'internal_total_s' "
    "(prepare+fit+labeling+collect_rules+write_hdfs).\\n"
    "- 'wall_clock_s' diukur runner dengan time.monotonic(), mencakup startup/shutdown Spark, "
    "cold start JVM, I/O HDFS. Untuk perbandingan relatif, BUKAN benchmark produksi.\\n"
    "- Timing internal (summary.json) pakai time.time() NON-MONOTONIC; write_hdfs bisa negatif "
    "(nyata: exp_s0p0025_c0p20_r01 = -0.064 s) dan dipertahankan sebagai bukti.\\n"
    "- n_wall_clock < n_runs untuk 0.010/0.40 & 0.010/0.20 karena Fase 1 (r01) tidak punya _meta.json."
)
print("\\nSatuan: seluruh kolom waktu dalam DETIK (s).")
meta_mask = per_run["meta_present"].fillna(False).astype(bool)
print(f"Run tanpa _meta.json (wall-clock null): {int((~meta_mask).sum())}")
print(per_run.loc[~meta_mask, ["run_name", "min_support", "min_confidence"]].to_string(index=False))
''')

# ==========================================================================
# CELL 10 — Grafik 1: itemset vs minSupport
# ==========================================================================
code('''
# 10. Grafik 1 — itemset count vs minSupport, garis per panjang (len_1, len_2, len_ge3=0)
g1 = (tabel_utama[(tabel_utama["status"] == "success") & (tabel_utama["min_items_per_basket"] == 1)]
      .groupby("min_support", as_index=False)
      .agg(len_1=("len_1", "max"), len_2=("len_2", "max"),
           len_ge3=("len_ge3", "max"), total=("frequent_itemsets", "max"))
      .sort_values("min_support"))

fig, ax = plt.subplots(figsize=(8.5, 5))
ax.plot(g1["min_support"], g1["total"], "o-", lw=2.2, color="#1f4e79", label="Total itemset")
ax.plot(g1["min_support"], g1["len_1"], "s--", color="#2a9d8f", label="len_1 (produk tunggal)")
ax.plot(g1["min_support"], g1["len_2"], "^--", color="#e76f51", label="len_2 (pasangan)")
ax.plot(g1["min_support"], g1["len_ge3"], "x:", color="#6a4c93", ms=10,
        label="len_ge3 (3+ produk) = 0 di SEMUA skenario")
for x, y in zip(g1["min_support"], g1["total"]):
    ax.annotate(f"{int(y)}", (x, y), textcoords="offset points", xytext=(0, 8), ha="center",
                fontsize=9, color="#1f4e79")
ax.annotate("len_ge3 = 0", xy=(g1["min_support"].min(), 0), xytext=(10, 14),
            textcoords="offset points", fontsize=9, color="#6a4c93")
ax.set_xlabel("minSupport")
ax.set_ylabel("Jumlah frequent itemset (unit: count)")
ax.set_title("Grafik 1 — Jumlah Itemset vs minSupport (per panjang itemset)\\n"
             "min_items_per_basket = 1, N = 275.889 · [TERUKUR]")
ax.invert_xaxis()
ax.legend(loc="upper right", fontsize=9)
ax.grid(True, alpha=0.35)
plt.tight_layout()
plt.show()

print("[TERUKUR] Ringkasan Grafik 1:")
print(g1.to_string(index=False))
''')

# ==========================================================================
# CELL 11 — Grafik 2: rules vs minConfidence
# ==========================================================================
code('''
# 11. Grafik 2 — rule count vs minConfidence, satu garis per minSupport
g2 = (tabel_utama[(tabel_utama["status"] == "success") & (tabel_utama["min_items_per_basket"] == 1)]
      .groupby(["min_support", "min_confidence"], as_index=False)
      .agg(rules_max=("association_rules", "max"))
      .sort_values("min_confidence"))

fig, ax = plt.subplots(figsize=(8.5, 5))
palette = {0.01: "#1f77b4", 0.005: "#2ca02c", 0.0025: "#d62728"}
for sup, sub in g2.groupby("min_support"):
    sub = sub.sort_values("min_confidence")
    ax.plot(sub["min_confidence"], sub["rules_max"], "o-", lw=2,
            color=palette.get(sup, None), label=f"minSupport = {sup}")
    for _, r in sub.iterrows():
        ax.annotate(f"{int(r['rules_max'])}", (r["min_confidence"], r["rules_max"]),
                    textcoords="offset points", xytext=(0, 8), ha="center", fontsize=8)
ax.set_xlabel("minConfidence")
ax.set_ylabel("Jumlah association rules (unit: count)")
ax.set_title("Grafik 2 — Jumlah Rule vs minConfidence (satu garis per minSupport)\\n"
             "min_items_per_basket = 1 · [TERUKUR]")
ax.invert_xaxis()
ax.legend(title="minSupport", fontsize=9)
ax.grid(True, alpha=0.35)
plt.tight_layout()
plt.show()

print("[TERUKUR] Titik data Grafik 2 (max rules lintas rep per skenario):")
print(g2.to_string(index=False))
print("\\nCatatan cakupan: grid confidence 0.5..0.1 lengkap hanya pada support 0.01; "
      "support 0.005 & 0.0025 hanya punya conf 0.40 & 0.20 (desain grid Fase 4).")
''')

# ==========================================================================
# CELL 12 — Grafik 3: runtime wall-clock vs minSupport
# ==========================================================================
code('''
# 12. Grafik 3 — runtime wall-clock (median + IQR) vs minSupport
#     wall_clock = _meta.json (runner, monotonic); mencakup startup/shutdown Spark.
w = tabel_waktu[(tabel_waktu["status"] == "success") & (tabel_waktu["min_items_per_basket"] == 1)].copy()
g3 = (w.groupby("min_support", as_index=False)
      .agg(wall_median=("wall_clock_median_seconds", "median"),
           wall_lo=("wall_clock_min_seconds", "min"),
           wall_hi=("wall_clock_max_seconds", "max"),
           n_wall=("n_wall_clock", "sum"),
           n_runs=("n_runs_total", "sum"))
      .sort_values("min_support"))

fig, ax = plt.subplots(figsize=(8.5, 5))
centers = np.arange(len(g3))
yerr = np.vstack([g3["wall_median"] - g3["wall_lo"], g3["wall_hi"] - g3["wall_median"]])
ax.errorbar(centers, g3["wall_median"], yerr=yerr, fmt="o", ms=9, lw=2, capsize=6,
            color="#2c7fb8", ecolor="#7fb8d4")
for i, r in enumerate(g3.itertuples()):
    ax.annotate(f"{r.wall_median:.1f}s\\n(n_wall={int(r.n_wall)}/{int(r.n_runs)})",
                (i, r.wall_median), textcoords="offset points", xytext=(0, 18), ha="center", fontsize=8)
ax.set_xticks(centers)
ax.set_xticklabels([f"{v:g}" for v in g3["min_support"]])
ax.set_xlabel("minSupport")
ax.set_ylabel("Wall-clock runtime (DETIK, median dengan rentang min–max)")
ax.set_title("Grafik 3 — Runtime Wall-Clock vs minSupport (median + rentang)\\n"
             "min_items_per_basket = 1 · sumber: _meta.json (time.monotonic) · [TERUKUR]")
ax.grid(True, alpha=0.35)
plt.tight_layout()
plt.show()

# komposisi stage internal
stage_cols = ["prepare_median_seconds", "fit_median_seconds", "labeling_median_seconds",
              "collect_rules_median_seconds", "write_hdfs_median_seconds"]
stage_df = (w.groupby("min_support", as_index=False)[stage_cols].median()
            .set_index("min_support").loc[g3["min_support"]])
fig, ax = plt.subplots(figsize=(8.5, 4.5))
stage_df.plot(kind="bar", stacked=True, ax=ax,
              color=["#999999", "#1f77b4", "#2ca02c", "#e76f51", "#6a4c93"])
ax.set_xlabel("minSupport")
ax.set_ylabel("Waktu stage internal (DETIK, median)")
ax.set_title("Grafik 3b — Komposisi Waktu Internal per Stage (summary.json)\\n"
             "fit = FPGrowth.fit() saja, BUKAN total pipeline · [TERUKUR]")
ax.legend(fontsize=8, loc="upper left")
plt.xticks(rotation=0)
plt.tight_layout()
plt.show()

print("[TERUKUR] Grafik 3 data (median wall-clock per support):")
print(g3.to_string(index=False))
''')

# ==========================================================================
# CELL 13 — Grafik 4: distribusi lift (boxplot)
# ==========================================================================
code('''
# 13. Grafik 4 — distribusi lift per run (boxplot), hanya run dengan rules > 0
complete_runs = set(coverage.loc[coverage["complete"], "run_name"])
rules_ok = rules[rules["run_name"].isin(complete_runs)].copy()
runs_with_rules = (per_run[(per_run["association_rules"].fillna(0) > 0) &
                           (per_run["run_name"].isin(complete_runs))]
                   [["run_name", "min_support", "min_confidence", "min_items_per_basket"]]
                   .sort_values(["min_items_per_basket", "min_support", "min_confidence", "run_name"])
                   .reset_index(drop=True))
order = runs_with_rules["run_name"].tolist()
labels = [f"{r.run_name}\\n(s={r.min_support:g}, c={r.min_confidence:g}"
          + (f", min_items={r.min_items_per_basket}" if r.min_items_per_basket != 1 else "") + ")"
          for r in runs_with_rules.itertuples()]
data = [rules_ok.loc[rules_ok["run_name"] == rn, "lift"].values for rn in order]

fig, ax = plt.subplots(figsize=(max(9, len(order) * 0.75), 5.2))
bp = ax.boxplot(data, tick_labels=labels, patch_artist=True, showfliers=True,
                medianprops=dict(color="black", lw=1.5))
for patch in bp["boxes"]:
    patch.set_facecolor("#a8c8e8")
ax.axhline(1.0, color="gray", ls="--", lw=1, label="lift = 1 (independen)")
ax.axhline(2.0, color="#e76f51", ls=":", lw=1, label="lift = 2")
ax.set_yscale("log")
ax.set_ylabel("Lift (unitless, log scale)")
ax.set_title("Grafik 4 — Distribusi Lift per Run (hanya run dengan rules > 0, y=log)\\n[TERUKUR]")
plt.xticks(rotation=45, ha="right", fontsize=7)
ax.legend(fontsize=8)
ax.grid(True, axis="y", alpha=0.35)
plt.tight_layout()
plt.show()

print(f"[TERUKUR] Run yang diplot: {len(order)}.")
print(runs_with_rules.merge(
    rules_ok.groupby("run_name")["lift"].agg(n="size", median="median", mx="max").reset_index(),
    on="run_name", how="left").to_string(index=False))
''')

# ==========================================================================
# CELL 14 — Grafik 5: scatter support x confidence, warna = lift
# ==========================================================================
code('''
# 14. Grafik 5 — scatter support x confidence per rule, warna = lift
#     Bila total > TOP_N dan rules_full_*.csv tidak ada -> skip dengan warnings.warn
SCATTER_RUN = "exp_s0p0025_c0p20_r01"
plot_df = None
row = coverage.loc[coverage["run_name"] == SCATTER_RUN]
if row.empty:
    warnings.warn(f"{SCATTER_RUN} tidak ditemukan di coverage.")
else:
    row = row.iloc[0]
    if row["source"] == "skipped_truncated" or not row["complete"]:
        warnings.warn(f"{SCATTER_RUN}: {row['n_total']} rules > TOP_N={TOP_N} dan "
                      f"rules_full_*.csv tidak ada -> scatter DILEWATI.")
    else:
        plot_df = rules[rules["run_name"] == SCATTER_RUN].sort_values("lift", ascending=False).head(TOP_N)
        if plot_df.empty:
            warnings.warn(f"{SCATTER_RUN}: tidak ada baris rules untuk diplot.")
            plot_df = None

if plot_df is not None:
    fig, ax = plt.subplots(figsize=(8.5, 6))
    sc = ax.scatter(plot_df["support"] * 100, plot_df["confidence"], c=plot_df["lift"],
                    cmap="viridis", s=55, edgecolors="black", linewidths=0.5, alpha=0.9)
    plt.colorbar(sc, ax=ax).set_label("Lift (unitless)")
    for _, r in plot_df.head(2).iterrows():
        ax.annotate(f"lift={r['lift']:.1f}\\n{r['antecedent_ids']}→{r['consequent_ids']}",
                    (r["support"] * 100, r["confidence"]), textcoords="offset points",
                    xytext=(8, 6), fontsize=7, color="#b30000")
    ax.set_xlabel("Support (% basket) — unit: persen dari N=275.889")
    ax.set_ylabel("Confidence")
    ax.set_title(f"Grafik 5 — Support × Confidence, warna = Lift\\n"
                 f"run = {SCATTER_RUN} ({len(plot_df)} rules, sumber: {row['source']}) · [TERUKUR]")
    ax.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.show()
    print(f"[TERUKUR] Scatter {SCATTER_RUN}: {len(plot_df)} rules. "
          f"lift range {plot_df['lift'].min():.3f}–{plot_df['lift'].max():.3f}")
    print("[CAVEAT] 2 titik lift tertinggi = varian soft drinks kemasan "
          "(substitusi/duplikasi produk, BUKAN cross-sell bisnis).")
''')

# ==========================================================================
# CELL 15 — Interpretasi pengaruh support (H1), dinamis
# ==========================================================================
code('''
# 15. H1 — pengaruh minSupport terhadap itemset & waktu (teks dibangun dari DataFrame)
mono_row = chk_df[chk_df["check"].str.contains("monotonicity", na=False)]
mono_pass = bool(mono_row["pass"].all()) if len(mono_row) else False
len_ge3_total = int(pd.to_numeric(tabel_utama["len_ge3"], errors="coerce").fillna(0).sum())
n_succ = int((tabel_utama["status"] == "success").sum())

sup_vol = (tabel_utama[(tabel_utama["status"] == "success") & (tabel_utama["min_items_per_basket"] == 1)]
           .groupby("min_support", as_index=False)
           .agg(itemsets=("frequent_itemsets", "max"), rules=("association_rules", "max"))
           .sort_values("min_support", ascending=False))
vol_str = " > ".join(f"{r.min_support:g}: {int(r.itemsets)} itemset / {int(r.rules)} rule"
                     for r in sup_vol.itertuples())
tsm = (tabel_waktu[(tabel_waktu["status"] == "success") & (tabel_waktu["min_items_per_basket"] == 1)]
       .groupby("min_support", as_index=False)
       .agg(labeling=("labeling_median_seconds", "median"),
            collect_rules=("collect_rules_median_seconds", "median"))
       .sort_values("min_support", ascending=False))
label_str = " > ".join(f"{r.min_support:g}: {r.labeling:.1f}s" for r in tsm.itertuples())
collect_str = " > ".join(f"{r.min_support:g}: {r.collect_rules:.1f}s" for r in tsm.itertuples())

display(Markdown(f"""
## Interpretasi Pengaruh minSupport (H1)

**H1:** menurunkan `minSupport` menaikkan jumlah frequent itemset (dan cenderung menaikkan waktu).

### [TERUKUR] — basis numerik (dari DataFrame, bukan teks statis)
- Monotonicity itemset (validasi otomatis Cell 6): **{"LULUS" if mono_pass else "GAGAL"}**
  (itemset tidak turun saat support diturunkan, untuk setiap level confidence).
- Volume itemset lintas support (min_items=1, max lintas rep): {vol_str}.
- **`len_ge3` = {len_ge3_total} di SEMUA {n_succ} run sukses** — kenaikan volume didominasi
  pasangan (`len_2`), bukan itemset 3+.
- Waktu internal median per support: `labeling` = {label_str}; `collect_rules` = {collect_str}.

### [INTERPRETASI]
- Menurunkan `minSupport` **memperluas kandidat** (produk & pasangan langka ikut masuk); efek
  pada volume itemset **searah** (monotonicity {"memenuhi" if mono_pass else "terlanggar"}).
- Efek pada waktu **cenderung naik**, tetapi wall-clock dipengaruhi cold-start JVM, cache
  OS/HDFS, dan urutan run → disajikan sebagai **median + rentang**, bukan "support turun =
  waktu naik linear".
- `len_ge3 = 0` menunjukkan memperluas support **tidak** mengungkap pola multi-item baru —
  hanya memperbanyak pasangan pairwise. Konsisten dengan konteks dataset di Cell 5.

**Kesimpulan H1:** *Didukung untuk volume itemset* (monotonicity {"LULUS" if mono_pass else "GAGAL"})
dan *didukung dengan kualifikasi untuk waktu* (tren naik umum, variance tinggi).
"""))
''')

# ==========================================================================
# CELL 16 — Interpretasi pengaruh confidence (H2) + bukti hash (dihitung ulang)
# ==========================================================================
code('''
# 16. H2 — minConfidence hanya memfilter rules; itemset TIDAK berubah.
#     Bukti WAJIB: SHA-256 itemset (set-of-rows) identik lintas confidence per support.
def _h16(path):
    d = pd.read_csv(path)
    d = d.sort_values(list(d.columns)).reset_index(drop=True)
    return hashlib.sha256(d.to_csv(index=False, lineterminator="\\n").encode("utf-8")).hexdigest().upper()

h16_rows = []
for sup in sorted(per_run.loc[per_run["min_items_per_basket"] == 1, "min_support"].dropna().unique(),
                  reverse=True):
    sub = per_run[(per_run["min_items_per_basket"] == 1) & (per_run["min_support"] == sup)
                  & (per_run["status"] == "success")]
    confs = sorted(sub["min_confidence"].unique(), reverse=True)
    hashes, rule_cnts = [], []
    for c in confs:
        rn = sub.loc[sub["min_confidence"] == c, "run_name"].iloc[0]
        p = ROOT / "results" / "fpgrowth" / rn / "frequent_itemsets.csv"
        if p.exists():
            hashes.append(_h16(p))
        rule_cnts.append(int(sub.loc[sub["min_confidence"] == c, "association_rules"].fillna(0).max()))
    if not hashes:
        continue
    h16_rows.append({"min_support": sup, "n_conf_level": len(confs),
                     "n_unique_hash": len(set(hashes)), "sha256_setrows": hashes[0],
                     "identical": len(set(hashes)) == 1,
                     "conf_levels": ", ".join(f"{c:g}" for c in confs),
                     "rule_counts": ", ".join(str(x) for x in rule_cnts)})
h16 = pd.DataFrame(h16_rows)
print("=== H2 — HASH SHA-256 ITEMSET per minSupport lintas minConfidence [TERUKUR] ===")
print(h16.to_string(index=False, na_rep="—"))
all_ident = bool(h16["identical"].all())
print(f"\\n[VALIDASI] n_unique_hash = 1 untuk SETIAP minSupport: {all_ident}")

display(Markdown(f"""
## Interpretasi Pengaruh minConfidence (H2)

**H2:** `minConfidence` hanya memfilter rules, **tidak** mengubah frequent itemset.

### [TERUKUR] — bukti hash identik (dihitung ulang di sel ini, bukan disalin)
- Setiap `minSupport` memiliki **tepat {int(h16['n_unique_hash'].max())} hash unik** lintas semua
  level confidence-nya; status `identical` untuk seluruh {len(h16)} support:
  **{", ".join(str(bool(x)) for x in h16['identical'])}**.
- Contoh: pada support teratas hash `{h16.iloc[0]['sha256_setrows'][:16]}…` sama untuk semua
  conf ({h16.iloc[0]['conf_levels']}).
- Jumlah rules justru **berubah** seiring confidence pada support yang sama (kolom `rule_counts`),
  sedangkan himpunan itemset tetap.

### [INTERPRETASI]
- Mengonfirmasi arsitektur dua tahap FP-Growth: **tahap 1 (frequent itemset) ← `minSupport`;
  tahap 2 (association rules) ← `minConfidence`**. Confidence = filter *pasca-* itemset.
- Pada support 0.005 & 0.0025 grid hanya punya 2 level confidence (0.4 & 0.2), jadi pembuktian
  lemah secara jumlah level tetapi **berlaku** untuk level yang tersedia; pada support 0.01 ada
  5 level — bukti terkuat di situ.
- Hash adalah **set-of-rows** (urutan baris dinormalisasi). Urutan baris CSV antar run bisa
  berbeda karena tie pada `orderBy(freq DESC)` (Spark tidak menjamin urutan tie) — **bukan**
  pelanggaran integritas.

> **Klaim wajib:** itemset tidak berubah saat confidence berubah — dibuktikan dengan kesamaan
> hash SHA-256 di tabel atas, bukan sekadar kesamaan *jumlah*.
"""))
''')

# ==========================================================================
# CELL 17 — Trade-off + rekomendasi (dinamis)
# ==========================================================================
code('''
# 17. Trade-off cakupan vs kekuatan + rekomendasi parameter (angka dari DataFrame)
rec = (tabel_utama[(tabel_utama["status"] == "success") & (tabel_utama["min_items_per_basket"] == 1)]
       .groupby("min_support", as_index=False)
       .agg(itemsets_max=("frequent_itemsets", "max"), rules_max=("association_rules", "max"))
       .sort_values("min_support"))
qual = (tabel_kualitas[(tabel_kualitas["min_items_per_basket"] == 1) & (tabel_kualitas["association_rules"] > 0)]
        .groupby("min_support", as_index=False)
        .agg(lift_max=("lift_max", "max"), lift_med=("lift_median", "median")))
wall = (tabel_waktu[(tabel_waktu["status"] == "success") & (tabel_waktu["min_items_per_basket"] == 1)]
        .groupby("min_support", as_index=False)
        .agg(wall_med=("wall_clock_median_seconds", "median")))
tradeoff = rec.merge(qual, on="min_support", how="left").merge(wall, on="min_support", how="left")
best = tradeoff.loc[tradeoff["lift_max"].idxmax()]
print(tradeoff.to_string(index=False, na_rep="—"))

tbl_lines = "\\n".join(
    f"| {r.min_support:g} | {int(r.itemsets_max)} | {int(r.rules_max)} | "
    f"{(round(float(r.lift_max), 2) if pd.notna(r.lift_max) else '—')} | "
    f"{(round(float(r.wall_med), 1) if pd.notna(r.wall_med) else '—')} |"
    for r in tradeoff.itertuples())

display(Markdown(f"""
## Trade-off Cakupan vs Kekuatan + Rekomendasi Parameter

### [TERUKUR] — basis numerik

| minSupport | itemsets (max) | rules (max) | lift_max | wall-clock median (s) |
|---:|---:|---:|---:|---:|
{tbl_lines}

### [INTERPRETASI] — trade-off inti
1. **Cakupan (volume)** naik saat `minSupport` turun (lihat `itemsets_max`). Namun **seluruhnya
   pasangan** — `len_ge3 = 0` di semua support, jadi tidak muncul pola multi-produk.
2. **Kekuatan (lift)** maksimum tertinggi di `minSupport = {best.min_support:g}`
   (lift_max = {best.lift_max:.2f}), tetapi top rule-nya didominasi **varian soft drinks**
   (substitusi, bukan cross-sell — lihat Cell 18).
3. **Biaya waktu** naik secara umum (stage `labeling` & `collect_rules`, lihat Cell 15),
   dengan variance wall-clock yang cukup besar.
4. **`minSupport = 0.001` tidak layak** di mesin ini (OOM, exit 52 — tetap tercatat & divalidasi
   di Cell 6), jadi tidak ada cakupan ekstra yang bisa ditambang tanpa infrastruktur lebih besar.

### Rekomendasi titik operasi
- **Analisis bisnis (interpretability):** `minSupport = 0.0025` + `minConfidence = 0.40`
  → panel fruit→bananas (Cell 19). Volume rules kecil, mudah direview manual.
- **Recall maksimum rules:** `minSupport = 0.0025` + `minConfidence = 0.20` (lihat `rules_max`).
  Pakai **dengan** filter lift + validasi bisnis; top-20 global didominasi item substitusi (Cell 18).
- **Baseline 0.01/0.4 (0 rules) tetap valid**: rule yang ada punya confidence ≈ 0.24 (< 0.4,
  audit E.6). Baseline konservatif, bukan bug.

> **Jangan** memilih parameter hanya dari `lift_max` global — lift maksimum global adalah artefak
> varian soft drinks (Cell 18). Pilih berdasarkan kombinasi *interpretability* + volume + stabilitas.
"""))
''')

# ==========================================================================
# CELL 18 — Tabel 4: top-20 by lift + caveat eksplisit
# ==========================================================================
code('''
# 18. Tabel 4 — top-20 rules global by lift (dari top_rules.csv) + caveat eksplisit
top_rules = pd.read_csv(SUMMARY_DIR / "top_rules.csv", dtype={"run_name": str})
top_rules["rank"] = np.arange(1, len(top_rules) + 1)

# top_rules.csv hanya punya kolom readable untuk ANTECEDENT; label consequent
# direkonstruksi dari rare_strong_rules.csv (mapping PRODUCT_ID -> label) bila ada,
# selain itu jatuh ke PRODUCT_ID mentah.
try:
    label_map = dict(zip(
        pd.read_csv(SUMMARY_DIR / "rare_strong_rules.csv", dtype={"consequent_ids": str})["consequent_ids"],
        pd.read_csv(SUMMARY_DIR / "rare_strong_rules.csv", dtype={"consequent_readable": str})["consequent_readable"],
    ))
except Exception:
    label_map = {}
top_rules["consequent_readable"] = top_rules["consequent_ids"].map(lambda x: label_map.get(str(x), str(x)))

t4 = top_rules[["rank", "run_name", "antecedent_readable", "consequent_readable",
                "antecedent_ids", "consequent_ids",
                "support", "confidence", "lift"]].copy()
t4["support"] = t4["support"].round(6)
t4["confidence"] = t4["confidence"].round(4)
t4["lift"] = t4["lift"].round(3)

print("=== TABEL 4 — Top-20 Rules Global by Lift [TERUKUR] ===")
print(t4.to_string(index=False))
print("\\n[TERUKUR] Asal run pada top-20:")
print(t4["run_name"].value_counts().to_string())
print("\\n[TERUKUR] Top-1 & top-2 (dua arah, lift tertinggi):")
print(t4.head(2)[["rank", "antecedent_readable", "consequent_readable", "lift"]].to_string(index=False))
n_banana = int(t4["consequent_readable"].str.contains("BANANAS", na=False).sum())
print(f"\\n[TERUKUR] Rule top-20 dengan consequent BANANAS: {n_banana}/{len(t4)}")

# caveat di-print eksplisit dari sel ini (bukan hardcode di markdown)
top_run = t4["run_name"].mode().iloc[0]
lift_top = float(t4["lift"].max())
a_top = t4.iloc[0]["antecedent_readable"]
c_top = t4.iloc[0]["consequent_readable"]
display(Markdown(f"""
### CAVEAT EKSPLISIT untuk Tabel 4 (top-20 by lift) — wajib dibaca

> ⚠️ **CAVEAT 1 — Top-1 & Top-2 (lift = {lift_top:.1f}) adalah varian soft drinks kemasan.**
> `PRODUCT_ID` di baris teratas adalah varian produk soft drinks 12/18&15PK CAN CAR yang
> **secara semantik hampir identik** (kemungkinan substitusi/duplikasi katalog). Lift {lift_top:.0f}
> mencerminkan dua SKU produk yang sama hampir selalu dibeli bersama — **BUKAN cross-sell bisnis**.
> Contoh: {a_top} → {c_top}. Jangan sebut ini sebagai "peluang bundling dua produk berbeda".
>
> ⚠️ **CAVEAT 2 — Top-20 bias ke support rendah.**
> Seluruh top-20 berasal dari `run_name = {top_run}` (support 0.0025, conf 0.20) karena
> **lift sensitif terhadap support consequent**. Item langka terhadap consequent yang sering
> memberi lift besar secara matematis. Ini **bukan bug** — konsisten dengan
> `lift = confidence / support(consequent)`. Top-20 tidak mewakili pola belanja umum;
> untuk interpretasi bisnis seimbang lihat **panel fruit→bananas** (Cell 19).

**Pesan metodologis:** peringkat lift global adalah metrik eksplorasi, bukan rekomendasi bundling.
"""))
''')

# ==========================================================================
# CELL 19 — Panel fruit → bananas (HIGHLIGHT) + bar chart confidence
# ==========================================================================
code('''
# 19. PANEL HIGHLIGHT — fruit → bananas (rare_strong_rules.csv, semua consequent BANANAS)
rare = pd.read_csv(SUMMARY_DIR / "rare_strong_rules.csv", dtype={"consequent_ids": str})
assert (rare["consequent_ids"] == "1082185").all(), "Ada consequent non-BANANAS di rare_strong_rules.csv"

n_inst = len(rare)
fruit = (rare.sort_values(["min_support", "confidence"], ascending=[False, False])
         .drop_duplicates(subset=["antecedent_ids"], keep="first").reset_index(drop=True))
n_uniq = len(fruit)
print(f"[TERUKUR] rare_strong_rules.csv: {n_inst} rule instances, {n_uniq} unique associations")
print(f"[TERUKUR] Consequent unik: {rare['consequent_ids'].unique().tolist()} "
      f"({rare['consequent_readable'].iloc[0]})")

# bukti duplikasi lintas support (penyebab 11 > 8)
dup = (rare.groupby("antecedent_ids")["min_support"]
       .apply(lambda s: sorted(s.unique().tolist())).reset_index())
dup["label"] = dup["antecedent_ids"].map(
    rare.drop_duplicates("antecedent_ids").set_index("antecedent_ids")["antecedent_readable"])
dup["di_support"] = dup["min_support"].apply(lambda xs: " & ".join(f"{x:g}" for x in xs))
dup["n_inst"] = dup["min_support"].apply(len)
print("\\n[TERUKUR] Antecedent muncul di LEBIH DARI SATU support (penyebab 11 > 8):")
print(dup[dup["n_inst"] > 1][["label", "di_support", "n_inst"]].to_string(index=False))

fruit_disp = fruit[["antecedent_readable", "consequent_readable", "support", "confidence",
                    "lift", "support_count", "min_support"]].copy()
fruit_disp["support"] = fruit_disp["support"].round(6)
fruit_disp["confidence"] = fruit_disp["confidence"].round(4)
fruit_disp["lift"] = fruit_disp["lift"].round(3)
print("\\n=== PANEL FRUIT → BANANAS (unique associations) [TERUKUR] ===")
print(fruit_disp.sort_values("confidence", ascending=False).to_string(index=False))

# bar chart confidence per fruit
pf = fruit.sort_values("confidence", ascending=True).copy()
pf["fruit"] = pf["antecedent_readable"].str.split(" - ", n=1).str[1]
fig, ax = plt.subplots(figsize=(9, 5))
bars = ax.barh(pf["fruit"], pf["confidence"], color="#2a9d8f", edgecolor="black")
for b, (_, r) in zip(bars, pf.iterrows()):
    ax.text(r["confidence"] + 0.003, b.get_y() + b.get_height() / 2,
            f"conf={r['confidence']:.2f}, lift={r['lift']:.2f}", va="center", fontsize=8)
ax.axvline(0.40, color="#d62728", ls="--", lw=1, label="minConfidence = 0.40 (gate skenario)")
ax.set_xlabel("Confidence (P(BANANAS | fruit))")
ax.set_ylabel("Fruit antecedent (PRODUCT_ID - label)")
ax.set_title("PANEL HIGHLIGHT — Fruit → Bananas (unique associations)\\n"
             "consequent tunggal = BANANAS (1082185) · [TERUKUR]")
ax.set_xlim(0, max(0.6, pf["confidence"].max() * 1.15))
ax.legend(fontsize=8, loc="lower right")
plt.tight_layout()
plt.show()

conf_lo, conf_hi = fruit["confidence"].min(), fruit["confidence"].max()
lift_lo, lift_hi = fruit["lift"].min(), fruit["lift"].max()
sc_lo, sc_hi = int(fruit["support_count"].min()), int(fruit["support_count"].max())
n_multi = int((dup["n_inst"] > 1).sum())
display(Markdown(f"""
### Interpretasi Panel Fruit → Bananas — [INTERPRETASI] (HIGHLIGHT UTAMA)

**[TERUKUR]**
- Seluruh rule di `rare_strong_rules.csv` ber-consequent **BANANAS** (`1082185`).
- **{n_inst} rule instances** → **{n_uniq} unique associations**. Selisihnya karena
  **{n_multi} antecedent** muncul di dua support (0.005 & 0.0025) dengan nilai identik.
- Delapan antecedent unik adalah buah: {", ".join(sorted(dup["label"].tolist()))}.
- Confidence range **{conf_lo:.3f}–{conf_hi:.3f}**, lift **{lift_lo:.2f}–{lift_hi:.2f}**,
  support count **{sc_lo}–{sc_hi} basket**.

**[INTERPRETASI]**
1. **Bananas = hub/anchor fruit.** Delapan buah meningkatkan peluang bananas ikut terbeli
   ~{fruit['lift'].mean():.1f}×. Ini pola **cross-sell antar-kategori buah** paling interpretable.
2. **Confidence {conf_lo:.2f}–{conf_hi:.2f}**: bila pelanggan membeli salah satu buah tsb,
   {conf_lo*100:.0f}–{conf_hi*100:.0f}% juga membeli bananas pada basket sama. Bukan deterministik,
   tetapi konsisten dan bermakna untuk penataan rak/saran belanja.
3. **Mengapa tidak muncul di baseline?** Bukan karena confidence rendah (semua > 0.40), tetapi
   karena **itemset {{fruit, BANANAS}} gagal ambang support 0.01**. Ini mengonfirmasi
   `minSupport` sebagai *gate pertama*, bukan `minConfidence`. Rule ini **tidak dapat dihasilkan
   sama sekali** di baseline.
4. **Konsistensi lintas support.** {n_multi} rule muncul di 0.005 & 0.0025 dengan nilai identik →
   temuan **stabil**, bukan artefak tuning support.
5. **Batasan.** Ini **asosiasi**, bukan kausalitas — lift bukan bukti sebab-akibat.
"""))
''')

# ==========================================================================
# CELL 20 — Interpretasi bisnis (dinamis)
# ==========================================================================
code('''
# 20. Interpretasi bisnis — angka diambil dari DataFrame di atas
pct_1 = float(PCT_1_ITEM) * 100
n_ge3_20 = int(pd.to_numeric(tabel_utama["len_ge3"], errors="coerce").fillna(0).sum())
display(Markdown(f"""
## Interpretasi Bisnis — [INTERPRETASI]

### 1. Fruit hub (temuan paling actionable)
Panel fruit→bananas (Cell 19) adalah rule paling **layak bisnis**: delapan buah dengan
confidence {conf_lo:.2f}–{conf_hi:.2f} dan lift ~{fruit['lift'].mean():.1f}. Bananas dapat
diposisikan sebagai **"anchor" untuk bundling/promo lintas buah** (mis. "beli apel → potongan
pisang"). Temuan ini **stabil** (muncul di dua support dengan nilai identik) dan **reproducible**
(hash itemset & rules konsisten di Cell 6/16).

### 2. `len_ge3 = 0` di semua skenario — pairwise dominance
**[TERUKUR]** Tidak ada itemset 3+ produk **bahkan pada support 0.0025** (total len_ge3 = {n_ge3_20}).
**[INTERPRETASI]** Konsisten dengan:
- **{pct_1:.2f}% basket hanya 1 item** — mengencerkan co-occurrence multi-item;
- **Granularitas PRODUCT_ID** ({N_PRODUK_UNIK:,} produk unik) — keranjang tersebar ke banyak SKU;
- **Batas heap** — support < 0.0025 OOM, jadi pola 3+ item di support lebih rendah tak bisa digali.
**Implikasi:** strategi bundling berbasis **pasangan** (bukan trio) lebih realistis.

### 3. Bias top-20 by lift
Top-20 didominasi item substitusi (varian soft drinks) dan kombinasi support-consequent tinggi.
**[INTERPRETASI]** Jangan pakai top-20 mentah sebagai daftar bundling — gunakan panel
fruit→bananas & rule ber-confidence ≥ 0.4 sebagai dasar keputusan.

### 4. Rekomendasi operasional
- **Skrining cepat (volume):** 0.0025/0.20 untuk menangkap kandidat terbanyak, lalu **filter
  manual** membuang varian produk (substitusi).
- **Bundling final:** dari 0.0025/0.40, fokus pada pasangan buah→bananas & pasangan non-varian-SKU.
- **Jangan** menjadikan lift {lift_top:.0f} sebagai headline bisnis — beri disclaimer substitusi.
"""))
''')

# ==========================================================================
# CELL 21 — Ekspor tabel & gambar
# ==========================================================================
code('''
# 21. Ekspor semua tabel ke _summary/ dan gambar ke _summary/figures/
exports = {
    "fase6_tabel1_parameter_volume.csv": t1,
    "fase6_tabel2_kualitas_rule.csv": t2,
    "fase6_tabel3_waktu.csv": t3,
    "fase6_tabel4_top20_rules.csv": t4,
    "fase6_panel_fruit_bananas.csv": fruit_disp,
    "fase6_itemset_hash_per_support.csv": hash_df,
    "fase6_rules_coverage.csv": coverage,
    "fase6_tradeoff.csv": tradeoff,
}
for fname, df in exports.items():
    p = SUMMARY_DIR / fname
    df.to_csv(p, index=False)
    print(f"tabel  -> {p.relative_to(ROOT)}  ({len(df)} baris)")

fig_specs = []

fig, ax = plt.subplots(figsize=(8.5, 5))
ax.plot(g1["min_support"], g1["total"], "o-", lw=2.2, label="Total itemset")
ax.plot(g1["min_support"], g1["len_1"], "s--", label="len_1")
ax.plot(g1["min_support"], g1["len_2"], "^--", label="len_2")
ax.plot(g1["min_support"], g1["len_ge3"], "x:", ms=10, label="len_ge3 (0)")
ax.set_xlabel("minSupport"); ax.set_ylabel("Jumlah frequent itemset")
ax.set_title("Grafik 1 — Itemset vs minSupport"); ax.invert_xaxis(); ax.legend()
ax.grid(alpha=0.35); fig_specs.append((fig, "itemset_vs_support.png"))

fig, ax = plt.subplots(figsize=(8.5, 5))
for sup, sub in g2.groupby("min_support"):
    sub = sub.sort_values("min_confidence")
    ax.plot(sub["min_confidence"], sub["rules_max"], "o-", label=f"support={sup}")
ax.set_xlabel("minConfidence"); ax.set_ylabel("Jumlah rules")
ax.set_title("Grafik 2 — Rules vs minConfidence"); ax.invert_xaxis(); ax.legend()
ax.grid(alpha=0.35); fig_specs.append((fig, "rules_vs_confidence.png"))

fig, ax = plt.subplots(figsize=(8.5, 5))
ax.errorbar(centers, g3["wall_median"],
            yerr=np.vstack([g3["wall_median"] - g3["wall_lo"], g3["wall_hi"] - g3["wall_median"]]),
            fmt="o", ms=9, lw=2, capsize=6)
ax.set_xticks(centers); ax.set_xticklabels([f"{v:g}" for v in g3["min_support"]])
ax.set_xlabel("minSupport"); ax.set_ylabel("Wall-clock (detik, median & rentang)")
ax.set_title("Grafik 3 — Runtime wall-clock vs minSupport"); ax.grid(alpha=0.35)
fig_specs.append((fig, "runtime_vs_support.png"))

fig, ax = plt.subplots(figsize=(max(9, len(order) * 0.75), 5.2))
bp = ax.boxplot(data, tick_labels=labels, patch_artist=True, showfliers=True,
                medianprops=dict(color="black", lw=1.5))
for patch in bp["boxes"]:
    patch.set_facecolor("#a8c8e8")
ax.axhline(1.0, color="gray", ls="--", lw=1)
ax.set_yscale("log")
ax.set_ylabel("Lift (log)"); ax.set_title("Grafik 4 — Distribusi lift per run (y=log)")
plt.setp(ax.get_xticklabels(), rotation=45, ha="right", fontsize=7)
ax.grid(alpha=0.35, axis="y"); fig_specs.append((fig, "lift_distribution.png"))

if plot_df is not None:
    fig, ax = plt.subplots(figsize=(8.5, 6))
    sc = ax.scatter(plot_df["support"] * 100, plot_df["confidence"], c=plot_df["lift"],
                    cmap="viridis", s=55, edgecolors="black", linewidths=0.5)
    plt.colorbar(sc, ax=ax).set_label("Lift")
    ax.set_xlabel("Support (%)"); ax.set_ylabel("Confidence")
    ax.set_title(f"Grafik 5 — Support x Confidence (warna=lift), run={SCATTER_RUN}")
    ax.grid(alpha=0.3)
    fig_specs.append((fig, "rule_scatter.png"))

# bar chart panel fruit
fig, ax = plt.subplots(figsize=(9, 5))
bars = ax.barh(pf["fruit"], pf["confidence"], color="#2a9d8f", edgecolor="black")
for b, (_, r) in zip(bars, pf.iterrows()):
    ax.text(r["confidence"] + 0.003, b.get_y() + b.get_height() / 2,
            f"{r['confidence']:.2f}", va="center", fontsize=8)
ax.axvline(0.40, color="#d62728", ls="--", lw=1)
ax.set_xlabel("Confidence (P(BANANAS | fruit))")
ax.set_title("Panel — Fruit → Bananas (bar confidence)")
plt.tight_layout()
fig_specs.append((fig, "fruit_to_bananas_confidence.png"))

for f, name in fig_specs:
    out = FIG_DIR / name
    f.savefig(out, dpi=150, bbox_inches="tight")
    print(f"gambar -> {out.relative_to(ROOT)}")
    plt.close(f)

print("\\nFIG_DIR:", FIG_DIR.relative_to(ROOT))
''')

# ==========================================================================
# CELL 22 — Kesimpulan (dinamis)
# ==========================================================================
code('''
# 22. Kesimpulan — menjawab 5 pertanyaan (angka dari DataFrame)
n_success = int((tabel_utama["status"] == "success").sum())
n_failed = int((tabel_utama["status"] == "failed").sum())
mono_p = bool(chk_df[chk_df["check"].str.contains("monotonicity", na=False)]["pass"].all())
h2_ok = bool(hash_df["identical"].all())
best_sup = best.min_support
best_lift = float(best.lift_max)
rec_sup = 0.0025
display(Markdown(f"""
## Kesimpulan — Menjawab 5 Pertanyaan Evaluasi

**P1 — Pengaruh minSupport terhadap volume & waktu.**
Menurunkan `minSupport` (0.01 → 0.005 → 0.0025) **menaikkan** itemset secara **monoton**
(monotonicity {"LULUS" if mono_p else "GAGAL"} di Cell 6). Kenaikan didominasi pasangan
(`len_2`); **`len_ge3 = 0` di semua support**. Waktu (`labeling` & `collect_rules`) cenderung
naik tetapi wall-clock bervariance tinggi (cold start JVM/HDFS) → tren naik, bukan linear.

**P2 — Pengaruh minConfidence terhadap itemset vs rules.**
`minConfidence` **hanya** memfilter rules. **[TERUKUR]** SHA-256 itemset (set-of-rows) per support
**identik** (`identical` = {", ".join(str(bool(x)) for x in hash_df['identical'])}) berapapun
confidence-nya (Cell 16). Ini membuktikan arsitektur dua tahap FP-Growth.

**P3 — Trade-off cakupan vs kekuatan.**
Cakupan terbesar di 0.0025/0.20; namun lift maksimum (lift_max = {best_lift:.2f} di support
{best_sup:g}) didominasi **varian soft drinks** (substitusi, bukan cross-sell). Kekuatan yang
**bermakna bisnis** ada pada skenario confidence ≥ 0.40 (rule buah → bananas, lift ~{fruit['lift'].mean():.1f},
confidence {conf_lo:.2f}–{conf_hi:.2f}).

**P4 — Pola bisnis utama.**
Consequent dominan pada rare strong rules adalah **BANANAS** (`1082185`); bananas = **hub/anchor
fruit** terhadap {n_uniq} antecedent buah (**{n_uniq} unique associations** dari **{n_inst} rule
instances**). Tidak ada itemset 3+ produk; **pairwise dominance** konsisten dengan {pct_1:.2f}%
basket 1 item dan granularitas `PRODUCT_ID` ({N_PRODUK_UNIK:,} produk unik).

**P5 — Titik operasi yang direkomendasikan.**
- **Analisis bisnis / bundling:** `minSupport = 0.0025`, `minConfidence = 0.40` (panel
  fruit→bananas, {n_uniq} associations, stabil lintas support).
- **Eksplorasi recall maksimum:** `minSupport = 0.0025`, `minConfidence = 0.20` **dengan** filter
  manual membuang varian SKU.
- **Baseline 0.01/0.40 (0 rules)** tetap valid (conf rule yang ada ≈ 0.24 < 0.4).
- **`minSupport = 0.001` tidak direkomendasikan** — OOM (exit 52) pada mesin single-node ini.

> **Disclaimer wajib:** kesimpulan valid untuk dataset **single-node** Spark `local[*]`, consequent
> **satu item** (batasan MLlib), item = **`PRODUCT_ID`**, dan panel **2.500 rumah tangga** Dunnhumby.
> Asosiasi **bukan kausalitas**, lift bukan bukti sebab-akibat. Total run: {n_success} sukses +
> {n_failed} failed (P3 OOM tetap ditampilkan).
"""))
''')

# ==========================================================================
# CELL 23 — Keterbatasan (dinamis)
# ==========================================================================
code('''
# 23. Keterbatasan — teks dinamis dengan angka dari konteks
n_ge3_23 = int(pd.to_numeric(tabel_utama["len_ge3"], errors="coerce").fillna(0).sum())
display(Markdown(f"""
## Keterbatasan (Limitations)

1. **Single-node Docker, `local[*]`.** Bukan cluster sesungguhnya. Runtime = perbandingan relatif
   pada mesin i5-12450HX / 12 logical CPU / RAM container ~5.6 GB, **bukan benchmark produksi**.
2. **Single-consequent.** Spark MLlib `AssociationRules` hanya menghasilkan consequent **satu item**;
   pola "fruit A + fruit B → bananas" (consequent multi-item) tak dapat diekspresikan.
3. **Panel 2.500 rumah tangga.** Basket tidak independen (pembelian berulang oleh household sama)
   → asumsi independensi lift **dilanggar ringan**; interpretasi hati-hati.
4. **`items_ids` vs readable tidak sejajar.** Beberapa `PRODUCT_ID` berbagi label identik
   (mis. beberapa "FLUID MILK WHITE ONLY") → analisis kuantitatif memakai `antecedent_ids`,
   bukan label.
5. **Granularitas PRODUCT_ID.** {N_PRODUK_UNIK:,} produk unik + {pct_1:.2f}% basket 1 item →
   **`len_ge3 = {n_ge3_23}`** dan **pairwise dominance** (karakteristik data, bukan kelemahan algoritme).
6. **Timing non-monotonic & bervariance.** Timing internal pakai `time.time()` (non-monotonic;
   `write_hdfs` bisa negatif, contoh −0.064 s). Wall-clock (`_meta.json`, `time.monotonic`) termasuk
   startup/shutdown Spark & cold start → **jangan** kutip satu angka sebagai "runtime FP-Growth".
7. **Top-1/top-2 lift ≈ {lift_top:.0f} adalah interpretasi.** Dua SKU soft drinks kemasan
   (8090537, 8090521) semantik hampir identik → **substitusi/duplikasi**, bukan cross-sell.
8. **Bias top-20 ke support rendah.** Lift = confidence / support(consequent); item langka
   terhadap consequent populer memberi lift besar secara matematis. Top-20 bukan representasi
   pola belanja umum.
9. **Tidak ada validasi bisnis / ground truth.** Tak ada konfirmasi domain expert bahwa pasangan
   fruit→bananas "benar" secara bisnis; ini asosiasi statistik dari data historis.
10. **Support 0.001 OOM** (exit 52) pada mesin ini → batas atas eksplorasi support terbatas;
    pola 3+ item di support lebih rendah **tak dapat digali** tanpa infrastruktur/RAM lebih besar.
11. **`rare_strong_rules.csv` = {n_inst} rule instances, {n_uniq} unique associations.** Selisih
    karena {int((dup['n_inst'] > 1).sum())} antecedent muncul di dua support (0.005 & 0.0025)
    dengan nilai identik. Jangan kutip "11 rule berbeda" — yang benar **{n_uniq} asosiasi unik**.
12. **Confidence grid tidak seragam.** Grid confidence lebar (0.5–0.1) hanya pada support 0.01;
    support 0.005 & 0.0025 hanya punya conf 0.40 & 0.20. Kesimpulan confidence lintas support
    **terbatas** pada dua level tersebut.
"""))
''')

nb["cells"] = cells
nb["metadata"] = {
    "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
    "language_info": {"name": "python", "version": "3.14"},
}

out = Path(__file__).resolve().parent.parent / "notebooks" / "04_eksperimen_evaluasi_fpgrowth.ipynb"
out.parent.mkdir(parents=True, exist_ok=True)
with open(out, "w", encoding="utf-8") as f:
    nbf.write(nb, f)
print(f"Wrote {out} with {len(cells)} cells")