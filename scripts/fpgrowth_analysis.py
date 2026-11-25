#!/usr/bin/env python3
"""Implementasi FP-Growth menggunakan Spark MLlib.

Script ini merupakan bagian Anggota 3 (Implementasi Algoritma FP-Growth).

Alur kerja:
  1. Membaca data basket hasil preprocessing (Anggota 2) dari HDFS.
  2. Membangun pemetaan PRODUCT_ID -> nama produk.
  3. Menjalankan algoritma FP-Growth.
  4. Menghasilkan frequent itemsets dan association rules.
  5. Menyimpan hasil ke HDFS (parquet) dan salinan CSV ke results/.

Contoh penggunaan:
  docker exec -it bigdata-spark spark-submit --master local[*] \
      scripts/fpgrowth_analysis.py \
      --min-support 0.01 \
      --min-confidence 0.4
"""

import argparse
import json
import time
from pathlib import Path

from pyspark.ml.fpm import FPGrowth
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    array_join,
    coalesce,
    col,
    collect_list,
    concat_ws,
    explode,
    max as spark_max,
    sort_array,
    size,
    when,
)

# ==========================================
# DEFAULT PATH
# ==========================================

DEFAULT_BASKETS_PATH = (
    "hdfs://namenode:9000/user/falah/processed/baskets"
)
DEFAULT_CLEANED_PATH = (
    "hdfs://namenode:9000/user/falah/processed/cleaned_transactions"
)
DEFAULT_OUTPUT_PATH = (
    "hdfs://namenode:9000/user/falah/results/fpgrowth"
)
DEFAULT_RESULTS_DIR = "results/fpgrowth"


# ==========================================
# ARGUMENT COMMAND LINE
# ==========================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="Menjalankan FP-Growth pada data basket retail."
    )

    parser.add_argument(
        "--baskets-path",
        default=DEFAULT_BASKETS_PATH,
        help="Path parquet data basket di HDFS.",
    )
    parser.add_argument(
        "--cleaned-path",
        default=DEFAULT_CLEANED_PATH,
        help=(
            "Path parquet data transaksi bersih di HDFS. "
            "Digunakan untuk memetakan PRODUCT_ID ke nama produk."
        ),
    )
    parser.add_argument(
        "--output-path",
        default=DEFAULT_OUTPUT_PATH,
        help="Path dasar penyimpanan hasil di HDFS.",
    )
    parser.add_argument(
        "--results-dir",
        default=DEFAULT_RESULTS_DIR,
        help="Folder lokal untuk menyimpan salinan CSV dan ringkasan.",
    )
    parser.add_argument(
        "--min-support",
        type=float,
        default=0.01,
        help="Minimum support untuk frequent itemsets. Default 0.01.",
    )
    parser.add_argument(
        "--min-confidence",
        type=float,
        default=0.4,
        help="Minimum confidence untuk association rules. Default 0.4.",
    )
    parser.add_argument(
        "--min-items-per-basket",
        type=int,
        default=1,
        help=(
            "Minimal jumlah produk dalam satu basket. "
            "Default 1, artinya seluruh basket dipakai."
        ),
    )
    parser.add_argument(
        "--num-partitions",
        type=int,
        default=0,
        help=(
            "Jumlah partition untuk FP-Growth dan shuffle. "
            "0 memakai pengaturan default Spark."
        ),
    )
    parser.add_argument(
        "--run-name",
        default="baseline",
        help=(
            "Nama keluaran. Berguna ketika beberapa nilai parameter "
            "dijalankan agar hasil tidak saling menimpa."
        ),
    )
    parser.add_argument(
        "--top-n",
        type=int,
        default=500,
        help="Jumlah baris teratas yang disimpan ke CSV. Default 500.",
    )

    return parser.parse_args()


# ==========================================
# PEMETAAN PRODUK
# ==========================================

def build_product_mapping(spark, cleaned_path):
    """Membuat pemetaan PRODUCT_ID ke nama produk.

    Nama produk diambil dari SUB_COMMODITY_DESC, dan jika kosong
    maka digunakan COMMODITY_DESC.
    """

    return (
        spark.read.parquet(cleaned_path)
        .select(
            col("PRODUCT_ID").cast("string").alias("product_id"),
            col("SUB_COMMODITY_DESC"),
            col("COMMODITY_DESC"),
        )
        .groupBy("product_id")
        .agg(
            coalesce(
                spark_max("SUB_COMMODITY_DESC"),
                spark_max("COMMODITY_DESC"),
            ).alias("name")
        )
    )


def load_mapping_or_fallback(spark, cleaned_path):
    """Membaca pemetaan produk, atau kembali ke PRODUCT_ID bila gagal."""

    try:
        mapping = build_product_mapping(spark, cleaned_path).cache()
        total = mapping.count()

        if total == 0:
            raise ValueError("Data pemetaan produk kosong.")

        print(f"Produk terpetakan: {total:,}")
        return mapping

    except Exception as error:
        print(
            "\nPERINGATAN: pemetaan nama produk tidak tersedia.\n"
            f"Alasan: {error}\n"
            "Hasil akan menampilkan PRODUCT_ID saja.\n"
        )
        return spark.createDataFrame(
            [], schema="product_id STRING, name STRING"
        )


# ==========================================
# PENAMBAHAN NAMA PRODUK PADA HASIL
# ==========================================

def add_readable(df, array_column, mapping):
    """Menambahkan kolom *_readable dan *_ids pada kolom array.

    Contoh: items -> items_readable ("1234 - ORGANIC MILK")
            dan items_ids ("1234, 5678").
    """

    other_columns = [c for c in df.columns if c != array_column]

    exploded = df.select(
        *[col(c) for c in other_columns],
        col(array_column),
        explode(col(array_column)).alias("product_id"),
    )

    # Label akhir: "PRODUCT_ID - Nama Produk".
    # Bila nama produk tidak tersedia, cukup PRODUCT_ID saja.
    labeled = exploded.join(mapping, on="product_id", how="left").withColumn(
        "item_label",
        when(col("name").isNull(), col("product_id")).otherwise(
            concat_ws(" - ", col("product_id"), col("name"))
        ),
    )

    return (
        labeled.groupBy(
            *[col(c) for c in other_columns],
            col(array_column),
        )
        .agg(sort_array(collect_list("item_label")).alias("_labels"))
        .withColumn(
            f"{array_column}_readable",
            array_join(col("_labels"), ", "),
        )
        .withColumn(
            f"{array_column}_ids",
            array_join(col(array_column), ", "),
        )
        .drop("_labels", "item_label")
    )


# ==========================================
# FUNGSI UTAMA
# ==========================================

def main():
    args = parse_args()

    if not 0 < args.min_support <= 1:
        raise ValueError("--min-support harus berada di rentang (0, 1].")
    if not 0 <= args.min_confidence <= 1:
        raise ValueError("--min-confidence harus berada di rentang [0, 1].")
    if args.min_items_per_basket < 1:
        raise ValueError("--min-items-per-basket harus minimal 1.")

    started_at = time.time()

    spark = (
        SparkSession.builder
        .appName(f"FP-Growth-{args.run_name}")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    if args.num_partitions > 0:
        spark.conf.set(
            "spark.sql.shuffle.partitions",
            str(args.num_partitions),
        )

    print("=" * 50)
    print("FP-GROWTH MARKET BASKET ANALYSIS")
    print("=" * 50)

    print("\n===== PARAMETER =====")
    print("Minimum support     :", args.min_support)
    print("Minimum confidence  :", args.min_confidence)
    print("Minimal item/basket :", args.min_items_per_basket)
    print("Jumlah partition    :", args.num_partitions or "default")
    print("Nama run            :", args.run_name)

    # ------------------------------------------
    # 1. MEMBACA DATA BASKET
    # ------------------------------------------

    print("\n===== MEMBACA DATA BASKET =====")
    print("Path:", args.baskets_path)

    prepare_started = time.time()

    baskets = spark.read.parquet(args.baskets_path)
    total_baskets = baskets.count()

    if args.min_items_per_basket > 1:
        baskets = baskets.filter(
            size(col("items")) >= args.min_items_per_basket
        )

    baskets = baskets.select("items").cache()
    used_baskets = baskets.count()

    print("Total basket pada data :", f"{total_baskets:,}")
    print("Basket yang dipakai    :", f"{used_baskets:,}")
    print(
        "Basket tidak dipakai   :",
        f"{total_baskets - used_baskets:,}",
    )

    if used_baskets == 0:
        raise ValueError(
            "Tidak ada basket yang memenuhi syarat. "
            "Periksa kembali path data atau --min-items-per-basket."
        )

    # ------------------------------------------
    # 2. MEMBANGUN PEMETAAN PRODUK
    # ------------------------------------------

    print("\n===== PEMETAAN PRODUK =====")
    mapping = load_mapping_or_fallback(spark, args.cleaned_path)

    prepare_time = time.time() - prepare_started

    # ------------------------------------------
    # 3. MENJALANKAN FP-GROWTH
    # ------------------------------------------

    print("\n===== MENJALANKAN FP-GROWTH =====")

    fpgrowth = FPGrowth(
        minSupport=args.min_support,
        minConfidence=args.min_confidence,
        itemsCol="items",
    )

    if args.num_partitions > 0:
        fpgrowth.setNumPartitions(args.num_partitions)

    fit_started = time.time()
    model = fpgrowth.fit(baskets)
    fit_time = time.time() - fit_started

    print(f"Proses fit selesai dalam {fit_time:.2f} detik.")

    # ------------------------------------------
    # 4. FREQUENT ITEMSETS
    # ------------------------------------------

    print("\n===== FREQUENT ITEMSETS =====")

    label_started = time.time()

    itemsets = add_readable(
        model.freqItemsets, "items", mapping
    ).cache()
    itemset_count = itemsets.count()

    label_time = time.time() - label_started

    print("Jumlah frequent itemsets:", f"{itemset_count:,}")

    if itemset_count == 0:
        print(
            "\nTidak ada frequent itemset. "
            "Turunkan --min-support, misalnya ke 0.005 atau 0.001."
        )

    # ------------------------------------------
    # 5. ASSOCIATION RULES
    # ------------------------------------------

    print("\n===== ASSOCIATION RULES =====")

    rules_started = time.time()

    rules = add_readable(
        model.associationRules, "antecedent", mapping
    )
    rules = add_readable(rules, "consequent", mapping).cache()
    rule_count = rules.count()

    rules_time = time.time() - rules_started

    print("Jumlah association rules:", f"{rule_count:,}")

    if rule_count == 0:
        print(
            "\nTidak ada association rules. "
            "Turunkan --min-confidence, misalnya ke 0.2 atau 0.1."
        )

    # ------------------------------------------
    # 6. MENYIMPAN KE HDFS
    # ------------------------------------------

    print("\n===== MENYIMPAN KE HDFS =====")

    write_started = time.time()

    itemset_path = (
        f"{args.output_path}/{args.run_name}/frequent_itemsets"
    )
    rule_path = (
        f"{args.output_path}/{args.run_name}/association_rules"
    )

    (
        itemsets.orderBy(col("freq").desc())
        .write.mode("overwrite")
        .parquet(itemset_path)
    )
    print("Frequent itemsets:", itemset_path)

    (
        rules.orderBy(col("lift").desc(), col("confidence").desc())
        .write.mode("overwrite")
        .parquet(rule_path)
    )
    print("Association rules:", rule_path)

    write_time = time.time() - write_started

    # ------------------------------------------
    # 7. MENYIMPAN CSV DAN RINGKASAN
    # ------------------------------------------

    print("\n===== MENYIMPAN CSV KE results/ =====")

    csv_dir = Path(args.results_dir) / args.run_name
    csv_dir.mkdir(parents=True, exist_ok=True)

    itemsets_csv = (
        itemsets.orderBy(col("freq").desc())
        .select("items_ids", "items_readable", "freq")
        .limit(args.top_n)
        .toPandas()
    )
    itemsets_csv.to_csv(
        csv_dir / "frequent_itemsets.csv", index=False
    )

    rules_csv = (
        rules.orderBy(col("lift").desc(), col("confidence").desc())
        .select(
            "antecedent_ids",
            "antecedent_readable",
            "consequent_ids",
            "consequent_readable",
            "support",
            "confidence",
            "lift",
        )
        .limit(args.top_n)
        .toPandas()
    )
    rules_csv.to_csv(csv_dir / "association_rules.csv", index=False)

    total_time = time.time() - started_at

    summary = {
        "run_name": args.run_name,
        "parameters": {
            "min_support": args.min_support,
            "min_confidence": args.min_confidence,
            "min_items_per_basket": args.min_items_per_basket,
            "num_partitions": args.num_partitions,
        },
        "data": {
            "baskets_total": total_baskets,
            "baskets_used": used_baskets,
            "frequent_itemsets": itemset_count,
            "association_rules": rule_count,
        },
        "timing_seconds": {
            "prepare": round(prepare_time, 3),
            "fit": round(fit_time, 3),
            "labeling": round(label_time, 3),
            "collect_rules": round(rules_time, 3),
            "write_hdfs": round(write_time, 3),
            "total": round(total_time, 3),
        },
        "paths": {
            "baskets_input": args.baskets_path,
            "itemsets_hdfs": itemset_path,
            "rules_hdfs": rule_path,
            "csv_dir": str(csv_dir),
        },
    }

    with open(csv_dir / "summary.json", "w", encoding="utf-8") as file:
        json.dump(summary, file, indent=2, ensure_ascii=False)

    print("CSV frequent itemsets :", csv_dir / "frequent_itemsets.csv")
    print("CSV association rules :", csv_dir / "association_rules.csv")
    print("Ringkasan             :", csv_dir / "summary.json")

    # ------------------------------------------
    # 8. RINGKASAN AKHIR
    # ------------------------------------------

    print("\n" + "=" * 50)
    print("RINGKASAN FP-GROWTH")
    print("=" * 50)
    print("Basket dipakai        :", f"{used_baskets:,}")
    print("Frequent itemsets     :", f"{itemset_count:,}")
    print("Association rules     :", f"{rule_count:,}")
    print(
        "Waktu persiapan       :",
        f"{prepare_time:.2f} detik",
    )
    print("Waktu fit             :", f"{fit_time:.2f} detik")
    print(
        "Waktu penyimpanan     :",
        f"{write_time:.2f} detik",
    )
    print("Waktu total           :", f"{total_time:.2f} detik")

    print("\nFP-GROWTH SELESAI")

    spark.stop()


if __name__ == "__main__":
    main()
