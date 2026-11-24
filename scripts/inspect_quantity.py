
import csv
from collections import Counter
from pathlib import Path

DATA_DIR = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "raw"
    / "dunnhumby_The-Complete-Journey"
    / "dunnhumby_The-Complete-Journey"
    / "dunnhumby_The-Complete-Journey CSV"
)

TRANSACTION_FILE = DATA_DIR / "transaction_data.csv"


def main():
    quantity_counts = Counter()
    samples = []

    with open(
        TRANSACTION_FILE,
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:
        reader = csv.DictReader(file)

        for row in reader:
            try:
                quantity = float(row["QUANTITY"])
            except (ValueError, TypeError):
                continue

            if quantity > 0:
                quantity_counts["positif"] += 1
            elif quantity == 0:
                quantity_counts["nol"] += 1
            else:
                quantity_counts["negatif"] += 1

            if quantity <= 0 and len(samples) < 15:
                samples.append({
                    "BASKET_ID": row["BASKET_ID"],
                    "PRODUCT_ID": row["PRODUCT_ID"],
                    "QUANTITY": row["QUANTITY"],
                    "SALES_VALUE": row["SALES_VALUE"],
                    "RETAIL_DISC": row["RETAIL_DISC"]
                })

    print("=== DISTRIBUSI QUANTITY ===")
    for category in ["positif", "nol", "negatif"]:
        print(f"Quantity {category:8}: {quantity_counts[category]:,}")

    print("\n=== CONTOH DATA QUANTITY <= 0 ===")
    for row in samples:
        print(row)

    print("\n=== PEMERIKSAAN SELESAI ===")


if __name__ == "__main__":
    main()
