
import csv
from pathlib import Path

# Lokasi dataset
DATA_DIR = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "raw"
    / "dunnhumby_The-Complete-Journey"
    / "dunnhumby_The-Complete-Journey"
    / "dunnhumby_The-Complete-Journey CSV"
)

TRANSACTION_FILE = DATA_DIR / "transaction_data.csv"
PRODUCT_FILE = DATA_DIR / "product.csv"


def inspect_transactions():
    print("\n=== PEMERIKSAAN DATA TRANSAKSI ===")

    total_rows = 0
    baskets = set()
    products = set()
    households = set()
    missing = {}
    non_positive_quantity = 0

    with open(TRANSACTION_FILE, "r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            total_rows += 1

            for column, value in row.items():
                if value is None or value.strip() == "":
                    missing[column] = missing.get(column, 0) + 1

            baskets.add(row["BASKET_ID"])
            products.add(row["PRODUCT_ID"])
            households.add(row["household_key"])

            try:
                if float(row["QUANTITY"]) <= 0:
                    non_positive_quantity += 1
            except (ValueError, TypeError):
                pass

    print(f"Total baris transaksi : {total_rows:,}")
    print(f"Transaksi unik        : {len(baskets):,}")
    print(f"Produk unik           : {len(products):,}")
    print(f"Konsumen unik         : {len(households):,}")
    print(f"Quantity <= 0         : {non_positive_quantity:,}")

    print("\nData kosong:")
    if missing:
        for column, count in missing.items():
            print(f"- {column}: {count:,}")
    else:
        print("Tidak ditemukan.")


def inspect_products():
    print("\n=== PEMERIKSAAN DATA PRODUK ===")

    total_rows = 0
    product_ids = set()

    with open(PRODUCT_FILE, "r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        for row in reader:
            total_rows += 1
            product_ids.add(row["PRODUCT_ID"])

    print(f"Total baris produk : {total_rows:,}")
    print(f"ID produk unik     : {len(product_ids):,}")


if __name__ == "__main__":
    if not TRANSACTION_FILE.exists():
        raise FileNotFoundError(TRANSACTION_FILE)

    if not PRODUCT_FILE.exists():
        raise FileNotFoundError(PRODUCT_FILE)

    inspect_transactions()
    inspect_products()

    print("\n=== PEMERIKSAAN SELESAI ===")
