
import csv
import sqlite3
import tempfile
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
    print("=== PEMERIKSAAN PRODUK DALAM BASKET ===")

    total_rows = 0

    with tempfile.TemporaryDirectory() as temp_dir:
        db_path = Path(temp_dir) / "basket_check.db"
        connection = sqlite3.connect(db_path)
        cursor = connection.cursor()

        cursor.execute("""
            CREATE TABLE basket_products (
                basket_id TEXT,
                product_id TEXT,
                PRIMARY KEY (basket_id, product_id)
            )
        """)

        with open(
            TRANSACTION_FILE,
            "r",
            encoding="utf-8-sig",
            newline=""
        ) as file:
            reader = csv.DictReader(file)

            for row in reader:
                total_rows += 1

                cursor.execute(
                    """
                    INSERT OR IGNORE INTO basket_products
                    VALUES (?, ?)
                    """,
                    (row["BASKET_ID"], row["PRODUCT_ID"])
                )

                if total_rows % 100000 == 0:
                    connection.commit()
                    print(f"Diperiksa: {total_rows:,} baris")

        connection.commit()

        unique_pairs = cursor.execute(
            "SELECT COUNT(*) FROM basket_products"
        ).fetchone()[0]

        basket_stats = cursor.execute("""
            SELECT
                COUNT(*),
                MIN(product_count),
                MAX(product_count),
                AVG(product_count)
            FROM (
                SELECT basket_id, COUNT(*) AS product_count
                FROM basket_products
                GROUP BY basket_id
            )
        """).fetchone()

        top_baskets = cursor.execute("""
            SELECT basket_id, COUNT(*) AS product_count
            FROM basket_products
            GROUP BY basket_id
            ORDER BY product_count DESC
            LIMIT 10
        """).fetchall()

        connection.close()

    print("\n=== HASIL PEMERIKSAAN ===")
    print(f"Total baris transaksi       : {total_rows:,}")
    print(f"Pasangan basket-produk unik: {unique_pairs:,}")
    print(f"Baris produk berulang      : {total_rows - unique_pairs:,}")

    print("\n=== STATISTIK BASKET ===")
    print(f"Jumlah basket               : {basket_stats[0]:,}")
    print(f"Produk paling sedikit       : {basket_stats[1]}")
    print(f"Produk paling banyak        : {basket_stats[2]}")
    print(f"Rata-rata produk per basket : {basket_stats[3]:.2f}")

    print("\n=== 10 BASKET DENGAN PRODUK TERBANYAK ===")
    for basket_id, product_count in top_baskets:
        print(f"Basket {basket_id}: {product_count} produk")

    print("\n=== PEMERIKSAAN SELESAI ===")


if __name__ == "__main__":
    if not TRANSACTION_FILE.exists():
        raise FileNotFoundError(TRANSACTION_FILE)

    main()
