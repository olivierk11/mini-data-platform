"""
Synthetic sales data generator.

Creates CSV files of fake sales orders and uploads them to the MinIO raw bucket
(s3://<MINIO_BUCKET>/sales/...). A small share of rows is deliberately "dirty"
(missing values, negative quantities, messy text, bad dates, duplicates) so the
Airflow cleaning step has real work to do.

Examples:
    python generate_sales.py                         # 1 file, 500 rows, upload
    python generate_sales.py --files 3 --rows 1000   # 3 files
    python generate_sales.py --no-upload --output output   # local CSV only
"""
import argparse
import csv
import io
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from minio import Minio

# product -> (category, unit price)
PRODUCTS = {
    "Laptop": ("Electronics", 899.99),
    "Smartphone": ("Electronics", 649.00),
    "Headphones": ("Electronics", 129.99),
    "Monitor": ("Electronics", 229.50),
    "Office Chair": ("Furniture", 179.00),
    "Desk": ("Furniture", 320.00),
    "Bookshelf": ("Furniture", 95.00),
    "Coffee Maker": ("Appliances", 79.90),
    "Blender": ("Appliances", 59.99),
    "Microwave": ("Appliances", 119.00),
    "Running Shoes": ("Apparel", 89.95),
    "Jacket": ("Apparel", 140.00),
    "T-Shirt": ("Apparel", 19.99),
}
REGIONS = ["North", "South", "East", "West", "Central"]
CHANNELS = ["Online", "In-Store", "Mobile App"]
PAYMENT_METHODS = ["Card", "Cash", "Mobile Money", "Bank Transfer"]

COLUMNS = [
    "order_id", "order_date", "customer_id", "product", "category",
    "quantity", "unit_price", "discount", "region", "channel", "payment_method",
]


def make_row(days_back: int) -> dict:
    product = random.choice(list(PRODUCTS))
    category, price = PRODUCTS[product]
    order_time = datetime.now(timezone.utc) - timedelta(
        days=random.randint(0, days_back), seconds=random.randint(0, 86_399)
    )
    return {
        "order_id": str(uuid.uuid4()),
        "order_date": order_time.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id": f"CUST-{random.randint(1, 400):05d}",
        "product": product,
        "category": category,
        "quantity": random.choices([1, 2, 3, 4, 5], weights=[50, 25, 12, 8, 5])[0],
        "unit_price": price,
        "discount": random.choice([0, 0, 0, 0.05, 0.10, 0.15]),
        "region": random.choice(REGIONS),
        "channel": random.choice(CHANNELS),
        "payment_method": random.choice(PAYMENT_METHODS),
    }


def make_dirty(row: dict) -> dict:
    """Inject one realistic data-quality problem into a row."""
    row = dict(row)
    problem = random.choice(
        ["missing_customer", "negative_qty", "messy_text", "bad_date", "missing_price"]
    )
    if problem == "missing_customer":
        row["customer_id"] = ""
    elif problem == "negative_qty":
        row["quantity"] = -abs(row["quantity"])
    elif problem == "messy_text":
        row["product"] = f"  {row['product'].lower()} "
        row["region"] = row["region"].upper()
    elif problem == "bad_date":
        row["order_date"] = random.choice(["N/A", "", "2024-13-45"])
    elif problem == "missing_price":
        row["unit_price"] = ""
    return row


def generate_rows(n_rows: int, dirty_rate: float, days_back: int) -> list[dict]:
    rows = []
    for _ in range(n_rows):
        row = make_row(days_back)
        if random.random() < dirty_rate:
            row = make_dirty(row)
        rows.append(row)
    # exact duplicates (about half the dirty rate)
    for _ in range(int(n_rows * dirty_rate / 2)):
        rows.append(dict(random.choice(rows)))
    random.shuffle(rows)
    return rows


def to_csv_bytes(rows: list[dict]) -> bytes:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue().encode("utf-8")


def get_client() -> Minio:
    return Minio(
        os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin123"),
        secure=False,
    )


def ensure_bucket(client: Minio, bucket: str, retries: int = 10) -> None:
    """Create the bucket if needed, retrying while MinIO starts up."""
    for attempt in range(1, retries + 1):
        try:
            if not client.bucket_exists(bucket):
                client.make_bucket(bucket)
                print(f"Created bucket '{bucket}'")
            return
        except Exception as exc:  # noqa: BLE001 - MinIO may still be starting
            print(f"MinIO not ready (attempt {attempt}/{retries}): {exc}")
            time.sleep(3)
    sys.exit("Could not connect to MinIO - is the container running?")


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic sales CSVs")
    parser.add_argument("--files", type=int, default=1, help="number of CSV files")
    parser.add_argument("--rows", type=int, default=500, help="rows per file")
    parser.add_argument("--dirty-rate", type=float, default=0.05,
                        help="share of rows with data-quality issues (0-1)")
    parser.add_argument("--days", type=int, default=90,
                        help="spread order dates over the last N days")
    parser.add_argument("--seed", type=int, help="random seed (reproducible output)")
    parser.add_argument("--output", help="also save CSVs to this local folder")
    parser.add_argument("--no-upload", action="store_true", help="skip MinIO upload")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    bucket = os.getenv("MINIO_BUCKET", "raw-data")
    client = None
    if not args.no_upload:
        client = get_client()
        ensure_bucket(client, bucket)

    for i in range(args.files):
        rows = generate_rows(args.rows, args.dirty_rate, args.days)
        data = to_csv_bytes(rows)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        name = f"sales_{stamp}_{uuid.uuid4().hex[:8]}.csv"

        if args.output:
            os.makedirs(args.output, exist_ok=True)
            with open(os.path.join(args.output, name), "wb") as fh:
                fh.write(data)

        if client:
            client.put_object(
                bucket, f"sales/{name}", io.BytesIO(data), len(data),
                content_type="text/csv",
            )
            print(f"[{i + 1}/{args.files}] uploaded s3://{bucket}/sales/{name} ({len(rows)} rows)")
        else:
            print(f"[{i + 1}/{args.files}] generated {name} ({len(rows)} rows)")


if __name__ == "__main__":
    main()
