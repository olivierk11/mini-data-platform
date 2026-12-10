"""
Pure pandas cleaning/transformation logic for raw sales CSVs.

No Airflow imports here, so this module can be unit-tested on its own.
"""
from __future__ import annotations

import pandas as pd

TEXT_COLUMNS = ["order_id", "customer_id", "product", "category",
                "region", "channel", "payment_method"]
TITLE_CASE_COLUMNS = ["product", "category", "region", "channel", "payment_method"]

OUTPUT_COLUMNS = [
    "order_id", "order_date", "order_day", "customer_id", "product", "category",
    "quantity", "unit_price", "discount", "gross_amount", "net_amount",
    "region", "channel", "payment_method",
]


def _normalise_text(df: pd.DataFrame) -> pd.DataFrame:
    for col in TEXT_COLUMNS:
        df[col] = df[col].astype("string").str.strip().replace("", pd.NA)
    for col in TITLE_CASE_COLUMNS:
        # "  laptop " -> "Laptop", "NORTH" -> "North"
        df[col] = df[col].str.title()
    df["customer_id"] = df["customer_id"].str.upper()
    return df


def _cast_types(df: pd.DataFrame) -> pd.DataFrame:
    df["order_date"] = pd.to_datetime(df["order_date"], format="%Y-%m-%d %H:%M:%S",
                                      errors="coerce")
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["discount"] = pd.to_numeric(df["discount"], errors="coerce").fillna(0).clip(0, 1)
    return df


def _impute_prices(df: pd.DataFrame) -> pd.DataFrame:
    """Fill a missing unit price with the median price of the same product."""
    median_price = df.groupby("product")["unit_price"].transform("median")
    df["unit_price"] = df["unit_price"].fillna(median_price)
    return df


def _rejection_reason(df: pd.DataFrame) -> pd.Series:
    """First failed validation rule per row, or NA if the row is valid."""
    rules = [
        ("missing_order_id", df["order_id"].isna()),
        ("invalid_order_date", df["order_date"].isna()),
        ("missing_customer_id", df["customer_id"].isna()),
        ("missing_product", df["product"].isna()),
        ("invalid_quantity", df["quantity"].isna() | (df["quantity"] <= 0)),
        ("missing_unit_price", df["unit_price"].isna()),
    ]
    reason = pd.Series(pd.NA, index=df.index, dtype="string")
    for name, failed in reversed(rules):   # reversed so the FIRST rule wins
        reason = reason.mask(failed, name)
    return reason


def clean_sales(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """
    Clean and transform a raw sales DataFrame.

    Returns (clean_df, rejected_df, stats).
      clean_df    -> rows ready to load, with derived columns
      rejected_df -> invalid rows plus a 'reject_reason' column
      stats       -> counts for logging / auditing
    """
    rows_raw = len(raw)
    df = raw.copy()

    df = _normalise_text(df)
    df = _cast_types(df)

    # 1. Remove duplicate orders (exact re-sends of the same order_id)
    before = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="first")
    rows_duplicate = before - len(df)

    # 2. Repair what can be repaired
    df = _impute_prices(df)

    # 3. Reject what cannot
    df["reject_reason"] = _rejection_reason(df)
    rejected = df[df["reject_reason"].notna()].copy()
    clean = df[df["reject_reason"].isna()].drop(columns="reject_reason").copy()

    # 4. Derived / business columns
    clean["quantity"] = clean["quantity"].astype(int)
    clean["unit_price"] = clean["unit_price"].round(2)
    clean["order_day"] = clean["order_date"].dt.date
    clean["gross_amount"] = (clean["quantity"] * clean["unit_price"]).round(2)
    clean["net_amount"] = (clean["gross_amount"] * (1 - clean["discount"])).round(2)

    stats = {
        "rows_raw": rows_raw,
        "rows_duplicate": rows_duplicate,
        "rows_rejected": len(rejected),
        "rows_loaded": len(clean),
        "reject_reasons": rejected["reject_reason"].value_counts().to_dict(),
    }
    return clean[OUTPUT_COLUMNS].reset_index(drop=True), rejected, stats
