"""Unit tests for the cleaning / transformation logic (no services needed)."""
import pandas as pd
import pytest

from sales_etl.transform import OUTPUT_COLUMNS, clean_sales

HEADER = ["order_id", "order_date", "customer_id", "product", "category",
          "quantity", "unit_price", "discount", "region", "channel", "payment_method"]


def make_df(rows):
    return pd.DataFrame(rows, columns=HEADER, dtype=str)


@pytest.fixture
def raw():
    return make_df([
        # valid
        ["o1", "2026-11-01 10:00:00", "CUST-00001", "Laptop", "Electronics",
         "2", "899.99", "0.1", "North", "Online", "Card"],
        ["o2", "2026-11-02 11:00:00", "CUST-00002", "Desk", "Furniture",
         "1", "320.0", "0", "South", "In-Store", "Cash"],
        # exact duplicate of o1
        ["o1", "2026-11-01 10:00:00", "CUST-00001", "Laptop", "Electronics",
         "2", "899.99", "0.1", "North", "Online", "Card"],
        # messy text + missing price -> repaired, loaded
        ["o3", "2026-11-03 12:00:00", "cust-00003", "  laptop ", "electronics",
         "1", "", "0", "NORTH", "online", "card"],
        # invalid rows -> rejected
        ["o4", "2026-11-04 09:00:00", "CUST-00004", "Blender", "Appliances",
         "-1", "59.99", "0", "East", "Online", "Card"],
        ["o5", "N/A", "CUST-00005", "Jacket", "Apparel",
         "1", "140.0", "0", "West", "Online", "Card"],
        ["o6", "2026-11-06 09:00:00", "", "Coffee Maker", "Appliances",
         "1", "79.9", "0", "Central", "Online", "Card"],
    ])


def test_stats(raw):
    _, _, stats = clean_sales(raw)
    assert stats["rows_raw"] == 7
    assert stats["rows_duplicate"] == 1
    assert stats["rows_rejected"] == 3
    assert stats["rows_loaded"] == 3


def test_output_columns_and_no_nulls(raw):
    clean, _, _ = clean_sales(raw)
    assert list(clean.columns) == OUTPUT_COLUMNS
    assert clean.isna().sum().sum() == 0
    assert clean["order_id"].is_unique


def test_rejection_reasons(raw):
    _, rejected, stats = clean_sales(raw)
    reasons = dict(zip(rejected["order_id"], rejected["reject_reason"]))
    assert reasons == {
        "o4": "invalid_quantity",
        "o5": "invalid_order_date",
        "o6": "missing_customer_id",
    }
    assert sum(stats["reject_reasons"].values()) == 3


def test_text_is_normalised(raw):
    clean, _, _ = clean_sales(raw)
    row = clean.set_index("order_id").loc["o3"]
    assert row["product"] == "Laptop"
    assert row["category"] == "Electronics"
    assert row["region"] == "North"
    assert row["customer_id"] == "CUST-00003"


def test_missing_price_imputed_from_same_product(raw):
    clean, _, _ = clean_sales(raw)
    assert clean.set_index("order_id").loc["o3", "unit_price"] == pytest.approx(899.99)


def test_derived_amounts(raw):
    clean, _, _ = clean_sales(raw)
    row = clean.set_index("order_id").loc["o1"]
    assert row["gross_amount"] == pytest.approx(1799.98)
    assert row["net_amount"] == pytest.approx(1619.98)
    assert str(row["order_day"]) == "2026-11-01"
    assert (clean["net_amount"] <= clean["gross_amount"]).all()


def test_all_rows_invalid_returns_empty_frame():
    df = make_df([["x", "bad", "", "Desk", "Furniture", "0", "", "0", "N", "O", "C"]])
    clean, rejected, stats = clean_sales(df)
    assert clean.empty
    assert len(rejected) == 1
    assert stats["rows_loaded"] == 0
