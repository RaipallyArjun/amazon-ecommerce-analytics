"""Amazon e-commerce analytics pipeline: raw CSV -> clean CSV + SQLite -> RFM / monthly outputs.

Run from anywhere:  python scripts/amazon_etl.py
"""
from __future__ import annotations

import argparse
import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = ROOT / "data" / "raw" / "amazon_sales_data 2025.csv"
PROCESSED_DIR = ROOT / "data" / "processed"
SQL_DIR = ROOT / "sql"
DB_URL = f"sqlite:///{ROOT / 'amazon_ecommerce.db'}"

REQUIRED_COLUMNS = {
    "Order_ID", "Date", "Product", "Category", "Price", "Quantity",
    "Total_Sales", "Customer_Name", "Customer_Location", "Payment_Method", "Status",
}
EXCLUDED_STATUSES = {"Cancelled"}
COST_RATIO = 0.60  # assumed cost = 60% of price (no real cost data in the source)
DATE_FORMAT = "%d-%m-%y"

log = logging.getLogger("amazon_etl")


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Standardise, validate, filter and enrich the raw sales data."""
    df = df.copy()
    df.columns = df.columns.str.strip().str.replace(" ", "_")

    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(f"Raw data is missing required columns: {sorted(missing)}")

    df["Date"] = pd.to_datetime(df["Date"], format=DATE_FORMAT, errors="coerce")
    df["Price"] = pd.to_numeric(df["Price"], errors="coerce")
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")

    before = len(df)
    df = df.drop_duplicates(subset="Order_ID")
    df = df[~df["Status"].isin(EXCLUDED_STATUSES)]
    df = df[(df["Quantity"] > 0) & (df["Price"] > 0)]
    df = df.dropna(subset=["Date"])
    log.info("Rows kept after cleaning: %d of %d", len(df), before)

    df["Total_Sales"] = df["Price"] * df["Quantity"]
    df["OrderYear"] = df["Date"].dt.year
    df["OrderMonth"] = df["Date"].dt.month
    df["OrderYearMonth"] = df["Date"].dt.to_period("M").astype(str)
    df["CohortMonth"] = (
        df.groupby("Customer_Name")["Date"].transform("min").dt.to_period("M").astype(str)
    )

    df["Cost_Per_Unit"] = df["Price"] * COST_RATIO
    df["Total_Cost"] = df["Cost_Per_Unit"] * df["Quantity"]
    df["Profit"] = df["Total_Sales"] - df["Total_Cost"]
    return df.reset_index(drop=True)


def snapshot_date(df: pd.DataFrame) -> str:
    """Recency reference = day after the last order, so Recency is never negative."""
    return (df["Date"].max() + pd.Timedelta(days=1)).strftime("%Y-%m-%d")


def run_sql_file(engine, name: str, **params) -> pd.DataFrame:
    query = (SQL_DIR / name).read_text(encoding="utf-8")
    with engine.connect() as conn:
        return pd.read_sql(text(query), conn, params=params)


def segment_summary(rfm: pd.DataFrame) -> pd.DataFrame:
    """Per-segment size, revenue share and average revenue per customer (historical CLV proxy)."""
    total = rfm["Monetary"].sum()
    out = (
        rfm.groupby("Customer_Segment")
        .agg(Customers=("Customer_Name", "count"),
             Revenue=("Monetary", "sum"),
             Avg_CLV=("Monetary", "mean"),
             Avg_Orders=("Frequency", "mean"),
             Avg_Recency_Days=("Recency", "mean"))
        .assign(Revenue_Share_Pct=lambda d: d["Revenue"] / total * 100)
        .round(2)
        .sort_values("Revenue", ascending=False)
        .reset_index()
    )
    return out


def kpis(df: pd.DataFrame) -> dict:
    sales, profit = df["Total_Sales"].sum(), df["Profit"].sum()
    return {
        "total_sales": round(float(sales), 2),
        "total_profit": round(float(profit), 2),
        "profit_margin_pct": round(float(profit / sales * 100), 2),
        "orders": int(df["Order_ID"].nunique()),
        "customers": int(df["Customer_Name"].nunique()),
        "avg_order_value": round(float(sales / df["Order_ID"].nunique()), 2),
    }


def run(raw_path: Path = RAW_PATH, out_dir: Path = PROCESSED_DIR, db_url: str = DB_URL) -> dict:
    log.info("ETL started")
    out_dir.mkdir(parents=True, exist_ok=True)

    df = clean(pd.read_csv(raw_path))
    df.to_csv(out_dir / "amazon_sales_cleaned.csv", index=False)

    engine = create_engine(db_url)
    df.to_sql("sales_data", engine, if_exists="replace", index=False)

    ref = snapshot_date(df)
    log.info("RFM snapshot date: %s", ref)
    rfm = run_sql_file(engine, "rfm_segmentation.sql", ref_date=ref)
    rfm.to_csv(out_dir / "rfm_results.csv", index=False)

    segments = segment_summary(rfm)
    segments.to_csv(out_dir / "segment_summary.csv", index=False)

    monthly = run_sql_file(engine, "sales_aggregation.sql")
    monthly.to_csv(out_dir / "monthly_summary.csv", index=False)

    result = kpis(df)
    log.info("KPIs: %s", result)
    log.info("ETL completed")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", type=Path, default=RAW_PATH, help="path to raw CSV")
    parser.add_argument("--out", type=Path, default=PROCESSED_DIR, help="output directory")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    run(args.raw, args.out)


if __name__ == "__main__":
    main()
