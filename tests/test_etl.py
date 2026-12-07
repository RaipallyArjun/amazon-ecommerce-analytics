import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import amazon_etl as etl  # noqa: E402


@pytest.fixture
def raw():
    return pd.DataFrame({
        "Order ID": ["A1", "A2", "A3", "A4", "A4"],
        "Date": ["01-02-25", "05-02-25", "10-03-25", "11-03-25", "11-03-25"],
        "Product": ["P"] * 5, "Category": ["C"] * 5,
        "Price": [100, 50, 20, -5, -5],
        "Quantity": [2, 1, 3, 1, 1],
        "Total Sales": [200, 50, 60, -5, -5],
        "Customer Name": ["Ann", "Ann", "Bob", "Bob", "Bob"],
        "Customer Location": ["X"] * 5, "Payment Method": ["Card"] * 5,
        "Status": ["Completed", "Cancelled", "Pending", "Completed", "Completed"],
    })


def test_clean_filters_and_computes(raw):
    df = etl.clean(raw)
    assert set(df["Order_ID"]) == {"A1", "A3"}          # cancelled, negative price, duplicate removed
    assert df["Total_Sales"].tolist() == [200, 60]
    assert df["Profit"].round(2).tolist() == [80.0, 24.0]  # 40% margin


def test_missing_columns_raises(raw):
    with pytest.raises(ValueError):
        etl.clean(raw.drop(columns=["Status"]))


def test_snapshot_date_is_after_last_order(raw):
    assert etl.snapshot_date(etl.clean(raw)) == "2025-03-11"


def test_pipeline_end_to_end(tmp_path):
    result = etl.run(etl.RAW_PATH, tmp_path, f"sqlite:///{tmp_path / 'test.db'}")
    rfm = pd.read_csv(tmp_path / "rfm_results.csv")
    assert (rfm["Recency"] >= 0).all()
    assert rfm["Customer_Segment"].notna().all()
    assert set(rfm["R_Score"]) <= {1, 2, 3, 4, 5}
    seg = pd.read_csv(tmp_path / "segment_summary.csv")
    assert seg["Revenue_Share_Pct"].sum() == pytest.approx(100, abs=0.1)
    monthly = pd.read_csv(tmp_path / "monthly_summary.csv")
    assert monthly["MonthlyRevenue"].sum() == pytest.approx(result["total_sales"])
