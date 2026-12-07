# Amazon E-commerce Analytics

[![CI](https://github.com/RaipallyArjun/amazon-ecommerce-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/RaipallyArjun/amazon-ecommerce-analytics/actions/workflows/ci.yml)

End-to-end analytics pipeline on Amazon e-commerce sales data: **Python (ETL) → SQLite/SQL (RFM, aggregation) → Power BI dashboard**.

![Dashboard](powerbi/E-commerce%20Dashboard.png)

## Business questions
- How are revenue and profit trending month to month?
- Who are the top customers, and how concentrated is revenue?
- Which RFM segments (Champions, Loyal, At Risk, Potential, Lost) drive the most value?
- What is the average Customer Lifetime Value (CLV) per segment?

## Key results (Feb – early Apr 2025, cancelled orders excluded)
| Metric | Value |
|---|---|
| Total sales | 178,815 |
| Total profit | 71,526 (40% margin) |
| Orders / customers | 173 / 10 |
| Average order value | 1,033.61 |

| Segment | Customers | Avg CLV | Revenue share |
|---|---|---|---|
| At Risk | 3 | 17,987 | 30% |
| Loyal Customers | 2 | 22,420 | 25% |
| Potential | 3 | 12,602 | 21% |
| Champions | 1 | 26,005 | 15% |
| Lost Customers | 1 | 16,205 | 9% |

Full write-up: [reports/insights_summary.md](reports/insights_summary.md). Charts: [reports/figures/](reports/figures/).

## Project structure
```
data/raw/            source CSV
data/processed/      cleaned data, rfm_results, segment_summary, monthly_summary
sql/                 rfm_segmentation.sql, sales_aggregation.sql (used by the pipeline)
scripts/             amazon_etl.py (pipeline), make_charts.py
tests/               pytest suite
powerbi/             dashboard screenshot
reports/             insights + figures
.github/workflows/   CI (tests + pipeline run)
```

## Run it
```bash
python -m venv .venv
source .venv/Scripts/activate        # Git Bash on Windows (use .venv/bin/activate on Linux/macOS)
pip install -r requirements-dev.txt

python scripts/amazon_etl.py         # clean data, build SQLite DB, RFM, monthly + segment summaries
python scripts/make_charts.py        # PNG charts into reports/figures/
pytest                               # run tests
```

## Methodology
- **Cleaning:** parse dates (`dd-mm-yy`), drop cancelled orders, duplicates, and non-positive price/quantity.
- **Profit:** the source has no cost data, so cost is **assumed to be 60% of price** (`COST_RATIO` in `scripts/amazon_etl.py`). Profit and margin are therefore modelled, not observed.
- **RFM:** Recency is measured from the day after the last order in the data (no hard-coded date). Each of R, F, M is scored 1–5 with `NTILE(5)`; segments are rule-based (see `sql/rfm_segmentation.sql`).
- **CLV:** historical revenue per customer within each segment (a descriptive proxy, not a predictive model).
- **Caveat:** only 10 customers and ~2 months of data, so segment results are illustrative.

## Tech stack
Python (pandas, SQLAlchemy, matplotlib), SQLite, SQL (CTEs, window functions), Power BI / DAX, pytest, GitHub Actions.
