"""Create static PNG charts from the processed outputs (reports/figures/)."""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
PROC = ROOT / "data" / "processed"
FIG = ROOT / "reports" / "figures"
BLUE, ORANGE = "#2a6fdb", "#e8833a"


def style(ax, title, ylabel):
    ax.set_title(title, loc="left", fontsize=13, fontweight="bold")
    ax.set_ylabel(ylabel)
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.25)
    ax.set_axisbelow(True)


def main():
    FIG.mkdir(parents=True, exist_ok=True)

    m = pd.read_csv(PROC / "monthly_summary.csv")
    fig, ax = plt.subplots(figsize=(7, 4))
    x = range(len(m))
    ax.bar([i - 0.2 for i in x], m["MonthlyRevenue"], 0.4, label="Revenue", color=BLUE)
    ax.bar([i + 0.2 for i in x], m["MonthlyProfit"], 0.4, label="Profit", color=ORANGE)
    ax.set_xticks(list(x), m["SalesMonth"])
    style(ax, "Monthly revenue and profit", "Amount")
    ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(FIG / "monthly_revenue.png", dpi=150)
    plt.close(fig)

    s = pd.read_csv(PROC / "segment_summary.csv").sort_values("Revenue")
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh(s["Customer_Segment"], s["Revenue_Share_Pct"], color=BLUE)
    for i, v in enumerate(s["Revenue_Share_Pct"]):
        ax.text(v + 0.5, i, f"{v:.0f}%", va="center")
    style(ax, "Revenue share by RFM segment", "")
    ax.set_xlabel("% of revenue")
    ax.grid(axis="y", alpha=0)
    fig.tight_layout()
    fig.savefig(FIG / "segment_revenue_share.png", dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    main()
