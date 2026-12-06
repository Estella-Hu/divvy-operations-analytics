import csv
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")

import matplotlib.dates as mdates
import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[2]


def main():
    source = ROOT / "artifacts/divvy/evidence/daily_windows.csv"
    output = ROOT / "artifacts/divvy/figures"
    output.mkdir(parents=True, exist_ok=True)

    with source.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))

    rows.sort(key=lambda row: row["day"])
    dates = [datetime.fromisoformat(row["day"]) for row in rows]
    trips = [int(row["trip_count"]) for row in rows]
    averages = [
        float(row["moving_average_7d"])
        if row["moving_average_7d"] else float("nan")
        for row in rows
    ]

    fig, ax = plt.subplots(figsize=(11, 6))
    ax.bar(
        dates, trips, width=0.75,
        color="#93c5fd", label="Daily trips",
    )
    ax.plot(
        dates, averages, color="#c2410c", linewidth=2.5,
        label="7-day moving average",
    )

    ax.set_title(
        "Divvy daily trip volume — December 2025",
        loc="left", fontsize=16, fontweight="bold",
    )
    ax.set_ylabel("Trips")
    ax.set_xlabel("Trip start date")
    ax.set_ylim(bottom=0)
    ax.xaxis.set_major_locator(mdates.DayLocator(interval=5))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.2)
    ax.set_axisbelow(True)
    ax.legend(frameon=False)

    fig.text(
        0.08, 0.035,
        "Source: supplied December 2025 Divvy trip file; "
        "positive-duration trips starting in December.\n"
        "Moving average includes the current day and six preceding days; "
        "the first six values are unavailable.\n"
        "All 31 daily results were checked against an independent raw-CSV calculation.",
        fontsize=9, color="#475569",
    )
    fig.tight_layout(rect=(0, 0.15, 1, 1))

    for extension in ("png", "pdf"):
        path = output / f"daily_trips_moving_average.{extension}"
        fig.savefig(path, dpi=200, bbox_inches="tight")
        print(f"Saved: {path}")
    plt.close(fig)


if __name__ == "__main__":
    main()