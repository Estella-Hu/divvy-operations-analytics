import csv
import io
import json
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[2]
SOURCE = (
    ROOT / "artifacts/divvy/history/downloads"
    / "202512-divvy-tripdata.zip"
)
FIGURES = ROOT / "artifacts/divvy/figures"
EVIDENCE = ROOT / "artifacts/divvy/evidence"
FIGURES.mkdir(parents=True, exist_ok=True)
EVIDENCE.mkdir(parents=True, exist_ok=True)

missing = Counter()
durations = []
total = invalid = nonpositive = 0

with zipfile.ZipFile(SOURCE) as archive:
    members = [
        name for name in archive.namelist()
        if name.lower().endswith(".csv")
        and not name.startswith("__MACOSX/")
    ]
    if len(members) != 1:
        raise ValueError(f"Expected one CSV; found {members}")

    with archive.open(members[0]) as binary:
        reader = csv.DictReader(
            io.TextIOWrapper(binary, encoding="utf-8-sig")
        )
        columns = reader.fieldnames
        for row in reader:
            total += 1
            for column in columns:
                if not (row.get(column) or "").strip():
                    missing[column] += 1

            try:
                start = datetime.fromisoformat(row["started_at"].strip())
                end = datetime.fromisoformat(row["ended_at"].strip())
            except (ValueError, TypeError):
                invalid += 1
                continue

            seconds = (end - start).total_seconds()
            if seconds <= 0:
                nonpositive += 1
            else:
                durations.append(seconds / 60)

assert total == invalid + nonpositive + len(durations)

# Exact linear-interpolation quantiles of positive durations.
ordered = sorted(durations)


def quantile(probability):
    position = (len(ordered) - 1) * probability
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] + fraction * (ordered[upper] - ordered[lower])


# Right-closed bins: (0, 5], (5, 10], ..., (1440, infinity).
bounds = [5, 10, 20, 30, 60, 120, 1440, float("inf")]
labels = [
    "0–5", "5–10", "10–20", "20–30",
    "30–60", "60–120", "120–1440", ">1440",
]
counts = [0] * len(bounds)
for minutes in durations:
    for index, upper in enumerate(bounds):
        if minutes <= upper:
            counts[index] += 1
            break

assert sum(counts) == len(durations)

report = {
    "source": SOURCE.name,
    "scope": "All rows in the supplied CSV; no December-start filter",
    "timestamp_assumption": "Source timestamps are local wall-clock times",
    "raw_rows": total,
    "missing_by_column": {
        column: missing[column] for column in columns
    },
    "invalid_timestamp_rows": invalid,
    "nonpositive_duration_rows": nonpositive,
    "positive_duration_rows": len(durations),
    "positive_duration_minutes": {
        "median": quantile(0.5),
        "p95": quantile(0.95),
        "p99": quantile(0.99),
        "maximum": max(durations),
    },
    "over_24h_rows": counts[-1],
    "duration_bins": dict(zip(labels, counts)),
    "bin_definition": "Minutes; lower bound excluded, upper bound included",
}
(EVIDENCE / "history_eda_summary.json").write_text(
    json.dumps(report, indent=2) + "\n", encoding="utf-8"
)

fig, axes = plt.subplots(1, 2, figsize=(15, 6))
fig.subplots_adjust(left=0.19, right=0.98, bottom=0.28, wspace=0.40)

items = sorted(
    ((column, missing[column]) for column in columns if missing[column]),
    key=lambda item: item[1],
)
if items:
    names, values = zip(*items)
    percentages = [100 * value / total for value in values]
    axes[0].barh(names, percentages, color="#4785BD")
    for index, (percent, count) in enumerate(zip(percentages, values)):
        axes[0].text(
            percent + 0.4, index,
            f"{percent:.1f}% ({count:,})",
            va="center", fontsize=9,
        )
    axes[0].set_xlim(0, max(percentages) * 1.55)
else:
    axes[0].text(
        0.5, 0.5, "No missing values",
        transform=axes[0].transAxes, ha="center",
    )
axes[0].set_title("Missing values by field")
axes[0].set_xlabel("Percent of all CSV rows")
axes[0].grid(axis="x", alpha=0.2)
axes[0].set_axisbelow(True)

axes[1].bar(labels, counts, color="#4785BD")
axes[1].set_yscale("log")
axes[1].set_ylim(0.8, max(counts) * 3)
for index, count in enumerate(counts):
    if count:
        axes[1].text(
            index, count * 1.15, f"{count:,}",
            ha="center", fontsize=9,
        )
axes[1].tick_params(axis="x", rotation=45)
axes[1].set_title("Positive trip durations")
axes[1].set_xlabel("Duration bins (minutes; unequal widths)")
axes[1].set_ylabel("Trips (log scale)")
axes[1].grid(axis="y", alpha=0.2)
axes[1].set_axisbelow(True)

fig.suptitle("Divvy historical data quality and duration profile", fontsize=17)
fig.text(
    0.05, 0.05,
    f"Source: {SOURCE.name}; all {total:,} CSV rows.\n"
    f"Invalid timestamps: {invalid:,}; nonpositive durations: {nonpositive:,}; "
    f"positive trips over 24 hours: {counts[-1]:,}.\n"
    "Missing means an empty or whitespace-only field. "
    "Only fields with missing values are shown.\n"
    "Duration bars show counts in unequal-width bins, not probability density; "
    "long trips are retained, not automatically classified as errors.",
    fontsize=10, color="#526075",
)

for extension in ("png", "pdf"):
    destination = FIGURES / f"history_eda.{extension}"
    fig.savefig(destination, dpi=180, bbox_inches="tight")
    print(f"Saved: {destination}")
plt.close(fig)

print(json.dumps(report, indent=2))