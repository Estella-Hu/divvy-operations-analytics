import csv
import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import matplotlib
matplotlib.use("Agg")

import matplotlib.dates as mdates
import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "artifacts/divvy/evidence"
OUTPUT = ROOT / "artifacts/divvy/figures"
LOCAL = ZoneInfo("America/Chicago")


def main():
    with (EVIDENCE / "observation_window_summary.csv").open(
        encoding="utf-8"
    ) as handle:
        rows = list(csv.DictReader(handle))

    rows.sort(key=lambda row: row["collected_at_utc"])
    if not rows:
        raise ValueError("No observations to plot")

    times = [
        datetime.fromisoformat(
            row["collected_at_utc"].replace("Z", "+00:00")
        ).astimezone(LOCAL)
        for row in rows
    ]
    eligible = [int(row["eligible_stations"]) for row in rows]
    empty = [int(row["empty_stations"]) for row in rows]
    shares = [
        100 * count / denominator if denominator else float("nan")
        for count, denominator in zip(empty, eligible)
    ]

    # Break lines across gaps longer than two minutes.
    # This is a display rule, not a data eligibility rule.
    segments = []
    start = 0
    gaps = []
    for index in range(1, len(times)):
        seconds = (times[index] - times[index - 1]).total_seconds()
        if seconds > 120:
            segments.append((start, index))
            gaps.append((times[index - 1], times[index]))
            start = index
    segments.append((start, len(times)))

    plt.rcParams.update({
        "font.size": 11,
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    fig, axes = plt.subplots(
        2, 1, figsize=(11, 7), sharex=True,
        gridspec_kw={"height_ratios": [2, 1]},
    )

    for left, right in segments:
        axes[0].plot(
            times[left:right], shares[left:right],
            color="#2563eb", marker="o", markersize=3, linewidth=1.5,
        )
        axes[1].plot(
            times[left:right], eligible[left:right],
            color="#0f766e", marker="o", markersize=3, linewidth=1.5,
        )

    for before, after in gaps:
        for axis in axes:
            axis.axvspan(before, after, color="#94a3b8", alpha=0.15)

    axes[0].set_title(
        "Divvy station availability during the collected window",
        loc="left", fontsize=16, fontweight="bold",
    )
    axes[0].set_ylabel("Zero-bike share (%)")
    axes[0].set_ylim(bottom=0)
    axes[1].set_ylabel("Eligible stations")
    axes[1].set_ylim(0, max(eligible) * 1.10)
    axes[1].set_xlabel("Collection time — America/Chicago, December 5, 2026")

    for axis in axes:
        axis.grid(axis="y", alpha=0.25)

    axes[1].xaxis.set_major_locator(mdates.MinuteLocator(interval=10))
    axes[1].xaxis.set_major_formatter(
        mdates.DateFormatter("%H:%M", tz=LOCAL)
    )

    pooled = (
        100 * sum(empty) / sum(eligible)
        if sum(eligible) else None
    )
    pooled_text = f"{pooled:.2f}%" if pooled is not None else "undefined"

    fig.text(
        0.08, 0.035,
        f"{len(rows)} snapshots; pooled zero-bike share: {pooled_text}.\n"
        "Eligible: installed, renting, report age 0–15 min, "
        "and nonnegative available-bike count.\n"
        "Shading marks collection gaps >2 min; no observations are imputed. "
        "Shares describe observations, not empty-time duration.",
        fontsize=9, color="#475569",
    )
    fig.tight_layout(rect=(0, 0.14, 1, 1))

    OUTPUT.mkdir(parents=True, exist_ok=True)
    for extension in ("png", "pdf"):
        path = OUTPUT / f"station_availability_window.{extension}"
        fig.savefig(path, dpi=200, bbox_inches="tight")
        print(f"Saved: {path}")
    plt.close(fig)

    metadata = {
        "source": "observation_window_summary.csv",
        "snapshot_count": len(rows),
        "timezone": "America/Chicago",
        "line_break_threshold_seconds": 120,
        "pooled_empty_share_pct": pooled,
        "collection_gaps_over_120_seconds": [
            {"from": before.isoformat(), "to": after.isoformat()}
            for before, after in gaps
        ],
    }
    (OUTPUT / "station_availability_window_metadata.json").write_text(
        json.dumps(metadata, indent=2), encoding="utf-8"
    )


if __name__ == "__main__":
    main()