from datetime import datetime

from inspect_snapshot import load_latest


def main():
    _, information = load_latest("station_information")
    status_path, status = load_latest("station_status")

    info_by_id = {
        row["station_id"]: row
        for row in information["payload"]["data"]["stations"]
    }
    observed_at = datetime.fromisoformat(
        status["collected_at"]
    ).timestamp()

    rows = status["payload"]["data"]["stations"]
    rentable = [
        row for row in rows
        if row.get("is_installed") == 1
        and row.get("is_renting") == 1
    ]

    def age_seconds(row):
        timestamp = row.get("last_reported")
        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
            or timestamp <= 0
        ):
            return None
        return observed_at - timestamp

    def has_positive_capacity(row):
        info = info_by_id.get(row["station_id"], {})
        capacity = info.get("capacity")
        return (
            isinstance(capacity, (int, float))
            and not isinstance(capacity, bool)
            and capacity > 0
        )

    print(f"Status file: {status_path.name}")
    print(f"Rentable stations: {len(rentable):,}")

    missing_time = sum(age_seconds(row) is None for row in rentable)
    future_time = sum(
        age_seconds(row) is not None and age_seconds(row) < 0
        for row in rentable
    )

    print(f"Missing or invalid last_reported: {missing_time}")
    print(f"Future last_reported: {future_time}")

    print("\nFreshness sensitivity, measured at collection time:")
    print("Max age | Eligible | Zero bikes | Zero-bike share")

    for minutes in (5, 15, 30, 60):
        eligible = [
            row for row in rentable
            if age_seconds(row) is not None
            and 0 <= age_seconds(row) <= minutes * 60
            and has_positive_capacity(row)
        ]
        empty = sum(
            row.get("num_bikes_available") == 0
            for row in eligible
        )
        share = (
            f"{empty / len(eligible):.1%}"
            if eligible else "N/A"
        )
        print(
            f"{minutes:>4} min | {len(eligible):>8} | "
            f"{empty:>10} | {share:>15}"
        )

    print("\nCapacity groups among rentable stations with zero bikes:")
    groups = {"positive": 0, "zero": 0, "missing_or_invalid": 0}

    for row in rentable:
        if row.get("num_bikes_available") != 0:
            continue
        capacity = info_by_id.get(row["station_id"], {}).get("capacity")
        if has_positive_capacity(row):
            groups["positive"] += 1
        elif capacity == 0:
            groups["zero"] += 1
        else:
            groups["missing_or_invalid"] += 1

    for name, count in groups.items():
        print(f"{name}: {count}")


if __name__ == "__main__":
    main()