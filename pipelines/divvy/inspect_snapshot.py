import json
from datetime import datetime

from collect_once import OUTPUT_ROOT


def load_latest(feed_name):
    files = sorted((OUTPUT_ROOT / feed_name).glob("*.json"))
    if not files:
        raise FileNotFoundError(f"No snapshots found for {feed_name}")

    path = files[-1]
    return path, json.loads(path.read_text(encoding="utf-8"))


def main():
    info_path, info = load_latest("station_information")
    status_path, status = load_latest("station_status")

    info_rows = info["payload"]["data"]["stations"]
    status_rows = status["payload"]["data"]["stations"]

    info_ids = {row["station_id"] for row in info_rows}
    status_ids = {row["station_id"] for row in status_rows}

    print(f"Information file: {info_path.name}")
    print(f"Status file:      {status_path.name}")
    print(f"Information rows: {len(info_rows):,}")
    print(f"Status rows:      {len(status_rows):,}")
    print(f"Duplicate information IDs: {len(info_rows) - len(info_ids)}")
    print(f"Duplicate status IDs:      {len(status_rows) - len(status_ids)}")
    print(f"Status IDs missing information: {len(status_ids - info_ids)}")
    print(f"Information IDs missing status: {len(info_ids - status_ids)}")

    info_time = datetime.fromisoformat(info["collected_at"])
    status_time = datetime.fromisoformat(status["collected_at"])
    print(
        "Collection time difference: "
        f"{abs((status_time - info_time).total_seconds()):.1f} seconds"
    )

    collected_timestamp = status_time.timestamp()
    source_timestamp = status["payload"]["last_updated"]
    print(
        "Status feed age when collected: "
        f"{collected_timestamp - source_timestamp:.1f} seconds"
    )

    rentable = [
        row for row in status_rows
        if row.get("is_installed") == 1
        and row.get("is_renting") == 1
    ]
    returnable = [
        row for row in status_rows
        if row.get("is_installed") == 1
        and row.get("is_returning") == 1
    ]

    empty = [
        row for row in rentable
        if row.get("num_bikes_available") == 0
    ]
    no_docks = [
        row for row in returnable
        if row.get("num_docks_available") == 0
    ]

    print(f"\nStations enabled for rental: {len(rentable):,}")
    print(f"Of those, zero available bikes: {len(empty):,}")
    print(f"Stations enabled for return: {len(returnable):,}")
    print(f"Of those, zero available docks: {len(no_docks):,}")
    print("\nThese are snapshot counts, without a station freshness filter.")


if __name__ == "__main__":
    main()