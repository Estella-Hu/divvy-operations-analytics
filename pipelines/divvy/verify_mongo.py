import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path

from pymongo import ReplaceOne

from collect_once import OUTPUT_ROOT, PROJECT_ROOT
from mongo_connection import connect_mongo


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", required=True)
    args = parser.parse_args()

    report_path = Path(args.report)
    report = json.loads(report_path.read_text(encoding="utf-8"))

    if report.get("passed") is not True:
        raise ValueError("The SQL/Python verification must pass first")

    raw_path = (
        OUTPUT_ROOT / "station_status" / report["snapshot_file"]
    )
    raw_bytes = raw_path.read_bytes()
    snapshot_id = hashlib.sha256(raw_bytes).hexdigest()

    if snapshot_id != report["snapshot_sha256"]:
        raise ValueError("Snapshot fingerprint does not match the report")

    snapshot = json.loads(raw_bytes)
    rows = snapshot["payload"]["data"]["stations"]
    station_ids = [row.get("station_id") for row in rows]

    if (
        not rows
        or any(not value for value in station_ids)
        or len(station_ids) != len(set(station_ids))
    ):
        raise ValueError("Empty snapshot or invalid station IDs")

    collected_at = datetime.fromisoformat(snapshot["collected_at"])
    observed_epoch = collected_at.timestamp()
    threshold = report["freshness_threshold_seconds"]

    operations = []
    for station in rows:
        document_id = f"{snapshot_id}:{station['station_id']}"
        document = {
            "_id": document_id,
            "snapshot_id": snapshot_id,
            "snapshot_file": raw_path.name,
            "collected_at": collected_at,
            "observed_epoch": observed_epoch,
            "station": station,
        }
        operations.append(
            ReplaceOne(
                {"_id": document_id},
                document,
                upsert=True,
            )
        )

    pipeline = [
        {
            "$match": {
                "snapshot_id": snapshot_id,
                "station.is_installed": 1,
                "station.is_renting": 1,
                "station.last_reported": {
                    "$type": "number",
                    "$gt": 0,
                },
                "station.num_bikes_available": {
                    "$type": "number",
                    "$gte": 0,
                },
            }
        },
        {
            "$set": {
                "age_seconds": {
                    "$subtract": [
                        "$observed_epoch",
                        "$station.last_reported",
                    ]
                }
            }
        },
        {
            "$match": {
                "age_seconds": {"$gte": 0, "$lte": threshold}
            }
        },
        {
            "$group": {
                "_id": None,
                "eligible_stations": {"$sum": 1},
                "empty_stations": {
                    "$sum": {
                        "$cond": [
                            {"$eq": ["$station.num_bikes_available", 0]},
                            1,
                            0,
                        ]
                    }
                },
            }
        },
    ]

    client, database = connect_mongo()
    try:
        collection = database["station_snapshots"]
        collection.create_index("snapshot_id")

        result = collection.bulk_write(operations, ordered=False)
        stored_count = collection.count_documents(
            {"snapshot_id": snapshot_id}
        )

        if stored_count != len(rows):
            raise AssertionError("Stored document count does not match")

        aggregated = list(collection.aggregate(pipeline))
        mql_result = (
            {
                "eligible_stations": aggregated[0]["eligible_stations"],
                "empty_stations": aggregated[0]["empty_stations"],
            }
            if aggregated
            else {"eligible_stations": 0, "empty_stations": 0}
        )

        sql_result = {
            key: report["duckdb"][key]
            for key in ("eligible_stations", "empty_stations")
        }
        passed = mql_result == sql_result

        evidence = {
            "snapshot_file": raw_path.name,
            "snapshot_sha256": snapshot_id,
            "sql_report": report_path.name,
            "stored_documents": stored_count,
            "metric_definition": report["metric_definition"],
            "sql": sql_result,
            "mql": mql_result,
            "aggregation_pipeline": pipeline,
            "passed": passed,
        }
        destination = (
            PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
            / f"mongo_check_{raw_path.stem}.json"
        )
        destination.write_text(
            json.dumps(evidence, indent=2) + "\n",
            encoding="utf-8",
        )

        print(f"Snapshot: {raw_path.name}")
        print(f"New documents: {result.upserted_count}")
        print(f"Existing documents matched: {result.matched_count}")
        print(f"Documents for this snapshot: {stored_count}")
        print(f"SQL: {sql_result}")
        print(f"MQL: {mql_result}")
        print(f"Evidence: {destination.relative_to(PROJECT_ROOT)}")

        if not passed:
            raise AssertionError("FAIL: SQL and MQL differ")
        print("PASS: SQL and MQL agree")

    finally:
        client.close()


if __name__ == "__main__":
    main()