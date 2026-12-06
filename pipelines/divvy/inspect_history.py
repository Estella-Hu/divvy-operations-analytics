import csv
import hashlib
import io
import json
from itertools import islice
from zipfile import ZipFile

from collect_once import PROJECT_ROOT


def main():
    archive = (
        PROJECT_ROOT / "artifacts" / "divvy" / "history"
        / "downloads" / "202512-divvy-tripdata.zip"
    )

    if not archive.exists():
        raise FileNotFoundError(f"Archive not found: {archive}")

    with archive.open("rb") as handle:
        checksum = hashlib.file_digest(handle, "sha256").hexdigest()

    report = {
        "archive": archive.name,
        "archive_bytes": archive.stat().st_size,
        "sha256": checksum,
        "inspection_scope": "Headers and first five rows of each CSV",
        "csv_files": [],
    }

    with ZipFile(archive) as zipped:
        members = [
            item for item in zipped.infolist()
            if not item.is_dir()
            and item.filename.lower().endswith(".csv")
            and not item.filename.startswith("__MACOSX/")
            and not item.filename.rsplit("/", 1)[-1].startswith("._")
        ]

        if not members:
            raise ValueError("No CSV files found in the archive")

        for member in members:
            with zipped.open(member) as binary:
                with io.TextIOWrapper(
                    binary, encoding="utf-8-sig", newline=""
                ) as text:
                    reader = csv.DictReader(text)
                    columns = reader.fieldnames
                    sample = list(islice(reader, 5))

            file_report = {
                "name": member.filename,
                "uncompressed_bytes": member.file_size,
                "columns": columns,
                "sample": sample,
            }
            report["csv_files"].append(file_report)

            print(f"\nCSV: {member.filename}")
            print(f"Uncompressed size: {member.file_size / 1024**2:.2f} MiB")
            print("Columns:")
            print(json.dumps(columns, indent=2))

            print("\nFirst five rides:")
            selected = (
                "ride_id",
                "rideable_type",
                "started_at",
                "ended_at",
                "start_station_name",
                "start_station_id",
                "end_station_name",
                "end_station_id",
                "member_casual",
            )
            for row in sample:
                print(json.dumps(
                    {key: row.get(key) for key in selected},
                    ensure_ascii=False,
                ))

    evidence = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    destination = evidence / "history_inspection_202512.json"
    destination.write_text(
        json.dumps(report, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    print(f"\nCSV files found: {len(report['csv_files'])}")
    print(f"Evidence: {destination.relative_to(PROJECT_ROOT)}")
    print("Inspection complete. Full-data quality checks are still pending.")


if __name__ == "__main__":
    main()