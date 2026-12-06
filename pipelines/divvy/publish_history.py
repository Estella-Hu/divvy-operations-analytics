import datetime as dt
import json
from pathlib import Path
import subprocess
import sys

import sqlalchemy as sa


PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))

from agent_app.config import Config, load_env_files


def read_parquet_rows(folder):
    """Read Parquet using the existing pipeline environment."""
    reader = """
import datetime
import decimal
import json
import sys
import duckdb

connection = duckdb.connect()
try:
    cursor = connection.execute(
        "SELECT * FROM read_parquet(?)",
        [sys.argv[1]],
    )
    columns = [item[0] for item in cursor.description]
    rows = [dict(zip(columns, row)) for row in cursor.fetchall()]

    def encode(value):
        if isinstance(value, (datetime.date, datetime.datetime)):
            return value.isoformat()
        if isinstance(value, decimal.Decimal):
            return float(value)
        raise TypeError(type(value).__name__)

    print(json.dumps(rows, default=encode))
finally:
    connection.close()
"""
    completed = subprocess.run(
        [
            str(PROJECT_ROOT / ".venv-pipeline" / "bin" / "python"),
            "-c",
            reader,
            str(folder / "*.parquet"),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(completed.stdout)


def main():
    root = (
        PROJECT_ROOT / "artifacts" / "divvy"
        / "history" / "processed" / "202512_v1"
    )

    daily_rows = read_parquet_rows(root / "daily")
    station_rows = read_parquet_rows(root / "station_activity")

    if not daily_rows or not station_rows:
        raise ValueError("Source tables must not be empty.")

    for row in daily_rows:
        row["start_date"] = dt.date.fromisoformat(row["start_date"])

    # The station table describes one source month.
    for row in station_rows:
        row["source_month"] = dt.date(2025, 12, 1)

    load_env_files()
    config = Config.new_from_env_var()

    if config.schema_name != "divvy":
        raise ValueError("Set SCHEMA_NAME=divvy before publishing.")

    required = [
        config.db_host, config.db_port, config.db_user,
        config.db_pass, config.db_name,
    ]
    if any(value is None or value == "" for value in required):
        raise ValueError("PostgreSQL connection configuration is incomplete.")

    url = sa.URL.create(
        "postgresql+psycopg2",
        username=config.db_user,
        password=config.db_pass,
        host=config.db_host,
        port=config.db_port,
        database=config.db_name,
    )
    engine = sa.create_engine(
        url,
        connect_args={"connect_timeout": 15, "sslmode": "require"},
    )

    metadata = sa.MetaData(schema="divvy")

    daily = sa.Table(
        "daily_trips",
        metadata,
        sa.Column("start_date", sa.Date, primary_key=True),
        sa.Column("trip_count", sa.BigInteger, nullable=False),
        sa.Column("trips_with_start_station", sa.BigInteger, nullable=False),
        sa.Column("trips_with_end_station", sa.BigInteger, nullable=False),
        sa.Column("trips_over_24h", sa.BigInteger, nullable=False),
        sa.Column("avg_duration_seconds_all", sa.Float),
        sa.Column("avg_duration_seconds_at_most_24h", sa.Float),
        comment=(
            "Trips starting in December 2025 within the supplied source "
            "file, with valid timestamps and positive duration. "
            "Dates use the America/Chicago timezone assumption."
        ),
    )

    stations = sa.Table(
        "station_activity",
        metadata,
        sa.Column("source_month", sa.Date, primary_key=True),
        sa.Column("station_code", sa.Text, primary_key=True),
        sa.Column("departures", sa.BigInteger, nullable=False),
        sa.Column("arrivals", sa.BigInteger, nullable=False),
        sa.Column("net_outflow", sa.BigInteger, nullable=False),
        sa.Column("total_activity", sa.BigInteger, nullable=False),
        sa.Column("historical_names", sa.Text),
        comment=(
            "Activity observed in the December 2025 source file. "
            "Departures use start time; arrivals use end time. "
            "Missing station codes are excluded per endpoint. "
            "Net outflow is departures minus arrivals, not inventory "
            "change or unmet demand."
        ),
    )

    try:
        with engine.begin() as conn:
            inspector = sa.inspect(conn)
            for table in (daily, stations):
                if inspector.has_table(table.name, schema="divvy"):
                    raise RuntimeError(
                        f"divvy.{table.name} already exists. "
                        "Stopped without overwriting it."
                    )

            conn.execute(
                sa.schema.CreateSchema("divvy", if_not_exists=True)
            )
            metadata.create_all(conn)

            conn.execute(daily.insert(), daily_rows)
            conn.execute(stations.insert(), station_rows)

            for table, source_rows in (
                (daily, daily_rows),
                (stations, station_rows),
            ):
                keys = [column.name for column in table.primary_key.columns]
                column_names = [column.name for column in table.columns]

                expected = sorted(
                    source_rows,
                    key=lambda row: tuple(row[key] for key in keys),
                )
                actual = [
                    dict(row)
                    for row in conn.execute(
                        sa.select(table).order_by(
                            *[table.c[key] for key in keys]
                        )
                    ).mappings()
                ]

                if len(actual) != len(expected):
                    raise RuntimeError(f"Row count mismatch: {table.name}")

                for expected_row, actual_row in zip(expected, actual):
                    for column in column_names:
                        if expected_row[column] != actual_row[column]:
                            raise RuntimeError(
                                f"Value mismatch: {table.name}.{column}"
                            )

        report = {
            "schema": "divvy",
            "daily_rows": len(daily_rows),
            "station_rows": len(station_rows),
            "trip_count": sum(row["trip_count"] for row in daily_rows),
            "departures": sum(row["departures"] for row in station_rows),
            "arrivals": sum(row["arrivals"] for row in station_rows),
            "verification": "Every published row and column matched.",
            "passed": True,
        }

        print(json.dumps(report, indent=2))
        print("PASS: PostgreSQL tables committed and verified.")

        evidence_dir = PROJECT_ROOT / "artifacts" / "divvy" / "evidence"
        evidence_dir.mkdir(parents=True, exist_ok=True)
        (evidence_dir / "postgres_history_publish.json").write_text(
            json.dumps(report, indent=2) + "\n",
            encoding="utf-8",
        )

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()