import json
from datetime import datetime, timezone
from pathlib import Path
from urllib.request import Request, urlopen
from uuid import uuid4


DISCOVERY_URL = "https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_ROOT = PROJECT_ROOT / "artifacts" / "divvy" / "raw"


def fetch_json(url):
    request = Request(
        url,
        headers={"User-Agent": "DivvyOperationsLens/0.1"},
    )
    with urlopen(request, timeout=30) as response:
        return json.load(response)


def save_snapshot(feed_name, source_url, payload, collected_at):
    folder = OUTPUT_ROOT / feed_name
    folder.mkdir(parents=True, exist_ok=True)

    filename = (
        collected_at.strftime("%Y%m%dT%H%M%S_%fZ")
        + "_"
        + uuid4().hex[:8]
        + ".json"
    )
    destination = folder / filename

    record = {
        "source_url": source_url,
        "collected_at": collected_at.isoformat(),
        "payload": payload,
    }

    # Publish only complete files for downstream readers.
    temporary = destination.with_suffix(".tmp")
    temporary.write_text(
        json.dumps(record, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    temporary.replace(destination)
    return destination


def main():
    discovery = fetch_json(DISCOVERY_URL)
    feeds = {
        item["name"]: item["url"]
        for item in discovery["data"]["en"]["feeds"]
    }

    for feed_name in ("station_information", "station_status"):
        source_url = feeds[feed_name]
        payload = fetch_json(source_url)
        collected_at = datetime.now(timezone.utc)

        stations = payload["data"]["stations"]
        if not isinstance(stations, list) or not stations:
            raise ValueError(f"{feed_name}: expected a nonempty station list")

        destination = save_snapshot(
            feed_name, source_url, payload, collected_at
        )

        print(f"\nFeed: {feed_name}")
        print(f"Station records: {len(stations):,}")
        print(f"Collected at: {collected_at.isoformat()}")
        print(f"Source last_updated: {payload.get('last_updated')}")
        print(f"Saved: {destination.relative_to(PROJECT_ROOT)}")
        print("First record:")
        print(json.dumps(stations[0], indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()