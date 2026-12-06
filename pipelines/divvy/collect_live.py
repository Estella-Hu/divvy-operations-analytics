import argparse
import time
from datetime import datetime, timezone

from collect_once import DISCOVERY_URL, fetch_json, save_snapshot


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--interval", type=int, default=60)
    args = parser.parse_args()

    if args.minutes <= 0 or args.interval < 60:
        parser.error("--minutes must be positive; --interval must be >= 60")

    discovery = fetch_json(DISCOVERY_URL)
    feeds = {
        item["name"]: item["url"]
        for item in discovery["data"]["en"]["feeds"]
    }

    deadline = time.monotonic() + args.minutes * 60
    cycles = 0

    try:
        while time.monotonic() < deadline:
            cycles += 1
            wait_seconds = args.interval

            for name in ("station_information", "station_status"):
                try:
                    payload = fetch_json(feeds[name])
                    collected_at = datetime.now(timezone.utc)

                    stations = payload["data"]["stations"]
                    if not isinstance(stations, list) or not stations:
                        raise ValueError("Expected a nonempty station list")

                    save_snapshot(
                        name, feeds[name], payload, collected_at
                    )

                    # Respect the feed's advertised refresh interval.
                    ttl = payload.get("ttl", 0)
                    if isinstance(ttl, (int, float)) and ttl > 0:
                        wait_seconds = max(wait_seconds, ttl)

                    print(
                        f"{collected_at.isoformat()} "
                        f"cycle={cycles} feed={name} "
                        f"records={len(stations)} "
                        f"source_updated={payload.get('last_updated')}",
                        flush=True,
                    )

                except Exception as error:
                    print(
                        f"{datetime.now(timezone.utc).isoformat()} "
                        f"ERROR feed={name}: "
                        f"{type(error).__name__}: {error}",
                        flush=True,
                    )

            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(wait_seconds, remaining))

    except KeyboardInterrupt:
        print("\nStopped by user.", flush=True)

    print(f"Finished. Collection cycles attempted: {cycles}", flush=True)


if __name__ == "__main__":
    main()