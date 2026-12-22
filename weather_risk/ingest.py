"""Fetch hourly weather from Open-Meteo and land the untouched response as one JSON Lines file."""
import argparse
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from config import CITIES, VARIABLES

URL = "https://api.open-meteo.com/v1/forecast"


def build_url(past_days=2, forecast_days=4):
    query = {
        "latitude": ",".join(str(lat) for lat, _ in CITIES.values()),
        "longitude": ",".join(str(lon) for _, lon in CITIES.values()),
        "hourly": ",".join(VARIABLES),
        "past_days": past_days,
        "forecast_days": forecast_days,
        "timezone": "GMT",
    }
    return f"{URL}?{urllib.parse.urlencode(query)}"


def fetch(url, attempts=4, pause=2):
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(url, timeout=30) as response:
                return json.load(response)
        except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
            # A 4xx other than 429 means our request is wrong; retrying will not help.
            code = getattr(error, "code", None)
            if attempt == attempts or (code and code < 500 and code != 429):
                raise
            time.sleep(pause * 2 ** (attempt - 1))


def land(responses, landing, fetched_at=None):
    """Write one line per city. The final rename keeps half-written files away from the stream."""
    if not isinstance(responses, list) or len(responses) != len(CITIES):
        raise ValueError(f"Expected {len(CITIES)} city responses")
    fetched_at = fetched_at or datetime.now(timezone.utc)
    landing = Path(landing)
    landing.mkdir(parents=True, exist_ok=True)
    target = landing / f"weather_{fetched_at:%Y%m%dT%H%M%S%fZ}.jsonl"
    partial = landing / f".{target.name}.tmp"
    with partial.open("w", encoding="utf-8") as out:
        for city, response in zip(CITIES, responses):
            out.write(json.dumps({"city": city, "fetched_at": f"{fetched_at:%Y-%m-%dT%H:%M:%SZ}",
                                  "response": response}, ensure_ascii=False) + "\n")
    os.replace(partial, target)
    return target


def ingest(landing):
    return land(fetch(build_url()), landing)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch once and land the raw file.")
    parser.add_argument("--landing", default=str(Path(__file__).parent / "data" / "landing"))
    print("Landed", ingest(parser.parse_args().landing))
