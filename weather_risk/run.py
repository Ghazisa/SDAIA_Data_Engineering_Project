"""Fetch once, rebuild the tables and print the plan. Usage: python run.py [--no-fetch]"""
import argparse
from pathlib import Path

from dashboard import write_dashboard
from ingest import ingest
from pipeline import build, get_spark

parser = argparse.ArgumentParser()
parser.add_argument("--no-fetch", action="store_true", help="rebuild from files already landed")
parser.add_argument("--data", default=str(Path(__file__).parent / "data"))
args = parser.parse_args()

if not args.no_fetch:
    print("Landed", ingest(Path(args.data) / "landing").name)
tables = build(get_spark(), args.data)
for name, table in tables.items():
    print(f"{name}: {table.count()} rows")
tables["gold_daily_plan"].orderBy("city", "local_day").show(50, truncate=False)
tables["gold_hourly_risk"].where("risk <> 'OK'").orderBy("city", "local_ts").select(
    "city", "local_ts", "risk", "reasons", "heat_index_c", "wind_gusts_10m", "visibility").show(20, truncate=False)
print("Dashboard:", write_dashboard(tables["gold_hourly_risk"], Path(args.data) / "dashboard.html"))
