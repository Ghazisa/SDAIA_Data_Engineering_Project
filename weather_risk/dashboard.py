"""Write the Gold hourly risk table into a single self-contained HTML dashboard."""
import json
from pathlib import Path

from pyspark.sql import functions as F

import config as c

TEMPLATE = Path(__file__).parent / "dashboard.html"


def write_dashboard(hourly, target):
    rows = (hourly.where(F.hour("local_ts").between(c.WORKDAY_HOURS[0], c.WORKDAY_HOURS[1] - 1))
            .orderBy("city", "local_ts").collect())
    if not rows:
        raise ValueError("No forecast hours to show")
    data = {
        "fetched_at": f"{max(r.fetched_ts for r in rows):%Y-%m-%dT%H:%M:%SZ}",
        "hours": [{"city": r.city, "day": f"{r.local_ts:%Y-%m-%d}", "hour": r.local_ts.hour, "risk": r.risk,
                   "reasons": r.reasons, "heat": r.heat_index_c, "gust": r.wind_gusts_10m,
                   "visibility": r.visibility} for r in rows],
    }
    text = json.dumps(data, ensure_ascii=False).replace("<", "\\u003c")
    Path(target).write_text(TEMPLATE.read_text(encoding="utf-8").replace("__DATA__", text), encoding="utf-8")
    return target
