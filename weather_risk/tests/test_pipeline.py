import io
import json
import urllib.error
from datetime import datetime, timedelta, timezone

import pytest

import dashboard
import ingest
import pipeline
from config import CITIES, EXPECTED_UNITS

FETCHED = datetime(2026, 7, 1, 5, 30, tzinfo=timezone.utc)
MILD = (25.0, 30.0, 10.0, 20000.0)  # temperature, humidity, gust, visibility


def response(hours):
    """hours: {"2026-07-01T06:00": (temperature, humidity, gust, visibility)}"""
    hourly = {"time": list(hours)}
    for i, name in enumerate(EXPECTED_UNITS):
        hourly[name] = [values[i] for values in hours.values()]
    return {"hourly_units": dict(EXPECTED_UNITS), "hourly": hourly}


def land(root, riyadh, fetched=FETCHED):
    """Riyadh gets the given response, the other cities one mild future hour."""
    mild = response({f"{fetched + timedelta(hours=1):%Y-%m-%dT%H:00}": MILD})
    return ingest.land([riyadh] + [mild] * (len(CITIES) - 1), root / "landing", fetched)


def riyadh(table):
    return table.where("city = 'Riyadh'").collect()


def test_risk_levels_reasons_and_local_time(spark, tmp_path):
    land(tmp_path, response({
        "2026-07-01T05:00": MILD,                         # already past: not a forecast
        "2026-07-01T06:00": MILD,
        "2026-07-01T08:00": MILD,                         # 11:00 local, before the ban
        "2026-07-01T09:00": MILD,                         # 12:00 local, ban starts
        "2026-07-01T11:00": MILD,                         # 14:00 local, last banned hour
        "2026-07-01T12:00": MILD,                         # 15:00 local, ban is over
        "2026-07-01T13:00": (25.0, 30.0, 36.0, 20000.0),
        "2026-07-01T14:00": (25.0, 30.0, 50.0, 199.0),
        "2026-07-01T15:00": (38.0, 50.0, 10.0, 20000.0),
    }))
    tables = pipeline.build(spark, tmp_path)
    got = {r.local_ts.hour: (r.risk, r.reasons) for r in riyadh(tables["gold_hourly_risk"])}
    assert got == {
        9: ("OK", ""), 11: ("OK", ""), 12: ("STOP", "midday_ban"), 14: ("STOP", "midday_ban"),
        15: ("OK", ""), 16: ("CAUTION", "wind"), 17: ("STOP", "wind,visibility"), 18: ("CAUTION", "heat")}
    day = riyadh(tables["gold_daily_plan"])[0]
    assert (day.hours_covered, day.ok_hours, day.caution_hours, day.stop_hours) == (7, 3, 1, 3)


def test_ban_only_applies_in_season(spark, tmp_path):
    fetched = datetime(2026, 9, 15, 5, 0, tzinfo=timezone.utc)
    land(tmp_path, response({"2026-09-15T09:00": MILD, "2026-09-16T09:00": MILD}), fetched)
    got = {r.local_ts.day: r.risk for r in riyadh(pipeline.build(spark, tmp_path)["gold_hourly_risk"])}
    assert got == {15: "STOP", 16: "OK"}


def test_heat_index_matches_published_nws_chart(spark):
    # 90F at 70% is 105F on the NWS chart; 100F at 50% is 118F.
    rows = spark.createDataFrame([((90 - 32) / 1.8, 70.0), ((100 - 32) / 1.8, 50.0)],
                                 ["temperature_2m", "relative_humidity_2m"])
    got = [r[0] * 1.8 + 32 for r in rows.select(pipeline.heat_index_c()).collect()]
    assert got == pytest.approx([105, 118], abs=1)


def test_bad_hours_are_quarantined_and_counts_reconcile(spark, tmp_path):
    land(tmp_path, response({
        "2026-07-01T06:00": MILD,
        "2026-07-01T07:00": (99.0, 30.0, 10.0, 20000.0),
        "2026-07-01T08:00": (25.0, None, 10.0, 20000.0),
        "not-a-time": MILD,
    }))
    tables = pipeline.build(spark, tmp_path)
    assert sorted(r.reason for r in tables["quarantine"].collect()) == [
        "bad_weather_time", "missing_value", "out_of_range"]
    assert len(riyadh(tables["silver"])) == 1


@pytest.mark.parametrize("damage, reason", [
    (lambda r: r["hourly_units"].update(wind_gusts_10m="mph"), "unexpected_units"),
    (lambda r: r["hourly"]["visibility"].pop(), "array_length_mismatch"),
    (lambda r: r.pop("hourly"), "missing_hourly_data"),
])
def test_bad_response_is_quarantined_with_its_payload(spark, tmp_path, damage, reason):
    broken = response({"2026-07-01T06:00": MILD, "2026-07-01T07:00": MILD})
    damage(broken)
    land(tmp_path, broken)
    tables = pipeline.build(spark, tmp_path)
    [row] = tables["quarantine"].collect()
    assert row.reason == reason and json.loads(row.record)["city"] == "Riyadh"
    assert tables["silver"].count() == len(CITIES) - 1


def test_rerun_adds_nothing_and_new_fetch_replaces_forecast(spark, tmp_path):
    hour = "2026-07-01T13:00"
    land(tmp_path, response({hour: (25.0, 30.0, 60.0, 20000.0)}))
    pipeline.build(spark, tmp_path)
    tables = pipeline.build(spark, tmp_path)
    bronze = lambda: spark.read.format("delta").load(str(tmp_path / "bronze")).count()
    assert bronze() == len(CITIES)
    assert [r.risk for r in riyadh(tables["gold_hourly_risk"])] == ["STOP"]

    land(tmp_path, response({hour: MILD}), FETCHED + timedelta(hours=1))
    tables = pipeline.build(spark, tmp_path)
    assert bronze() == 2 * len(CITIES)
    assert [r.risk for r in riyadh(tables["gold_hourly_risk"])] == ["OK"]
    assert tables["gold_forecast_accuracy"].where("city = 'Riyadh'").count() == 0


def test_accuracy_compares_forecast_with_later_estimate(spark, tmp_path):
    hour = "2026-07-02T06:00"
    land(tmp_path, response({hour: (25.0, 30.0, 10.0, 20000.0)}))
    land(tmp_path, response({hour: (28.0, 30.0, 15.0, 20000.0)}), FETCHED + timedelta(days=2))
    [row] = riyadh(pipeline.build(spark, tmp_path)["gold_forecast_accuracy"])
    assert (row.lead_days, row.hours_compared, row.temp_mae_c, row.gust_mae_kmh) == (1, 1, 3.0, 5.0)


def http_error(code):
    return urllib.error.HTTPError("u", code, "error", {}, None)


def test_fetch_retries_server_errors_but_not_bad_requests(monkeypatch):
    monkeypatch.setattr(ingest.time, "sleep", lambda seconds: None)
    replies = [http_error(503), http_error(429), io.BytesIO(b"[1]")]

    def urlopen(url, timeout):
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply

    monkeypatch.setattr(ingest.urllib.request, "urlopen", urlopen)
    assert ingest.fetch("u") == [1]
    replies[:] = [http_error(400), io.BytesIO(b"[1]")]
    with pytest.raises(urllib.error.HTTPError):
        ingest.fetch("u")
    assert len(replies) == 1


def test_incomplete_api_reply_is_not_landed(tmp_path):
    with pytest.raises(ValueError):
        ingest.land([response({})], tmp_path)
    assert not list(tmp_path.iterdir())


def test_dashboard_holds_working_hours_only(spark, tmp_path):
    land(tmp_path, response({"2026-07-01T14:00": (25.0, 30.0, 50.0, 20000.0),   # 17:00 local
                             "2026-07-01T15:00": MILD}))                        # 18:00 local
    tables = pipeline.build(spark, tmp_path)
    page = dashboard.write_dashboard(tables["gold_hourly_risk"], tmp_path / "page.html").read_text()
    data = json.loads(page.split('id="data">')[1].split("</script>")[0])
    assert data["fetched_at"] == "2026-07-01T05:30:00Z"
    assert [(h["day"], h["hour"], h["risk"]) for h in data["hours"] if h["city"] == "Riyadh"] == [
        ("2026-07-01", 17, "STOP")]
