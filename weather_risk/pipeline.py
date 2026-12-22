"""Landing files -> Bronze -> Silver + Quarantine -> Gold, on Spark and Delta Lake."""
from functools import reduce
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window, functions as F, types as T

import config as c

RESPONSE = T.StructType([
    T.StructField("city", T.StringType()),
    T.StructField("fetched_at", T.StringType()),
    T.StructField("response", T.StructType([
        T.StructField("hourly_units", T.MapType(T.StringType(), T.StringType())),
        T.StructField("hourly", T.StructType(
            [T.StructField("time", T.ArrayType(T.StringType()))]
            + [T.StructField(v, T.ArrayType(T.DoubleType())) for v in c.VARIABLES])),
    ])),
])


def get_spark():
    builder = (
        SparkSession.builder.master("local[2]").appName("weather-risk")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    return configure_spark_with_delta_pip(builder).getOrCreate()


def load_bronze(spark, root):
    """Stream only new landing files into Bronze. The checkpoint stops a file loading twice."""
    root = Path(root)
    query = (
        spark.readStream.format("text").load(str(root / "landing"))
        .select(F.col("value").alias("payload"),
                F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)$", 1).alias("source_file"))
        .writeStream.format("delta").outputMode("append")
        .option("checkpointLocation", str(root / "bronze_checkpoint"))
        .trigger(availableNow=True).start(str(root / "bronze")))
    query.awaitTermination()


def classify(bronze):
    """Return (silver, quarantine). One Silver row per city, weather hour and fetch."""
    parsed = bronze.withColumn("r", F.from_json("payload", RESPONSE)).select(
        "payload", "source_file", F.col("r.city").alias("city"),
        F.try_to_timestamp("r.fetched_at", F.lit("yyyy-MM-dd'T'HH:mm:ssX")).alias("fetched_ts"),
        F.col("r.response.hourly_units").alias("units"), F.col("r.response.hourly").alias("hourly"))

    # Problems with the whole city response.
    units_ok = reduce(lambda a, b: a & b, [
        F.coalesce(F.col("units")[v] == unit, F.lit(False)) for v, unit in c.EXPECTED_UNITS.items()])
    lengths_ok = reduce(lambda a, b: a & b, [
        F.coalesce(F.size(f"hourly.{v}") == F.size("hourly.time"), F.lit(False)) for v in c.VARIABLES])
    checked = parsed.withColumn("reason", (
        F.when(F.col("city").isNull() | ~F.col("city").isin(*c.CITIES), "unknown_city")
        .when(F.col("fetched_ts").isNull(), "bad_fetch_time")
        .when(F.coalesce(F.size("hourly.time"), F.lit(0)) <= 0, "missing_hourly_data")
        .when(~units_ok, "unexpected_units")
        .when(~lengths_ok, "array_length_mismatch")))
    bad_responses = checked.where("reason IS NOT NULL").select(
        "city", "fetched_ts", F.lit(None).cast("timestamp").alias("valid_ts"), "reason",
        F.col("payload").alias("record"), "source_file")

    # Problems with a single hour.
    hours = (checked.where("reason IS NULL")
             .select("city", "fetched_ts", "source_file",
                     F.explode(F.arrays_zip("hourly.time", *[f"hourly.{v}" for v in c.VARIABLES])).alias("h"))
             .select("city", "fetched_ts", "source_file",
                     F.try_to_timestamp("h.time", F.lit("yyyy-MM-dd'T'HH:mm")).alias("valid_ts"),
                     *[f"h.{v}" for v in c.VARIABLES]))
    missing = reduce(lambda a, b: a | b, [F.col(v).isNull() for v in c.VARIABLES])
    outside = reduce(lambda a, b: a | b, [~F.col(v).between(*c.VALID_RANGE[v]) for v in c.VARIABLES])
    hours = hours.withColumn("reason", F.when(F.col("valid_ts").isNull(), "bad_weather_time")
                             .when(missing, "missing_value").when(outside, "out_of_range"))
    bad_hours = hours.where("reason IS NOT NULL").select(
        "city", "fetched_ts", "valid_ts", "reason",
        F.to_json(F.struct(*c.VARIABLES)).alias("record"), "source_file")

    silver = (hours.where("reason IS NULL").drop("reason")
              .dropDuplicates(["city", "fetched_ts", "valid_ts"])
              .withColumn("is_forecast", F.col("valid_ts") > F.col("fetched_ts"))
              .withColumn("heat_index_c", heat_index_c()))
    return silver, bad_responses.unionByName(bad_hours)


def heat_index_c():
    """US National Weather Service heat index, converted to and from Fahrenheit."""
    t, h = F.col("temperature_2m") * 9 / 5 + 32, F.col("relative_humidity_2m")
    simple = (0.5 * (t + 61 + (t - 68) * 1.2 + h * 0.094) + t) / 2
    full = (-42.379 + 2.04901523 * t + 10.14333127 * h - 0.22475541 * t * h
            - 0.00683783 * t * t - 0.05481717 * h * h + 0.00122874 * t * t * h
            + 0.00085282 * t * h * h - 0.00000199 * t * t * h * h)
    dry = F.when((h < 13) & t.between(80, 112), (13 - h) / 4 * F.sqrt((17 - F.abs(t - 95)) / 17)).otherwise(0)
    humid = F.when((h > 85) & t.between(80, 87), (h - 85) / 10 * (87 - t) / 5).otherwise(0)
    fahrenheit = F.when(simple < 80, simple).otherwise(full - dry + humid)
    return F.round((fahrenheit - 32) * 5 / 9, 1)


def hourly_risk(silver):
    """Gold: the newest forecast for each future hour, with a risk level and its reasons."""
    newest = Window.partitionBy("city").orderBy(F.col("fetched_ts").desc())
    latest = (silver.withColumn("rank", F.dense_rank().over(newest))
              .where("rank = 1 AND is_forecast").drop("rank", "is_forecast", "source_file")
              .withColumn("local_ts", F.from_utc_timestamp("valid_ts", c.LOCAL_TZ)))
    hour, month_day = F.hour("local_ts"), F.date_format("local_ts", "MMdd")
    ban = (month_day.between(c.BAN_START, c.BAN_END)
           & (hour >= c.BAN_HOURS[0]) & (hour < c.BAN_HOURS[1]))
    heat, gust, sight = F.col("heat_index_c"), F.col("wind_gusts_10m"), F.col("visibility")
    stop = (heat >= c.HEAT_STOP) | (gust >= c.GUST_STOP) | (sight < c.VISIBILITY_STOP) | ban
    caution = (heat >= c.HEAT_CAUTION) | (gust >= c.GUST_CAUTION) | (sight < c.VISIBILITY_CAUTION)
    return (latest
            .withColumn("risk", F.when(stop, "STOP").when(caution, "CAUTION").otherwise("OK"))
            .withColumn("reasons", F.concat_ws(
                ",", F.when(ban, "midday_ban"), F.when(heat >= c.HEAT_CAUTION, "heat"),
                F.when(gust >= c.GUST_CAUTION, "wind"),
                F.when(sight < c.VISIBILITY_CAUTION, "visibility"))))


def daily_plan(hourly):
    """Gold: how many working hours are safe, per city and local day."""
    hour = F.hour("local_ts")
    count = lambda level: F.sum(F.when(F.col("risk") == level, 1).otherwise(0))
    return (hourly.where((hour >= c.WORKDAY_HOURS[0]) & (hour < c.WORKDAY_HOURS[1]))
            .groupBy("city", F.to_date("local_ts").alias("local_day"))
            .agg(F.count("*").alias("hours_covered"), count("OK").alias("ok_hours"),
                 count("CAUTION").alias("caution_hours"), count("STOP").alias("stop_hours"),
                 F.max("heat_index_c").alias("max_heat_index_c"),
                 F.max("wind_gusts_10m").alias("max_gust_kmh"),
                 F.min("visibility").alias("min_visibility_m")))


def forecast_accuracy(silver):
    """Gold: compare each forecast with the model's newest after-the-fact estimate of that hour."""
    newest = Window.partitionBy("city", "valid_ts").orderBy(F.col("fetched_ts").desc())
    later = (silver.where("NOT is_forecast").withColumn("rank", F.row_number().over(newest)).where("rank = 1")
             .select("city", "valid_ts", F.col("temperature_2m").alias("later_temp"),
                     F.col("wind_gusts_10m").alias("later_gust")))
    lead = F.floor((F.col("valid_ts").cast("long") - F.col("fetched_ts").cast("long")) / 86400)
    return (silver.where("is_forecast").withColumn("lead_days", lead)
            .join(later, ["city", "valid_ts"]).groupBy("city", "lead_days")
            .agg(F.count("*").alias("hours_compared"),
                 F.round(F.avg(F.abs(F.col("temperature_2m") - F.col("later_temp"))), 2).alias("temp_mae_c"),
                 F.round(F.avg(F.abs(F.col("wind_gusts_10m") - F.col("later_gust"))), 2).alias("gust_mae_kmh")))


def build(spark, root):
    """Load new files, then rebuild every curated table from Bronze. Safe to rerun."""
    root = Path(root)

    def save(frame, name):
        (frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(root / name)))
        return spark.read.format("delta").load(str(root / name))

    load_bronze(spark, root)
    silver, quarantine = classify(spark.read.format("delta").load(str(root / "bronze")))
    tables = {"silver": save(silver, "silver"), "quarantine": save(quarantine, "quarantine")}
    tables["gold_hourly_risk"] = save(hourly_risk(tables["silver"]), "gold_hourly_risk")
    tables["gold_daily_plan"] = save(daily_plan(tables["gold_hourly_risk"]), "gold_daily_plan")
    tables["gold_forecast_accuracy"] = save(forecast_accuracy(tables["silver"]), "gold_forecast_accuracy")
    return tables
