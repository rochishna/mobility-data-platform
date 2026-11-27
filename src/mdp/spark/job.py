"""Build one month of the star schema with Spark: the distributed twin of mdp.warehouse.load_month.

Runs on Amazon EMR Serverless (or as an AWS Glue job, or locally). Self-contained on purpose:
only the standard library and PySpark, so the file can be shipped as the EMR entry point as is.

Input (written by mdp.aws.export, which reads the manifest so only COMMITTED batches are ever here):
    <lake>/curated/<source>/pickup_month=YYYY-MM/*.parquet        the month's own file
    <lake>/late/<source>/from_month=YYYY-MM/*.parquet             late rows found in other months' files
    <reviews>                                                      review decisions CSV (optional)

Output (partitioned Parquet, registered in the catalog; on EMR the catalog is the Glue Data Catalog):
    <warehouse>/fact_trip/pickup_month=YYYY-MM/
    <warehouse>/agg_daily_zone_hour/pickup_month=YYYY-MM/
    <warehouse>/dim_date/, dim_location/, dim_vendor/, dim_payment_type/, dim_rate_code/

Same rules as the DuckDB warehouse:
  * Writing a month replaces that month's partition only (dynamic partition overwrite), so a rerun or
    a corrected month gives the same result as a clean run, and other months are untouched.
  * Late rows join their real month unless the month's own file already has the same trip key.
  * Suspect fares stay in fact_trip but are held out of the rollup until a reviewer approves them.

Usage:
    spark-submit job.py --lake s3://bucket/lake --warehouse s3://bucket/warehouse --month 2025-01 \
        --primary-key vendor_id,pickup_datetime,dropoff_datetime,pu_location_id,do_location_id,fare_amount,total_amount \
        [--reviews s3://bucket/reviews/tlc_yellow.csv] [--zones s3://bucket/reference/taxi_zone_lookup.csv] \
        [--catalog-db mobility]
"""
from __future__ import annotations

import argparse
import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SOURCE = "tlc_yellow"
VENDORS = {1: "Creative Mobile Technologies", 2: "Curb Mobility", 6: "Myle Technologies", 7: "Helix"}
PAYMENT_TYPES = {0: "Flex Fare", 1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute",
                 5: "Unknown", 6: "Voided trip"}
RATE_CODES = {1: "Standard rate", 2: "JFK", 3: "Newark", 4: "Nassau or Westchester",
              5: "Negotiated fare", 6: "Group ride", 99: "Null/unknown"}
REVIEW_KEY = ["vendor_id", "pickup_datetime", "dropoff_datetime", "pu_location_id", "do_location_id",
              "fare_amount", "total_amount"]
FLAGS = ["is_reversal", "is_flex_fare", "suspect_distance", "zero_distance", "unknown_zone", "suspect_fare"]

# Column order is part of the contract with Redshift: COPY from Parquet maps columns by position.
# pickup_month is the partition column, so it lives in the path, not in the files.
FACT_COLUMNS = ["pickup_date_key", "pickup_hour", "pickup_datetime", "dropoff_datetime",
                "pu_location_id", "do_location_id", "vendor_id", "payment_type", "ratecode_id",
                "passenger_count", "trip_distance", "duration_min", "fare_amount", "total_amount", *FLAGS]
AGG_COLUMNS = ["pickup_date_key", "pickup_hour", "pu_location_id", "trips", "gross_revenue",
               "net_revenue", "total_distance", "total_minutes"]
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")


def spark_session(app: str = "mobility-star-schema", hive: bool = False) -> SparkSession:
    b = (SparkSession.builder.appName(app)
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.sql.session.timeZone", "UTC"))
    if hive:  # on EMR, Hive support + the Glue client factory makes the Glue Data Catalog the metastore
        b = b.enableHiveSupport()
    return b.getOrCreate()


def read_month_source(spark: SparkSession, lake: str, month: str, primary_key: list[str]) -> DataFrame:
    """The month's own committed rows, plus late rows for it that the month's file doesn't already have."""
    own = spark.read.parquet(f"{lake}/curated/{SOURCE}/pickup_month={month}").withColumn("pickup_month", F.lit(month))
    try:
        late = spark.read.option("basePath", f"{lake}/late/{SOURCE}").parquet(f"{lake}/late/{SOURCE}/from_month=*")
    except Exception as e:  # no late files at all
        if "PATH_NOT_FOUND" in str(e) or "Path does not exist" in str(e):
            return own
        raise
    late = late.where(F.col("pickup_month") == month).drop("from_month")
    # Null-safe anti-join on the trip key: a late row already present in its month is not counted twice.
    cond = [late[k].eqNullSafe(own[k]) for k in primary_key]
    late_new = late.join(own, on=cond, how="left_anti")
    return own.unionByName(late_new, allowMissingColumns=True)


def build_fact(src: DataFrame, month: str) -> DataFrame:
    pu, do = F.col("pickup_datetime"), F.col("dropoff_datetime")
    return (src.select(
        F.date_format(pu, "yyyyMMdd").cast("int").alias("pickup_date_key"),
        F.hour(pu).alias("pickup_hour"),
        pu.alias("pickup_datetime"), do.alias("dropoff_datetime"),
        F.col("pu_location_id").cast("int").alias("pu_location_id"),
        F.col("do_location_id").cast("int").alias("do_location_id"),
        F.col("vendor_id").cast("int").alias("vendor_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        F.col("ratecode_id").cast("int").alias("ratecode_id"),
        F.col("passenger_count").cast("double").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
        ((F.unix_timestamp(do) - F.unix_timestamp(pu)) / 60.0).alias("duration_min"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("total_amount").cast("double").alias("total_amount"),
        *[F.coalesce(F.col(f), F.lit(False)).alias(f) for f in FLAGS],
    ).withColumn("pickup_month", F.lit(month)))


def read_reviews(spark: SparkSession, path: str | None) -> DataFrame | None:
    if not path:
        return None
    schema = ("vendor_id INT, pickup_datetime TIMESTAMP, dropoff_datetime TIMESTAMP, pu_location_id INT, "
              "do_location_id INT, fare_amount DOUBLE, total_amount DOUBLE, decision STRING, reviewer STRING, "
              "reviewed_on DATE, note STRING")
    try:
        df = spark.read.csv(path, header=True, schema=schema, quote='"', escape='"')
        df.take(1)
    except Exception as e:
        if "PATH_NOT_FOUND" in str(e) or "Path does not exist" in str(e):
            return None
        raise
    bad = df.where(~F.col("decision").isin("approved", "rejected")).count()
    if bad:
        raise ValueError(f"{path}: {bad} rows have a decision other than 'approved' or 'rejected'")
    return df


def build_rollup(fact: DataFrame, reviews: DataFrame | None) -> DataFrame:
    """Same measures as the DuckDB rollup. A suspect fare counts only once a reviewer approved it."""
    if reviews is not None:
        approved = reviews.where(F.col("decision") == "approved").select(*REVIEW_KEY).distinct() \
            .withColumn("_approved", F.lit(True))
        fact = fact.join(approved, on=REVIEW_KEY, how="left")
    else:
        fact = fact.withColumn("_approved", F.lit(None).cast("boolean"))
    held = F.col("suspect_fare") & F.col("_approved").isNull()
    counted = fact.where(~held)
    return (counted.groupBy("pickup_month", "pickup_date_key", "pickup_hour", "pu_location_id")
            .agg(F.count(F.when(~F.col("is_reversal"), True)).alias("trips"),
                 F.coalesce(F.sum(F.when(F.col("total_amount") > 0, F.col("total_amount"))), F.lit(0.0)).alias("gross_revenue"),
                 F.sum("total_amount").alias("net_revenue"),
                 F.sum(F.when(~F.col("suspect_distance"), F.col("trip_distance"))).alias("total_distance"),
                 F.sum("duration_min").alias("total_minutes")))


def build_dims(spark: SparkSession, fact_all: DataFrame, zones: str | None) -> dict[str, DataFrame]:
    """Dimensions from the WHOLE fact table, so a code seen in any month always has a row."""
    def static(mapping: dict, key: str, label: str, seen_col: str) -> DataFrame:
        known = spark.createDataFrame(list(mapping.items()), f"{key} INT, {label} STRING")
        seen = fact_all.select(F.col(seen_col).alias(key)).where(F.col(key).isNotNull()).distinct()
        extra = seen.join(known, key, "left_anti").withColumn(label, F.concat(F.lit("Undocumented code "), F.col(key)))
        return known.unionByName(extra)

    ids = fact_all.select(F.col("pu_location_id").alias("location_id")) \
        .union(fact_all.select("do_location_id")).where(F.col("location_id").isNotNull()).distinct()
    if zones:
        lookup = spark.read.csv(zones, header=True, inferSchema=True).select(
            F.col("LocationID").cast("int").alias("location_id"), F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"), F.col("service_zone"))
    else:
        lookup = spark.createDataFrame([], "location_id INT, borough STRING, zone STRING, service_zone STRING")
    unknown = ids.join(lookup, "location_id", "left_anti").select(
        "location_id", F.lit("Unknown").alias("borough"),
        F.concat(F.lit("Zone "), F.col("location_id")).alias("zone"), F.lit(None).cast("string").alias("service_zone"))

    d = F.to_date(F.col("pickup_date_key").cast("string"), "yyyyMMdd")
    dim_date = fact_all.select("pickup_date_key").distinct().select(
        F.col("pickup_date_key").alias("date_key"), d.alias("date"), F.year(d).alias("year"),
        F.month(d).alias("month"), F.dayofmonth(d).alias("day"),
        (((F.dayofweek(d) + 5) % 7) + 1).alias("day_of_week"),           # ISO: Monday=1 .. Sunday=7
        F.date_format(d, "EEEE").alias("day_name"),
        (((F.dayofweek(d) + 5) % 7) + 1 >= 6).alias("is_weekend"))
    return {
        "dim_vendor": static(VENDORS, "vendor_id", "vendor_name", "vendor_id"),
        "dim_payment_type": static(PAYMENT_TYPES, "payment_type", "payment_name", "payment_type"),
        "dim_rate_code": static(RATE_CODES, "ratecode_id", "rate_name", "ratecode_id"),
        "dim_location": lookup.unionByName(unknown),
        "dim_date": dim_date,
    }


def register_tables(spark: SparkSession, db: str, warehouse: str) -> None:
    """Create catalog tables over the Parquet folders and pick up new partitions. On EMR configured with
    the Glue Data Catalog as its Hive metastore, this is what makes the data queryable from Athena,
    Redshift Spectrum and EMR alike."""
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
    for table in ("fact_trip", "agg_daily_zone_hour"):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db}.{table} USING PARQUET LOCATION '{warehouse}/{table}'")
        spark.sql(f"MSCK REPAIR TABLE {db}.{table}")
    for table in ("dim_date", "dim_location", "dim_vendor", "dim_payment_type", "dim_rate_code"):
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db}.{table} USING PARQUET LOCATION '{warehouse}/{table}'")
        spark.sql(f"REFRESH TABLE {db}.{table}")


def run(spark: SparkSession, lake: str, warehouse: str, month: str, primary_key: list[str],
        reviews: str | None = None, zones: str | None = None, catalog_db: str | None = None) -> dict:
    if not MONTH_RE.match(month):
        raise ValueError(f"month must look like 2025-01, got {month!r}")
    fact = build_fact(read_month_source(spark, lake, month, primary_key), month).cache()
    n_fact = fact.count()
    agg = build_rollup(fact, read_reviews(spark, reviews))

    # Sorted within each partition by date then zone: Parquet keeps min/max per row group, so date- and
    # zone-filtered queries skip most files (same idea as the DuckDB zone maps and a Redshift sort key).
    (fact.select("pickup_month", *FACT_COLUMNS).repartition(1).sortWithinPartitions("pickup_datetime", "pu_location_id")
     .write.mode("overwrite").partitionBy("pickup_month").parquet(f"{warehouse}/fact_trip"))
    (agg.select("pickup_month", *AGG_COLUMNS).repartition(1).sortWithinPartitions("pickup_date_key", "pu_location_id", "pickup_hour")
     .write.mode("overwrite").partitionBy("pickup_month").parquet(f"{warehouse}/agg_daily_zone_hour"))
    fact.unpersist()

    fact_all = spark.read.parquet(f"{warehouse}/fact_trip")
    for name, df in build_dims(spark, fact_all, zones).items():
        df.coalesce(1).write.mode("overwrite").parquet(f"{warehouse}/{name}")
    if catalog_db:
        register_tables(spark, catalog_db, warehouse)
    return {"month": month, "fact_rows": n_fact,
            "rollup_trips": agg.agg(F.sum("trips")).first()[0] or 0}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Build one month of the star schema with Spark.")
    p.add_argument("--lake", required=True)
    p.add_argument("--warehouse", required=True)
    p.add_argument("--month", required=True, help="one month, or several separated by commas")
    p.add_argument("--primary-key", required=True, help="comma-separated trip key columns")
    p.add_argument("--reviews")
    p.add_argument("--zones")
    p.add_argument("--catalog-db")
    a = p.parse_args(argv)
    spark = spark_session(hive=bool(a.catalog_db))
    for month in a.month.split(","):
        print(run(spark, a.lake, a.warehouse, month, a.primary_key.split(","), a.reviews, a.zones, a.catalog_db))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
