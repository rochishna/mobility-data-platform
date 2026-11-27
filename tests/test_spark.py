"""The Spark build must match the DuckDB warehouse row for row, and be idempotent on its own."""
from datetime import datetime, timedelta

import duckdb
import polars as pl
import pytest

pyspark = pytest.importorskip("pyspark")

from factories import CONTRACT, clean_trips, small_batch_contract, trip  # noqa: E402
from mdp import warehouse  # noqa: E402
from mdp.aws import export as export_mod  # noqa: E402
from mdp.pipeline import Lake, run  # noqa: E402
from mdp.spark import job  # noqa: E402

FACT_SQL = """SELECT pickup_month, pickup_date_key, pickup_hour, pickup_datetime, pu_location_id, vendor_id,
    payment_type, ratecode_id, round(duration_min, 6), fare_amount, total_amount, is_reversal, suspect_fare
    FROM fact_trip ORDER BY ALL"""
AGG_SQL = """SELECT pickup_month, pickup_date_key, pickup_hour, pu_location_id, trips, round(gross_revenue, 6),
    round(net_revenue, 6), round(total_distance, 6), round(total_minutes, 6)
    FROM agg_daily_zone_hour ORDER BY ALL"""


@pytest.fixture(scope="module")
def spark():
    s = job.spark_session("mdp-tests")
    yield s
    s.stop()


@pytest.fixture
def world(tmp_path, monkeypatch):
    cfg = small_batch_contract()
    monkeypatch.setattr(warehouse, "load_source_config", lambda _: cfg)
    monkeypatch.setattr(export_mod, "load_source_config", lambda _: cfg)
    lake = Lake(tmp_path / "lake")

    def ingest(name, rows, month):
        p = tmp_path / name
        pl.DataFrame(rows).write_parquet(p)
        return run(lake, cfg, p, month)

    reviews = tmp_path / "reviews.csv"
    return tmp_path, lake, cfg, ingest, reviews


def jan_rows():
    rows = clean_trips(30)
    rows.append(trip(fare_amount=-5.0, total_amount=-8.0))                          # a reversal
    rows.append(trip(tpep_pickup_datetime=datetime(2025, 1, 20, 9, 0),              # a suspect fare
                     tpep_dropoff_datetime=datetime(2025, 1, 20, 9, 2), fare_amount=9000.0, total_amount=9010.0))
    rows.append(trip(PULocationID=999, trip_distance=0.0))                           # unknown zone, zero distance
    t = datetime(2025, 2, 3, 12, 0)                                                  # late: a February trip
    rows.append(trip(tpep_pickup_datetime=t, tpep_dropoff_datetime=t + timedelta(minutes=12)))
    return rows


def feb_rows():
    t = datetime(2025, 2, 1, 7, 0)
    return [trip(tpep_pickup_datetime=t + timedelta(minutes=i), tpep_dropoff_datetime=t + timedelta(minutes=i + 9),
                 PULocationID=150 + i % 3) for i in range(25)]


def spark_rows(spark, path, sql, view):
    spark.read.parquet(path).createOrReplaceTempView(view)
    duck = duckdb.connect()
    duck.register(view, spark.table(view).toPandas())
    return duck.execute(sql).fetchall()


def build_both(spark, world, months):
    tmp_path, lake, cfg, ingest, reviews = world
    db = tmp_path / "wh.duckdb"
    warehouse.build(lake.root, db, CONTRACT, reviews_csv=reviews)
    s3 = tmp_path / "s3"
    export_mod.export(lake.root, CONTRACT, str(s3))
    wh = str(tmp_path / "spark_wh")
    for m in months:
        job.run(spark, str(s3), wh, m, list(cfg.primary_key),
                reviews=str(reviews) if reviews.exists() else None)
    with duckdb.connect(str(db), read_only=True) as con:
        duck_fact, duck_agg = con.execute(FACT_SQL).fetchall(), con.execute(AGG_SQL).fetchall()
    return wh, duck_fact, duck_agg


def test_spark_matches_duckdb_warehouse(spark, world):
    _, _, _, ingest, _ = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    ingest("feb.parquet", feb_rows(), "2025-02")
    wh, duck_fact, duck_agg = build_both(spark, world, ["2025-01", "2025-02"])
    assert spark_rows(spark, f"{wh}/fact_trip", FACT_SQL, "fact_trip") == duck_fact
    assert spark_rows(spark, f"{wh}/agg_daily_zone_hour", AGG_SQL, "agg_daily_zone_hour") == duck_agg
    # the late February trip landed in February, once
    assert sum(1 for r in duck_fact if r[0] == "2025-02") == 26


def test_review_approval_changes_rollup_the_same_way(spark, world):
    tmp_path, _, _, ingest, reviews = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    reviews.write_text(
        "vendor_id,pickup_datetime,dropoff_datetime,pu_location_id,do_location_id,fare_amount,total_amount,"
        "decision,reviewer,reviewed_on,note\n"
        "1,2025-01-20 09:00:00,2025-01-20 09:02:00,100,200,9000.0,9010.0,approved,test,2026-11-27,ok\n")
    wh, duck_fact, duck_agg = build_both(spark, world, ["2025-01"])
    got = spark_rows(spark, f"{wh}/agg_daily_zone_hour", AGG_SQL, "agg_daily_zone_hour")
    assert got == duck_agg
    assert any(r[5] >= 9010.0 for r in got)            # the approved fare now counts


def test_rerun_is_idempotent_and_leaves_other_months_alone(spark, world):
    tmp_path, _, cfg, ingest, _ = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    ingest("feb.parquet", feb_rows(), "2025-02")
    wh, *_ = build_both(spark, world, ["2025-01", "2025-02"])
    before = spark_rows(spark, f"{wh}/fact_trip", FACT_SQL, "fact_trip")
    job.run(spark, str(tmp_path / "s3"), wh, "2025-01", list(cfg.primary_key))   # rerun January only
    job.run(spark, str(tmp_path / "s3"), wh, "2025-01", list(cfg.primary_key))   # and again
    assert spark_rows(spark, f"{wh}/fact_trip", FACT_SQL, "fact_trip") == before


def test_dimensions_cover_every_fact_key(spark, world):
    _, _, _, ingest, _ = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    wh, *_ = build_both(spark, world, ["2025-01"])
    for dim, key, fk in [("dim_location", "location_id", "pu_location_id"), ("dim_date", "date_key", "pickup_date_key"),
                         ("dim_vendor", "vendor_id", "vendor_id"), ("dim_payment_type", "payment_type", "payment_type")]:
        facts = spark.read.parquet(f"{wh}/fact_trip")
        d = spark.read.parquet(f"{wh}/{dim}")
        assert facts.join(d, facts[fk] == d[key], "left_anti").count() == 0, dim


def test_export_publishes_only_committed_batches(world):
    tmp_path, lake, cfg, ingest, _ = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    keys = export_mod.export(lake.root, CONTRACT, str(tmp_path / "out"))
    assert "curated/tlc_yellow/pickup_month=2025-01/data.parquet" in keys
    assert "late/tlc_yellow/from_month=2025-01/data.parquet" in keys
    assert len(keys) == 2


def test_catalog_registration(spark, world, tmp_path):
    _, _, cfg, ingest, _ = world
    ingest("jan.parquet", jan_rows(), "2025-01")
    ingest("feb.parquet", feb_rows(), "2025-02")
    wh, *_ = build_both(spark, world, ["2025-01", "2025-02"])
    job.register_tables(spark, "mobility_test", wh)
    parts = {r[0] for r in spark.sql("SHOW PARTITIONS mobility_test.fact_trip").collect()}
    assert parts == {"pickup_month=2025-01", "pickup_month=2025-02"}
    assert spark.sql("SELECT count(*) FROM mobility_test.fact_trip WHERE pickup_month = '2025-02'").first()[0] == 26
    spark.sql("DROP DATABASE mobility_test CASCADE")


def test_bad_month_is_refused(spark, tmp_path):
    with pytest.raises(ValueError, match="2025-01"):
        job.run(spark, str(tmp_path), str(tmp_path), "Jan 2025", ["vendor_id"])
