"""Monthly NYC taxi pipeline on AWS, orchestrated by Apache Airflow 3.

    download -> ingest (contracts, quarantine, commit) -> export committed data to S3
             -> Spark star schema on EMR Serverless (Glue Data Catalog as the Hive metastore)
             -> load Amazon Redshift (one transaction per month)
             -> reconcile Redshift against the local DuckDB warehouse

One DAG run = one month (the run's data interval). catchup=True turns past months into a backfill, and
max_active_runs=1 keeps months in order, because a month's late rows can change earlier months. Every
step is idempotent, so a retry or a manual rerun of any task gives the same result as a clean run.

Airflow Variables (set once, see infra/setup.sh):
    mobility_bucket, mobility_emr_app_id, mobility_emr_role_arn,
    mobility_redshift_workgroup, mobility_redshift_role_arn, mobility_repo (path to this repository)
"""
from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator
from airflow.sdk import DAG, Variable, task

CONTRACT = "configs/sources/tlc_yellow.yaml"
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"
GLUE_METASTORE = ("--conf spark.hadoop.hive.metastore.client.factory.class="
                  "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory")


def _repo() -> Path:
    return Path(Variable.get("mobility_repo", default="/opt/airflow/mobility-data-platform"))


with DAG(
    dag_id="mobility_monthly",
    description="TLC yellow taxi: ingest, Spark star schema on EMR, load Redshift",
    schedule="@monthly",
    start_date=datetime(2025, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "retry_exponential_backoff": True},
    tags=["mobility", "aws"],
) as dag:

    @task
    def download(month: str) -> str:
        import urllib.request
        target = _repo() / "data" / f"yellow_tripdata_{month}.parquet"
        if not target.exists():                       # already downloaded: nothing to do
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_suffix(".part")
            urllib.request.urlretrieve(TLC_URL.format(month=month), tmp)
            tmp.replace(target)
        return str(target)

    @task
    def ingest(path: str, month: str) -> dict:
        from mdp.config import load_source_config
        from mdp.pipeline import Lake, run
        repo = _repo()
        r = run(Lake(repo / "lake"), load_source_config(repo / CONTRACT), path, month)
        return {"status": r.status, "batch_id": r.batch_id}

    @task
    def export_to_s3(month: str, _ingested: dict) -> list[str]:
        """Publish committed data; return every month whose star schema must be (re)built."""
        from mdp.aws.export import export, late_targets
        repo, bucket = _repo(), Variable.get("mobility_bucket")
        export(repo / "lake", repo / CONTRACT, f"s3://{bucket}/lake", months=[month])
        return sorted({month, *late_targets(repo / "lake", repo / CONTRACT, month)})

    @task
    def months_arg(months: list[str]) -> str:
        return ",".join(months)

    spark_star_schema = EmrServerlessStartJobOperator(
        task_id="spark_star_schema",
        application_id="{{ var.value.mobility_emr_app_id }}",
        execution_role_arn="{{ var.value.mobility_emr_role_arn }}",
        job_driver={"sparkSubmit": {
            "entryPoint": "s3://{{ var.value.mobility_bucket }}/code/job.py",
            "entryPointArguments": [
                "--lake", "s3://{{ var.value.mobility_bucket }}/lake",
                "--warehouse", "s3://{{ var.value.mobility_bucket }}/warehouse",
                "--month", "{{ ti.xcom_pull(task_ids='months_arg') }}",
                "--primary-key",
                "vendor_id,pickup_datetime,dropoff_datetime,pu_location_id,do_location_id,fare_amount,total_amount",
                "--reviews", "s3://{{ var.value.mobility_bucket }}/reviews/tlc_yellow.csv",
                "--zones", "s3://{{ var.value.mobility_bucket }}/reference/taxi_zone_lookup.csv",
                "--catalog-db", "mobility",
            ],
            "sparkSubmitParameters": GLUE_METASTORE,
        }},
        configuration_overrides={"monitoringConfiguration": {
            "s3MonitoringConfiguration": {"logUri": "s3://{{ var.value.mobility_bucket }}/logs/emr/"}}},
        wait_for_completion=True,
    )

    @task
    def load_redshift(months: list[str]) -> dict:
        import boto3
        from mdp.aws.redshift import load_month, row_counts
        client = boto3.client("redshift-data")
        wg, role = Variable.get("mobility_redshift_workgroup"), Variable.get("mobility_redshift_role_arn")
        wh = f"s3://{Variable.get('mobility_bucket')}/warehouse"
        out = {}
        for m in months:
            load_month(client, wg, "dev", wh, m, role)
            out[m] = row_counts(client, wg, "dev", m)
        return out

    @task
    def reconcile(loaded: dict) -> None:
        """Two independent builds must agree: Redshift (Spark path) vs the local DuckDB warehouse."""
        import duckdb
        from mdp import warehouse
        repo = _repo()
        db = repo / "warehouse.duckdb"
        warehouse.build(repo / "lake", db, repo / CONTRACT, repo / "configs/reference/taxi_zone_lookup.csv",
                        reviews_csv=repo / "configs/reviews/tlc_yellow.csv")
        with duckdb.connect(str(db), read_only=True) as con:
            for m, got in loaded.items():
                want = con.execute("SELECT (SELECT count(*) FROM fact_trip WHERE pickup_month = ?), "
                                   "(SELECT coalesce(sum(trips), 0) FROM agg_daily_zone_hour WHERE pickup_month = ?)",
                                   [m, m]).fetchone()
                if (got["fact_rows"], got["rollup_trips"]) != want:
                    raise ValueError(f"{m}: Redshift {got} does not match DuckDB {want}")

    path = download(MONTH)
    ingested = ingest(path, MONTH)
    months = export_to_s3(MONTH, ingested)
    arg = months_arg(months)
    loaded = load_redshift(months)
    arg >> spark_star_schema >> loaded
    reconcile(loaded)
