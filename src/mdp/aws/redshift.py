"""Load one month of the star schema from S3 into Amazon Redshift, idempotently.

Uses the Redshift Data API (no drivers, no network setup). batch_execute_statement runs every
statement in ONE transaction, so a month is either fully replaced or left exactly as it was:

    1. COPY the month's Parquet from S3 into temp staging tables
    2. DELETE that month from fact_trip and agg_daily_zone_hour
    3. INSERT from staging, stamping pickup_month (it lives in the S3 path, not in the files)
    4. replace the small dimension tables

Reloading the same month gives the same result as loading it once.

Usage:
    python -m mdp.aws.redshift --workgroup mobility --database dev --iam-role arn:aws:iam::...:role/redshift-s3 \
        --warehouse s3://bucket/warehouse --month 2025-01 [--ddl]
"""
from __future__ import annotations

import argparse
import re
import time
from pathlib import Path

from ..spark.job import AGG_COLUMNS, FACT_COLUMNS

DDL_FILE = Path(__file__).with_name("redshift_ddl.sql")
MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
DIMS = ["dim_date", "dim_location", "dim_vendor", "dim_payment_type", "dim_rate_code"]


def month_statements(warehouse: str, month: str, iam_role: str) -> list[str]:
    if not MONTH_RE.match(month):
        raise ValueError(f"month must look like 2025-01, got {month!r}")
    if "'" in warehouse or "'" in iam_role:
        raise ValueError("quotes are not allowed in the warehouse path or role ARN")
    fact_cols, agg_cols = ", ".join(FACT_COLUMNS), ", ".join(AGG_COLUMNS)
    copy = "FORMAT AS PARQUET"
    stmts = [
        "CREATE TEMP TABLE stage_fact (LIKE fact_trip)",
        "ALTER TABLE stage_fact DROP COLUMN pickup_month",
        f"COPY stage_fact ({fact_cols}) FROM '{warehouse}/fact_trip/pickup_month={month}/' IAM_ROLE '{iam_role}' {copy}",
        "CREATE TEMP TABLE stage_agg (LIKE agg_daily_zone_hour)",
        "ALTER TABLE stage_agg DROP COLUMN pickup_month",
        f"COPY stage_agg ({agg_cols}) FROM '{warehouse}/agg_daily_zone_hour/pickup_month={month}/' IAM_ROLE '{iam_role}' {copy}",
        f"DELETE FROM fact_trip WHERE pickup_month = '{month}'",
        f"INSERT INTO fact_trip (pickup_month, {fact_cols}) SELECT '{month}', {fact_cols} FROM stage_fact",
        f"DELETE FROM agg_daily_zone_hour WHERE pickup_month = '{month}'",
        f"INSERT INTO agg_daily_zone_hour (pickup_month, {agg_cols}) SELECT '{month}', {agg_cols} FROM stage_agg",
    ]
    for dim in DIMS:
        stmts += [f"DELETE FROM {dim}", f"COPY {dim} FROM '{warehouse}/{dim}/' IAM_ROLE '{iam_role}' {copy}"]
    return stmts


def ddl_statements() -> list[str]:
    code = "\n".join(line for line in DDL_FILE.read_text().splitlines() if not line.lstrip().startswith("--"))
    return [s.strip() for s in code.split(";") if s.strip()]


def _run(client, workgroup: str, database: str, sqls: list[str], poll: float = 2.0) -> str:
    resp = client.batch_execute_statement(WorkgroupName=workgroup, Database=database, Sqls=sqls)
    sid = resp["Id"]
    while True:
        d = client.describe_statement(Id=sid)
        if d["Status"] == "FINISHED":
            return sid
        if d["Status"] in ("FAILED", "ABORTED"):
            raise RuntimeError(f"Redshift batch {sid} {d['Status']}: {d.get('Error')}")
        time.sleep(poll)


def load_month(client, workgroup: str, database: str, warehouse: str, month: str, iam_role: str) -> str:
    return _run(client, workgroup, database, month_statements(warehouse, month, iam_role))


def row_counts(client, workgroup: str, database: str, month: str) -> dict:
    """Fact rows and rollup trips for a month, for the post-load check."""
    sid = client.execute_statement(
        WorkgroupName=workgroup, Database=database,
        Sql=("SELECT (SELECT count(*) FROM fact_trip WHERE pickup_month = :m), "
             "(SELECT coalesce(sum(trips), 0) FROM agg_daily_zone_hour WHERE pickup_month = :m)"),
        Parameters=[{"name": "m", "value": month}])["Id"]
    while client.describe_statement(Id=sid)["Status"] not in ("FINISHED", "FAILED", "ABORTED"):
        time.sleep(1)
    rec = client.get_statement_result(Id=sid)["Records"][0]
    return {"fact_rows": rec[0]["longValue"], "rollup_trips": rec[1]["longValue"]}


def main(argv: list[str] | None = None) -> int:
    import boto3
    p = argparse.ArgumentParser(description="Load a month of the star schema into Redshift Serverless.")
    p.add_argument("--workgroup", required=True)
    p.add_argument("--database", default="dev")
    p.add_argument("--iam-role", required=True)
    p.add_argument("--warehouse", required=True, help="s3://bucket/warehouse")
    p.add_argument("--month")
    p.add_argument("--ddl", action="store_true", help="create the tables first")
    a = p.parse_args(argv)
    client = boto3.client("redshift-data")
    if a.ddl:
        _run(client, a.workgroup, a.database, ddl_statements())
        print("tables created")
    if a.month:
        load_month(client, a.workgroup, a.database, a.warehouse, a.month, a.iam_role)
        print(a.month, row_counts(client, a.workgroup, a.database, a.month))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
