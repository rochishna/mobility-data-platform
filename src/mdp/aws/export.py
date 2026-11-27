"""Copy COMMITTED lake data to S3 (or a local folder) in the layout the Spark job reads.

The manifest decides what is published, so a crashed or superseded run never reaches the cloud:
  * each month's latest committed curated file  -> curated/<source>/pickup_month=YYYY-MM/data.parquet
  * that same batch's late-arrival file, if any -> late/<source>/from_month=YYYY-MM/data.parquet

Re-exporting a month overwrites the same keys, so it is safe to repeat. A month with no late file
gets its old late object removed, so a corrected month cannot leave stale late rows behind.

Usage:
    python -m mdp.aws.export --lake lake/ --dest s3://my-bucket/lake [--months 2025-01 2025-02]
"""
from __future__ import annotations

import argparse
import shutil
from pathlib import Path

from ..config import load_source_config
from ..pipeline import Lake
from ..warehouse import committed_months


class LocalTarget:
    def __init__(self, root: str | Path):
        self.root = Path(root)

    def put(self, src: Path, key: str) -> None:
        dst = self.root / key
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_suffix(".tmp")
        shutil.copyfile(src, tmp)
        tmp.replace(dst)

    def delete(self, key: str) -> None:
        (self.root / key).unlink(missing_ok=True)


class S3Target:
    def __init__(self, uri: str, client=None):
        bucket, _, prefix = uri.removeprefix("s3://").partition("/")
        self.bucket, self.prefix = bucket, prefix.strip("/")
        if client is None:
            import boto3
            client = boto3.client("s3")
        self.s3 = client

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def put(self, src: Path, key: str) -> None:
        self.s3.upload_file(str(src), self.bucket, self._key(key))   # S3 PUT replaces the object atomically

    def delete(self, key: str) -> None:
        self.s3.delete_object(Bucket=self.bucket, Key=self._key(key))


def target_for(dest: str):
    return S3Target(dest) if dest.startswith("s3://") else LocalTarget(dest)


def export(lake_root: str | Path, contract: str | Path, dest: str, months: list[str] | None = None,
           target=None) -> list[str]:
    lake = Lake(lake_root)
    cfg = load_source_config(contract)
    target = target or target_for(dest)
    written = []
    for month in months or committed_months(lake, cfg):
        batch = lake.manifest.latest_committed(cfg.source, month)
        if batch is None:
            raise RuntimeError(f"{cfg.source} {month} has no committed batch; refusing to export")
        key = f"curated/{cfg.source}/{cfg.partition_column}={month}/data.parquet"
        target.put(lake.curated_dir(cfg, month) / "data.parquet", key)
        written.append(key)
        late = lake.late_path(cfg, month, batch["batch_id"])
        late_key = f"late/{cfg.source}/from_month={month}/data.parquet"
        if late.exists():
            target.put(late, late_key)
            written.append(late_key)
        else:
            target.delete(late_key)
    return written


def late_targets(lake_root: str | Path, contract: str | Path, month: str) -> list[str]:
    """Earlier months that this month's committed late file adds rows to. Those months must be rebuilt
    too, or their late arrivals would never reach the star schema."""
    import duckdb
    lake = Lake(lake_root)
    cfg = load_source_config(contract)
    batch = lake.manifest.latest_committed(cfg.source, month)
    if batch is None:
        return []
    late = lake.late_path(cfg, month, batch["batch_id"])
    if not late.exists():
        return []
    rows = duckdb.sql(f"SELECT DISTINCT {cfg.partition_column} FROM read_parquet('{late}') ORDER BY 1").fetchall()
    return [r[0] for r in rows if r[0] != month]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Export committed lake partitions to S3.")
    p.add_argument("--lake", default="lake")
    p.add_argument("--dest", required=True, help="s3://bucket/prefix or a local folder")
    p.add_argument("--contract", default="configs/sources/tlc_yellow.yaml")
    p.add_argument("--months", nargs="*")
    a = p.parse_args(argv)
    for key in export(a.lake, a.contract, a.dest, a.months):
        print(f"exported {key}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
