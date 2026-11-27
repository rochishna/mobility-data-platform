"""Redshift load: one transaction per month, idempotent shape, columns in Parquet order."""
import pytest

from mdp.aws import redshift
from mdp.spark.job import AGG_COLUMNS, FACT_COLUMNS

ROLE = "arn:aws:iam::123456789012:role/redshift-s3"


class FakeDataAPI:
    def __init__(self, fail=False):
        self.batches, self.fail = [], fail

    def batch_execute_statement(self, **kw):
        self.batches.append(kw)
        return {"Id": f"b{len(self.batches)}"}

    def describe_statement(self, Id):
        return {"Status": "FAILED" if self.fail else "FINISHED", "Error": "COPY failed"}


def test_month_is_one_batch_delete_then_insert():
    api = FakeDataAPI()
    redshift.load_month(api, "wg", "dev", "s3://b/warehouse", "2025-01", ROLE)
    assert len(api.batches) == 1                                   # one call = one transaction
    sqls = api.batches[0]["Sqls"]
    i_del = sqls.index("DELETE FROM fact_trip WHERE pickup_month = '2025-01'")
    i_ins = next(i for i, s in enumerate(sqls) if s.startswith("INSERT INTO fact_trip"))
    i_copy = next(i for i, s in enumerate(sqls) if "COPY stage_fact" in s)
    assert i_copy < i_del < i_ins                                  # stage first, then swap
    assert "pickup_month=2025-01/" in sqls[i_copy]


def test_reload_sends_identical_statements():
    a, b = FakeDataAPI(), FakeDataAPI()
    redshift.load_month(a, "wg", "dev", "s3://b/w", "2025-02", ROLE)
    redshift.load_month(b, "wg", "dev", "s3://b/w", "2025-02", ROLE)
    assert a.batches == b.batches


def test_copy_column_lists_match_the_parquet_files():
    sqls = redshift.month_statements("s3://b/w", "2025-01", ROLE)
    assert f"COPY stage_fact ({', '.join(FACT_COLUMNS)})" in next(s for s in sqls if "COPY stage_fact" in s)
    assert f"COPY stage_agg ({', '.join(AGG_COLUMNS)})" in next(s for s in sqls if "COPY stage_agg" in s)


def test_ddl_declares_every_loaded_column():
    ddl = " ".join(redshift.ddl_statements())
    for col in FACT_COLUMNS + AGG_COLUMNS + ["pickup_month"]:
        assert col in ddl


def test_failed_batch_raises():
    with pytest.raises(RuntimeError, match="FAILED"):
        redshift.load_month(FakeDataAPI(fail=True), "wg", "dev", "s3://b/w", "2025-01", ROLE)


@pytest.mark.parametrize("month", ["2025-1", "2025-01'; DROP TABLE fact_trip; --", ""])
def test_bad_month_is_refused(month):
    with pytest.raises(ValueError):
        redshift.month_statements("s3://b/w", month, ROLE)
