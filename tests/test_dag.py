"""The Airflow DAG loads cleanly and has the shape the pipeline depends on."""
from pathlib import Path

import pytest

pytest.importorskip("airflow")
from airflow.models.dagbag import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["mobility_monthly"]


def test_order_of_steps(dag):
    down = {t.task_id: {d.task_id for d in t.downstream_list} for t in dag.tasks}
    assert down["download"] == {"ingest"}
    assert down["ingest"] == {"export_to_s3"}
    assert down["export_to_s3"] == {"months_arg", "load_redshift"}
    assert down["months_arg"] == {"spark_star_schema"}
    assert down["spark_star_schema"] == {"load_redshift"}
    assert down["load_redshift"] == {"reconcile"}


def test_backfill_and_retry_settings(dag):
    assert dag.catchup is True                  # past months run as a backfill
    assert dag.max_active_runs == 1             # months in order: late rows touch earlier months
    for t in dag.tasks:
        assert t.retries == 2


def test_spark_step_uses_glue_catalog_and_the_shared_job(dag):
    op = dag.get_task("spark_star_schema")
    sub = op.job_driver["sparkSubmit"]
    assert sub["entryPoint"].endswith("/code/job.py")
    assert "AWSGlueDataCatalogHiveClientFactory" in sub["sparkSubmitParameters"]
    assert "--catalog-db" in sub["entryPointArguments"]
