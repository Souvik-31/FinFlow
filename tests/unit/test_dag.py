import warnings
from pathlib import Path


def test_graph(monkeypatch):
    monkeypatch.setenv("AIRFLOW__METRICS__TIMER_UNIT_CONSISTENCY", "True")
    from airflow.models import DagBag

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        bag = DagBag(
            dag_folder=str(Path(__file__).resolve().parents[2] / "dags"), include_examples=False
        )
    assert not bag.import_errors, bag.import_errors
    assert not getattr(bag, "captured_warnings", set())
    dag = bag.dags["financial_etl"]
    assert dag.max_active_runs == 1 and not dag.catchup
    assert {t.task_id: t.upstream_task_ids for t in dag.tasks} == {
        "generate_transactions": set(),
        "fetch_fx_rates": set(),
        "transform_and_validate": {"generate_transactions", "fetch_fx_rates"},
        "load_warehouse": {"transform_and_validate"},
        "reconcile_batch": {"load_warehouse"},
    }
    assert all(t.retries == 2 and t.retry_exponential_backoff for t in dag.tasks)
