from datetime import timedelta

import pendulum
from airflow.decorators import dag, task


@dag(
    dag_id="financial_etl",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
    },
)
def financial_etl():
    @task
    def generate_transactions(day):
        from include.finflow.generator import generate

        return generate(day)

    @task
    def fetch_fx_rates(day):
        from include.finflow.extract import fetch

        return fetch(day)

    @task
    def transform_and_validate(day, raw, fx):
        from include.finflow.transform import transform

        return transform(day, raw, fx)

    @task
    def load_warehouse(summary):
        from include.finflow.load import load

        return load(summary)

    @task
    def reconcile_batch(summary):
        from include.finflow.reconcile import reconcile

        return reconcile(summary)

    day = "{{ ds }}"
    staged = transform_and_validate(day, generate_transactions(day), fetch_fx_rates(day))
    reconcile_batch(load_warehouse(staged))


pipeline = financial_etl()
