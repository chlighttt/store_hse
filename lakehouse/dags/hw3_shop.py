from datetime import datetime, timezone
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook


SQL_DIR = Path("/opt/hw3/sql")


def read_sql(filename):
    return (SQL_DIR / filename).read_text(encoding="utf-8")


@dag(
    dag_id="hw3_shop",
    schedule="@daily",
    start_date=datetime(2026, 3, 1, tzinfo=timezone.utc),
    end_date=datetime(2026, 7, 11, tzinfo=timezone.utc),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2},
)
def hw3_shop():
    @task
    def staging():
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(read_sql("staging.sql"), split_statements=True)

    @task
    def intermediate():
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(read_sql("intermediate.sql"), split_statements=True)

    @task
    def facts():
        day = get_current_context()["ds"]
        sql = read_sql("facts.sql").replace("{{ ds }}", day)
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(sql, split_statements=True)

    @task
    def dimensions():
        hook = TrinoHook(trino_conn_id="trino_shop")
        hook.run(read_sql("dimensions.sql"), split_statements=True)

    @task
    def check():
        day = get_current_context()["ds"]
        sql = read_sql("check_day.sql").replace("{{ ds }}", day)
        hook = TrinoHook(trino_conn_id="trino_shop")
        issues = hook.get_records(sql)
        if issues:
            raise ValueError(f"ошибки за {day}: {issues}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
