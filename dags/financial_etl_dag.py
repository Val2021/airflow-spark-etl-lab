from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = Path(__file__).resolve().parent.parent

with DAG(
    dag_id="financial_etl_dag",
    description="Financial ETL pipeline using PySpark and AWS S3",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data_engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["spark", "postgresql", "s3", "etl"],
) as dag:

    run_spark_etl = BashOperator(
        task_id="run_spark_etl",
        bash_command=(
            f'"{PROJECT_ROOT}/.venv/bin/python" '
            "-m airflow_spark_etl_lab.jobs.load"
        ),
        cwd=str(PROJECT_ROOT),
        execution_timeout=timedelta(minutes=10),
    )
