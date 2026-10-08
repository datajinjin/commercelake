from _common import DEFAULT_ARGS, START_DATE, spark_job

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="iceberg_maintenance",
    description="Compaction, delete-file rewrite, snapshot expiration",
    schedule="0 3 * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["commercelake", "maintenance"],
) as dag:
    BashOperator(task_id="compact_and_expire", bash_command=spark_job("spark/maintenance/iceberg_maintenance.py"))
