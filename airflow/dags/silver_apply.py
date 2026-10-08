from _common import DEFAULT_ARGS, START_DATE, spark_job

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="silver_apply",
    description="Incremental Bronze -> Silver CDC application (LSN-guarded MERGE)",
    schedule="*/10 * * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,  # MERGEs on the same tables must not overlap
    default_args=DEFAULT_ARGS,
    tags=["commercelake", "silver"],
) as dag:
    BashOperator(task_id="apply_cdc", bash_command=spark_job("spark/silver/apply_cdc.py"))
