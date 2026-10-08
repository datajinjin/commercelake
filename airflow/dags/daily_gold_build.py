from _common import DEFAULT_ARGS, START_DATE, spark_job

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="daily_gold_build",
    description="Silver catch-up then rebuild Gold star schema and marts",
    schedule="@daily",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["commercelake", "gold"],
) as dag:
    silver = BashOperator(task_id="silver_catch_up", bash_command=spark_job("spark/silver/apply_cdc.py"))
    gold = BashOperator(task_id="build_gold", bash_command=spark_job("spark/gold/build_gold.py"))
    silver >> gold
