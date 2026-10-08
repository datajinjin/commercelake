from _common import DEFAULT_ARGS, START_DATE, spark_job

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="benchmarks",
    description="Manual benchmark suite (results -> benchmarks/results/*.json)",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args={**DEFAULT_ARGS, "retries": 0},
    tags=["commercelake", "benchmark"],
) as dag:
    lag = BashOperator(task_id="arrival_lag", bash_command=spark_job("benchmarks/arrival_lag/measure.py"))
    compaction = BashOperator(task_id="compaction", bash_command=spark_job("benchmarks/compaction/run.py"))
    partitioning = BashOperator(task_id="partitioning", bash_command=spark_job("benchmarks/partitioning/run.py"))
    skew = BashOperator(task_id="skew", bash_command=spark_job("benchmarks/skew/run.py"))
    lag >> compaction >> partitioning >> skew
