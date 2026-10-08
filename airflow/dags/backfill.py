from _common import DEFAULT_ARGS, START_DATE, spark_job

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="backfill",
    description="Replay Bronze -> Silver -> Gold (manual trigger)",
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"mode": Param("full", enum=["full", "rebuild"],
                          description="full = replay all Bronze into existing Silver; "
                                      "rebuild = drop Silver and rebuild from Bronze")},
    tags=["commercelake", "backfill"],
) as dag:
    replay = BashOperator(task_id="replay_silver",
                          bash_command=spark_job("spark/silver/apply_cdc.py", "--{{ params.mode }}"))
    gold = BashOperator(task_id="rebuild_gold", bash_command=spark_job("spark/gold/build_gold.py"))
    replay >> gold
