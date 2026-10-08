from _common import DEFAULT_ARGS, START_DATE, python_job, spark_job

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="data_quality",
    description="orders<->payments reconciliation, DQ rules, OLTP vs Gold reconciliation",
    schedule="0 * * * *",
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["commercelake", "quality"],
) as dag:
    consistency = BashOperator(task_id="order_payment_consistency",
                               bash_command=spark_job("quality/consistency_job.py"))
    rules = BashOperator(task_id="dq_rules", bash_command=spark_job("quality/run_quality.py", "--fail-on-critical"))
    # Compare only settled dates while traffic flows (see quality/oltp_gold_reconciliation.py).
    oltp = BashOperator(task_id="oltp_vs_gold",
                        bash_command=python_job("quality/oltp_gold_reconciliation.py", "--exclude-recent-days", "1"))
    consistency >> rules >> oltp
