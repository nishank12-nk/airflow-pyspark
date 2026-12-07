from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="retry_demo",
    description="Demo: a task that fails on try 1 and succeeds on try 2",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["intern", "task-a", "demo"],
) as dag:

    BashOperator(
        task_id="fails_once_then_succeeds",
        bash_command=(
            'echo "attempt number: {{ ti.try_number }}"; '
            'if [ "{{ ti.try_number }}" -lt 2 ]; then echo "simulated failure"; exit 1; fi; '
            'echo "succeeded"'
        ),
        execution_timeout=timedelta(minutes=1),
    )
