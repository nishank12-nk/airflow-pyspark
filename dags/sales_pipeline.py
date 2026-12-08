from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task

IST = ZoneInfo("Asia/Kolkata")
PROJECT_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = PROJECT_ROOT / "scripts"
TABLES = ["customers", "products", "orders"]
BATCH_DATE_XCOM = "{{ ti.xcom_pull(task_ids='get_batch_date') }}"

default_args = {
    "owner": "nishank",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="sales_pipeline",
    description="Daily: import tables from PostgreSQL, then run the PySpark sales summary",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "hold_seconds": Param(0, type="integer", minimum=0, description="Seconds to hold Spark alive for process tracing."),
        "batch_date": Param(
            "",
            type="string",
            description="YYYY-MM-DD. Leave empty to use yesterday (IST).",
        )
    },
    tags=["intern", "task-a"],
) as dag:

    @task(execution_timeout=timedelta(minutes=1))
    def get_batch_date():
        """Computes the batch date once; every other task reads it from XCom."""
        context = get_current_context()
        value = str(context["params"].get("batch_date", "")).strip()
        if value:
            datetime.strptime(value, "%Y-%m-%d")  # raises if the format is wrong
            return value
        return (datetime.now(IST) - timedelta(days=1)).strftime("%Y-%m-%d")

    batch_date = get_batch_date()

    import_tasks = []
    for table in TABLES:
        import_tasks.append(
            BashOperator(
                task_id=f"import_{table}",
                bash_command=f'{SCRIPTS_DIR}/run_import.sh {table} "$BATCH_DATE"',
                env={"BATCH_DATE": BATCH_DATE_XCOM},
                append_env=True,
                pool="import_pool",
                execution_timeout=timedelta(minutes=5),
            )
        )

    spark_summary = BashOperator(
        task_id="spark_summary",
        bash_command=f'{SCRIPTS_DIR}/run_spark_job.sh "$BATCH_DATE" "$HOLD_SECONDS"',
        env={"BATCH_DATE": BATCH_DATE_XCOM, "HOLD_SECONDS": "{{ params.hold_seconds }}"},
        append_env=True,
        execution_timeout=timedelta(minutes=15),
    )

    batch_date >> import_tasks >> spark_summary
