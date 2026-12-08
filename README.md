# Task A: Scheduled data pipeline (Airflow + PySpark)

A daily pipeline. An Airflow DAG calls shell scripts. The shell scripts copy three PostgreSQL
tables into dated Parquet folders and run a PySpark job (`spark-submit --master local[2]`)
that joins them and writes a sales summary. Everything runs on one laptop.

```
PostgreSQL (Docker)  --run_import.sh x3-->  data/raw/<batch_date>/<table>/<table>.parquet
                                              |
                                              v
                      run_spark_job.sh --> jobs/sales_summary.py --> data/out/<batch_date>/ (Parquet)
```

## Repository layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | PostgreSQL 16 container (host port 5433) |
| `scripts/generate_data.py` | Creates the tables and loads synthetic data (1000 customers, 200 products, 5000 orders) |
| `scripts/import_table.py` | Copies one table into `data/raw/<batch_date>/<table>/` as Parquet |
| `scripts/run_import.sh` | Shell wrapper for the import (args: table, batch date) |
| `jobs/sales_summary.py` | PySpark job: join and aggregate completed orders by city and category |
| `scripts/run_spark_job.sh` | Shell wrapper for spark-submit (args: batch date, optional hold seconds) |
| `scripts/airflow_env.sh` | Airflow settings (home, DAG folder, IST timezone, no examples) |
| `dags/sales_pipeline.py` | The daily DAG |
| `dags/retry_demo.py` | Small demo DAG that fails once and then succeeds (retry evidence) |
| `docs/` | Process tree capture (A2) and screenshots |

## Requirements

- Linux, Docker with the compose plugin, Java 21, Python 3.12
- Free ports: 5433 (PostgreSQL) and 8080 (Airflow UI)
- About 4 GB of free RAM

Two virtual environments are used on purpose. `.venv` holds the pipeline libraries (psycopg2,
pyarrow, pyspark). `.venv-airflow` holds Airflow, which pins many dependencies and could clash
with them. The shell scripts call `.venv/bin/python` and `.venv/bin/spark-submit` by full path,
and `run_spark_job.sh` sets `PYSPARK_PYTHON`, so the scripts work from any shell.

## Setup

Run all commands from the repository root.

1. Create `.env` with a random password. This file is git-ignored and never committed.

```bash
printf 'POSTGRES_USER=intern_user\nPOSTGRES_PASSWORD=%s\nPOSTGRES_DB=sales_db\nPOSTGRES_HOST=localhost\nPOSTGRES_PORT=5433\nBASE_DATA_DIR=%s/data\n' "$(openssl rand -hex 8)" "$(pwd)" > .env
```

2. Start PostgreSQL and wait until it is healthy.

```bash
docker compose up -d && sleep 8 && docker compose ps
```

3. Create the pipeline environment.

```bash
python3 -m venv .venv && .venv/bin/pip install psycopg2-binary faker python-dotenv pyarrow pyspark==3.5.3
```

4. Generate the synthetic source data. The reference date makes the dates reproducible.
   The script refuses to touch existing tables unless `--reset` is given, because it drops them.

```bash
.venv/bin/python scripts/generate_data.py --as-of 2026-12-06
```

## Run the steps by hand

```bash
./scripts/run_import.sh customers 2026-12-06
./scripts/run_import.sh products 2026-12-06
./scripts/run_import.sh orders 2026-12-06
./scripts/run_spark_job.sh 2026-12-06
```

Output: `data/raw/2026-12-06/<table>/<table>.parquet` and `data/out/2026-12-06/`.
Every script logs what it does and exits non-zero on failure (a wrong table name exits 2).

Rerun check: running the same date again leaves identical data. Compare this hash before and
after a rerun (the Spark part file name changes on every run, so the data is hashed, not the file):

```bash
.venv/bin/python -c "import pyarrow.parquet as pq, hashlib; t = pq.read_table('data/out/2026-12-06'); print(t.num_rows, hashlib.sha256(repr(t.to_pylist()).encode()).hexdigest())"
```

## Run with Airflow

1. Create the Airflow environment (Airflow 3.4.0 with its official constraints file).

```bash
python3 -m venv .venv-airflow && source .venv-airflow/bin/activate && pip install "apache-airflow==3.4.0" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.12.txt"
```

2. Load the Airflow settings and start Airflow in standalone mode. This command keeps running,
   so leave this terminal open. The first start takes one to three minutes.

```bash
source scripts/airflow_env.sh && airflow standalone
```

3. In a second terminal, create the pool that limits concurrent imports to 2. Do this before
   the first run, otherwise the import tasks wait for a pool that does not exist.

```bash
source .venv-airflow/bin/activate && source scripts/airflow_env.sh && airflow pools set import_pool 2 "Limits concurrent table imports"
```

4. Read the generated admin password, then open http://localhost:8080 and log in as `admin`.

```bash
cat airflow/simple_auth_manager_passwords.json.generated
```

5. Open the DAG `sales_pipeline`, switch it on, press Trigger, and set `batch_date` to `2026-12-06`.
   Leave `hold_seconds` at 0 for a normal run.

## How the DAG meets the requirements

| Requirement | Implementation |
|---|---|
| Runs daily in IST | `schedule="0 6 * * *"` with a start date in `Asia/Kolkata` and `AIRFLOW__CORE__DEFAULT_TIMEZONE=Asia/Kolkata` |
| Retries on failure | `retries=2`, `retry_delay` of 1 minute (`dags/retry_demo.py` shows a failure followed by a successful retry) |
| Batch date computed once and passed on | Task `get_batch_date` returns it once (yesterday in IST, or the `batch_date` param); every other task reads it from XCom |
| Each task has a timeout | `execution_timeout`: 1 min for the date task, 5 min per import, 15 min for Spark |
| Imports running at once are limited | The three import tasks use the pool `import_pool` with 2 slots |
| Rerun gives identical output | Imports overwrite their file through a temp file and rename. Spark uses overwrite mode and the rows are ordered |
| Spark session always stopped | `jobs/sales_summary.py` stops the session in a `finally` block |
| No hard-coded dates or paths | The batch date is an argument everywhere. Paths come from `.env` or from the script location |

DAG shape: `get_batch_date -> import_customers, import_products, import_orders -> spark_summary`.

`generate_data.py` is a one-time setup step and is deliberately not part of the DAG, because it
recreates the source tables.

## A2: Process tracing

The Spark job accepts `--hold-seconds`. The DAG exposes it as the trigger parameter `hold_seconds`
(default 0). To capture the tree:

1. In a terminal, start this command first. It waits for the job, then saves the process tree:

```bash
echo "waiting for the Spark job..."; until pgrep -f 'jobs/sales_summary.py' >/dev/null; do sleep 2; done; sleep 15; PID=$(pgrep -f 'jobs/sales_summary.py' | tail -1); echo "target pid: $PID"; pstree -aspl "$PID" | tee docs/process_tree.txt
```

2. Trigger `sales_pipeline` with `batch_date` 2026-12-06 and `hold_seconds` 300.

Results: `docs/process_tree.txt` (raw capture) and `docs/process_tree_labelled.md` (every process
labelled with what started it and what it does, plus why both a Java and a Python process exist
and how they communicate).

## Screenshots

- `docs/screenshots/run1_success.png`: successful run, `hold_seconds` 0
- `docs/screenshots/run2_success_hold300.png`: successful run, `hold_seconds` 300
- `docs/screenshots/retry_demo_audit_log.png`: failed task retried and succeeded
- `docs/screenshots/runs_list_scheduled.png`: runs list; the run of type Scheduled started on its own at 06:00 IST on 2026-12-08 and succeeded (batch date 2026-12-07)

## Notes

- Airflow runs with SQLite and the LocalExecutor, which is meant for local learning only.
- If something else already uses port 8080 (for example HAProxy), Airflow's UI does not start.
  Stop that service or set `AIRFLOW__API__PORT`, `AIRFLOW__API__BASE_URL` and
  `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` to another port.
- No data file, generated output, password or key is committed (`.env`, `data/`, `airflow/` and the
  virtual environments are in `.gitignore`).
