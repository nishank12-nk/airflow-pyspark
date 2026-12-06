import argparse
import logging
import os
import sys
from datetime import datetime

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from psycopg2 import sql

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

# table name -> column used to keep the row order stable
TABLES = {
    "customers": "customer_id",
    "products": "product_id",
    "orders": "order_id",
}


def parse_args():
    """Reads command-line options."""
    parser = argparse.ArgumentParser(
        description="Copy one table from PostgreSQL into a Parquet file for a batch date."
    )
    parser.add_argument("--table", required=True, choices=sorted(TABLES))
    parser.add_argument(
        "--batch-date",
        required=True,
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
        help="Batch date in YYYY-MM-DD format.",
    )
    return parser.parse_args()


def get_db_connection():
    """Creates a PostgreSQL connection using environment variables."""
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def fetch_table(conn, table):
    """Reads the whole table, ordered by its key, and returns an Arrow table and row count."""
    query = sql.SQL("SELECT * FROM {} ORDER BY {}").format(
        sql.Identifier(table), sql.Identifier(TABLES[table])
    )
    with conn.cursor() as cursor:
        cursor.execute(query)
        columns = [desc[0] for desc in cursor.description]
        rows = cursor.fetchall()
    data = {col: [row[i] for row in rows] for i, col in enumerate(columns)}
    return pa.table(data), len(rows)


def write_parquet(arrow_table, base_dir, batch_date, table):
    """Writes the table to raw/<batch_date>/<table>/<table>.parquet via a temp file."""
    out_dir = os.path.join(base_dir, "raw", batch_date.isoformat(), table)
    os.makedirs(out_dir, exist_ok=True)
    final_path = os.path.join(out_dir, f"{table}.parquet")
    tmp_path = final_path + ".tmp"
    try:
        pq.write_table(arrow_table, tmp_path)
        os.replace(tmp_path, final_path)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
    return final_path


def main():
    args = parse_args()
    load_dotenv()
    conn = None
    try:
        base_dir = os.environ["BASE_DATA_DIR"]
        logger.info("Importing table %s for batch date %s", args.table, args.batch_date)
        conn = get_db_connection()
        arrow_table, row_count = fetch_table(conn, args.table)
        path = write_parquet(arrow_table, base_dir, args.batch_date, args.table)
        logger.info("Wrote %d rows to %s", row_count, path)
    except Exception as exc:
        logger.error("Import failed for table %s: %s", args.table, exc)
        sys.exit(1)
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    main()
