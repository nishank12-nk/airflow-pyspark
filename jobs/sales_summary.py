import argparse
import logging
import os
import sys
import time
from datetime import datetime

from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def parse_args():
    """Reads command-line options."""
    parser = argparse.ArgumentParser(
        description="Join raw orders, customers and products and write a sales summary."
    )
    parser.add_argument(
        "--batch-date",
        required=True,
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
        help="Batch date in YYYY-MM-DD format.",
    )
    parser.add_argument(
        "--hold-seconds",
        type=int,
        default=0,
        help="Keep the job alive this many seconds after writing (for process tracing).",
    )
    return parser.parse_args()


def build_spark():
    """Creates the Spark session. The master URL comes from spark-submit."""
    return (
        SparkSession.builder
        .appName("sales-summary")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_inputs(spark, base_dir, batch_date):
    """Reads the three raw Parquet folders for the batch date."""
    raw_dir = os.path.join(base_dir, "raw", batch_date.isoformat())
    orders = spark.read.parquet(os.path.join(raw_dir, "orders"))
    customers = spark.read.parquet(os.path.join(raw_dir, "customers"))
    products = spark.read.parquet(os.path.join(raw_dir, "products"))
    return orders, customers, products


def build_summary(orders, customers, products):
    """Joins the tables and aggregates completed orders by city and category."""
    completed = orders.filter(F.col("status") == "COMPLETED")
    joined = (
        completed
        .join(customers, "customer_id")
        .join(products, "product_id")
        .withColumn("revenue", F.col("quantity") * F.col("unit_price"))
    )
    return (
        joined
        .groupBy("city", "category")
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("quantity").alias("total_quantity"),
            F.sum("revenue").alias("total_revenue"),
        )
        .orderBy("city", "category")
    )


def write_summary(summary, base_dir, batch_date):
    """Writes the result to out/<batch_date>, replacing any earlier run for that date."""
    out_dir = os.path.join(base_dir, "out", batch_date.isoformat())
    summary.coalesce(1).write.mode("overwrite").parquet(out_dir)
    return out_dir


def main():
    args = parse_args()
    load_dotenv()
    spark = None
    try:
        base_dir = os.environ["BASE_DATA_DIR"]
        logger.info("Starting sales summary for batch date %s", args.batch_date)
        spark = build_spark()
        orders, customers, products = read_inputs(spark, base_dir, args.batch_date)
        summary = build_summary(orders, customers, products)
        out_dir = write_summary(summary, base_dir, args.batch_date)
        row_count = spark.read.parquet(out_dir).count()
        logger.info("Wrote %d summary rows to %s", row_count, out_dir)
        if args.hold_seconds > 0:
            logger.info(
                "Holding for %d seconds (python pid %d)", args.hold_seconds, os.getpid()
            )
            time.sleep(args.hold_seconds)
    except Exception as exc:
        logger.error("Sales summary failed: %s", exc)
        sys.exit(1)
    finally:
        if spark is not None:
            spark.stop()
            logger.info("Spark session stopped.")


if __name__ == "__main__":
    main()
