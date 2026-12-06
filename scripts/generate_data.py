import argparse
import logging
import os
import random
import sys
from datetime import date, datetime, timedelta
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_values
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def parse_args():
    """Reads command-line options."""
    parser = argparse.ArgumentParser(description="Generate synthetic data in PostgreSQL.")
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Drop and recreate the tables if they already exist.",
    )
    parser.add_argument(
        "--as-of",
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").date(),
        default=None,
        help="Reference date (YYYY-MM-DD) for generated dates. Default: today.",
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


def tables_exist(cursor):
    """Returns True if any of the three tables already exists."""
    cursor.execute(
        "SELECT to_regclass('public.customers') IS NOT NULL "
        "OR to_regclass('public.products') IS NOT NULL "
        "OR to_regclass('public.orders') IS NOT NULL"
    )
    return cursor.fetchone()[0]


def create_tables(cursor, reset):
    """Creates customers, products and orders. Drops old ones only if reset is True."""
    if tables_exist(cursor):
        if not reset:
            raise RuntimeError(
                "Tables already exist. Re-run with --reset to drop and recreate them."
            )
        logger.warning("--reset given: dropping existing tables.")
        cursor.execute("DROP TABLE IF EXISTS orders, products, customers;")

    logger.info("Creating tables in PostgreSQL...")
    cursor.execute("""
        CREATE TABLE customers (
            customer_id SERIAL PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            city VARCHAR(100) NOT NULL,
            signup_date DATE NOT NULL
        );

        CREATE TABLE products (
            product_id SERIAL PRIMARY KEY,
            product_name VARCHAR(100) NOT NULL,
            category VARCHAR(50) NOT NULL,
            unit_price NUMERIC(10, 2) NOT NULL
        );

        CREATE TABLE orders (
            order_id SERIAL PRIMARY KEY,
            customer_id INT REFERENCES customers(customer_id),
            product_id INT REFERENCES products(product_id),
            quantity INT NOT NULL,
            order_date DATE NOT NULL,
            status VARCHAR(20) NOT NULL
        );
    """)


def populate_data(cursor, as_of, num_customers=1000, num_products=200, num_orders=5000):
    """Generates and inserts synthetic data into the three tables."""
    fake = Faker("en_IN")
    fake.seed_instance(42)
    random.seed(42)

    logger.info("Inserting %d customers...", num_customers)
    customers = [
        (
            fake.name(),
            fake.city(),
            fake.date_between(start_date=as_of - timedelta(days=730), end_date=as_of),
        )
        for _ in range(num_customers)
    ]
    execute_values(
        cursor,
        "INSERT INTO customers (name, city, signup_date) VALUES %s",
        customers
    )

    logger.info("Inserting %d products...", num_products)
    categories = ["Electronics", "Groceries", "Clothing", "Home", "Books"]
    products = [
        (
            f"{fake.word().capitalize()} {random.choice(['Pro', 'Lite', 'Max', 'Plus'])}",
            random.choice(categories),
            round(random.uniform(100.0, 5000.0), 2)
        )
        for _ in range(num_products)
    ]
    execute_values(
        cursor,
        "INSERT INTO products (product_name, category, unit_price) VALUES %s",
        products
    )

    logger.info("Inserting %d orders...", num_orders)
    statuses = ["COMPLETED", "COMPLETED", "COMPLETED", "CANCELLED", "PENDING"]
    orders = [
        (
            random.randint(1, num_customers),
            random.randint(1, num_products),
            random.randint(1, 5),
            as_of - timedelta(days=random.randint(0, 30)),
            random.choice(statuses),
        )
        for _ in range(num_orders)
    ]
    execute_values(
        cursor,
        "INSERT INTO orders (customer_id, product_id, quantity, order_date, status) VALUES %s",
        orders
    )


def main():
    args = parse_args()
    as_of = args.as_of or date.today()
    load_dotenv()
    logger.info("Using reference date %s (reset=%s)", as_of, args.reset)
    conn = None
    try:
        conn = get_db_connection()
        with conn:
            with conn.cursor() as cursor:
                create_tables(cursor, args.reset)
                populate_data(cursor, as_of)
        logger.info("Synthetic data generation completed successfully.")
    except Exception as exc:
        logger.error("Failed to generate synthetic data: %s", exc)
        sys.exit(1)
    finally:
        if conn:
            conn.close()


if __name__ == "__main__":
    main()
