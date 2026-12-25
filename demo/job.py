"""One job per table: spark-submit job.py <table>. BAD=1 makes raw_orders load bad amounts."""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

NS = "lake.demo"
AMOUNT = "-100 * (id % 50 + 1)" if os.environ.get("BAD") else "id % 50 + 1"

# In run order. The first 8 descend from raw_orders, the last 2 are unrelated.
JOBS = {
    "raw_orders": f"SELECT id AS order_id, id % 10 AS customer_id, id % 7 AS day, id % 5 AS product_id, {AMOUNT} AS amount FROM range(100)",
    "clean_orders": f"SELECT * FROM {NS}.raw_orders WHERE customer_id IS NOT NULL",
    "customer_totals": f"SELECT customer_id, sum(amount) AS total FROM {NS}.clean_orders GROUP BY customer_id",
    "daily_sales": f"SELECT day, sum(amount) AS total FROM {NS}.clean_orders GROUP BY day",
    "product_sales": f"SELECT product_id, sum(amount) AS total FROM {NS}.clean_orders GROUP BY product_id",
    "top_customers": f"SELECT * FROM {NS}.customer_totals ORDER BY total DESC, customer_id LIMIT 3",
    "sales_summary": f"""SELECT 'day' AS kind, day AS key, total FROM {NS}.daily_sales
        UNION ALL SELECT 'product', product_id, total FROM {NS}.product_sales""",
    "kpi_report": f"SELECT kind, sum(total) AS total, max(total) AS best FROM {NS}.sales_summary GROUP BY kind",
    "web_visits": "SELECT id AS visit_id, id % 3 AS page FROM range(30)",
    "staff": "SELECT id AS staff_id, id % 2 AS team FROM range(12)",
}
APPEND = {"raw_orders"}  # keeps earlier good rows under a later bad load


def main(name):
    spark = SparkSession.builder.appName(name).getOrCreate()
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NS}")
    table = f"{NS}.{name}"
    rows = spark.sql(JOBS[name])
    if not spark.catalog.tableExists(table):
        rows.writeTo(table).create()
    elif name in APPEND:
        rows.writeTo(table).append()
    else:
        rows.writeTo(table).overwrite(lit(True))
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
