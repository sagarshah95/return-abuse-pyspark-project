"""Generate small local datasets for a quick end-to-end demo."""

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession


BASE = Path(__file__).resolve().parents[1] / "data"

spark = SparkSession.builder.master("local[2]").appName("sample-data").getOrCreate()

orders = spark.createDataFrame(
    [
        ("o1", 1, "Electronics", date(2026, 1, 1), "West"),
        ("o2", 1, "Electronics", date(2026, 1, 2), "West"),
        ("o3", 2, "Electronics", date(2026, 1, 3), "East"),
        ("o4", 2, "Books", date(2026, 1, 4), "East"),
        ("o5", 3, "Books", date(2026, 1, 5), "South"),
    ],
    "order_id string, customer_id int, category string, order_date date, region string",
)
returns = spark.createDataFrame(
    [
        ("r1", "o1", 100.0, "Damaged"),
        ("r2", "o2", 80.0, None),
        ("r3", "o4", 15.0, "Wrong item"),
    ],
    "return_id string, order_id string, refund_amount double, return_reason string",
)
payments = spark.createDataFrame(
    [
        ("p1", "o1", 120.0),
        ("p2", "o2", 100.0),
        ("p3", "o3", 140.0),
        ("p4", "o4", 20.0),
        ("p5", "o5", 25.0),
    ],
    "payment_id string, order_id string, payment_amount double",
)

orders.write.mode("overwrite").parquet(str(BASE / "orders"))
returns.write.mode("overwrite").json(str(BASE / "returns"))
payments.write.mode("overwrite").json(str(BASE / "payments"))

spark.stop()
print(f"Sample data written to {BASE}")
