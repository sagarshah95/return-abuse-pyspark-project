"""Business logic for customer return-abuse detection using PySpark."""

from __future__ import annotations

from typing import Iterable, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


class PySparkJob:
    """Reusable transformations for loading, validating, and scoring customer returns."""

    ORDERS_SCHEMA = StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("category", StringType(), False),
            StructField("order_date", DateType(), True),
            StructField("region", StringType(), True),
        ]
    )

    RETURNS_SCHEMA = StructType(
        [
            StructField("return_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("refund_amount", DoubleType(), True),
            StructField("return_reason", StringType(), True),
        ]
    )

    PAYMENTS_SCHEMA = StructType(
        [
            StructField("payment_id", StringType(), False),
            StructField("order_id", StringType(), False),
            StructField("payment_amount", DoubleType(), True),
        ]
    )

    @staticmethod
    def _validate_required_columns(
        df: DataFrame, required_columns: Iterable[str], dataset_name: str
    ) -> None:
        """Raise a clear error when an input dataset is missing required columns."""
        missing = [column for column in required_columns if column not in df.columns]
        if missing:
            raise ValueError(f"{dataset_name} missing columns: {missing}")

    def load_and_clean_data(
        self,
        spark: SparkSession,
        orders_path: str,
        returns_path: str,
        payments_path: str,
    ) -> Tuple[DataFrame, DataFrame, DataFrame]:
        """Load source files, validate schemas, remove duplicates, and filter bad rows."""

        # Orders are stored as Parquet. Explicit schema is not supplied because Parquet
        # already persists data types in its metadata.
        orders_df = (
            spark.read.option("basePath", orders_path)
            .parquet(orders_path)
            .dropDuplicates(["order_id"])
        )

        # Returns and payments are JSON. Explicit schemas avoid costly inference and
        # prevent type drift across files and environments.
        returns_df = (
            spark.read.schema(self.RETURNS_SCHEMA)
            .json(returns_path)
            .dropDuplicates(["return_id"])
            .fillna({"return_reason": "Unknown"})
        )

        payments_df = (
            spark.read.schema(self.PAYMENTS_SCHEMA)
            .json(payments_path)
            .dropDuplicates(["payment_id"])
        )

        self._validate_required_columns(
            orders_df,
            ["order_id", "customer_id", "category", "order_date", "region"],
            "orders",
        )
        self._validate_required_columns(
            returns_df,
            ["return_id", "order_id", "refund_amount"],
            "returns",
        )
        self._validate_required_columns(
            payments_df,
            ["payment_id", "order_id", "payment_amount"],
            "payments",
        )

        # Normalize types in case upstream Parquet files were written inconsistently.
        orders_df = (
            orders_df.withColumn("customer_id", F.col("customer_id").cast("int"))
            .withColumn("order_date", F.to_date("order_date"))
            .filter(F.col("order_id").isNotNull())
            .filter(F.col("customer_id").isNotNull())
        )

        returns_df = returns_df.filter(F.col("refund_amount").isNotNull())
        payments_df = payments_df.filter(F.col("payment_amount").isNotNull())

        return orders_df, returns_df, payments_df

    def compute_customer_return_metrics(
        self,
        orders_df: DataFrame,
        returns_df: DataFrame,
        payments_df: DataFrame,
    ) -> DataFrame:
        """Compute order, return, refund, payment, and return-rate metrics."""

        # Pre-aggregate returns and payments by order before joining. This prevents a
        # many-to-many join from multiplying refund and payment amounts when an order
        # has multiple return or payment records.
        return_by_order_df = returns_df.groupBy("order_id").agg(
            F.countDistinct("return_id").alias("return_count"),
            F.sum("refund_amount").alias("refund_amount"),
        )

        payment_by_order_df = payments_df.groupBy("order_id").agg(
            F.sum("payment_amount").alias("payment_amount")
        )

        joined_df = (
            orders_df.join(return_by_order_df, "order_id", "left")
            .join(payment_by_order_df, "order_id", "inner")
            .fillna({"return_count": 0, "refund_amount": 0.0})
        )

        return (
            joined_df.groupBy("customer_id", "category")
            .agg(
                F.countDistinct("order_id").alias("total_orders"),
                F.sum("return_count").cast("long").alias("total_returns"),
                F.sum("refund_amount").alias("total_refund_amount"),
                F.sum("payment_amount").alias("total_paid"),
            )
            .withColumn(
                "return_rate",
                F.when(
                    F.col("total_orders") > 0,
                    F.col("total_returns") / F.col("total_orders"),
                ).otherwise(F.lit(0.0)),
            )
        )

    def flag_return_abuse(
        self, customer_metrics_df: DataFrame, orders_df: DataFrame
    ) -> DataFrame:
        """Compare each customer with category behavior and assign a risk level."""

        category_avg_df = customer_metrics_df.groupBy("category").agg(
            F.avg("return_rate").alias("category_avg_return_rate")
        )

        # A customer may appear in multiple regions. Pick the most recent known region
        # rather than arbitrarily dropping duplicates.
        latest_region_window = Window.partitionBy("customer_id").orderBy(
            F.col("order_date").desc_nulls_last(), F.col("order_id").desc()
        )

        region_df = (
            orders_df.withColumn(
                "region_row_number", F.row_number().over(latest_region_window)
            )
            .filter(F.col("region_row_number") == 1)
            .select("customer_id", "region")
        )

        enriched_df = (
            customer_metrics_df.join(category_avg_df, "category", "left")
            .join(region_df, "customer_id", "left")
            .fillna({"category_avg_return_rate": 0.0, "region": "Unknown"})
        )

        regional_rank_window = Window.partitionBy("region").orderBy(
            F.col("return_rate").desc(),
            F.col("total_refund_amount").desc(),
            F.col("customer_id").asc(),
        )

        return (
            enriched_df.withColumn(
                "rank_in_region", F.dense_rank().over(regional_rank_window)
            )
            .withColumn(
                "abuse_score",
                F.greatest(
                    (
                        F.col("return_rate")
                        - F.col("category_avg_return_rate")
                    )
                    * F.col("total_refund_amount"),
                    F.lit(0.0),
                ),
            )
            .withColumn(
                "risk_level",
                F.when(
                    (F.col("return_rate") > 0.50)
                    & (F.col("abuse_score") > 0),
                    "HIGH",
                )
                .when(
                    (F.col("return_rate") > 0.30)
                    & (F.col("abuse_score") > 0),
                    "MEDIUM",
                )
                .otherwise("LOW"),
            )
        )

    @staticmethod
    def get_top_risky_customers(abuse_df: DataFrame, n: int) -> DataFrame:
        """Return the top N high/medium-risk customer-category combinations."""
        if n <= 0:
            raise ValueError("n must be greater than 0")

        return (
            abuse_df.filter(F.col("risk_level").isin("HIGH", "MEDIUM"))
            .orderBy(
                F.col("abuse_score").desc(),
                F.col("return_rate").desc(),
                F.col("customer_id").asc(),
            )
            .limit(n)
            .select(
                "customer_id",
                "category",
                "region",
                "total_orders",
                "total_returns",
                "total_refund_amount",
                "total_paid",
                "return_rate",
                "category_avg_return_rate",
                "abuse_score",
                "risk_level",
                "rank_in_region",
            )
        )
