"""Command-line entry point for the return-abuse PySpark pipeline."""

from __future__ import annotations

import argparse
import logging
import sys

from pyspark.sql import SparkSession

from pyspark_job import PySparkJob


def parse_args() -> argparse.Namespace:
    """Read and validate command-line arguments."""
    parser = argparse.ArgumentParser(description="Detect customer return abuse")
    parser.add_argument("--orders-path", required=True)
    parser.add_argument("--returns-path", required=True)
    parser.add_argument("--payments-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument("--top-n", type=int, default=10)
    parser.add_argument("--output-format", choices=["parquet", "json", "csv"], default="parquet")
    parser.add_argument("--write-mode", choices=["overwrite", "append", "error", "ignore"], default="overwrite")
    return parser.parse_args()


def create_spark_session() -> SparkSession:
    """Create a Spark session with safe production-oriented defaults."""
    return (
        SparkSession.builder.appName("ReturnAbuseDetectionJob")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def write_output(df, output_path: str, output_format: str, write_mode: str) -> None:
    """Write final results in the requested format."""
    writer = df.write.mode(write_mode)
    if output_format == "csv":
        writer.option("header", True).csv(output_path)
    elif output_format == "json":
        writer.json(output_path)
    else:
        writer.parquet(output_path)


def main() -> int:
    """Run the end-to-end Spark pipeline and return a process exit code."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    logger = logging.getLogger(__name__)
    args = parse_args()
    spark = create_spark_session()

    try:
        job = PySparkJob()
        orders_df, returns_df, payments_df = job.load_and_clean_data(
            spark,
            args.orders_path,
            args.returns_path,
            args.payments_path,
        )
        metrics_df = job.compute_customer_return_metrics(
            orders_df, returns_df, payments_df
        )
        abuse_df = job.flag_return_abuse(metrics_df, orders_df)
        result_df = job.get_top_risky_customers(abuse_df, args.top_n)

        write_output(
            result_df,
            args.output_path,
            args.output_format,
            args.write_mode,
        )
        logger.info("Pipeline completed successfully: %s", args.output_path)
        return 0
    except Exception:
        logger.exception("Pipeline failed")
        return 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
