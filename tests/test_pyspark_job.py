from datetime import date

from src.pyspark_job import PySparkJob


def test_customer_metrics_avoid_many_to_many_duplication(spark):
    job = PySparkJob()

    orders = spark.createDataFrame(
        [
            ("o1", 1, "Electronics", date(2026, 1, 1), "West"),
            ("o2", 1, "Electronics", date(2026, 1, 2), "West"),
        ],
        "order_id string, customer_id int, category string, order_date date, region string",
    )
    returns = spark.createDataFrame(
        [
            ("r1", "o1", 10.0, "Damaged"),
            ("r2", "o1", 5.0, "Damaged"),
        ],
        "return_id string, order_id string, refund_amount double, return_reason string",
    )
    payments = spark.createDataFrame(
        [
            ("p1", "o1", 100.0),
            ("p2", "o2", 50.0),
        ],
        "payment_id string, order_id string, payment_amount double",
    )

    row = job.compute_customer_return_metrics(orders, returns, payments).first()

    assert row.total_orders == 2
    assert row.total_returns == 2
    assert row.total_refund_amount == 15.0
    assert row.total_paid == 150.0
    assert row.return_rate == 1.0


def test_get_top_risky_customers_validates_n(spark):
    job = PySparkJob()
    empty_df = spark.createDataFrame(
        [],
        "customer_id int, category string, region string, total_orders long, "
        "total_returns long, total_refund_amount double, total_paid double, "
        "return_rate double, category_avg_return_rate double, abuse_score double, "
        "risk_level string, rank_in_region int",
    )

    try:
        job.get_top_risky_customers(empty_df, 0)
        assert False, "Expected ValueError"
    except ValueError as exc:
        assert "greater than 0" in str(exc)
