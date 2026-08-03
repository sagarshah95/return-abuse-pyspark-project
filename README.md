# Return Abuse Detection — PySpark

A production-style PySpark project that detects **customer return abuse**. It ingests
orders, returns, and payments; validates and cleans the data; computes per-customer
return metrics; compares each customer against the average behavior in their product
category; assigns an abuse **risk level**; and writes out the top-N riskiest customers.

The project is intentionally built to look like a real data-engineering repository:
it has explicit schemas, defensive validation, unit tests, a sample-data generator,
Docker packaging, and a GitLab CI pipeline.

---

## Table of contents

1. [What problem does this solve?](#what-problem-does-this-solve)
2. [How the pipeline works (high level)](#how-the-pipeline-works-high-level)
3. [Project structure](#project-structure)
4. [Data model and schemas](#data-model-and-schemas)
5. [The scoring logic explained](#the-scoring-logic-explained)
6. [A full worked example](#a-full-worked-example)
7. [File-by-file walkthrough](#file-by-file-walkthrough)
8. [Local setup](#local-setup)
9. [Generate sample input data](#generate-sample-input-data)
10. [Run the pipeline](#run-the-pipeline)
11. [Command-line arguments](#command-line-arguments)
12. [Understanding the output](#understanding-the-output)
13. [Run the tests](#run-the-tests)
14. [Docker](#docker)
15. [CI/CD pipeline](#cicd-pipeline)
16. [Important design choices](#important-design-choices)
17. [Git commands for a new repository](#git-commands-for-a-new-repository)
18. [Production deployment pattern](#production-deployment-pattern)
19. [Troubleshooting](#troubleshooting)

---

## What problem does this solve?

Retailers lose money when a small group of customers abuse return policies — for
example, ordering items, using them, and then returning them for a refund far more
often than normal customers. This pipeline surfaces those customers so a fraud or
operations team can review them.

The core idea: **a customer isn't necessarily suspicious just because they return a
lot — they're suspicious when they return much more than other customers who buy the
same kind of product, and when the money involved is large.** The scoring logic
(below) encodes exactly that intuition.

---

## How the pipeline works (high level)

```text
        orders (Parquet)      returns (JSON)      payments (JSON)
              │                    │                   │
              ▼                    ▼                   ▼
        ┌───────────────────────────────────────────────────┐
        │  1. load_and_clean_data                            │
        │     - apply explicit schemas                       │
        │     - drop duplicates, fix types, drop bad rows    │
        └───────────────────────────────────────────────────┘
                                  │
                                  ▼
        ┌───────────────────────────────────────────────────┐
        │  2. compute_customer_return_metrics                │
        │     - pre-aggregate returns & payments by order    │
        │     - join, then aggregate per (customer, category)│
        │     - compute return_rate                          │
        └───────────────────────────────────────────────────┘
                                  │
                                  ▼
        ┌───────────────────────────────────────────────────┐
        │  3. flag_return_abuse                               │
        │     - category average return rate                 │
        │     - latest region per customer                   │
        │     - abuse_score + risk_level (HIGH/MEDIUM/LOW)   │
        └───────────────────────────────────────────────────┘
                                  │
                                  ▼
        ┌───────────────────────────────────────────────────┐
        │  4. get_top_risky_customers                         │
        │     - keep HIGH/MEDIUM, sort, take top N           │
        └───────────────────────────────────────────────────┘
                                  │
                                  ▼
                    output/top_risky_customers
                    (Parquet / JSON / CSV)
```

The four steps map directly to four methods on the `PySparkJob` class in
`src/pyspark_job.py`, orchestrated by `src/app.py`.

---

## Project structure

```text
return_abuse_project/
├── src/
│   ├── app.py                  # CLI entry point: parses args, runs the 4 steps, writes output
│   └── pyspark_job.py          # All business logic (the PySparkJob class)
├── tests/
│   ├── conftest.py             # Shared pytest fixture that builds a local SparkSession
│   └── test_pyspark_job.py     # Unit tests for the transformations
├── scripts/
│   └── generate_sample_data.py # Writes small demo datasets into data/
├── data/                       # (created at runtime) orders / returns / payments
├── Dockerfile                  # Packages the job on top of the official Spark image
├── .gitlab-ci.yml              # CI: run tests, then build & push a Docker image
├── .gitignore                  # Ignores venvs, caches, generated data, output
├── pyproject.toml              # Project metadata + pytest configuration
├── requirements.txt            # Python dependencies (pyspark, pytest)
└── README.md                   # This file
```

---

## Data model and schemas

The pipeline reads three datasets. Orders are stored as **Parquet** (types are baked
into the file metadata); returns and payments are stored as **JSON** with **explicit
schemas** defined in code.

### `orders` (Parquet)

| Column        | Type    | Nullable | Description                                  |
|---------------|---------|----------|----------------------------------------------|
| `order_id`    | string  | no       | Unique order identifier (join key)           |
| `customer_id` | int     | no       | The customer who placed the order            |
| `category`    | string  | no       | Product category, e.g. `Electronics`, `Books`|
| `order_date`  | date    | yes      | When the order was placed                    |
| `region`      | string  | yes      | Region the order shipped to                  |

### `returns` (JSON) — `RETURNS_SCHEMA`

| Column          | Type   | Nullable | Description                                   |
|-----------------|--------|----------|-----------------------------------------------|
| `return_id`     | string | no       | Unique return identifier                      |
| `order_id`      | string | no       | The order being returned (join key)           |
| `refund_amount` | double | yes      | Amount refunded for this return               |
| `return_reason` | string | yes      | Reason text; missing values become `"Unknown"`|

### `payments` (JSON) — `PAYMENTS_SCHEMA`

| Column           | Type   | Nullable | Description                       |
|------------------|--------|----------|-----------------------------------|
| `payment_id`     | string | no       | Unique payment identifier         |
| `order_id`       | string | no       | The order paid for (join key)     |
| `payment_amount` | double | yes      | Amount paid for the order         |

The schemas are declared as `StructType` objects at the top of the `PySparkJob`
class:

```22:47:src/pyspark_job.py
    ORDERS_SCHEMA = StructType(
        [
            StructField("order_id", StringType(), False),
            StructField("customer_id", IntegerType(), False),
            StructField("category", StringType(), False),
            StructField("order_date", DateType(), True),
            StructField("region", StringType(), True),
        ]
    )
```

---

## The scoring logic explained

The heart of the project is how it turns raw metrics into a risk level. Three derived
numbers matter.

### 1. `return_rate`

For each `(customer_id, category)` combination:

```text
return_rate = total_returns / total_orders     (0.0 when total_orders == 0)
```

A `return_rate` of `1.0` means the customer returned as many items as they ordered in
that category.

### 2. `abuse_score`

```text
abuse_score = max( (return_rate - category_avg_return_rate) * total_refund_amount , 0 )
```

Why this formula?

- `return_rate - category_avg_return_rate` measures **how much more this customer
  returns than the average customer in the same category**. Comparing within a
  category is important because some categories (e.g. clothing) naturally have higher
  return rates than others (e.g. books).
- Multiplying by `total_refund_amount` weights the score by **money at risk** — a
  customer returning $5,000 is more important than one returning $5.
- `max(..., 0)` clamps the score to zero for customers who return *less* than the
  category average, so they never look risky.

### 3. `risk_level`

```text
HIGH    if return_rate > 0.50 AND abuse_score > 0
MEDIUM  if return_rate > 0.30 AND abuse_score > 0
LOW     otherwise
```

A customer must both return a large fraction of their orders **and** have a positive
abuse score (i.e. be above their category average) to be flagged.

### Supporting fields

- **`rank_in_region`** — a dense rank of customers within each region, ordered by
  `return_rate`, then `total_refund_amount`, then `customer_id`. Useful for "who are
  the worst offenders in the West region?" type questions.
- **`region`** — a customer can order to multiple regions over time, so the pipeline
  picks each customer's **most recent** region using a window function rather than
  arbitrarily dropping duplicates.

---

## A full worked example

Using the exact rows produced by `scripts/generate_sample_data.py`:

**orders**

| order_id | customer_id | category    | order_date | region |
|----------|-------------|-------------|------------|--------|
| o1       | 1           | Electronics | 2026-01-01 | West   |
| o2       | 1           | Electronics | 2026-01-02 | West   |
| o3       | 2           | Electronics | 2026-01-03 | East   |
| o4       | 2           | Books       | 2026-01-04 | East   |
| o5       | 3           | Books       | 2026-01-05 | South  |

**returns**

| return_id | order_id | refund_amount | return_reason |
|-----------|----------|---------------|---------------|
| r1        | o1       | 100.0         | Damaged       |
| r2        | o2       | 80.0          | (null → Unknown) |
| r3        | o4       | 15.0          | Wrong item    |

**payments**

| payment_id | order_id | payment_amount |
|------------|----------|----------------|
| p1         | o1       | 120.0          |
| p2         | o2       | 100.0          |
| p3         | o3       | 140.0          |
| p4         | o4       | 20.0           |
| p5         | o5       | 25.0           |

### Step 2 output — per `(customer, category)` metrics

| customer_id | category    | total_orders | total_returns | total_refund_amount | total_paid | return_rate |
|-------------|-------------|--------------|---------------|---------------------|------------|-------------|
| 1           | Electronics | 2            | 2             | 180.0               | 220.0      | 1.00        |
| 2           | Electronics | 1            | 0             | 0.0                 | 140.0      | 0.00        |
| 2           | Books       | 1            | 1             | 15.0                | 20.0       | 1.00        |
| 3           | Books       | 1            | 0             | 0.0                 | 25.0       | 0.00        |

### Step 3 — category averages and scores

Category average return rates:

- `Electronics` → avg(1.00, 0.00) = **0.50**
- `Books` → avg(1.00, 0.00) = **0.50**

Now compute `abuse_score = max((return_rate - category_avg) * total_refund_amount, 0)`:

| customer | category    | return_rate | category_avg | total_refund | abuse_score                   | risk_level |
|----------|-------------|-------------|--------------|--------------|-------------------------------|------------|
| 1        | Electronics | 1.00        | 0.50         | 180.0        | (1.00−0.50)·180 = **90.0**    | **HIGH**   |
| 2        | Books       | 1.00        | 0.50         | 15.0         | (1.00−0.50)·15  = **7.5**     | **HIGH**   |
| 2        | Electronics | 0.00        | 0.50         | 0.0          | max(−…,0)      = 0.0          | LOW        |
| 3        | Books       | 0.00        | 0.50         | 0.0          | max(−…,0)      = 0.0          | LOW        |

Customers 1 and 2 both have `return_rate > 0.50` and `abuse_score > 0`, so they are
`HIGH`.

### Step 4 — top risky customers (sorted by abuse_score desc)

| customer_id | category    | region | abuse_score | risk_level |
|-------------|-------------|--------|-------------|------------|
| 1           | Electronics | West   | 90.0        | HIGH       |
| 2           | Books       | East   | 7.5         | HIGH       |

That is exactly what the pipeline writes to `output/top_risky_customers`.

---

## File-by-file walkthrough

### `src/pyspark_job.py` — the business logic

Defines the `PySparkJob` class with the schemas above and four methods.

**`load_and_clean_data(spark, orders_path, returns_path, payments_path)`**
Reads all three sources and returns cleaned DataFrames. Orders are read as Parquet
(no explicit schema needed); returns and payments use the declared schemas. Each
dataset is de-duplicated on its natural key, required columns are validated, types are
normalized, and rows with null keys/amounts are dropped. Missing `return_reason`
values are filled with `"Unknown"`.

```77:88:src/pyspark_job.py
        returns_df = (
            spark.read.schema(self.RETURNS_SCHEMA)
            .json(returns_path)
            .dropDuplicates(["return_id"])
            .fillna({"return_reason": "Unknown"})
        )
```

**`compute_customer_return_metrics(orders_df, returns_df, payments_df)`**
Pre-aggregates returns and payments **by `order_id` before joining** so that an order
with multiple returns/payments doesn't multiply amounts through a many-to-many join.
It then joins onto orders and aggregates per `(customer_id, category)` to produce
`total_orders`, `total_returns`, `total_refund_amount`, `total_paid`, and
`return_rate`.

```130:143:src/pyspark_job.py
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
```

Note the join types: returns are a **left** join (an order may have zero returns) and
payments are an **inner** join (an order without a payment is dropped).

**`flag_return_abuse(customer_metrics_df, orders_df)`**
Computes the per-category average return rate, resolves each customer's latest region
with a window function, then adds `rank_in_region`, `abuse_score`, and `risk_level`.

```202:225:src/pyspark_job.py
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
```

**`get_top_risky_customers(abuse_df, n)`**
Keeps only `HIGH`/`MEDIUM` rows, sorts deterministically by `abuse_score`,
`return_rate`, then `customer_id`, limits to `n`, and selects the final output
columns. Raises `ValueError` if `n <= 0`.

### `src/app.py` — the command-line entry point

Wires everything together:

- `parse_args()` — defines all CLI flags (paths, `--top-n`, `--output-format`,
  `--write-mode`).
- `create_spark_session()` — builds a `SparkSession` with adaptive query execution
  enabled and the session timezone pinned to UTC for reproducibility.
- `write_output()` — writes the result as Parquet, JSON, or CSV depending on
  `--output-format`.
- `main()` — sets up logging, runs the four steps in order, writes output, and
  returns an exit code (`0` on success, `1` on failure). It always stops the Spark
  session in a `finally` block.

```59:85:src/app.py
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
```

### `scripts/generate_sample_data.py`

A standalone script that spins up a local Spark session and writes the small demo
datasets (shown in the worked example) into `data/orders` (Parquet),
`data/returns` (JSON), and `data/payments` (JSON). Use it to run the pipeline
end-to-end without any real data.

### `tests/conftest.py`

Provides a session-scoped `spark` pytest fixture — a local `SparkSession` with the UI
disabled and only 2 shuffle partitions so tests start fast.

### `tests/test_pyspark_job.py`

Two focused unit tests:

- `test_customer_metrics_avoid_many_to_many_duplication` — proves the pre-aggregation
  prevents amount inflation when one order has multiple returns and multiple payments
  exist. It asserts `total_refund_amount == 15.0` and `total_paid == 150.0` rather
  than inflated values.
- `test_get_top_risky_customers_validates_n` — proves `get_top_risky_customers`
  raises `ValueError` when `n = 0`.

### `pyproject.toml`

Project metadata plus pytest configuration. `pythonpath = ["."]` lets tests import
`src.pyspark_job`, and `testpaths = ["tests"]` tells pytest where to look.

### `requirements.txt`

Pins `pyspark==3.5.1` and `pytest==8.3.5`.

### `Dockerfile`

Builds on the official `apache/spark-py:v3.5.1` image, installs the Python
dependencies, copies `src/`, and sets `spark-submit src/app.py` as the entry point so
you can pass pipeline arguments directly to the container.

### `.gitlab-ci.yml`

A two-stage pipeline: a `test` stage that installs dependencies and runs `pytest`,
and a `build` stage (only on `main`) that builds the Docker image and pushes it to the
GitLab container registry.

### `.gitignore`

Ignores virtual environments, caches, logs, generated `data/*` folders, and the
`output/` directory.

---

## Local setup

Java 8/11/17 must be installed and `JAVA_HOME` configured (PySpark runs on the JVM).

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux
source .venv/bin/activate

pip install -r requirements.txt
```

---

## Generate sample input data

```bash
python scripts/generate_sample_data.py
```

This creates:

```text
data/orders      # Parquet
data/returns     # JSON
data/payments    # JSON
```

---

## Run the pipeline

From the project root:

```bash
spark-submit src/app.py \
  --orders-path data/orders \
  --returns-path data/returns \
  --payments-path data/payments \
  --output-path output/top_risky_customers \
  --top-n 10 \
  --output-format parquet \
  --write-mode overwrite
```

Windows PowerShell example:

```powershell
spark-submit src/app.py `
  --orders-path data/orders `
  --returns-path data/returns `
  --payments-path data/payments `
  --output-path output/top_risky_customers `
  --top-n 10
```

---

## Command-line arguments

| Argument           | Required | Default     | Choices                                   | Description                              |
|--------------------|----------|-------------|-------------------------------------------|------------------------------------------|
| `--orders-path`    | yes      | —           | —                                         | Path to the orders Parquet directory     |
| `--returns-path`   | yes      | —           | —                                         | Path to the returns JSON directory       |
| `--payments-path`  | yes      | —           | —                                         | Path to the payments JSON directory      |
| `--output-path`    | yes      | —           | —                                         | Where to write the results               |
| `--top-n`          | no       | `10`        | any positive int                          | How many risky customers to output       |
| `--output-format`  | no       | `parquet`   | `parquet`, `json`, `csv`                  | Output file format                       |
| `--write-mode`     | no       | `overwrite` | `overwrite`, `append`, `error`, `ignore`  | Spark write mode                         |

---

## Understanding the output

The output contains one row per risky `(customer, category)` combination with these
columns:

| Column                     | Meaning                                                        |
|----------------------------|---------------------------------------------------------------|
| `customer_id`              | Customer identifier                                           |
| `category`                 | Product category                                             |
| `region`                   | Customer's most recent region                                |
| `total_orders`             | Distinct orders in this category                            |
| `total_returns`            | Total returns in this category                              |
| `total_refund_amount`      | Total refunded                                              |
| `total_paid`               | Total paid                                                  |
| `return_rate`              | `total_returns / total_orders`                             |
| `category_avg_return_rate` | Average return rate across all customers in the category    |
| `abuse_score`              | Money-weighted excess return rate (see scoring logic)      |
| `risk_level`               | `HIGH`, `MEDIUM`, or `LOW`                                  |
| `rank_in_region`           | Dense rank of this customer within their region            |

To inspect a Parquet output quickly with pandas:

```python
import pandas as pd
df = pd.read_parquet("output/top_risky_customers")
print(df.sort_values("abuse_score", ascending=False))
```

---

## Run the tests

```bash
pytest -q
```

---

## Docker

Build the image:

```bash
docker build -t return-abuse:latest .
```

Run the job (mount local data/output into the container):

```bash
docker run --rm \
  -v "$(pwd)/data:/opt/app/data" \
  -v "$(pwd)/output:/opt/app/output" \
  return-abuse:latest \
  --orders-path /opt/app/data/orders \
  --returns-path /opt/app/data/returns \
  --payments-path /opt/app/data/payments \
  --output-path /opt/app/output/top_risky_customers \
  --top-n 10
```

Because the entry point is already `spark-submit src/app.py`, everything after the
image name is passed straight to the pipeline as CLI arguments.

---

## CI/CD pipeline

`.gitlab-ci.yml` defines two stages:

1. **`unit_tests`** — runs on every pipeline: installs `requirements.txt` and runs
   `pytest -q` on a `python:3.11` image.
2. **`build_image`** — runs only on the `main` branch: logs in to the GitLab
   container registry, builds the Docker image tagged with the commit SHA, and pushes
   it.

---

## Important design choices

- Uses explicit JSON schemas instead of `inferSchema=True` to avoid costly inference
  and type drift across files and environments.
- Validates required columns and fails with readable, actionable errors.
- Pre-aggregates returns and payments by `order_id` **before** joining to avoid
  many-to-many duplication of refund and payment amounts.
- Uses a window to select each customer's **latest** region rather than dropping
  duplicates arbitrarily.
- Uses deterministic sorting for the regional rank and the top-N output so results are
  reproducible.
- Compares each customer to the **average of their own category**, so naturally
  high-return categories don't produce false positives.
- Weights the abuse score by refund amount so large-dollar abuse ranks higher.
- Includes unit tests, Docker packaging, and a GitLab CI pipeline.

---

## Git commands for a new repository

Create an empty repository in GitHub/GitLab first. Then run:

```bash
git init
git add .
git commit -m "Initial PySpark return abuse detection pipeline"
git branch -M main
git remote add origin https://github.com/<your-username>/<repository-name>.git
git push -u origin main
```

- `origin` is the conventional name for the remote repository.
- Replace the URL with the exact HTTPS or SSH URL shown by GitHub/GitLab.

---

## Production deployment pattern

The same code can be packaged as a Docker image and submitted to Spark on Kubernetes,
EMR, Databricks, or another managed Spark runtime. Airflow can orchestrate the job
(triggering the `spark-submit` on a schedule), but Airflow itself does not need to run
the Spark transformations inside its scheduler or webserver process — it should
delegate the heavy compute to the Spark cluster.

---

## Troubleshooting

| Symptom                                             | Likely cause / fix                                                                 |
|-----------------------------------------------------|-----------------------------------------------------------------------------------|
| `JAVA_HOME is not set` / `Java gateway` errors      | Install a supported JDK (8/11/17) and set `JAVA_HOME`.                             |
| `<dataset> missing columns: [...]`                  | Input data doesn't match the expected schema; check the column names and types.   |
| Refund/payment totals look doubled                  | You bypassed the pre-aggregation; use `compute_customer_return_metrics` as written.|
| Output directory already exists error               | Use `--write-mode overwrite` (default) or point `--output-path` somewhere new.    |
| `ValueError: n must be greater than 0`              | Pass a positive `--top-n`.                                                         |
| No output rows                                      | No customers reached `MEDIUM`/`HIGH`; the data may have low or below-average return rates. |
