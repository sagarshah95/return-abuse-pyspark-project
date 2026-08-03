# Return Abuse Detection — PySpark

A production-style PySpark project that loads orders, returns, and payments; validates and cleans the data; computes customer return metrics; assigns abuse risk; and writes the top risky customers.

## Project structure

```text
return_abuse_project/
├── src/
│   ├── app.py
│   └── pyspark_job.py
├── tests/
│   ├── conftest.py
│   └── test_pyspark_job.py
├── scripts/
│   └── generate_sample_data.py
├── data/
├── Dockerfile
├── .gitlab-ci.yml
├── .gitignore
├── pyproject.toml
├── requirements.txt
└── README.md
```

## Important design choices

- Uses explicit JSON schemas instead of `inferSchema=True`.
- Validates required columns and fails with readable errors.
- Pre-aggregates returns and payments by `order_id` before joining to avoid many-to-many duplication.
- Uses a window to select each customer's latest region.
- Uses deterministic sorting for regional rank and top-N output.
- Includes unit tests, Docker packaging, and a GitLab CI pipeline.

## Local setup

Java 8/11/17 must be installed and `JAVA_HOME` configured.

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# macOS/Linux
source .venv/bin/activate

pip install -r requirements.txt
```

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

## Run tests

```bash
pytest -q
```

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

## Production deployment pattern

The same code can be packaged as a Docker image and submitted to Spark on Kubernetes, EMR, Databricks, or another managed Spark runtime. Airflow can orchestrate the job, but Airflow itself does not need to run the Spark transformations inside its scheduler or webserver process.
