# Retail Sales Lakehouse Pipeline

A small, runnable batch lakehouse for retail sales using Python, PySpark, Delta Lake, AWS S3, and Databricks SQL. It follows a medallion layout:

- **Bronze**: append-only source CSV with ingestion timestamps.
- **Silver**: parsed, validated, normalized, and deduplicated transactions.
- **Gold**: daily sales KPIs grouped by date, store, and product.

## Project layout

```text
src/retail_lakehouse/pipeline.py  ETL transformations and command-line entry point
data/sample_sales.csv            Local sample input
sql/databricks_sql.sql           Databricks SQL table registration and example analytics
 tests/test_transformations.py    Transformation tests
```

## Local setup

Use Python 3.10+ and Java 8 or 11 for Spark 3.5. Create and activate a virtual environment, then install the project and development dependencies:

```text
python -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
```

Run the sample through all three layers:

```text
retail-lakehouse --input-path data/sample_sales.csv --base-path data/lakehouse
```

Or invoke it as a module with `python -m retail_lakehouse.pipeline` after installation. The local run writes Delta files beneath `data/lakehouse/`.

## AWS S3 / Databricks

1. Put the CSV in an S3 location and set `RETAIL_SALES_INPUT` to its URI.
2. Set `RETAIL_LAKEHOUSE_BASE_PATH` to an S3 URI such as `s3://<bucket>/retail_lakehouse`.
3. Run as a Databricks job using a cluster or Unity Catalog external location authorized for that bucket. Prefer an instance profile or Unity Catalog storage credential; do not put AWS keys in code, CLI arguments, or committed config files.
4. Install this package (or upload the source) on the job cluster, then run `retail-lakehouse`. Databricks supplies Spark and Delta; the local Delta package bootstrap is skipped on Databricks Runtime.
5. Update the S3 location in `sql/databricks_sql.sql`, run its `CREATE SCHEMA` / `CREATE TABLE` statements in Databricks SQL, then use the sample KPI queries.

For AWS-managed Spark outside Databricks, ensure the runtime has compatible Hadoop AWS/S3A libraries and IAM permissions for the input and output prefixes. Databricks-specific access control is preferred for a Databricks deployment.

## Data contract

The input CSV must have these headers: `transaction_id`, `transaction_ts`, `customer_id`, `product_id`, `quantity`, `unit_price`, `store_id`, and `payment_method`. Timestamps are parsed using Spark's default timestamp format (`yyyy-MM-dd HH:mm:ss`). Invalid dates, missing required identifiers, non-positive quantities, and negative prices are excluded from silver. The latest valid row for each transaction ID is retained.

Gold columns are `sale_date`, `store_id`, `product_id`, `total_units`, `gross_sales`, and `transaction_count`. This starter recomputes silver and gold from the accumulated bronze layer on each run; partitioning, incremental checkpoints, schema evolution policy, and a quarantine table are sensible production follow-ups.

## Tests

```text
pytest
```

Tests use a local Spark session with Delta enabled; Java and the declared Python dependencies must be available.
