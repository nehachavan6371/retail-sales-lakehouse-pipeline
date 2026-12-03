"""Batch retail sales ETL: raw CSV -> Delta bronze -> silver -> gold."""

from __future__ import annotations

import argparse
import os
from typing import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

SALES_SCHEMA = StructType(
    [
        StructField("transaction_id", StringType(), True),
        StructField("transaction_ts", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(12, 2), True),
        StructField("store_id", StringType(), True),
        StructField("payment_method", StringType(), True),
    ]
)


def create_spark(app_name: str = "retail-sales-lakehouse", master: str | None = None) -> SparkSession:
    """Create a Delta-enabled session locally or use the managed Databricks runtime."""
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    if master:
        builder = builder.master(master)

    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        return builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_sales(spark: SparkSession, input_path: str) -> DataFrame:
    """Read source CSV with an explicit schema to avoid inference drift."""
    return (
        spark.read.option("header", True)
        .option("mode", "PERMISSIVE")
        .schema(SALES_SCHEMA)
        .csv(input_path)
    )


def build_bronze(source: DataFrame) -> DataFrame:
    """Preserve source fields and attach ingestion metadata."""
    return source.withColumn("ingested_at", F.current_timestamp())


def build_silver(bronze: DataFrame) -> DataFrame:
    """Normalize and validate sales records; retain the latest row per transaction."""
    normalized = (
        bronze.withColumn("transaction_id", F.trim("transaction_id"))
        .withColumn("customer_id", F.trim("customer_id"))
        .withColumn("product_id", F.trim("product_id"))
        .withColumn("store_id", F.trim("store_id"))
        .withColumn("payment_method", F.lower(F.trim("payment_method")))
        .withColumn("transaction_ts", F.to_timestamp("transaction_ts"))
    )

    valid = normalized.filter(
        F.col("transaction_id").isNotNull()
        & (F.col("transaction_id") != "")
        & F.col("transaction_ts").isNotNull()
        & F.col("customer_id").isNotNull()
        & F.col("product_id").isNotNull()
        & F.col("store_id").isNotNull()
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("unit_price").isNotNull()
        & (F.col("unit_price") >= 0)
    )

    latest = Window.partitionBy("transaction_id").orderBy(
        F.col("transaction_ts").desc(), F.col("ingested_at").desc()
    )
    return (
        valid.withColumn("row_num", F.row_number().over(latest))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )


def build_gold(silver: DataFrame) -> DataFrame:
    """Aggregate trusted transactions into daily product/store sales KPIs."""
    return (
        silver.withColumn("sale_date", F.to_date("transaction_ts"))
        .groupBy("sale_date", "store_id", "product_id")
        .agg(
            F.sum("quantity").alias("total_units"),
            F.sum(F.col("quantity") * F.col("unit_price")).cast(DecimalType(18, 2)).alias("gross_sales"),
            F.countDistinct("transaction_id").alias("transaction_count"),
        )
    )


def run_pipeline(spark: SparkSession, input_path: str, base_path: str) -> None:
    """Execute all layers; silver and gold are rebuilt to keep reruns deterministic."""
    bronze = build_bronze(read_sales(spark, input_path))
    bronze_path = f"{base_path.rstrip('/')}/bronze/sales"
    silver_path = f"{base_path.rstrip('/')}/silver/sales"
    gold_path = f"{base_path.rstrip('/')}/gold/daily_sales"

    bronze.write.format("delta").mode("append").save(bronze_path)
    silver = build_silver(spark.read.format("delta").load(bronze_path))
    silver.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(silver_path)
    build_gold(silver).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(gold_path)

    print(f"Pipeline complete. Delta tables stored under {base_path}")


def parse_args(args: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input-path",
        default=os.getenv("RETAIL_SALES_INPUT", "data/sample_sales.csv"),
        help="CSV source path (local path or S3 URI).",
    )
    parser.add_argument(
        "--base-path",
        default=os.getenv("RETAIL_LAKEHOUSE_BASE_PATH", "data/lakehouse"),
        help="Root path for Delta layer data (local path or S3 URI).",
    )
    return parser.parse_args(args)


def main(args: Sequence[str] | None = None) -> None:
    options = parse_args(args)
    spark = create_spark()
    try:
        run_pipeline(spark, options.input_path, options.base_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
