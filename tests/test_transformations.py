from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from retail_lakehouse.pipeline import build_gold, build_silver

TEST_SCHEMA = StructType([
    StructField("transaction_id", StringType(), True),
    StructField("transaction_ts", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DecimalType(12, 2), True),
    StructField("store_id", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("ingested_at", TimestampType(), True),
])


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    from retail_lakehouse.pipeline import create_spark

    session = create_spark("retail-lakehouse-tests", master="local[2]")
    yield session
    session.stop()


def test_silver_filters_invalid_rows_and_deduplicates(spark: SparkSession) -> None:
    rows = [
        ("T1", "2026-01-03 10:00:00", "C1", "P1", 2, Decimal("10.00"), "S1", "CARD", None),
        ("T1", "2026-01-03 10:00:00", "C1", "P1", 2, Decimal("10.00"), "S1", "CARD", None),
        ("T2", "not-a-date", "C2", "P2", 1, Decimal("5.00"), "S1", "cash", None),
        ("T3", "2026-01-03 12:00:00", "C3", "P3", 0, Decimal("5.00"), "S1", "cash", None),
    ]
    columns = [
        "transaction_id", "transaction_ts", "customer_id", "product_id", "quantity",
        "unit_price", "store_id", "payment_method", "ingested_at",
    ]

    result = build_silver(spark.createDataFrame(rows, TEST_SCHEMA))

    assert result.count() == 1
    assert result.first()["transaction_id"] == "T1"
    assert result.first()["payment_method"] == "card"


def test_gold_aggregates_daily_store_product_sales(spark: SparkSession) -> None:
    rows = [
        ("T1", "2026-01-03 10:00:00", "C1", "P1", 2, Decimal("10.00"), "S1", "card", None),
        ("T2", "2026-01-03 11:00:00", "C2", "P1", 1, Decimal("10.00"), "S1", "cash", None),
    ]
    columns = [
        "transaction_id", "transaction_ts", "customer_id", "product_id", "quantity",
        "unit_price", "store_id", "payment_method", "ingested_at",
    ]

    result = build_gold(build_silver(spark.createDataFrame(rows, TEST_SCHEMA))).first()

    assert result["total_units"] == 3
    assert result["gross_sales"] == Decimal("30.00")
    assert result["transaction_count"] == 2
