"""
silver.py
---------
Silver Layer: Cleaning, validation, and enrichment.
Reads from Bronze zone, applies transformations, and writes
clean Parquet data partitioned by year/month.
"""

import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType, IntegerType

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

BRONZE_PATH = "output/bronze"
SILVER_PATH = "output/silver"

NULL_THRESHOLD  = 0.05   # 5% max nulls per column before raising
REQUIRED_COLS   = ["sale_id", "sale_date", "product", "category", "region", "quantity", "unit_price"]


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Medallion_Silver")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def read_bronze(spark: SparkSession, path: str = BRONZE_PATH) -> DataFrame:
    logger.info(f"Silver: reading Bronze data from {path}")
    df = spark.read.parquet(path)
    logger.info(f"Silver: loaded {df.count():,} rows from Bronze.")
    return df


def validate_schema(df: DataFrame) -> None:
    """Fail fast if required columns are missing."""
    missing = [c for c in REQUIRED_COLS if c not in df.columns]
    if missing:
        raise ValueError(f"Silver validation failed — missing columns: {missing}")
    logger.info("Silver: schema validation passed.")


def validate_nulls(df: DataFrame) -> None:
    """Warn if any column has high null rates."""
    total = df.count()
    for col in REQUIRED_COLS:
        null_count = df.filter(F.col(col).isNull()).count()
        null_rate  = null_count / total if total > 0 else 0
        if null_rate > NULL_THRESHOLD:
            raise ValueError(f"Silver: column '{col}' has {null_rate:.1%} nulls — exceeds threshold.")
    logger.info("Silver: null validation passed.")


def clean(df: DataFrame) -> DataFrame:
    """
    Apply cleaning transformations:
    - Cast types
    - Standardize strings to lowercase/trimmed
    - Parse sale_date to DateType
    - Drop nulls on key columns
    - Deduplicate on sale_id
    """
    logger.info("Silver: applying cleaning transformations...")

    df = (
        df
        .withColumn("sale_date",  F.to_date(F.col("sale_date"), "yyyy-MM-dd"))
        .withColumn("product",    F.lower(F.trim(F.col("product"))))
        .withColumn("category",   F.lower(F.trim(F.col("category"))))
        .withColumn("region",     F.lower(F.trim(F.col("region"))))
        .withColumn("quantity",   F.col("quantity").cast(IntegerType()))
        .withColumn("unit_price", F.col("unit_price").cast(FloatType()))
        .dropna(subset=["sale_id", "sale_date", "quantity", "unit_price"])
        .dropDuplicates(["sale_id"])
    )

    logger.info(f"Silver: {df.count():,} rows after cleaning.")
    return df


def enrich(df: DataFrame) -> DataFrame:
    """
    Add derived columns:
    - revenue = quantity * unit_price
    - year, month partitioning columns
    - price_tier: budget / mid / premium
    - ingestion metadata
    """
    logger.info("Silver: adding enrichment columns...")

    df = (
        df
        .withColumn("revenue",    F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("year",       F.year(F.col("sale_date")))
        .withColumn("month",      F.month(F.col("sale_date")))
        .withColumn(
            "price_tier",
            F.when(F.col("unit_price") < 50,   F.lit("budget"))
             .when(F.col("unit_price") < 200,  F.lit("mid"))
             .otherwise(F.lit("premium"))
        )
        .withColumn("_layer",        F.lit("silver"))
        .withColumn("_processed_at", F.lit(datetime.utcnow().isoformat()))
    )

    return df


def write_silver(df: DataFrame, path: str = SILVER_PATH) -> None:
    """Write cleaned data partitioned by year/month for efficient querying."""
    df.write.mode("overwrite").partitionBy("year", "month").parquet(path)
    logger.info(f"Silver: wrote data to {path} (partitioned by year/month).")


def run_silver() -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = read_bronze(spark)
    validate_schema(df)
    validate_nulls(df)
    df = clean(df)
    df = enrich(df)
    write_silver(df)

    logger.info("Silver layer complete.")
    spark.stop()


if __name__ == "__main__":
    run_silver()
