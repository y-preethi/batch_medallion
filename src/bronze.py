"""
bronze.py
---------
Bronze Layer: Raw ingestion.
Reads source CSV and writes it to the Bronze zone as Parquet with no transformation.
Preserves raw data for auditability and reprocessing.
"""

import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

BRONZE_PATH = "output/bronze"


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Medallion_Bronze")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def ingest_raw(spark: SparkSession, source_path: str) -> DataFrame:
    """Read raw CSV source data — no transformation applied."""
    logger.info(f"Bronze: reading raw data from {source_path}")
    df = spark.read.csv(source_path, header=True, inferSchema=True)
    logger.info(f"Bronze: loaded {df.count():,} raw rows.")
    return df


def add_bronze_metadata(df: DataFrame, source_path: str) -> DataFrame:
    """Add ingestion metadata columns for traceability."""
    return (
        df
        .withColumn("_ingested_at",  F.lit(datetime.utcnow().isoformat()))
        .withColumn("_source_file",  F.lit(source_path))
        .withColumn("_layer",        F.lit("bronze"))
    )


def write_bronze(df: DataFrame, path: str = BRONZE_PATH) -> None:
    """Write raw data to Bronze zone as Parquet (no partitioning — preserve as-is)."""
    df.write.mode("overwrite").parquet(path)
    logger.info(f"Bronze: wrote {df.count():,} rows to {path}")


def run_bronze(source_path: str = "data/sample/sales_data.csv") -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = ingest_raw(spark, source_path)
    df = add_bronze_metadata(df, source_path)
    write_bronze(df)

    logger.info("Bronze layer complete.")
    spark.stop()


if __name__ == "__main__":
    run_bronze()
