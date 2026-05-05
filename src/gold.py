"""
gold.py
-------
Gold Layer: Business-ready aggregations.
Reads from Silver zone and produces analytics-ready summary tables
optimized for Tableau / Power BI dashboards.
"""

import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

SILVER_PATH     = "output/silver"
GOLD_REVENUE    = "output/gold/revenue_by_region"
GOLD_PRODUCT    = "output/gold/product_performance"
GOLD_MONTHLY    = "output/gold/monthly_trends"


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("Medallion_Gold")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def read_silver(spark: SparkSession, path: str = SILVER_PATH) -> DataFrame:
    logger.info(f"Gold: reading Silver data from {path}")
    df = spark.read.parquet(path)
    logger.info(f"Gold: loaded {df.count():,} rows from Silver.")
    return df


def agg_revenue_by_region(df: DataFrame) -> DataFrame:
    """Total revenue, order count, and avg order value per region."""
    return (
        df
        .groupBy("region", "year", "month")
        .agg(
            F.round(F.sum("revenue"),    2).alias("total_revenue"),
            F.count("sale_id").alias("total_orders"),
            F.round(F.avg("revenue"),    2).alias("avg_order_value"),
            F.round(F.sum("quantity"),   0).alias("total_units_sold"),
        )
        .orderBy("year", "month", F.desc("total_revenue"))
    )


def agg_product_performance(df: DataFrame) -> DataFrame:
    """Revenue and volume per product and category."""
    return (
        df
        .groupBy("category", "product", "price_tier")
        .agg(
            F.round(F.sum("revenue"),  2).alias("total_revenue"),
            F.sum("quantity").alias("total_units"),
            F.count("sale_id").alias("order_count"),
            F.round(F.avg("unit_price"), 2).alias("avg_unit_price"),
        )
        .orderBy(F.desc("total_revenue"))
    )


def agg_monthly_trends(df: DataFrame) -> DataFrame:
    """Month-over-month revenue trends for time-series dashboards."""
    return (
        df
        .groupBy("year", "month")
        .agg(
            F.round(F.sum("revenue"),  2).alias("monthly_revenue"),
            F.count("sale_id").alias("monthly_orders"),
            F.round(F.avg("revenue"),  2).alias("avg_order_value"),
            F.countDistinct("product").alias("distinct_products_sold"),
        )
        .orderBy("year", "month")
    )


def write_gold(df: DataFrame, path: str) -> None:
    """Write aggregated Gold table as Parquet."""
    df.write.mode("overwrite").parquet(path)
    logger.info(f"Gold: wrote table to {path}")


def run_gold() -> None:
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    df = read_silver(spark)

    logger.info("Gold: building revenue by region table...")
    write_gold(agg_revenue_by_region(df),   GOLD_REVENUE)

    logger.info("Gold: building product performance table...")
    write_gold(agg_product_performance(df), GOLD_PRODUCT)

    logger.info("Gold: building monthly trends table...")
    write_gold(agg_monthly_trends(df),      GOLD_MONTHLY)

    logger.info("Gold layer complete. 3 analytics tables written.")
    spark.stop()


if __name__ == "__main__":
    run_gold()
