"""
pipeline.py
-----------
Runs the full Bronze → Silver → Gold medallion pipeline end-to-end.
"""

import logging
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from bronze import run_bronze
from silver import run_silver
from gold   import run_gold

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def run_pipeline(source_path: str = "data/sample/sales_data.csv") -> None:
    logger.info("=" * 50)
    logger.info("Starting Medallion Pipeline")
    logger.info("=" * 50)

    logger.info("--- BRONZE LAYER ---")
    run_bronze(source_path)

    logger.info("--- SILVER LAYER ---")
    run_silver()

    logger.info("--- GOLD LAYER ---")
    run_gold()

    logger.info("=" * 50)
    logger.info("Medallion Pipeline complete. Bronze → Silver → Gold.")
    logger.info("=" * 50)


if __name__ == "__main__":
    source = sys.argv[1] if len(sys.argv) > 1 else "data/sample/sales_data.csv"
    run_pipeline(source)
