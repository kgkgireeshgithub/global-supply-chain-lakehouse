from pathlib import Path
import sys
import logging

PROJECT_ROOT = Path(__file__).resolve().parents[1]

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.bronze_ingestion import create_spark_session
from src.transformations.gold_date_dimension import build_date_dimension


# ---------------------------------------------------------
# Configuration
# ---------------------------------------------------------

START_DATE = "2025-01-01"
END_DATE = "2026-12-31"

TARGET_PATH = PROJECT_ROOT / "data" / "gold" / "dim_date"


# ---------------------------------------------------------
# Logging
# ---------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------
# Main Pipeline
# ---------------------------------------------------------

def main():

    spark = None

    try:
        logger.info("Starting Gold Date Dimension pipeline")

        # Safety check: Never overwrite an existing target.
        if TARGET_PATH.exists():
            raise FileExistsError(
                f"Target already exists: {TARGET_PATH}. "
                "Refusing to overwrite existing Gold data."
            )

        spark = create_spark_session()
        spark.sparkContext.setLogLevel("WARN")

        logger.info(
            "Generating calendar dates from %s to %s",
            START_DATE,
            END_DATE,
        )

        date_df = build_date_dimension(
            spark=spark,
            start_date=START_DATE,
            end_date=END_DATE,
        )

        record_count = date_df.count()

        logger.info("Generated records: %s", record_count)

        expected_count = 730

        if record_count != expected_count:
            raise ValueError(
                f"Expected {expected_count} records, "
                f"but generated {record_count}"
            )

        # Initial Delta table creation.
        (
            date_df.write
            .format("delta")
            .mode("errorifexists")
            .save(str(TARGET_PATH))
        )

        logger.info("Gold Date Dimension created successfully")
        logger.info("Target: %s", TARGET_PATH)
        logger.info("Total records: %s", record_count)

    except Exception:
        logger.exception("Gold Date Dimension pipeline failed")
        raise

    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    main()