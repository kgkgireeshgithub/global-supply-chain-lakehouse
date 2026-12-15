
import argparse
import sys
from pathlib import Path

# Add project root to Python import path.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.orchestration.silver_pipeline_runner import (
    run_silver_pipeline
)


def main():

    parser = argparse.ArgumentParser(
        description="Run dependency-aware Silver pipeline"
    )

    parser.add_argument(
        "--batch-id",
        required=True,
        help="Bronze batch ID to process"
    )

    args = parser.parse_args()

    result = run_silver_pipeline(args.batch_id)

    if result["status"] == "FAILED":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
