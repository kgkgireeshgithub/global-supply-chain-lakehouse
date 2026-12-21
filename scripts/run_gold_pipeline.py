import argparse
import sys
from pathlib import Path

# Add project root to Python import path.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.orchestration.gold_pipeline_runner import (
    run_gold_customer_pipeline,
)


def main():

    parser = argparse.ArgumentParser(
        description="Run Gold customer SCD2 pipeline"
    )

    parser.add_argument(
        "--batch-id",
        required=True,
        help="Logical batch ID to process",
    )

    args = parser.parse_args()

    try:
        result = run_gold_customer_pipeline(args.batch_id)

        if result.get("status") != "SUCCESS":
            raise RuntimeError(
                f"Gold pipeline returned status: {result.get('status')}"
            )

        print("\nGold pipeline execution completed.")
        print(f"Batch ID: {result['batch_id']}")
        print(f"Run ID: {result['run_id']}")
        print(f"Status: {result['status']}")

    except Exception as exc:
        print(
            f"GOLD PIPELINE FAILED: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        raise SystemExit(1)


if __name__ == "__main__":
    main()
