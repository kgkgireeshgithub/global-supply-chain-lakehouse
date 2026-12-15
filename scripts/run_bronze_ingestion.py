
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.bronze_ingestion import run_bronze_ingestion


if __name__ == "__main__":
    run_bronze_ingestion()
