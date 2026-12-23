from __future__ import annotations

import argparse
import time

from src.config import ensure_directories, get_settings
from src.extract.nyc_taxi import extract
from src.load.bronze import load_bronze
from src.load.silver import load_silver
from src.utils.logging import get_logger

logger = get_logger(__name__)


def run(mode: str | None = None) -> None:
    settings = get_settings()
    if mode:
        # override mode for this run only
        object.__setattr__(settings, "mode", mode.lower())

    ensure_directories(settings)
    start = time.time()
    logger.info("=== Modern Lakehouse Pipeline START (mode=%s) ===", settings.mode)
    logger.info("Lakehouse root: %s", settings.lakehouse_root)
    logger.info("Warehouse: %s", settings.warehouse_path)

    extracted = extract(settings)
    logger.info("Extracted %s source file(s)", len(extracted))

    bronze_files = load_bronze(settings)
    logger.info("Bronze layer: %s file(s)", len(bronze_files))

    silver_files = load_silver(settings)
    logger.info("Silver layer: %s file(s)", len(silver_files))

    elapsed = time.time() - start
    logger.info("=== Pipeline COMPLETE in %.2fs ===", elapsed)
    logger.info("Next step: run dbt to build the Gold layer (see README).")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the NYC Taxi lakehouse pipeline (EL + Bronze/Silver).")
    parser.add_argument(
        "--mode",
        choices=["sample", "remote"],
        default=None,
        help="Override PIPELINE_MODE for this run (sample=offline bundled data, remote=download real NYC TLC).",
    )
    args = parser.parse_args()
    run(mode=args.mode)


if __name__ == "__main__":
    main()
