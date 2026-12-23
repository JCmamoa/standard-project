"""
Prefect orchestration for the Modern Lakehouse Pipeline.

This flow runs: extract -> bronze -> silver -> dbt seed/run/test.
Run:
  .venv/bin/python -m src.orchestration.prefect_flow --mode sample
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from prefect import flow, get_run_logger, task

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = PROJECT_ROOT / "dbt_project"


@task(name="extract", retries=2, retry_delay_seconds=10)
def extract_task(mode: str) -> int:
    from src.config import get_settings
    from src.extract.nyc_taxi import extract

    settings = get_settings()
    object.__setattr__(settings, "mode", mode)
    results = extract(settings)
    return len(results)


@task(name="load_bronze")
def bronze_task() -> int:
    from src.load.bronze import load_bronze

    return len(load_bronze())


@task(name="load_silver")
def silver_task() -> int:
    from src.load.silver import load_silver

    return len(load_silver())


def _run(cmd: list[str]) -> None:
    logger = get_run_logger()
    logger.info("Running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, cwd=str(DBT_DIR), capture_output=True, text=True)
    if proc.stdout:
        logger.info(proc.stdout[-4000:])
    if proc.returncode != 0:
        if proc.stderr:
            logger.error(proc.stderr[-4000:])
        raise RuntimeError(f"Command failed ({proc.returncode}): {' '.join(cmd)}")


@task(name="dbt_seed")
def dbt_seed_task() -> None:
    _run([sys.executable.replace("python", "dbt"), "seed", "--profiles-dir", "."])


@task(name="dbt_run")
def dbt_run_task() -> None:
    _run([sys.executable.replace("python", "dbt"), "run", "--profiles-dir", "."])


@task(name="dbt_test")
def dbt_test_task() -> None:
    _run([sys.executable.replace("python", "dbt"), "test", "--profiles-dir", "."])


@flow(name="modern-lakehouse-pipeline")
def lakehouse_flow(mode: str = "sample") -> dict:
    logger = get_run_logger()
    logger.info("Starting flow (mode=%s)", mode)
    extracted = extract_task(mode)
    bronze = bronze_task()
    silver = silver_task()
    dbt_seed_task()
    dbt_run_task()
    dbt_test_task()
    result = {"extracted": extracted, "bronze_files": bronze, "silver_files": silver}
    logger.info("Flow complete: %s", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["sample", "remote"], default="sample")
    args = parser.parse_args()
    lakehouse_flow(mode=args.mode)


if __name__ == "__main__":
    main()
