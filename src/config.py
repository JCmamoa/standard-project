from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()


def _split_csv(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


@dataclass(frozen=True)
class Settings:
    project_root: Path
    lakehouse_root: Path
    warehouse_path: Path
    mode: str
    nyc_tlc_base_url: str
    dataset: str
    years: list[str]
    months: list[str]
    http_timeout_seconds: int
    http_max_retries: int
    http_backoff_seconds: float
    http_rate_limit_seconds: float

    @property
    def bronze_dir(self) -> Path:
        return self.lakehouse_root / "bronze" / "nyc_taxi"

    @property
    def silver_dir(self) -> Path:
        return self.lakehouse_root / "silver" / "nyc_taxi"

    @property
    def gold_dir(self) -> Path:
        return self.lakehouse_root / "gold"

    @property
    def raw_download_dir(self) -> Path:
        return self.lakehouse_root / "raw" / "nyc_taxi"

    @property
    def sample_dir(self) -> Path:
        return self.project_root / "data" / "sample"

    @property
    def quarantine_dir(self) -> Path:
        return self.lakehouse_root / "quarantine" / "nyc_taxi"


def get_settings() -> Settings:
    project_root = Path(__file__).resolve().parents[1]
    lakehouse_root = Path(os.getenv("LAKEHOUSE_ROOT", "./data/lake"))
    if not lakehouse_root.is_absolute():
        lakehouse_root = (project_root / lakehouse_root).resolve()

    warehouse_path = Path(os.getenv("WAREHOUSE_PATH", "./data/warehouse/nyc_taxi.duckdb"))
    if not warehouse_path.is_absolute():
        warehouse_path = (project_root / warehouse_path).resolve()

    return Settings(
        project_root=project_root,
        lakehouse_root=lakehouse_root,
        warehouse_path=warehouse_path,
        mode=os.getenv("PIPELINE_MODE", "sample").lower(),
        nyc_tlc_base_url=os.getenv(
            "NYC_TLC_BASE_URL", "https://d37ci6vzurychx.cloudfront.net/trip-data"
        ).rstrip("/"),
        dataset=os.getenv("NYC_TAXI_DATASET", "yellow_tripdata"),
        years=_split_csv(os.getenv("NYC_TAXI_YEARS", "2024")),
        months=_split_csv(os.getenv("NYC_TAXI_MONTHS", "01,02,03")),
        http_timeout_seconds=int(os.getenv("HTTP_TIMEOUT_SECONDS", "60")),
        http_max_retries=int(os.getenv("HTTP_MAX_RETRIES", "5")),
        http_backoff_seconds=float(os.getenv("HTTP_BACKOFF_SECONDS", "1.5")),
        http_rate_limit_seconds=float(os.getenv("HTTP_RATE_LIMIT_SECONDS", "0.5")),
    )


def ensure_directories(settings: Settings) -> None:
    for path in [
        settings.bronze_dir,
        settings.silver_dir,
        settings.gold_dir,
        settings.raw_download_dir,
        settings.quarantine_dir,
        settings.warehouse_path.parent,
    ]:
        path.mkdir(parents=True, exist_ok=True)
