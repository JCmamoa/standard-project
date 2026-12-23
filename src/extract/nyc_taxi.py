from __future__ import annotations

import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

import requests
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from src.config import Settings, ensure_directories, get_settings
from src.utils.logging import get_logger

logger = get_logger(__name__)


class ExtractionError(RuntimeError):
    """Raised when a source file cannot be extracted."""


@dataclass(frozen=True)
class ExtractResult:
    source: str
    destination: Path
    size_bytes: int
    mode: str


def build_source_url(settings: Settings, year: str, month: str) -> str:
    file_name = f"{settings.dataset}_{year}-{month}.parquet"
    return f"{settings.nyc_tlc_base_url}/{file_name}"


def iter_source_periods(settings: Settings) -> Iterable[tuple[str, str]]:
    for year in settings.years:
        for month in settings.months:
            yield year, month


@retry(
    retry=retry_if_exception_type((requests.RequestException, ExtractionError)),
    wait=wait_exponential(multiplier=1, min=1, max=20),
    stop=stop_after_attempt(5),
    reraise=True,
)
def _download_file(url: str, destination: Path, timeout: int) -> int:
    logger.info("Downloading %s", url)
    with requests.get(url, stream=True, timeout=timeout) as response:
        if response.status_code == 429:
            raise ExtractionError(f"Rate limited (429) for {url}")
        if response.status_code >= 500:
            raise ExtractionError(f"Server error {response.status_code} for {url}")
        response.raise_for_status()

        destination.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = destination.with_suffix(destination.suffix + ".tmp")
        bytes_written = 0
        with tmp_path.open("wb") as handle:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if not chunk:
                    continue
                handle.write(chunk)
                bytes_written += len(chunk)
        tmp_path.replace(destination)

    if bytes_written == 0:
        raise ExtractionError(f"Downloaded empty file from {url}")
    return bytes_written


def extract_sample(settings: Settings) -> list[ExtractResult]:
    """Use the bundled local sample files (offline, deterministic)."""
    ensure_directories(settings)
    results: list[ExtractResult] = []
    sample_files = sorted(settings.sample_dir.glob("*.parquet"))
    if not sample_files:
        raise ExtractionError(
            f"No sample parquet files found in {settings.sample_dir}. "
            "Run the data generator script or use --mode remote."
        )

    for src in sample_files:
        dest = settings.raw_download_dir / src.name
        shutil.copy2(src, dest)
        size = dest.stat().st_size
        logger.info("Copied sample %s -> %s (%s bytes)", src.name, dest, size)
        results.append(ExtractResult(source=str(src), destination=dest, size_bytes=size, mode="sample"))

    return results


def extract_remote(settings: Settings) -> list[ExtractResult]:
    """Download real NYC TLC parquet files with retries and polite pacing."""
    ensure_directories(settings)
    results: list[ExtractResult] = []

    for idx, (year, month) in enumerate(iter_source_periods(settings)):
        url = build_source_url(settings, year, month)
        dest = settings.raw_download_dir / f"{settings.dataset}_{year}-{month}.parquet"
        size = _download_file(url, dest, timeout=settings.http_timeout_seconds)
        logger.info("Saved %s (%s bytes)", dest, size)
        results.append(ExtractResult(source=url, destination=dest, size_bytes=size, mode="remote"))

        # simple rate-limit/politeness pause between files
        if idx < (len(settings.years) * len(settings.months) - 1):
            time.sleep(settings.http_rate_limit_seconds)

    return results


def extract(settings: Settings | None = None) -> list[ExtractResult]:
    settings = settings or get_settings()
    if settings.mode == "remote":
        logger.info("Extraction mode: REMOTE (NYC TLC public dataset)")
        return extract_remote(settings)

    logger.info("Extraction mode: SAMPLE (bundled offline dataset)")
    return extract_sample(settings)


def main() -> None:
    settings = get_settings()
    results = extract(settings)
    logger.info("Extraction complete. %s file(s) ready in %s", len(results), settings.raw_download_dir)
    for r in results:
        logger.info(" - %s (%s bytes, %s)", r.destination.name, r.size_bytes, r.mode)


if __name__ == "__main__":
    main()
