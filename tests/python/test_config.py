from src.config import get_settings
from src.extract.nyc_taxi import build_source_url, iter_source_periods


def test_build_source_url():
    settings = get_settings()
    url = build_source_url(settings, "2024", "01")
    assert url.endswith("/yellow_tripdata_2024-01.parquet")
    assert url.startswith("https://")


def test_iter_source_periods():
    settings = get_settings()
    periods = list(iter_source_periods(settings))
    assert len(periods) == len(settings.years) * len(settings.months)
    assert all(len(y) == 4 for y, _ in periods)
    assert all(len(m) == 2 for _, m in periods)
