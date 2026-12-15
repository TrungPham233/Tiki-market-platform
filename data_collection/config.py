"""
Configuration module for Tiki Data Collection Pipeline.

Raw data layout (one set of files per crawl day, so every day adds a new snapshot):

    data/raw/product_ids/product_ids_YYYYMMDD.json
    data/raw/products/products_YYYYMMDD.jsonl
    data/raw/reviews/reviews_YYYYMMDD.jsonl

The single files written before the daily layout existed (products_raw.jsonl,
reviews_raw.jsonl) are still read as the oldest day.
"""
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional

# Paths
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
SAMPLE_DATA_DIR = DATA_DIR / "sample"

RAW_DATA_DIR.mkdir(parents=True, exist_ok=True)
SAMPLE_DATA_DIR.mkdir(parents=True, exist_ok=True)

# Default Category: Thiết Bị Nhà Bếp (Kitchen Appliances)
DEFAULT_CATEGORY_ID = int(os.getenv("TIKI_CATEGORY_ID", "1882"))

# API Endpoints
TIKI_LISTING_API = "https://tiki.vn/api/personalish/v1/blocks/listings"
TIKI_PRODUCT_API = "https://tiki.vn/api/v2/products"
TIKI_REVIEW_API = "https://tiki.vn/api/v2/reviews"

# Crawler Behavior
REQUEST_DELAY = float(os.getenv("TIKI_REQUEST_DELAY", "0.3"))  # seconds between requests
MAX_RETRIES = 3
TIMEOUT_SECONDS = 15
PAGE_SIZE = 40
SAFE_MAX_PRODUCTS_PER_QUERY = 1600  # Tiki caps pagination around 2000 items
# Stop the crawl after this many HTTP 403 answers in a row (see http_client.py)
MAX_CONSECUTIVE_BLOCKS = 5

# The crawler identifies itself as a script. It does not imitate a browser:
# requests that carried a fake Chrome fingerprint were answered with HTTP 403.
DEFAULT_HEADERS = {
    "User-Agent": os.getenv("TIKI_USER_AGENT", "market-data-crawler/1.0 (educational project)"),
    "Accept": "application/json",
}

# ---------------------------------------------------------------------------
# Daily raw files
# ---------------------------------------------------------------------------
# The crawl day is the calendar day in Vietnam (UTC+7, no daylight saving), so a
# crawl that runs across UTC midnight still belongs to one day.
VN_TZ = timezone(timedelta(hours=7))

DATASETS = {
    # dataset -> (file prefix, extension, file written before the daily layout)
    "product_ids": ("product_ids", "json", "product_ids.json"),
    "products": ("products", "jsonl", "products_raw.jsonl"),
    "reviews": ("reviews", "jsonl", "reviews_raw.jsonl"),
}


def crawl_date_str(now: Optional[datetime] = None) -> str:
    """Crawl day as YYYYMMDD (Vietnam time)."""
    return (now or datetime.now(timezone.utc)).astimezone(VN_TZ).strftime("%Y%m%d")


def iso_date(yyyymmdd: str) -> str:
    """'20261215' -> '2026-12-15'."""
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:8]}"


def daily_file(dataset: str, date: str, raw_dir: Path = RAW_DATA_DIR) -> Path:
    """Path of the file holding `dataset` for crawl day `date` (YYYYMMDD)."""
    prefix, ext, _ = DATASETS[dataset]
    return raw_dir / dataset / f"{prefix}_{date}.{ext}"


def list_raw_files(dataset: str, raw_dir: Path = RAW_DATA_DIR) -> List[Path]:
    """All files of a dataset, oldest first: the pre-daily file (if any), then one per day."""
    prefix, ext, legacy_name = DATASETS[dataset]
    files = []
    legacy = raw_dir / legacy_name
    if legacy.exists():
        files.append(legacy)
    files += sorted((raw_dir / dataset).glob(f"{prefix}_[0-9]*.{ext}"))
    return files


def latest_raw_file(dataset: str, raw_dir: Path = RAW_DATA_DIR) -> Optional[Path]:
    files = list_raw_files(dataset, raw_dir)
    return files[-1] if files else None


def write_crawl_summary(step: str, date: str, stats: dict, raw_dir: Path = RAW_DATA_DIR) -> Path:
    """Keep what each crawl step did (rows written, failed requests) next to the data."""
    out = raw_dir / "crawl_summaries" / f"{date}_{step}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    payload = {"step": step, "crawl_date": iso_date(date),
               "finished_at": datetime.now(timezone.utc).isoformat(), **stats}
    out.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return out
