"""
Tiki Product Details Crawler.

Fetches product attributes (pricing, seller, brand, specs, sales) for each product
ID and appends them to the JSON Lines file of the crawl day:

    data/raw/products/products_YYYYMMDD.jsonl

Every day is a full new snapshot: products seen on earlier days are fetched again,
which is what gives the lakehouse a daily price history. A product is skipped only
if it is already in *today's* file, so an interrupted run can be resumed.

Products to fetch = IDs found in today's listing + products that were active in the
previous day's file ("carry forward"), so a product keeps being tracked even when a
capped listing crawl does not return it again.
"""
import argparse
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, List, Optional, Set

# Add parent directory to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))

from data_collection.config import (
    REQUEST_DELAY,
    TIKI_PRODUCT_API,
    crawl_date_str,
    daily_file,
    iso_date,
    list_raw_files,
    write_crawl_summary,
)
from data_collection.http_client import CrawlBlockedError, fetch_json, stats_snapshot

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("crawl_product_detail")


def fetch_product_detail(product_id: int) -> dict:
    """Fetch raw product detail JSON from Tiki API ({} if every retry failed)."""
    # HTTP 404 = product removed / discontinued
    return fetch_json(f"{TIKI_PRODUCT_API}/{product_id}",
                      not_found={"id": product_id, "is_deleted": True}) or {}


def parse_product_record(raw: dict, crawl_date: Optional[str] = None) -> dict:
    """
    Extract and normalize key fields into a structured dictionary.
    crawl_date: logical crawl day 'YYYY-MM-DD'; defaults to today's UTC date.
    """
    if not raw or raw.get("is_deleted"):
        return {"id": raw.get("id"), "is_active": False}

    # Brand
    brand_obj = raw.get("brand") or {}
    brand_id = str(brand_obj.get("id", "")) if brand_obj else "unknown"
    brand_name = brand_obj.get("name", "Unknown") if brand_obj else "Unknown"

    # Current Seller
    seller_obj = raw.get("current_seller") or {}
    seller_id = str(seller_obj.get("id", "")) if seller_obj else "unknown"
    seller_name = seller_obj.get("name", "Unknown") if seller_obj else "Unknown"
    is_official_seller = bool(seller_obj.get("is_best_store", False))

    # Categories
    categories = raw.get("categories", {})
    subcat_id = ""
    subcat_name = ""
    if isinstance(categories, dict):
        subcat_id = str(categories.get("id", ""))
        subcat_name = categories.get("name", "")
    elif isinstance(categories, list) and categories:
        subcat_id = str(categories[-1].get("id", ""))
        subcat_name = categories[-1].get("name", "")

    # Specifications
    specs = {}
    for spec_group in raw.get("specifications", []):
        for attr in spec_group.get("attributes", []):
            code = attr.get("code")
            val = attr.get("value")
            if code and val:
                specs[code] = str(val).strip()

    # Quantity sold
    qty_sold = 0
    raw_qty = raw.get("all_time_quantity_sold") or (raw.get("quantity_sold") or {}).get("value")
    if raw_qty is not None:
        try:
            qty_sold = int(raw_qty)
        except (ValueError, TypeError):
            qty_sold = 0

    now = datetime.now(timezone.utc)
    return {
        "product_id": raw.get("id"),
        "name": raw.get("name", "").strip(),
        "url_key": raw.get("url_key", ""),
        "price": raw.get("price", 0),
        "original_price": raw.get("original_price", 0),
        "discount": raw.get("discount", 0),
        "discount_rate": raw.get("discount_rate", 0),
        "rating_average": raw.get("rating_average", 0.0),
        "review_count": raw.get("review_count", 0),
        "quantity_sold": qty_sold,
        "brand_id": brand_id,
        "brand_name": brand_name,
        "seller_id": seller_id,
        "seller_name": seller_name,
        "is_official_seller": is_official_seller,
        "subcategory_id": subcat_id,
        "subcategory_name": subcat_name,
        "origin": specs.get("origin", specs.get("xuat_xu", "Unknown")),
        "warranty_type": specs.get("warranty_type", "Unknown"),
        "power_wattage": specs.get("cong_suat", ""),
        "capacity": specs.get("dung_tich", ""),
        "is_active": True,
        "crawl_date": crawl_date or now.strftime("%Y-%m-%d"),
        "crawled_at": now.isoformat(),
    }


def get_already_scraped_ids(output_path: Path) -> Set[int]:
    """IDs already written to a products file (active or deleted)."""
    done_ids = set()
    if not output_path.exists():
        return done_ids
    with open(output_path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    data = json.loads(line)
                    pid = data.get("product_id") or data.get("id")
                    if pid:
                        done_ids.add(int(pid))
                except Exception:
                    continue
    return done_ids


def get_active_product_ids(products_path: Optional[Path]) -> List[int]:
    """IDs of products that were found (not deleted) in a products file, in file order."""
    ids: List[int] = []
    if not products_path or not products_path.exists():
        return ids
    with open(products_path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                try:
                    pid = json.loads(line).get("product_id")
                    if pid:
                        ids.append(int(pid))
                except Exception:
                    continue
    return ids


def select_ids_to_crawl(
    listing_ids: Iterable[int],
    previous_ids: Iterable[int],
    done_ids: Set[int],
) -> List[int]:
    """Today's listing first, then carried-forward products, without the ones already done today."""
    ordered, seen = [], set(done_ids)
    for pid in list(listing_ids) + list(previous_ids):
        if pid not in seen:
            seen.add(pid)
            ordered.append(pid)
    return ordered


def previous_products_file(output_path: Path, raw_dir: Optional[Path] = None) -> Optional[Path]:
    """Most recent products file that is not the one being written."""
    files = list_raw_files("products", raw_dir) if raw_dir else list_raw_files("products")
    earlier = [f for f in files if f.resolve() != output_path.resolve()]
    if output_path.parent.name == "products":
        # dated files sort by name; keep only days before the one being written
        earlier = [f for f in earlier if f.parent.name != "products" or f.name < output_path.name]
    return earlier[-1] if earlier else None


def main():
    parser = argparse.ArgumentParser(description="Crawl Tiki Product Details")
    parser.add_argument("--date", type=str, default=crawl_date_str(), help="Crawl day YYYYMMDD (default: today, Vietnam time)")
    parser.add_argument("--input", type=str, default=None, help="Product IDs JSON (default: the file of the crawl day)")
    parser.add_argument("--output", type=str, default=None, help="Output JSONL (default: the file of the crawl day)")
    parser.add_argument("--no-carry-forward", action="store_true",
                        help="Only crawl IDs from today's listing; do not re-crawl products of the previous day")
    parser.add_argument("--limit", type=int, default=None, help="Limit number of items to crawl")
    args = parser.parse_args()

    input_path = Path(args.input) if args.input else daily_file("product_ids", args.date)
    output_path = Path(args.output) if args.output else daily_file("products", args.date)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    listing_ids: List[int] = []
    if input_path.exists():
        with open(input_path, "r", encoding="utf-8") as f:
            listing_ids = json.load(f).get("product_ids", [])
    else:
        logger.warning("No product ID file for this day (%s)", input_path)

    previous_ids: List[int] = []
    if not args.no_carry_forward:
        prev_file = previous_products_file(output_path)
        previous_ids = get_active_product_ids(prev_file)
        if prev_file:
            logger.info("Carrying forward %d products from %s", len(previous_ids), prev_file.name)

    if not listing_ids and not previous_ids:
        logger.error("Nothing to crawl. Run crawl_product_ids.py first!")
        sys.exit(1)

    scraped_ids = get_already_scraped_ids(output_path)
    remaining_ids = select_ids_to_crawl(listing_ids, previous_ids, scraped_ids)
    logger.info("Listing IDs: %d | carried forward: %d | already in today's file: %d",
                len(listing_ids), len(previous_ids), len(scraped_ids))
    if args.limit:
        remaining_ids = remaining_ids[:args.limit]
    logger.info("Products to crawl in this run: %d -> %s", len(remaining_ids), output_path)

    crawl_date = iso_date(args.date)
    saved = deleted = failed = 0
    status = "ok"
    with open(output_path, "a", encoding="utf-8") as out_f:
        try:
            for idx, pid in enumerate(remaining_ids, 1):
                time.sleep(REQUEST_DELAY)
                raw = fetch_product_detail(pid)
                if raw:
                    record = parse_product_record(raw, crawl_date)
                    out_f.write(json.dumps(record, ensure_ascii=False) + "\n")
                    out_f.flush()
                    saved += 1
                    deleted += 0 if record.get("is_active") else 1
                else:
                    failed += 1  # not written, so a re-run today tries it again

                if idx % 20 == 0 or idx == len(remaining_ids):
                    logger.info("Progress: %d/%d (%.1f%%) | Saved: %d | Failed: %d",
                                idx, len(remaining_ids), (idx / len(remaining_ids)) * 100, saved, failed)
        except CrawlBlockedError as err:
            status = "blocked"
            logger.error("%s", err)

    write_crawl_summary("products", args.date, {
        "status": status, "planned": len(remaining_ids), "saved": saved,
        "deleted_products": deleted, "failed": failed,
        "already_in_file_before_run": len(scraped_ids), "requests": stats_snapshot(),
    })
    if status != "ok":
        sys.exit(2)
    logger.info("Finished crawling details! Newly added: %d (%d no longer exist), failed: %d",
                saved, deleted, failed)
    logger.info("Data stored in: %s", output_path)


if __name__ == "__main__":
    main()
