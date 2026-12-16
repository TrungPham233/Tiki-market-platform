"""
Tiki Customer Reviews Crawler.

Scrapes customer reviews, star ratings, and feedback comments for each product.
Anonymizes sensitive customer information.

Writes only reviews that were not collected on an earlier day to the file of the
crawl day:

    data/raw/reviews/reviews_YYYYMMDD.jsonl

A product is fetched when it has reviews and either was never fetched before or
its review_count grew since the previous products file.
"""
import argparse
import hashlib
import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Set, Tuple

# Add parent directory to sys.path
sys.path.append(str(Path(__file__).resolve().parent.parent))

from data_collection.config import (
    REQUEST_DELAY,
    TIKI_REVIEW_API,
    crawl_date_str,
    daily_file,
    list_raw_files,
    write_crawl_summary,
)
from data_collection.crawl_product_detail import previous_products_file
from data_collection.http_client import CrawlBlockedError, fetch_json, stats_snapshot

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("crawl_reviews")


def hash_identifier(val: str) -> str:
    """Anonymize customer ID / name using SHA-256."""
    if not val:
        return "anonymous"
    return hashlib.sha256(str(val).encode("utf-8")).hexdigest()[:16]


def fetch_product_reviews(product_id: int, page: int = 1, limit: int = 20) -> dict:
    """
    Fetch reviews page for a product from Tiki API, newest first (review IDs grow with time).
    The site default, sort=score|desc, orders by helpfulness, so a capped crawl would
    keep seeing the same old reviews and miss the new ones.
    """
    url = f"{TIKI_REVIEW_API}?product_id={product_id}&sort=id%7Cdesc&page={page}&limit={limit}&include=comments"
    return fetch_json(url, not_found={}, backoff=1.0) or {}


def parse_review_record(raw_rev: dict, product_id: int) -> dict:
    """Extract and anonymize relevant review fields."""
    cust = raw_rev.get("created_by") or {}
    cust_id = cust.get("id") or cust.get("full_name", "")
    anonymized_customer = hash_identifier(cust_id)

    # Created date
    created_ts = raw_rev.get("created_at")
    created_iso = ""
    if created_ts:
        try:
            created_iso = datetime.fromtimestamp(created_ts, timezone.utc).isoformat()
        except Exception:
            created_iso = datetime.now(timezone.utc).isoformat()

    return {
        "review_id": raw_rev.get("id"),
        "product_id": product_id,
        "customer_hash": anonymized_customer,
        "rating": raw_rev.get("rating", 0),
        "title": (raw_rev.get("title") or "").strip(),
        "content": (raw_rev.get("content") or "").strip(),
        "thank_count": raw_rev.get("thank_count", 0),
        "is_buyer": bool(raw_rev.get("bought", False)),
        "created_at": created_iso,
        "crawled_at": datetime.now(timezone.utc).isoformat(),
    }


def read_review_counts(products_path: Path) -> Dict[int, int]:
    """product_id -> review_count from a products file (later lines win)."""
    counts: Dict[int, int] = {}
    if not products_path or not products_path.exists():
        return counts
    with open(products_path, "r", encoding="utf-8") as f:
        for line in f:
            if line.strip():
                try:
                    p = json.loads(line)
                    if p.get("product_id"):
                        counts[int(p["product_id"])] = int(p.get("review_count") or 0)
                except Exception:
                    continue
    return counts


def read_existing_reviews(review_files: Iterable[Path]) -> Tuple[Set[int], Set[int]]:
    """(review IDs, product IDs that already have reviews) across all review files."""
    review_ids: Set[int] = set()
    product_ids: Set[int] = set()
    for path in review_files:
        with open(path, "r", encoding="utf-8") as f:
            for line in f:
                if line.strip():
                    try:
                        r = json.loads(line)
                        if r.get("review_id"):
                            review_ids.add(r["review_id"])
                            product_ids.add(r.get("product_id"))
                    except Exception:
                        continue
    return review_ids, product_ids


def products_needing_reviews(
    today_counts: Dict[int, int],
    previous_counts: Dict[int, int],
    reviewed_product_ids: Set[int],
) -> List[int]:
    """Products with reviews that are new to us or whose review_count grew."""
    return [
        pid for pid, count in today_counts.items()
        if count > 0 and (pid not in reviewed_product_ids or count > previous_counts.get(pid, 0))
    ]


def main():
    parser = argparse.ArgumentParser(description="Crawl Tiki Customer Reviews")
    parser.add_argument("--date", type=str, default=crawl_date_str(), help="Crawl day YYYYMMDD (default: today, Vietnam time)")
    parser.add_argument("--input", type=str, default=None, help="Products JSONL (default: the file of the crawl day)")
    parser.add_argument("--output", type=str, default=None, help="Output JSONL (default: the file of the crawl day)")
    parser.add_argument("--max-reviews-per-product", type=int, default=50, help="Max reviews per product")
    parser.add_argument("--limit-products", type=int, default=None, help="Limit number of products to crawl reviews for")
    parser.add_argument("--all-products", action="store_true",
                        help="Fetch every product with reviews, even if its review_count did not grow")
    args = parser.parse_args()

    input_path = Path(args.input) if args.input else daily_file("products", args.date)
    output_path = Path(args.output) if args.output else daily_file("reviews", args.date)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    if not input_path.exists():
        logger.error("Input file %s does not exist. Run crawl_product_detail.py first!", input_path)
        sys.exit(1)

    today_counts = read_review_counts(input_path)
    review_files = [f for f in list_raw_files("reviews")]
    if output_path.exists() and output_path not in review_files:
        review_files.append(output_path)
    existing_rev_ids, reviewed_pids = read_existing_reviews(review_files)
    logger.info("Loaded %d existing review records from %d file(s)", len(existing_rev_ids), len(review_files))

    if args.all_products:
        products = [pid for pid, c in today_counts.items() if c > 0]
    else:
        prev_file = previous_products_file(input_path)
        products = products_needing_reviews(today_counts, read_review_counts(prev_file), reviewed_pids)
    with_reviews = sum(1 for c in today_counts.values() if c > 0)
    logger.info("%d products have reviews; %d need fetching today", with_reviews, len(products))
    if args.limit_products:
        products = products[:args.limit_products]

    total_new_reviews = 0
    status = "ok"
    with open(output_path, "a", encoding="utf-8") as out_f:
        try:
            for idx, pid in enumerate(products, 1):
                pages_needed = min(5, (args.max_reviews_per_product + 19) // 20)
                product_reviews_count = 0

                for page in range(1, pages_needed + 1):
                    time.sleep(REQUEST_DELAY)
                    data = fetch_product_reviews(pid, page=page, limit=20)
                    reviews = data.get("data", [])
                    if not reviews:
                        break

                    for rev in reviews:
                        rev_id = rev.get("id")
                        if rev_id and rev_id not in existing_rev_ids:
                            record = parse_review_record(rev, pid)
                            out_f.write(json.dumps(record, ensure_ascii=False) + "\n")
                            existing_rev_ids.add(rev_id)
                            total_new_reviews += 1
                            product_reviews_count += 1

                    if product_reviews_count >= args.max_reviews_per_product:
                        break

                out_f.flush()
                if idx % 10 == 0 or idx == len(products):
                    logger.info("Processed %d/%d products | Total reviews collected: %d",
                                idx, len(products), total_new_reviews)
        except CrawlBlockedError as err:
            status = "blocked"
            logger.error("%s", err)

    write_crawl_summary("reviews", args.date, {
        "status": status, "products_with_reviews": with_reviews, "products_fetched": len(products),
        "new_reviews": total_new_reviews, "requests": stats_snapshot(),
    })
    if status != "ok":
        sys.exit(2)
    logger.info("Finished crawling reviews! Total new reviews saved: %d", total_new_reviews)
    logger.info("Data saved to: %s", output_path)


if __name__ == "__main__":
    main()
