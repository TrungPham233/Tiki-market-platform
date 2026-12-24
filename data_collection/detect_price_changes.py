"""
Price-change events from two consecutive crawl days.

Tiki has no public price-change feed, so the only real signal is the difference between
two snapshots of the same product. This script compares the latest products file with
the one before it and emits one event per product whose selling price changed.

- Events keep the schema of kafka_pipeline/schemas/price_event_schema.json, with
  `event_source = "snapshot_diff"` (the simulator writes "simulated").
- `event_id` is derived from the product and the two crawl days, so running the script
  again produces the same IDs and the stream's MERGE never creates a second alert.
- Only products with a seller on both days are compared. When a product loses its seller,
  Tiki keeps showing a price, often a different one, but nobody can buy at it.
- `seller_changed` is true when another seller took over the product page between the two
  days. The buyer sees a new price, but no shop changed its own price, so the stream labels
  such an alert SELLER_CHANGE instead of STEEP_PRICE_DROP.
- `is_flash_sale` is always false: a flash sale cannot be told apart from an ordinary
  price cut with one observation per day. A drop of 30% or more still becomes an alert.
- `event_timestamp` is the moment the change was detected, not the moment Tiki changed
  the price (unknown, somewhere between the two crawls). `previous_observed_at` and
  `observed_at` carry the two crawl times.

Output: data/raw/price_events/changes_<previous>_<latest>.jsonl (read by the file-source
stream), and with --publish-kafka the same events on the Kafka topic. A pair of days is
published to Kafka only once; the record of it is kept in data/raw/price_events_published/.

Usage:
    python -m data_collection.detect_price_changes [--publish-kafka] [--force]
"""
import argparse
import hashlib
import json
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

sys.path.append(str(Path(__file__).resolve().parent.parent))

from data_collection.config import RAW_DATA_DIR, list_raw_files

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger("detect_price_changes")

EVENT_SOURCE = "snapshot_diff"
EVENTS_DIR = RAW_DATA_DIR / "price_events"
PUBLISHED_DIR = RAW_DATA_DIR / "price_events_published"
TOPIC = "raw-price-events"
SCHEMA_PATH = Path(__file__).resolve().parent.parent / "kafka_pipeline" / "schemas" / "price_event_schema.json"


def read_snapshot(path: Path) -> Tuple[str, Dict[int, dict]]:
    """(crawl day 'YYYY-MM-DD', product_id -> record) for the active, priced products of a file."""
    products: Dict[int, dict] = {}
    crawl_day = ""
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            pid = record.get("product_id")
            if not pid or not record.get("is_active", True) or not (record.get("price") or 0) > 0:
                continue
            products[int(pid)] = record
            crawl_day = crawl_day or record.get("crawl_date") or str(record.get("crawled_at", ""))[:10]
    return crawl_day, products


def event_id(product_id: int, previous_day: str, latest_day: str) -> str:
    digest = hashlib.sha1(f"{product_id}|{previous_day}|{latest_day}".encode("utf-8")).hexdigest()[:16]
    return f"pchg_{digest}"


def has_seller(record: dict) -> bool:
    """False when nobody sells the product at the moment (the crawler writes 'unknown')."""
    return str(record.get("seller_id") or "").strip().lower() not in ("", "0", "none", "unknown")


def comparable_products(previous: Dict[int, dict], latest: Dict[int, dict]) -> List[int]:
    """Products present on both days with a seller on both days."""
    return sorted(pid for pid in previous.keys() & latest.keys()
                  if has_seller(previous[pid]) and has_seller(latest[pid]))


def build_events(previous: Dict[int, dict], latest: Dict[int, dict],
                 previous_day: str, latest_day: str, detected_at: Optional[str] = None) -> List[dict]:
    """One event per product sold on both days whose selling price differs."""
    detected_at = detected_at or datetime.now(timezone.utc).isoformat()
    events = []
    for pid in comparable_products(previous, latest):
        old_price = previous[pid]["price"]
        new, new_price = latest[pid], latest[pid]["price"]
        if old_price == new_price:
            continue
        events.append({
            "event_id": event_id(pid, previous_day, latest_day),
            "product_id": pid,
            "product_name": new.get("name") or "",
            "brand_name": new.get("brand_name") or "Unknown",
            "seller_name": new.get("seller_name") or "Unknown",
            "previous_seller_name": previous[pid].get("seller_name") or "Unknown",
            "seller_changed": str(previous[pid]["seller_id"]) != str(new["seller_id"]),
            "old_price": old_price,
            "new_price": new_price,
            "original_price": new.get("original_price") or new_price,
            "price_change_pct": round((new_price - old_price) / old_price * 100, 2),
            "is_flash_sale": False,
            "event_timestamp": detected_at,
            "event_source": EVENT_SOURCE,
            "previous_crawl_date": previous_day,
            "crawl_date": latest_day,
            "previous_observed_at": previous[pid].get("crawled_at"),
            "observed_at": new.get("crawled_at"),
        })
    return events


def write_events_file(events: List[dict], out_file: Path) -> None:
    """Write through a hidden temp file: the file-source stream only sees complete files."""
    out_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = out_file.with_name("." + out_file.name + ".tmp")
    tmp.write_text("".join(json.dumps(e, ensure_ascii=False) + "\n" for e in events), encoding="utf-8")
    tmp.replace(out_file)


def publish_to_kafka(events: List[dict], bootstrap_servers: Optional[str] = None) -> int:
    """Send the events to Kafka and wait for the broker to confirm every one of them."""
    from kafka_pipeline.admin import create_topics
    from kafka_pipeline.producers.base_producer import BaseProducer

    create_topics(*([bootstrap_servers] if bootstrap_servers else []))
    producer = BaseProducer(topic=TOPIC, schema_path=SCHEMA_PATH,
                            bootstrap_servers=bootstrap_servers, require_broker=True)
    accepted = sum(1 for e in events if producer.send(key=e["product_id"], value=e))
    producer.close()
    if accepted != len(events) or producer.delivered != len(events) or producer.failed:
        raise RuntimeError(
            f"Kafka delivery incomplete: {len(events)} events, {accepted} passed validation, "
            f"{producer.delivered} confirmed, {producer.failed} failed"
        )
    return producer.delivered


def detect(raw_dir: Path = RAW_DATA_DIR, events_dir: Path = EVENTS_DIR, published_dir: Path = PUBLISHED_DIR,
           publish_kafka: bool = False, force: bool = False, bootstrap_servers: Optional[str] = None) -> dict:
    files = list_raw_files("products", raw_dir)
    if len(files) < 2:
        logger.info("Only %d products file(s): two crawl days are needed to detect price changes", len(files))
        return {"status": "not_enough_days", "events": 0}

    previous_day, previous = read_snapshot(files[-2])
    latest_day, latest = read_snapshot(files[-1])
    events = build_events(previous, latest, previous_day, latest_day)
    drops = [e for e in events if e["price_change_pct"] < 0]
    steep = [e for e in drops if e["price_change_pct"] <= -30]
    steep_seller_changed = sum(1 for e in steep if e["seller_changed"])
    on_both_days = len(previous.keys() & latest.keys())
    compared = len(comparable_products(previous, latest))
    stats = {
        "status": "ok", "previous_crawl_date": previous_day, "crawl_date": latest_day,
        "products_on_both_days": on_both_days, "products_compared": compared,
        "events": len(events), "price_drops": len(drops), "drops_of_30pct_or_more": len(steep),
        "of_which_seller_changed": steep_seller_changed,
    }
    logger.info("%s -> %s: %d products on both days, %d with a seller on both, %d price changes (%d down, %d down by 30%% or more)",
                previous_day, latest_day, on_both_days, compared, len(events), len(drops), len(steep))

    name = f"changes_{previous_day.replace('-', '')}_{latest_day.replace('-', '')}"
    out_file = events_dir / f"{name}.jsonl"
    if events and (force or not out_file.exists()):
        write_events_file(events, out_file)
        logger.info("Wrote %d events to %s", len(events), out_file)
    stats["events_file"] = str(out_file) if events else None

    if publish_kafka:
        marker = published_dir / f"{name}.json"
        if marker.exists() and not force:
            logger.info("Already published to Kafka (%s); use --force to publish again", marker.name)
            stats["kafka"] = "already_published"
        elif not events:
            from kafka_pipeline.admin import create_topics
            create_topics(*([bootstrap_servers] if bootstrap_servers else []))
            stats["kafka"] = "nothing_to_publish"
        else:
            delivered = publish_to_kafka(events, bootstrap_servers)
            marker.parent.mkdir(parents=True, exist_ok=True)
            marker.write_text(json.dumps({**stats, "topic": TOPIC, "delivered": delivered,
                                          "published_at": datetime.now(timezone.utc).isoformat()},
                                         indent=2, ensure_ascii=False), encoding="utf-8")
            logger.info("Published %d events to Kafka topic %s", delivered, TOPIC)
            stats["kafka"] = "published"
    return stats


def main():
    parser = argparse.ArgumentParser(description="Detect price changes between the two latest crawl days")
    parser.add_argument("--publish-kafka", action="store_true",
                        help="Also send the events to Kafka (fails if the broker is not reachable)")
    parser.add_argument("--force", action="store_true", help="Write and publish again even if already done")
    parser.add_argument("--bootstrap", default=None, help="Kafka bootstrap servers (default: KAFKA_BOOTSTRAP_SERVERS)")
    args = parser.parse_args()
    stats = detect(publish_kafka=args.publish_kafka, force=args.force, bootstrap_servers=args.bootstrap)
    print("PRICE CHANGES:", json.dumps(stats, ensure_ascii=False))


if __name__ == "__main__":
    main()
