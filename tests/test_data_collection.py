"""
Unit Tests for Phase 1: Data Collection & Parsing Modules.
"""
import json

import pytest
from data_collection.crawl_product_detail import parse_product_record
from data_collection.crawl_reviews import parse_review_record, hash_identifier
from data_collection.simulate_price_events import generate_price_event


def test_hash_identifier():
    h1 = hash_identifier("123456")
    h2 = hash_identifier("123456")
    h3 = hash_identifier("654321")
    assert h1 == h2
    assert h1 != h3
    assert len(h1) == 16
    assert hash_identifier("") == "anonymous"


def test_parse_product_record():
    mock_raw = {
        "id": 12345,
        "name": "Nồi chiên không dầu Lock&Lock 5.2L",
        "url_key": "noi-chien-lock-and-lock",
        "price": 1890000,
        "original_price": 2500000,
        "discount": 610000,
        "discount_rate": 24,
        "rating_average": 4.8,
        "review_count": 150,
        "all_time_quantity_sold": 500,
        "brand": {"id": 101, "name": "Lock&Lock"},
        "current_seller": {"id": 1, "name": "Tiki Trading", "is_best_store": True},
        "categories": {"id": 1882, "name": "Thiết Bị Nhà Bếp"},
        "specifications": [
            {
                "attributes": [
                    {"code": "origin", "value": "Hàn Quốc"},
                    {"code": "cong_suat", "value": "1800W"},
                    {"code": "dung_tich", "value": "5.2L"},
                ]
            }
        ],
    }

    parsed = parse_product_record(mock_raw)
    assert parsed["product_id"] == 12345
    assert parsed["name"] == "Nồi chiên không dầu Lock&Lock 5.2L"
    assert parsed["price"] == 1890000
    assert parsed["brand_name"] == "Lock&Lock"
    assert parsed["seller_name"] == "Tiki Trading"
    assert parsed["is_official_seller"] is True
    assert parsed["origin"] == "Hàn Quốc"
    assert parsed["power_wattage"] == "1800W"
    assert parsed["capacity"] == "5.2L"
    assert parsed["is_active"] is True


def test_parse_deleted_product():
    deleted_raw = {"id": 99999, "is_deleted": True}
    parsed = parse_product_record(deleted_raw)
    assert parsed["id"] == 99999
    assert parsed["is_active"] is False


def test_parse_review_record():
    mock_review = {
        "id": 98765,
        "rating": 5,
        "title": "Tuyệt vời",
        "content": "Sản phẩm dùng rất êm, đóng gói cẩn thận.",
        "thank_count": 12,
        "bought": True,
        "created_at": 1700000000,
        "created_by": {"id": 555, "full_name": "Nguyen Van A"},
    }

    parsed = parse_review_record(mock_review, product_id=12345)
    assert parsed["review_id"] == 98765
    assert parsed["product_id"] == 12345
    assert parsed["rating"] == 5
    assert parsed["customer_hash"] != "Nguyen Van A"  # Must be hashed/anonymized!
    assert parsed["is_buyer"] is True
    assert "2023" in parsed["created_at"]


def test_generate_price_event():
    mock_product = {
        "product_id": 1001,
        "name": "Nồi cơm điện",
        "price": 1000000,
        "original_price": 1500000,
        "brand_name": "Tefal",
        "seller_name": "Tiki Trading",
    }

    event = generate_price_event(mock_product, force_flash_sale=True)
    assert event["product_id"] == 1001
    assert event["is_flash_sale"] is True
    assert event["new_price"] < event["old_price"]
    assert event["price_change_pct"] <= -30.0



# ---------------------------------------------------------------------------
# Daily raw files (one snapshot per crawl day)
# ---------------------------------------------------------------------------
def test_crawl_date_uses_vietnam_calendar_day():
    from datetime import datetime, timezone
    from data_collection.config import crawl_date_str, iso_date

    # 18:30 UTC on the 14th is already 01:30 on the 15th in Vietnam
    assert crawl_date_str(datetime(2026, 12, 14, 18, 30, tzinfo=timezone.utc)) == "20261215"
    assert crawl_date_str(datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc)) == "20261214"
    assert iso_date("20261215") == "2026-12-15"


def test_list_raw_files_orders_legacy_then_days(tmp_path):
    from data_collection.config import daily_file, latest_raw_file, list_raw_files

    assert list_raw_files("products", tmp_path) == []
    assert latest_raw_file("products", tmp_path) is None

    (tmp_path / "products_raw.jsonl").write_text("{}\n", encoding="utf-8")
    for day in ("20261216", "20261215"):
        f = daily_file("products", day, tmp_path)
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text("{}\n", encoding="utf-8")
    (tmp_path / "products" / "notes.txt").write_text("x", encoding="utf-8")

    names = [f.name for f in list_raw_files("products", tmp_path)]
    assert names == ["products_raw.jsonl", "products_20261215.jsonl", "products_20261216.jsonl"]
    assert latest_raw_file("products", tmp_path).name == "products_20261216.jsonl"


def test_select_ids_recrawls_previous_days_but_resumes_today():
    from data_collection.crawl_product_detail import select_ids_to_crawl

    # products 1-3 were crawled yesterday: they are crawled again today
    assert select_ids_to_crawl([3, 4], [1, 2, 3], set()) == [3, 4, 1, 2]
    # an interrupted run today already wrote 3 and 1: only the rest is left
    assert select_ids_to_crawl([3, 4], [1, 2, 3], {3, 1}) == [4, 2]


def test_previous_products_file_and_record_crawl_date(tmp_path):
    import json
    from data_collection.config import daily_file
    from data_collection.crawl_product_detail import (
        get_active_product_ids, parse_product_record, previous_products_file,
    )

    legacy = tmp_path / "products_raw.jsonl"
    legacy.write_text(
        json.dumps({"product_id": 1}) + "\n" + json.dumps({"id": 2, "is_active": False}) + "\n",
        encoding="utf-8")
    d15, d16 = daily_file("products", "20261215", tmp_path), daily_file("products", "20261216", tmp_path)
    d15.parent.mkdir(parents=True)
    d15.write_text(json.dumps({"product_id": 7}) + "\n", encoding="utf-8")

    assert previous_products_file(d15, tmp_path) == legacy
    assert previous_products_file(d16, tmp_path) == d15
    assert get_active_product_ids(legacy) == [1]          # deleted products are not carried forward

    rec = parse_product_record({"id": 5, "name": "x", "price": 10}, "2026-12-15")
    assert rec["crawl_date"] == "2026-12-15"


def test_products_needing_reviews_only_new_or_grown():
    from data_collection.crawl_reviews import products_needing_reviews

    today = {1: 10, 2: 5, 3: 0, 4: 7, 5: 2}
    previous = {1: 10, 2: 4, 4: 7}
    reviewed = {1, 2}
    # 1 unchanged -> skip; 2 grew; 3 has no reviews; 4 never fetched; 5 is a new product
    assert products_needing_reviews(today, previous, reviewed) == [2, 4, 5]


def test_fetch_json_stops_after_repeated_403(monkeypatch):
    import urllib.error
    from data_collection import http_client

    def refuse(req, timeout=None):
        raise urllib.error.HTTPError(req.full_url, 403, "Forbidden", None, None)

    monkeypatch.setattr(http_client.urllib.request, "urlopen", refuse)
    monkeypatch.setattr(http_client.time, "sleep", lambda s: None)
    monkeypatch.setattr(http_client, "_consecutive_blocks", 0)
    with pytest.raises(http_client.CrawlBlockedError):
        for _ in range(3):
            http_client.fetch_json("https://example.invalid/x")
    assert "Mozilla" not in http_client.DEFAULT_HEADERS["User-Agent"]


# ---------------------------------------------------------------- real price changes

def _write_products(path, rows):
    import json
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def _two_crawl_days(raw_dir):
    day1 = [
        {"product_id": 1, "seller_id": "s1", "name": "A", "price": 100000, "original_price": 120000, "crawl_date": "2026-12-14",
         "crawled_at": "2026-12-14T02:00:00+00:00", "is_active": True},
        {"product_id": 2, "seller_id": "s1", "name": "B", "price": 200000, "crawl_date": "2026-12-14", "is_active": True},
        {"product_id": 3, "seller_id": "s1", "name": "C", "price": 300000, "crawl_date": "2026-12-14", "is_active": True},
        {"product_id": 4, "seller_id": "s1", "name": "only day 1", "price": 400000, "crawl_date": "2026-12-14", "is_active": True},
        {"product_id": 7, "name": "lost seller", "seller_id": "s1", "price": 90000, "crawl_date": "2026-12-14"},
        {"product_id": 8, "name": "new seller", "seller_id": "unknown", "price": 90000, "crawl_date": "2026-12-14"},
    ]
    day2 = [
        {"product_id": 1, "seller_id": "s1", "name": "A", "price": 60000, "original_price": 120000, "crawl_date": "2026-12-15",
         "crawled_at": "2026-12-15T02:00:00+00:00", "brand_name": "X", "is_active": True},   # -40%
        {"product_id": 2, "seller_id": "s1", "name": "B", "price": 200000, "crawl_date": "2026-12-15", "is_active": True},  # same
        {"product_id": 3, "seller_id": "s1", "name": "C", "price": 330000, "crawl_date": "2026-12-15", "is_active": True},  # +10%
        {"product_id": 5, "seller_id": "s1", "name": "only day 2", "price": 500000, "crawl_date": "2026-12-15", "is_active": True},
        {"id": 6, "is_active": False},
        # lost its seller, and got one back: Tiki's price without a seller is not a real offer
        {"product_id": 7, "name": "lost seller", "seller_id": "unknown", "price": 10000, "crawl_date": "2026-12-15"},
        {"product_id": 8, "name": "new seller", "seller_id": "s1", "price": 10000, "crawl_date": "2026-12-15"},
    ]
    _write_products(raw_dir / "products" / "products_20261214.jsonl", day1)
    _write_products(raw_dir / "products" / "products_20261215.jsonl", day2)


def test_price_changes_come_only_from_products_seen_on_both_days(tmp_path):
    from data_collection.detect_price_changes import detect

    raw = tmp_path / "raw"
    _two_crawl_days(raw)
    stats = detect(raw_dir=raw, events_dir=raw / "price_events", published_dir=raw / "published")

    assert stats["products_on_both_days"] == 5 and stats["products_compared"] == 3
    assert stats["events"] == 2 and stats["price_drops"] == 1 and stats["drops_of_30pct_or_more"] == 1
    events = [json.loads(line) for line in
              (raw / "price_events" / "changes_20261214_20261215.jsonl").read_text(encoding="utf-8").splitlines()]
    by_id = {e["product_id"]: e for e in events}
    assert set(by_id) == {1, 3}
    assert by_id[1]["old_price"] == 100000 and by_id[1]["new_price"] == 60000
    assert by_id[1]["price_change_pct"] == -40.0 and by_id[3]["price_change_pct"] == 10.0
    assert all(e["event_source"] == "snapshot_diff" and e["is_flash_sale"] is False for e in events)
    assert not any(e["seller_changed"] for e in events)
    assert by_id[1]["previous_observed_at"].startswith("2026-12-14") and by_id[1]["observed_at"].startswith("2026-12-15")


def test_price_change_event_tells_when_another_seller_took_over():
    from data_collection.detect_price_changes import build_events

    old = {"seller_id": 1, "seller_name": "Shop A", "price": 1000}
    previous = {1: old, 2: old}
    latest = {1: {"seller_id": 2, "seller_name": "Shop B", "price": 600},
              2: {"seller_id": "1", "seller_name": "Shop A", "price": 600}}  # same ID, other type
    events = {e["product_id"]: e for e in build_events(previous, latest, "2026-12-14", "2026-12-15")}
    assert events[1]["seller_changed"] is True and events[1]["previous_seller_name"] == "Shop A"
    assert events[2]["seller_changed"] is False


def test_price_change_events_are_stable_and_match_the_kafka_schema(tmp_path):
    import jsonschema
    from data_collection.detect_price_changes import SCHEMA_PATH, build_events, detect, read_snapshot

    raw = tmp_path / "raw"
    _two_crawl_days(raw)
    d1, p1 = read_snapshot(raw / "products" / "products_20261214.jsonl")
    d2, p2 = read_snapshot(raw / "products" / "products_20261215.jsonl")
    first, second = build_events(p1, p2, d1, d2), build_events(p1, p2, d1, d2)
    assert [e["event_id"] for e in first] == [e["event_id"] for e in second]
    assert len({e["event_id"] for e in first}) == len(first)

    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    for event in first:
        jsonschema.validate(instance=event, schema=schema)

    # a second run does not rewrite the file the stream has already read
    detect(raw_dir=raw, events_dir=raw / "price_events", published_dir=raw / "published")
    out = raw / "price_events" / "changes_20261214_20261215.jsonl"
    before = out.read_text(encoding="utf-8")
    detect(raw_dir=raw, events_dir=raw / "price_events", published_dir=raw / "published")
    assert out.read_text(encoding="utf-8") == before


def test_price_changes_need_two_crawl_days_and_a_reachable_broker(tmp_path):
    from data_collection.detect_price_changes import detect

    raw = tmp_path / "raw"
    _write_products(raw / "products" / "products_20261215.jsonl",
                    [{"product_id": 1, "price": 1000, "crawl_date": "2026-12-15", "is_active": True}])
    assert detect(raw_dir=raw, events_dir=raw / "e", published_dir=raw / "p")["status"] == "not_enough_days"

    _two_crawl_days(raw)
    with pytest.raises(RuntimeError, match="not reachable"):
        detect(raw_dir=raw, events_dir=raw / "e", published_dir=raw / "p",
               publish_kafka=True, bootstrap_servers="127.0.0.1:1")
    assert not (raw / "p").exists()  # nothing is marked as published when delivery failed


def test_reviews_are_requested_newest_first(monkeypatch):
    """With a cap per product, helpfulness order would return the same old reviews every day."""
    from data_collection import crawl_reviews

    urls = []
    monkeypatch.setattr(crawl_reviews, "fetch_json", lambda url, **kw: urls.append(url) or {"data": []})
    crawl_reviews.fetch_product_reviews(1, page=2)
    assert "sort=id%7Cdesc" in urls[0] and "page=2" in urls[0]
