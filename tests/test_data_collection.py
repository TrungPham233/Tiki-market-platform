"""
Unit Tests for Phase 1: Data Collection & Parsing Modules.
"""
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
