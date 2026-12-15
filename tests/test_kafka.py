"""
Unit tests for the Kafka side: price-event schema, producer validation and the
"broker required" switch used by scheduled runs.
"""
from pathlib import Path

import pytest

from kafka_pipeline.admin import TARGET_TOPICS
from kafka_pipeline.producers.base_producer import BaseProducer

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "kafka_pipeline" / "schemas"
PRICE_SCHEMA = SCHEMA_DIR / "price_event_schema.json"

VALID_EVENT = {
    "event_id": "evt_12345",
    "product_id": 1002,
    "old_price": 1000000,
    "new_price": 650000,
    "price_change_pct": -35.0,
    "is_flash_sale": True,
    "event_timestamp": "2026-11-10T12:30:00Z",
}


def test_price_event_schema_validation():
    producer = BaseProducer(topic="raw-price-events", schema_path=PRICE_SCHEMA, dry_run=True)
    assert producer.validate_message(VALID_EVENT) is True
    # extra descriptive fields of real events are allowed
    assert producer.validate_message({**VALID_EVENT, "event_source": "snapshot_diff",
                                      "crawl_date": "2026-12-15"}) is True


def test_price_event_schema_rejects_bad_payloads():
    producer = BaseProducer(topic="raw-price-events", schema_path=PRICE_SCHEMA, dry_run=True)
    missing = {k: v for k, v in VALID_EVENT.items() if k != "new_price"}
    assert producer.validate_message(missing) is False
    assert producer.validate_message({**VALID_EVENT, "new_price": -1}) is False
    assert producer.send(key=1, value=missing) is False


def test_producer_dry_run_send():
    producer = BaseProducer(topic="raw-price-events", schema_path=PRICE_SCHEMA, dry_run=True)
    assert producer.send(key=1002, value=VALID_EVENT) is True


def test_producer_falls_back_to_dry_run_unless_broker_is_required():
    nowhere = "127.0.0.1:1"
    assert BaseProducer(topic="raw-price-events", bootstrap_servers=nowhere).dry_run is True
    with pytest.raises(RuntimeError, match="not reachable"):
        BaseProducer(topic="raw-price-events", bootstrap_servers=nowhere, require_broker=True)


def test_only_the_price_event_topic_exists():
    """Products and reviews are ingested from daily files, not through Kafka."""
    assert [t["name"] for t in TARGET_TOPICS] == ["raw-price-events"]
