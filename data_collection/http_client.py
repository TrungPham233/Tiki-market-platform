"""
Shared HTTP helper for the Tiki crawlers.

- Retries transient failures with a growing pause.
- Counts what happened (ok / not_found / failed / blocked) so each crawl step can
  report how complete it was.
- Stops the crawl when Tiki keeps answering HTTP 403: the site is refusing this
  client, and carrying on would only write an empty or partial day.
"""
import json
import logging
import time
import urllib.error
import urllib.request
from collections import Counter
from typing import Any, Optional

from data_collection.config import (
    DEFAULT_HEADERS,
    MAX_CONSECUTIVE_BLOCKS,
    MAX_RETRIES,
    TIMEOUT_SECONDS,
)

logger = logging.getLogger("http_client")

STATS: Counter = Counter()
_consecutive_blocks = 0


class CrawlBlockedError(RuntimeError):
    """Tiki refused several requests in a row with HTTP 403."""


def fetch_json(url: str, not_found: Any = None, backoff: float = 1.5) -> Optional[dict]:
    """
    GET a JSON document.
    Returns the parsed body, `not_found` on HTTP 404, or {} when every retry failed.
    Raises CrawlBlockedError after MAX_CONSECUTIVE_BLOCKS HTTP 403 answers in a row.
    """
    global _consecutive_blocks
    req = urllib.request.Request(url, headers=DEFAULT_HEADERS)
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT_SECONDS) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            STATS["ok"] += 1
            _consecutive_blocks = 0
            return body
        except urllib.error.HTTPError as err:
            if err.code == 404:
                STATS["not_found"] += 1
                _consecutive_blocks = 0
                return not_found
            if err.code == 403:
                STATS["blocked"] += 1
                _consecutive_blocks += 1
                if _consecutive_blocks >= MAX_CONSECUTIVE_BLOCKS:
                    raise CrawlBlockedError(
                        f"Tiki answered HTTP 403 {_consecutive_blocks} times in a row "
                        f"(last URL: {url}). Stopping the crawl."
                    ) from err
            logger.warning("Attempt %d: HTTP %d for %s", attempt, err.code, url)
        except (urllib.error.URLError, TimeoutError, OSError, ValueError) as err:
            logger.warning("Attempt %d failed for %s: %s", attempt, url, err)
        time.sleep(attempt * backoff)

    STATS["failed"] += 1
    return {}


def stats_snapshot() -> dict:
    return {k: STATS.get(k, 0) for k in ("ok", "not_found", "failed", "blocked")}
