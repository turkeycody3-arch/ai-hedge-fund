"""MongoDB persistence layer for ai-hedge-fund.

Set the ``MONGODB_URI`` environment variable to enable persistence.
When not set (or when the connection fails), all operations are no-ops
and the rest of the application falls back to the in-memory cache only.

Market-data collections (prices, financial_metrics, insider_trades,
company_news) store records under a composite ``cache_key`` that matches
the key used by the in-memory ``Cache``.  This lets the two layers share
the same lookup key without any extra coordination.

Trading-decision collections (analyst_signals, trading_decisions) use a
``run_id`` (typically a timestamp string) and follow a delete-then-insert
pattern — similar to ``store_predictions`` in the NFL analytics example —
so every run's results are stored atomically without accumulating stale rows.
"""

import logging
import os
from datetime import datetime, timezone

logger = logging.getLogger(__name__)

_client = None
_db = None


def _get_db():
    """Return the MongoDB database, lazily connecting on first call.

    Returns ``None`` when ``MONGODB_URI`` is not set or the connection
    cannot be established, so callers should treat ``None`` as "no-op".
    """
    global _client, _db
    if _db is not None:
        return _db

    uri = os.getenv("MONGODB_URI")
    if not uri:
        return None

    try:
        from pymongo import MongoClient

        _client = MongoClient(uri, serverSelectionTimeoutMS=5_000)
        # Verify connectivity before caching the handle.
        _client.admin.command("ping")
        _db = _client["ai_hedge_fund"]
        logger.info("Connected to MongoDB at %s", uri)
        return _db
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "MongoDB unavailable — falling back to in-memory cache only: %s", exc
        )
        return None


# ── helpers ──────────────────────────────────────────────────────────────────

def _now() -> datetime:
    return datetime.now(tz=timezone.utc)


def _upsert(collection_name: str, cache_key: str, records: list[dict]) -> None:
    """Upsert a list of records under *cache_key* in *collection_name*."""
    db = _get_db()
    if db is None:
        return
    try:
        db[collection_name].update_one(
            {"cache_key": cache_key},
            {"$set": {"cache_key": cache_key, "records": records, "updated_at": _now()}},
            upsert=True,
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to store %s (key=%r): %s", collection_name, cache_key, exc)


def _load(collection_name: str, cache_key: str) -> list[dict] | None:
    """Return records stored under *cache_key*, or ``None`` if not found."""
    db = _get_db()
    if db is None:
        return None
    try:
        doc = db[collection_name].find_one({"cache_key": cache_key})
        return doc["records"] if doc else None
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to load %s (key=%r): %s", collection_name, cache_key, exc)
        return None


# ── market-data store / load ──────────────────────────────────────────────────

def store_prices(cache_key: str, records: list[dict]) -> None:
    """Persist price records to MongoDB (upsert by cache_key)."""
    _upsert("prices", cache_key, records)


def load_prices(cache_key: str) -> list[dict] | None:
    """Load price records from MongoDB. Returns ``None`` if not found."""
    return _load("prices", cache_key)


def store_financial_metrics(cache_key: str, records: list[dict]) -> None:
    """Persist financial-metric records to MongoDB (upsert by cache_key)."""
    _upsert("financial_metrics", cache_key, records)


def load_financial_metrics(cache_key: str) -> list[dict] | None:
    """Load financial-metric records from MongoDB. Returns ``None`` if not found."""
    return _load("financial_metrics", cache_key)


def store_line_items(cache_key: str, records: list[dict]) -> None:
    """Persist line-item records to MongoDB (upsert by cache_key)."""
    _upsert("line_items", cache_key, records)


def load_line_items(cache_key: str) -> list[dict] | None:
    """Load line-item records from MongoDB. Returns ``None`` if not found."""
    return _load("line_items", cache_key)


def store_insider_trades(cache_key: str, records: list[dict]) -> None:
    """Persist insider-trade records to MongoDB (upsert by cache_key)."""
    _upsert("insider_trades", cache_key, records)


def load_insider_trades(cache_key: str) -> list[dict] | None:
    """Load insider-trade records from MongoDB. Returns ``None`` if not found."""
    return _load("insider_trades", cache_key)


def store_company_news(cache_key: str, records: list[dict]) -> None:
    """Persist company-news records to MongoDB (upsert by cache_key)."""
    _upsert("company_news", cache_key, records)


def load_company_news(cache_key: str) -> list[dict] | None:
    """Load company-news records from MongoDB. Returns ``None`` if not found."""
    return _load("company_news", cache_key)


# ── trading-decision store ────────────────────────────────────────────────────

def store_analyst_signals(signals: dict, run_id: str) -> None:
    """Persist analyst signals to MongoDB.

    Uses a delete-then-insert pattern so each ``run_id`` always reflects the
    latest results for that run (analogous to ``store_predictions`` in the
    NFL analytics example).

    Args:
        signals: Mapping of ticker -> {analyst_name -> signal_dict}.
        run_id:  Unique identifier for this hedge-fund run (e.g. a timestamp).
    """
    db = _get_db()
    if db is None:
        return
    try:
        collection = db["analyst_signals"]
        collection.delete_many({"run_id": run_id})
        records = [
            {
                "run_id": run_id,
                "ticker": ticker,
                "signals": ticker_signals,
                "created_at": _now(),
            }
            for ticker, ticker_signals in signals.items()
        ]
        if records:
            collection.insert_many(records)
        logger.info(
            "Stored analyst signals for run_id=%r (%d tickers).", run_id, len(records)
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to store analyst signals: %s", exc)


def store_trading_decisions(decisions: dict, run_id: str) -> None:
    """Persist portfolio-manager trading decisions to MongoDB.

    Uses the same delete-then-insert pattern as ``store_analyst_signals``.

    Args:
        decisions: Mapping of ticker -> {action, quantity, confidence, reasoning}.
        run_id:    Unique identifier for this hedge-fund run.
    """
    db = _get_db()
    if db is None:
        return
    try:
        collection = db["trading_decisions"]
        collection.delete_many({"run_id": run_id})
        records = [
            {
                "run_id": run_id,
                "ticker": ticker,
                "action": decision.get("action"),
                "quantity": decision.get("quantity"),
                "confidence": decision.get("confidence"),
                "reasoning": decision.get("reasoning"),
                "created_at": _now(),
            }
            for ticker, decision in decisions.items()
        ]
        if records:
            collection.insert_many(records)
        logger.info(
            "Stored trading decisions for run_id=%r (%d tickers).", run_id, len(records)
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to store trading decisions: %s", exc)
