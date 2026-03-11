"""
MongoDB integration for the AI hedge fund.

Provides connection setup and storage helpers for:
- Market price data (OHLCV) keyed by (ticker, date)
- Analyst signals and trading decisions keyed by run_id
"""

import os
import pandas as pd
from datetime import datetime, timezone
from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError

MONGO_URI = os.getenv("MONGODB_URI", "mongodb://localhost:27017/")

_client: MongoClient | None = None


def get_client() -> MongoClient:
    """Return a lazily-initialised MongoClient (singleton per process)."""
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI)
    return _client


def get_db(db_name: str = "hedge_fund"):
    """Return a database handle."""
    return get_client()[db_name]


# ---------------------------------------------------------------------------
# Market data storage
# ---------------------------------------------------------------------------

def store_market_prices(prices_df: pd.DataFrame, db_name: str = "hedge_fund") -> int:
    """Upsert OHLCV price rows into the *market_prices* collection.

    Each row must have at minimum the columns ``ticker`` and ``date``.
    The combination (ticker, date) is used as the upsert key so that
    re-running a data fetch never produces duplicates.

    Args:
        prices_df: DataFrame with columns including ``ticker`` and ``date``.
        db_name:   Target MongoDB database name.

    Returns:
        Number of documents matched or inserted.
    """
    if prices_df.empty:
        return 0

    collection = get_db(db_name)["market_prices"]
    records = prices_df.to_dict("records")

    operations = [
        UpdateOne(
            {"ticker": rec["ticker"], "date": rec["date"]},
            {"$set": rec},
            upsert=True,
        )
        for rec in records
    ]

    result = collection.bulk_write(operations, ordered=False)
    total = result.matched_count + result.upserted_count
    print(f"Stored {total} market price records in MongoDB.")
    return total


# ---------------------------------------------------------------------------
# Analyst signals storage
# ---------------------------------------------------------------------------

def store_analyst_signals(
    signals: dict,
    run_id: str,
    model_version: str = "1.0",
    db_name: str = "hedge_fund",
) -> int:
    """Persist analyst signals produced by a hedge-fund run.

    Replaces any existing signals for the same *run_id* to keep the
    collection idempotent when a run is replayed.

    Args:
        signals:       Dict of ``{analyst_name: {ticker: signal_dict}}``,
                       as returned by ``run_hedge_fund``.
        run_id:        A unique identifier for the hedge-fund run
                       (e.g. ``"2026-03-11T13:00:00Z"``).
        model_version: Label for the LLM / pipeline version.
        db_name:       Target MongoDB database name.

    Returns:
        Number of documents inserted.
    """
    collection = get_db(db_name)["analyst_signals"]
    collection.delete_many({"run_id": run_id})

    records = []
    for analyst, ticker_signals in signals.items():
        for ticker, signal in ticker_signals.items():
            records.append(
                {
                    "run_id": run_id,
                    "analyst": analyst,
                    "ticker": ticker,
                    "signal": signal,
                    "model_version": model_version,
                    "created_at": datetime.now(tz=timezone.utc),
                }
            )

    if records:
        collection.insert_many(records)

    print(f"Stored {len(records)} analyst signals for run '{run_id}'.")
    return len(records)


# ---------------------------------------------------------------------------
# Trading decisions storage
# ---------------------------------------------------------------------------

def store_trading_decisions(
    decisions: dict,
    run_id: str,
    model_version: str = "1.0",
    db_name: str = "hedge_fund",
) -> int:
    """Persist the portfolio manager's trading decisions for a run.

    Replaces any existing decisions for the same *run_id*.

    Args:
        decisions:     Dict of ``{ticker: decision_dict}`` as returned by
                       ``parse_hedge_fund_response``.
        run_id:        Unique identifier for the hedge-fund run.
        model_version: Label for the LLM / pipeline version.
        db_name:       Target MongoDB database name.

    Returns:
        Number of documents inserted.
    """
    collection = get_db(db_name)["trading_decisions"]
    collection.delete_many({"run_id": run_id})

    records = [
        {
            "run_id": run_id,
            "ticker": ticker,
            "decision": decision,
            "model_version": model_version,
            "created_at": datetime.now(tz=timezone.utc),
        }
        for ticker, decision in (decisions or {}).items()
    ]

    if records:
        collection.insert_many(records)

    print(f"Stored {len(records)} trading decisions for run '{run_id}'.")
    return len(records)
