"""
MongoDB persistence layer for the AI Hedge Fund.

Mirrors the upsert-for-data / versioned-replace-for-signals patterns from
the project's NFL analytics reference implementation and adapts them to the
hedge fund domain:

  - Financial market data (prices, metrics, line items, insider trades, news)
    are stored with upsert semantics so incremental fetches never duplicate rows.

  - Analyst signals and backtest results are stored with versioned-replace
    semantics: all documents for a given run_id are deleted before the new
    batch is inserted, keeping the collection clean.

Environment variable:
    MONGODB_URI  – MongoDB connection string (default: mongodb://localhost:27017/)
"""

from __future__ import annotations

import os
from typing import Any

import pandas as pd
from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection

# ---------------------------------------------------------------------------
# Connection
# ---------------------------------------------------------------------------

MONGO_URI: str = os.getenv("MONGODB_URI", "mongodb://localhost:27017/")
_client: MongoClient | None = None


def _get_client() -> MongoClient:
    """Return (and lazily create) the shared MongoClient."""
    global _client
    if _client is None:
        _client = MongoClient(MONGO_URI)
    return _client


def get_db(db_name: str = "hedge_fund_analytics"):
    """Return the target database."""
    return _get_client()[db_name]


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _upsert_records(
    collection: Collection,
    records: list[dict[str, Any]],
    filter_keys: list[str],
) -> int:
    """
    Bulk-upsert *records* into *collection*.

    Each document is matched by the compound key defined by *filter_keys*.
    Returns the number of documents processed.
    """
    if not records:
        return 0

    ops = [
        UpdateOne(
            {k: rec[k] for k in filter_keys},
            {"$set": rec},
            upsert=True,
        )
        for rec in records
        if all(k in rec for k in filter_keys)
    ]
    if ops:
        collection.bulk_write(ops, ordered=False)
    return len(ops)


def _df_to_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a DataFrame to a list of plain dicts, coercing NaN → None."""
    return df.where(pd.notnull(df), None).to_dict("records")


# ---------------------------------------------------------------------------
# Market-data stores  (upsert by natural key)
# ---------------------------------------------------------------------------

def store_prices(prices_df: pd.DataFrame, db_name: str = "hedge_fund_analytics") -> None:
    """
    Upsert daily price bars.

    Expected columns: ticker, time, open, high, low, close, volume.
    Natural key: (ticker, time).
    """
    records = _df_to_records(prices_df)
    n = _upsert_records(get_db(db_name)["prices"], records, ["ticker", "time"])
    print(f"Stored {n} price records in MongoDB.")


def store_financial_metrics(
    metrics_df: pd.DataFrame,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Upsert financial metrics (P/E, margins, growth rates, …).

    Expected columns: ticker, report_period, period (+ metric fields).
    Natural key: (ticker, report_period, period).
    """
    records = _df_to_records(metrics_df)
    n = _upsert_records(
        get_db(db_name)["financial_metrics"],
        records,
        ["ticker", "report_period", "period"],
    )
    print(f"Stored {n} financial metric records in MongoDB.")


def store_line_items(
    line_items_df: pd.DataFrame,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Upsert financial statement line items.

    Expected columns: ticker, report_period, period (+ line-item fields).
    Natural key: (ticker, report_period, period).
    """
    records = _df_to_records(line_items_df)
    n = _upsert_records(
        get_db(db_name)["line_items"],
        records,
        ["ticker", "report_period", "period"],
    )
    print(f"Stored {n} line-item records in MongoDB.")


def store_insider_trades(
    trades_df: pd.DataFrame,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Upsert insider-trade filings.

    Expected columns: ticker, filing_date (+ trade detail fields).
    Natural key: (ticker, filing_date).
    """
    records = _df_to_records(trades_df)
    n = _upsert_records(
        get_db(db_name)["insider_trades"],
        records,
        ["ticker", "filing_date"],
    )
    print(f"Stored {n} insider-trade records in MongoDB.")


def store_company_news(
    news_df: pd.DataFrame,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Upsert company news articles.

    Expected columns: ticker, url (+ title, source, date, sentiment, …).
    Natural key: (ticker, url) – URLs are globally unique per article.
    """
    records = _df_to_records(news_df)
    n = _upsert_records(
        get_db(db_name)["company_news"],
        records,
        ["ticker", "url"],
    )
    print(f"Stored {n} company-news records in MongoDB.")


# ---------------------------------------------------------------------------
# Signal / result stores  (versioned replace, mirrors store_predictions)
# ---------------------------------------------------------------------------

def store_analyst_signals(
    signals_df: pd.DataFrame,
    run_id: str,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Replace analyst signals for a given *run_id*.

    All existing documents with the same run_id are deleted before the new
    batch is inserted (same pattern as store_predictions in the reference code).

    Expected columns: ticker, agent_name, signal, confidence, reasoning, …
    The run_id and created_at timestamp are injected automatically.
    """
    collection = get_db(db_name)["analyst_signals"]
    collection.delete_many({"run_id": run_id})

    records = _df_to_records(signals_df)
    for rec in records:
        rec["run_id"] = run_id
        rec["created_at"] = pd.Timestamp.now()

    if records:
        collection.insert_many(records)
    print(f"Stored {len(records)} analyst signals for run_id='{run_id}'.")


def store_backtest_results(
    results_df: pd.DataFrame,
    run_id: str,
    db_name: str = "hedge_fund_analytics",
) -> None:
    """
    Replace backtest results for a given *run_id*.

    All existing documents with the same run_id are deleted before the new
    batch is inserted.

    Expected columns: ticker, date, portfolio_value, returns, sharpe_ratio, …
    The run_id and created_at timestamp are injected automatically.
    """
    collection = get_db(db_name)["backtest_results"]
    collection.delete_many({"run_id": run_id})

    records = _df_to_records(results_df)
    for rec in records:
        rec["run_id"] = run_id
        rec["created_at"] = pd.Timestamp.now()

    if records:
        collection.insert_many(records)
    print(f"Stored {len(records)} backtest result records for run_id='{run_id}'.")


# ---------------------------------------------------------------------------
# Convenience: store from list[dict] or list[Pydantic models]
# ---------------------------------------------------------------------------

def store_prices_from_dicts(
    ticker: str,
    prices: list[dict[str, Any]],
    db_name: str = "hedge_fund_analytics",
) -> None:
    """Store a list of price dicts (as returned by the API layer) for *ticker*."""
    if not prices:
        return
    df = pd.DataFrame([{"ticker": ticker, **p} for p in prices])
    store_prices(df, db_name=db_name)


def store_financial_metrics_from_dicts(
    metrics: list[dict[str, Any]],
    db_name: str = "hedge_fund_analytics",
) -> None:
    """Store a list of financial metric dicts (each must include 'ticker')."""
    if not metrics:
        return
    store_financial_metrics(pd.DataFrame(metrics), db_name=db_name)


def store_insider_trades_from_dicts(
    trades: list[dict[str, Any]],
    db_name: str = "hedge_fund_analytics",
) -> None:
    """Store a list of insider trade dicts (each must include 'ticker')."""
    if not trades:
        return
    store_insider_trades(pd.DataFrame(trades), db_name=db_name)


def store_company_news_from_dicts(
    news: list[dict[str, Any]],
    db_name: str = "hedge_fund_analytics",
) -> None:
    """Store a list of news dicts (each must include 'ticker')."""
    if not news:
        return
    store_company_news(pd.DataFrame(news), db_name=db_name)
