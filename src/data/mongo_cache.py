"""
MongoDB-backed persistent cache for AI hedge fund financial data.

Mirrors the in-memory Cache interface so it can be used as a drop-in
replacement. Set the MONGODB_URI environment variable to enable it;
the cache.get_cache() factory will return a MongoCache automatically.

Persistence patterns follow the same conventions as the project's shared
MongoDB snippets:
  - Per-record upsert (update_one + upsert=True) for prices, metrics,
    insider trades, and company news.
  - Delete-then-bulk-insert for line items (no natural unique key).
"""

import os
from typing import Any

from pymongo import MongoClient, UpdateOne
from pymongo.collection import Collection
from pymongo.errors import PyMongoError

MONGO_URI = os.getenv("MONGODB_URI", "mongodb://localhost:27017/")
DB_NAME = "ai_hedge_fund"


class MongoCache:
    """Persistent cache backed by MongoDB.

    Uses the same get_*/set_* interface as the in-memory Cache class so
    the rest of the codebase requires no changes.
    """

    def __init__(self, uri: str = MONGO_URI, db_name: str = DB_NAME):
        self._client = MongoClient(uri, serverSelectionTimeoutMS=5000)
        db = self._client[db_name]

        self._prices: Collection = db["prices"]
        self._financial_metrics: Collection = db["financial_metrics"]
        self._line_items: Collection = db["line_items"]
        self._insider_trades: Collection = db["insider_trades"]
        self._company_news: Collection = db["company_news"]

        self._ensure_indexes()

    # ------------------------------------------------------------------
    # Index setup
    # ------------------------------------------------------------------

    def _ensure_indexes(self) -> None:
        """Create sparse unique indexes for fast lookups and upserts."""
        try:
            self._prices.create_index([("cache_key", 1), ("time", 1)], unique=True)
            self._financial_metrics.create_index(
                [("cache_key", 1), ("ticker", 1), ("report_period", 1), ("period", 1)],
                unique=True,
            )
            self._insider_trades.create_index(
                [("cache_key", 1), ("ticker", 1), ("filing_date", 1), ("name", 1)],
                unique=True,
            )
            self._company_news.create_index(
                [("cache_key", 1), ("ticker", 1), ("url", 1)], unique=True
            )
            # line_items uses delete+insert so no uniqueness constraint needed
            self._line_items.create_index([("cache_key", 1)])
        except PyMongoError:
            pass  # Indexes may already exist; non-fatal.

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _strip_id(docs: list[dict]) -> list[dict]:
        """Remove MongoDB's _id field before returning records."""
        for doc in docs:
            doc.pop("_id", None)
        return docs

    def _upsert_records(
        self,
        collection: Collection,
        cache_key: str,
        records: list[dict[str, Any]],
        unique_fields: list[str],
    ) -> None:
        """Upsert each record individually using bulk_write for efficiency.

        Mirrors the store_games_to_mongo pattern:
            collection.update_one(filter, {"$set": record}, upsert=True)
        """
        if not records:
            return
        ops = []
        for record in records:
            doc = {"cache_key": cache_key, **record}
            flt = {"cache_key": cache_key}
            for field in unique_fields:
                flt[field] = record.get(field)
            ops.append(UpdateOne(flt, {"$set": doc}, upsert=True))
        collection.bulk_write(ops, ordered=False)

    def _replace_records(
        self,
        collection: Collection,
        cache_key: str,
        records: list[dict[str, Any]],
    ) -> None:
        """Delete existing records for cache_key then bulk-insert new ones.

        Mirrors the store_predictions pattern:
            collection.delete_many({"model_version": model_version})
            collection.insert_many(records)
        """
        if not records:
            return
        collection.delete_many({"cache_key": cache_key})
        docs = [{"cache_key": cache_key, **rec} for rec in records]
        collection.insert_many(docs, ordered=False)

    # ------------------------------------------------------------------
    # Prices
    # ------------------------------------------------------------------

    def get_prices(self, cache_key: str) -> list[dict[str, Any]] | None:
        docs = list(self._prices.find({"cache_key": cache_key}))
        return self._strip_id(docs) if docs else None

    def set_prices(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        self._upsert_records(self._prices, cache_key, data, unique_fields=["time"])

    # ------------------------------------------------------------------
    # Financial metrics
    # ------------------------------------------------------------------

    def get_financial_metrics(self, cache_key: str) -> list[dict[str, Any]] | None:
        docs = list(self._financial_metrics.find({"cache_key": cache_key}))
        return self._strip_id(docs) if docs else None

    def set_financial_metrics(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        self._upsert_records(
            self._financial_metrics,
            cache_key,
            data,
            unique_fields=["ticker", "report_period", "period"],
        )

    # ------------------------------------------------------------------
    # Line items  (no stable unique key → delete + reinsert)
    # ------------------------------------------------------------------

    def get_line_items(self, cache_key: str) -> list[dict[str, Any]] | None:
        docs = list(self._line_items.find({"cache_key": cache_key}))
        return self._strip_id(docs) if docs else None

    def set_line_items(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        self._replace_records(self._line_items, cache_key, data)

    # ------------------------------------------------------------------
    # Insider trades
    # ------------------------------------------------------------------

    def get_insider_trades(self, cache_key: str) -> list[dict[str, Any]] | None:
        docs = list(self._insider_trades.find({"cache_key": cache_key}))
        return self._strip_id(docs) if docs else None

    def set_insider_trades(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        self._upsert_records(
            self._insider_trades,
            cache_key,
            data,
            unique_fields=["ticker", "filing_date", "name"],
        )

    # ------------------------------------------------------------------
    # Company news
    # ------------------------------------------------------------------

    def get_company_news(self, cache_key: str) -> list[dict[str, Any]] | None:
        docs = list(self._company_news.find({"cache_key": cache_key}))
        return self._strip_id(docs) if docs else None

    def set_company_news(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        self._upsert_records(
            self._company_news,
            cache_key,
            data,
            unique_fields=["ticker", "url"],
        )

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def close(self) -> None:
        """Close the MongoDB connection."""
        self._client.close()
