"""
MongoDB-backed persistent store for financial data.

Provides upsert-based storage for prices, financial metrics, line items,
insider trades, and company news — supplementing the in-memory Cache so
data survives across process restarts.

Set MONGODB_URI in the environment to point at your MongoDB instance
(defaults to mongodb://localhost:27017/).
"""

import os
import logging
from typing import Any

logger = logging.getLogger(__name__)

try:
    from pymongo import MongoClient, ASCENDING
    from pymongo.errors import ConnectionFailure, OperationFailure

    _PYMONGO_AVAILABLE = True
except ImportError:  # pragma: no cover
    _PYMONGO_AVAILABLE = False


class MongoStore:
    """
    Persistent store for financial data backed by MongoDB.

    All collections use upsert semantics keyed on natural identifiers so
    re-running a pipeline never creates duplicate documents.

    If MongoDB is unavailable (import missing or connection fails) every
    method silently returns ``None`` / empty lists so the application
    continues to function with only the in-memory cache.
    """

    def __init__(self, uri: str | None = None, db_name: str = "ai_hedge_fund"):
        self._db = None
        if not _PYMONGO_AVAILABLE:
            logger.warning("pymongo is not installed; MongoDB persistence is disabled.")
            return

        uri = uri or os.getenv("MONGODB_URI", "mongodb://localhost:27017/")
        try:
            client = MongoClient(uri, serverSelectionTimeoutMS=3000)
            # Verify connection is reachable
            client.admin.command("ping")
            self._db = client[db_name]
            self._ensure_indexes()
            logger.info("Connected to MongoDB at %s (db=%s)", uri, db_name)
        except (ConnectionFailure, OperationFailure, Exception) as exc:
            logger.warning("MongoDB unavailable (%s); persistence disabled.", exc)
            self._db = None

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @property
    def _available(self) -> bool:
        return self._db is not None

    def _ensure_indexes(self) -> None:
        """Create sparse unique indexes for natural keys on each collection."""
        # prices: (cache_key, time)
        self._db["prices"].create_index(
            [("_cache_key", ASCENDING), ("time", ASCENDING)],
            unique=True,
            sparse=True,
        )
        # financial_metrics: (cache_key, report_period)
        self._db["financial_metrics"].create_index(
            [("_cache_key", ASCENDING), ("report_period", ASCENDING)],
            unique=True,
            sparse=True,
        )
        # line_items: (ticker, report_period, period)
        self._db["line_items"].create_index(
            [("ticker", ASCENDING), ("report_period", ASCENDING), ("period", ASCENDING)],
            unique=True,
            sparse=True,
        )
        # insider_trades: (cache_key, filing_date, transaction_date, name)
        self._db["insider_trades"].create_index(
            [("_cache_key", ASCENDING), ("filing_date", ASCENDING)],
            sparse=True,
        )
        # company_news: (ticker, url)
        self._db["company_news"].create_index(
            [("ticker", ASCENDING), ("url", ASCENDING)],
            unique=True,
            sparse=True,
        )

    # ------------------------------------------------------------------
    # Prices
    # ------------------------------------------------------------------

    def get_prices(self, cache_key: str) -> list[dict[str, Any]] | None:
        """Return stored price records for *cache_key*, or ``None`` if absent."""
        if not self._available:
            return None
        try:
            docs = list(self._db["prices"].find({"_cache_key": cache_key}, {"_id": 0, "_cache_key": 0}))
            return docs if docs else None
        except Exception as exc:
            logger.warning("MongoDB get_prices failed: %s", exc)
            return None

    def set_prices(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        """Upsert price records for *cache_key*."""
        if not self._available or not data:
            return
        try:
            collection = self._db["prices"]
            for record in data:
                doc = {**record, "_cache_key": cache_key}
                collection.update_one(
                    {"_cache_key": cache_key, "time": record["time"]},
                    {"$set": doc},
                    upsert=True,
                )
            logger.debug("Stored %d price records (key=%s).", len(data), cache_key)
        except Exception as exc:
            logger.warning("MongoDB set_prices failed: %s", exc)

    # ------------------------------------------------------------------
    # Financial metrics
    # ------------------------------------------------------------------

    def get_financial_metrics(self, cache_key: str) -> list[dict[str, Any]] | None:
        """Return stored financial metrics for *cache_key*, or ``None``."""
        if not self._available:
            return None
        try:
            docs = list(self._db["financial_metrics"].find({"_cache_key": cache_key}, {"_id": 0, "_cache_key": 0}))
            return docs if docs else None
        except Exception as exc:
            logger.warning("MongoDB get_financial_metrics failed: %s", exc)
            return None

    def set_financial_metrics(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        """Upsert financial metric records keyed on (cache_key, report_period)."""
        if not self._available or not data:
            return
        try:
            collection = self._db["financial_metrics"]
            for record in data:
                doc = {**record, "_cache_key": cache_key}
                collection.update_one(
                    {"_cache_key": cache_key, "report_period": record["report_period"]},
                    {"$set": doc},
                    upsert=True,
                )
            logger.debug("Stored %d financial metric records (key=%s).", len(data), cache_key)
        except Exception as exc:
            logger.warning("MongoDB set_financial_metrics failed: %s", exc)

    # ------------------------------------------------------------------
    # Line items
    # ------------------------------------------------------------------

    def get_line_items(self, cache_key: str) -> list[dict[str, Any]] | None:
        """Return stored line items for *cache_key*, or ``None``."""
        if not self._available:
            return None
        try:
            docs = list(self._db["line_items"].find({"_cache_key": cache_key}, {"_id": 0, "_cache_key": 0}))
            return docs if docs else None
        except Exception as exc:
            logger.warning("MongoDB get_line_items failed: %s", exc)
            return None

    def set_line_items(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        """Upsert line item records keyed on (ticker, report_period, period)."""
        if not self._available or not data:
            return
        try:
            collection = self._db["line_items"]
            for record in data:
                doc = {**record, "_cache_key": cache_key}
                collection.update_one(
                    {
                        "_cache_key": cache_key,
                        "ticker": record["ticker"],
                        "report_period": record["report_period"],
                        "period": record["period"],
                    },
                    {"$set": doc},
                    upsert=True,
                )
            logger.debug("Stored %d line item records (key=%s).", len(data), cache_key)
        except Exception as exc:
            logger.warning("MongoDB set_line_items failed: %s", exc)

    # ------------------------------------------------------------------
    # Insider trades
    # ------------------------------------------------------------------

    def get_insider_trades(self, cache_key: str) -> list[dict[str, Any]] | None:
        """Return stored insider trades for *cache_key*, or ``None``."""
        if not self._available:
            return None
        try:
            docs = list(self._db["insider_trades"].find({"_cache_key": cache_key}, {"_id": 0, "_cache_key": 0}))
            return docs if docs else None
        except Exception as exc:
            logger.warning("MongoDB get_insider_trades failed: %s", exc)
            return None

    def set_insider_trades(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        """Upsert insider trade records keyed on (cache_key, filing_date, name)."""
        if not self._available or not data:
            return
        try:
            collection = self._db["insider_trades"]
            for record in data:
                doc = {**record, "_cache_key": cache_key}
                collection.update_one(
                    {
                        "_cache_key": cache_key,
                        "filing_date": record.get("filing_date"),
                        "name": record.get("name"),
                        "transaction_date": record.get("transaction_date"),
                    },
                    {"$set": doc},
                    upsert=True,
                )
            logger.debug("Stored %d insider trade records (key=%s).", len(data), cache_key)
        except Exception as exc:
            logger.warning("MongoDB set_insider_trades failed: %s", exc)

    # ------------------------------------------------------------------
    # Company news
    # ------------------------------------------------------------------

    def get_company_news(self, cache_key: str) -> list[dict[str, Any]] | None:
        """Return stored company news for *cache_key*, or ``None``."""
        if not self._available:
            return None
        try:
            docs = list(self._db["company_news"].find({"_cache_key": cache_key}, {"_id": 0, "_cache_key": 0}))
            return docs if docs else None
        except Exception as exc:
            logger.warning("MongoDB get_company_news failed: %s", exc)
            return None

    def set_company_news(self, cache_key: str, data: list[dict[str, Any]]) -> None:
        """Upsert news records keyed on (ticker, url)."""
        if not self._available or not data:
            return
        try:
            collection = self._db["company_news"]
            for record in data:
                doc = {**record, "_cache_key": cache_key}
                collection.update_one(
                    {"ticker": record["ticker"], "url": record["url"]},
                    {"$set": doc},
                    upsert=True,
                )
            logger.debug("Stored %d news records (key=%s).", len(data), cache_key)
        except Exception as exc:
            logger.warning("MongoDB set_company_news failed: %s", exc)


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

_mongo_store: MongoStore | None = None


def get_mongo_store() -> MongoStore:
    """Return the module-level :class:`MongoStore` singleton."""
    global _mongo_store
    if _mongo_store is None:
        _mongo_store = MongoStore()
    return _mongo_store
