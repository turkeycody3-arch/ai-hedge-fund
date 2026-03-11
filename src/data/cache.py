class Cache:
    """In-memory cache for API responses.

    When ``MONGODB_URI`` is set, each ``get_*`` call also checks MongoDB on a
    cache miss (populating the in-memory layer for subsequent lookups), and
    each ``set_*`` call persists the merged data to MongoDB so it survives
    process restarts.
    """

    def __init__(self):
        self._prices_cache: dict[str, list[dict[str, any]]] = {}
        self._financial_metrics_cache: dict[str, list[dict[str, any]]] = {}
        self._line_items_cache: dict[str, list[dict[str, any]]] = {}
        self._insider_trades_cache: dict[str, list[dict[str, any]]] = {}
        self._company_news_cache: dict[str, list[dict[str, any]]] = {}

    def _merge_data(self, existing: list[dict] | None, new_data: list[dict], key_field: str) -> list[dict]:
        """Merge existing and new data, avoiding duplicates based on a key field."""
        if not existing:
            return new_data

        # Create a set of existing keys for O(1) lookup
        existing_keys = {item[key_field] for item in existing}

        # Only add items that don't exist yet
        merged = existing.copy()
        merged.extend([item for item in new_data if item[key_field] not in existing_keys])
        return merged

    # ── prices ──────────────────────────────────────────────────────────────

    def get_prices(self, ticker: str) -> list[dict[str, any]] | None:
        """Get cached price data if available."""
        if data := self._prices_cache.get(ticker):
            return data
        from src.data.mongo import load_prices
        if (mongo_data := load_prices(ticker)) is not None:
            self._prices_cache[ticker] = mongo_data
            return mongo_data
        return None

    def set_prices(self, ticker: str, data: list[dict[str, any]]):
        """Append new price data to cache and persist to MongoDB."""
        self._prices_cache[ticker] = self._merge_data(self._prices_cache.get(ticker), data, key_field="time")
        from src.data.mongo import store_prices
        store_prices(ticker, self._prices_cache[ticker])

    # ── financial metrics ────────────────────────────────────────────────────

    def get_financial_metrics(self, ticker: str) -> list[dict[str, any]]:
        """Get cached financial metrics if available."""
        if data := self._financial_metrics_cache.get(ticker):
            return data
        from src.data.mongo import load_financial_metrics
        if (mongo_data := load_financial_metrics(ticker)) is not None:
            self._financial_metrics_cache[ticker] = mongo_data
            return mongo_data
        return None

    def set_financial_metrics(self, ticker: str, data: list[dict[str, any]]):
        """Append new financial metrics to cache and persist to MongoDB."""
        self._financial_metrics_cache[ticker] = self._merge_data(self._financial_metrics_cache.get(ticker), data, key_field="report_period")
        from src.data.mongo import store_financial_metrics
        store_financial_metrics(ticker, self._financial_metrics_cache[ticker])

    # ── line items ───────────────────────────────────────────────────────────

    def get_line_items(self, ticker: str) -> list[dict[str, any]] | None:
        """Get cached line items if available."""
        if data := self._line_items_cache.get(ticker):
            return data
        from src.data.mongo import load_line_items
        if (mongo_data := load_line_items(ticker)) is not None:
            self._line_items_cache[ticker] = mongo_data
            return mongo_data
        return None

    def set_line_items(self, ticker: str, data: list[dict[str, any]]):
        """Append new line items to cache and persist to MongoDB."""
        self._line_items_cache[ticker] = self._merge_data(self._line_items_cache.get(ticker), data, key_field="report_period")
        from src.data.mongo import store_line_items
        store_line_items(ticker, self._line_items_cache[ticker])

    # ── insider trades ───────────────────────────────────────────────────────

    def get_insider_trades(self, ticker: str) -> list[dict[str, any]] | None:
        """Get cached insider trades if available."""
        if data := self._insider_trades_cache.get(ticker):
            return data
        from src.data.mongo import load_insider_trades
        if (mongo_data := load_insider_trades(ticker)) is not None:
            self._insider_trades_cache[ticker] = mongo_data
            return mongo_data
        return None

    def set_insider_trades(self, ticker: str, data: list[dict[str, any]]):
        """Append new insider trades to cache and persist to MongoDB."""
        self._insider_trades_cache[ticker] = self._merge_data(self._insider_trades_cache.get(ticker), data, key_field="filing_date")
        from src.data.mongo import store_insider_trades
        store_insider_trades(ticker, self._insider_trades_cache[ticker])

    # ── company news ─────────────────────────────────────────────────────────

    def get_company_news(self, ticker: str) -> list[dict[str, any]] | None:
        """Get cached company news if available."""
        if data := self._company_news_cache.get(ticker):
            return data
        from src.data.mongo import load_company_news
        if (mongo_data := load_company_news(ticker)) is not None:
            self._company_news_cache[ticker] = mongo_data
            return mongo_data
        return None

    def set_company_news(self, ticker: str, data: list[dict[str, any]]):
        """Append new company news to cache and persist to MongoDB."""
        self._company_news_cache[ticker] = self._merge_data(self._company_news_cache.get(ticker), data, key_field="date")
        from src.data.mongo import store_company_news
        store_company_news(ticker, self._company_news_cache[ticker])


# Global cache instance
_cache = Cache()


def get_cache() -> Cache:
    """Get the global cache instance."""
    return _cache
