"""Binance public market data pipeline (no API keys required)."""

from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import time
from datetime import datetime, timezone
from typing import Any

import aiohttp
import ccxt.async_support as ccxt
import pandas as pd

from indicators import add_indicators, swing_levels

log = logging.getLogger(__name__)

ANALYSIS_CANDLES = 100  # candles handed to the analyst
# EMA200 needs at least 200 closes; extra history lets the recursive averages converge.
HISTORY_CANDLES = 600
ORDER_BOOK_DEPTH = 100
QUOTE_ASSETS = ("USDT", "USDC", "FDUSD", "BTC", "ETH", "BNB")
# Binance's official host for public spot market data.
DEFAULT_SPOT_API_URL = "https://data-api.binance.vision"
# Coins that are not on Binance spot (EVAA, AKE, ...) come from Gate.io USDT perpetuals.
GATE_URL = "https://api.gateio.ws/api/v4/futures/usdt"
MOVER_MIN_VOLUME = 5_000_000  # USDT per 24h; thinner contracts are too easy to push around


class MarketDataError(RuntimeError):
    """Raised with a user-readable message when market data cannot be fetched."""


def normalize_symbol(raw: str) -> str:
    """Turn 'btcusdt', 'BTC-USDT', 'btc/usdt' or 'btc' into 'BTC/USDT'."""
    text = raw.strip().upper().replace("-", "/").replace("_", "/")
    if not re.fullmatch(r"[A-Z0-9]{2,20}(/[A-Z0-9]{2,10})?", text):
        raise MarketDataError(f"'{raw[:30]}' noto'g'ri juftlik nomi")
    if "/" in text:
        return text
    for quote in QUOTE_ASSETS:
        if text.endswith(quote) and len(text) - len(quote) >= 2:
            return f"{text[:-len(quote)]}/{quote}"
    return f"{text}/USDT"


def _num(value: Any, digits: int = 8) -> float | None:
    """Convert to a JSON-safe float rounded to `digits` significant figures."""
    if value is None:
        return None
    number = float(value)
    if not math.isfinite(number):
        return None
    return float(f"{number:.{digits}g}")


class BinanceDataClient:
    """Async wrapper around Binance spot and USD-M futures public endpoints."""

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None
        self._spot: ccxt.binance | None = None
        self._futures: ccxt.binanceusdm | None = None
        self._futures_retry_at = 0.0
        self._gate: tuple[float, dict[str, dict]] = (0.0, {})

    async def _gate_get(self, path: str, **params: Any) -> Any:
        try:
            async with self._session.get(f"{GATE_URL}{path}", params=params,
                                         timeout=aiohttp.ClientTimeout(total=15)) as response:
                response.raise_for_status()
                return await response.json()
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as exc:
            raise MarketDataError(f"Gate.io so'rovi bajarilmadi ({type(exc).__name__})") from exc

    async def gate_tickers(self) -> dict[str, dict]:
        """All USDT perpetuals on Gate.io, cached for a few seconds."""
        loaded, tickers = self._gate
        if tickers and time.monotonic() - loaded < 10:
            return tickers
        rows = await self._gate_get("/tickers")
        tickers = {
            row["contract"].replace("_", "/"): {
                "price": float(row.get("last") or 0),
                "change": float(row.get("change_percentage") or 0),
                "high": float(row.get("high_24h") or 0),
                "low": float(row.get("low_24h") or 0),
                "quote_volume": float(row.get("volume_24h_quote") or 0),
                "base_volume": float(row.get("volume_24h_base") or 0),
            }
            for row in rows
        }
        self._gate = (time.monotonic(), tickers)
        return tickers

    def external(self, symbol: str) -> bool:
        """True when the pair is not on Binance spot, so it is served by Gate.io."""
        return bool(self._spot and self._spot.markets) and symbol not in self._spot.markets

    async def _ohlcv(self, symbol: str, timeframe: str, limit: int = HISTORY_CANDLES) -> list[list[float]]:
        if not self.external(symbol):
            return await self._spot.fetch_ohlcv(symbol, timeframe, limit=limit)
        rows = await self._gate_get("/candlesticks", contract=symbol.replace("/", "_"),
                                    interval=timeframe, limit=limit)
        return [[int(r["t"]) * 1000, float(r["o"]), float(r["h"]), float(r["l"]), float(r["c"]), float(r["v"])]
                for r in rows]

    async def watchlist(self, symbols: tuple[str, ...]) -> list[dict]:
        await self.check_symbol("BTC/USDT")  # makes sure the spot markets are loaded
        spot = [s for s in symbols if not self.external(s)]
        try:
            tickers = await self._spot.fetch_tickers(spot) if spot else {}
        except ccxt.BaseError as exc:
            raise MarketDataError(f"Binance so'rovi bajarilmadi ({type(exc).__name__})") from exc
        gate = await self.gate_tickers() if len(spot) < len(symbols) else {}
        out = []
        for s in symbols:
            if s in tickers:
                out.append({"symbol": s, "price": tickers[s].get("last"), "change": tickers[s].get("percentage")})
            elif s in gate:
                out.append({"symbol": s, "price": gate[s]["price"], "change": gate[s]["change"]})
        return out

    async def movers(self, count: int = 8) -> list[dict]:
        """Liquid contracts that moved the most in 24 hours."""
        liquid = [(s, t) for s, t in (await self.gate_tickers()).items() if t["quote_volume"] >= MOVER_MIN_VOLUME]
        liquid.sort(key=lambda item: -abs(item[1]["change"]))
        return [{"symbol": s, "price": t["price"], "change": t["change"]} for s, t in liquid[:count]]

    async def __aenter__(self) -> "BinanceDataClient":
        # The threaded resolver avoids aiodns failures that occur on some Windows hosts.
        connector = aiohttp.TCPConnector(resolver=aiohttp.ThreadedResolver())
        self._session = aiohttp.ClientSession(connector=connector, trust_env=True)
        common = {"enableRateLimit": True, "timeout": 20_000, "session": self._session}
        self._spot = ccxt.binance({**common, "options": {"fetchMarkets": {"types": ["spot"]}}})
        base_url = os.getenv("BINANCE_SPOT_API_URL", "").strip().rstrip("/") or DEFAULT_SPOT_API_URL
        self._spot.urls["api"]["public"] = f"{base_url}/api/v3"
        self._futures = ccxt.binanceusdm(dict(common))
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        for exchange in (self._spot, self._futures):
            if exchange is not None:
                await exchange.close()
        if self._session is not None:
            await self._session.close()

    async def _candles(self, symbol: str, timeframe: str) -> tuple[pd.DataFrame, list[float] | None]:
        """Closed candles, plus the still-forming one (kept apart from the indicators)."""
        rows = await self._ohlcv(symbol, timeframe)
        df = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
        # Drop the still-forming candle so indicators do not repaint.
        duration_ms = self._spot.parse_timeframe(timeframe) * 1000
        closed = df["timestamp"] + duration_ms <= self._spot.milliseconds()
        forming = None
        if not closed.all():
            forming = [_num(v, 7) for v in df.loc[~closed, ["open", "high", "low", "close", "volume"]].iloc[-1]]
        df = df[closed].reset_index(drop=True)
        if len(df) < 35:
            raise MarketDataError(f"{symbol} has too little {timeframe} history to analyse")
        return df, forming

    @staticmethod
    def _summarize_timeframe(candles: tuple[pd.DataFrame, list[float] | None], price: float) -> dict[str, Any]:
        df, forming = candles
        enriched = add_indicators(df)
        last = enriched.iloc[-1]
        recent = enriched.tail(ANALYSIS_CANDLES)
        volume_sma = last["volume_sma_20"]
        return {
            "last_closed_candle_utc": datetime.fromtimestamp(last["timestamp"] / 1000, timezone.utc)
            .strftime("%Y-%m-%d %H:%M"),
            "close": _num(last["close"]),
            "indicators": {
                **{
                    name: _num(last[name], 6)
                    for name in (
                        "ema_20", "ema_50", "ema_200", "rsi_14", "macd", "macd_signal", "macd_hist",
                        "atr_14", "bb_upper", "bb_middle", "bb_lower", "volume_sma_20",
                    )
                },
                "relative_volume": _num(last["volume"] / volume_sma, 3) if volume_sma > 0 else None,
            },
            "range_high": _num(recent["high"].max()),
            "range_low": _num(recent["low"].min()),
            "swing_levels": swing_levels(recent, price),
            "forming_candle_ohlcv": forming,
            "candles_ohlcv_oldest_first": [
                [_num(v, 7) for v in row]
                for row in recent[["open", "high", "low", "close", "volume"]].itertuples(index=False)
            ],
        }

    async def _order_book(self, symbol: str) -> dict[str, Any]:
        if self.external(symbol):
            raw = await self._gate_get("/order_book", contract=symbol.replace("/", "_"), limit=ORDER_BOOK_DEPTH)
            book = {side: [[float(l["p"]), float(l["s"])] for l in raw[side]] for side in ("bids", "asks")}
        else:
            book = await self._spot.fetch_order_book(symbol, limit=ORDER_BOOK_DEPTH)
        if not book["bids"] or not book["asks"]:
            raise MarketDataError(f"The order book for {symbol} is empty")
        bid_volume = sum(level[1] for level in book["bids"])
        ask_volume = sum(level[1] for level in book["asks"])
        best_bid, best_ask = book["bids"][0][0], book["asks"][0][0]
        total = bid_volume + ask_volume
        return {
            "levels_per_side": ORDER_BOOK_DEPTH,
            "best_bid": _num(best_bid),
            "best_ask": _num(best_ask),
            "spread_pct": _num((best_ask - best_bid) / best_ask * 100, 4),
            "bid_volume": _num(bid_volume, 6),
            "ask_volume": _num(ask_volume, 6),
            "imbalance": _num((bid_volume - ask_volume) / total, 4) if total else None,
        }

    async def _funding(self, symbol: str) -> dict[str, Any] | None:
        """Perpetual funding rate. Optional: many spot pairs have no futures market."""
        if self.external(symbol):
            data = await self._gate_get(f"/contracts/{symbol.replace('/', '_')}")
            return {"rate_pct": _num(float(data["funding_rate"]) * 100, 5), "mark_price": _num(data.get("mark_price"))}
        if time.monotonic() < self._futures_retry_at:
            return None
        try:
            await self._futures.load_markets()
            base, quote = symbol.split("/")
            contract = f"{base}/{quote}:{quote}"
            if contract not in self._futures.markets:
                return None
            data = await self._futures.fetch_funding_rate(contract)
        except ccxt.BaseError as exc:
            if isinstance(exc, ccxt.NetworkError):
                self._futures_retry_at = time.monotonic() + 600
            log.warning("Funding rate unavailable for %s: %s", symbol, exc)
            return None
        rate = data.get("fundingRate")
        return {
            "rate_pct": _num(rate * 100, 5) if rate is not None else None,
            "mark_price": _num(data.get("markPrice")),
        }

    async def fetch_klines(self, raw_symbol: str, timeframe: str,
                           limit: int = HISTORY_CANDLES) -> tuple[str, list[list[float]]]:
        """(symbol, rows of [open time ms, o, h, l, c, v]) including the forming candle."""
        symbol = await self.check_symbol(raw_symbol)
        try:
            return symbol, await self._ohlcv(symbol, timeframe, limit)
        except ccxt.BaseError as exc:
            raise MarketDataError(f"Binance so'rovi bajarilmadi ({type(exc).__name__})") from exc

    async def check_symbol(self, raw_symbol: str) -> str:
        symbol = normalize_symbol(raw_symbol)
        try:
            await self._spot.load_markets()
        except ccxt.BaseError as exc:
            raise MarketDataError(f"Binance bilan aloqa yo'q ({type(exc).__name__})") from exc
        market = self._spot.markets.get(symbol)
        if market and market.get("active") is not False:
            return symbol
        if not market and symbol.endswith("/USDT") and symbol in await self.gate_tickers():
            return symbol
        raise MarketDataError(f"{symbol} Binance spotda ham, Gate.io futuresda ham topilmadi")

    async def fetch_funding(self, symbol: str) -> dict[str, Any] | None:
        return await self._funding(symbol)

    async def warm_up(self) -> None:
        """Load exchange metadata at startup so the first request is not slow."""
        for exchange in (self._spot, self._futures):
            try:
                await exchange.load_markets()
            except ccxt.BaseError as exc:
                if exchange is self._futures:
                    self._futures_retry_at = time.monotonic() + 600
                log.warning("Warm-up failed: %s", type(exc).__name__)

    async def fetch_price(self, symbol: str) -> float:
        if self.external(symbol):
            rows = await self._gate_get("/tickers", contract=symbol.replace("/", "_"))
            if not rows:
                raise MarketDataError(f"{symbol} narxini olib bo'lmadi")
            return float(rows[0]["last"])
        try:
            return float((await self._spot.fetch_ticker(symbol))["last"])
        except (ccxt.BaseError, TypeError) as exc:
            raise MarketDataError(f"{symbol} narxini olib bo'lmadi") from exc

    async def fetch_snapshot(self, raw_symbol: str, timeframes: tuple[str, ...]) -> dict[str, Any]:
        """Collect everything the analyst needs for one trading pair."""
        symbol = await self.check_symbol(raw_symbol)
        external = self.external(symbol)

        async def ticker_24h() -> dict[str, Any]:
            if not external:
                return await self._spot.fetch_ticker(symbol)
            t = (await self.gate_tickers())[symbol]
            return {"last": t["price"], "percentage": t["change"], "high": t["high"], "low": t["low"],
                    "baseVolume": t["base_volume"], "quoteVolume": t["quote_volume"]}

        try:
            ticker, book, funding, *frames = await asyncio.gather(
                ticker_24h(),
                self._order_book(symbol),
                self._funding(symbol),
                *(self._candles(symbol, tf) for tf in timeframes),
            )
        except ccxt.BaseError as exc:
            log.error("Binance request failed for %s: %s", symbol, exc)
            raise MarketDataError(f"Binance so'rovi bajarilmadi ({type(exc).__name__})") from exc

        price = ticker.get("last")
        if not price:
            raise MarketDataError(f"Binance returned no price for {symbol}")

        snapshot = {
            "symbol": symbol,
            "fetched_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            "current_price": _num(price),
            "ticker_24h": {
                "change_pct": _num(ticker.get("percentage"), 4),
                "high": _num(ticker.get("high")),
                "low": _num(ticker.get("low")),
                "base_volume": _num(ticker.get("baseVolume"), 6),
                "quote_volume": _num(ticker.get("quoteVolume"), 6),
                "vwap": _num(ticker.get("vwap")),
            },
            "funding": funding,
            "order_book": book,
            "timeframes": {tf: self._summarize_timeframe(c, price) for tf, c in zip(timeframes, frames)},
            "source": "Gate.io USDT perpetual" if external else "Binance spot",
        }
        if symbol != "BTC/USDT":  # altcoins mostly follow bitcoin
            try:
                btc = add_indicators((await self._candles("BTC/USDT", "1h"))[0]).iloc[-1]
                snapshot["bitcoin_context_1h"] = {
                    name: _num(btc[name], 6) for name in ("close", "ema_20", "ema_50", "ema_200", "rsi_14", "macd_hist")
                }
            except (ccxt.BaseError, MarketDataError) as exc:
                log.warning("Bitcoin context unavailable: %s", exc)
        return snapshot
