"""Server-side live Binance stream: prices for open trades and candle closes for auto-watch."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Awaitable, Callable

import websockets

log = logging.getLogger(__name__)

# The first host serves public market data only; the second is the general stream host.
STREAM_HOSTS = ("wss://data-stream.binance.vision", "wss://stream.binance.com:9443")


def stream_name(symbol: str) -> str:
    return symbol.replace("/", "").lower()


class BinanceStream:
    def __init__(
        self,
        wanted: Callable[[], set[str]],
        on_price: Callable[[str, float], Awaitable[None]],
        on_candle_close: Callable[[str, str], None],
    ) -> None:
        self._wanted = wanted  # returns stream names such as "btcusdt@aggTrade"
        self._on_price = on_price
        self._on_candle_close = on_candle_close
        self.prices: dict[str, float] = {}

    async def handle(self, data: dict, symbols: dict[str, str]) -> None:
        symbol = symbols.get(data.get("s", ""))
        if not symbol:
            return
        if data.get("e") == "aggTrade":
            self.prices[symbol] = price = float(data["p"])
            await self._on_price(symbol, price)
        elif data.get("e") == "kline" and data["k"]["x"]:
            self._on_candle_close(symbol, data["k"]["i"])

    async def run(self, known_symbols: Callable[[], set[str]]) -> None:
        host = 0
        while True:
            streams = self._wanted()
            if not streams:
                await asyncio.sleep(1)
                continue
            url = f"{STREAM_HOSTS[host]}/stream?streams={'/'.join(sorted(streams))}"
            try:
                async with websockets.connect(url, open_timeout=10) as socket:
                    log.info("Live stream connected: %s", ", ".join(sorted(streams)))
                    while self._wanted() == streams:  # reconnect when the subscriptions change
                        try:
                            raw = await asyncio.wait_for(socket.recv(), timeout=1)
                        except asyncio.TimeoutError:
                            continue
                        symbols = {s.replace("/", ""): s for s in known_symbols()}
                        try:
                            await self.handle(json.loads(raw)["data"], symbols)
                        except Exception:
                            log.exception("Failed to process a stream message")
            except (OSError, asyncio.TimeoutError, websockets.WebSocketException) as exc:
                log.warning("Live stream lost (%s); reconnecting", type(exc).__name__)
                host = (host + 1) % len(STREAM_HOSTS)
                await asyncio.sleep(3)
