"""Paper trading simulator and Binance Futures TESTNET execution. No real-money trading exists here."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import ccxt.async_support as ccxt

log = logging.getLogger(__name__)

START_BALANCE = 10_000.0
FEE_RATE = 0.0004  # per side
LEVERAGE = 5
MAX_OPEN = 3
MAX_DAILY_LOSS_PCT = 5.0
AUTO_MIN_CONFIDENCE = 80  # auto-execute needs strictly more than this
PENDING_TTL = 4 * 3600
MODES = ("paper", "testnet")
ACTIVE = ("pending", "open")

SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY, mode TEXT, symbol TEXT, side TEXT, status TEXT, source TEXT, confidence INTEGER,
    entry_low REAL, entry_high REAL, stop REAL, tp1 REAL, tp2 REAL, approach TEXT,
    entry REAL, qty REAL DEFAULT 0, remaining REAL DEFAULT 0, pnl REAL DEFAULT 0, tp1_done INTEGER DEFAULT 0,
    risk_pct REAL, reason TEXT, created REAL, opened REAL, closed REAL
);
"""


class TradeError(RuntimeError):
    """Raised with a user-readable message when a trade cannot be placed or closed."""


class TestnetBroker:
    """USD-M futures on testnet.binancefuture.com only."""

    def __init__(self, key: str, secret: str) -> None:
        self.exchange = ccxt.binanceusdm({
            "apiKey": key, "secret": secret, "enableRateLimit": True,
            "options": {"disableFuturesSandboxWarning": True, "fetchCurrencies": False},
        })
        self.exchange.set_sandbox_mode(True)
        for name in ("fapiPublic", "fapiPrivate"):
            if "testnet.binancefuture.com" not in self.exchange.urls["api"][name]:
                raise RuntimeError("Refusing to start: the futures endpoint is not the testnet")

    async def close(self) -> None:
        await self.exchange.close()

    @staticmethod
    def contract(symbol: str) -> str:
        return f"{symbol}:{symbol.split('/')[1]}"

    async def price(self, symbol: str) -> float:
        await self.exchange.load_markets()
        return float((await self.exchange.fetch_ticker(self.contract(symbol)))["last"])

    async def balance(self) -> float:
        return float((await self.exchange.fetch_balance())["total"].get("USDT") or 0)

    async def position(self, symbol: str) -> float:
        positions = await self.exchange.fetch_positions([self.contract(symbol)])
        return sum(abs(float(p.get("contracts") or 0)) for p in positions)

    async def cancel_orders(self, symbol: str) -> None:
        for params in ({}, {"trigger": True}):  # regular and conditional orders
            try:
                await self.exchange.cancel_all_orders(self.contract(symbol), params)
            except ccxt.BaseError as exc:
                log.warning("Testnet cancel failed for %s: %s", symbol, exc)

    async def flatten(self, symbol: str, side: str) -> None:
        amount = await self.position(symbol)
        if amount:
            closing = "sell" if side == "long" else "buy"
            await self.exchange.create_order(
                self.contract(symbol), "market", closing, amount, None, {"reduceOnly": True}
            )
        await self.cancel_orders(symbol)

    async def open(self, trade: dict, qty: float) -> tuple[float, float]:
        """Market entry plus reduce-only stop and targets. Returns (fill price, quantity)."""
        ex, market = self.exchange, self.contract(trade["symbol"])
        side, closing = ("buy", "sell") if trade["side"] == "long" else ("sell", "buy")
        if await self.position(trade["symbol"]):
            raise TradeError("Testnetda bu juftlikda allaqachon pozitsiya bor")
        qty = float(ex.amount_to_precision(market, qty))
        await ex.set_leverage(LEVERAGE, market)
        order = await ex.create_order(market, "market", side, qty)
        try:
            await ex.create_order(market, "market", closing, qty, None, {
                "stopLossPrice": float(ex.price_to_precision(market, trade["stop"])), "reduceOnly": True})
            first = float(ex.amount_to_precision(market, qty / 2))
            for amount, target in ((first, trade["tp1"]), (qty - first, trade["tp2"])):
                await ex.create_order(market, "market", closing, float(ex.amount_to_precision(market, amount)), None, {
                    "takeProfitPrice": float(ex.price_to_precision(market, target)), "reduceOnly": True})
        except ccxt.BaseError as exc:
            # Never leave a position without protection.
            await self.flatten(trade["symbol"], trade["side"])
            raise TradeError(f"Himoya orderlari qo'yilmadi, pozitsiya yopildi: {type(exc).__name__}") from exc
        fill = order.get("average") or order.get("price") or await self.price(trade["symbol"])
        return float(fill), qty

    async def realized(self, symbol: str, since: float) -> float:
        fills = await self.exchange.fetch_my_trades(self.contract(symbol), since=int(since * 1000) - 1000)
        return sum(
            float(f["info"].get("realizedPnl", 0)) - float((f.get("fee") or {}).get("cost") or 0) for f in fills
        )


class Trader:
    def __init__(self, db_path: Path, broker: TestnetBroker | None = None) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(db_path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.broker = broker
        self._lock = asyncio.Lock()

    def close(self) -> None:
        self.db.close()

    # --- storage -----------------------------------------------------------

    def setting(self, key: str, default: str) -> str:
        row = self.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def set_setting(self, key: str, value: Any) -> None:
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO settings VALUES (?, ?)", (key, str(value)))

    def trades(self, mode: str, statuses: tuple[str, ...] | None = None, limit: int = 100) -> list[dict]:
        sql, args = "SELECT * FROM trades WHERE mode=?", [mode]
        if statuses:
            sql += f" AND status IN ({','.join('?' * len(statuses))})"
            args += statuses
        rows = self.db.execute(sql + " ORDER BY id DESC LIMIT ?", (*args, limit)).fetchall()
        return [dict(row) for row in rows]

    def trade(self, trade_id: int) -> dict:
        row = self.db.execute("SELECT * FROM trades WHERE id=?", (trade_id,)).fetchone()
        if not row:
            raise TradeError("Savdo topilmadi")
        return dict(row)

    def _update(self, trade: dict) -> None:
        columns = [k for k in trade if k != "id"]
        with self.db:
            self.db.execute(
                f"UPDATE trades SET {', '.join(f'{c}=?' for c in columns)} WHERE id=?",
                (*(trade[c] for c in columns), trade["id"]),
            )

    def active_symbols(self) -> set[str]:
        rows = self.db.execute("SELECT DISTINCT symbol FROM trades WHERE status IN ('pending','open')")
        return {row["symbol"] for row in rows}

    def paper_balance(self) -> float:
        row = self.db.execute("SELECT COALESCE(SUM(pnl), 0) AS total FROM trades WHERE mode='paper'").fetchone()
        return START_BALANCE + row["total"]

    def reset_paper(self) -> None:
        with self.db:
            self.db.execute("DELETE FROM trades WHERE mode='paper'")

    def stats(self, mode: str, prices: dict[str, float]) -> dict:
        row = self.db.execute(
            "SELECT COUNT(*) AS n, COALESCE(SUM(pnl > 0), 0) AS wins, COALESCE(SUM(pnl), 0) AS pnl "
            "FROM trades WHERE mode=? AND status='closed'", (mode,),
        ).fetchone()
        unrealized = sum(
            (prices[t["symbol"]] - t["entry"]) * t["remaining"] * (1 if t["side"] == "long" else -1)
            for t in self.trades(mode, ("open",)) if t["symbol"] in prices
        )
        return {
            "closed": row["n"], "wins": row["wins"],
            "win_rate": round(row["wins"] / row["n"] * 100, 1) if row["n"] else None,
            "pnl": round(row["pnl"], 2), "unrealized": round(unrealized, 2),
            "balance": round(self.paper_balance(), 2) if mode == "paper" else None,
        }

    def daily_loss_reached(self, mode: str, equity: float) -> bool:
        midnight = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        row = self.db.execute(
            "SELECT COALESCE(SUM(pnl), 0) AS pnl FROM trades WHERE mode=? AND closed>=?", (mode, midnight)
        ).fetchone()
        return row["pnl"] <= -equity * MAX_DAILY_LOSS_PCT / 100

    # --- placing -----------------------------------------------------------

    async def place(
        self, *, mode: str, symbol: str, side: str, setup: dict, price: float,
        confidence: int, risk_pct: float, source: str = "manual",
    ) -> dict:
        """Open at once if price is inside the entry zone, otherwise wait for it."""
        if mode not in MODES or side not in ("long", "short"):
            raise TradeError("Noto'g'ri savdo so'rovi")
        if mode == "testnet" and not self.broker:
            raise TradeError("Testnet kalitlari .env faylida yo'q")
        async with self._lock:
            active = self.trades(mode, ACTIVE)
            if any(t["symbol"] == symbol for t in active):
                raise TradeError(f"{symbol} bo'yicha faol savdo allaqachon bor")
            if len(active) >= MAX_OPEN:
                raise TradeError(f"Bir vaqtda ko'pi bilan {MAX_OPEN} ta savdo")
            if mode == "testnet":
                testnet_price = await self.broker.price(symbol)
                if abs(testnet_price / price - 1) > 0.01:
                    raise TradeError("Testnet narxi real narxdan 1% dan ko'p farq qilyapti")
                price = testnet_price
            long = side == "long"
            if (price <= setup["stop_loss"]) if long else (price >= setup["stop_loss"]):
                raise TradeError("Narx stop-loss darajasidan o'tib ketgan, bu reja eskirgan")
            if (price >= setup["take_profit_1"]) if long else (price <= setup["take_profit_1"]):
                raise TradeError("Narx TP1 ga yetib bo'lgan, kirish kech")
            inside = setup["entry_low"] <= price <= setup["entry_high"]
            approach = "inside" if inside else ("above" if price > setup["entry_high"] else "below")
            with self.db:
                cursor = self.db.execute(
                    "INSERT INTO trades (mode, symbol, side, status, source, confidence, entry_low, entry_high,"
                    " stop, tp1, tp2, approach, risk_pct, created) VALUES (?,?,?,'pending',?,?,?,?,?,?,?,?,?,?)",
                    (mode, symbol, side, source, confidence, setup["entry_low"], setup["entry_high"],
                     setup["stop_loss"], setup["take_profit_1"], setup["take_profit_2"], approach,
                     min(2.0, max(0.1, risk_pct)), time.time()),
                )
            trade = self.trade(cursor.lastrowid)
            if inside:
                await self._fill(trade, price)
            return self.trade(trade["id"])

    async def _fill(self, trade: dict, price: float) -> None:
        try:
            equity = self.paper_balance() if trade["mode"] == "paper" else await self.broker.balance()
            risk_per_unit = abs(price - trade["stop"])
            # Size by risk, capped so one position never exceeds its share of the leverage.
            qty = min(equity * trade["risk_pct"] / 100 / risk_per_unit, equity * LEVERAGE / MAX_OPEN / price)
            if qty <= 0:
                raise TradeError("Balans yetarli emas")
            if trade["mode"] == "testnet":
                price, qty = await self.broker.open(trade, qty)
        except (TradeError, ccxt.BaseError) as exc:
            trade.update(status="cancelled", reason=str(exc)[:200], closed=time.time())
            self._update(trade)
            raise TradeError(f"Order bajarilmadi: {str(exc)[:200]}") from exc
        fee = price * qty * FEE_RATE if trade["mode"] == "paper" else 0
        trade.update(status="open", entry=price, qty=qty, remaining=qty, pnl=-fee, opened=time.time())
        self._update(trade)

    # --- tracking ----------------------------------------------------------

    def _cancel(self, trade: dict, reason: str) -> None:
        trade.update(status="cancelled", reason=reason, closed=time.time())
        self._update(trade)

    def _exit(self, trade: dict, price: float, qty: float, reason: str) -> None:
        """Paper exit of `qty` units."""
        direction = 1 if trade["side"] == "long" else -1
        trade["pnl"] += (price - trade["entry"]) * qty * direction - price * qty * FEE_RATE
        trade["remaining"] -= qty
        if trade["remaining"] <= trade["qty"] * 1e-9:
            trade.update(remaining=0, status="closed", reason=reason, closed=time.time())
        self._update(trade)

    async def on_price(self, symbol: str, price: float, mode: str = "paper") -> list[dict]:
        """Advance pending and paper trades on a new price. Returns the trades that changed."""
        changed: list[dict] = []
        async with self._lock:
            for trade in self.trades(mode, ACTIVE):
                if trade["symbol"] != symbol:
                    continue
                long = trade["side"] == "long"
                beyond_stop = price <= trade["stop"] if long else price >= trade["stop"]
                reached = lambda target: price >= target if long else price <= target
                if trade["status"] == "pending":
                    if time.time() - trade["created"] > PENDING_TTL:
                        self._cancel(trade, "muddati o'tdi")
                    elif beyond_stop:
                        self._cancel(trade, "kirishdan oldin stop darajasi buzildi")
                    elif (trade["approach"] == "above" and price <= trade["entry_high"]) or (
                        trade["approach"] == "below" and price >= trade["entry_low"]
                    ):
                        try:
                            await self._fill(trade, price)
                        except TradeError as exc:
                            log.warning("%s", exc)
                    elif reached(trade["tp1"]):
                        self._cancel(trade, "kirishsiz TP1 ga yetdi")
                    else:
                        continue
                    changed.append(self.trade(trade["id"]))
                elif mode == "paper":
                    if beyond_stop:  # a gap through the stop fills at the worse price
                        self._exit(trade, price, trade["remaining"], "breakeven" if trade["tp1_done"] else "stop-loss")
                    elif reached(trade["tp2"]):
                        self._exit(trade, trade["tp2"], trade["remaining"], "TP2")
                    elif not trade["tp1_done"] and reached(trade["tp1"]):
                        trade.update(tp1_done=1, stop=trade["entry"])  # protect the rest at breakeven
                        self._exit(trade, trade["tp1"], trade["qty"] / 2, "TP1")
                    else:
                        continue
                    changed.append(dict(trade))
        return changed

    async def sync_testnet(self) -> list[dict]:
        """Testnet has its own prices and the exchange holds the stops: poll both."""
        if not self.broker:
            return []
        changed: list[dict] = []
        for trade in self.trades("testnet", ACTIVE):
            try:
                if trade["status"] == "pending":
                    price = await self.broker.price(trade["symbol"])
                    changed += await self.on_price(trade["symbol"], price, mode="testnet")
                elif not await self.broker.position(trade["symbol"]):
                    async with self._lock:
                        await self.broker.cancel_orders(trade["symbol"])
                        pnl = await self.broker.realized(trade["symbol"], trade["opened"])
                        trade.update(status="closed", pnl=pnl, remaining=0, reason="birjada yopildi", closed=time.time())
                        self._update(trade)
                    changed.append(trade)
            except ccxt.BaseError as exc:
                log.warning("Testnet sync failed for %s: %s", trade["symbol"], exc)
        return changed

    async def close_trade(self, trade_id: int, price: float) -> dict:
        async with self._lock:
            trade = self.trade(trade_id)
            if trade["status"] == "pending":
                self._cancel(trade, "qo'lda bekor qilindi")
            elif trade["status"] != "open":
                raise TradeError("Savdo allaqachon yopilgan")
            elif trade["mode"] == "paper":
                self._exit(trade, price, trade["remaining"], "qo'lda yopildi")
            else:
                if not self.broker:
                    raise TradeError("Testnet kalitlari .env faylida yo'q")
                try:
                    await self.broker.flatten(trade["symbol"], trade["side"])
                    pnl = await self.broker.realized(trade["symbol"], trade["opened"])
                except ccxt.BaseError as exc:
                    raise TradeError(f"Testnetda yopilmadi: {type(exc).__name__}") from exc
                trade.update(status="closed", pnl=pnl, remaining=0, reason="qo'lda yopildi", closed=time.time())
                self._update(trade)
            return self.trade(trade_id)
