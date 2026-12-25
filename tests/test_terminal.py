"""Offline tests: python -m unittest discover -s tests -v"""

import asyncio
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend"))

from fastapi.testclient import TestClient  # noqa: E402

import pandas as pd  # noqa: E402
from gemini_service import AIError, GeminiService, Setup, finalize_setup  # noqa: E402
from google.genai import errors  # noqa: E402
from indicators import detect_signals  # noqa: E402
from main import Terminal, create_app  # noqa: E402
from market_data import normalize_symbol  # noqa: E402
from trader import START_BALANCE, TradeError, Trader  # noqa: E402

LONG = dict(entry_low=99.0, entry_high=101.0, stop_loss=95.0, take_profit_1=110.0, take_profit_2=120.0)
SHORT = dict(entry_low=99.0, entry_high=101.0, stop_loss=105.0, take_profit_1=90.0, take_profit_2=80.0)


class PaperTradingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.trader = Trader(Path(self.folder.name) / "t.db")

    def tearDown(self):
        self.trader.close()
        self.folder.cleanup()

    def place(self, price, side="long", setup=LONG, symbol="BTC/USDT", risk=1.0):
        return self.trader.place(mode="paper", symbol=symbol, side=side, setup=setup, price=price,
                                 confidence=90, risk_pct=risk)

    async def test_size_follows_risk(self):
        trade = await self.place(100.0)
        self.assertEqual(trade["status"], "open")
        self.assertAlmostEqual(trade["qty"] * (100 - 95), START_BALANCE * 0.01)

    async def test_tp1_takes_half_then_breakeven(self):
        trade = await self.place(100.0)
        await self.trader.on_price("BTC/USDT", 111)
        half = self.trader.trade(trade["id"])
        self.assertEqual((half["status"], half["tp1_done"], half["stop"]), ("open", 1, 100.0))
        self.assertAlmostEqual(half["remaining"], trade["qty"] / 2)
        await self.trader.on_price("BTC/USDT", 99)
        closed = self.trader.trade(trade["id"])
        self.assertEqual((closed["status"], closed["reason"]), ("closed", "breakeven"))
        self.assertGreater(closed["pnl"], 0)
        self.assertEqual(self.trader.stats("paper", {})["win_rate"], 100.0)

    async def test_short_stop_loss_costs_about_the_risk(self):
        trade = await self.place(100.0, side="short", setup=SHORT)
        await self.trader.on_price("BTC/USDT", 105)
        closed = self.trader.trade(trade["id"])
        self.assertEqual(closed["status"], "closed")
        self.assertLess(closed["pnl"], -100)
        self.assertGreater(closed["pnl"], -110)

    async def test_pending_fills_in_zone_or_cancels(self):
        trade = await self.place(105.0)
        self.assertEqual(trade["status"], "pending")
        await self.trader.on_price("BTC/USDT", 100.5)
        self.assertEqual(self.trader.trade(trade["id"])["status"], "open")
        other = await self.place(105.0, symbol="ETH/USDT")
        await self.trader.on_price("ETH/USDT", 110)
        self.assertEqual(self.trader.trade(other["id"])["status"], "cancelled")

    async def test_guards(self):
        with self.assertRaises(TradeError):
            await self.place(94.0)  # already through the stop
        with self.assertRaises(TradeError):
            await self.place(112.0)  # already past TP1
        await self.place(100.0)
        with self.assertRaises(TradeError):
            await self.place(100.0)  # one per symbol
        await self.place(100.0, symbol="ETH/USDT")
        await self.place(100.0, symbol="SOL/USDT")
        with self.assertRaises(TradeError):
            await self.place(100.0, symbol="BNB/USDT")  # max open
        with self.assertRaises(TradeError):
            await self.trader.place(mode="testnet", symbol="X/USDT", side="long", setup=LONG, price=100,
                                    confidence=90, risk_pct=1)

    async def test_risk_is_clamped(self):
        self.assertEqual((await self.place(100.0, risk=50))["risk_pct"], 2.0)


def report(confidence, bias="Bullish"):
    setup = {"trigger": "t", "risk_reward_tp1": 0, "risk_reward_tp2": 0}
    return {"bias": bias, "confidence": confidence, "bullish_setup": setup | LONG,
            "bearish_setup": setup | SHORT, "voice_summary_uz": "salom"}


class TerminalTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        trader = Trader(Path(self.folder.name) / "t.db")

        async def price(symbol):
            return 100.0

        settings = SimpleNamespace(app_password="secret-password", symbols=("BTC/USDT",), https_port=8443)
        self.terminal = Terminal(settings, SimpleNamespace(fetch_price=price), None,
                                 SimpleNamespace(enabled=False), trader)

    def tearDown(self):
        self.terminal.trader.close()
        self.folder.cleanup()

    def event(self, **kw):
        return {"symbol": "BTC/USDT", "created": time.time(), "report": report(**kw)}

    async def test_auto_execute_needs_toggle_and_over_80(self):
        self.assertIsNone(await self.terminal.auto_execute(self.event(confidence=95)))
        self.terminal.trader.set_setting("auto_execute", 1)
        self.assertIsNone(await self.terminal.auto_execute(self.event(confidence=80)))
        self.assertIsNone(await self.terminal.auto_execute(self.event(confidence=95, bias="Neutral")))
        self.assertEqual(self.terminal.trader.trades("paper"), [])
        self.assertIn("ochildi", await self.terminal.auto_execute(self.event(confidence=81)))

    async def test_old_report_cannot_be_traded(self):
        with self.assertRaises(TradeError):
            await self.terminal.execute(self.event(confidence=90) | {"created": 0}, "long", "paper", "manual")

    async def test_closed_candle_with_signal_triggers_analysis(self):
        rows = [[i, 100, 101, 99, 100, 1] for i in range(60)]
        rows[-2] = [58, 100, 101, 90, 100, 1]  # sweep on the last closed candle
        sent, asked = [], []

        async def klines(symbol, timeframe):
            return symbol, rows

        async def analyze(symbol, timeframe, **kw):
            asked.append((symbol, timeframe, kw["source"]))
            return {"id": "x"}

        async def broadcast(message):
            sent.append(message["type"])

        self.terminal.data.fetch_klines = klines
        self.terminal.analyze, self.terminal.broadcast = analyze, broadcast
        kline = {"e": "kline", "s": "BTCUSDT", "k": {"x": True, "i": "15m"}}
        await self.terminal.stream.handle(kline, {"BTCUSDT": "BTC/USDT"})
        await asyncio.gather(*self.terminal._tasks)
        self.assertEqual((asked, sent), ([("BTC/USDT", "15m", "watch")], ["status", "analysis"]))

    def test_http_and_websocket_require_password(self):
        client = TestClient(create_app(self.terminal))
        self.assertEqual(client.get("/").status_code, 200)
        self.assertEqual(client.get("/api/config").status_code, 401)
        good = {"X-App-Key": "secret-password"}
        self.assertEqual(client.get("/api/config", headers=good).status_code, 200)
        self.assertEqual(client.get("/api/trades", headers=good).json()["stats"]["balance"], START_BALANCE)
        self.assertEqual(client.post("/api/settings", headers=good, json={"risk_pct": 9}).status_code, 422)
        self.assertEqual(client.post("/api/settings", headers=good, json={"mode": "testnet"}).status_code, 400)
        for path in ("/static/../.env", "/static/%2e%2e/.env", "/.env"):
            self.assertNotEqual(client.get(path).status_code, 200, path)
        with client.websocket_connect("/ws") as socket:
            socket.send_json({"key": "wrong"})
            self.assertEqual(socket.receive()["code"], 4401)


class AutopilotTests(TerminalTests.__bases__[0]):
    setUp, tearDown = TerminalTests.setUp, TerminalTests.tearDown

    def event(self, confidence, bias="Bullish"):
        return {"symbol": "BTC/USDT", "created": time.time(), "source": "autopilot",
                "report": report(confidence, bias)}

    async def test_bets_virtual_money_only_above_its_threshold(self):
        t = self.terminal
        self.assertIsNone(await t.auto_execute(self.event(95)))  # switched off
        t.trader.set_setting("autopilot", 1)
        t.trader.set_setting("mode", "testnet")
        self.assertIsNone(await t.auto_execute(self.event(69)))
        self.assertIsNone(await t.auto_execute(self.event(90, "Neutral")))
        self.assertIn("paper", await t.auto_execute(self.event(70)))
        self.assertEqual(len(t.trader.trades("paper")), 1)

    async def test_scan_picks_the_clearest_free_coin(self):
        flat = [[i, 100, 101, 99, 100, 10] for i in range(260)]
        trend = [[i, 100 + i, 102 + i, 99 + i, 101 + i + (i % 3), 10] for i in range(260)]

        async def klines(symbol, timeframe):
            return symbol, trend if symbol == "ETH/USDT" else flat

        self.terminal.data.fetch_klines = klines
        self.terminal.settings.symbols = ("BTC/USDT", "ETH/USDT")
        self.assertEqual(await self.terminal.autopilot_pick("15m"), "ETH/USDT")


class AITests(unittest.IsolatedAsyncioTestCase):
    async def test_429_rotates_and_bad_key_stops(self):
        service = GeminiService("test-key", ("a", "b"))
        called = []

        async def call(model):
            called.append(model)
            if model == "a":
                raise errors.APIError(429, {"error": {"status": "RESOURCE_EXHAUSTED"}})
            return "ok"

        self.assertEqual(await service._rotate(("a", "b"), call), ("ok", "b"))
        await service._rotate(("a", "b"), call)
        self.assertEqual(called, ["a", "b", "b"])

        async def denied(model):
            raise errors.APIError(403, {"error": {"status": "PERMISSION_DENIED"}})

        with self.assertRaises(AIError):
            await service._rotate(("c", "d"), denied)

    def test_levels(self):
        setup = Setup(trigger="t", risk_reward_tp1=9, risk_reward_tp2=9, **LONG)
        finalize_setup(setup, long=True)
        self.assertEqual(setup.risk_reward_tp1, 2.0)
        with self.assertRaises(ValueError):
            finalize_setup(setup, long=False)

    def test_signals_and_symbols(self):
        rows = [[i, 100, 101, 99, 100, 1] for i in range(60)]
        rows[-1] = [59, 100, 101, 90, 100, 1]  # long lower wick that closes back inside
        frame = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
        self.assertIn("pastdagi likvidlik supurildi", detect_signals(frame))
        self.assertEqual(normalize_symbol("ethusdt"), "ETH/USDT")


if __name__ == "__main__":
    unittest.main()
