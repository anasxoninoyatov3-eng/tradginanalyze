"""AI Trading Terminal server.  Run:  python backend/main.py [--no-window]"""

from __future__ import annotations

import asyncio
import base64
import binascii
import datetime as dt
import hmac
import ipaddress
import logging
import secrets
import shutil
import socket
import subprocess
import sys
import time
import webbrowser
from collections import OrderedDict, deque
from pathlib import Path
from typing import Literal

import pandas as pd
import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

sys.path.insert(0, str(Path(__file__).resolve().parent))

from binance_stream import BinanceStream, stream_name  # noqa: E402
from config import CONTEXT, ROOT, TIMEFRAMES, ConfigError, Settings, load_settings  # noqa: E402
from elevenlabs_service import ElevenLabsError, ElevenLabsService  # noqa: E402
from gemini_service import DISCLAIMER_UZ, AIError, GeminiService  # noqa: E402
from indicators import detect_signals, opportunity_score  # noqa: E402
from market_data import BinanceDataClient, MarketDataError  # noqa: E402
from trader import AUTO_MIN_CONFIDENCE, MAX_OPEN, MODES, TestnetBroker, TradeError, Trader  # noqa: E402

log = logging.getLogger("terminal")
FRONTEND = ROOT / "frontend"
REPORT_TTL = 15 * 60  # a report older than this can no longer be traded
WATCH_COOLDOWN = 5 * 60


class Terminal:
    """Application state shared by HTTP handlers, the live stream and the watcher."""

    def __init__(self, settings: Settings, data: BinanceDataClient, gemini: GeminiService,
                 eleven: ElevenLabsService, trader: Trader) -> None:
        self.settings, self.data, self.gemini, self.eleven, self.trader = settings, data, gemini, eleven, trader
        self.reports: OrderedDict[str, dict] = OrderedDict()
        self.audio: dict[str, tuple[bytes, str]] = {}
        self.clients: set[WebSocket] = set()
        self.ai_lock = asyncio.Lock()  # one analysis at a time protects the free quota
        self.audio_lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()
        self._last_watch: dict[str, float] = {}
        self.decisions: deque[dict] = deque(maxlen=8)  # what the autopilot did, newest first
        self.autopilot_next = 0.0
        self.stream = BinanceStream(self.wanted_streams, self.on_price, self.on_candle_close)

    # --- settings ----------------------------------------------------------

    def state_settings(self) -> dict:
        get = self.trader.setting
        return {
            "mode": get("mode", "paper"),
            "auto_execute": get("auto_execute", "0") == "1",
            "risk_pct": float(get("risk_pct", "1")),
            "watch": {
                "enabled": get("watch_enabled", "0") == "1",
                "symbol": get("watch_symbol", self.settings.symbols[0]),
                "timeframe": get("watch_timeframe", "15m"),
            },
            "autopilot": {
                "enabled": get("autopilot", "0") == "1",
                "minutes": int(get("autopilot_minutes", "15")),
                "confidence": int(get("autopilot_confidence", "70")),
                "timeframe": get("autopilot_timeframe", "15m"),
            },
            "deep": get("deep", "0") == "1",
        }

    # --- live stream -------------------------------------------------------

    def external(self, symbol: str) -> bool:
        check = getattr(self.data, "external", None)
        return bool(check and check(symbol))

    def wanted_streams(self) -> set[str]:
        streams = {f"{stream_name(s)}@aggTrade" for s in self.trader.active_symbols() if not self.external(s)}
        watch = self.state_settings()["watch"]
        if watch["enabled"] and not self.external(watch["symbol"]):
            streams.add(f"{stream_name(watch['symbol'])}@kline_{watch['timeframe']}")
        return streams

    def known_symbols(self) -> set[str]:
        return self.trader.active_symbols() | {self.state_settings()["watch"]["symbol"]}

    async def on_price(self, symbol: str, price: float) -> None:
        if await self.trader.on_price(symbol, price):
            await self.broadcast({"type": "trades"})

    def on_candle_close(self, symbol: str, timeframe: str) -> None:
        self.spawn(self.watch_candle(symbol, timeframe))

    def spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def watch_candle(self, symbol: str, timeframe: str) -> None:
        if time.monotonic() - self._last_watch.get(symbol, -WATCH_COOLDOWN) < WATCH_COOLDOWN:
            return
        try:
            await asyncio.sleep(2)  # let the REST API publish the closed candle
            _, rows = await self.data.fetch_klines(symbol, timeframe)
            frame = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
            signals = detect_signals(frame.iloc[:-1])
            if not signals:
                return
            self._last_watch[symbol] = time.monotonic()
            log.info("Auto-watch %s %s: %s", symbol, timeframe, ", ".join(signals))
            await self.broadcast({"type": "status", "text": f"{symbol}: {', '.join(signals)}. AI tahlil qilmoqda…"})
            event = await self.analyze(symbol, timeframe, source="watch", signals=signals)
            await self.broadcast({"type": "analysis", **event})
        except (MarketDataError, AIError) as exc:
            log.warning("Auto-watch failed: %s", exc)
            await self.broadcast({"type": "status", "text": f"Avto-kuzatuv xatosi: {exc}"})
        except Exception:
            log.exception("Auto-watch crashed")

    async def poll_external_forever(self) -> None:
        """Gate.io coins have no Binance stream: poll their prices and candle closes."""
        last_closed: dict[tuple[str, str], int] = {}
        tick = 0
        while True:
            try:
                for symbol in [s for s in self.trader.active_symbols() if self.external(s)]:
                    price = await self.data.fetch_price(symbol)
                    self.stream.prices[symbol] = price
                    await self.on_price(symbol, price)
                watch = self.state_settings()["watch"]
                key = (watch["symbol"], watch["timeframe"])
                if tick % 5 == 0 and watch["enabled"] and self.external(key[0]):
                    _, rows = await self.data.fetch_klines(*key, limit=3)
                    opened = int(rows[-2][0])
                    if last_closed.setdefault(key, opened) != opened:
                        last_closed[key] = opened
                        self.on_candle_close(*key)
            except MarketDataError as exc:
                log.warning("Gate.io poll failed: %s", exc)
            except Exception:
                log.exception("Gate.io poll crashed")
            tick += 1
            await asyncio.sleep(4)

    # --- autopilot ---------------------------------------------------------

    async def autopilot_pick(self, timeframe: str) -> str | None:
        """Cheap indicator scan of the watchlist; only the clearest coin is sent to the AI."""
        busy = {t["symbol"] for t in self.trader.trades("paper", ("pending", "open"))}
        best, best_score = None, 0.0
        for symbol in self.settings.symbols:
            if symbol in busy:
                continue
            try:
                _, rows = await self.data.fetch_klines(symbol, timeframe)
            except MarketDataError as exc:
                log.warning("Autopilot scan of %s failed: %s", symbol, exc)
                continue
            if len(rows) < 210:
                continue
            frame = pd.DataFrame(rows, columns=["timestamp", "open", "high", "low", "close", "volume"])
            score = abs(opportunity_score(frame.iloc[:-1]))
            if score > best_score:
                best, best_score = symbol, score
        return best

    def note(self, text: str) -> None:
        self.decisions.appendleft({"time": time.time(), "text": text})

    async def autopilot_step(self) -> None:
        config = self.state_settings()["autopilot"]
        if len(self.trader.trades("paper", ("pending", "open"))) >= MAX_OPEN:
            self.note(f"{MAX_OPEN} ta savdo faol, yangisi ochilmaydi")
        elif self.trader.daily_loss_reached("paper", self.trader.paper_balance()):
            self.note("Kunlik zarar chegarasi: bugun savdo yo'q")
        elif not (symbol := await self.autopilot_pick(config["timeframe"])):
            self.note("Aniq imkoniyat topilmadi")
        else:
            event = await self.analyze(symbol, config["timeframe"], source="autopilot")
            report = event["report"]
            self.note(f"{symbol}: {report['bias']} {report['confidence']}% — "
                      f"{event['auto_trade'] or 'savdo ochilmadi (ishonch yetarli emas)'}")
            await self.broadcast({"type": "analysis", **event})
        await self.broadcast({"type": "trades"})

    async def autopilot_forever(self) -> None:
        while True:
            config = self.state_settings()["autopilot"]
            if not config["enabled"]:
                self.autopilot_next = 0.0
            elif time.time() >= self.autopilot_next:
                self.autopilot_next = time.time() + config["minutes"] * 60
                try:
                    await self.autopilot_step()
                except (MarketDataError, AIError, TradeError) as exc:
                    self.note(f"Xato: {exc}")
                except Exception:
                    log.exception("Autopilot crashed")
            await asyncio.sleep(2)

    async def sync_testnet_forever(self) -> None:
        while True:
            try:
                if await self.trader.sync_testnet():
                    await self.broadcast({"type": "trades"})
            except Exception:
                log.exception("Testnet sync crashed")
            await asyncio.sleep(5)

    async def broadcast(self, message: dict) -> None:
        for client in list(self.clients):
            try:
                await asyncio.wait_for(client.send_json(message), timeout=5)
            except Exception:
                self.clients.discard(client)

    # --- analysis ----------------------------------------------------------

    async def analyze(self, symbol: str, timeframe: str, *, question: str = "",
                      source: str = "manual", signals: list[str] | None = None) -> dict:
        deep = self.state_settings()["deep"] and source in ("manual", "voice")
        async with self.ai_lock:
            snapshot = await self.data.fetch_snapshot(symbol, (timeframe, *CONTEXT[timeframe]))
            report, model = await self.gemini.analyze(snapshot, timeframe, question, deep=deep)
        event = {
            "id": secrets.token_urlsafe(8), "symbol": snapshot["symbol"], "timeframe": timeframe,
            "price": snapshot["current_price"], "funding": snapshot["funding"], "model": model,
            "report": report.model_dump(), "signals": signals or [], "question": question,
            "disclaimer": DISCLAIMER_UZ, "source": source, "created": time.time(), "auto_trade": None,
            "market": snapshot.get("source", "Binance spot"),
        }
        self.reports[event["id"]] = event
        while len(self.reports) > 30:
            old, _ = self.reports.popitem(last=False)
            self.audio.pop(old, None)
        event["auto_trade"] = await self.auto_execute(event)
        return event

    async def auto_execute(self, event: dict) -> str | None:
        """Trade the bias side when enabled and confidence is high enough."""
        config, report = self.state_settings(), event["report"]
        if report["bias"] == "Neutral":
            return None
        if event.get("source") == "autopilot":  # virtual money only, with its own threshold
            pilot = config["autopilot"]
            if not pilot["enabled"] or report["confidence"] < pilot["confidence"]:
                return None
            mode = "paper"
        elif config["auto_execute"] and report["confidence"] > AUTO_MIN_CONFIDENCE:
            mode = config["mode"]
        else:
            return None
        try:
            equity = (self.trader.paper_balance() if mode == "paper"
                      else await self.trader.broker.balance() if self.trader.broker else 0)
            if self.trader.daily_loss_reached(mode, equity):
                return "Avto-savdo to'xtatildi: kunlik zarar chegarasiga yetildi"
            trade = await self.execute(event, "long" if report["bias"] == "Bullish" else "short", mode, "auto")
        except (TradeError, MarketDataError) as exc:
            return f"Avto-savdo ochilmadi: {exc}"
        except Exception:
            log.exception("Auto-execute failed")
            return "Avto-savdo ochilmadi: ichki xato"
        state = "ochildi" if trade["status"] == "open" else "kirish zonasini kutmoqda"
        return f"Avto-savdo ({mode}, {trade['side']}) {state}"

    async def execute(self, event: dict, side: str, mode: str, source: str) -> dict:
        if time.time() - event["created"] > REPORT_TTL:
            raise TradeError("Tahlil eskirgan, qaytadan tahlil qiling")
        setup = event["report"]["bullish_setup" if side == "long" else "bearish_setup"]
        if mode == "testnet" and self.external(event["symbol"]):
            raise TradeError("Bu tanga uchun faqat Paper rejimi ishlaydi")
        price = await self.data.fetch_price(event["symbol"])
        trade = await self.trader.place(
            mode=mode, symbol=event["symbol"], side=side, setup=setup, price=price,
            confidence=event["report"]["confidence"], risk_pct=self.state_settings()["risk_pct"], source=source,
        )
        await self.broadcast({"type": "trades"})
        return trade

    async def speech(self, report_id: str) -> tuple[bytes, str]:
        event = self.reports.get(report_id)
        if not event:
            raise TradeError("Tahlil topilmadi")
        async with self.audio_lock:  # several devices share one generated clip
            if report_id not in self.audio:
                text = event["report"]["voice_summary_uz"][:600]
                if self.eleven.enabled:
                    try:
                        self.audio[report_id] = (await self.eleven.speak(text), "audio/mpeg")
                    except ElevenLabsError as exc:
                        log.warning("%s; falling back to Gemini speech", exc)
                if report_id not in self.audio:
                    self.audio[report_id] = (await self.gemini.speak(text), "audio/wav")
        return self.audio[report_id]


# --- HTTP API --------------------------------------------------------------

class AnalyzeBody(BaseModel):
    symbol: str = Field(max_length=20)
    timeframe: Literal[TIMEFRAMES]


class AskBody(AnalyzeBody):
    text: str = Field(default="", max_length=500)
    audio: str = Field(default="", max_length=3_000_000)  # base64 WAV


class TradeBody(BaseModel):
    id: str = Field(max_length=32)
    side: Literal["long", "short"]
    mode: Literal[MODES]


class SpeechBody(BaseModel):
    id: str = Field(max_length=32)


class SettingsBody(BaseModel):
    mode: Literal[MODES] | None = None
    auto_execute: bool | None = None
    risk_pct: float | None = Field(default=None, ge=0.1, le=2)
    watch_enabled: bool | None = None
    watch_symbol: str | None = Field(default=None, max_length=20)
    watch_timeframe: Literal[TIMEFRAMES] | None = None
    autopilot: bool | None = None
    autopilot_minutes: Literal[5, 15, 30, 60] | None = None
    autopilot_confidence: int | None = Field(default=None, ge=60, le=90)
    autopilot_timeframe: Literal[TIMEFRAMES] | None = None
    deep: bool | None = None


def password_ok(terminal: Terminal, supplied: str) -> bool:
    return hmac.compare_digest(supplied.encode(), terminal.settings.app_password.encode())


async def authorized(request: Request, x_app_key: str = Header(default="")) -> Terminal:
    terminal: Terminal = request.app.state.terminal
    if not password_ok(terminal, x_app_key):
        await asyncio.sleep(1)  # slow down password guessing
        raise HTTPException(401, "Parol noto'g'ri")
    return terminal


def create_app(terminal: Terminal) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.terminal = terminal
    auth = Depends(authorized)

    for error, status in ((MarketDataError, 400), (TradeError, 400), (AIError, 502)):
        app.add_exception_handler(error, lambda _, exc, status=status: JSONResponse({"detail": str(exc)}, status))

    @app.middleware("http")
    async def headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self' https://cdn.jsdelivr.net; style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; font-src 'self' https://cdn.jsdelivr.net; "
            "connect-src 'self' wss://data-stream.binance.vision wss://stream.binance.com:9443; "
            "img-src 'self' data:; media-src 'self' blob:"
        )
        return response

    @app.get("/")
    async def index() -> FileResponse:
        return FileResponse(FRONTEND / "index.html")

    @app.get("/api/config")
    async def config(t: Terminal = auth) -> dict:
        return {
            "symbols": t.settings.symbols, "timeframes": TIMEFRAMES, "testnet": bool(t.trader.broker),
            "elevenlabs": t.eleven.enabled, "https_port": t.settings.https_port,
            "settings": t.state_settings(),
        }

    @app.get("/api/klines")
    async def klines(symbol: str, timeframe: Literal[TIMEFRAMES], limit: int = Query(600, ge=2, le=600),
                     t: Terminal = auth) -> dict:
        symbol, rows = await t.data.fetch_klines(symbol[:20], timeframe, limit=limit)
        return {"symbol": symbol, "candles": rows, "source": "gate" if t.external(symbol) else "binance"}

    @app.get("/api/market")
    async def market(t: Terminal = auth) -> dict:
        watch = await t.data.watchlist(t.settings.symbols)
        try:
            movers = await t.data.movers()
        except MarketDataError:
            movers = []
        return {"watchlist": watch, "movers": movers}

    @app.get("/api/funding")
    async def funding(symbol: str, t: Terminal = auth) -> dict:
        return {"funding": await t.data.fetch_funding(await t.data.check_symbol(symbol[:20]))}

    @app.post("/api/analyze")
    async def analyze(body: AnalyzeBody, t: Terminal = auth) -> dict:
        return await t.analyze(body.symbol, body.timeframe)

    @app.post("/api/ask")
    async def ask(body: AskBody, t: Terminal = auth) -> dict:
        try:
            wav = base64.b64decode(body.audio, validate=True)
        except binascii.Error as exc:
            raise HTTPException(400, "Audio buzilgan") from exc
        if not wav and not body.text.strip():
            raise HTTPException(400, "Savol bo'sh")
        question = await t.gemini.understand(body.text.strip(), wav)
        if not question.transcript.strip():
            raise HTTPException(400, "Ovoz tushunarsiz, qaytadan ayting")
        timeframe = question.timeframe if question.timeframe in TIMEFRAMES else body.timeframe
        return await t.analyze(question.symbol or body.symbol, timeframe,
                               question=question.transcript[:500], source="voice")

    @app.post("/api/tts")
    async def tts(body: SpeechBody, t: Terminal = auth) -> Response:
        audio, media_type = await t.speech(body.id)
        return Response(audio, media_type=media_type)

    @app.get("/api/trades")
    async def trades(mode: Literal[MODES] = "paper", t: Terminal = auth) -> dict:
        prices = dict(t.stream.prices)
        return {"trades": t.trader.trades(mode, limit=50), "stats": t.trader.stats(mode, prices), "prices": prices,
                "autopilot": {"log": list(t.decisions),
                              "next_in": max(0, int(t.autopilot_next - time.time())) if t.autopilot_next else None}}

    @app.post("/api/trade")
    async def trade(body: TradeBody, t: Terminal = auth) -> dict:
        event = t.reports.get(body.id)
        if not event:
            raise TradeError("Tahlil topilmadi, qaytadan tahlil qiling")
        return await t.execute(event, body.side, body.mode, "manual")

    @app.post("/api/trade/{trade_id}/close")
    async def close_trade(trade_id: int, t: Terminal = auth) -> dict:
        current = t.trader.trade(trade_id)
        price = await t.data.fetch_price(current["symbol"])
        result = await t.trader.close_trade(trade_id, price)
        await t.broadcast({"type": "trades"})
        return result

    @app.post("/api/paper/reset")
    async def reset(t: Terminal = auth) -> dict:
        t.trader.reset_paper()
        await t.broadcast({"type": "trades"})
        return {}

    @app.post("/api/settings")
    async def settings(body: SettingsBody, t: Terminal = auth) -> dict:
        if body.mode == "testnet" and not t.trader.broker:
            raise TradeError("Testnet kalitlari .env faylida yo'q")
        changes = body.model_dump(exclude_none=True)
        if "watch_symbol" in changes:
            changes["watch_symbol"] = await t.data.check_symbol(changes["watch_symbol"])
        if "autopilot" in changes:
            t.autopilot_next = 0.0  # start scanning right away
        for key, value in changes.items():
            t.trader.set_setting(key, int(value) if isinstance(value, bool) else value)
        state = t.state_settings()
        await t.broadcast({"type": "settings", "settings": state})
        return state

    @app.websocket("/ws")
    async def events(websocket: WebSocket) -> None:
        await websocket.accept()
        try:
            # The password travels in the first message so it never appears in a URL.
            hello = await asyncio.wait_for(websocket.receive_json(), timeout=10)
            if not password_ok(terminal, str(hello.get("key", ""))):
                await websocket.close(code=4401)
                return
            terminal.clients.add(websocket)
            while True:
                await websocket.receive_text()
        except (WebSocketDisconnect, asyncio.TimeoutError, ValueError, AttributeError, KeyError):
            pass
        finally:
            terminal.clients.discard(websocket)

    app.mount("/static", StaticFiles(directory=FRONTEND), name="static")
    return app


# --- startup ---------------------------------------------------------------

def lan_address() -> str | None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        try:
            sock.connect(("10.255.255.255", 1))  # no packet is sent for a UDP connect
            return sock.getsockname()[0]
        except OSError:
            return None


def certificate(folder: Path, address: str | None) -> tuple[Path, Path]:
    """Self-signed certificate: phones only allow the microphone over HTTPS."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    folder.mkdir(parents=True, exist_ok=True)
    cert_file, key_file = folder / f"cert-{address or 'local'}.pem", folder / f"key-{address or 'local'}.pem"
    if cert_file.exists() and key_file.exists():
        return cert_file, key_file
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "AI Trading Terminal")])
    names: list[x509.GeneralName] = [x509.DNSName("localhost"), x509.IPAddress(ipaddress.ip_address("127.0.0.1"))]
    if address:
        names.append(x509.IPAddress(ipaddress.ip_address(address)))
    now = dt.datetime.now(dt.timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now - dt.timedelta(days=1))
        .not_valid_after(now + dt.timedelta(days=397))
        .add_extension(x509.SubjectAlternativeName(names), critical=False).sign(key, hashes.SHA256())
    )
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return cert_file, key_file


def open_window(url: str) -> None:
    """Open as a standalone app window when Edge or Chrome is available."""
    candidates = [shutil.which("msedge"), shutil.which("chrome")]
    for root in ("C:/Program Files (x86)", "C:/Program Files"):
        candidates += [f"{root}/Microsoft/Edge/Application/msedge.exe", f"{root}/Google/Chrome/Application/chrome.exe"]
    for browser in candidates:
        if browser and Path(browser).is_file():
            subprocess.Popen([browser, f"--app={url}"])
            return
    webbrowser.open(url)


async def serve(settings: Settings, show_window: bool) -> None:
    gemini = GeminiService(settings.gemini_api_key, settings.gemini_models, settings.gemini_tts_voice)
    eleven = ElevenLabsService(settings.elevenlabs_api_key, settings.elevenlabs_voice_id, settings.elevenlabs_model)
    broker = None
    if settings.testnet_key and settings.testnet_secret:
        broker = TestnetBroker(settings.testnet_key, settings.testnet_secret)
    trader = Trader(ROOT / "data" / "trading.db", broker)
    try:
        async with BinanceDataClient() as data:
            terminal = Terminal(settings, data, gemini, eleven, trader)
            app = create_app(terminal)
            address = lan_address() if settings.host == "0.0.0.0" and not settings.hosted else None
            common = {"app": app, "host": settings.host, "log_level": "warning", "lifespan": "off"}
            servers = [uvicorn.Server(uvicorn.Config(port=settings.port, **common))]
            if settings.hosted:  # the provider terminates HTTPS; keep the password out of its logs
                print(f"Server {settings.port}-portda ishga tushdi", flush=True)
            else:
                cert, key = certificate(ROOT / "data" / "certs", address)
                servers.append(uvicorn.Server(uvicorn.Config(
                    port=settings.https_port, ssl_certfile=str(cert), ssl_keyfile=str(key), **common)))
                print(f"\nKompyuterda:          http://localhost:{settings.port}")
                if address:
                    print(f"Telefonda:            http://{address}:{settings.port}")
                    print(f"Telefonda mikrofon:   https://{address}:{settings.https_port}")
                print(f"Parol:                {settings.app_password}\nTo'xtatish: Ctrl+C\n", flush=True)

            background = [
                asyncio.create_task(terminal.stream.run(terminal.known_symbols)),
                asyncio.create_task(terminal.sync_testnet_forever()),
                asyncio.create_task(terminal.poll_external_forever()),
                asyncio.create_task(terminal.autopilot_forever()),
            ]
            running = [asyncio.create_task(server.serve()) for server in servers]
            background.append(asyncio.create_task(data.warm_up()))
            try:
                if show_window and not settings.hosted:
                    for _ in range(100):
                        if servers[0].started:
                            # The key is in the URL fragment, which is never sent to a server.
                            open_window(f"http://localhost:{settings.port}/#key={settings.app_password}")
                            break
                        await asyncio.sleep(0.1)
                await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for server in servers:
                    server.should_exit = True
                for task in background:
                    task.cancel()
                await asyncio.gather(*running, *background, return_exceptions=True)
    finally:
        await gemini.close()
        await eleven.close()
        if broker:
            await broker.close()
        trader.close()


def main() -> int:
    # Some Windows consoles use a legacy code page that cannot print every character.
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        settings = load_settings()
        logging.basicConfig(level=getattr(logging, settings.log_level, logging.INFO),
                            format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")
        for noisy in ("httpx2", "google_genai.models"):
            logging.getLogger(noisy).setLevel(logging.WARNING)
        asyncio.run(serve(settings, "--no-window" not in sys.argv))
    except ConfigError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
