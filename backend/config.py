"""Environment-driven configuration."""

from __future__ import annotations

import os
import secrets
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
TIMEFRAMES = ("1m", "5m", "15m", "1h", "4h", "1d")
# Higher timeframes added as context for each primary timeframe.
CONTEXT = {
    "1m": ("5m", "15m"), "5m": ("15m", "1h"), "15m": ("1h", "4h"),
    "1h": ("4h", "1d"), "4h": ("1d",), "1d": (),
}
# Fastest first: the lite models answer in a few seconds.
DEFAULT_MODELS = ("gemini-3.5-flash-lite", "gemini-3.1-flash-lite", "gemini-3.8-flash", "gemini-3.6-flash")


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or malformed."""


def _text(name: str, default: str = "") -> str:
    return os.getenv(name, "").strip() or default


def _list(name: str, default: tuple[str, ...]) -> tuple[str, ...]:
    items = tuple(item.strip() for item in os.getenv(name, "").split(",") if item.strip())
    return items or default


def _port(name: str, default: int) -> int:
    try:
        return int(_text(name, str(default)))
    except ValueError as exc:
        raise ConfigError(f"{name} must be a whole number") from exc


@dataclass(frozen=True)
class Settings:
    gemini_api_key: str
    gemini_models: tuple[str, ...]
    gemini_tts_voice: str
    elevenlabs_api_key: str
    elevenlabs_voice_id: str
    elevenlabs_model: str
    testnet_key: str
    testnet_secret: str
    symbols: tuple[str, ...]
    app_password: str
    host: str
    port: int
    https_port: int
    log_level: str
    hosted: bool = False  # running behind a hosting provider's HTTPS proxy


def _app_password(env_file: Path) -> str:
    """Return APP_PASSWORD, creating and saving a random one on first run."""
    password = _text("APP_PASSWORD")
    if password:
        if len(password) < 8 or not password.isascii():
            raise ConfigError("APP_PASSWORD must be at least 8 plain ASCII characters")
        return password
    password = secrets.token_urlsafe(9)
    with env_file.open("a", encoding="utf-8") as handle:
        handle.write(f"\nAPP_PASSWORD={password}\n")
    return password


def load_settings() -> Settings:
    env_file = ROOT / ".env"
    load_dotenv(env_file)
    hosted = bool(_text("RENDER"))  # Render sets this on every service
    if hosted and len(_text("APP_PASSWORD")) < 12:
        # The app is reachable from the whole internet, so a generated or short password is not enough.
        raise ConfigError("Set APP_PASSWORD to at least 12 characters in the Render dashboard")
    key = _text("GEMINI_API_KEY")
    if not key:
        raise ConfigError("GEMINI_API_KEY is not set (see .env.example)")
    return Settings(
        gemini_api_key=key,
        gemini_models=_list("GEMINI_MODELS", DEFAULT_MODELS),
        gemini_tts_voice=_text("GEMINI_TTS_VOICE", "Kore"),
        elevenlabs_api_key=_text("ELEVENLABS_API_KEY"),
        elevenlabs_voice_id=_text("ELEVENLABS_VOICE_ID"),
        elevenlabs_model=_text("ELEVENLABS_MODEL", "eleven_v4_turbo"),
        testnet_key=_text("BINANCE_TESTNET_API_KEY"),
        testnet_secret=_text("BINANCE_TESTNET_SECRET"),
        symbols=_list("DEFAULT_SYMBOLS", ("BTC/USDT", "ETH/USDT", "SOL/USDT", "EVAA/USDT", "AKE/USDT")),
        app_password=_app_password(env_file),
        host="0.0.0.0" if hosted else _text("APP_HOST", "0.0.0.0"),
        port=_port("PORT", 10000) if hosted else _port("APP_PORT", 8000),
        hosted=hosted,
        https_port=_port("APP_HTTPS_PORT", 8443),
        log_level=_text("LOG_LEVEL", "INFO").upper(),
    )
