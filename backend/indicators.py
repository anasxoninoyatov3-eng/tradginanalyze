"""Technical indicators implemented with pandas/NumPy.

EMA, RSI and ATR are seeded with a simple average and then smoothed recursively,
which matches TradingView / TA-Lib conventions once enough history is supplied.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def _seeded_ewm(series: pd.Series, period: int, alpha: float) -> pd.Series:
    """Exponential smoothing seeded with the SMA of the first `period` valid values."""
    out = pd.Series(np.nan, index=series.index, dtype=float)
    valid = series.dropna()
    if len(valid) < period:
        return out
    seeded = valid.iloc[period - 1 :].astype(float).copy()
    seeded.iloc[0] = valid.iloc[:period].mean()
    out.loc[seeded.index] = seeded.ewm(alpha=alpha, adjust=False).mean()
    return out


def sma(series: pd.Series, period: int) -> pd.Series:
    return series.rolling(period).mean()


def ema(series: pd.Series, period: int) -> pd.Series:
    return _seeded_ewm(series, period, 2.0 / (period + 1))


def rma(series: pd.Series, period: int) -> pd.Series:
    """Wilder's moving average."""
    return _seeded_ewm(series, period, 1.0 / period)


def rsi(close: pd.Series, period: int = 14) -> pd.Series:
    delta = close.diff()
    gain = rma(delta.clip(lower=0), period)
    loss = rma(-delta.clip(upper=0), period)
    total = gain + loss
    # A completely flat market has no gains or losses: report a neutral 50.
    return (100 * gain / total.replace(0, np.nan)).mask(total == 0, 50.0)


def macd(close: pd.Series, fast: int = 12, slow: int = 26, signal: int = 9) -> tuple[pd.Series, pd.Series, pd.Series]:
    line = ema(close, fast) - ema(close, slow)
    signal_line = ema(line, signal)
    return line, signal_line, line - signal_line


def atr(high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14) -> pd.Series:
    previous = close.shift(1)
    true_range = pd.concat([high - low, (high - previous).abs(), (low - previous).abs()], axis=1).max(axis=1)
    return rma(true_range, period)


def bollinger(close: pd.Series, period: int = 20, width: float = 2.0) -> tuple[pd.Series, pd.Series, pd.Series]:
    middle = sma(close, period)
    deviation = close.rolling(period).std(ddof=0)
    return middle + width * deviation, middle, middle - width * deviation


def add_indicators(candles: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of an OHLCV frame with all indicator columns attached."""
    df = candles.copy()
    close = df["close"]
    for period in (20, 50, 200):
        df[f"ema_{period}"] = ema(close, period)
    df["rsi_14"] = rsi(close, 14)
    df["macd"], df["macd_signal"], df["macd_hist"] = macd(close)
    df["atr_14"] = atr(df["high"], df["low"], close, 14)
    df["bb_upper"], df["bb_middle"], df["bb_lower"] = bollinger(close)
    df["volume_sma_20"] = sma(df["volume"], 20)
    return df


def detect_signals(candles: pd.DataFrame) -> list[str]:
    """Confluence events on the last closed candle, used by auto-watch."""
    df = add_indicators(candles)
    last, prev = df.iloc[-1], df.iloc[-2]
    signals: list[str] = []
    if prev["rsi_14"] < 70 <= last["rsi_14"]:
        signals.append("RSI haddan tashqari sotib olingan")
    if prev["rsi_14"] > 30 >= last["rsi_14"]:
        signals.append("RSI haddan tashqari sotilgan")
    if prev["ema_20"] <= prev["ema_50"] and last["ema_20"] > last["ema_50"]:
        signals.append("EMA 20/50 yuqoriga kesishdi")
    if prev["ema_20"] >= prev["ema_50"] and last["ema_20"] < last["ema_50"]:
        signals.append("EMA 20/50 pastga kesishdi")
    window = df.iloc[-21:-1]
    high, low = window["high"].max(), window["low"].min()
    if last["high"] > high and last["close"] < high:
        signals.append("yuqoridagi likvidlik supurildi")
    if last["low"] < low and last["close"] > low:
        signals.append("pastdagi likvidlik supurildi")
    return signals


def swing_levels(df: pd.DataFrame, price: float, wing: int = 3, max_levels: int = 4) -> dict[str, list[float]]:
    """Nearest confirmed swing highs above and swing lows below `price`."""
    window = 2 * wing + 1
    highs = df["high"][df["high"] == df["high"].rolling(window, center=True).max()]
    lows = df["low"][df["low"] == df["low"].rolling(window, center=True).min()]
    return {
        "resistance": sorted({float(v) for v in highs if v > price})[:max_levels],
        "support": sorted({float(v) for v in lows if v < price}, reverse=True)[:max_levels],
    }


def opportunity_score(df: pd.DataFrame) -> float:
    """How clear the setup looks on closed candles. Positive leans long, negative short; 0 is flat."""
    last = add_indicators(df).iloc[-1]
    close = last["close"]
    score = 0.0
    for fast, slow in ((close, last["ema_20"]), (last["ema_20"], last["ema_50"]), (last["ema_50"], last["ema_200"])):
        score += int(fast > slow) - int(fast < slow)  # equal means flat, not bearish
    score += int(last["macd_hist"] > 0) - int(last["macd_hist"] < 0)
    if last["rsi_14"] > 75 or last["rsi_14"] < 25:  # stretched: chasing is worse
        score *= 0.5
    volume = last["volume"] / last["volume_sma_20"] if last["volume_sma_20"] > 0 else 1.0
    score *= min(2.0, max(0.5, volume))
    return float(score) if score == score else 0.0
