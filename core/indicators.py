import pandas as pd
import numpy as np


def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    """
    Calculates technical indicators: EMA 20, EMA 50, RSI 14, and ATR 14.
    Uses pure pandas/numpy math to avoid external library overhead and compile errors.
    """
    df = df.copy()

    if len(df) == 0:
        return df

    # EMA 20 & EMA 50
    df["ema_20"] = df["close"].ewm(span=20, adjust=False).mean()
    df["ema_50"] = df["close"].ewm(span=50, adjust=False).mean()

    # RSI 14
    if len(df) >= 14:
        delta = df["close"].diff()
        gain = delta.clip(lower=0)
        loss = -delta.clip(upper=0)

        # Wilder's smoothing for RSI uses alpha = 1 / period
        avg_gain = gain.ewm(alpha=1 / 14, adjust=False).mean()
        avg_loss = loss.ewm(alpha=1 / 14, adjust=False).mean()

        rs = avg_gain / avg_loss.replace(0, 1e-10)  # avoid division by zero
        df["rsi_14"] = 100 - (100 / (1 + rs))
        # Handle initial NaN from diff()
        df.loc[df.index[0], "rsi_14"] = np.nan
    else:
        df["rsi_14"] = np.nan

    # ATR 14
    if len(df) >= 2:
        high_low = df["high"] - df["low"]
        high_prev_close = (df["high"] - df["close"].shift(1)).abs()
        low_prev_close = (df["low"] - df["close"].shift(1)).abs()

        tr = pd.concat([high_low, high_prev_close, low_prev_close], axis=1).max(axis=1)
        df["atr_14"] = tr.ewm(alpha=1 / 14, adjust=False).mean()
        # Handle initial NaN from shift()
        df.loc[df.index[0], "atr_14"] = np.nan
    else:
        df["atr_14"] = np.nan

    return df
