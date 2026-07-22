import os
import logging
from typing import List, Dict

# Set up logging configuration
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
    ]
)
logger = logging.getLogger("mt5_harness")

# MT5 Connection Settings
MT5_LOGIN = int(os.getenv("MT5_LOGIN", "0"))  # Replace or set env var
MT5_PASSWORD = os.getenv("MT5_PASSWORD", "")
MT5_SERVER = os.getenv("MT5_SERVER", "")
MT5_PATH = os.getenv("MT5_PATH", "")  # Optional: path to terminal.exe

# LLM Brain Settings
LM_STUDIO_URL = os.getenv("LM_STUDIO_URL", "http://127.0.0.1:1234/v1")
LM_STUDIO_MODEL = os.getenv("LM_STUDIO_MODEL", "qwen3.6-35b-a3b-mtp")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3-flash-preview")

# Risk Management Settings
RISK_PCT_PER_TRADE = float(os.getenv("RISK_PCT_PER_TRADE", "0.01"))
MAX_DAILY_DRAWDOWN_PCT = float(os.getenv("MAX_DAILY_DRAWDOWN_PCT", "0.02"))
ATR_SL_MULTIPLIER = float(os.getenv("ATR_SL_MULTIPLIER", "2.0"))
ATR_TP_MULTIPLIER = float(os.getenv("ATR_TP_MULTIPLIER", "4.0"))
DAILY_TARGET = float(os.getenv("DAILY_TARGET", "50.00"))

# News Sniper Straddle Strategy Settings
SNIPER_STRADDLE_ENABLED = True
STRADDLE_OFFSET_ATR_MULTIPLIER = 1.5
STRADDLE_SL_ATR_MULTIPLIER = 1.0
STRADDLE_TP_ATR_MULTIPLIER = 2.5
SNIPER_NEWS_KEYWORDS = ["CPI", "FOMC", "NFP"]

# Global default backups
STRADDLE_MIN_OFFSET_PIPS = 20.0
STRADDLE_MAX_SPREAD_PIPS = 10.0

# Dynamic Asset Configuration Profile Matrix
ASSET_PROFILES = {
    "XAUUSD": {
        "straddle_min_offset_pips": 20.0,
        "straddle_max_spread_pips": 15.0,
        "atr_sl_multiplier": 2.0,
        "atr_tp_multiplier": 4.0,
        "timeframes": ["M5", "M15", "H1"],
    },
    "GOLD": {
        "straddle_min_offset_pips": 20.0,
        "straddle_max_spread_pips": 15.0,
        "atr_sl_multiplier": 2.0,
        "atr_tp_multiplier": 4.0,
        "timeframes": ["M5", "M15", "H1"],
    },
    "USDJPY": {
        "straddle_min_offset_pips": 15.0,
        "straddle_max_spread_pips": 5.0,
        "atr_sl_multiplier": 2.0,
        "atr_tp_multiplier": 4.0,
        "timeframes": ["M5", "M15", "H1"],
    },
    "STOCK_DEFAULT": {
        "straddle_min_offset_pct": 0.01,  # 1% dynamic price offset floor
        "straddle_max_spread_pips": 15.0,  # 1 pip = $0.01 for stocks
        "atr_sl_multiplier": 1.5,          # Tighter SL for stocks
        "atr_tp_multiplier": 3.0,
        "timeframes": ["M5", "M15"],
    }
}

from typing import Any
def get_symbol_setting(symbol: str, key: str) -> Any:
    """
    Dynamically resolves a configuration setting for a given symbol.
    Supports stock CFDs prefixed/containing '#' and falls back to global configs.
    """
    # Normalize symbol (remove broker specific trailing characters, e.g. #PLTR.m -> #PLTR)
    cleaned_symbol = symbol.upper().split(".")[0]
    
    # 1. Determine profile
    profile = None
    if "#" in cleaned_symbol:
        profile = ASSET_PROFILES.get("STOCK_DEFAULT")
    else:
        # Direct match (e.g. XAUUSD, GOLD, USDJPY)
        profile = ASSET_PROFILES.get(cleaned_symbol)
        if not profile:
            # Map common aliases
            if "GOLD" in cleaned_symbol or "XAU" in cleaned_symbol:
                profile = ASSET_PROFILES.get("XAUUSD")
            elif "JPY" in cleaned_symbol:
                profile = ASSET_PROFILES.get("USDJPY")

    # 2. Get value from profile if key matches
    if profile and key in profile:
        return profile[key]

    # 3. Fall back to global configuration variables
    global_var_name = key.upper()
    return globals().get(global_var_name, None)

# Retry settings
CONNECTION_RETRIES = int(os.getenv("CONNECTION_RETRIES", "3"))
RETRY_DELAY_SECS = float(os.getenv("RETRY_DELAY_SECS", "5.0"))

# Execution settings
FETCH_INTERVAL_SECS = float(os.getenv("FETCH_INTERVAL_SECS", "1.0"))
CANDLE_FETCH_INTERVAL_SECS = float(os.getenv("CANDLE_FETCH_INTERVAL_SECS", "60.0"))

# Symbols to monitor
SYMBOLS: List[str] = [
    s.strip() for s in os.getenv("TRADING_SYMBOLS", "XAUUSD,USDJPY").split(",") if s.strip()
]

# Timeframes mapping
# Timeframe values in MT5:
# M5 = 5, M15 = 15, H1 = 16385
try:
    import MetaTrader5 as mt5
    TIMEFRAMES_MAP: Dict[str, int] = {
        "M5": mt5.TIMEFRAME_M5,
        "M15": mt5.TIMEFRAME_M15,
        "H1": mt5.TIMEFRAME_H1,
    }
    HAS_MT5 = True
except ImportError:
    TIMEFRAMES_MAP = {
        "M5": 5,
        "M15": 15,
        "H1": 16385,
    }
    HAS_MT5 = False
    logger.warning("MetaTrader5 package is not installed. MT5 operations will run in mock/simulation mode.")

import threading
MT5_LOCK = threading.RLock()

