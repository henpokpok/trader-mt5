import asyncio
import logging
import random
import time
from typing import Dict, Optional, Any
import pandas as pd
from config import HAS_MT5, TIMEFRAMES_MAP, MT5_LOCK

logger = logging.getLogger("mt5_harness.data_fetcher")

if HAS_MT5:
    import MetaTrader5 as mt5
else:
    mt5 = None


class MT5DataFetcher:
    """
    Fetches real-time tick and historical candle data from MetaTrader 5.
    Uses asyncio.to_thread to wrap synchronous, blocking MT5 API calls
    to prevent event loop blocking.
    """

    def __init__(self):
        # Cache for mock tick random walk
        self._mock_prices = {
            "XAUUSD": {"bid": 2320.50, "spread": 0.18},
            "GOLD": {"bid": 2320.50, "spread": 0.18},
            "USDJPY": {"bid": 157.30, "spread": 0.015},
        }
        self._symbol_mapping = {}

    def _resolve_symbol(self, symbol: str) -> str:
        """
        Translates symbols like XAUUSD to their broker-specific names (e.g. GOLD)
        if the exact name is not found in the MT5 terminal database.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return symbol

            if symbol in self._symbol_mapping:
                return self._symbol_mapping[symbol]

            # Check if symbol exists directly
            if mt5.symbol_info(symbol) is not None:
                self._symbol_mapping[symbol] = symbol
                return symbol

            # Map XAUUSD -> GOLD if XAUUSD is missing but GOLD is available
            if symbol.upper() == "XAUUSD":
                if mt5.symbol_info("GOLD") is not None:
                    logger.info("Symbol 'XAUUSD' not found in MT5. Mapping to 'GOLD'.")
                    self._symbol_mapping[symbol] = "GOLD"
                    return "GOLD"

            # Map GOLD -> XAUUSD if GOLD is missing but XAUUSD is available
            if symbol.upper() == "GOLD":
                if mt5.symbol_info("XAUUSD") is not None:
                    logger.info("Symbol 'GOLD' not found in MT5. Mapping to 'XAUUSD'.")
                    self._symbol_mapping[symbol] = "XAUUSD"
                    return "XAUUSD"

            # Fallback to the symbol name directly
            self._symbol_mapping[symbol] = symbol
            return symbol

    async def fetch_tick_data(self, symbol: str) -> Optional[Dict[str, Any]]:
        """
        Fetches the latest tick (bid, ask, spread) for a given symbol.
        """
        return await asyncio.to_thread(self._fetch_tick_data_sync, symbol)

    def _fetch_tick_data_sync(self, symbol: str) -> Optional[Dict[str, Any]]:
        """
        Synchronous execution of tick data retrieval.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return self._get_mock_tick(symbol)

            resolved_symbol = self._resolve_symbol(symbol)

            try:
                # Check if symbol is visible in Market Watch, if not, try to select it
                info = mt5.symbol_info(resolved_symbol)
                if info is None:
                    logger.error(f"Symbol {resolved_symbol} not found.")
                    return None
                if not info.visible:
                    if not mt5.symbol_select(resolved_symbol, True):
                        logger.error(f"Failed to select symbol {resolved_symbol} in Market Watch.")
                        return None

                tick = mt5.symbol_info_tick(resolved_symbol)
                if tick is None:
                    err = mt5.last_error()
                    logger.warning(
                        f"Failed to fetch tick for {resolved_symbol}. Code: {err[0]}, Description: {err[1]}"
                    )
                    return None

                # Calculate spread in price units
                spread = tick.ask - tick.bid

                return {
                    "symbol": symbol,
                    "time": tick.time,
                    "time_msc": tick.time_msc,
                    "bid": tick.bid,
                    "ask": tick.ask,
                    "last": tick.last,
                    "volume": tick.volume,
                    "spread": spread,
                }
            except Exception as e:
                logger.exception(f"Unexpected error fetching tick for {symbol}: {e}")
                return None

    async def fetch_historical_candles(
        self, symbol: str, timeframe_str: str, count: int = 100
    ) -> Optional[pd.DataFrame]:
        """
        Fetches historical OHLCV candles and formats them as a clean pandas DataFrame.
        """
        if timeframe_str not in TIMEFRAMES_MAP:
            logger.error(
                f"Invalid timeframe: '{timeframe_str}'. Must be one of {list(TIMEFRAMES_MAP.keys())}"
            )
            return None

        timeframe_val = TIMEFRAMES_MAP[timeframe_str]
        return await asyncio.to_thread(
            self._fetch_historical_candles_sync, symbol, timeframe_val, timeframe_str, count
        )

    def _fetch_historical_candles_sync(
        self, symbol: str, timeframe_val: int, timeframe_str: str, count: int
    ) -> Optional[pd.DataFrame]:
        """
        Synchronous execution of historical candle data retrieval.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return self._get_mock_candles(symbol, timeframe_str, count)

            resolved_symbol = self._resolve_symbol(symbol)

            try:
                rates = mt5.copy_rates_from_pos(resolved_symbol, timeframe_val, 0, count)
                if rates is None or len(rates) == 0:
                    err = mt5.last_error()
                    logger.warning(
                        f"Failed to copy rates for {resolved_symbol} ({timeframe_str}). Code: {err[0]}, Description: {err[1]}"
                    )
                    return None


                # Convert numpy structured array to pandas DataFrame
                df = pd.DataFrame(rates)

                # Convert timestamp to human-readable datetime
                df["datetime"] = pd.to_datetime(df["time"], unit="s")

                # Clean and reorder columns for consumption
                cols_order = [
                    "datetime",
                    "open",
                    "high",
                    "low",
                    "close",
                    "tick_volume",
                    "spread",
                    "real_volume",
                ]
                # Ensure all expected columns are present
                for col in cols_order:
                    if col not in df.columns:
                        df[col] = 0

                df = df[cols_order]
                return df

            except Exception as e:
                logger.exception(
                    f"Unexpected error fetching historical candles for {symbol} ({timeframe_str}): {e}"
                )
                return None

    def _get_mock_tick(self, symbol: str) -> Dict[str, Any]:
        """
        Generates simulated ticks with a small random walk.
        """
        base_data = self._mock_prices.get(symbol, {"bid": 100.0, "spread": 0.01})
        bid = base_data["bid"]
        spread = base_data["spread"]

        # Random walk
        change_pct = random.uniform(-0.0002, 0.0002)
        new_bid = round(bid * (1 + change_pct), 5 if "JPY" in symbol else 2)
        base_data["bid"] = new_bid  # Update cache

        new_ask = round(new_bid + spread, 5 if "JPY" in symbol else 2)
        now_time = int(time.time())

        return {
            "symbol": symbol,
            "time": now_time,
            "time_msc": now_time * 1000,
            "bid": new_bid,
            "ask": new_ask,
            "last": new_bid,
            "volume": random.randint(1, 10),
            "spread": round(new_ask - new_bid, 5 if "JPY" in symbol else 2),
        }

    def _get_mock_candles(
        self, symbol: str, timeframe_str: str, count: int
    ) -> pd.DataFrame:
        """
        Generates dummy candle data.
        """
        now = pd.Timestamp.now()
        freq_map = {"M5": "5min", "M15": "15min", "H1": "1h"}
        freq = freq_map.get(timeframe_str, "5min")

        # Generate timestamps backwards
        date_range = pd.date_range(end=now, periods=count, freq=freq)

        # Get base bid for the symbol
        base_price = self._mock_prices.get(symbol, {"bid": 100.0})["bid"]

        data = []
        current_close = base_price
        for i in range(count):
            price_delta = current_close * random.uniform(-0.002, 0.002)
            open_p = current_close
            close_p = open_p + price_delta
            high_p = max(open_p, close_p) + abs(current_close * random.uniform(0, 0.001))
            low_p = min(open_p, close_p) - abs(current_close * random.uniform(0, 0.001))

            # Update for next iteration
            current_close = close_p

            data.append(
                {
                    "datetime": date_range[i],
                    "open": round(open_p, 5 if "JPY" in symbol else 2),
                    "high": round(high_p, 5 if "JPY" in symbol else 2),
                    "low": round(low_p, 5 if "JPY" in symbol else 2),
                    "close": round(close_p, 5 if "JPY" in symbol else 2),
                    "tick_volume": random.randint(50, 500),
                    "spread": random.randint(10, 30),
                    "real_volume": 0,
                }
            )

        return pd.DataFrame(data)
