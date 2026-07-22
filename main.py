import asyncio
import json
import logging
import time
import threading
from typing import Dict, Any, Optional
import pandas as pd

import config
from core.mt5_connector import MT5Connector
from core.data_fetcher import MT5DataFetcher
from core.indicators import add_indicators
from core.news_fetcher import NewsFetcher
from core.llm_brain import LLMBrain
from core.execution import OrderExecutor

logger = logging.getLogger("mt5_harness.orchestrator")


class TradingOrchestrator:
    """
    Coordinates data fetching, technical indicators calculations, news events monitoring,
    risk checks, state consolidation, LLM decision-making, and trade execution.
    """

    def __init__(self):
        from collections import deque
        import os
        import time
        self.decision_history = deque(maxlen=5)
        self.trade_history = deque(maxlen=10)

        # Stateful Regime Hysteresis variables
        self.current_regime = "STANDBY"
        self.last_regime_switch_time = 0.0
        self.last_news_mins = {}
        self.triggered_straddles = set()
        self.news_sniper_active = False
        self.active_straddle_orders = []
        self.last_extended_stats = {
            "total_trades": 0,
            "today_trades": 0,
            "today_pnl": 0.0,
            "avg_profit_per_day": 0.0
        }
        self.pre_weekend_sweep_done = False

        # Load history from file on startup if it exists
        self.daily_deals = []
        self.state_file_lock = threading.Lock()
        self.dataset_file_lock = threading.Lock()
        import os
        if os.path.exists("shared_state.json"):
            try:
                with self.state_file_lock:
                    with open("shared_state.json", "r") as f:
                        saved_state = json.load(f)
                        for d in saved_state.get("decision_history", []):
                            self.decision_history.append(d)
                        for t in saved_state.get("trade_history", []):
                            self.trade_history.append(t)
                        self.current_market_state = saved_state.get("current_market_state", {})
                        
                        # Clean up old deals (older than 7 days) to manage state size
                        from datetime import datetime, timedelta
                        cutoff = datetime.now() - timedelta(days=7)
                        for deal in saved_state.get("daily_deals", []):
                            try:
                                deal_time = datetime.strptime(deal.get("timestamp", "2000-01-01 00:00:00"), "%Y-%m-%d %H:%M:%S")
                                if deal_time >= cutoff:
                                    self.daily_deals.append(deal)
                            except Exception:
                                pass
                logger.info(f"Loaded {len(self.decision_history)} decisions, {len(self.trade_history)} trades, {len(self.daily_deals)} daily deals, and cached market state.")
            except Exception as e:
                logger.warning(f"Could not load previous history from shared_state.json: {e}")

        self.connector = MT5Connector()
        self.data_fetcher = MT5DataFetcher()
        self.news_fetcher = NewsFetcher()
        self.llm_brain = LLMBrain()
        self.executor = OrderExecutor(trade_history=self.trade_history, daily_deals=self.daily_deals)
        self.running = False

        # Live State Buffers
        self.latest_ticks: Dict[str, Dict[str, Any]] = {}
        self.candles: Dict[str, Dict[str, pd.DataFrame]] = {
            symbol: {} for symbol in config.SYMBOLS
        }

        # Consolidated market state representation
        self.current_market_state: Dict[str, Any] = {}

        # Last confirmed LLM decision (carried forward to the processing state)
        self.last_decision: Optional[Dict[str, Any]] = None

        # Data Harvester path configuration
        project_root = os.path.dirname(os.path.abspath(__file__))
        if project_root.replace('\\', '/').endswith('scratch/mt5-harness'):
            self.dataset_path = os.path.join(project_root, "golden_dataset.jsonl")
        else:
            self.dataset_path = os.path.join(project_root, "scratch", "mt5-harness", "golden_dataset.jsonl")

        # Async tasks references
        self._tasks = []

    async def start(self) -> None:
        """
        Starts the orchestrator, connects to MT5, performs warmups, and runs async loops.
        """
        logger.info("Starting Trading Orchestrator (Phase 4 - Risk & Execution)...")

        # 1. Initialize MT5 Connection
        connected = await self.connector.initialize()
        if not connected:
            logger.critical("Could not connect to MT5. Exiting orchestrator.")
            return

        self.running = True

        # 2. Run initial historical data fetch and calculate indicators to warm up buffers
        await self._warmup_candles()

        # 3. Compile the initial market state and fetch first decision/execute it
        await self._update_market_state()

        # 4. Schedule periodic loops
        self._tasks.append(asyncio.create_task(self._tick_loop()))
        self._tasks.append(asyncio.create_task(self._candle_loop()))
        self._tasks.append(asyncio.create_task(self._health_check_loop()))

        logger.info("Orchestrator fully started. Monitoring tasks...")

        # Wait until execution is cancelled
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def stop(self) -> None:
        """
        Gracefully stops the orchestrator and cleans up resources.
        """
        logger.info("Stopping Trading Orchestrator...")
        self.running = False

        # Cancel all background tasks
        for task in self._tasks:
            if not task.done():
                task.cancel()

        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

        # Shutdown MT5 connection
        await self.connector.shutdown()
        logger.info("Orchestrator stopped.")

    async def _warmup_candles(self) -> None:
        """
        Performs initial fetch of OHLCV candles, computes indicators, and warms up the cache.
        """
        logger.info("Warming up candle and indicator cache...")
        for symbol in config.SYMBOLS:
            timeframes = config.get_symbol_setting(symbol, "timeframes")
            if not timeframes:
                timeframes = list(config.TIMEFRAMES_MAP.keys())
            for tf_str in timeframes:
                df = await self.data_fetcher.fetch_historical_candles(
                    symbol, tf_str, count=50
                )
                if df is not None and not df.empty:
                    df_indicators = add_indicators(df)
                    self.candles[symbol][tf_str] = df_indicators

                    last_row = df_indicators.iloc[-1]
                    logger.info(
                        f"Warmed up {symbol} {tf_str} | Close: {last_row['close']:.5f} | "
                        f"EMA20: {last_row['ema_20']:.5f} | RSI14: {last_row['rsi_14']:.2f} | "
                        f"ATR14: {last_row['atr_14']:.5f}"
                    )
                else:
                    logger.warning(
                        f"Failed to fetch initial candles for {symbol} {tf_str}"
                    )

    async def _tick_loop(self) -> None:
        """
        Asynchronous periodic loop to fetch and store real-time tick data.
        """
        logger.info(
            f"Starting real-time tick loop with poll interval {config.FETCH_INTERVAL_SECS}s"
        )
        while self.running:
            try:
                from datetime import datetime, timezone
                now_utc = datetime.now(timezone.utc)
                weekday = now_utc.weekday()
                hour = now_utc.hour
                is_closed = (weekday == 4 and hour >= 21) or (weekday == 5) or (weekday == 6 and hour < 22)
                
                if is_closed:
                    logger.debug("Market Session Guardrail: Tick loop sleeping (weekend).")
                    await asyncio.sleep(1800)
                    continue

                # Straddle Timing and Hard Expiration Check
                from core.execution import HAS_MT5
                now_epoch = time.time()
                try:
                    news_events = await self.news_fetcher.fetch_upcoming_events()
                    for event in news_events:
                        if event.get("impact_level") == "HIGH":
                            event_name = event.get("event_name", "")
                            if any(keyword.upper() in event_name.upper() for keyword in config.SNIPER_NEWS_KEYWORDS):
                                scheduled_epoch = event.get("scheduled_epoch")
                                if scheduled_epoch is None:
                                    scheduled_epoch = now_epoch + (event.get("time_remaining_mins", 0) * 60)
                                
                                time_remaining_secs = scheduled_epoch - now_epoch

                                # Straddle Setup: exactly 3 minutes before scheduled time
                                if 170.0 <= time_remaining_secs <= 185.0:
                                    event_id = f"{event_name}_{scheduled_epoch}"
                                    if event_id not in self.triggered_straddles:
                                        logger.info(f"⏳ News Sniper Straddle Setup Triggered for: '{event_name}' ({time_remaining_secs:.1f}s remaining)")
                                        self.triggered_straddles.add(event_id)
                                        for sym in config.SYMBOLS:
                                            await self.executor.setup_sniper_straddle(sym, self.current_market_state)

                                # Hard Expiration: T+10 minutes
                                if time_remaining_secs <= -600.0:
                                    for sym in config.SYMBOLS:
                                        resolved_sym = sym
                                        if HAS_MT5:
                                            try:
                                                resolved_sym = self.data_fetcher._resolve_symbol(sym)
                                            except Exception:
                                                pass
                                        pending_orders = await asyncio.to_thread(self.executor._get_pending_orders_sync, resolved_sym)
                                        straddle_pendings = [o for o in pending_orders if "REGIME_SNIPER_STRADDLE" in getattr(o, "comment", "")]
                                        if straddle_pendings:
                                            logger.warning(f"⏰ Hard Expiration window (T+10m) reached. Purging unfilled pending straddle orders for {sym}.")
                                            for order in straddle_pendings:
                                                ticket = getattr(order, "ticket", getattr(order, "order", 0))
                                                if ticket > 0:
                                                    await self.executor.cancel_pending_order(ticket, resolved_sym)
                except Exception as e:
                    logger.error(f"Error executing straddle audit: {e}")

                for symbol in config.SYMBOLS:
                    tick = await self.data_fetcher.fetch_tick_data(symbol)
                    if tick:
                        self.latest_ticks[symbol] = tick
                        logger.debug(
                            f"Tick Update | {symbol} | Bid: {tick['bid']} | Ask: {tick['ask']} | Spread: {tick['spread']:.5f}"
                        )
                        await self._on_tick_update(symbol, tick)

                await asyncio.sleep(config.FETCH_INTERVAL_SECS)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in tick loop: {e}", exc_info=True)
                await asyncio.sleep(1.0)

    async def _candle_loop(self) -> None:
        """
        Asynchronous periodic loop to fetch historical candles, recalculate indicators, and compile state.
        """
        logger.info(
            f"Starting OHLCV candle update loop with poll interval {config.CANDLE_FETCH_INTERVAL_SECS}s"
        )
        while self.running:
            try:
                from datetime import datetime, timezone
                now_utc = datetime.now(timezone.utc)
                weekday = now_utc.weekday()
                hour = now_utc.hour
                minute = now_utc.minute
                
                is_closed = (weekday == 4 and hour >= 21) or (weekday == 5) or (weekday == 6 and hour < 22)
                is_pre_weekend_blackout = (weekday == 4 and hour == 20 and minute >= 30)

                if not is_pre_weekend_blackout:
                    self.pre_weekend_sweep_done = False

                if is_closed:
                    logger.info("Market Session Guardrail: Weekend detected. Running closed state update.")
                    await self._handle_market_closed_state()
                    await asyncio.sleep(1800)
                    continue

                if is_pre_weekend_blackout:
                    await self._handle_pre_weekend_blackout()
                    await asyncio.sleep(60)
                    continue

                # Connection Heartbeat Validation (Zero-Delay Verification)
                from core.execution import HAS_MT5
                if HAS_MT5:
                    import MetaTrader5 as mt5
                    terminal_info = await asyncio.to_thread(mt5.terminal_info)
                    if terminal_info is None or not getattr(terminal_info, "connected", False):
                        logger.critical("MT5 terminal disconnected from broker. Activating safety STANDBY bypass.")
                        self.current_regime = "STANDBY"
                        await asyncio.sleep(5.0)
                        continue

                await asyncio.sleep(config.CANDLE_FETCH_INTERVAL_SECS)
                for symbol in config.SYMBOLS:
                    timeframes = config.get_symbol_setting(symbol, "timeframes")
                    if not timeframes:
                        timeframes = list(config.TIMEFRAMES_MAP.keys())
                    for tf_str in timeframes:
                        df = await self.data_fetcher.fetch_historical_candles(
                            symbol, tf_str, count=50
                        )
                        if df is not None and not df.empty:
                            df_indicators = add_indicators(df)
                            self.candles[symbol][tf_str] = df_indicators
                            await self._on_candle_update(symbol, tf_str, df_indicators)

                # Consolidate state, query decision, and execute
                await self._update_market_state()

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in candle loop: {e}", exc_info=True)

    async def _health_check_loop(self) -> None:
        """
        Asynchronous loop to monitor connection health and trigger reconnections if lost.
        """
        while self.running:
            try:
                await asyncio.sleep(10.0)
                is_healthy = await self.connector.check_connection()
                if not is_healthy:
                    logger.error(
                        "MT5 Connection health check failed! Attempting reconnection..."
                    )
                    reconnected = await self.connector.initialize()
                    if reconnected:
                        logger.info("Reconnection successful.")
                    else:
                        logger.critical(
                            "Reconnection attempt failed. Will retry in next cycle."
                        )
                else:
                    logger.debug("MT5 connection is healthy.")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in health check loop: {e}", exc_info=True)

    async def _update_market_state(self) -> None:
        """
        Gathers latest ticks, processed indicators, and macro news, updates state,
        queries the LLM brain, and executes orders.
        """
        # Fetch news events
        news_events = await self.news_fetcher.fetch_upcoming_events()

        # Track if any high-impact news event just passed (crosses 0 remaining mins)
        news_passed = False
        for event in news_events:
            if event.get("impact_level") == "HIGH":
                name = event.get("event_name")
                mins = event.get("time_remaining_mins")
                if name and mins is not None:
                    last_mins = self.last_news_mins.get(name)
                    if last_mins is not None and last_mins >= 0 and mins < 0:
                        news_passed = True
                        logger.info(f"News Event Passed: '{name}' has just occurred (time_remaining_mins: {mins:.1f}m). Triggering pending orders purge.")
                    self.last_news_mins[name] = mins
        
        if news_passed:
            await self.executor.purge_all_pending_orders()

        # Build technical indicators snapshot
        tech_indicators_snapshot = {}
        for symbol in config.SYMBOLS:
            tech_indicators_snapshot[symbol] = {}
            for tf_str in self.candles.get(symbol, {}).keys():
                df = self.candles[symbol][tf_str]
                if df is not None and not df.empty:
                    last_row = df.iloc[-1]
                    tech_indicators_snapshot[symbol][tf_str] = {
                        "datetime": (
                            last_row["datetime"].isoformat()
                            if isinstance(last_row["datetime"], pd.Timestamp)
                            else str(last_row["datetime"])
                        ),
                        "close": float(last_row["close"]),
                        "ema_20": (
                            float(last_row["ema_20"])
                            if pd.notna(last_row["ema_20"])
                            else None
                        ),
                        "ema_50": (
                            float(last_row["ema_50"])
                            if pd.notna(last_row["ema_50"])
                            else None
                        ),
                        "rsi_14": (
                            float(last_row["rsi_14"])
                            if pd.notna(last_row["rsi_14"])
                            else None
                        ),
                        "atr_14": (
                            float(last_row["atr_14"])
                            if pd.notna(last_row["atr_14"])
                            else None
                        ),
                    }

        # Build ticks snapshot (forcing a live terminal tick fetch)
        ticks_snapshot = {}
        for symbol in config.SYMBOLS:
            tick = await self.data_fetcher.fetch_tick_data(symbol)
            if not tick:
                # Fallback to cached tick if live fetch fails
                tick = self.latest_ticks.get(symbol)
            else:
                # Update cache with the live tick
                self.latest_ticks[symbol] = tick
                
            if tick:
                ticks_snapshot[symbol] = {
                    "bid": tick["bid"],
                    "ask": tick["ask"],
                    "spread": tick["spread"],
                    "time": tick["time"],
                }

        # Fetch active open positions and pending orders dynamically
        positions_current = await asyncio.to_thread(self.executor._get_positions_sync)
        pending_current = await asyncio.to_thread(self.executor._get_pending_orders_sync)
        
        open_positions_list = []
        for pos in positions_current:
            pos_type = "BUY" if pos.type == 0 else "SELL"
            open_positions_list.append({
                "ticket": int(pos.ticket),
                "symbol": self._normalize_position_symbol(str(pos.symbol)),
                "type": pos_type,
                "volume": float(pos.volume),
                "price_open": float(getattr(pos, 'price_open', 0.0)),
                "sl": float(getattr(pos, 'sl', 0.0)),
                "tp": float(getattr(pos, 'tp', 0.0)),
                "price_current": float(getattr(pos, 'price_current', 0.0)),
                "profit": float(getattr(pos, 'profit', 0.0)),
                "comment": str(getattr(pos, 'comment', ""))
            })

        pending_orders_list = []
        for o in pending_current:
            type_val = int(o.type)
            type_str = "PENDING"
            if type_val in (2, 4):
                type_str = "BUY"
            elif type_val in (3, 5):
                type_str = "SELL"
            pending_orders_list.append({
                "ticket": int(o.ticket),
                "symbol": self._normalize_position_symbol(str(o.symbol)),
                "type": type_str,
                "type_raw": type_val,
                "volume": float(getattr(o, 'volume_initial', getattr(o, 'volume_current', getattr(o, 'volume', 0.0)))),
                "price_open": float(getattr(o, 'price_open', 0.0)),
                "sl": float(getattr(o, 'sl', 0.0)),
                "tp": float(getattr(o, 'tp', 0.0)),
                "comment": str(getattr(o, 'comment', ""))
            })

        # Compute position locks (Dual-Slot Matrix Controller)
        position_locks = {}
        for symbol in config.SYMBOLS:
            symbol_positions = [pos for pos in open_positions_list if pos["symbol"] == symbol]
            symbol_pending = [o for o in pending_orders_list if o["symbol"] == symbol]
            # Expose base lock for backward compatibility/dashboard
            position_locks[symbol] = (len(symbol_positions) + len(symbol_pending)) > 0
            
            # Segregate locks for Core and Satellite slots (counting both active and pending)
            has_core = any(any(x in pos.get("comment", "") for x in ("REGIME_TREND", "TREND_FOL", "TREND_FOLLOWER")) for pos in symbol_positions + symbol_pending)
            has_satellite = any(any(x in pos.get("comment", "") for x in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")) for pos in symbol_positions + symbol_pending)
            
            position_locks[f"{symbol}_CORE"] = has_core
            position_locks[f"{symbol}_SATELLITE"] = has_satellite

        # Compute News Sniper Straddle Telemetry
        self.news_sniper_active = False
        if config.SNIPER_STRADDLE_ENABLED:
            for event in news_events:
                if event.get("impact_level") == "HIGH":
                    event_name = event.get("event_name", "")
                    if any(keyword.upper() in event_name.upper() for keyword in config.SNIPER_NEWS_KEYWORDS):
                        scheduled_epoch = event.get("scheduled_epoch")
                        if scheduled_epoch is None:
                            scheduled_epoch = time.time() + (event.get("time_remaining_mins", 0) * 60)
                        
                        time_remaining_secs = scheduled_epoch - time.time()
                        # Active window is T-3m to T+10m
                        if -600 <= time_remaining_secs <= 180:
                            self.news_sniper_active = True
                            break

        self.active_straddle_orders = []
        for o in pending_current:
            comment = getattr(o, "comment", "")
            if "REGIME_SNIPER_STRADDLE" in comment:
                type_val = int(o.type)
                type_str = "BUY_STOP" if type_val == 4 else ("SELL_STOP" if type_val == 5 else "PENDING")
                self.active_straddle_orders.append({
                    "ticket": int(o.ticket),
                    "symbol": self._normalize_position_symbol(str(o.symbol)),
                    "type": type_str,
                    "volume": float(getattr(o, 'volume_initial', getattr(o, 'volume_current', getattr(o, 'volume', 0.0)))),
                    "price_open": float(getattr(o, 'price_open', 0.0)),
                    "sl": float(getattr(o, 'sl', 0.0)),
                    "tp": float(getattr(o, 'tp', 0.0))
                })

        # -----------------------------------------------------------------
        # Stateful Regime Deterministic Math Pre-Filtering Context
        # -----------------------------------------------------------------
        math_market_context = {}
        
        # Calculate closest high-impact news event
        closest_high_news = None
        min_abs_mins = None
        for event in news_events:
            if event.get("impact_level") == "HIGH":
                mins = event.get("time_remaining_mins")
                if mins is not None:
                    if min_abs_mins is None or abs(mins) < min_abs_mins:
                        min_abs_mins = abs(mins)
                        closest_high_news = event
                        
        news_mins = closest_high_news.get("time_remaining_mins") if closest_high_news else None
        
        # Enforce case-insensitive matching for targeted news events
        is_sniper_event = False
        if closest_high_news:
            event_name = closest_high_news.get("event_name", "").upper()
            if any(keyword.upper() in event_name for keyword in config.SNIPER_NEWS_KEYWORDS):
                is_sniper_event = True

        # Deactivate standard hard-blocking Pre-News Blackout filter for targeted sniper events
        if config.SNIPER_STRADDLE_ENABLED and is_sniper_event:
            is_pre_news_blackout = False
        else:
            is_pre_news_blackout = (news_mins is not None and -1 <= news_mins <= 15)

        is_post_news_momentum = (news_mins is not None and -15 <= news_mins < -1)
        
        lock_active = False
        remaining_lock_time = 0.0
        if self.last_regime_switch_time > 0.0:
            elapsed = time.time() - self.last_regime_switch_time
            if elapsed < 15 * 60:
                lock_active = True
                remaining_lock_time = (15 * 60) - elapsed

        # Regime Lock Emergency Break Valve
        break_lock = False
        for symbol in config.SYMBOLS:
            tf_m5 = tech_indicators_snapshot.get(symbol, {}).get("M5", {})
            tf_m15 = tech_indicators_snapshot.get(symbol, {}).get("M15", {})
            
            m5_close = tf_m5.get("close")
            m5_ema50 = tf_m5.get("ema_50")
            m5_atr = tf_m5.get("atr_14")
            m5_rsi = tf_m5.get("rsi_14")
            
            m15_close = tf_m15.get("close")
            m15_ema50 = tf_m15.get("ema_50")
            m15_atr = tf_m15.get("atr_14")
            m15_rsi = tf_m15.get("rsi_14")
            
            # Check 1.5x ATR Breakout from EMA50
            m5_breakout = (m5_close and m5_ema50 and m5_atr and abs(m5_close - m5_ema50) > 1.5 * m5_atr)
            m15_breakout = (m15_close and m15_ema50 and m15_atr and abs(m15_close - m15_ema50) > 1.5 * m15_atr)
            
            # Check extreme RSI prints
            extreme_rsi_overbought = (m5_rsi and m15_rsi and m5_rsi > 75 and m15_rsi > 75)
            extreme_rsi_oversold = (m5_rsi and m15_rsi and m5_rsi < 25 and m15_rsi < 25)
            extreme_rsi = extreme_rsi_overbought or extreme_rsi_oversold
            
            if (m5_breakout or m15_breakout) and extreme_rsi:
                break_lock = True
                logger.warning(
                    f"Regime Lock Emergency Break Valve TRIGGERED for {symbol}: "
                    f"ATR Breakout (M5: {m5_breakout}, M15: {m15_breakout}), RSI Extreme: {extreme_rsi}. "
                    f"Force-breaking the 15-minute lock."
                )
                break
                
        if break_lock:
            lock_active = False
            remaining_lock_time = 0.0

        math_market_context["news_proximity"] = {
            "closest_high_impact_event": closest_high_news.get("event_name") if closest_high_news else None,
            "time_remaining_mins": news_mins,
            "is_pre_news_blackout": is_pre_news_blackout,
            "is_post_news_momentum": is_post_news_momentum,
        }
        
        for symbol in config.SYMBOLS:
            math_market_context[symbol] = {}
            for tf in ("M5", "M15", "H1"):
                tf_data = tech_indicators_snapshot.get(symbol, {}).get(tf, {})
                close = tf_data.get("close")
                ema20 = tf_data.get("ema_20")
                ema50 = tf_data.get("ema_50")
                if close and ema20 and ema50:
                    math_market_context[symbol][f"ema_spread_{tf}"] = abs(ema20 - ema50) / close
                else:
                    math_market_context[symbol][f"ema_spread_{tf}"] = None
                    
            h1_data = tech_indicators_snapshot.get(symbol, {}).get("H1", {})
            m15_data = tech_indicators_snapshot.get(symbol, {}).get("M15", {})
            
            h1_close = h1_data.get("close")
            h1_ema20 = h1_data.get("ema_20")
            h1_ema50 = h1_data.get("ema_50")
            
            m15_close = m15_data.get("close")
            m15_ema20 = m15_data.get("ema_20")
            m15_ema50 = m15_data.get("ema_50")
            
            is_sniper_active = False
            if config.SNIPER_STRADDLE_ENABLED and is_sniper_event:
                if news_mins is not None and -10 <= news_mins <= 3:
                    is_sniper_active = True

            if is_sniper_active:
                s_regime = "SNIPER_STRADDLE"
            elif is_pre_news_blackout:
                s_regime = "STANDBY"
            elif is_post_news_momentum:
                s_regime = "NEWS_HUNTER"
            elif (h1_close and h1_ema20 and h1_ema50 and m15_close and m15_ema20 and m15_ema50):
                bullish_h1 = h1_close > h1_ema20 > h1_ema50
                bearish_h1 = h1_close < h1_ema20 < h1_ema50
                bullish_m15 = m15_close > m15_ema20 > m15_ema50
                bearish_m15 = m15_close < m15_ema20 < m15_ema50
                
                # Dynamic Breakout Trend Check (higher weight on ATR expansion)
                m15_atr = m15_data.get("atr_14", 0.0)
                is_breakout_trend = False
                if m15_close and m15_ema50 and m15_atr > 0:
                    is_breakout_trend = abs(m15_close - m15_ema50) > 1.5 * m15_atr
                
                if (bullish_h1 and bullish_m15) or (bearish_h1 and bearish_m15) or is_breakout_trend:
                    s_regime = "TREND_FOLLOWER"
                else:
                    s_regime = "RANGE_SNIPER"
            else:
                s_regime = "RANGE_SNIPER"
                
            if lock_active:
                math_market_context[symbol]["suggested_regime"] = self.current_regime
                math_market_context[symbol]["regime_locked"] = True
                math_market_context[symbol]["remaining_lock_time_secs"] = remaining_lock_time
            else:
                math_market_context[symbol]["suggested_regime"] = s_regime
                math_market_context[symbol]["regime_locked"] = False

        # Consolidate into market state dict
        self.current_market_state = {
            "timestamp": pd.Timestamp.now().isoformat(),
            "ticks": ticks_snapshot,
            "technical_indicators": tech_indicators_snapshot,
            "upcoming_news": news_events,
            "open_positions": open_positions_list,
            "pending_orders": pending_orders_list,
            "position_locks": position_locks,
            "math_market_context": math_market_context
        }

        logger.info(
            "Consolidated current_market_state:\n"
            + json.dumps(self.current_market_state, indent=2)
        )

        # 4. Write an intermediate 'processing' state so the dashboard shows
        #    the LLM is actively working instead of blanking the previous result.
        try:
            account_info_pre = await asyncio.to_thread(self.executor._get_account_info_sync)
            balance_pre = account_info_pre.balance if account_info_pre else 0.0
            equity_pre = account_info_pre.equity if account_info_pre else 0.0
            drawdown_pre = (balance_pre - equity_pre) / balance_pre if balance_pre > 0 else 0.0

            processing_state = {
                "timestamp": pd.Timestamp.now().isoformat(),
                "timestamp_epoch": time.time(),
                "account_info": {
                    "balance": balance_pre,
                    "equity": equity_pre,
                    "drawdown": drawdown_pre,
                },
                "news_sniper_active": getattr(self, "news_sniper_active", False),
                "active_straddle_orders": getattr(self, "active_straddle_orders", []),
                "current_market_state": self.current_market_state,
                "latest_decision": {
                    "symbol": "NONE",
                    "action": "HOLD",
                    "reasoning": "AI Brain is processing market data...",
                    "confidence_score": 0.0,
                    "backend_used": "Processing...",
                },
                "latest_raw_thinking": "<thinking>\n[AI Brain is actively reflecting on market data...]\n</thinking>",
                # Carry the last confirmed decision so the dashboard can still display it
                "last_decision": self.last_decision,
                "extended_stats": self.last_extended_stats,
                "circuit_breaker_status": {
                    "trading_halted": self.executor.trading_halted,
                },
                "decision_history": list(self.decision_history),
                "trade_history": list(self.trade_history),
                "open_positions": self.current_market_state.get("open_positions", []),
                "pending_orders": self.current_market_state.get("pending_orders", [])
            }
            self._save_state_atomic(processing_state, "shared_state.json")
        except Exception as e:
            logger.debug(f"Could not write processing state: {e}")

        # 5. Pass market state to LLM Brain to fetch structural decision
        decision = await self.llm_brain.get_decision(self.current_market_state)

        # Stateful Regime Hysteresis Switch Lock & Action-Regime Mismatch Valve
        proposed_regime = getattr(decision, "selected_regime", "STANDBY")
        
        if proposed_regime != self.current_regime:
            if self.executor.trading_halted:
                logger.info(
                    "Regime transition bypass due to drawdown circuit breaker halt. "
                    "Forcing current_regime to STANDBY."
                )
                self.current_regime = "STANDBY"
                self.last_regime_switch_time = 0.0
                decision.selected_regime = "STANDBY"
            else:
                # Check 15-minute lock (bypassed for time-critical SNIPER_STRADDLE regime)
                elapsed = time.time() - self.last_regime_switch_time
                if proposed_regime != "SNIPER_STRADDLE" and self.last_regime_switch_time > 0.0 and elapsed < 15 * 60:
                    logger.warning(
                        f"Regime Switch BLOCKED: Attempted to switch from {self.current_regime} "
                        f"to {proposed_regime}, but 15-minute hysteresis lock is active. "
                        f"Remaining lock time: {15 * 60 - elapsed:.1f}s."
                    )
                    
                    # Action-Regime Mismatch Valve
                    if decision.action in ["BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"]:
                        logger.warning(
                            f"Action-Regime Mismatch Valve: Intercepted entry action '{decision.action}' "
                            f"under blocked regime '{proposed_regime}'. Forcing action to 'HOLD' to "
                            f"prevent instant stop-out in mismatching locked regime '{self.current_regime}'."
                        )
                        decision.action = "HOLD"
                    
                    decision.selected_regime = self.current_regime
                else:
                    logger.info(
                        f"Regime Switch APPROVED: Transitioning from {self.current_regime} "
                        f"to {proposed_regime}. Resetting 15-minute hysteresis lock."
                    )
                    self.current_regime = proposed_regime
                    self.last_regime_switch_time = time.time()
                    decision.selected_regime = proposed_regime

                    # Purge any unfilled pending orders leftover from previous regime
                    await self.executor.purge_all_pending_orders(symbol=decision.symbol)
        else:
            # Maintain selected_regime
            decision.selected_regime = self.current_regime

        # Position Lock Guard Override (Dual-Slot Matrix Controller & Conflict Valve)
        decision_symbol_normalized = decision.symbol
        if decision_symbol_normalized in ["GOLD", "XAUUSD"]:
            decision_symbol_normalized = "XAUUSD"

        if decision.action in ["BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"]:
            # Find open positions and pending orders for this symbol
            symbol_positions = [pos for pos in open_positions_list if pos["symbol"] == decision_symbol_normalized]
            symbol_pending = [o for o in pending_orders_list if o["symbol"] == decision_symbol_normalized]
            core_pos = None
            satellite_pos = None
            for p in symbol_positions + symbol_pending:
                comment = p.get("comment", "")
                if any(x in comment for x in ("REGIME_TREND", "TREND_FOL", "TREND_FOLLOWER")):
                    core_pos = p
                elif any(x in comment for x in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")):
                    satellite_pos = p

            proposed_regime = decision.selected_regime
            
            # Stop Loss Cooling Guard Check
            if self.executor.check_sl_cooling_guard(decision_symbol_normalized, proposed_regime):
                logger.warning(
                    f"Stop Loss Cooling Guard Override: {decision.symbol} is under a 30-minute cool-down "
                    f"for regime '{proposed_regime}' due to consecutive losses. Overriding action to HOLD."
                )
                decision.action = "HOLD"
            
            # Check slot capacity limit (1 position/order per slot)
            if proposed_regime == "TREND_FOLLOWER":
                if core_pos is not None:
                    logger.warning(
                        f"Position Lock Guard Override: Core Slot (Long-Term) is already occupied for {decision.symbol}. "
                        f"Overriding action to HOLD."
                    )
                    decision.action = "HOLD"
            elif proposed_regime in ("NEWS_HUNTER", "RANGE_SNIPER", "SNIPER_STRADDLE"):
                if satellite_pos is not None:
                    logger.warning(
                        f"Position Lock Guard Override: Satellite Slot (Short-Term) is already occupied for {decision.symbol}. "
                        f"Overriding action to HOLD."
                    )
                    decision.action = "HOLD"
            else:
                logger.warning(
                    f"Position Lock Guard Override: Attempted entry under standby/invalid regime '{proposed_regime}' for {decision.symbol}. "
                    f"Overriding action to HOLD."
                )
                decision.action = "HOLD"

            if decision.action in ["BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"]:
                if proposed_regime in ("NEWS_HUNTER", "RANGE_SNIPER", "SNIPER_STRADDLE"):
                    # Satellite Slot proposes entry
                    if core_pos is not None:
                        core_type = core_pos["type"]  # "BUY" or "SELL"
                        proposed_type = "BUY" if "BUY" in decision.action else "SELL"
                        if core_type == proposed_type:
                            logger.info(
                                f"Conflict Valve: Satellite Slot proposing entry in SAME direction ({proposed_type}) "
                                f"as active Core Slot. Allowing Pyramiding."
                            )
                        else:
                            # Opposite direction: check Break-Even guard of the Core position
                            # If Core slot is occupied by a pending order, it cannot be at break-even since it hasn't filled
                            is_core_pending = "type_raw" in core_pos
                            be_triggered = False
                            
                            if not is_core_pending:
                                core_sl = core_pos.get("sl", 0.0)
                                core_open = core_pos.get("price_open", 0.0)
                                if core_type == "BUY":
                                    if core_sl >= core_open and core_sl > 0:
                                        be_triggered = True
                                elif core_type == "SELL":
                                    if core_sl <= core_open and core_sl > 0:
                                        be_triggered = True
                            
                            if be_triggered:
                                logger.info(
                                    f"Conflict Valve: Satellite Slot proposing opposite entry ({decision.action}) "
                                    f"while Core Slot is active ({core_type}). Core position SL ({core_pos.get('sl', 0.0):.5f}) is "
                                    f"equal to or better than entry ({core_pos.get('price_open', 0.0):.5f}). Break-Even triggered. Allowing entry."
                                )
                            else:
                                if is_core_pending:
                                    logger.warning(
                                        f"Conflict Valve BLOCKED: Satellite Slot proposing opposite entry ({decision.action}) "
                                        f"while Core Slot is active as a PENDING order. Overriding action to HOLD to prevent hedging lockdown."
                                    )
                                else:
                                    logger.warning(
                                        f"Conflict Valve BLOCKED: Satellite Slot proposing opposite entry ({decision.action}) "
                                        f"while Core Slot is active ({core_type}), but Core position SL ({core_pos.get('sl', 0.0):.5f}) has NOT "
                                        f"secured break-even yet (entry: {core_pos.get('price_open', 0.0):.5f}). Overriding action to HOLD to prevent hedging lockdown."
                                    )
                                decision.action = "HOLD"
        
        # Log structured decision cleanly
        logger.info(
            f"LLM Brain Decision Output:\n"
            f"Symbol:           {decision.symbol}\n"
            f"Action:           {decision.action}\n"
            f"Reasoning:        {decision.reasoning}\n"
            f"Confidence Score: {decision.confidence_score:.2f}\n"
            f"Regime:           {decision.selected_regime}\n"
        )

        # 6. Pass decision and state to execution engine
        await self.executor.execute_decision(decision, self.current_market_state)

        # Data Harvester Layer: Capture context, LLM response, raw thinking, and outcome
        try:
            # Check if this decision matches an entry ticket in trade history
            ticket_id = None
            if decision.action in ("BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP", "CLOSE"):
                if self.trade_history:
                    last_trade = self.trade_history[-1]
                    if last_trade.get("symbol") == decision.symbol and last_trade.get("action") == decision.action:
                        ticket_id = last_trade.get("ticket")

            balance_harvest = balance_pre
            equity_harvest = equity_pre
            try:
                acc = await asyncio.to_thread(self.executor._get_account_info_sync)
                if acc:
                    balance_harvest = acc.balance
                    equity_harvest = acc.equity
            except Exception:
                pass

            input_context = {
                "current_regime": self.current_regime,
                "account_info": {
                    "balance": balance_harvest,
                    "equity": equity_harvest,
                },
                "open_positions": self.current_market_state.get("open_positions", []),
                "upcoming_news": self.current_market_state.get("upcoming_news", []),
                "technical_indicators": {
                    sym: self.current_market_state.get("technical_indicators", {}).get(sym, {})
                    for sym in ["XAUUSD", "USDJPY"]
                }
            }

            target_output = {
                "symbol": decision.symbol,
                "action": decision.action,
                "reasoning": decision.reasoning,
                "confidence_score": decision.confidence_score,
            }

            # Non-blocking async append
            asyncio.create_task(self._harvest_record_async(
                timestamp=pd.Timestamp.now().isoformat(),
                input_context=input_context,
                target_thinking=getattr(self.llm_brain, "latest_raw_thinking", ""),
                target_output=target_output,
                ticket=ticket_id
            ))

            # Matched outcome check
            recent_deals = self._get_recent_deals()
            if recent_deals:
                asyncio.create_task(self._update_outcomes_async(recent_deals))
        except Exception as harvest_err:
            logger.warning(f"Data Harvester: Failed to execute harvest cycle: {harvest_err}")

        # 7. Compile final master UI state and write atomically to shared_state.json
        try:
            account_info = await asyncio.to_thread(self.executor._get_account_info_sync)
            balance = account_info.balance if account_info else 0.0
            equity = account_info.equity if account_info else 0.0
            drawdown = (balance - equity) / balance if balance > 0 else 0.0

            # Refresh positions after execution
            positions_post = await asyncio.to_thread(self.executor._get_positions_sync)
            open_positions_list = []
            for pos in positions_post:
                pos_type = "BUY" if pos.type == 0 else "SELL"
                open_positions_list.append({
                    "ticket": int(pos.ticket),
                    "symbol": self._normalize_position_symbol(str(pos.symbol)),
                    "type": pos_type,
                    "volume": float(pos.volume),
                    "price_open": float(getattr(pos, 'price_open', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "price_current": float(getattr(pos, 'price_current', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "comment": str(getattr(pos, 'comment', ""))
                })

            confirmed_decision = {
                "timestamp": pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
                "symbol": decision.symbol,
                "action": decision.action,
                "reasoning": decision.reasoning,
                "confidence_score": decision.confidence_score,
                "selected_regime": decision.selected_regime,
                "backend_used": self.llm_brain.last_backend_used,
            }
            # Append new decision to decision history
            self.decision_history.append(confirmed_decision)
            
            # Persist for the next processing-state write
            self.last_decision = confirmed_decision

            daily_realized_pnl = await self._calculate_daily_realized_pnl()
            daily_target = getattr(config, "DAILY_TARGET", 50.00)
            daily_target_achieved = daily_realized_pnl >= daily_target
            
            stats = await self._calculate_extended_stats()
            self.last_extended_stats = stats

            ui_state = {
                "timestamp": pd.Timestamp.now().isoformat(),
                "timestamp_epoch": time.time(),
                "account_info": {
                    "balance": balance,
                    "equity": equity,
                    "drawdown": drawdown,
                },
                "news_sniper_active": self.news_sniper_active,
                "active_straddle_orders": self.active_straddle_orders,
                "daily_realized_pnl": daily_realized_pnl,
                "daily_target": daily_target,
                "daily_target_achieved": daily_target_achieved,
                "daily_deals": self.daily_deals,
                "extended_stats": stats,
                "current_market_state": self.current_market_state,
                "latest_decision": confirmed_decision,
                "latest_raw_thinking": getattr(self.llm_brain, "latest_raw_thinking", ""),
                "last_decision": confirmed_decision,
                "circuit_breaker_status": {
                    "trading_halted": self.executor.trading_halted,
                },
                "current_regime": self.current_regime,
                "last_regime_switch_time": self.last_regime_switch_time,
                "decision_history": list(self.decision_history),
                "trade_history": list(self.trade_history),
                "open_positions": open_positions_list,
                "pending_orders": pending_orders_list
            }
            self._save_state_atomic(ui_state, "shared_state.json")
            logger.info("Saved consolidated master UI state to shared_state.json")
        except Exception as e:
            logger.error(f"Error compiling/saving master UI state: {e}")

    def _normalize_position_symbol(self, broker_symbol: str) -> str:
        """
        Maps a broker-specific symbol (like GOLD) back to its config symbol (like XAUUSD).
        """
        for s in config.SYMBOLS:
            try:
                if self.data_fetcher._resolve_symbol(s) == broker_symbol:
                    return s
            except Exception:
                pass
        return broker_symbol

    def _save_state_atomic(self, state: dict, filename: str) -> None:
        """
        Atomically writes dictionary to local file using os.replace to prevent partial reads.
        """
        import tempfile
        import os
        filepath = os.path.join(os.getcwd(), filename)
        dir_name = os.path.dirname(filepath)
        
        with self.state_file_lock:
            with tempfile.NamedTemporaryFile("w", dir=dir_name, delete=False, suffix=".tmp") as tf:
                json.dump(state, tf, indent=2)
                temp_name = tf.name
                
            try:
                os.replace(temp_name, filepath)
            except Exception as e:
                if os.path.exists(temp_name):
                    os.remove(temp_name)
                raise e

    async def _calculate_daily_realized_pnl(self) -> float:
        """
        Calculates daily realized profit and loss from closed positions matching the current calendar day.
        """
        from datetime import datetime
        from core.execution import HAS_MT5, MT5_LOCK

        now = datetime.now()
        start_of_day = datetime(now.year, now.month, now.day, 0, 0, 0)
        current_date_str = now.strftime("%Y-%m-%d")
        daily_pnl = 0.0

        if HAS_MT5:
            import MetaTrader5 as mt5
            deals = await asyncio.to_thread(mt5.history_deals_get, start_of_day, now)
            if deals:
                for d in deals:
                    # entry == 1 (DEAL_ENTRY_OUT) or entry == 2 (DEAL_ENTRY_INOUT)
                    if d.entry in (1, 2):
                        daily_pnl += d.profit + d.commission + d.swap
        else:
            # Mock mode: sum from local daily_deals
            for deal in self.daily_deals:
                deal_time_str = deal.get("timestamp", "")
                if deal_time_str.startswith(current_date_str):
                    daily_pnl += deal.get("profit", 0.0)

        return round(daily_pnl, 2)

    async def _calculate_extended_stats(self) -> Dict[str, Any]:
        """
        Calculates extended trading stats: total trades made, today trades, today profit,
        and average profit per day from account deals history.
        """
        from datetime import datetime, timedelta
        from core.execution import HAS_MT5, MT5_LOCK
        
        now = datetime.now()
        start_of_today = datetime(now.year, now.month, now.day, 0, 0, 0)
        current_date_str = now.strftime("%Y-%m-%d")
        
        total_trades = 0
        today_trades = 0
        today_pnl = 0.0
        
        daily_pnl_map = {}
        
        if HAS_MT5:
            import MetaTrader5 as mt5
            inception_date = datetime(2020, 1, 1)
            all_deals = await asyncio.to_thread(mt5.history_deals_get, inception_date, now)
            if all_deals:
                for d in all_deals:
                    # Entry out or entry in/out represent closures/trades completion
                    if d.entry in (1, 2):
                        total_trades += 1
                        deal_time = datetime.fromtimestamp(d.time)
                        deal_date_str = deal_time.strftime("%Y-%m-%d")
                        pnl = d.profit + d.commission + d.swap
                        
                        if deal_time >= start_of_today:
                            today_trades += 1
                            today_pnl += pnl
                            
                        daily_pnl_map[deal_date_str] = daily_pnl_map.get(deal_date_str, 0.0) + pnl
        else:
            # Mock mode: sum from local daily_deals or trade_history
            for deal in self.daily_deals:
                deal_time_str = deal.get("timestamp", "")
                pnl = deal.get("profit", 0.0)
                try:
                    deal_time = datetime.strptime(deal_time_str, "%Y-%m-%d %H:%M:%S")
                    deal_date_str = deal_time.strftime("%Y-%m-%d")
                    total_trades += 1
                    if deal_date_str == current_date_str:
                        today_trades += 1
                        today_pnl += pnl
                    daily_pnl_map[deal_date_str] = daily_pnl_map.get(deal_date_str, 0.0) + pnl
                except Exception:
                    pass

        # If zero trades recorded from live/mock databases, fallback to self.trade_history counts
        # to ensure the dashboard shows something in dev mode
        if total_trades == 0:
            hist_closes = [t for t in self.trade_history if t.get("action") == "CLOSE"]
            total_trades = len(hist_closes)
            # Find today closes
            today_closes = [t for t in hist_closes if t.get("timestamp", "").startswith(current_date_str)]
            today_trades = len(today_closes)
            today_pnl = sum(t.get("profit", 0.0) for t in today_closes)
            
            # Populate daily map for averages
            for t in hist_closes:
                t_date = t.get("timestamp", "").split(" ")[0]
                if t_date:
                    daily_pnl_map[t_date] = daily_pnl_map.get(t_date, 0.0) + t.get("profit", 0.0)

        # Pop weekend dates (Saturday=5, Sunday=6) and roll into preceding Friday
        for date_str in list(daily_pnl_map.keys()):
            try:
                dt = datetime.strptime(date_str, "%Y-%m-%d")
                wday = dt.weekday()
                if wday in (5, 6): # 5=Saturday, 6=Sunday
                    pnl = daily_pnl_map.pop(date_str)
                    friday_date = (dt - timedelta(days=1 if wday == 5 else 2)).strftime("%Y-%m-%d")
                    daily_pnl_map[friday_date] = daily_pnl_map.get(friday_date, 0.0) + pnl
            except Exception:
                pass

        # Average profit per day
        if daily_pnl_map:
            avg_profit_per_day = sum(daily_pnl_map.values()) / len(daily_pnl_map)
        else:
            avg_profit_per_day = 0.0

        return {
            "total_trades": total_trades,
            "today_trades": today_trades,
            "today_pnl": round(today_pnl, 2),
            "avg_profit_per_day": round(avg_profit_per_day, 2)
        }

    async def _handle_pre_weekend_blackout(self) -> None:
        """
        Executes pre-weekend position liquidation and pending order purge,
        and forces STANDBY safety regime during the weekly market close countdown.
        """
        self.current_regime = "STANDBY"
        
        if not self.pre_weekend_sweep_done:
            logger.critical("Pre-weekend countdown lockdown commenced! Executing atomic sweep.")
            
            # Fetch UI pre-sweep account info
            balance, equity, drawdown = 0.0, 0.0, 0.0
            try:
                account_info = await asyncio.to_thread(self.executor._get_account_info_sync)
                if account_info:
                    balance = account_info.balance
                    equity = account_info.equity
                    drawdown = (balance - equity) / balance if balance > 0 else 0.0
            except Exception:
                pass

            # Update UI state to "PRE-WEEKEND SWEEP 🧹" before execution
            confirmed_decision = {
                "timestamp": pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
                "symbol": "ALL",
                "action": "PRE-WEEKEND SWEEP 🧹",
                "reasoning": "Weekly closing countdown blackout. Liquidation sweep active to avoid weekend gaps.",
                "confidence_score": 1.0,
                "selected_regime": "STANDBY",
                "backend_used": "System Blackout Guard",
            }
            self.last_decision = confirmed_decision
            self.decision_history.append(confirmed_decision)

            # Atomic Close and Purge API calls
            try:
                await self.executor._close_all_positions(symbol=None, ignore_cooldown=True)
                await self.executor.purge_all_pending_orders(symbol=None)
                self.pre_weekend_sweep_done = True
                logger.info("Pre-weekend sweep completed successfully.")
            except Exception as e:
                logger.error(f"Error executing pre-weekend sweep orders: {e}")

            # Refetch UI state after sweep
            positions_post = []
            orders_post = []
            try:
                positions_post = await asyncio.to_thread(self.executor._get_positions_sync)
                orders_post = await asyncio.to_thread(self.executor._get_pending_orders_sync)
            except Exception:
                pass

            open_positions_list = []
            for pos in positions_post:
                pos_type = "BUY" if pos.type == 0 else "SELL"
                open_positions_list.append({
                    "ticket": int(pos.ticket),
                    "symbol": self._normalize_position_symbol(str(pos.symbol)),
                    "type": pos_type,
                    "volume": float(pos.volume),
                    "price_open": float(getattr(pos, 'price_open', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "price_current": float(getattr(pos, 'price_current', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "comment": str(getattr(pos, 'comment', ""))
                })

            pending_orders_list = []
            for o in orders_post:
                type_val = int(o.type)
                type_str = "BUY" if type_val in [0, 2, 4] else "SELL"
                pending_orders_list.append({
                    "ticket": int(o.ticket),
                    "symbol": self._normalize_position_symbol(str(o.symbol)),
                    "type": type_str,
                    "type_raw": type_val,
                    "volume": float(getattr(o, 'volume_initial', getattr(o, 'volume_current', getattr(o, 'volume', 0.0)))),
                    "price_open": float(getattr(o, 'price_open', 0.0)),
                    "sl": float(getattr(o, 'sl', 0.0)),
                    "tp": float(getattr(o, 'tp', 0.0)),
                    "comment": str(getattr(o, 'comment', ""))
                })

            # Update market state
            ticks_snapshot = {}
            for s in config.SYMBOLS:
                t = self.latest_ticks.get(s)
                if t:
                    ticks_snapshot[s] = {
                        "bid": t["bid"],
                        "ask": t["ask"],
                        "spread": t["spread"],
                        "time": t["time"],
                    }
            self.current_market_state["ticks"] = ticks_snapshot
            self.current_market_state["open_positions"] = open_positions_list
            self.current_market_state["pending_orders"] = pending_orders_list

            daily_realized_pnl = await self._calculate_daily_realized_pnl()

            ui_state = {
                "timestamp": pd.Timestamp.now().isoformat(),
                "timestamp_epoch": time.time(),
                "account_info": {
                    "balance": balance,
                    "equity": equity,
                    "drawdown": drawdown,
                },
                "news_sniper_active": False,
                "active_straddle_orders": [],
                "daily_realized_pnl": daily_realized_pnl,
                "daily_target": getattr(config, "DAILY_TARGET", 50.00),
                "daily_target_achieved": daily_realized_pnl >= getattr(config, "DAILY_TARGET", 50.00),
                "daily_deals": self.daily_deals,
                "extended_stats": self.last_extended_stats,
                "current_market_state": self.current_market_state,
                "latest_decision": confirmed_decision,
                "latest_raw_thinking": "<thinking>\nSystem Session Guardrail: Pre-weekend sweep and blackout guard active. All open trades liquidated, new trades prohibited until market reopen.\n</thinking>",
                "last_decision": confirmed_decision,
                "circuit_breaker_status": {
                    "trading_halted": self.executor.trading_halted,
                },
                "current_regime": "STANDBY",
                "last_regime_switch_time": self.last_regime_switch_time,
                "trade_history": list(self.trade_history)
            }
            with self.state_file_lock:
                import tempfile
                with tempfile.NamedTemporaryFile("w", dir=".", delete=False, suffix=".tmp") as tf:
                    json.dump(ui_state, tf, indent=2)
                    temp_name = tf.name
                os.replace(temp_name, "shared_state.json")
            logger.info("Saved pre-weekend sweep state to shared_state.json")

        else:
            logger.info("Pre-weekend sweep completed. Standing by in lockdown mode.")

    async def _handle_market_closed_state(self) -> None:
        """
        Builds and writes a MARKET_CLOSED state payload to shared_state.json.
        """
        # Retrieve account info, positions, and orders safely
        try:
            account_info = await asyncio.to_thread(self.executor._get_account_info_sync)
            balance = account_info.balance if account_info else 0.0
            equity = account_info.equity if account_info else 0.0
            drawdown = (balance - equity) / balance if balance > 0 else 0.0
        except Exception:
            balance, equity, drawdown = 0.0, 0.0, 0.0

        open_positions_list = []
        try:
            positions = await asyncio.to_thread(self.executor._get_positions_sync)
            for pos in positions:
                pos_type = "BUY" if pos.type == 0 else "SELL"
                open_positions_list.append({
                    "ticket": int(pos.ticket),
                    "symbol": self._normalize_position_symbol(str(pos.symbol)),
                    "type": pos_type,
                    "volume": float(pos.volume),
                    "price_open": float(getattr(pos, 'price_open', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "price_current": float(getattr(pos, 'price_current', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "comment": str(getattr(pos, 'comment', ""))
                })
        except Exception:
            pass

        pending_orders_list = []
        try:
            orders = await asyncio.to_thread(self.executor._get_pending_orders_sync)
            for o in orders:
                type_val = int(o.type)
                type_str = "BUY" if type_val in [0, 2, 4] else "SELL"
                pending_orders_list.append({
                    "ticket": int(o.ticket),
                    "symbol": self._normalize_position_symbol(str(o.symbol)),
                    "type": type_str,
                    "type_raw": type_val,
                    "volume": float(getattr(o, 'volume_initial', getattr(o, 'volume_current', getattr(o, 'volume', 0.0)))),
                    "price_open": float(getattr(o, 'price_open', 0.0)),
                    "sl": float(getattr(o, 'sl', 0.0)),
                    "tp": float(getattr(o, 'tp', 0.0)),
                    "comment": str(getattr(o, 'comment', ""))
                })
        except Exception:
            pass

        daily_realized_pnl = await self._calculate_daily_realized_pnl()
        daily_target = getattr(config, "DAILY_TARGET", 50.00)
        daily_target_achieved = daily_realized_pnl >= daily_target

        confirmed_decision = {
            "timestamp": pd.Timestamp.now().strftime("%Y-%m-%d %H:%M:%S"),
            "symbol": "NONE",
            "action": "MARKET CLOSED / SLEEPING 💤",
            "reasoning": "Global financial markets are closed for the weekend (Friday 21:00 UTC to Sunday 22:00 UTC). System is in standby/hibernation mode.",
            "confidence_score": 1.0,
            "selected_regime": "MARKET_CLOSED",
            "backend_used": "System Guardrail",
        }

        ui_state = {
            "timestamp": pd.Timestamp.now().isoformat(),
            "timestamp_epoch": time.time(),
            "account_info": {
                "balance": balance,
                "equity": equity,
                "drawdown": drawdown,
            },
            "news_sniper_active": False,
            "active_straddle_orders": [],
            "daily_realized_pnl": daily_realized_pnl,
            "daily_target": daily_target,
            "daily_target_achieved": daily_target_achieved,
            "daily_deals": self.daily_deals,
            "current_market_state": self.current_market_state,
            "latest_decision": confirmed_decision,
            "latest_raw_thinking": "<thinking>\nSystem Session Guardrail: Weekend hibernation active. Market data feeds and LLM Brain queries are offline to conserve resources.\n</thinking>",
            "last_decision": confirmed_decision,
            "circuit_breaker_status": {
                "trading_halted": self.executor.trading_halted,
            },
            "current_regime": "MARKET_CLOSED",
            "global_regime": "MARKET_CLOSED",
            "last_regime_switch_time": self.last_regime_switch_time,
            "decision_history": list(self.decision_history),
            "trade_history": list(self.trade_history),
            "open_positions": open_positions_list,
            "pending_orders": pending_orders_list
        }
        self._save_state_atomic(ui_state, "shared_state.json")

    # =========================================================================
    # Pipeline Hook Points (For Future Customizations)
    # =========================================================================

    async def _audit_straddle_oco(self, symbol: str) -> None:
        """
        High-Frequency One-Cancels-Other (OCO) auditor. Hooks directly into OnTick.
        If a position is filled, deletes the opposing pending order within milliseconds.
        """
        if not config.SNIPER_STRADDLE_ENABLED:
            return

        from core.execution import HAS_MT5
        resolved_symbol = symbol
        if HAS_MT5:
            try:
                resolved_symbol = self.data_fetcher._resolve_symbol(symbol)
            except Exception:
                pass

        # Fetch active open positions and pending orders for this symbol
        positions = await asyncio.to_thread(self.executor._get_positions_sync, resolved_symbol)
        pending_orders = await asyncio.to_thread(self.executor._get_pending_orders_sync, resolved_symbol)

        straddle_positions = [p for p in positions if "REGIME_SNIPER_STRADDLE" in getattr(p, "comment", "")]
        straddle_pendings = [o for o in pending_orders if "REGIME_SNIPER_STRADDLE" in getattr(o, "comment", "")]

        if straddle_positions and straddle_pendings:
            logger.info(f"[OCO Optimizer] Active straddle position detected for {symbol}. Cancelling opposing pending order(s) instantly.")
            for order in straddle_pendings:
                ticket = getattr(order, "ticket", getattr(order, "order", 0))
                if ticket > 0:
                    await self.executor.cancel_pending_order(ticket, resolved_symbol)

    async def _on_tick_update(self, symbol: str, tick: Dict[str, Any]) -> None:
        """
        Called whenever a new tick is fetched. Used for high-frequency checks.
        """
        await self._audit_straddle_oco(symbol)
        await self._update_state_realtime()

    async def _update_state_realtime(self) -> None:
        """
        Fast-path update to write latest ticks, floating profits, and account equity
        to shared_state.json on every tick update to keep the dashboard real-time.
        """
        try:
            # Only do this if we have a cached base state to build upon
            if not getattr(self, "current_market_state", None):
                return

            account_info = await asyncio.to_thread(self.executor._get_account_info_sync)
            if not account_info:
                return
                
            balance = account_info.balance
            equity = account_info.equity
            drawdown = (balance - equity) / balance if balance > 0 else 0.0

            # Fetch daily realized PnL once
            daily_realized_pnl = await self._calculate_daily_realized_pnl()

            # Update ticks snapshot
            ticks_snapshot = {}
            for s in config.SYMBOLS:
                t = self.latest_ticks.get(s)
                if t:
                    ticks_snapshot[s] = {
                        "bid": t["bid"],
                        "ask": t["ask"],
                        "spread": t["spread"],
                        "time": t["time"],
                    }
            
            # Refresh positions
            positions_post = await asyncio.to_thread(self.executor._get_positions_sync)
            open_positions_list = []
            for pos in positions_post:
                pos_type = "BUY" if pos.type == 0 else "SELL"
                open_positions_list.append({
                    "ticket": int(pos.ticket),
                    "symbol": self._normalize_position_symbol(str(pos.symbol)),
                    "type": pos_type,
                    "volume": float(pos.volume),
                    "price_open": float(getattr(pos, 'price_open', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "price_current": float(getattr(pos, 'price_current', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "comment": str(getattr(pos, 'comment', ""))
                })

            # Fetch pending orders
            orders_post = await asyncio.to_thread(self.executor._get_pending_orders_sync)
            pending_orders_list = []
            for o in orders_post:
                type_val = int(o.type)
                type_str = "BUY" if type_val in [0, 2, 4] else "SELL"
                pending_orders_list.append({
                    "ticket": int(o.ticket),
                    "symbol": self._normalize_position_symbol(str(o.symbol)),
                    "type": type_str,
                    "type_raw": type_val,
                    "volume": float(getattr(o, 'volume_initial', getattr(o, 'volume_current', getattr(o, 'volume', 0.0)))),
                    "price_open": float(getattr(o, 'price_open', 0.0)),
                    "sl": float(getattr(o, 'sl', 0.0)),
                    "tp": float(getattr(o, 'tp', 0.0)),
                    "comment": str(getattr(o, 'comment', ""))
                })

            # Update in-memory current_market_state
            self.current_market_state["ticks"] = ticks_snapshot
            self.current_market_state["open_positions"] = open_positions_list
            self.current_market_state["pending_orders"] = pending_orders_list

            # Rebuild ui_state based on last decision and new balances
            ui_state = {
                "timestamp": pd.Timestamp.now().isoformat(),
                "timestamp_epoch": time.time(),
                "account_info": {
                    "balance": balance,
                    "equity": equity,
                    "drawdown": drawdown,
                },
                "news_sniper_active": getattr(self, "news_sniper_active", False),
                "active_straddle_orders": getattr(self, "active_straddle_orders", []),
                "daily_realized_pnl": daily_realized_pnl,
                "daily_target": getattr(config, "DAILY_TARGET", 50.00),
                "daily_target_achieved": daily_realized_pnl >= getattr(config, "DAILY_TARGET", 50.00),
                "daily_deals": self.daily_deals,
                "extended_stats": self.last_extended_stats,
                "current_market_state": self.current_market_state,
                "latest_decision": self.last_decision or {
                    "symbol": "NONE",
                    "action": "HOLD",
                    "reasoning": "Awaiting initial candle loop decision...",
                    "confidence_score": 0.0,
                    "backend_used": "System Start"
                },
                "latest_raw_thinking": getattr(self.llm_brain, "latest_raw_thinking", ""),
                "last_decision": self.last_decision,
                "circuit_breaker_status": {
                    "trading_halted": self.executor.trading_halted,
                },
                "current_regime": self.current_regime,
                "last_regime_switch_time": self.last_regime_switch_time,
                "decision_history": list(self.decision_history),
                "trade_history": list(self.trade_history),
                "open_positions": open_positions_list,
                "pending_orders": pending_orders_list
            }
            self._save_state_atomic(ui_state, "shared_state.json")
        except Exception as e:
            logger.debug(f"Error writing real-time tick state: {e}")

    async def _on_candle_update(
        self, symbol: str, timeframe_str: str, df: pd.DataFrame
    ) -> None:
        """
        Called when candles are updated.
        """
        pass

    def _get_recent_deals(self) -> list:
        from datetime import datetime, timezone, timedelta
        from core.execution import HAS_MT5, MT5_LOCK

        deals = []
        # 1. Fetch mock deals
        for deal in self.daily_deals:
            deals.append({
                "ticket": deal.get("ticket"),
                "profit": deal.get("profit", 0.0),
                "timestamp": deal.get("timestamp"),
            })

        # 2. Fetch MT5 deals from the last 24 hours
        if HAS_MT5:
            import MetaTrader5 as mt5
            now = datetime.now()
            start_of_day = datetime(now.year, now.month, now.day, 0, 0, 0) - timedelta(days=1)
            with MT5_LOCK:
                mt5_deals = mt5.history_deals_get(start_of_day, now)
                if mt5_deals:
                    for d in mt5_deals:
                        if d.entry in (1, 2):  # exit deals
                            deals.append({
                                "ticket": d.position_id,
                                "profit": round(d.profit + d.commission + d.swap, 2),
                                "timestamp": datetime.fromtimestamp(d.time).strftime("%Y-%m-%d %H:%M:%S")
                            })
        return deals

    async def _harvest_record_async(self, timestamp: str, input_context: dict, target_thinking: str, target_output: dict, ticket: Optional[int]) -> None:
        """
        Asynchronously appends a new decision cycle record to the training dataset.
        Runs in a separate thread using asyncio.to_thread to avoid blocking the orchestrator loop.
        """
        try:
            record = {
                "timestamp": timestamp,
                "input_context": input_context,
                "target_thinking": target_thinking,
                "target_output": target_output,
                "trade_outcome": None,
                "ticket": ticket
            }
            await asyncio.to_thread(self._append_record_sync, record)
        except Exception as e:
            logger.warning(f"Data Harvester: Failed to harvest decision record: {e}")

    def _append_record_sync(self, record: dict) -> None:
        import os
        dir_name = os.path.dirname(self.dataset_path)
        if dir_name:
            os.makedirs(dir_name, exist_ok=True)
        with self.dataset_file_lock:
            with open(self.dataset_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")
        logger.info(f"Data Harvester: Successfully harvested record to {self.dataset_path} (ticket: {record['ticket']})")

    async def _update_outcomes_async(self, recent_deals: list) -> None:
        """
        Asynchronously updates outcomes for matched tickets in the dataset file.
        Runs in a separate thread using asyncio.to_thread.
        """
        try:
            await asyncio.to_thread(self._update_outcomes_sync, recent_deals)
        except Exception as e:
            logger.warning(f"Data Harvester: Failed to update trade outcomes: {e}")

    def _update_outcomes_sync(self, recent_deals: list) -> None:
        import os
        if not os.path.exists(self.dataset_path):
            return

        # Map tickets to deals for quick lookup
        deals_map = {d["ticket"]: d for d in recent_deals if d.get("ticket") is not None}
        if not deals_map:
            return

        with self.dataset_file_lock:
            updated_any = False
            lines = []
            with open(self.dataset_path, "r", encoding="utf-8") as f:
                for line in f:
                    line_str = line.strip()
                    if not line_str:
                        continue
                    try:
                        record = json.loads(line_str)
                        ticket = record.get("ticket")
                        if ticket is not None and ticket in deals_map and record.get("trade_outcome") is None:
                            deal = deals_map[ticket]
                            record["trade_outcome"] = {
                                "realized_pnl": deal["profit"],
                                "close_timestamp": deal["timestamp"],
                                "close_price": 0.0
                            }
                            # Retrieve execution close price if available in trade_history
                            for t in self.trade_history:
                                if t.get("ticket") == ticket and t.get("action") == "CLOSE":
                                    record["trade_outcome"]["close_price"] = t.get("price", 0.0)
                                    break
                            updated_any = True
                            logger.info(f"Data Harvester: Updating trade outcome for ticket {ticket} with profit ${deal['profit']:.2f}")
                        lines.append(record)
                    except Exception as parse_err:
                        logger.debug(f"Data Harvester: Error parsing line during outcome update: {parse_err}")
                        lines.append(line_str)

            if updated_any:
                import tempfile
                dir_name = os.path.dirname(self.dataset_path)
                with tempfile.NamedTemporaryFile("w", dir=dir_name, delete=False, suffix=".tmp", encoding="utf-8") as tf:
                    for line in lines:
                        if isinstance(line, dict):
                            tf.write(json.dumps(line) + "\n")
                        else:
                            tf.write(str(line) + "\n")
                    temp_name = tf.name
                try:
                    os.replace(temp_name, self.dataset_path)
                except Exception as replace_err:
                    if os.path.exists(temp_name):
                        os.remove(temp_name)
                    raise replace_err



async def main():
    # Safety Check: Exit if MetaTrader 5 library is not loaded, unless running in mock mode
    import sys
    if not config.HAS_MT5:
        if "--mock" not in sys.argv:
            print("==========================================================================")
            print("[!] CRITICAL ERROR: MetaTrader5 python library is not installed/imported.")
            print("[!] The bot will NOT run in mock mode by default to prevent state corruption.")
            print("[!] To force run in mock mode for local testing, use: python main.py --mock")
            print("==========================================================================")
            sys.exit(1)

    orchestrator = TradingOrchestrator()
    try:
        await orchestrator.start()
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info(
            "Keyboard interrupt or cancellation received. Initiating graceful shutdown..."
        )
    finally:
        await orchestrator.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
