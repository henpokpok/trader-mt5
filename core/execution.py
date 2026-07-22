import asyncio
import logging
import random
from datetime import datetime
from typing import Dict, Any, Tuple, Optional, List

import config
from config import (
    HAS_MT5,
    RISK_PCT_PER_TRADE,
    MAX_DAILY_DRAWDOWN_PCT,
    ATR_SL_MULTIPLIER,
    ATR_TP_MULTIPLIER,
    MT5_LOCK,
)
from core.llm_brain import TradingDecision

logger = logging.getLogger("mt5_harness.execution")

if HAS_MT5:
    import MetaTrader5 as mt5
else:
    mt5 = None


def match_regime_comment(comment: str, regime: str) -> bool:
    comment = str(comment).upper()
    regime = str(regime).upper()
    if regime == "TREND_FOLLOWER":
        return any(x in comment for x in ("REGIME_TREND", "TREND_FOL", "TREND_FOLLOWER"))
    elif regime == "NEWS_HUNTER":
        return any(x in comment for x in ("REGIME_NEWS", "NEWS_HUNT", "NEWS_HUNTER"))
    elif regime == "RANGE_SNIPER":
        return any(x in comment for x in ("REGIME_RANGE", "RANGE_SNI", "RANGE_SNIPER"))
    elif regime == "SNIPER_STRADDLE":
        return any(x in comment for x in ("REGIME_SNIPER", "SNIPER_ST", "SNIPER_STRADDLE"))
    return False


# Mock representations for development/testing without MT5 terminal
class MockAccountInfo:
    def __init__(self, balance: float = 10000.0, equity: float = 10000.0):
        self.balance = balance
        self.equity = equity


class MockSymbolInfo:
    def __init__(self, symbol: str):
        self.name = symbol
        self.point = 0.001 if "JPY" in symbol else 0.01
        self.trade_tick_size = self.point
        self.trade_tick_value = 0.63 if "JPY" in symbol else 1.0
        self.volume_min = 0.01
        self.volume_max = 500.0
        self.volume_step = 0.01
        # Flags representing FOK & IOC support
        self.filling_mode = 3  


class MockPosition:
    def __init__(self, ticket: int, symbol: str, type_val: int, volume: float, price_open: float = 0.0, sl: float = 0.0, tp: float = 0.0, comment: str = "Mock Open"):
        import time
        self.ticket = ticket
        self.order = ticket
        self.symbol = symbol
        self.type = type_val  # 0 = BUY, 1 = SELL
        self.volume = volume
        self.price_open = price_open
        self.sl = sl
        self.tp = tp
        self.price_current = price_open
        self.profit = random.uniform(-10.0, 15.0)
        self.comment = comment
        self.time = int(time.time())


class MockOrderResult:
    def __init__(self, retcode: int = 10009, comment: str = "Request completed"):
        self.retcode = retcode
        self.comment = comment
        self.ticket = random.randint(100000, 999999)


class OrderExecutor:
    """
    Handles trading risk guardrails, drawdown circuit breakers, lot sizing calculations,
    and MT5 execution operations. Wraps blocking calls in asyncio.to_thread.
    """

    def __init__(self, trade_history: Optional[Any] = None, daily_deals: Optional[list] = None):
        self.trade_history = trade_history if trade_history is not None else []
        self.daily_deals = daily_deals if daily_deals is not None else []
        self.trading_halted = False
        
        # In-memory mock data
        self._mock_balance = 10000.0
        self._mock_open_positions: List[MockPosition] = []
        self._mock_pending_orders: List[MockPosition] = []

    async def execute_decision(self, decision: TradingDecision, market_state: Dict[str, Any]) -> None:
        """
        Executes the validated TradingDecision on MT5, enforcing risk boundaries first.
        """
        # Apply Break-Even Guards and Trailing Stop adjustments first!
        await self.manage_active_positions(market_state)

        # 1. Run Drawdown Guard Check
        is_safe = await self.check_drawdown_guard()
        if not is_safe or self.trading_halted:
            logger.warning("Execution Rejected: Trading is currently HALTED due to daily risk drawdown limits.")
            return

        # Handle Action
        action = decision.action.upper()
        symbol = decision.symbol

        if action == "HOLD":
            logger.info(f"Decision is HOLD. Performing atomic purge of all pending orders for {symbol}...")
            await self.purge_all_pending_orders(symbol=symbol)
            return

        if action == "CLOSE":
            # Close positions for the specified symbol, or ALL symbols if specified
            target_symbol = None if symbol == "ALL" else symbol
            logger.info(f"Decision is CLOSE. Closing positions for symbol: {target_symbol or 'ALL'}...")
            await self._close_all_positions(target_symbol, ignore_cooldown=False)
            return

        if action in ("BUY", "SELL", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"):
            if symbol in ("ALL", "NONE"):
                logger.error(f"Cannot execute {action} on invalid symbol: {symbol}")
                return

            # Extract ATR and Current price from market state
            # Resolved actual MT5 name if mapped
            resolved_symbol = symbol
            normalized_symbol = symbol
            if not HAS_MT5:
                resolved_symbol = symbol
            else:
                try:
                    from core.data_fetcher import MT5DataFetcher
                    fetcher = MT5DataFetcher()
                    resolved_symbol = fetcher._resolve_symbol(symbol)
                    
                    # Normalize symbol back to config symbol for state queries (e.g. GOLD -> XAUUSD)
                    for s in config.SYMBOLS:
                        if fetcher._resolve_symbol(s) == symbol or s == symbol:
                            normalized_symbol = s
                            break
                except Exception:
                    pass

            # Dual-Slot capacity limit verification (counting both positions and pending orders)
            positions = await asyncio.to_thread(self._get_positions_sync, resolved_symbol)
            pending_orders = await asyncio.to_thread(self._get_pending_orders_sync, resolved_symbol)
            core_count = 0
            satellite_count = 0
            for pos in positions:
                comment = getattr(pos, "comment", "")
                if any(x in comment for x in ("REGIME_TREND", "TREND_FOL", "TREND_FOLLOWER")):
                    core_count += 1
                elif any(x in comment for x in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")):
                    satellite_count += 1
            for ord_item in pending_orders:
                comment = getattr(ord_item, "comment", "")
                if any(x in comment for x in ("REGIME_TREND", "TREND_FOL", "TREND_FOLLOWER")):
                    core_count += 1
                elif any(x in comment for x in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")):
                    satellite_count += 1

            regime = getattr(decision, "selected_regime", "STANDBY")
            # Enforce Stop Loss Cooling Guard
            if self.check_sl_cooling_guard(symbol, regime):
                logger.warning(
                    f"Execution Rejected: {symbol} is in SL cool-down lock for regime '{regime}' due to consecutive losses."
                )
                return

            if regime == "TREND_FOLLOWER":
                if core_count >= 1:
                    logger.warning(
                        f"Execution Rejected: Core Slot (Long-Term) for {resolved_symbol} is already occupied ({core_count} positions/orders)."
                    )
                    return
            elif regime in ("NEWS_HUNTER", "RANGE_SNIPER", "SNIPER_STRADDLE"):
                if satellite_count >= 1:
                    logger.warning(
                        f"Execution Rejected: Satellite Slot (Short-Term) for {resolved_symbol} is already occupied ({satellite_count} positions/orders)."
                    )
                    return
            else:
                logger.warning(f"Execution Rejected: Invalid/Standby regime '{regime}' for new position entry on {resolved_symbol}.")
                return

            # Extract ATR from indicator state (defaulting to H1 or M5 if unavailable)
            # Find the first available timeframe for the symbol
            atr = 0.0
            price = 0.0
            
            tf_data = market_state.get("technical_indicators", {}).get(normalized_symbol, {})
            # Look for H1, then M15, then M5
            for tf in ("H1", "M15", "M5"):
                if tf in tf_data:
                    atr = tf_data[tf].get("atr_14", 0.0)
                    price = tf_data[tf].get("close", 0.0)
                    break
            
            # Fallback to tick data if indicators are empty/not populated
            if price == 0.0:
                tick = market_state.get("ticks", {}).get(normalized_symbol, {})
                price = tick.get("ask" if "BUY" in action else "bid", 0.0)

            # If still zero (mock/simulation fallback)
            if price == 0.0:
                price = 2320.50 if "GOLD" in symbol or "XAU" in symbol else 157.30
                atr = 4.50 if "GOLD" in symbol or "XAU" in symbol else 0.150

            if atr == 0.0 or atr is None:
                atr = price * 0.002  # Default to 0.2% of price if ATR not calculated
                logger.warning(f"ATR calculation missing for {symbol}. Using default: {atr:.5f}")

            # Calculate Lots and levels
            trig_price = getattr(decision, "trigger_price", None)
            lot_size, sl, tp = await self.calculate_lot_and_levels(resolved_symbol, action, atr, price, decision.reasoning, trig_price)
            if lot_size is None or lot_size == 0:
                logger.error(f"Aborting trade execution. Computed lot size is invalid: {lot_size}")
                return

            entry_price = trig_price if trig_price is not None else price
            logger.info(
                f"Calculated Trade Params | Symbol: {resolved_symbol} | Action: {action} | "
                f"Lots: {lot_size:.2f} | Entry/Trigger: {entry_price:.5f} | SL: {sl:.5f} | TP: {tp:.5f}"
            )

            # Send order with active regime tagging
            result = await self._send_order(resolved_symbol, action, lot_size, price, sl, tp, regime, trig_price)
            if result:
                retcode_done = mt5.TRADE_RETCODE_DONE if HAS_MT5 else 10009
                ticket_id = getattr(result, "order", getattr(result, "ticket", 0))
                if result.retcode == retcode_done:
                    logger.info(f"Order completed successfully. Ticket: {ticket_id} | Code: {result.retcode}")
                else:
                    logger.error(f"Order rejected by broker. Code: {result.retcode} | Info: {result.comment}")

                self.trade_history.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "symbol": resolved_symbol,
                    "action": action,
                    "lots": float(lot_size),
                    "price": float(entry_price),
                    "profit": 0.0,
                    "sl": float(sl),
                    "tp": float(tp),
                    "retcode": int(result.retcode) if hasattr(result, 'retcode') else -1,
                    "ticket": int(ticket_id),
                    "reasoning": f"LLM Brain Recommendation ({decision.confidence_score*100:.0f}% confidence)"
                })

    def _pips_to_price(self, symbol: str, pips: float) -> float:
        """
        Converts pips dynamically to price points depending on standard pair rules.
        """
        if "#" in symbol:
            return pips * 0.01
        elif "JPY" in symbol:
            return pips * 0.01
        elif "XAU" in symbol or "GOLD" in symbol:
            return pips * 0.10
        else:
            return pips * 0.0001

    async def setup_sniper_straddle(self, symbol: str, market_state: Dict[str, Any]) -> None:
        """
        Executes the News Sniper Straddle setup routine by clearing the runway inside the SATELLITE slot,
        calculating ATR-based and safety-floor-based entry offsets, and placing Buy Stop and Sell Stop pending orders.
        """
        if not config.SNIPER_STRADDLE_ENABLED:
            logger.info("News Sniper Straddle setup skipped: Strategy is disabled in configuration.")
            return

        # Apply drawdown circuit breaker check first
        is_safe = await self.check_drawdown_guard()
        if not is_safe or self.trading_halted:
            logger.warning("Straddle Setup Rejected: Trading is currently HALTED due to daily risk drawdown limits.")
            return

        resolved_symbol = symbol
        normalized_symbol = symbol
        if HAS_MT5:
            try:
                from core.data_fetcher import MT5DataFetcher
                fetcher = MT5DataFetcher()
                resolved_symbol = fetcher._resolve_symbol(symbol)
                
                # Normalize symbol back to config symbol for state queries (e.g. GOLD -> XAUUSD)
                for s in config.SYMBOLS:
                    if fetcher._resolve_symbol(s) == symbol or s == symbol:
                        normalized_symbol = s
                        break
            except Exception:
                pass

        # 1. Fetch real-time Bid/Ask tick prices and symbol specifications
        symbol_info = self._get_symbol_info_sync(resolved_symbol)
        if not symbol_info:
            logger.error(f"Straddle Setup Failed: Could not retrieve symbol info for {resolved_symbol}")
            return

        bid = 0.0
        ask = 0.0
        if HAS_MT5:
            with MT5_LOCK:
                tick = mt5.symbol_info_tick(resolved_symbol)
            if tick:
                bid = tick.bid
                ask = tick.ask
        
        # Fallback to market state ticks if MT5 returned 0.0 or not available
        if bid == 0.0 or ask == 0.0:
            tick_data = market_state.get("ticks", {}).get(normalized_symbol, {})
            bid = tick_data.get("bid", 0.0)
            ask = tick_data.get("ask", 0.0)

        # 2. Resolve fallback price if real-time bid/ask are not populated
        if bid == 0.0 or ask == 0.0:
            tf_data = market_state.get("technical_indicators", {}).get(normalized_symbol, {})
            price = 0.0
            for tf in ("M15", "H1", "M5"):
                if tf in tf_data:
                    price = tf_data[tf].get("close", 0.0)
                    break
            if price == 0.0:
                price = 2320.50 if "GOLD" in symbol or "XAU" in symbol else 157.30
            bid = price
            ask = price

        # 3. Fetch configs dynamically and convert to price units
        straddle_min_offset_pct = config.get_symbol_setting(normalized_symbol, "straddle_min_offset_pct")
        if straddle_min_offset_pct is not None:
            # Dynamic Percentage-Based Stock Offset floor (e.g. 1% of stock price)
            min_offset_price = bid * straddle_min_offset_pct
        else:
            # Standard Pip-based offset floor for Forex/Gold
            straddle_min_offset_pips = config.get_symbol_setting(normalized_symbol, "straddle_min_offset_pips")
            min_offset_price = self._pips_to_price(resolved_symbol, straddle_min_offset_pips)

        straddle_max_spread_pips = config.get_symbol_setting(normalized_symbol, "straddle_max_spread_pips")
        max_spread_price = self._pips_to_price(resolved_symbol, straddle_max_spread_pips)

        # Apply fallback spread estimate to ask if it was set equal to bid
        if ask == bid:
            ask = bid + (min_offset_price * 0.1)

        live_spread = ask - bid

        # 4. Spread Widening Safeguard
        if live_spread > max_spread_price:
            logger.warning(
                f"🚨 STRADDLE ABORTED: Live spread ({live_spread:.5f}) for {resolved_symbol} exceeds "
                f"maximum allowed limit STRADDLE_MAX_SPREAD_PIPS ({max_spread_price:.5f}). Aborting setup."
            )
            return

        # 4. Fetch the latest 15-minute ATR value
        atr = 0.0
        tf_data = market_state.get("technical_indicators", {}).get(normalized_symbol, {})
        if "M15" in tf_data:
            atr = tf_data["M15"].get("atr_14", 0.0)
        
        if atr == 0.0 or atr is None:
            # Fallback to other timeframes
            for tf in ("H1", "M5"):
                if tf in tf_data:
                    atr = tf_data[tf].get("atr_14", 0.0)
                    break
        
        if atr == 0.0 or atr is None:
            atr = bid * 0.002 # Fallback to 0.2% of current price
            logger.warning(f"ATR calculation missing for {symbol} straddle. Using default: {atr:.5f}")

        # 5. ATR Shrinkage Protection: Apply safety floor
        offset_dist = atr * config.STRADDLE_OFFSET_ATR_MULTIPLIER
        offset = max(offset_dist, min_offset_price)
        logger.info(
            f"Straddle Offset Sizing | Raw ATR offset: {offset_dist:.5f} | "
            f"Min offset floor: {min_offset_price:.5f} | Selected Offset: {offset:.5f}"
        )

        # 6. Clear SATELLITE Runway: Cancel existing short-term trades inside the slot
        positions = await asyncio.to_thread(self._get_positions_sync, resolved_symbol)
        pending_orders = await asyncio.to_thread(self._get_pending_orders_sync, resolved_symbol)

        for pos in positions:
            comment = getattr(pos, "comment", "")
            if any(tag in comment for tag in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")):
                logger.warning(f"Clearing SATELLITE runway: Closing active position {pos.ticket} for {resolved_symbol}")
                await asyncio.to_thread(self._close_position_sync, pos)
                
                # Log closed positions to trade history & daily deals
                ticket_id = getattr(pos, "ticket", 0)
                self.trade_history.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "symbol": pos.symbol,
                    "action": "CLOSE",
                    "lots": float(pos.volume),
                    "price": float(getattr(pos, 'price_open', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "retcode": 10009,
                    "ticket": int(ticket_id),
                    "reasoning": "Runway cleared for News Sniper Straddle"
                })
                self.daily_deals.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "ticket": int(ticket_id),
                    "symbol": pos.symbol,
                    "volume": float(pos.volume),
                    "profit": float(getattr(pos, 'profit', 0.0))
                })

        for order in pending_orders:
            comment = getattr(order, "comment", "")
            if any(tag in comment for tag in ("REGIME_NEWS", "REGIME_RANGE", "REGIME_SNIPER", "NEWS_HUNT", "RANGE_SNI")):
                ticket = getattr(order, 'ticket', getattr(order, 'order', 0))
                if ticket > 0:
                    logger.warning(f"Clearing SATELLITE runway: Cancelling pending order {ticket} for {resolved_symbol}")
                    await self.cancel_pending_order(ticket, resolved_symbol)

        # 7. Calculate straddle order pricing parameters
        digits = getattr(symbol_info, "digits", 3 if "JPY" in symbol else 2)
        
        straddle_sl_multiplier = config.get_symbol_setting(normalized_symbol, "straddle_sl_atr_multiplier")
        if straddle_sl_multiplier is None:
            straddle_sl_multiplier = config.get_symbol_setting(normalized_symbol, "atr_sl_multiplier")
        if straddle_sl_multiplier is None:
            straddle_sl_multiplier = config.STRADDLE_SL_ATR_MULTIPLIER

        straddle_tp_multiplier = config.get_symbol_setting(normalized_symbol, "straddle_tp_atr_multiplier")
        if straddle_tp_multiplier is None:
            straddle_tp_multiplier = config.get_symbol_setting(normalized_symbol, "atr_tp_multiplier")
        if straddle_tp_multiplier is None:
            straddle_tp_multiplier = config.STRADDLE_TP_ATR_MULTIPLIER

        buy_entry = round(ask + offset, digits)
        buy_sl = round(buy_entry - (atr * straddle_sl_multiplier), digits)
        buy_tp = round(buy_entry + (atr * straddle_tp_multiplier), digits)

        sell_entry = round(bid - offset, digits)
        sell_sl = round(sell_entry + (atr * straddle_sl_multiplier), digits)
        sell_tp = round(sell_entry - (atr * straddle_tp_multiplier), digits)

        # Calculate Lot size (based on 1.0 * ATR risk distance stop loss)
        sl_distance = atr * straddle_sl_multiplier
        account_info = self._get_account_info_sync()
        if not account_info or account_info.balance <= 0:
            logger.error("Straddle Sizer Failed: Account info unavailable or balance is zero.")
            return

        risk_amount = account_info.balance * config.RISK_PCT_PER_TRADE
        ticks_in_sl = sl_distance / symbol_info.trade_tick_size
        risk_per_lot = ticks_in_sl * symbol_info.trade_tick_value

        if risk_per_lot <= 0:
            logger.error(f"Straddle Sizer Failed: Invalid risk per lot: {risk_per_lot}")
            return

        base_lot = risk_amount / risk_per_lot

        # Compounding lot sizing logic
        baseline_equity = 10000.0
        current_equity = account_info.equity
        import math
        equity_diff = current_equity - baseline_equity
        compounding_steps = math.floor(equity_diff / 1000.0)
        calculated_lot = base_lot + (compounding_steps * 0.01)

        # Clamp lot sizes between 0.01 and 0.50
        min_lot = 0.01
        max_lot = 0.50
        lot_size = max(min_lot, min(max_lot, calculated_lot))
        # Round lot size to broker volume step (ensuring no division-by-zero or NoneType errors)
        v_step = getattr(symbol_info, "volume_step", 0.01)
        if not v_step or v_step <= 0:
            v_step = 0.01
        v_min = getattr(symbol_info, "volume_min", 0.01)
        if not v_min or v_min <= 0:
            v_min = 0.01
        v_max = getattr(symbol_info, "volume_max", 100.0)
        if not v_max or v_max <= 0:
            v_max = 100.0

        lot_size = round(lot_size / v_step) * v_step
        lot_size = max(v_min, min(v_max, lot_size))
        lot_size = round(lot_size, 2)

        logger.info(
            f"News Sniper Setup | Symbol: {resolved_symbol} | Lots: {lot_size:.2f} | "
            f"Buy Stop entry: {buy_entry:.5f} (SL: {buy_sl:.5f}, TP: {buy_tp:.5f}) | "
            f"Sell Stop entry: {sell_entry:.5f} (SL: {sell_sl:.5f}, TP: {sell_tp:.5f})"
        )

        # 8. Dispatch Straddle Pending Orders simultaneously
        retcode_done = mt5.TRADE_RETCODE_DONE if HAS_MT5 else 10009
        buy_res = await self._send_order(
            symbol=resolved_symbol,
            action="BUY_STOP",
            volume=lot_size,
            price=ask,
            sl=buy_sl,
            tp=buy_tp,
            regime="SNIPER_STRADDLE",
            trigger_price=buy_entry
        )

        sell_res = await self._send_order(
            symbol=resolved_symbol,
            action="SELL_STOP",
            volume=lot_size,
            price=bid,
            sl=sell_sl,
            tp=sell_tp,
            regime="SNIPER_STRADDLE",
            trigger_price=sell_entry
        )

        # 9. Robust Exception and Partial-Failure Handling
        buy_success = buy_res is not None and buy_res.retcode == retcode_done
        sell_success = sell_res is not None and sell_res.retcode == retcode_done

        buy_ticket = getattr(buy_res, "order", getattr(buy_res, "ticket", 0)) if buy_res else 0
        sell_ticket = getattr(sell_res, "order", getattr(sell_res, "ticket", 0)) if sell_res else 0

        if buy_success and sell_success:
            logger.info(
                f"Successfully placed dual Straddle orders for {resolved_symbol}. "
                f"Buy Stop Ticket: {buy_ticket} | Sell Stop Ticket: {sell_ticket}"
            )
            
            # Log successful placement to trade history
            for action_tag, entry_pr, sl_pr, tp_pr, t_id in [("BUY_STOP", buy_entry, buy_sl, buy_tp, buy_ticket), ("SELL_STOP", sell_entry, sell_sl, sell_tp, sell_ticket)]:
                self.trade_history.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "symbol": resolved_symbol,
                    "action": action_tag,
                    "lots": float(lot_size),
                    "price": float(entry_pr),
                    "profit": 0.0,
                    "sl": float(sl_pr),
                    "tp": float(tp_pr),
                    "retcode": int(retcode_done),
                    "ticket": int(t_id),
                    "reasoning": "News Sniper Straddle pending order dispatch"
                })
        else:
            # Handlers for failure scenarios
            if not buy_success:
                comment = buy_res.comment if buy_res else "No response"
                logger.error(f"Straddle Buy Stop order failed for {resolved_symbol}: {comment}")
            if not sell_success:
                comment = sell_res.comment if sell_res else "No response"
                logger.error(f"Straddle Sell Stop order failed for {resolved_symbol}: {comment}")

            # Partial placement safety trigger: undo the side that succeeded
            if buy_success and not sell_success:
                logger.warning(
                    f"Straddle setup partial failure: Buy Stop succeeded ({buy_ticket}) but Sell Stop failed. "
                    f"Cancelling Buy Stop pending order to prevent single-sided exposure."
                )
                await self.cancel_pending_order(buy_ticket, resolved_symbol)
            elif sell_success and not buy_success:
                logger.warning(
                    f"Straddle setup partial failure: Sell Stop succeeded ({sell_ticket}) but Buy Stop failed. "
                    f"Cancelling Sell Stop pending order to prevent single-sided exposure."
                )
                await self.cancel_pending_order(sell_ticket, resolved_symbol)

    async def check_drawdown_guard(self) -> bool:
        """
        Asynchronously checks account metrics. If floating drawdown exceeds limit,
        closes all positions and halts trading. Returns True if account is safe, else False.
        """
        if self.trading_halted:
            return False

        account_info = await asyncio.to_thread(self._get_account_info_sync)
        if not account_info:
            logger.warning("Could not retrieve account info for risk check.")
            return True

        balance = account_info.balance
        equity = account_info.equity

        if balance > 0:
            drawdown = (balance - equity) / balance
            if drawdown > MAX_DAILY_DRAWDOWN_PCT:
                logger.critical(
                    f"RISK TRIGGERED: Current floating drawdown ({drawdown:.2%}) exceeds "
                    f"daily limit ({MAX_DAILY_DRAWDOWN_PCT:.2%}). Activating Emergency Circuit Breaker!"
                )
                self.trading_halted = True
                
                # Append emergency HALT record to trade history
                self.trade_history.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "symbol": "ALL",
                    "action": "🚨 HALT",
                    "lots": 0.0,
                    "sl": 0.0,
                    "tp": 0.0,
                    "retcode": 10009,
                    "ticket": 0,
                    "reasoning": "Max Drawdown Breached"
                })
                
                await self._close_all_positions(None, ignore_cooldown=True)  # Close all positions across all symbols
                return False

        return True

    def _get_account_info_sync(self) -> Any:
        """
        Synchronous retrieval of MT5 account data.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return MockAccountInfo(balance=self._mock_balance, equity=self._get_mock_equity())

            info = mt5.account_info()
            if info is None:
                err = mt5.last_error()
                logger.error(f"Failed to get account info: Code: {err[0]}, Description: {err[1]}")
            return info

    def _get_mock_equity(self) -> float:
        """
        Simulates equity based on mock open positions.
        """
        # Dynamically simulate small updates to mock positions profit
        for pos in self._mock_open_positions:
            pos.profit = round(random.uniform(-15.0, 25.0), 2)
        floating_profit = sum(pos.profit for pos in self._mock_open_positions)
        return self._mock_balance + floating_profit

    async def calculate_lot_and_levels(
        self, symbol: str, action: str, atr: float, current_price: float, reasoning: str = "", trigger_price: Optional[float] = None
    ) -> Tuple[Optional[float], float, float]:
        """
        Dynamically computes volume (lot size) based on risk percentage and ATR volatility,
        along with precise entry SL and TP levels.
        """
        return await asyncio.to_thread(self._calculate_lot_and_levels_sync, symbol, action, atr, current_price, reasoning, trigger_price)

    def _calculate_lot_and_levels_sync(
        self, symbol: str, action: str, atr: float, current_price: float, reasoning: str = "", trigger_price: Optional[float] = None
    ) -> Tuple[Optional[float], float, float]:
        """
        Synchronous calculation of position sizing.
        """
        # 1. Fetch account info
        account_info = self._get_account_info_sync()
        if not account_info or account_info.balance <= 0:
            return None, 0.0, 0.0

        # 2. Fetch symbol specifications
        symbol_info = self._get_symbol_info_sync(symbol)
        if not symbol_info:
            return None, 0.0, 0.0

        # Apply 1.5x volatility multiplier for news momentum trades
        is_news_momentum = "News Momentum Breakout Detected" in reasoning
        volatility_multiplier = 1.5 if is_news_momentum else 1.0

        # 3. Calculate SL/TP distances
        sl_distance = atr * ATR_SL_MULTIPLIER * volatility_multiplier
        tp_distance = atr * ATR_TP_MULTIPLIER * volatility_multiplier

        # Use trigger_price if provided (for pending orders), else current_price
        entry_price = trigger_price if trigger_price is not None else current_price

        # Calculate exact levels
        is_buy = action in ("BUY", "BUY_LIMIT", "BUY_STOP")
        if is_buy:
            stop_loss = entry_price - sl_distance
            take_profit = entry_price + tp_distance
        else:
            stop_loss = entry_price + sl_distance
            take_profit = entry_price - tp_distance

        # Adjust for decimal points
        digits = 3 if "JPY" in symbol else 2
        stop_loss = round(stop_loss, digits)
        take_profit = round(take_profit, digits)

        # 4. Lot sizing calculations
        # Risk amount = balance * risk %
        risk_amount = account_info.balance * RISK_PCT_PER_TRADE

        # Ticks in stop-loss distance
        ticks_in_sl = sl_distance / symbol_info.trade_tick_size

        # Risk per 1 lot = (ticks in sl) * (value of 1 tick per 1 lot)
        risk_per_lot = ticks_in_sl * symbol_info.trade_tick_value

        if risk_per_lot <= 0:
            logger.error(f"Invalid risk per lot computed: {risk_per_lot}. ATR: {atr}")
            return None, 0.0, 0.0

        base_lot = risk_amount / risk_per_lot

        # Compounding lot sizing logic
        baseline_equity = 10000.0
        current_equity = account_info.equity
        import math
        equity_diff = current_equity - baseline_equity
        compounding_steps = math.floor(equity_diff / 1000.0)
        calculated_lot = base_lot + (compounding_steps * 0.01)

        # Hard Safeguards: min_lot = 0.01, max_lot = 0.50
        min_lot = 0.01
        max_lot = 0.50
        lot_size = max(min_lot, min(max_lot, calculated_lot))

        logger.info(
            f"Compounding Lot Sizer | Current Equity: ${current_equity:,.2f} | Baseline Equity: ${baseline_equity:,.2f} "
            f"| Base Lot (Risk/ATR): {base_lot:.4f} | Steps: {compounding_steps} | Calculated Lot: {calculated_lot:.4f} "
            f"| Clamped Lot Size: {lot_size:.4f}"
        )

        # Round lot size to broker volume step (ensuring no division-by-zero or NoneType errors)
        v_step = getattr(symbol_info, "volume_step", 0.01)
        if not v_step or v_step <= 0:
            v_step = 0.01
        v_min = getattr(symbol_info, "volume_min", 0.01)
        if not v_min or v_min <= 0:
            v_min = 0.01
        v_max = getattr(symbol_info, "volume_max", 100.0)
        if not v_max or v_max <= 0:
            v_max = 100.0

        lot_size = round(lot_size / v_step) * v_step
        # Clamp again to ensure broker bounds
        lot_size = max(v_min, min(v_max, lot_size))
        
        return round(lot_size, 2), stop_loss, take_profit

    def _get_symbol_info_sync(self, symbol: str) -> Any:
        """
        Fetches MT5 specifications for a given symbol.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return MockSymbolInfo(symbol)

            info = mt5.symbol_info(symbol)
            if info is None:
                err = mt5.last_error()
                logger.error(f"Failed to fetch symbol info for {symbol}. Code: {err[0]}, Description: {err[1]}")
            return info

    async def _close_all_positions(self, symbol: Optional[str], ignore_cooldown: bool = False) -> None:
        """
        Asynchronously closes all open positions (for a specific symbol, or all positions).
        """
        positions = await asyncio.to_thread(self._get_positions_sync, symbol)
        if not positions:
            logger.info("No open positions detected to close.")
            return

        for pos in positions:
            # Check minimum hold cooldown if not ignored
            if not ignore_cooldown:
                pos_open_time = getattr(pos, 'time', None)
                if pos_open_time:
                    import time
                    current_time = None
                    if HAS_MT5:
                        with MT5_LOCK:
                            tick = mt5.symbol_info_tick(pos.symbol)
                        if tick:
                            current_time = tick.time
                    
                    if not current_time:
                        current_time = int(time.time())
                        
                    age_seconds = current_time - pos_open_time
                    
                    # Parse regime comment tag for dynamic cooldown
                    regime = "STANDBY"
                    comment = getattr(pos, "comment", "")
                    if comment.startswith("REGIME_"):
                        regime = comment.replace("REGIME_", "")
                    
                    # Custom dynamic cooldown limit
                    cooldown_limit = 300
                    if regime == "NEWS_HUNTER":
                        cooldown_limit = 60
                    elif regime == "RANGE_SNIPER":
                        cooldown_limit = 120
                    
                    if age_seconds < cooldown_limit:
                        logger.info(
                            f"Hold Cooldown Active: Position {pos.ticket} for {pos.symbol} was opened {age_seconds}s ago. "
                            f"Minimum hold is {cooldown_limit}s under regime {regime}. Skipping manual CLOSE decision."
                        )
                        continue

            logger.info(f"Closing position: Ticket: {pos.ticket} | Symbol: {pos.symbol} | Volume: {pos.volume}")
            result = await asyncio.to_thread(self._close_position_sync, pos)
            if result:
                retcode_done = mt5.TRADE_RETCODE_DONE if HAS_MT5 else 10009
                if result.retcode == retcode_done:
                    logger.info(f"Successfully closed position {pos.ticket}.")
                else:
                    logger.error(f"Failed to close position {pos.ticket}. Code: {result.retcode}")

                ticket_id = getattr(result, "order", getattr(result, "ticket", int(pos.ticket)))
                self.trade_history.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "symbol": pos.symbol,
                    "action": "CLOSE",
                    "lots": float(pos.volume),
                    "price": float(getattr(pos, 'price_open', 0.0)),
                    "profit": float(getattr(pos, 'profit', 0.0)),
                    "sl": float(getattr(pos, 'sl', 0.0)),
                    "tp": float(getattr(pos, 'tp', 0.0)),
                    "retcode": int(result.retcode) if hasattr(result, 'retcode') else -1,
                    "ticket": int(ticket_id),
                    "reasoning": f"Closed position {pos.ticket}"
                })

                self.daily_deals.append({
                    "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "ticket": int(ticket_id),
                    "symbol": pos.symbol,
                    "volume": float(pos.volume),
                    "profit": float(getattr(pos, 'profit', 0.0))
                })

    def _get_positions_sync(self, symbol: Optional[str] = None) -> List[Any]:
        """
        Synchronously fetches list of open positions from MT5.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                if symbol is None:
                    return self._mock_open_positions
                return [p for p in self._mock_open_positions if p.symbol == symbol]

            try:
                resolved_symbol = symbol
                if symbol:
                    try:
                        from core.data_fetcher import MT5DataFetcher
                        fetcher = MT5DataFetcher()
                        resolved_symbol = fetcher._resolve_symbol(symbol)
                    except Exception:
                        pass

                if resolved_symbol:
                    positions = mt5.positions_get(symbol=resolved_symbol)
                else:
                    positions = mt5.positions_get()
                
                if positions is None:
                    err = mt5.last_error()
                    if err[0] != 1:  # 1 means no error/no positions found
                        logger.error(f"Error fetching open positions: Code: {err[0]}, Description: {err[1]}")
                    return []
                return list(positions)
            except Exception as e:
                logger.exception(f"Error fetching positions: {e}")
                return []

    def _close_position_sync(self, position: Any) -> Any:
        """
        Closes a single position synchronously.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                # Remove from mock positions list
                self._mock_open_positions = [p for p in self._mock_open_positions if p.ticket != position.ticket]
                return MockOrderResult()

            symbol = position.symbol
            symbol_info = mt5.symbol_info(symbol)
            if not symbol_info:
                logger.error(f"Could not retrieve symbol info to close position {position.ticket}")
                return None

            # Fetch current close price
            tick = mt5.symbol_info_tick(symbol)
            if not tick:
                logger.error(f"Could not retrieve current tick to close position {position.ticket}")
                return None

            # Opposite type order
            close_type = mt5.ORDER_TYPE_SELL if position.type == mt5.ORDER_TYPE_BUY else mt5.ORDER_TYPE_BUY
            close_price = tick.bid if close_type == mt5.ORDER_TYPE_SELL else tick.ask

            # Resolve broker-supported filling mode
            filling_mode = mt5.ORDER_FILLING_FOK
            if symbol_info.filling_mode & 1:  # SYMBOL_FILLING_FOK = 1
                filling_mode = mt5.ORDER_FILLING_FOK
            elif symbol_info.filling_mode & 2:  # SYMBOL_FILLING_IOC = 2
                filling_mode = mt5.ORDER_FILLING_IOC
            else:
                filling_mode = mt5.ORDER_FILLING_RETURN

            request = {
                "action": mt5.TRADE_ACTION_DEAL,
                "symbol": symbol,
                "volume": position.volume,
                "type": close_type,
                "position": position.ticket,  # MUST specify the position ticket to close
                "price": close_price,
                "deviation": 20,
                "magic": 123456,
                "comment": "Antigravity Close"[:31],
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": filling_mode,
            }

            result = mt5.order_send(request)
            if result is None:
                err = mt5.last_error()
                logger.error(f"order_send failed: Code: {err[0]}, Description: {err[1]}")
                return MockOrderResult(retcode=err[0], comment=err[1])
            return result

    async def manage_active_positions(self, market_state: Dict[str, Any]) -> None:
        """
        Iterates through active positions and applies Break-Even Guards and Trailing Stops
        strictly based on the regime tag in the position comment.
        """
        # Activate mock pending orders if they are triggered
        if not HAS_MT5:
            triggered_orders = []
            for ord_item in list(self._mock_pending_orders):
                symbol = ord_item.symbol
                tick = market_state.get("ticks", {}).get(symbol, {})
                current_price = tick.get("ask" if ord_item.type in (0, 2, 4) else "bid", 0.0)
                if current_price == 0.0:
                    tf_data = market_state.get("technical_indicators", {}).get(symbol, {})
                    for tf in ("M5", "M15", "H1"):
                        if tf in tf_data:
                            current_price = tf_data[tf].get("close", 0.0)
                            break
                
                if current_price > 0:
                    triggered = False
                    trig_price = getattr(ord_item, "trigger_price", 0.0)
                    if ord_item.type == 2:  # BUY_LIMIT
                        if current_price <= trig_price:
                            triggered = True
                    elif ord_item.type == 3:  # SELL_LIMIT
                        if current_price >= trig_price:
                            triggered = True
                    elif ord_item.type == 4:  # BUY_STOP
                        if current_price >= trig_price:
                            triggered = True
                    elif ord_item.type == 5:  # SELL_STOP
                        if current_price <= trig_price:
                            triggered = True
                    
                    if triggered:
                        logger.info(f"[MOCK] Pending Order TRIGGERED: Ticket {ord_item.ticket} for {symbol} filled at {current_price}.")
                        ord_item.is_pending = False
                        ord_item.price_open = current_price
                        ord_item.type = 0 if ord_item.type in (0, 2, 4) else 1
                        self._mock_open_positions.append(ord_item)
                        triggered_orders.append(ord_item)
            
            self._mock_pending_orders = [o for o in self._mock_pending_orders if o not in triggered_orders]

        positions = await asyncio.to_thread(self._get_positions_sync)
        if not positions:
            return

        for pos in positions:
            ticket = int(pos.ticket)
            symbol = str(pos.symbol)
            pos_type = "BUY" if pos.type == 0 else "SELL"
            price_open = float(pos.price_open)
            sl = float(pos.sl)
            tp = float(pos.tp)
            price_current = float(pos.price_current)
            comment = str(pos.comment)

            # If in mock mode, check if price hit SL or TP
            if not HAS_MT5:
                tick = market_state.get("ticks", {}).get(symbol, {})
                current_price = tick.get("ask" if pos_type == "SELL" else "bid", 0.0)
                if current_price == 0.0:
                    tf_data = market_state.get("technical_indicators", {}).get(symbol, {})
                    for tf in ("M5", "M15", "H1"):
                        if tf in tf_data:
                            current_price = tf_data[tf].get("close", 0.0)
                            break
                
                if current_price > 0:
                    hit_sl = False
                    hit_tp = False
                    if pos_type == "BUY":
                        if sl > 0.0 and current_price <= sl:
                            hit_sl = True
                        if tp > 0.0 and current_price >= tp:
                            hit_tp = True
                    else: # SELL
                        if sl > 0.0 and current_price >= sl:
                            hit_sl = True
                        if tp > 0.0 and current_price <= tp:
                            hit_tp = True
                    
                    if hit_sl or hit_tp:
                        reason = "SL Hit" if hit_sl else "TP Hit"
                        # Calculate profit
                        multiplier = 100.0 if "XAU" in symbol or "GOLD" in symbol else 100000.0
                        if pos_type == "SELL":
                            multiplier = -multiplier
                        calc_profit = round((current_price - price_open) * pos.volume * multiplier, 2)
                        pos.profit = calc_profit
                        
                        logger.info(f"[MOCK] Position {ticket} hit {reason} at {current_price}. Profit: ${calc_profit:.2f}")
                        self._close_position_sync(pos)
                        
                        # Log to trade history
                        self.trade_history.append({
                            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            "symbol": symbol,
                            "action": "CLOSE",
                            "lots": float(pos.volume),
                            "sl": float(sl),
                            "tp": float(tp),
                            "retcode": 10009,
                            "ticket": ticket,
                            "reasoning": f"Mock Position hit {reason}"
                        })
                        
                        # Log to daily deals
                        self.daily_deals.append({
                            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                            "ticket": ticket,
                            "symbol": symbol,
                            "volume": float(pos.volume),
                            "profit": float(pos.profit)
                        })
                        continue

            # 1. Parse the comment tag
            comment_clean = comment.strip()
            regime = "STANDBY"
            if any(x in comment_clean for x in ("REGIME_TREND_FOLLOWER", "REGIME_TREND_FOL", "REGIME_TREND")):
                regime = "TREND_FOLLOWER"
            elif any(x in comment_clean for x in ("REGIME_NEWS_HUNTER", "REGIME_NEWS_HUN", "REGIME_NEWS")):
                regime = "NEWS_HUNTER"
            elif any(x in comment_clean for x in ("REGIME_RANGE_SNIPER", "REGIME_RANGE_SNI", "REGIME_RANGE")):
                regime = "RANGE_SNIPER"
            elif any(x in comment_clean for x in ("REGIME_SNIPER_STRADDLE", "REGIME_SNIPER_ST", "REGIME_SNIPER")):
                regime = "SNIPER_STRADDLE"

            # If the position has no regime tag or is STANDBY, we don't apply guards
            if regime not in ["NEWS_HUNTER", "RANGE_SNIPER", "TREND_FOLLOWER", "SNIPER_STRADDLE"]:
                continue

            # 2. Retrieve ATR for the symbol
            normalized_symbol = symbol
            try:
                if HAS_MT5:
                    from core.data_fetcher import MT5DataFetcher
                    fetcher = MT5DataFetcher()
                    for s in config.SYMBOLS:
                        if fetcher._resolve_symbol(s) == symbol or s == symbol:
                            normalized_symbol = s
                            break
            except Exception:
                pass

            atr = 0.0
            tf_data = market_state.get("technical_indicators", {}).get(normalized_symbol, {})
            for tf in ("H1", "M15", "M5"):
                if tf in tf_data:
                    atr = tf_data[tf].get("atr_14", 0.0)
                    break
            
            if atr == 0.0 or atr is None:
                atr = price_open * 0.002

            # 3. Define parameters based on regime
            if regime == "NEWS_HUNTER":
                be_trigger = 1.0 * atr
                trail_dist = 1.5 * atr
            elif regime == "TREND_FOLLOWER":
                be_trigger = 1.5 * atr
                trail_dist = 2.0 * atr
            elif regime == "RANGE_SNIPER":
                be_trigger = 0.5 * atr
                trail_dist = 1.0 * atr
            elif regime == "SNIPER_STRADDLE":
                be_trigger = 1.0 * atr
                trail_dist = 1.5 * atr
            else:
                continue

            # 4. Evaluate guards
            digits = 3 if "JPY" in symbol else 2
            new_sl = sl

            if pos_type == "BUY":
                profit_points = price_current - price_open
                if profit_points >= be_trigger:
                    new_sl = max(new_sl, price_open)
                if trail_dist > 0:
                    trail_sl = price_current - trail_dist
                    new_sl = max(new_sl, trail_sl)
            else: # SELL
                profit_points = price_open - price_current
                if profit_points >= be_trigger:
                    if new_sl == 0.0:
                        new_sl = price_open
                    else:
                        new_sl = min(new_sl, price_open)
                if trail_dist > 0:
                    trail_sl = price_current + trail_dist
                    if new_sl == 0.0:
                        new_sl = trail_sl
                    else:
                        new_sl = min(new_sl, trail_sl)

            new_sl = round(new_sl, digits)

            # Get symbol specifications for the rate limiter
            symbol_info = self._get_symbol_info_sync(symbol)
            point = getattr(symbol_info, "point", 0.001 if "JPY" in symbol else 0.01)

            diff = abs(new_sl - sl)
            # Modification Rate Limiter Check
            if sl == 0.0 or diff >= point:
                if new_sl > 0:
                    logger.info(
                        f"Applying Guard [{regime}] for Position {ticket} ({symbol} {pos_type}) | "
                        f"Price: {price_current:.5f} | Entry: {price_open:.5f} | "
                        f"Old SL: {sl:.5f} -> New SL: {new_sl:.5f}"
                    )
                    await asyncio.to_thread(self._update_position_sl_tp_sync, ticket, symbol, new_sl, tp)

    def _update_position_sl_tp_sync(self, ticket: int, symbol: str, sl: float, tp: float) -> Any:
        """
        Synchronously updates the Stop Loss and Take Profit of a position.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                # Update mock positions
                for pos in self._mock_open_positions:
                    if pos.ticket == ticket:
                        pos.sl = sl
                        pos.tp = tp
                        logger.info(f"[MOCK] Position {ticket} modified: SL={sl:.5f}, TP={tp:.5f}")
                        break
                return MockOrderResult()

            request = {
                "action": mt5.TRADE_ACTION_SLTP,
                "position": ticket,
                "symbol": symbol,
                "sl": sl,
                "tp": tp,
                "comment": "Antigravity SLTP"[:31]
            }
            result = mt5.order_send(request)
            if result is None:
                err = mt5.last_error()
                logger.error(f"Failed to update SL/TP for position {ticket}: Code: {err[0]}, Description: {err[1]}")
            return result

    async def _send_order(
        self, symbol: str, action: str, volume: float, price: float, sl: float, tp: float, regime: str = "STANDBY", trigger_price: Optional[float] = None
    ) -> Optional[Any]:
        """
        Asynchronously dispatches an order request to MT5.
        """
        return await asyncio.to_thread(self._send_order_sync, symbol, action, volume, price, sl, tp, regime, trigger_price)

    def _send_order_sync(
        self, symbol: str, action: str, volume: float, price: float, sl: float, tp: float, regime: str = "STANDBY", trigger_price: Optional[float] = None
    ) -> Optional[Any]:
        """
        Synchronously prepares and dispatches MT5 order payload.
        """
        with MT5_LOCK:
            comment_tag = f"REGIME_{regime}"[:31]
            
            # Resolve order type
            # 0=BUY, 1=SELL, 2=BUY_LIMIT, 3=SELL_LIMIT, 4=BUY_STOP, 5=SELL_STOP
            is_pending = action in ("BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP")
            
            if action == "BUY":
                order_type = 0
            elif action == "SELL":
                order_type = 1
            elif action == "BUY_LIMIT":
                order_type = 2
            elif action == "SELL_LIMIT":
                order_type = 3
            elif action == "BUY_STOP":
                order_type = 4
            elif action == "SELL_STOP":
                order_type = 5
            else:
                logger.error(f"Unknown action type: {action}")
                return None

            entry_price = trigger_price if is_pending else price

            if not HAS_MT5:
                # Create a mock open position or pending order
                ticket = random.randint(100000, 999999)
                mock_pos = MockPosition(ticket, symbol, order_type, volume, price_open=entry_price, sl=sl, tp=tp, comment=comment_tag)
                if is_pending:
                    mock_pos.trigger_price = trigger_price
                    mock_pos.is_pending = True
                    self._mock_pending_orders.append(mock_pos)
                    logger.info(f"[MOCK] Pending Order Created: Ticket {ticket} for {symbol} ({volume} lots) at {trigger_price} with comment '{comment_tag}'.")
                else:
                    self._mock_open_positions.append(mock_pos)
                    logger.info(f"[MOCK] Position Opened: Ticket {ticket} for {symbol} ({volume} lots) with comment '{comment_tag}'.")
                return MockOrderResult()

            symbol_info = mt5.symbol_info(symbol)
            if not symbol_info:
                return None

            # Resolve broker filling mode
            filling_mode = mt5.ORDER_FILLING_FOK
            if symbol_info.filling_mode & 1:  # SYMBOL_FILLING_FOK = 1
                filling_mode = mt5.ORDER_FILLING_FOK
            elif symbol_info.filling_mode & 2:  # SYMBOL_FILLING_IOC = 2
                filling_mode = mt5.ORDER_FILLING_IOC
            else:
                filling_mode = mt5.ORDER_FILLING_RETURN

            # For active orders, fetch current bid/ask to be precise
            if not is_pending:
                tick = mt5.symbol_info_tick(symbol)
                if tick:
                    entry_price = tick.ask if order_type == mt5.ORDER_TYPE_BUY else tick.bid

            request = {
                "action": mt5.TRADE_ACTION_PENDING if is_pending else mt5.TRADE_ACTION_DEAL,
                "symbol": symbol,
                "volume": volume,
                "type": order_type,
                "price": entry_price,
                "sl": sl,
                "tp": tp,
                "deviation": 20,
                "magic": 123456,
                "comment": comment_tag,
                "type_time": mt5.ORDER_TIME_GTC,
                "type_filling": filling_mode,
            }

            result = mt5.order_send(request)
            if result is None:
                err = mt5.last_error()
                logger.error(f"order_send failed: Code: {err[0]}, Description: {err[1]}")
                return MockOrderResult(retcode=err[0], comment=err[1])
            return result

    def _get_pending_orders_sync(self, symbol: Optional[str] = None) -> List[Any]:
        """
        Synchronously fetches list of active pending orders from MT5 or mock list.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                if symbol is None:
                    return self._mock_pending_orders
                return [o for o in self._mock_pending_orders if o.symbol == symbol]

            try:
                resolved_symbol = symbol
                if symbol:
                    try:
                        from core.data_fetcher import MT5DataFetcher
                        fetcher = MT5DataFetcher()
                        resolved_symbol = fetcher._resolve_symbol(symbol)
                    except Exception:
                        pass

                if resolved_symbol:
                    orders = mt5.orders_get(symbol=resolved_symbol)
                else:
                    orders = mt5.orders_get()
                
                if orders is None:
                    err = mt5.last_error()
                    if err[0] != 1:  # 1 means no error/no orders found
                        logger.error(f"Error fetching pending orders: Code: {err[0]}, Description: {err[1]}")
                    return []
                return list(orders)
            except Exception as e:
                logger.exception(f"Error fetching pending orders: {e}")
                return []

    def _cancel_pending_order_sync(self, ticket: int, symbol: str) -> Any:
        """
        Synchronously cancels a pending order by ticket.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                self._mock_pending_orders = [o for o in self._mock_pending_orders if o.ticket != ticket]
                return MockOrderResult()

            request = {
                "action": mt5.TRADE_ACTION_REMOVE,
                "order": ticket,
                "symbol": symbol,
            }
            result = mt5.order_send(request)
            if result is None:
                err = mt5.last_error()
                logger.error(f"Failed to cancel pending order {ticket}: Code: {err[0]}, Description: {err[1]}")
                return MockOrderResult(retcode=err[0], comment=err[1])
            return result

    async def cancel_pending_order(self, ticket: int, symbol: str) -> None:
        """
        Asynchronously cancels a pending order.
        """
        logger.info(f"Cancelling pending order: Ticket: {ticket} | Symbol: {symbol}")
        result = await asyncio.to_thread(self._cancel_pending_order_sync, ticket, symbol)
        if result:
            retcode_done = mt5.TRADE_RETCODE_DONE if HAS_MT5 else 10009
            if result.retcode == retcode_done:
                logger.info(f"Successfully cancelled pending order {ticket}.")
            else:
                logger.error(f"Failed to cancel pending order {ticket}. Code: {result.retcode}")

    async def purge_all_pending_orders(self, symbol: Optional[str] = None) -> None:
        """
        Asynchronously purges all unfilled pending orders.
        """
        orders = await asyncio.to_thread(self._get_pending_orders_sync, symbol)
        if not orders:
            logger.info("No active pending orders to purge.")
            return

        for order in orders:
            ticket = getattr(order, 'ticket', getattr(order, 'order', 0))
            ord_symbol = getattr(order, 'symbol', symbol)
            if ticket > 0:
                await self.cancel_pending_order(ticket, ord_symbol)

    async def purge_pending_orders_by_regime(self, regime: str, symbol: Optional[str] = None) -> None:
        """
        Asynchronously cancels all unfilled pending orders linked to a specific regime tag.
        """
        orders = await asyncio.to_thread(self._get_pending_orders_sync, symbol)
        if not orders:
            return

        target_tag = f"REGIME_{regime}"
        for order in orders:
            comment = str(getattr(order, 'comment', ""))
            if target_tag in comment:
                ticket = getattr(order, 'ticket', getattr(order, 'order', 0))
                ord_symbol = getattr(order, 'symbol', symbol)
                if ticket > 0:
                    logger.info(f"Regime transition cleanup: Purging orphan pending order {ticket} for {ord_symbol} matching tag '{target_tag}'.")
                    await self.cancel_pending_order(ticket, ord_symbol)

    def check_sl_cooling_guard(self, symbol: str, regime: str) -> bool:
        """
        Sequence-based Stop Loss Cooling Guard.
        Blocks any new execution if 2 consecutive SL hits (losses) occur inside a 60m window.
        Lock remains active for 30 minutes following the latest loss.
        Applies universally to all traded assets, explicitly validating both GOLD and USDJPY.
        """
        from datetime import datetime, timedelta
        
        if not HAS_MT5:
            # Mock mode: check if there are consecutive losses in mock trade_history
            now = datetime.now()
            cutoff = now - timedelta(minutes=60)
            target_regime_losses = []
            
            for t in reversed(self.trade_history):
                t_time_str = t.get("timestamp")
                if not t_time_str:
                    continue
                try:
                    t_time = datetime.strptime(t_time_str, "%Y-%m-%d %H:%M:%S")
                except Exception:
                    continue
                if t_time < cutoff:
                    break
                
                is_close = t.get("action") == "CLOSE"
                is_loss = t.get("profit", 0.0) < 0
                
                t_sym = t.get("symbol", "")
                d_sym = "XAUUSD" if symbol == "GOLD" else symbol
                r_sym = "XAUUSD" if t_sym == "GOLD" else t_sym
                
                if d_sym == r_sym and is_close and is_loss:
                    comment = t.get("reasoning", "")
                    if match_regime_comment(comment, regime):
                        target_regime_losses.append(t_time)
            
            if len(target_regime_losses) >= 2:
                last_loss_time = target_regime_losses[0]
                if now - last_loss_time < timedelta(minutes=30):
                    remaining = 30 - ((now - last_loss_time).total_seconds() / 60)
                    logger.warning(
                        f"Stop Loss Cooling Guard ACTIVE [MOCK] for {symbol} under {regime}: "
                        f"Detected {len(target_regime_losses)} consecutive losses in 60m. "
                        f"Cool-down remaining: {remaining:.1f} minutes."
                    )
                    return True
            return False

        # Live Mode
        import MetaTrader5 as mt5
        now = datetime.now()
        start_time = now - timedelta(minutes=60)
        
        # Resolve broker symbol name
        from core.data_fetcher import MT5DataFetcher
        try:
            fetcher = MT5DataFetcher()
            broker_symbol = fetcher._resolve_symbol(symbol)
        except Exception:
            broker_symbol = symbol
            
        # Fetch all deals from the last 60 minutes with zero caching
        deals = mt5.history_deals_get(start_time, now)
        if deals is None:
            logger.warning(f"Stop Loss Cooling Guard: MT5 deals query returned None for {symbol}. Defaulting to defensive lock.")
            return True
            
        # Filter exit deals for this symbol with a loss
        loss_deals = []
        for d in deals:
            if d.symbol == broker_symbol and d.entry in (1, 2) and d.profit < 0:
                loss_deals.append(d)
                
        if len(loss_deals) < 2:
            return False
            
        # Retrieve history for a wider window to find entry deal comments
        wide_start = now - timedelta(days=3)
        all_recent_deals = mt5.history_deals_get(wide_start, now)
        if all_recent_deals is None:
            logger.warning(f"Stop Loss Cooling Guard: MT5 recent deals lookup returned None. Defaulting to defensive lock.")
            return True
            
        # Map position_id to its entry deal comment
        pos_comments = {}
        for d in all_recent_deals:
            if d.entry == 0:  # Entry deal
                pos_comments[d.position_id] = d.comment
                
        # Count losses for the target regime
        regime_losses = []
        for d in sorted(loss_deals, key=lambda x: x.time):
            # If position_id is not yet in pos_comments, database mapping is delayed. Default to lock.
            if d.position_id not in pos_comments:
                logger.warning(
                    f"Stop Loss Cooling Guard: Unresolved position_id {d.position_id} for deal {d.ticket}. "
                    f"Defaulting to defensive cooling lock for {symbol} under {regime}."
                )
                return True
                
            comment = pos_comments.get(d.position_id, "")
            if match_regime_comment(comment, regime):
                regime_losses.append(d)
                
        # If we have 2 or more losses for this regime in the last 60 minutes
        if len(regime_losses) >= 2:
            last_loss_time = datetime.fromtimestamp(regime_losses[-1].time)
            if now - last_loss_time < timedelta(minutes=30):
                remaining = 30 - ((now - last_loss_time).total_seconds() / 60)
                logger.warning(
                    f"Stop Loss Cooling Guard ACTIVE for {symbol} under {regime}: "
                    f"Detected {len(regime_losses)} consecutive losses in 60m. "
                    f"Cool-down remaining: {remaining:.1f} minutes."
                )
                return True
                
        return False
