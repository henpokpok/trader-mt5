# ⚡ Antigravity MT5 Algorithmic Trading Harness: Deep Insight Blueprint

Welcome to the **Deep Insight Blueprint** for the Antigravity MT5 Algorithmic Trading Harness. This document details the architectural layout, core subsystems, key execution flows, mathematical parameters, and parser resiliency layers that govern the operation of the system. 

Other AI coding agents should use this file to understand the system's operational logic, data paths, and fail-safes.

---

## 🗺️ 1. Core System Architecture & Data Flow

The harness operates as a decoupled system where a high-performance **Python asynchronous core** coordinates connection lifecycles, indicator math, economic calendar audits, and LLM processing, while an independent **Frontend Web Dashboard** serves as the graphical interface.

```mermaid
graph TD
    subgraph Python Core [Python Asynchronous Core Orchestrator]
        main[main.py Orchestrator]
        fetcher[core/data_fetcher.py]
        indicators[core/indicators.py]
        news[core/news_fetcher.py]
        llm[core/llm_brain.py]
        executor[core/execution.py]
        connector[core/mt5_connector.py]
    end

    subgraph MT5_Terminal [MetaTrader 5 Windows Terminal]
        mt5_api[(MT5 Terminal API / Ticks / OHLCV / Positions)]
    end

    subgraph Dashboard_Layer [Dashboard HUD Layer]
        srv[dashboard_server.py]
        app[dashboard_app/ index.html + app.js]
    end

    state_file[shared_state.json]

    %% Data flow directions
    connector <-->|Initialize / Health Checks| mt5_api
    fetcher -->|Fetch Ticks & Rates| mt5_api
    main -->|Coordinating Loops| fetcher
    fetcher -->|Raw Candle Arrays| indicators
    main -->|Triggers news checks| news
    main -->|Passes state| llm
    llm -->|Generates Decision| main
    main -->|Validates & Dispatches| executor
    executor -->|Modifies SL/TP, Sends Orders| mt5_api
    
    %% Shared state bridge
    main -->|Atomic Write| state_file
    srv -->|HTTP GET /api/state| state_file
    app -->|Poll / Render UI| srv
```

### State Bridge & Atomic File Writes
The system state is decoupled into [shared_state.json](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/shared_state.json). To prevent read-clashes and file blank-outs between the dashboard server's HTTP threads and the orchestrator's event loop writing threads, the orchestrator implements **Atomic Writes** via `_save_state_atomic` in [main.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/main.py):
1. Serializes the dictionary state.
2. Writes it to a temporary file using `tempfile.NamedTemporaryFile` in the same directory.
3. Performs a low-level atomic replace operation using `os.replace` to instantly swap the state file.

### Visual Flashing Prevention
Before calling the LLM (which takes time to process), the orchestrator writes an intermediate **"processing" state** to [shared_state.json](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/shared_state.json). This preserves the existing account metrics while updating the `latest_decision` message to `"AI Brain is processing market data..."`. This ensures the dashboard UI does not flash blank during generation cycles.

---

## 🔀 2. Stateful Regime Pre-Filtering & Switch Logic

The system is governed by a stateful regime matrix that dynamically guides the LLM brain. On each candle update, the orchestrator computes the suggested regime based on indicators, calendars, and configurations.

| Operating Regime | Description / Condition | Comments / Overrides |
| :--- | :--- | :--- |
| **`SNIPER_STRADDLE`** | CPI, FOMC, or NFP high-impact news event is scheduled within the window: `T-10m <= time <= T+3m`. | Bypasses standard pre-news blackout halts. |
| **`STANDBY`** | Pre-news blackout period: `-1 <= time_remaining_mins <= 15` (for non-straddle high-impact events). | AI is forced to return `HOLD` or `CLOSE`. No entries allowed. |
| **`NEWS_HUNTER`** | Post-news momentum window: `-15 <= time_remaining_mins < -1`. | Engages surprise-based (Actual vs Forecast) momentum breakout setups. |
| **`TREND_FOLLOWER`** | H1 Close, EMA20, and EMA50 trend direction matches M15 direction. | Bullish: `Close > EMA20 > EMA50`. Bearish: `Close < EMA20 < EMA50`. |
| **`RANGE_SNIPER`** | Disaligned timeframes or consolidation. | Default fallback regime. |

### Hysteresis Switch Lock
To prevent whipsawing and rapid state transitions, the orchestrator enforces a **15-Minute Hysteresis Lock** (`lock_active` check in [main.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/main.py)):
* Once a transition to a regime occurs, no other regime transition is approved for 15 minutes.
* **Bypass Exception**: The time-critical `SNIPER_STRADDLE` regime immediately bypasses the lock to ensure pending order placement exactly 3 minutes before news.

### Action-Regime Mismatch Valve
If a regime switch is blocked due to the active 15-minute hysteresis lock, but the LLM returns an order entry action (e.g. `BUY`, `SELL`) corresponding to the blocked regime, the orchestrator's **Action-Regime Mismatch Valve** intercepts the decision and overrides the action to `HOLD`. This prevents instant stop-out in mismatching locked regimes.

---

## 🏦 3. Dual-Slot Position Matrix Controller & Conflict Valve

To manage positions safely without manual locking interferences, the system divides open positions/orders per symbol into two distinct slots:

```
                  ┌──────────────────────────────┐
                  │      Dual-Slot Matrix        │
                  │         Controller           │
                  └──────────────┬───────────────┘
                                 │
                 ┌───────────────┴───────────────┐
                 ▼                               ▼
       ┌───────────────────┐           ┌───────────────────┐
       │     Core Slot     │           │  Satellite Slot   │
       │  (Long-Term Trend)│           │ (Short-Term Trades│
       │                   │           │ / News / Ranges)  │
       └───────────────────┘           └───────────────────┘
```

1. **Core Slot (Long-Term)**: Occupied by positions containing the comment `REGIME_TREND_FOLLOWER`.
2. **Satellite Slot (Short-Term)**: Occupied by positions/orders with comments containing `REGIME_NEWS_HUNTER`, `REGIME_RANGE_SNIPER`, or `REGIME_SNIPER_STRADDLE`.

### Capacity Guard & Override
* **Capacity Limit**: The system permits a maximum of **1 position/order** in the Core slot and **1 position/order** in the Satellite slot per symbol.
* If a trade entry is proposed for a slot that is already occupied, the **Position Lock Guard Override** forces the action to `HOLD`.

### The Conflict Valve (Hedging Protection)
If a Satellite trade is proposed in the **opposite** direction of an active Core position (e.g. Core Buy vs Satellite Sell):
* **Blocked**: If the Core position's Stop Loss has *not* secured break-even yet (i.e. `sl <= price_open` for BUY), the opposite Satellite trade is overridden to `HOLD`. This prevents hedging lockdowns and margin entrapment.
* **Allowed**: If the Core position's Stop Loss has already moved to or past its entry price (`sl >= price_open`), the opposite entry is permitted as the Core position is risk-free.
* **Pyramiding**: Proposing entries in the *same* direction (e.g. Core Buy + Satellite Buy) is always permitted.

---

## 🎯 4. News Sniper Straddle Strategy

The **News Sniper Straddle** is a high-impact news trading strategy implemented in [core/execution.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/core/execution.py#L251-L545).

### Execution Timeline & Mechanics

```
   T-3m                             T-0                    T+10m
────┼────────────────────────────────┼──────────────────────┼────► Time
    │                                │                      │
    ▼                                ▼                      ▼
Straddle Setup Triggered         News Released           Hard Expiration
- Clear Satellite runway         - Unfilled orders       - Purge unfilled
- Calculate ATR-offset             remain active         straddle pendings
- Place Buy/Sell Stop pendings                           to prevent late fill
- Safe-widening check
```

1. **Setup Trigger (T-3m)**: 
   Exactly 3 minutes (180s) before high-impact news matching configuration keywords (e.g., CPI, FOMC, NFP), the orchestrator triggers `setup_sniper_straddle` in [core/execution.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/core/execution.py#L251).
2. **Runway Clearing**:
   The engine automatically closes any active position and cancels any pending order in the **Satellite Slot** for that symbol, clearing the runway for straddle entries.
3. **Spread Widening Safeguard**:
   Checks the real-time spread. If `ask - bid > straddle_max_spread_pips` (e.g., 15 pips for Gold), the setup is aborted to prevent placing orders in illiquid, wide-spread conditions.
4. **ATR-Based Dynamic Offset with Safety Floor**:
   * Calculate offset distance: `Offset = ATR * STRADDLE_OFFSET_ATR_MULTIPLIER` (default 1.5x ATR).
   * Apply safety floor: `straddle_min_offset_pips` (e.g., 20.0 pips for Gold).
   * `Selected Offset = max(Offset, Min Floor)`.
5. **Simultaneous Order Placement**:
   Places a `BUY_STOP` pending order at `Ask + Selected Offset` and a `SELL_STOP` pending order at `Bid - Selected Offset`. Both contain `REGIME_SNIPER_STRADDLE` comments.
6. **Partial Fill Safety Trigger**:
   If one order is successfully placed but the other side fails or is rejected by the broker, the engine immediately cancels the active pending order to prevent single-sided exposure.
7. **T+10m Hard Expiration**:
   If any straddle order remains unfilled after 10 minutes (600s), the orchestrator's tick loop detects it and purges it to prevent late fills on market exhausts.

---

## 🧠 5. LLM Integration & Parser Resiliency

The system uses a **Dual-Brain LLM Integration** designed in [core/llm_brain.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/core/llm_brain.py) for structured trading decisions.

### Primary, Fallback, and Safety Lifecycles
```
┌─────────────────────────────────┐
│     Query Local LM Studio       │  (Port 1234, Qwen 35B)
└────────────────┬────────────────┘
                 │
        [Offline / Error?]
                 │
                 ▼
┌─────────────────────────────────┐
│     Fallback Gemini Cloud       │  (Official google-genai SDK)
└────────────────┬────────────────┘
                 │
        [Offline / Error?]
                 │
                 ▼
┌─────────────────────────────────┐
│   Ultimate Default Safety HOLD  │  (Hardcoded Pydantic fallback)
└─────────────────────────────────┘
```

### Parser Resiliency & Regex Fallback
1. **JSON Mode Compatibility**: If the local model does not support the `"response_format": {"type": "json_object"}` parameter (returning HTTP 400), the connector catches the warning and retries the query without the parameter.
2. **Strict Output Prompting**: Prompt rules require `<thinking>` Chain of Thought followed by raw JSON, keeping the `"reasoning"` field strictly under 25 words with single quotes instead of unescaped double quotes.
3. **Regex Parser Recovery**: If standard JSON decoding fails because of unescaped quotes, `_query_lm_studio` invokes a regex parser fallback (`re.search`) that isolates:
   * `"symbol"`
   * `"action"`
   * `"reasoning"` (anchored on confidence_score)
   * `"confidence_score"`
   * `"selected_regime"`
   * `"trigger_price"`
   * This successfully builds a valid `TradingDecision` model, preventing system halts from minor syntax deviations.

---

## 🛡️ 6. Risk Management & Execution Control

Risk management guidelines are applied before dispatching requests to MT5.

### Drawdown Circuit Breaker
* Evaluated during every iteration in `check_drawdown_guard`.
* If account floating drawdown `(balance - equity) / balance` exceeds **2.0%** (`MAX_DAILY_DRAWDOWN_PCT`):
  * Instantly sets `trading_halted = True`.
  * Logs an emergency record `🚨 HALT` to history.
  * Liquidates all open positions across all symbols and cancels all pending orders.
  * Blocks all subsequent trade proposals.

### Lot Sizing & Level Calculation
* **Risk Model**: Limits risk to **1%** per trade (`RISK_PCT_PER_TRADE = 0.01`).
* **ATR Volatility Sizing**:
  $$\text{Ticks in SL} = \frac{\text{ATR} \times \text{SL Multiplier}}{\text{Trade Tick Size}}$$
  $$\text{Risk Per Lot} = \text{Ticks in SL} \times \text{Trade Tick Value}$$
  $$\text{Base Lot Size} = \frac{\text{Account Balance} \times 0.01}{\text{Risk Per Lot}}$$
* **Compounding Lot Booster**:
  Calculates compounding steps: `compounding_steps = floor((equity - 10000.0) / 1000.0)`. Add `compounding_steps * 0.01` to the base lot size.
* **Sizing Safeguards**: Lots are clamped between `0.01` and `0.50` before rounding to the broker's step size.
* **Volatility Buffer Scaling**: If news momentum breakout is detected, SL/TP distances are scaled up by **1.5x** to cushion volatility, and lot sizes are scaled down proportionally to keep risk fixed at 1%.

### Holding Cooldown Limits
To prevent the LLM from making rapid, nervous close decisions immediately after opening, positions enforce a holding cooldown. Skipped only for drawdown emergency halts.
* `NEWS_HUNTER` position minimum hold: **60 seconds**
* `RANGE_SNIPER` position minimum hold: **120 seconds**
* Other regimes position minimum hold: **300 seconds**

---

## 🔤 7. Symbol Normalization Matrix

A key failure point in multi-broker MT5 systems is the inconsistency in symbol names (e.g. `GOLD` on XM Global vs `XAUUSD` on standard symbols).

* [config.py](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/config.py) lists normalized names under `SYMBOLS = ["XAUUSD", "USDJPY"]`.
* **State indicator Queries**: The system normalizes broker-specific symbol names back to configured keys before querying indicators in `market_state`. Looking up indicators under raw broker names (like `GOLD`) returns `0.0`, resulting in incorrect mock price fallbacks that trigger invalid stop errors (`Code 10016`).
* **Order Execution**: Standard config symbols are dynamically translated to broker equivalents (`GOLD`) using `_resolve_symbol` before querying positions or placing orders in MT5.

---

## 📂 8. Shared State Schema Blueprint

The structure of the [shared_state.json](file:///c:/Users/bhupa/.gemini/antigravity/scratch/mt5-harness/shared_state.json) schema:

```json
{
  "timestamp": "ISO-8601 Timestamp String",
  "account_info": {
    "balance": 10000.0,
    "equity": 10000.0,
    "drawdown": 0.0
  },
  "news_sniper_active": false,
  "active_straddle_orders": [],
  "daily_realized_pnl": 0.0,
  "daily_target": 50.0,
  "daily_target_achieved": false,
  "daily_deals": [],
  "extended_stats": {
    "total_trades": 0,
    "today_trades": 0,
    "today_pnl": 0.0,
    "avg_profit_per_day": 0.0
  },
  "current_market_state": {
    "timestamp": "ISO-8601 Timestamp",
    "ticks": {
      "XAUUSD": { "bid": 2320.5, "ask": 2320.68, "spread": 0.18, "time": 1719546000 }
    },
    "technical_indicators": {
      "XAUUSD": {
        "M5": { "datetime": "ISO-8601", "close": 2320.5, "ema_20": 2318.2, "ema_50": 2315.4, "rsi_14": 58.2, "atr_14": 1.2 }
      }
    },
    "upcoming_news": [],
    "open_positions": [],
    "pending_orders": [],
    "position_locks": {
      "XAUUSD": false,
      "XAUUSD_CORE": false,
      "XAUUSD_SATELLITE": false
    },
    "math_market_context": {}
  },
  "latest_decision": {
    "timestamp": "YYYY-MM-DD HH:MM:SS",
    "symbol": "XAUUSD",
    "action": "HOLD",
    "reasoning": "Brief description of confluence",
    "confidence_score": 0.85,
    "selected_regime": "STANDBY",
    "backend_used": "LM Studio"
  },
  "latest_raw_thinking": "<thinking>\nChain-of-thought analysis details...\n</thinking>",
  "last_decision": {},
  "circuit_breaker_status": {
    "trading_halted": false
  },
  "current_regime": "STANDBY",
  "last_regime_switch_time": 1719546000.0,
  "decision_history": [],
  "trade_history": [],
  "open_positions": [],
  "pending_orders": []
}
```

---

## 🗄️ 9. Data Harvester Layer & Training Logs

The harness implements an asynchronous, thread-pooled data logging layer that records high-quality execution contexts for offline LLM fine-tuning without blocking the real-time execution loop.

### Dataset Path
Saved to `golden_dataset.jsonl` (JSON Lines format) in the project workspace root.

### Data Harvester Schema
Each recorded line contains:
* **`timestamp`**: ISO-8601 creation string.
* **`input_context`**: A compressed dictionary slice containing:
  * `current_regime`
  * `account_info` (`balance`, `equity`)
  * `open_positions`
  * `upcoming_news`
  * `technical_indicators` matching the slice of time for standard symbols (`XAUUSD`, `USDJPY`).
* **`target_thinking`**: The raw, un-sanitized output inside `<thinking>...</thinking>` XML tags.
* **`target_output`**: The validated decision payload containing `symbol`, `action`, `reasoning`, and `confidence_score`.
* **`trade_outcome`**: Initialized as `null`. Updated automatically when the corresponding order ticket matches exit transactions with PnL, exit timestamps, and close prices.
* **`ticket`**: Internal execution ticket matching the open order ID.

### Resiliency Controls
* **Asynchronous Writes**: Executed in a thread-pool worker using `asyncio.to_thread` to isolate disc I/O operations and eliminate loop blocking.
* **Total Failure Isolation**: Wrapped in global try-except logging warnings. If disk writes or deal parser lookups fail, they never affect active trade executions or GUI telemetry.
* **Decoupling**: No logs are appended to `shared_state.json`, ensuring layout telemetry data remains compact and fast to load.
