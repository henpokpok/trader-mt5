# ⚡ Antigravity MT5 Harness — Local AI Algorithmic Trading Framework

![Python](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python)
![MetaTrader 5](https://img.shields.io/badge/MetaTrader-5-0066CC?style=for-the-badge)
![Local AI](https://img.shields.io/badge/Local%20AI-LM%20Studio%20Qwen%2035B-FF6F00?style=for-the-badge)
![Fallback AI](https://img.shields.io/badge/Fallback%20AI-Gemini%20Cloud-8E75B2?style=for-the-badge&logo=google)
![Dashboard](https://img.shields.io/badge/Dashboard-Real--time%20HUD-00C7B7?style=for-the-badge)
![License](https://img.shields.io/badge/Copyright-henpokpok-red?style=for-the-badge)

> An advanced, low-latency algorithmic trading harness that pairs a MetaTrader 5 terminal with local LLM decision-making (LM Studio Qwen 35B), cloud fallback intelligence, real-time risk management controls, an economic calendar news sniper, and a live HTTP visual dashboard HUD.

<p align="center">
  <img src="dashboard_app/dashboard_hud_preview.png" alt="Antigravity MT5 Harness - Real-Time Visual Dashboard HUD" width="100%" />
</p>

### 🖥️ Real-Time Visual Dashboard HUD Features
- 💰 **The War Chest**: Real-time account balance ($10,199.10), floating equity, max drawdown gauge (0.46%), daily profit target progress, and live open positions matrix (XAUUSD / USDJPY).
- 🧠 **The Tactical Core & Live Thinking Console**: Streams real-time Chain-of-Thought reasoning text directly from the Local AI Processor (LM Studio Qwen 35B) analyzing technical indicators (M5/M15 EMAs, RSI, ATR), current operating regime (`REGIME: STANDBY`), and macro catalyst countdowns (BOJ Policy Rate Decision, FOMC).
- ⚔️ **Weapon Loadout Array**: Displays active asset profiles and trapping slot allocations for GOLD (XAUUSD) and USDJPY.
- 📋 **Audit Trails & Confluence Matrices**: Includes collapsible drawers for technical confluence indicators, historical thought timelines, and system execution audit logs.

---

## 🏗️ System Architecture & Subsystems

The harness operates via decoupled micro-modules communicating through native MetaTrader 5 C-APIs and a serialized state engine (`shared_state.json`):

```
┌────────────────────────────────────────────────────────────────────────┐
│                        ANTIGRAVITY MT5 HARNESS                         │
├────────────────────────────────────────────────────────────────────────┤
│                                                                        │
│   [ Economic Calendar ] ────┐                                          │
│   (CPI, NFP, BOJ, FOMC)     │                                          │
│                             ▼                                          │
│   [ Indicators & Ticks ] ──> [ The Orchestrator ] ──> [ Conflict Valve ]
│   (EMA, RSI, ATR14)         (main.py Engine)         (Risk & Drawdown) │
│                                    │                             │     │
│                                    ▼                             ▼     │
│                         [ Local LLM Brain ]         [ MT5 Execution ]  │
│                         (LM Studio Qwen 35B)        (ATR SL/TP Orders) │
│                                    │                             │     │
│                                    └──────────────┬──────────────┘     │
│                                                   ▼                    │
│                                     [ Real-Time Visual HUD ]           │
│                                     (dashboard_server.py)              │
│                                                                        │
└────────────────────────────────────────────────────────────────────────┘
```

### Key Subsystems:
* 🧠 **Local LLM Brain ([core/llm_brain.py](core/llm_brain.py))**: Executes local inference via LM Studio (Qwen 35B) with automatic regex JSON repair fallbacks and seamless cloud Gemini fallback when local models are unavailable.
* ⚡ **The Orchestrator ([main.py](main.py))**: Aggregates tick data, multi-timeframe candle rates (M5, M15, H1), technical indicators (EMA20, EMA50, RSI14, ATR14), and macro calendar events into a unified market state.
* 🎯 **News Sniper Straddle Engine ([core/execution.py](core/execution.py))**: Automatically deploys a dual pending Stop Order matrix around high-impact macro announcements (NFP, CPI, FOMC) with ATR-calculated offsets.
* 🛡️ **Conflict Valve & Risk Limits**: Enforces strict daily drawdown limits (2%), position slot capacities, and symbol key normalization to prevent broker code 10016 errors.
* 📊 **Real-Time Visual Dashboard HUD ([dashboard_server.py](dashboard_server.py))**: Serves an interactive HTTP monitoring dashboard for real-time equity tracking, open positions, and LLM reasoning logs.

---

## ⚡ Core Operational Regimes

The harness dynamically switches execution rules based on market volatility and calendar countdowns:

1. **`SNIPER_STRADDLE`**: Activated before high-impact economic releases (CPI, NFP). Deploys high-probability dual pending straddle orders.
2. **`STANDBY`**: Active during pre-news blackout windows. Restricts AI actions to `HOLD` or `CLOSE` to protect equity.
3. **`NEWS_HUNTER`**: Active during post-news surprise-based breakouts.
4. **`TREND_FOLLOWER`**: Active when H1 and M15 trends align.
5. **`RANGE_SNIPER`**: Active during trend disalignment or consolidation phases.

---

## 🛠️ Resiliency & Fallback Features

- 🔄 **LM Studio 400 Bad Request Fallback**: Automatically catches un-supported schema parameter constraints in local LLM engines and retries seamlessly without interruption.
- 🧩 **Chain-of-Thought Regex Repair**: Automatically extracts structured parameter fields from Chain-of-Thought reasoning logs if JSON formatting contains unescaped characters.
- 🌐 **Dual-Model Redundancy**: Seamlessly routes prompt payloads to Gemini Cloud if local LM Studio experiences hardware timeouts.

---

## 🚀 Getting Started

### Prerequisites

- Windows Host Machine with **MetaTrader 5 Terminal** installed.
- Python 3.10 or higher.
- [LM Studio](https://lmstudio.ai/) running locally with Qwen 35B (or Ollama/local OpenAI-compatible server).

### Installation & Setup

1. **Clone the repository**:
   ```bash
   git clone https://github.com/henpokpok/mt5-harness.git
   cd mt5-harness
   ```

2. **Install Python Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

3. **Configure Environment Variables**:
   Copy `.env.example` to `.env`:
   ```bash
   cp .env.example .env
   ```
   Provide your MT5 credentials and API endpoints:
   ```env
   MT5_LOGIN=your_account_number
   MT5_PASSWORD=your_password
   MT5_SERVER=your_broker_server
   LM_STUDIO_URL=http://127.0.0.1:1234/v1
   GEMINI_API_KEY=your_gemini_api_key_here
   ```

4. **Launch the Orchestrator Engine**:
   ```bash
   python main.py
   ```

5. **Launch the Visual Dashboard HUD**:
   ```bash
   python dashboard_server.py
   ```
   Open `http://localhost:8080` in your browser.

---

## ⚠️ Financial Disclaimer

> **DISCLAIMER:** This software is published solely for educational, research, and technical evaluation purposes. It does NOT constitute financial, investment, or trading advice. Algorithmic trading carries significant financial risk. The author assumes no responsibility for any trading losses incurred through the use of this framework.

---

### 📜 Copyright & Portfolio Viewing Notice
© 2026 henpokpok. All rights reserved.

This repository and source code are published strictly for portfolio viewing and evaluation purposes. 
Unauthorized copying, reproduction, distribution, or commercial use of any part of this project is strictly prohibited.
