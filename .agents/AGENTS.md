# Project Rules & Customizations

This file dictates guidelines and rules that coding agents MUST follow when editing this codebase.

## 1. Symbol Normalization Integrity
* **LLM Input Key Alignment**: Always translate MT5 broker-specific symbols (e.g. `GOLD`) to standard config symbols (e.g. `XAUUSD`) in the snapshot passed to the LLM. 
* **State indicator Queries**: Always translate LLM output symbols (which could be configured standard symbols or broker aliases) back to standard config symbol names before looking up indicator data or ticks in `market_state`. Looking up unresolved broker aliases will return `0.0` and trigger incorrect fallback pricing.
* **Order Execution**: Translate standard config symbols to broker-specific symbols dynamically before querying or closing positions via MT5 APIs.

## 2. LLM Prompt & Format Robustness
* **Reasoning Constraint**: Always keep constraints restricting `reasoning` output to under 25 words in the system prompt. Do not let reasoning models monologue as it exhausts token limits and truncates output JSON.
* **JSON Recovery**: Maintain the fallback regex parser block in `core/llm_brain.py` to gracefully handle double quote escaping nuances in local models.
* **JSON Mode Compatibility**: Always wrap API payload creations (using `"response_format"`) in try-except blocks to retry without JSON mode parameters if local servers return 400 Bad Request.

## 3. Storage & State Bridges
* **Atomic Writes**: Always write to `shared_state.json` atomically using temporary file writes and `os.replace` to prevent race conditions or blank-outs during dashboard UI reads.
