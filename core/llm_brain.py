import asyncio
import json
import logging
import os
import urllib.request
from typing import Dict, Any, Optional, Literal
from pydantic import BaseModel, Field

import config
from config import LM_STUDIO_URL, LM_STUDIO_MODEL, GEMINI_API_KEY, GEMINI_MODEL

logger = logging.getLogger("mt5_harness.llm_brain")

# Ensure google-genai is loaded safely
try:
    from google import genai
    from google.genai import types
    HAS_GENAI_SDK = True
except ImportError:
    HAS_GENAI_SDK = False
    logger.warning("google-genai SDK is not installed. Gemini fallback will be unavailable.")


class TradingDecision(BaseModel):
    """
    Structured Pydantic model enforcing the strict schema format of the trading decision.
    """
    symbol: Literal["XAUUSD", "USDJPY", "GOLD", "ALL", "NONE"] = Field(
        ..., description="The symbol this decision applies to. Use XAUUSD, USDJPY, or GOLD for specific actions, ALL to close everything, or NONE for HOLD."
    )
    action: Literal["BUY", "SELL", "HOLD", "CLOSE", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"] = Field(
        ..., description="The trading action to execute. Must be BUY, SELL, HOLD, CLOSE, BUY_LIMIT, SELL_LIMIT, BUY_STOP, or SELL_STOP."
    )
    reasoning: str = Field(
        ..., description="A concise 1-2 sentence explanation of the technical/news confluence."
    )
    confidence_score: float = Field(
        ..., description="Confidence score of the decision between 0.0 and 1.0."
    )
    selected_regime: Literal["NEWS_HUNTER", "RANGE_SNIPER", "TREND_FOLLOWER", "STANDBY"] = Field(
        default="STANDBY",
        description="The active trading regime selected for the execution of this decision."
    )
    trigger_price: Optional[float] = Field(
        default=None,
        description="The target trigger price for pending stop/limit orders. Required only for pending order actions."
    )


SYSTEM_PROMPT = """CRITICAL REQUIREMENT: You must START your response directly with the opening `<thinking>` XML tag. Absolutely NO introductory text, NO conversational filler, NO meta-commentary, and NO internal planning tokens before the `<thinking>` tag. Do NOT copy, repeat, or summarize these instructions. If you output any text before the tag, the system parsing pipe will crash.

You are an elite institutional gold and FX prop trader. You operate with absolute discipline.
Before you output the final JSON trade decision, you MUST execute a rigorous Chain of Thought analysis inside a `<thinking>` XML block. 

Strictly follow this 4-step thinking format inside `<thinking>`:
Phase 1 [News & Shock]: Analyze the actual vs forecast data deviation. Determine USD directionality impacts.
Phase 2 [Structure & Levels]: Check if the current price is near daily high/low or psychological key barriers. Avoid chasing exhaustion moves.
Phase 3 [Technical Confluence]: Check EMA separation and RSI over-extension across M5/M15 timeframes.
Phase 4 [Regime Selection]: Choose the safest operating regime based on Phase 1-3 facts.

Example Output Format:
<thinking>
Phase 1: NFP actual came in at 220K vs 180K forecast. This is a massive positive surprise for USD. According to Inverse USD rules, this is strongly bearish for GOLD.
Phase 2: Price is currently dropping fast but has not yet hit the daily major support at 2310. There is room to move.
Phase 3: M5 Price has just crossed below EMA20 and EMA50 with strong momentum. RSI is at 42, not yet oversold. Confluence supports a short entry.
Phase 4: Market environment matches NEWS_HUNTER due to active post-news window (-5 mins elapsed). Setting regime to NEWS_HUNTER with an expanded 1.5x ATR protection.
</thinking>

{
  "selected_regime": "NEWS_HUNTER",
  "action": "SELL_STOP",
  "symbol": "XAUUSD",
  "confidence_score": 0.92,
  "reasoning": "News Momentum Breakout: Short entry proposed below daily support.",
  "trigger_price": 2309.50
}

CRITICAL CONSTRAINTS:
1. Do NOT let the 'reasoning' field in the JSON output exceed 25 words. It must be strictly under 25 words.
2. Do NOT use unescaped double quotes (") inside the 'reasoning' string. Use single quotes (') instead if quoting.
3. Output ONLY the `<thinking>` XML block followed by the raw JSON object. No other text.
4. Allowed actions: BUY, SELL, HOLD, CLOSE, BUY_LIMIT, SELL_LIMIT, BUY_STOP, SELL_STOP. Include 'trigger_price' only for limit/stop actions.
"""

import re

def _extract_field_regex(field: str, text: str) -> Optional[str]:
    # Matches "field" : "value" (supporting escaped quotes)
    pattern = r'"' + re.escape(field) + r'"\s*:\s*"(.*?[^\\])"'
    match = re.search(pattern, text, re.DOTALL | re.IGNORECASE)
    if match:
        val = match.group(1)
        return val.replace('\\"', '"').replace("\\'", "'")
    # Fallback for numbers or boolean/null without quotes
    pattern_raw = r'"' + re.escape(field) + r'"\s*:\s*([0-9.-]+|true|false|null)'
    match_raw = re.search(pattern_raw, text, re.IGNORECASE)
    if match_raw:
        val = match_raw.group(1)
        return None if val == "null" else val
    return None


class LLMBrain:
    """
    Dual-Brain LLM execution interface. 
    Queries local LM Studio as the primary brain, falls back to Gemini Cloud, 
    and uses a local default HOLD as the ultimate safety.
    """

    def __init__(self):
        # Initialize Gemini Client if key is provided and SDK is available
        self.gemini_client = None
        # Check environment or config
        self.api_key = GEMINI_API_KEY or os.getenv("GEMINI_API_KEY", "")
        self.last_backend_used = "Offline"
        self.latest_raw_thinking = ""
        
        if HAS_GENAI_SDK and self.api_key:
            try:
                self.gemini_client = genai.Client(api_key=self.api_key)
                logger.info("Gemini Cloud client successfully initialized.")
            except Exception as e:
                logger.error(f"Failed to initialize Gemini Client: {e}")
        else:
            logger.warning("Gemini Cloud client is not configured (missing key or SDK).")

    async def get_decision(self, market_state: Dict[str, Any]) -> TradingDecision:
        """
        Asynchronously fetches a validated trading decision.
        """
        # 1. Primary Attempt: Local LM Studio
        try:
            logger.info("Attempting local LM Studio query...")
            decision = await self._query_lm_studio(market_state)
            if decision:
                logger.info(f"Local LM Studio decision obtained: {decision.action} ({decision.confidence_score})")
                self.last_backend_used = "LM Studio"
                return decision
        except Exception as e:
            logger.warning(f"LM Studio query failed or offline: {type(e).__name__}: {e}")

        # 2. Fallback Attempt: Gemini Cloud
        if self.gemini_client:
            try:
                logger.info("LM Studio unavailable. Falling back to Gemini Cloud API...")
                decision = await self._query_gemini(market_state)
                if decision:
                    logger.info(f"Gemini Cloud decision obtained: {decision.action} ({decision.confidence_score})")
                    self.last_backend_used = "Gemini Cloud"
                    return decision
            except Exception as e:
                logger.error(f"Gemini Cloud fallback failed: {e}")
        else:
            logger.warning("Gemini Cloud fallback is unavailable (not configured).")

        # 3. Ultimate Safety Fallback
        logger.critical("All LLM brains failed or timed out. Triggering default safety HOLD.")
        self.last_backend_used = "Safety Fallback"
        self.latest_raw_thinking = "<thinking>\n[All LLM backends failed or timed out. Triggering default safety HOLD. No thinking generated.]\n</thinking>"
        return TradingDecision(
            symbol="NONE",
            action="HOLD",
            reasoning="All LLM backends failed. System safety fallback.",
            confidence_score=0.0,
            selected_regime="STANDBY"
        )

    async def _query_lm_studio(self, market_state: Dict[str, Any]) -> Optional[TradingDecision]:
        """
        Queries LM Studio's local server using standard urllib wrapped in asyncio.to_thread.
        """
        base_url = LM_STUDIO_URL.rstrip('/')
        url_comp = f"{base_url}/completions"
        url_models = f"{base_url}/models"
        headers = {"Content-Type": "application/json"}
        
        # 1. Dynamically query loaded models to get correct model ID
        model_name = LM_STUDIO_MODEL  # default from config; overridden by live /v1/models if reachable
        try:
            # Run model discovery in thread pool
            models_res = await asyncio.to_thread(self._send_get_request, url_models, timeout=2.0)
            models_data = json.loads(models_res)
            if "data" in models_data and len(models_data["data"]) > 0:
                model_name = models_data["data"][0]["id"]
                logger.debug(f"Detected active local model name: {model_name}")
        except Exception as e:
            logger.warning(f"Could not auto-detect local model name: {e}. Defaulting to 'local-model'.")

        # Construct raw ChatML completions prompt with absolute seed text
        raw_prompt = (
            f"<|im_start|>system\n{SYSTEM_PROMPT}<|im_end|>\n"
            f"<|im_start|>user\nCurrent Consolidated Market State:\n{json.dumps(market_state, indent=2)}<|im_end|>\n"
            f"<|im_start|>assistant\n<thinking>\nPhase 1 [News & Shock]:"
        )
        
        payload = {
            "model": model_name,
            "prompt": raw_prompt,
            "temperature": 0.1,
            "max_tokens": 1000,
            "response_format": {"type": "json_object"}
        }

        # 2. Query in a separate worker thread with 120.0s timeout to allow 35B model generation
        import urllib.error
        try:
            response_str = await asyncio.to_thread(self._send_post_request, url_comp, headers, payload, timeout=120.0)
        except urllib.error.HTTPError as e:
            if e.code == 400 and "response_format" in payload:
                logger.warning(f"LM Studio completions failed with HTTP 400 (likely due to response_format constraint). Retrying without JSON mode constraint...")
                payload_fallback = payload.copy()
                payload_fallback.pop("response_format", None)
                response_str = await asyncio.to_thread(self._send_post_request, url_comp, headers, payload_fallback, timeout=120.0)
            else:
                raise e
        
        # Parse OpenAI completions response format
        response_data = json.loads(response_str)
        generated_text = response_data["choices"][0]["text"]
        message_content = f"<thinking>\nPhase 1 [News & Shock]:" + generated_text
        logger.debug(f"Combined LM Studio completions response: {message_content[:500]}")

        # Extract and save the raw thinking block
        thinking_block = ""
        if "<think>" in message_content:
            start_idx = message_content.find("<think>")
            end_idx = message_content.find("</think>")
            if end_idx != -1:
                thinking_block = message_content[start_idx:end_idx + len("</think>")]
            else:
                thinking_block = message_content[start_idx:]
        elif "<thinking>" in message_content:
            start_idx = message_content.find("<thinking>")
            end_idx = message_content.find("</thinking>")
            if end_idx != -1:
                thinking_block = message_content[start_idx:end_idx + len("</thinking>")]
            else:
                thinking_block = message_content[start_idx:]
        else:
            # If no tags exist but there is text before the first JSON brace, treat it as thinking
            brace_start = message_content.find("{")
            if brace_start > 0:
                thinking_block = f"<thinking>\n{message_content[:brace_start].strip()}\n</thinking>"
            else:
                thinking_block = "<thinking>\n[No raw thinking block detected in model output.]\n</thinking>"

        self.latest_raw_thinking = thinking_block

        # 3. Strip Qwen3 <think>...</think> or <thinking>...</thinking> reasoning block (emitted before JSON)
        clean_content = message_content.strip()
        if "<think>" in clean_content:
            think_end = clean_content.find("</think>")
            if think_end != -1:
                clean_content = clean_content[think_end + len("</think>"):].strip()
                logger.debug("Stripped <think> block from model output.")
        elif "<thinking>" in clean_content:
            think_end = clean_content.find("</thinking>")
            if think_end != -1:
                clean_content = clean_content[think_end + len("</thinking>"):].strip()
                logger.debug("Stripped <thinking> block from model output.")

        # 4. Strip markdown backticks if the model wrapped output in a code fence
        if clean_content.startswith("```"):
            lines = clean_content.splitlines()
            lines = lines[1:]  # drop opening ```json or ```
            if lines and lines[-1].startswith("```"):
                lines = lines[:-1]  # drop closing ```
            clean_content = "\n".join(lines).strip()

        # 5. Extract the JSON object by finding the outermost { ... } braces
        #    This guards against any residual leading/trailing text.
        brace_start = clean_content.find("{")
        brace_end = clean_content.rfind("}")
        if brace_start != -1 and brace_end != -1 and brace_end > brace_start:
            clean_content = clean_content[brace_start:brace_end + 1]

        logger.debug(f"Cleaned content for Pydantic: {clean_content}")

        # Parse and validate with Pydantic
        try:
            decision = TradingDecision.model_validate_json(clean_content)
            return decision
        except Exception as pydantic_err:
            logger.warning(f"Pydantic validation failed. Attempting regex extraction fallback... Error: {pydantic_err}")
            try:
                sym_str = _extract_field_regex("symbol", clean_content)
                act_str = _extract_field_regex("action", clean_content)
                reason = _extract_field_regex("reasoning", clean_content)
                conf_str = _extract_field_regex("confidence_score", clean_content)
                regime_str = _extract_field_regex("selected_regime", clean_content)
                trig_str = _extract_field_regex("trigger_price", clean_content)

                sym = sym_str.strip().upper() if sym_str else None
                act = act_str.strip().upper() if act_str else None
                conf = float(conf_str.strip()) if conf_str else None
                regime = regime_str.strip().upper() if regime_str else "STANDBY"
                trig = float(trig_str.strip()) if trig_str else None

                if regime not in ["NEWS_HUNTER", "RANGE_SNIPER", "TREND_FOLLOWER", "STANDBY"]:
                    regime = "STANDBY"

                if sym and act and reason and conf is not None:
                    allowed_actions = ["BUY", "SELL", "HOLD", "CLOSE", "BUY_LIMIT", "SELL_LIMIT", "BUY_STOP", "SELL_STOP"]
                    if sym in ["XAUUSD", "USDJPY", "GOLD", "ALL", "NONE"] and act in allowed_actions:
                        decision = TradingDecision(
                            symbol=sym,
                            action=act,
                            reasoning=reason,
                            confidence_score=conf,
                            selected_regime=regime,
                            trigger_price=trig
                        )
                        logger.info(f"Successfully recovered TradingDecision via regex fallback: {decision}")
                        return decision
            except Exception as regex_err:
                logger.error(f"Regex fallback failed: {regex_err}")
            
            logger.error(f"Pydantic validation failed for content:\n{clean_content}\nError: {pydantic_err}")
            raise pydantic_err

    async def _query_gemini(self, market_state: Dict[str, Any]) -> Optional[TradingDecision]:
        """
        Queries Gemini API using the official SDK with structured schema validation.
        """
        if not self.gemini_client:
            return None

        contents = f"Current Consolidated Market State:\n{json.dumps(market_state, indent=2)}"

        # Call the async Gemini generation API
        response = await self.gemini_client.aio.models.generate_content(
            model=GEMINI_MODEL,
            contents=contents,
            config=types.GenerateContentConfig(
                system_instruction=SYSTEM_PROMPT,
                response_mime_type="application/json",
                response_schema=TradingDecision,
                temperature=0.1,
            )
        )
        
        raw_text = response.text
        self.latest_raw_thinking = "<thinking>\n[Gemini Cloud API Mode: Structured JSON response returned directly without chain-of-thought block.]\n</thinking>"
        # Validate response text against schema
        decision = TradingDecision.model_validate_json(raw_text)
        return decision

    def _send_post_request(self, url: str, headers: Dict[str, str], payload: Dict[str, Any], timeout: float) -> str:
        """
        Synchronous POST request handler using built-in urllib.
        """
        import urllib.error
        data_bytes = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(url, data=data_bytes, headers=headers, method="POST")
        
        try:
            with urllib.request.urlopen(req, timeout=timeout) as response:
                return response.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            try:
                err_body = e.read().decode("utf-8")
                logger.error(f"HTTPError {e.code} response body: {err_body}")
            except Exception:
                pass
            raise e

    def _send_get_request(self, url: str, timeout: float) -> str:
        """
        Synchronous GET request handler using built-in urllib.
        """
        req = urllib.request.Request(url, method="GET")
        with urllib.request.urlopen(req, timeout=timeout) as response:
            return response.read().decode("utf-8")
