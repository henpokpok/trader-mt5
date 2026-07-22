import time
import logging
from typing import List, Dict, Any

logger = logging.getLogger("mt5_harness.news_fetcher")


class NewsFetcher:
    """
    Asynchronous news event fetcher. Implements high-impact economic calendar
    events (CPI, NFP, rate decisions) that count down dynamically over time.
    """

    def __init__(self):
        # Establish base mock scheduled times relative to current instantiation time
        now = time.time()
        self._events = [
            {
                "currency": "USD",
                "event_name": "Non-Farm Employment Change (NFP)",
                "scheduled_epoch": now + 25 * 60,  # 25 mins from now
                "impact_level": "HIGH",
                "forecast": "180K",
                "previous": "175K",
                "mock_actual": "220K",
            },
            {
                "currency": "USD",
                "event_name": "CPI m/m",
                "scheduled_epoch": now + 75 * 60,  # 1 hr 15 mins from now
                "impact_level": "HIGH",
                "forecast": "0.3%",
                "previous": "0.2%",
                "mock_actual": "0.4%",
            },
            {
                "currency": "JPY",
                "event_name": "BOJ Policy Rate Decision",
                "scheduled_epoch": now + 150 * 60,  # 2 hrs 30 mins from now
                "impact_level": "HIGH",
                "forecast": "0.10%",
                "previous": "0.10%",
                "mock_actual": "0.25%",
            },
            {
                "currency": "USD",
                "event_name": "FOMC Press Conference",
                "scheduled_epoch": now + 320 * 60,  # 5 hrs 20 mins from now
                "impact_level": "HIGH",
                "forecast": "5.50%",
                "previous": "5.50%",
                "mock_actual": "5.50%",
            },
        ]

    async def fetch_upcoming_events(self) -> List[Dict[str, Any]]:
        """
        Fetches high-impact economic events and dynamically updates
        the remaining time in minutes, supporting past events.
        """
        now = time.time()
        active_events = []

        for event in self._events:
            time_remaining_secs = event["scheduled_epoch"] - now
            time_remaining_mins = int(time_remaining_secs / 60)

            # Include events in the future or that occurred within the last 15 minutes
            if time_remaining_mins >= -15:
                actual_val = event["mock_actual"] if time_remaining_mins <= 0 else None
                active_events.append(
                    {
                        "currency": event["currency"],
                        "event_name": event["event_name"],
                        "time_remaining_mins": time_remaining_mins,
                        "scheduled_epoch": event["scheduled_epoch"],
                        "impact_level": event["impact_level"],
                        "forecast": event.get("forecast"),
                        "previous": event.get("previous"),
                        "actual": actual_val,
                    }
                )

        logger.debug(f"Fetched {len(active_events)} active upcoming news events.")
        return active_events
