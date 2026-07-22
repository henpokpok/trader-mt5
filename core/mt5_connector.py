import asyncio
import logging
from config import (
    MT5_LOGIN,
    MT5_PASSWORD,
    MT5_SERVER,
    MT5_PATH,
    CONNECTION_RETRIES,
    RETRY_DELAY_SECS,
    HAS_MT5,
    MT5_LOCK,
)

logger = logging.getLogger("mt5_harness.connector")

if HAS_MT5:
    import MetaTrader5 as mt5
else:
    mt5 = None


class MT5Connector:
    """
    Manages the lifecycle of the MetaTrader 5 connection.
    Uses asyncio.to_thread to wrap synchronous, blocking MT5 API calls
    to prevent event loop blocking.
    """

    def __init__(self):
        self.connected = False

    async def initialize(self) -> bool:
        """
        Initializes the connection to the MT5 terminal with retries.
        """
        for attempt in range(1, CONNECTION_RETRIES + 1):
            logger.info(f"Connecting to MT5 (Attempt {attempt}/{CONNECTION_RETRIES})...")
            success = await asyncio.to_thread(self._initialize_sync)
            if success:
                self.connected = True
                logger.info("Successfully connected to MetaTrader 5 terminal.")
                return True

            logger.warning(
                f"Connection attempt {attempt} failed. Retrying in {RETRY_DELAY_SECS} seconds..."
            )
            if attempt < CONNECTION_RETRIES:
                await asyncio.sleep(RETRY_DELAY_SECS)

        logger.error("All connection attempts to MetaTrader 5 failed.")
        return False

    def _initialize_sync(self) -> bool:
        """
        Synchronous execution of MT5 initialization.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                logger.info("[MOCK] Initializing mock MT5 connection.")
                return True

            init_args = {}
            if MT5_PATH:
                init_args["path"] = MT5_PATH
            if MT5_LOGIN:
                init_args["login"] = MT5_LOGIN
            if MT5_PASSWORD:
                init_args["password"] = MT5_PASSWORD
            if MT5_SERVER:
                init_args["server"] = MT5_SERVER

            try:
                success = mt5.initialize(**init_args)
                if not success:
                    err = mt5.last_error()
                    logger.error(
                        f"mt5.initialize failed. Code: {err[0]}, Description: {err[1]}"
                    )
                    return False

                # Verify connection by fetching terminal info
                info = mt5.terminal_info()
                if info is None:
                    err = mt5.last_error()
                    logger.error(
                        f"Connection verification failed. Code: {err[0]}, Description: {err[1]}"
                    )
                    return False

                logger.info(
                    f"MT5 Terminal Info - Company: {info.company}, Name: {info.name}, Connected: {info.connected}"
                )
                return True
            except Exception as e:
                logger.exception(f"Unexpected error during MT5 initialization: {e}")
                return False

    async def shutdown(self) -> None:
        """
        Closes the connection to the MT5 terminal cleanly.
        """
        logger.info("Shutting down MT5 connection...")
        await asyncio.to_thread(self._shutdown_sync)
        self.connected = False
        logger.info("MT5 connection shutdown complete.")

    def _shutdown_sync(self) -> None:
        """
        Synchronous execution of MT5 shutdown.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                logger.info("[MOCK] Shutting down mock MT5 connection.")
                return

            try:
                mt5.shutdown()
            except Exception as e:
                logger.exception(f"Error during MT5 shutdown: {e}")

    async def check_connection(self) -> bool:
        """
        Checks the current connection status of the MT5 terminal.
        """
        return await asyncio.to_thread(self._check_connection_sync)

    def _check_connection_sync(self) -> bool:
        """
        Synchronous check of MT5 connection health.
        """
        with MT5_LOCK:
            if not HAS_MT5:
                return self.connected

            try:
                info = mt5.terminal_info()
                if info is None:
                    err = mt5.last_error()
                    logger.warning(
                        f"Failed to fetch terminal info for health check. Code: {err[0]}, Description: {err[1]}"
                    )
                    return False
                return bool(info.connected)
            except Exception as e:
                logger.exception(f"Error during MT5 connection check: {e}")
                return False
