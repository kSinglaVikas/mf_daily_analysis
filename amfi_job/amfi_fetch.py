import logging
from time import sleep
import requests
from .config import Config


logger = logging.getLogger(__name__)


class DataNotAvailableError(Exception):
    """Raised when data is not available for a specific date (404 error)"""
    pass

# Retry for 3 times with 2 minutes delay, but handle 404 specially
def fetch_nav_text(cfg: Config):
    for attempt in range(3):
        logger.debug("Fetching AMFI NAV data (attempt %d)", attempt + 1)
        try:
            resp = requests.get(cfg.amfi_nav_url, timeout=120)
            if resp.status_code == 404:
                logger.info("No AMFI NAV data available for this date (HTTP 404)")
                raise DataNotAvailableError("No data available for this date")
            resp.raise_for_status()
            return resp.text  # Return text content for TXT file
        except DataNotAvailableError:
            # Don't retry for 404 errors, just re-raise
            raise
        except requests.RequestException as e:
            if attempt < 2:  # Don't sleep after the last attempt
                logger.warning("AMFI NAV fetch attempt %d failed: %s. Retrying in 1 minute.", attempt + 1, e)
                sleep(60)  # Wait for 1 minute before retrying
            else:
                raise RuntimeError("Failed to fetch NAV text after 3 attempts") from e
