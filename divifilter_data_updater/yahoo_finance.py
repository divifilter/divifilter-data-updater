from __future__ import annotations

import yfinance as yf
from retrying import retry
from yfinance.exceptions import YFRateLimitError
from datetime import datetime, timezone
import requests
import logging
import json
from divifilter_data_updater.helper_functions import clean_numeric_value

logger = logging.getLogger(__name__)

# A ticker Yahoo always has data for, used to tell "no data for this ticker" from "Yahoo is refusing us"
CANARY_TICKER = "AAPL"


def _raise_if_rate_limited():
    """
    yfinance 1.7+ hides a rate-limited (429) crumb fetch and returns an empty .info instead of raising, so if even the
    canary ticker has no price raise the error ourselves to trigger the retry
    """
    if not (yf.Ticker(CANARY_TICKER).info or {}).get("currentPrice"):
        raise YFRateLimitError()


@retry(wait_exponential_multiplier=1000, wait_exponential_max=10000, stop_max_attempt_number=10)
def get_yahoo_finance_data_for_tickers_tuple(tickers_tuple: tuple) -> tuple[datetime, dict]:
    """
    Takes a tuple of tickers and returns the relevant data for them from yahoo_finance, have to use tuple because of
    caching hating lists

    :param tickers_tuple: the tuple of tickers you want the data for

    :return yahoo_finance_query_date_time: the date and time in UTC yahoo finance was queried at
    :return filtered_radar_dict: A dict including all data for tickers requested
    """

    filtered_radar_dict = {}
    tickers = yf.Tickers(list(tickers_tuple))

    for stock_ticker in tickers_tuple:
        wanted_stock_dict = {
            "Price": "currentPrice",
            "Low": "fiftyTwoWeekLow",
            "High": "fiftyTwoWeekHigh",
            "P/BV": "priceToBook",
            "Payout Ratio": "payoutRatio"
        }
        filtered_radar_dict[stock_ticker] = {}
        for wanted_stock_key, wanted_stock_value in wanted_stock_dict.items():
            try:
                filtered_radar_dict[stock_ticker][wanted_stock_key] = \
                    tickers.tickers[stock_ticker.upper()].info[wanted_stock_value]
            # this is ugly but yahoo finance does not like dots in the stock names and replace them inconsistently
            except KeyError:
                dot_ticker = yf.Ticker(stock_ticker.replace(".", "-"))
                try:
                    filtered_radar_dict[stock_ticker][wanted_stock_key] = dot_ticker.info[wanted_stock_value]
                except KeyError:
                    dot_ticker = yf.Ticker(stock_ticker.replace(".", ""))
                    try:
                        filtered_radar_dict[stock_ticker][wanted_stock_key] = dot_ticker.info[wanted_stock_value]
                    except KeyError:
                        logger.debug("Yahoo has no %s for %s", wanted_stock_value, stock_ticker)

            except (AttributeError, TypeError, requests.exceptions.HTTPError,
                    json.decoder.JSONDecodeError) as e:
                logger.debug("Yahoo lookup failed for %s.%s: %s", stock_ticker, wanted_stock_value, e)
            
            # Clean numeric values
            if wanted_stock_key in filtered_radar_dict[stock_ticker]:
                raw_value = filtered_radar_dict[stock_ticker][wanted_stock_key]
                # Yahoo returns payoutRatio as a fraction (0.65); drip scrape stores it as a percent (65.0).
                # Normalize to percent before cleaning so rounding preserves precision.
                if wanted_stock_key == "Payout Ratio" and raw_value is not None:
                    try:
                        raw_value = float(raw_value) * 100
                    except (ValueError, TypeError):
                        pass
                filtered_radar_dict[stock_ticker][wanted_stock_key] = clean_numeric_value(raw_value)

        if not filtered_radar_dict[stock_ticker]:
            _raise_if_rate_limited()
    yahoo_finance_query_date_time = datetime.now(timezone.utc)
    return yahoo_finance_query_date_time, filtered_radar_dict


def get_yahoo_finance_data_for_tickers_list(tickers_list: list) -> tuple[datetime, dict]:
    """
    A wrapper for get_yahoo_finance_data_for_tickers_tuple, only difference is it takes a list and turns it to tuple as
    an ugly but simple workaround for cache not liking lists

    :param tickers_list: the list of tickers you want the data for

    :return yahoo_finance_query_date_time: the date and time in UTC yahoo finance was queried at
    :return filtered_radar_dict: A dict including all data for tickers requested
    """

    return get_yahoo_finance_data_for_tickers_tuple(tuple(tickers_list))


def disable_yahoo_logs():
    logger = logging.getLogger('yfinance')
    logger.disabled = True
    logger.propagate = False
