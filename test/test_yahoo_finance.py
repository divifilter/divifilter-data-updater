import unittest
import logging
from unittest.mock import patch, MagicMock
from datetime import datetime
from divifilter_data_updater.yahoo_finance import (
    get_yahoo_finance_data_for_tickers_tuple,
    get_yahoo_finance_data_for_tickers_list,
    disable_yahoo_logs,
)


class TestYahooFinance(unittest.TestCase):

    @patch('divifilter_data_updater.yahoo_finance.yf.Tickers')
    def test_get_yahoo_finance_data_for_tickers_tuple(self, mock_tickers):
        # Mock the yfinance response
        mock_ticker_pg = MagicMock()
        mock_ticker_pg.info = {
            'currentPrice': 150.0,
            'fiftyTwoWeekLow': 120.0,
            'fiftyTwoWeekHigh': 160.0,
            'priceToBook': 5.5,
            'payoutRatio': 0.65
        }
        
        mock_ticker_scl = MagicMock()
        mock_ticker_scl.info = {
            'currentPrice': 75.0,
            'fiftyTwoWeekLow': 60.0,
            'fiftyTwoWeekHigh': 80.0,
            'priceToBook': 3.2,
            'payoutRatio': 0.45
        }
        
        mock_tickers_instance = MagicMock()
        mock_tickers_instance.tickers = {
            'PG': mock_ticker_pg,
            'SCL': mock_ticker_scl
        }
        mock_tickers.return_value = mock_tickers_instance
        
        # Test with valid tickers
        time_reply, reply = get_yahoo_finance_data_for_tickers_tuple(("PG", "SCL"))
        
        self.assertIsInstance(time_reply, datetime)
        self.assertIsInstance(reply, dict)
        self.assertIn("PG", reply)
        self.assertIn("SCL", reply)
        self.assertEqual(reply["PG"]["Price"], 150.0)
        self.assertEqual(reply["SCL"]["Price"], 75.0)

    @patch('divifilter_data_updater.yahoo_finance.yf.Tickers')
    def test_get_yahoo_finance_data_for_tickers_list(self, mock_tickers):
        # Mock the yfinance response
        mock_ticker_pg = MagicMock()
        mock_ticker_pg.info = {
            'currentPrice': 150.0,
            'fiftyTwoWeekLow': 120.0,
            'fiftyTwoWeekHigh': 160.0,
            'priceToBook': 5.5,
            'payoutRatio': 0.65
        }
        
        mock_ticker_scl = MagicMock()
        mock_ticker_scl.info = {
            'currentPrice': 75.0,
            'fiftyTwoWeekLow': 60.0,
            'fiftyTwoWeekHigh': 80.0,
            'priceToBook': 3.2,
            'payoutRatio': 0.45
        }
        
        mock_tickers_instance = MagicMock()
        mock_tickers_instance.tickers = {
            'PG': mock_ticker_pg,
            'SCL': mock_ticker_scl
        }
        mock_tickers.return_value = mock_tickers_instance
        
        # Test with valid tickers
        time_reply, reply = get_yahoo_finance_data_for_tickers_list(["PG", "SCL"])
        
        self.assertIsInstance(time_reply, datetime)
        self.assertIsInstance(reply, dict)
        self.assertIn("PG", reply)
        self.assertIn("SCL", reply)
        self.assertEqual(reply["PG"]["Price"], 150.0)
        self.assertEqual(reply["SCL"]["Price"], 75.0)

    @patch('divifilter_data_updater.yahoo_finance.yf.Tickers')
    def test_payout_ratio_preserves_precision(self, mock_tickers):
        # Yahoo returns payoutRatio as a fraction; we need the *100 conversion
        # to happen before rounding so 0.6523 becomes 65.23, not 65.0.
        mock_ticker = MagicMock()
        mock_ticker.info = {
            'currentPrice': 10.0,
            'fiftyTwoWeekLow': 5.0,
            'fiftyTwoWeekHigh': 15.0,
            'priceToBook': 1.0,
            'payoutRatio': 0.6523,
        }
        mock_tickers_instance = MagicMock()
        mock_tickers_instance.tickers = {'PG': mock_ticker}
        mock_tickers.return_value = mock_tickers_instance

        _, reply = get_yahoo_finance_data_for_tickers_tuple(("PG",))
        self.assertEqual(reply["PG"]["Payout Ratio"], 65.23)

    @patch('retrying.time.sleep')
    @patch('divifilter_data_updater.yahoo_finance.yf.Ticker')
    @patch('divifilter_data_updater.yahoo_finance.yf.Tickers')
    def test_empty_info_retries_when_rate_limited(self, mock_tickers, mock_ticker, _mock_sleep):
        # First attempt: every .info is empty, canary included. Second attempt: Yahoo answers again.
        good_info = {
            'currentPrice': 10.0,
            'fiftyTwoWeekLow': 5.0,
            'fiftyTwoWeekHigh': 15.0,
            'priceToBook': 1.0,
            'payoutRatio': 0.5,
        }
        mock_ticker.return_value.info = {}
        mock_tickers.side_effect = [
            MagicMock(tickers={'PG': MagicMock(info={})}),
            MagicMock(tickers={'PG': MagicMock(info=good_info)}),
        ]

        _, reply = get_yahoo_finance_data_for_tickers_tuple(("PG",))
        self.assertEqual(mock_tickers.call_count, 2)
        self.assertEqual(reply["PG"]["Price"], 10.0)

    @patch('divifilter_data_updater.yahoo_finance.yf.Ticker')
    @patch('divifilter_data_updater.yahoo_finance.yf.Tickers')
    def test_unknown_ticker_does_not_retry(self, mock_tickers, mock_ticker):
        # The ticker has no data but the canary does, so this isn't rate limiting
        mock_ticker.side_effect = lambda t: MagicMock(info={'currentPrice': 200.0} if t == "AAPL" else {})
        mock_tickers.return_value.tickers = {'NOPE': MagicMock(info={})}

        _, reply = get_yahoo_finance_data_for_tickers_tuple(("NOPE",))
        self.assertEqual(mock_tickers.call_count, 1)
        self.assertEqual(reply, {"NOPE": {}})

    def test_disable_yahoo_logs(self):
        # Test that disable_yahoo_logs doesn't raise an error
        disable_yahoo_logs()
        logger = logging.getLogger('yfinance')
        self.assertTrue(logger.disabled)

