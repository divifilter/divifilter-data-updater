import unittest
from unittest.mock import patch, MagicMock
from divifilter_data_updater.drip_investing_scraper import DripInvestingScraper, ScrapeResult
from divifilter_data_updater.helper_functions import clean_numeric_value


class TestDripInvestingScraper(unittest.TestCase):

    def test_clean_numeric_value(self):
        scraper = DripInvestingScraper()
        
        # Test percentage
        self.assertEqual(clean_numeric_value('2.49%'), 2.49)
        
        # Test dollar amount
        self.assertEqual(clean_numeric_value('$150.00'), 150.0)
        
        # Test with commas and M suffix (M is a magnitude suffix and must be scaled)
        self.assertEqual(clean_numeric_value('$34,005.3M'), 34005300000.0)
        
        # Test with x suffix (for P/E ratios)
        self.assertEqual(clean_numeric_value('40.8x'), 40.8)
        
        # Test N/A values
        self.assertIsNone(clean_numeric_value('N/A'))
        self.assertIsNone(clean_numeric_value(None))
        self.assertIsNone(clean_numeric_value(''))
        self.assertIsNone(clean_numeric_value('-'))

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_get_tickers(self, mock_session):
        # Mock HTML response
        mock_html = '''
        <html>
            <a href="/stocks/jnj-dividend-history-calculator-returns/">JNJ</a>
            <a href="/stocks/pep-dividend-history-calculator-returns/">PEP</a>
            <a href="/stocks/ko-dividend-history-calculator-returns/">KO</a>
        </html>
        '''
        
        mock_response = MagicMock()
        mock_response.content = mock_html.encode('utf-8')
        mock_response.status_code = 200
        mock_session.return_value.get.return_value = mock_response
        
        scraper = DripInvestingScraper()
        tickers = scraper.get_tickers()
        
        self.assertEqual(len(tickers), 3)
        self.assertEqual(tickers[0]['symbol'], 'JNJ')
        self.assertTrue('dividend-history-calculator-returns' in tickers[0]['url'])

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_get_dataset_version_parses_updated_gmt(self, mock_session):
        mock_response = MagicMock()
        mock_response.text = '<script type="application/json">{"showSorting":true,"updated_gmt":"2026-06-24 03:09:53"}</script>'
        mock_response.status_code = 200
        mock_session.return_value.get.return_value = mock_response

        scraper = DripInvestingScraper()
        self.assertEqual(scraper.get_dataset_version(), "2026-06-24 03:09:53")

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_get_dataset_version_returns_none_when_absent(self, mock_session):
        mock_response = MagicMock()
        mock_response.text = '<html>no version marker here</html>'
        mock_response.status_code = 200
        mock_session.return_value.get.return_value = mock_response

        scraper = DripInvestingScraper()
        self.assertIsNone(scraper.get_dataset_version())

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_get_dataset_version_returns_none_on_fetch_error(self, mock_session):
        mock_session.return_value.get.side_effect = Exception("network down")

        scraper = DripInvestingScraper()
        self.assertIsNone(scraper.get_dataset_version())

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_get_stock_data(self, mock_session):
        # Mock HTML response for a stock page
        mock_html = '''
        <html>
            <span class="years-tag">63 Years</span>
            <div class="data-row">
                <span class="data-label">Company</span>
                <span class="data-value">Johnson & Johnson</span>
            </div>
            <div class="data-row">
                <span class="data-label">Sector</span>
                <span class="data-value">Healthcare</span>
            </div>
            <div class="data-row">
                <span class="data-label">Price</span>
                <span class="data-value">$209.04</span>
            </div>
            <div class="data-row">
                <span class="data-label">Div Yield</span>
                <span class="data-value">2.49%</span>
            </div>
            <div class="data-row">
                <span class="data-label">DGR 5Y</span>
                <span class="data-value">5.2%</span>
            </div>
            <div class="data-row">
                <span class="data-label">P/E</span>
                <span class="data-value">40.8x</span>
            </div>
        </html>
        '''
        
        mock_response = MagicMock()
        mock_response.content = mock_html.encode('utf-8')
        mock_response.status_code = 200
        mock_session.return_value.get.return_value = mock_response
        
        scraper = DripInvestingScraper()
        stock_info = {'symbol': 'JNJ', 'url': 'https://www.dripinvesting.org/stocks/jnj-dividend-history-calculator-returns/'}
        data = scraper.get_stock_data(stock_info)
        
        self.assertIsNotNone(data)
        self.assertEqual(data['Symbol'], 'JNJ')
        self.assertEqual(data['Company'], 'Johnson & Johnson')
        self.assertEqual(data['Sector'], 'Healthcare')
        
        # Verify numeric fields are converted to float
        self.assertEqual(data['Price'], 209.04)
        self.assertIsInstance(data['Price'], float)
        
        self.assertEqual(data['Div Yield'], 2.49)
        self.assertIsInstance(data['Div Yield'], float)
        
        self.assertEqual(data['DGR 5Y'], 5.2)
        self.assertIsInstance(data['DGR 5Y'], float)
        
        self.assertEqual(data['P/E'], 40.8)
        self.assertIsInstance(data['P/E'], float)
        
        self.assertEqual(data['No Years'], 63)
        self.assertIsInstance(data['No Years'], float) # Note: clean_numeric_value returns float


class TestScrapeAllData(unittest.TestCase):

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_all_succeed(self, mock_session):
        scraper = DripInvestingScraper(max_workers=2)
        tickers = [
            {"symbol": "AAPL", "url": "http://example.com/aapl"},
            {"symbol": "MSFT", "url": "http://example.com/msft"},
        ]
        with patch.object(scraper, 'get_tickers', return_value=tickers), \
             patch.object(scraper, 'get_stock_data', side_effect=[
                 {"Symbol": "AAPL", "Price": 150.0},
                 {"Symbol": "MSFT", "Price": 300.0},
             ]):
            result = scraper.scrape_all_data()
            self.assertEqual([stock["Symbol"] for stock in result.stocks], ["AAPL", "MSFT"])
            self.assertEqual((result.failed, result.not_found), ([], []))

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_some_failures(self, mock_session):
        scraper = DripInvestingScraper(max_workers=2)
        tickers = [
            {"symbol": "AAPL", "url": "http://example.com/aapl"},
            {"symbol": "BAD", "url": "http://example.com/bad"},
            {"symbol": "GONE", "url": "http://example.com/gone"},
            {"symbol": "MSFT", "url": "http://example.com/msft"},
        ]
        outcomes = {"AAPL": {"Symbol": "AAPL"}, "BAD": Exception("network down"), "GONE": None, "MSFT": {"Symbol": "MSFT"}}

        def get_stock_data(ticker_info):
            outcome = outcomes[ticker_info["symbol"]]
            if isinstance(outcome, Exception):
                raise outcome
            return outcome

        with patch.object(scraper, 'get_tickers', return_value=tickers), \
             patch.object(scraper, 'get_stock_data', side_effect=get_stock_data):
            self.assertEqual(scraper.scrape_all_data(), ScrapeResult(
                stocks=[{"Symbol": "AAPL"}, {"Symbol": "MSFT"}], failed=["BAD"], not_found=["GONE"]))

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_all_failures(self, mock_session):
        scraper = DripInvestingScraper(max_workers=2)
        tickers = [
            {"symbol": "BAD1", "url": "http://example.com/bad1"},
            {"symbol": "BAD2", "url": "http://example.com/bad2"},
        ]
        with patch.object(scraper, 'get_tickers', return_value=tickers), \
             patch.object(scraper, 'get_stock_data', side_effect=Exception("network down")):
            self.assertEqual(scraper.scrape_all_data(), ScrapeResult(stocks=[], failed=["BAD1", "BAD2"], not_found=[]))

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_incomplete_ticker_list_fails_the_scrape(self, mock_session):
        scraper = DripInvestingScraper(max_workers=2)
        with patch.object(scraper, 'get_tickers', side_effect=Exception("page 3 failed")), \
             patch.object(scraper, 'get_stock_data') as mock_get_data:
            with self.assertRaisesRegex(Exception, "page 3 failed"):
                scraper.scrape_all_data()
            mock_get_data.assert_not_called()

    @patch('divifilter_data_updater.drip_investing_scraper.requests.Session')
    def test_no_tickers(self, mock_session):
        scraper = DripInvestingScraper(max_workers=2)
        with patch.object(scraper, 'get_tickers', return_value=[]), \
             patch.object(scraper, 'get_stock_data') as mock_get_data:
            self.assertEqual(scraper.scrape_all_data(), ScrapeResult(stocks=[], failed=[], not_found=[]))
            mock_get_data.assert_not_called()


if __name__ == '__main__':
    unittest.main()

