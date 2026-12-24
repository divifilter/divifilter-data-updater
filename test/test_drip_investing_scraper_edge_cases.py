import os
import runpy
import unittest
import warnings
from unittest.mock import patch, MagicMock

from divifilter_data_updater import drip_investing_scraper
from divifilter_data_updater.drip_investing_scraper import DripInvestingScraper

SESSION = 'divifilter_data_updater.drip_investing_scraper.requests.Session'
LINK_SUFFIX = "-dividend-history-calculator-returns/"


def _response(html="", status_code=200):
    response = MagicMock(status_code=status_code, content=html.encode('utf-8'))
    if status_code >= 400:
        response.raise_for_status.side_effect = Exception(f"HTTP {status_code}")
    return response


def _page(*symbols):
    return _response("".join(f'<a href="/stocks/{s.lower()}{LINK_SUFFIX}">{s}</a>' for s in symbols))


def _rows(*rows):
    return "".join(f'<div class="data-row"><span class="data-label">{label}</span>'
                   f'<span class="data-value">{value}</span></div>' for label, value in rows)


class TestStocksUrlOverride(unittest.TestCase):

    def test_default_urls(self):
        scraper = DripInvestingScraper()
        self.assertEqual(scraper.STOCKS_URL, "https://www.dripinvesting.org/stocks/")
        self.assertEqual(scraper.BASE_URL, "https://www.dripinvesting.org")

    @patch(SESSION)
    def test_override_is_used_for_pages_and_relative_links(self, mock_session):
        get = mock_session.return_value.get
        get.side_effect = [_page("JNJ"), _page()]
        tickers = DripInvestingScraper(stocks_url="http://mirror.test/list/").get_tickers()
        self.assertEqual([c.args[0] for c in get.call_args_list],
                         ["http://mirror.test/list/", "http://mirror.test/list/?stocks_page=2"])
        self.assertEqual(tickers, [{"symbol": "JNJ", "url": f"http://mirror.test/stocks/jnj{LINK_SUFFIX}"}])


@patch(SESSION)
class TestGetTickersPagination(unittest.TestCase):

    def _symbols(self):
        return [ticker["symbol"] for ticker in DripInvestingScraper().get_tickers()]

    def test_collects_all_pages_without_duplicates(self, mock_session):
        mock_session.return_value.get.side_effect = [_page("JNJ", "KO"), _page("KO", "PEP"), _page("JNJ", "KO")]
        self.assertEqual(self._symbols(), ["JNJ", "KO", "PEP"])

    def test_404_ends_pagination(self, mock_session):
        mock_session.return_value.get.side_effect = [_page("JNJ"), _response(status_code=404)]
        self.assertEqual(self._symbols(), ["JNJ"])

    def test_first_page_without_stocks_stops(self, mock_session):
        mock_session.return_value.get.side_effect = [_response("<html>maintenance</html>")]
        self.assertEqual(self._symbols(), [])

    def test_failure_on_any_page_raises(self, mock_session):
        for pages in ([], [_page(*(f"A{chr(ord('A') + number)}" for number in range(26)))]):
            for failure, message in ((_response(status_code=500), "HTTP 500"), (Exception("network down"), "network down")):
                with self.subTest(pages=len(pages), failure=message):
                    mock_session.return_value.get.side_effect = pages + [failure]
                    with self.assertRaisesRegex(Exception, message):
                        self._symbols()

    def test_never_ending_pagination_fails_at_the_safety_limit(self, mock_session):
        pages = [_page(f"A{chr(ord('A') + number)}") for number in range(25)]
        get = mock_session.return_value.get
        get.side_effect = pages
        with self.assertRaisesRegex(RuntimeError, "safety limit"):
            self._symbols()
        self.assertEqual(get.call_count, 20)

    def test_only_ticker_links_are_collected(self, mock_session):
        mock_session.return_value.get.side_effect = [_response(
            f'<a href="/stocks/jnj{LINK_SUFFIX}">Johnson</a>'
            f'<a href="/stocks/toolong{LINK_SUFFIX}">TOOLONG</a>'
            f'<a href="/stocks/empty{LINK_SUFFIX}"></a>'
            '<a href="/about/">ABOUT</a>'
        ), _page()]
        self.assertEqual(self._symbols(), [])

    def test_all_link_styles_become_absolute(self, mock_session):
        mock_session.return_value.get.side_effect = [_response(
            f'<a href="/stocks/jnj{LINK_SUFFIX}">JNJ</a>'
            f'<a href="stocks/ko{LINK_SUFFIX}">KO</a>'
            f'<a href="https://other.test/pep{LINK_SUFFIX}">PEP</a>'
        ), _page()]
        self.assertEqual([ticker["url"] for ticker in DripInvestingScraper().get_tickers()], [
            f"https://www.dripinvesting.org/stocks/jnj{LINK_SUFFIX}",
            f"https://www.dripinvesting.org/stocks/ko{LINK_SUFFIX}",
            f"https://other.test/pep{LINK_SUFFIX}",
        ])


@patch(SESSION)
class TestGetStockDataEdgeCases(unittest.TestCase):

    def _scrape(self, mock_session, response):
        mock_session.return_value.get.side_effect = [response]
        return DripInvestingScraper().get_stock_data({"symbol": "JNJ", "url": "http://test/jnj"})

    def test_missing_page_returns_none(self, mock_session):
        self.assertIsNone(self._scrape(mock_session, _response(status_code=404)))

    def test_failures_raise(self, mock_session):
        for response, message in ((_response(status_code=503), "503"), (Exception("network down"), "network down")):
            with self.subTest(message=message), self.assertRaisesRegex(Exception, message):
                self._scrape(mock_session, response)

    def test_labels_are_mapped_to_db_columns(self, mock_session):
        data = self._scrape(mock_session, _response(_rows(
            ("Payouts/Year", "4"), ("High (52W)", "$160.5"), ("Low (52W)", "$120.25"),
            ("Fair Value (Blended)", "$140"), ("FV (Blended) %", "-3.5%"),
            ("TTR 1Y - With Specials", "11%"), ("TTR 3Y - With Specials", "33%"), ("Some New Label", "kept"),
        )))
        expected = {"Payouts/ Year": "4", "High": 160.5, "Low": 120.25, "Fair Value": 140.0, "FV %": -3.5,
                    "TTR 1Y": 11.0, "TTR 3Y": 33.0, "Some New Label": "kept"}
        self.assertEqual({key: data[key] for key in expected}, expected)
        for raw_label in ("Payouts/Year", "High (52W)", "Low (52W)", "Fair Value (Blended)", "FV (Blended) %"):
            self.assertNotIn(raw_label, data)

    def test_ttr_with_specials_wins_in_any_order(self, mock_session):
        with_specials = [("TTR 1Y - With Specials", "11%"), ("TTR 3Y - With Specials", "33%")]
        no_specials = [("TTR 1Y - No Specials", "1%"), ("TTR 3Y - No Specials", "3%")]
        for rows, expected in ((with_specials + no_specials, (11.0, 33.0)),
                               (no_specials + with_specials, (11.0, 33.0)),
                               (no_specials, (1.0, 3.0))):
            with self.subTest(rows=rows):
                data = self._scrape(mock_session, _response(_rows(*rows)))
                self.assertEqual((data["TTR 1Y"], data["TTR 3Y"]), expected)

    def test_page_without_data_has_all_essential_columns_empty(self, mock_session):
        for html in ("<html></html>", '<span class="years-tag">New</span>',
                     '<div class="data-row"><span class="data-label">Price</span></div>'):
            with self.subTest(html=html):
                data = self._scrape(mock_session, _response(html))
                self.assertEqual(data.pop("Symbol"), "JNJ")
                self.assertIn("Price", data)
                self.assertIn("No Years", data)
                self.assertEqual(set(data.values()), {None})


@patch('builtins.print')
@patch(SESSION)
class TestManualRun(unittest.TestCase):

    def _run(self):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            runpy.run_path(os.path.abspath(drip_investing_scraper.__file__), run_name="__main__")

    def test_prints_the_first_stock(self, mock_session, mock_print):
        mock_session.return_value.get.side_effect = [_page("JNJ", "KO"), _page(), _response(_rows(("Price", "$150")))]
        self._run()
        self.assertEqual(mock_print.call_args_list[0].args, ("Found 2 tickers",))
        self.assertEqual(mock_print.call_args.args[1]["Price"], 150.0)

    def test_nothing_found(self, mock_session, mock_print):
        mock_session.return_value.get.side_effect = [_page()]
        self._run()
        mock_print.assert_called_once_with("Found 0 tickers")


if __name__ == '__main__':
    unittest.main()
