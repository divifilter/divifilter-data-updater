"""
Runs the real SQL against a real MySQL, which the mocked tests can't check. The CI sets TEST_MYSQL_URI to an empty
throwaway database. The tables in it are dropped by these tests, so never point it at a database you want to keep.
"""
import os
import unittest
from datetime import datetime
from unittest.mock import patch, MagicMock

import pandas as pd
from sqlalchemy import inspect
from yfinance.exceptions import YFRateLimitError

from divifilter_data_updater import divifilter_data_updater_runner as runner
from divifilter_data_updater.db_functions import MysqlConnection
from divifilter_data_updater.helper_functions import get_current_datetime_string, radar_dict_to_table

TEST_MYSQL_URI = os.getenv("TEST_MYSQL_URI")


def _table(**prices):
    return radar_dict_to_table({
        symbol: {"Symbol": symbol, "Company": symbol + " Inc", "No Years": 10.0, "Price": price, "FV %": -1.5}
        for symbol, price in prices.items()
    })


@unittest.skipUnless(TEST_MYSQL_URI, "TEST_MYSQL_URI is not set")
class MysqlTestCase(unittest.TestCase):

    def setUp(self):
        self.db = MysqlConnection(TEST_MYSQL_URI)
        self.addCleanup(self.db.close)
        for table in ("dividend_data_table", "dividend_data_table_staging", "dividend_update_times"):
            self.db.run_sql_query(f"DROP TABLE IF EXISTS `{table}`")

    def _prices(self):
        # end the current snapshot, as the table is updated through a different connection
        self.db.conn.rollback()
        return dict(tuple(row) for row in self.db.run_sql_query("SELECT Symbol, Price FROM dividend_data_table"))

    def _tables(self):
        return set(inspect(self.db.engine).get_table_names())


class TestMysqlIntegration(MysqlTestCase):

    def test_first_run_creates_the_table(self):
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0, MSFT=300.0))
        self.assertEqual(self._prices(), {"AAPL": 150.0, "MSFT": 300.0})
        self.assertEqual(self._tables(), {"dividend_data_table"})
        self.assertEqual(sorted(self.db.get_tickers_from_db()), ["AAPL", "MSFT"])

    def test_next_run_updates_adds_and_removes_stocks(self):
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0, MSFT=300.0))
        self.db.update_data_table_from_data_frame(_table(AAPL=155.5, KO=60.0))
        self.assertEqual(self._prices(), {"AAPL": 155.5, "KO": 60.0})
        self.assertEqual(self._tables(), {"dividend_data_table"})

    def test_kept_stocks_are_not_removed(self):
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0, MSFT=300.0, KO=60.0))
        # a column the scrape doesn't have
        self.db.add_column_to_table("dividend_data_table", "Price Change")
        self.db.run_sql_query("UPDATE dividend_data_table SET `Price Change` = 'up'")
        self.db.update_data_table_from_data_frame(_table(AAPL=155.5), keep_symbols=["MSFT", "NOT-IN-THE-TABLE"])
        self.assertEqual(self._prices(), {"AAPL": 155.5, "MSFT": 300.0})
        self.assertEqual([tuple(row) for row in self.db.run_sql_query(
            "SELECT Company, `No Years`, `FV %`, `Price Change` FROM dividend_data_table WHERE Symbol = 'MSFT'")],
            [("MSFT Inc", 10, -1.5, "up")])

    def test_new_column_is_added_to_the_existing_table(self):
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0))
        table = _table(AAPL=150.0)
        table["Brand New"] = "value"
        self.db.update_data_table_from_data_frame(table)
        self.assertTrue(self.db.column_exists("dividend_data_table", "Brand New"))
        self.db.conn.rollback()
        self.assertEqual(self.db.run_sql_query("SELECT `Brand New` FROM dividend_data_table")[0][0], "value")

    def test_legacy_table_without_primary_key_is_replaced(self):
        self.db.run_sql_query("CREATE TABLE dividend_data_table (Symbol VARCHAR(32), Price FLOAT)")
        self.db.run_sql_query("INSERT INTO dividend_data_table VALUES ('AAPL', 1), ('AAPL', 2)")
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0))
        self.assertEqual(self._prices(), {"AAPL": 150.0})
        primary_key = inspect(self.db.engine).get_pk_constraint("dividend_data_table")
        self.assertEqual(primary_key["constrained_columns"], ["Symbol"])

    def test_kept_stocks_survive_replacing_a_legacy_table(self):
        self.db.run_sql_query("CREATE TABLE dividend_data_table (Symbol VARCHAR(32), Price FLOAT)")
        self.db.run_sql_query("INSERT INTO dividend_data_table VALUES ('AAPL', 1), ('KO', 60), ('KO', 60), ('OLD', 5)")
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0), keep_symbols=["KO"])
        self.assertEqual(self._prices(), {"AAPL": 150.0, "KO": 60.0})

    def test_yahoo_enrichment_only_overwrites_usable_values(self):
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0, MSFT=300.0, KO=60.0))
        self.db.update_data_table((datetime.now(), {
            "AAPL": {"Price": 155.5, "P/BV": 5.5, "Payout Ratio": 65.0},
            "MSFT": {"Price": None, "P/BV": float("nan"), "Payout Ratio": 10.0},
            "KO": {},
            "UNKNOWN": {"Price": 1.0},
        }))
        self.assertEqual(self._prices(), {"AAPL": 155.5, "MSFT": 300.0, "KO": 60.0})
        rows = self.db.run_sql_query("SELECT Symbol, `P/BV`, `Payout Ratio` FROM dividend_data_table ORDER BY Symbol")
        self.assertEqual([(symbol, pbv and float(pbv), payout and float(payout)) for symbol, pbv, payout in rows],
                         [("AAPL", 5.5, 65.0), ("KO", None, None), ("MSFT", None, 10.0)])

    def test_enrichment_creates_a_missing_table(self):
        self.assertEqual(self.db.get_tickers_from_db(), [])
        self.db.update_data_table((datetime.now(), {}))
        self.assertTrue(self.db.column_exists("dividend_data_table", "Payout Ratio"))
        self.assertEqual(self.db.get_tickers_from_db(), [])

    def test_scrape_after_enrichment_created_the_table(self):
        self.db.update_data_table((datetime.now(), {}))
        self.db.update_data_table_from_data_frame(_table(AAPL=150.0))
        self.assertEqual(self._prices(), {"AAPL": 150.0})

    def test_update_times_round_trip(self):
        self.assertEqual(self.db.check_db_update_dates(), {})
        self.db.update_metadata_table({"radar_file": "2026-01-01 00:00:00", "drip_updated_gmt": "v1"})
        self.db.update_metadata_table({"radar_file": get_current_datetime_string()})
        self.assertEqual(self.db.check_db_update_dates()["drip_updated_gmt"], "v1")
        self.assertLess(self.db.get_update_age_seconds("radar_file"), 60)

    def test_missing_values_are_stored_as_null(self):
        table = _table(AAPL=150.0, MSFT=300.0)
        table.loc["AAPL", "Price"] = None
        self.assertTrue(pd.isna(table.loc["AAPL", "Price"]))
        self.db.update_data_table_from_data_frame(table)
        self.assertEqual(self._prices(), {"AAPL": None, "MSFT": 300.0})


class _Site:
    """A fake DripInvesting.org, which serves two stocks per list page."""
    URL = "http://drip.test/stocks/"

    def __init__(self, version, **prices):
        self.version = version
        self.prices = prices
        self.broken = {}  # list page number or symbol -> status code

    def get(self, url, **_kwargs):
        if url.endswith("-returns/"):
            symbol = url.split("/")[-2].split("-")[0]
            return self._response(self.broken.get(symbol), '<div class="data-row"><span class="data-label">Price</span>'
                                  f'<span class="data-value">${self.prices[symbol]}</span></div>')
        page = int(url.partition("?stocks_page=")[2] or 1)
        symbols = list(self.prices)[(page - 1) * 2:page * 2]
        return self._response(self.broken.get(page), f'<script>{{"updated_gmt":"{self.version}"}}</script>' + "".join(
            f'<a href="/stocks/{symbol}-dividend-history-calculator-returns/">{symbol}</a>' for symbol in symbols))

    @staticmethod
    def _response(status_code, html):
        response = MagicMock(status_code=status_code or 200, text=html, content=html.encode())
        if status_code:
            response.raise_for_status.side_effect = Exception(f"HTTP {status_code}")
        return response


class TestRunnerWithMysql(MysqlTestCase):
    """Runs whole cycles of the main loop, only the websites are fake."""

    def setUp(self):
        super().setUp()
        self.addCleanup(runner._stop_event.clear)
        self.site = _Site("v1", AAPL=150.0, MSFT=300.0, KO=60.0, PEP=170.0)
        self._cycle()
        self.assertEqual(self._prices(), self.site.prices)
        self.assertEqual(self._version(), "v1")

    def _version(self):
        return self.db.check_db_update_dates().get("drip_updated_gmt")

    def _cycle(self, yahoo=None):
        config = {"mysql_uri": TEST_MYSQL_URI, "dividend_radar_download_url": _Site.URL, "disable_yahoo_logs": False,
                  "scrape_yahoo_finance": yahoo is not None, "max_random_delay_seconds": 0, "scrape_max_workers": 2,
                  "scrape_min_expected_tickers": 1}
        runner._stop_event.clear()
        with patch.object(runner, "read_configurations", return_value=config), \
                patch.object(runner, "write_heartbeat"), patch.object(runner.signal, "signal"), \
                patch.object(runner, "random_delay", side_effect=lambda *_a, **_k: runner._stop_event.set()), \
                patch.object(runner, "get_yahoo_finance_data_for_tickers_list", side_effect=yahoo), \
                patch("divifilter_data_updater.drip_investing_scraper.requests.Session") as session:
            session.return_value.get.side_effect = self.site.get
            runner.init()
        self.db.conn.rollback()

    def test_failed_list_page_changes_nothing_until_it_works_again(self):
        self.site = _Site("v2", AAPL=151.0, MSFT=301.0, KO=61.0)
        self.site.broken = {2: 503}
        self._cycle()
        self.assertEqual(self._prices(), {"AAPL": 150.0, "MSFT": 300.0, "KO": 60.0, "PEP": 170.0})
        self.assertEqual(self._version(), "v1")

        self.site.broken = {}
        self._cycle()
        self.assertEqual(self._prices(), {"AAPL": 151.0, "MSFT": 301.0, "KO": 61.0})
        self.assertEqual(self._version(), "v2")

    def test_failed_stock_keeps_its_row_until_it_works_again(self):
        self.site = _Site("v2", AAPL=151.0, MSFT=301.0, KO=61.0)
        self.site.broken = {"KO": 503}
        self._cycle()
        # PEP isn't listed anymore, so unlike KO it is removed
        self.assertEqual(self._prices(), {"AAPL": 151.0, "MSFT": 301.0, "KO": 60.0})
        self.assertEqual(self._version(), "v1")

        self.site.broken = {}
        self._cycle()
        self.assertEqual(self._prices(), {"AAPL": 151.0, "MSFT": 301.0, "KO": 61.0})
        self.assertEqual(self._version(), "v2")

    def test_listed_stock_without_a_page_keeps_its_row(self):
        self.site = _Site("v2", AAPL=151.0, MSFT=301.0, KO=61.0)
        self.site.broken = {"KO": 404}
        self._cycle()
        self.assertEqual(self._prices(), {"AAPL": 151.0, "MSFT": 301.0, "KO": 60.0})
        self.assertEqual(self._version(), "v2")

    def test_404_list_page_ends_the_list(self):
        self.site = _Site("v2", AAPL=151.0, MSFT=301.0)
        self.site.broken = {2: 404}
        self._cycle()
        self.assertEqual(self._prices(), {"AAPL": 151.0, "MSFT": 301.0})
        self.assertEqual(self._version(), "v2")

    def test_yahoo_time_is_only_stored_after_success(self):
        self._cycle(yahoo=YFRateLimitError())
        self.assertNotIn("yahoo_finance", self.db.check_db_update_dates())
        self._cycle(yahoo=lambda tickers: (datetime.now(), {symbol: {"Price": 1.0} for symbol in tickers}))
        self.assertIn("yahoo_finance", self.db.check_db_update_dates())
        self.assertEqual(set(self._prices().values()), {1.0})


if __name__ == '__main__':
    unittest.main()
