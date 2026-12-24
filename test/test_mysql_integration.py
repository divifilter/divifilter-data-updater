"""
Runs the real SQL against a real MySQL, which the mocked tests can't check. The CI sets TEST_MYSQL_URI to an empty
throwaway database. The tables in it are dropped by these tests, so never point it at a database you want to keep.
"""
import os
import unittest
from datetime import datetime

import pandas as pd
from sqlalchemy import inspect

from divifilter_data_updater.db_functions import MysqlConnection
from divifilter_data_updater.helper_functions import get_current_datetime_string, radar_dict_to_table

TEST_MYSQL_URI = os.getenv("TEST_MYSQL_URI")


def _table(**prices):
    return radar_dict_to_table({
        symbol: {"Symbol": symbol, "Company": symbol + " Inc", "No Years": 10.0, "Price": price, "FV %": -1.5}
        for symbol, price in prices.items()
    })


@unittest.skipUnless(TEST_MYSQL_URI, "TEST_MYSQL_URI is not set")
class TestMysqlIntegration(unittest.TestCase):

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


if __name__ == '__main__':
    unittest.main()
