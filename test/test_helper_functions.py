import unittest
from unittest.mock import patch, MagicMock
from datetime import datetime
import pandas as pd
from divifilter_data_updater.helper_functions import (
    clean_numeric_value, radar_dict_to_table, remove_unneeded_columns,
    get_current_datetime_string, random_delay, validate_radar_data
)


class TestHelperFunctions(unittest.TestCase):
    def test_clean_numeric_value_basic(self):
        self.assertEqual(clean_numeric_value("123.45"), 123.45)
        self.assertEqual(clean_numeric_value(123.45), 123.45)
        self.assertEqual(clean_numeric_value("1,234.56"), 1234.56)

    def test_clean_numeric_value_currency(self):
        self.assertEqual(clean_numeric_value("$123.45"), 123.45)
        self.assertEqual(clean_numeric_value("-$123.45"), -123.45)

    def test_clean_numeric_value_percentage(self):
        self.assertEqual(clean_numeric_value("5.5%"), 5.5)
        self.assertEqual(clean_numeric_value("0.65%"), 0.65)

    def test_clean_numeric_value_magnitude_suffixes_are_scaled(self):
        # K/M/B/T are magnitude suffixes and must be scaled, not just stripped.
        self.assertEqual(clean_numeric_value("1.5M"), 1500000.0)
        self.assertEqual(clean_numeric_value("2.3B"), 2300000000.0)
        self.assertEqual(clean_numeric_value("850M"), 850000000.0)
        self.assertEqual(clean_numeric_value("1.2T"), 1200000000000.0)
        self.assertEqual(clean_numeric_value("12.5K"), 12500.0)

    def test_clean_numeric_value_x_marker_is_a_plain_unit(self):
        # 'x' marks a ratio (P/E etc.) and is just a unit, not a magnitude.
        self.assertEqual(clean_numeric_value("15x"), 15.0)
        self.assertEqual(clean_numeric_value("56.8x"), 56.8)

    def test_clean_numeric_value_empty_none(self):
        self.assertIsNone(clean_numeric_value(""))
        self.assertIsNone(clean_numeric_value(None))
        self.assertIsNone(clean_numeric_value("N/A"))
        self.assertIsNone(clean_numeric_value("-"))
        self.assertIsNone(clean_numeric_value("None"))

    def test_clean_numeric_value_invalid(self):
        self.assertIsNone(clean_numeric_value("abc"))
        self.assertIsNone(clean_numeric_value("1.2.3"))
        self.assertIsNone(clean_numeric_value("M"))
        self.assertIsNone(clean_numeric_value("$"))

    def test_clean_numeric_value_rounds_to_two_decimals(self):
        self.assertEqual(clean_numeric_value("123.456"), 123.46)
        self.assertEqual(clean_numeric_value("123.454"), 123.45)
        self.assertEqual(clean_numeric_value("1,234.5678"), 1234.57)
        self.assertEqual(clean_numeric_value(123.456789), 123.46)
        self.assertEqual(clean_numeric_value("$99.999"), 100.0)
        self.assertEqual(clean_numeric_value("5.678%"), 5.68)

class TestValidateRadarData(unittest.TestCase):

    def test_nulls_out_of_range_values(self):
        data = {
            "AAPL": {"Price": -5.0, "Div Yield": 150.0, "5Y Avg Yield": -2.0},
        }
        result = validate_radar_data(data)
        self.assertIsNone(result["AAPL"]["Price"])        # price must be > 0
        self.assertIsNone(result["AAPL"]["Div Yield"])    # yield > 100 is bad
        self.assertIsNone(result["AAPL"]["5Y Avg Yield"])  # yield < 0 is bad

    def test_keeps_in_range_values(self):
        data = {"AAPL": {"Price": 150.0, "Div Yield": 2.5, "5Y Avg Yield": 3.0}}
        result = validate_radar_data(data)
        self.assertEqual(result["AAPL"]["Price"], 150.0)
        self.assertEqual(result["AAPL"]["Div Yield"], 2.5)

    def test_ignores_none_and_non_numeric(self):
        data = {"AAPL": {"Price": None, "Div Yield": "n/a"}}
        result = validate_radar_data(data)
        self.assertIsNone(result["AAPL"]["Price"])
        self.assertEqual(result["AAPL"]["Div Yield"], "n/a")  # untouched (not numeric)

    def test_unvalidated_fields_untouched(self):
        data = {"AAPL": {"P/E": -10.0, "Chowder Number": 999.0}}
        result = validate_radar_data(data)
        self.assertEqual(result["AAPL"]["P/E"], -10.0)
        self.assertEqual(result["AAPL"]["Chowder Number"], 999.0)


class TestRadarDictToTable(unittest.TestCase):

    def test_multi_ticker_dict(self):
        data = {
            "AAPL": {"Price": 150, "Yield": 1.5},
            "MSFT": {"Price": 300, "Yield": 0.8}
        }
        df = radar_dict_to_table(data)
        self.assertEqual(len(df), 2)
        self.assertIn("Price", df.columns)
        self.assertIn("Yield", df.columns)

    def test_empty_dict(self):
        df = radar_dict_to_table({})
        self.assertTrue(df.empty)

    def test_single_entry(self):
        data = {"AAPL": {"Price": 150, "Yield": 1.5}}
        df = radar_dict_to_table(data)
        self.assertEqual(df.shape[0], 1)


class TestRemoveUnneededColumns(unittest.TestCase):

    def test_removes_specified_keys(self):
        data = {
            "AAPL": {"Price": 150, "FV": 10, "Yield": 1.5},
            "MSFT": {"Price": 300, "FV": 20, "Yield": 0.8}
        }
        result = remove_unneeded_columns(data, ["FV"])
        self.assertNotIn("FV", result["AAPL"])
        self.assertNotIn("FV", result["MSFT"])
        self.assertIn("Price", result["AAPL"])

    def test_handles_missing_keys(self):
        data = {"AAPL": {"Price": 150}}
        result = remove_unneeded_columns(data, ["NonExistent"])
        self.assertEqual(result, {"AAPL": {"Price": 150}})

    def test_removes_none_key(self):
        data = {"AAPL": {None: "junk", "Price": 150}}
        result = remove_unneeded_columns(data, [None])
        self.assertNotIn(None, result["AAPL"])
        self.assertIn("Price", result["AAPL"])

    def test_empty_dict(self):
        result = remove_unneeded_columns({}, ["FV"])
        self.assertEqual(result, {})


class TestGetCurrentDatetimeString(unittest.TestCase):

    def test_format(self):
        result = get_current_datetime_string()
        # Verify the format matches YYYY-MM-DD HH:MM:SS
        datetime.strptime(result, "%Y-%m-%d %H:%M:%S")


class TestRandomDelay(unittest.TestCase):

    @patch('divifilter_data_updater.helper_functions.time.sleep')
    @patch('divifilter_data_updater.helper_functions.random.randint', return_value=5)
    def test_calls_sleep(self, mock_randint, mock_sleep):
        random_delay(100)
        mock_randint.assert_called_once_with(0, 100)
        mock_sleep.assert_called_once_with(5)

    @patch('divifilter_data_updater.helper_functions.time.sleep')
    @patch('divifilter_data_updater.helper_functions.random.randint', return_value=0)
    def test_zero_max(self, mock_randint, mock_sleep):
        random_delay(0)
        mock_randint.assert_called_once_with(0, 0)
        mock_sleep.assert_called_once_with(0)

    @patch('divifilter_data_updater.helper_functions.time.sleep')
    @patch('divifilter_data_updater.helper_functions.random.randint', return_value=5)
    def test_stop_event_makes_the_delay_interruptible(self, mock_randint, mock_sleep):
        stop_event = MagicMock()
        random_delay(100, stop_event=stop_event)
        stop_event.wait.assert_called_once_with(5)
        mock_sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
