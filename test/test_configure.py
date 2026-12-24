import json
import os
import tempfile
import unittest
from unittest.mock import patch
from divifilter_data_updater.configure import read_configurations


class TestReadConfigurations(unittest.TestCase):

    def test_read_configurations(self):
        # Test reading all configurations with default values
        config = read_configurations()
        self.assertEqual(config["dividend_radar_download_url"], "https://www.dripinvesting.org/stocks/")
        self.assertEqual(config["scrape_max_workers"], 4)
        # local_file_path is now commented out in configure.py

    def test_read_configurations_missing_key(self):
        # Test missing configuration key
        config = read_configurations(config_folder="tests/test_configs/missing_key")
        with self.assertRaises(KeyError):
            config["non_existent_key"]

    def test_read_configurations_default_values(self):
        # Test reading configurations with default values and some overridden values
        config = read_configurations(config_folder="tests/test_configs/default_values")
        self.assertEqual(config["dividend_radar_download_url"], "https://www.dripinvesting.org/stocks/")

    def test_config_file_overrides_defaults(self):
        with tempfile.TemporaryDirectory() as config_folder:
            with open(os.path.join(config_folder, "config.json"), "w") as f:
                json.dump({"scrape_max_workers": 9, "mysql_uri": "mysql://file/db", "scrape_yahoo_finance": False}, f)
            config = read_configurations(config_folder=config_folder)
            self.assertEqual(config["scrape_max_workers"], 9)
            self.assertEqual(config["mysql_uri"], "mysql://file/db")
            self.assertIs(config["scrape_yahoo_finance"], False)
            self.assertEqual(config["max_random_delay_seconds"], 3600)

            # environment variables win over the file
            with patch.dict(os.environ, {"SCRAPE_MAX_WORKERS": "2"}):
                self.assertEqual(read_configurations(config_folder=config_folder)["scrape_max_workers"], 2)
