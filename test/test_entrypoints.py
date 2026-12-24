import logging
import os
import runpy
import unittest
from unittest.mock import patch

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class TestHealthcheckScript(unittest.TestCase):

    def _exit_code(self, healthy):
        with patch('divifilter_data_updater.health.is_healthy', return_value=healthy):
            with self.assertRaises(SystemExit) as raised:
                runpy.run_path(os.path.join(ROOT, "healthcheck.py"), run_name="__main__")
        return raised.exception.code

    def test_exit_code_reflects_health(self):
        self.assertEqual(self._exit_code(healthy=True), 0)
        self.assertEqual(self._exit_code(healthy=False), 1)

    def test_import_does_not_exit(self):
        runpy.run_path(os.path.join(ROOT, "healthcheck.py"), run_name="healthcheck")


class TestUpdateScript(unittest.TestCase):

    @patch('logging.basicConfig')
    @patch('divifilter_data_updater.divifilter_data_updater_runner.init')
    def test_script_configures_logging_and_runs(self, mock_init, mock_basic_config):
        runpy.run_path(os.path.join(ROOT, "update_divifilter_data.py"), run_name="__main__")
        mock_basic_config.assert_called_once_with(level=logging.INFO)
        mock_init.assert_called_once_with()

    @patch('divifilter_data_updater.divifilter_data_updater_runner.init')
    def test_import_does_not_run(self, mock_init):
        runpy.run_path(os.path.join(ROOT, "update_divifilter_data.py"), run_name="update_divifilter_data")
        mock_init.assert_not_called()


if __name__ == '__main__':
    unittest.main()
