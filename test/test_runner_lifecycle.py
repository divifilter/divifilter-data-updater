"""Startup, shutdown and database outage behaviour of the main loop."""
import signal
import unittest
from unittest.mock import patch, MagicMock

from divifilter_data_updater import divifilter_data_updater_runner as runner
from divifilter_data_updater.drip_investing_scraper import ScrapeResult

RUNNER = 'divifilter_data_updater.divifilter_data_updater_runner'

CONFIG = {
    "mysql_uri": "mysql://user:pass@host/db",
    "dividend_radar_download_url": "https://www.dripinvesting.org/stocks/",
    "scrape_yahoo_finance": False,
    "disable_yahoo_logs": False,
    "max_random_delay_seconds": 7,
    "scrape_max_workers": 4,
    "scrape_min_expected_tickers": 1,
}


class TestFmtAge(unittest.TestCase):

    def test_numeric_age(self):
        self.assertEqual(runner._fmt_age(119.6), "120s ago")
        self.assertEqual(runner._fmt_age(0), "0s ago")

    def test_unknown_age(self):
        self.assertEqual(runner._fmt_age(None), "unknown")


@patch(RUNNER + '.time.sleep')
@patch(RUNNER + '.MysqlConnection')
class TestConnectWithRetry(unittest.TestCase):

    def test_first_attempt_succeeds_without_sleeping(self, mock_mysql, mock_sleep):
        self.assertIs(runner._connect_with_retry("uri"), mock_mysql.return_value)
        mock_mysql.assert_called_once_with("uri")
        mock_sleep.assert_not_called()

    def test_recovers_after_failures(self, mock_mysql, mock_sleep):
        connection = MagicMock()
        mock_mysql.side_effect = [Exception("down"), Exception("down"), connection]
        self.assertIs(runner._connect_with_retry("uri"), connection)
        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [1, 2])

    def test_raises_last_error_after_max_attempts(self, mock_mysql, mock_sleep):
        mock_mysql.side_effect = [Exception("first"), Exception("second"), Exception("last")]
        with self.assertRaisesRegex(Exception, "last"):
            runner._connect_with_retry("uri", max_attempts=3)
        self.assertEqual(mock_mysql.call_count, 3)
        self.assertEqual(mock_sleep.call_count, 2)

    def test_backoff_is_capped(self, mock_mysql, mock_sleep):
        mock_mysql.side_effect = Exception("down")
        with self.assertRaises(Exception):
            runner._connect_with_retry("uri", max_attempts=6, base_delay=1, max_delay=5)
        self.assertEqual([c.args[0] for c in mock_sleep.call_args_list], [1, 2, 4, 5, 5])


class TestLoopLifecycle(unittest.TestCase):

    def setUp(self):
        self.addCleanup(runner._stop_event.clear)
        runner._stop_event.clear()
        for name in ('read_configurations', 'write_heartbeat', 'DripInvestingScraper', '_connect_with_retry',
                     'random_delay', 'signal.signal'):
            patcher = patch(RUNNER + '.' + name)
            setattr(self, name.split('.')[0], patcher.start())
            self.addCleanup(patcher.stop)
        self.read_configurations.return_value = dict(CONFIG)
        self.DripInvestingScraper.return_value.scrape_all_data.return_value = ScrapeResult([], [], [])
        # the delay between cycles is where a shutdown request normally arrives
        self.random_delay.side_effect = lambda *_args, **_kwargs: runner._request_shutdown(signal.SIGTERM, None)

    def test_shutdown_signals_are_handled(self):
        runner.init()
        handlers = {c.args[0]: c.args[1] for c in self.signal.call_args_list}
        self.assertEqual(handlers, {signal.SIGTERM: runner._request_shutdown, signal.SIGINT: runner._request_shutdown})

    def test_shutdown_request_ends_the_loop_after_the_current_cycle(self):
        runner.init()
        self.DripInvestingScraper.return_value.scrape_all_data.assert_called_once()
        self.random_delay.assert_called_once_with(7, stop_event=runner._stop_event)

    def test_runs_when_signals_cannot_be_registered(self):
        self.signal.side_effect = ValueError("signal only works in main thread of the main interpreter")
        runner.init()
        self.DripInvestingScraper.return_value.scrape_all_data.assert_called_once()

    def test_already_requested_shutdown_does_no_work(self):
        runner._stop_event.set()
        runner.init()
        self.read_configurations.assert_not_called()

    def test_configuration_is_used(self):
        runner.init()
        self.write_heartbeat.assert_called_once_with(7)
        self.DripInvestingScraper.assert_called_once_with(
            max_workers=4, stocks_url="https://www.dripinvesting.org/stocks/")
        self._connect_with_retry.assert_called_once_with("mysql://user:pass@host/db")

    def test_database_outage_skips_the_cycle_and_retries_next_time(self):
        self._connect_with_retry.side_effect = [Exception("db down"), MagicMock()]

        def stop_after_second_cycle(*_args, **_kwargs):
            if self.random_delay.call_count == 2:
                runner._request_shutdown(signal.SIGTERM, None)

        self.random_delay.side_effect = stop_after_second_cycle
        runner.init()
        self.assertEqual(self._connect_with_retry.call_count, 2)
        self.assertEqual(self.write_heartbeat.call_count, 2)
        # only the second cycle had a database to scrape into
        self.DripInvestingScraper.return_value.scrape_all_data.assert_called_once()
        self.random_delay.assert_called_with(7, stop_event=runner._stop_event)


if __name__ == '__main__':
    unittest.main()
