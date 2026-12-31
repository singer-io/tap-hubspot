"""Entry point: config validation and the discover / sync / properties dispatch."""
import unittest
from unittest.mock import MagicMock, patch

import tap_hubspot
from tap_hubspot import main, main_impl
from tap_hubspot.client import Client


def make_args(config=None, state=None, discover=False, catalog=None, properties=None):
    args = MagicMock()
    args.config = {"api_key": "test-key", **(config or {})}
    args.state = state
    args.discover = discover
    args.catalog = catalog
    args.properties = properties
    return args


@patch("tap_hubspot.utils.parse_args")
@patch("tap_hubspot.do_discover")
@patch("tap_hubspot.do_sync")
class TestMainImpl(unittest.TestCase):

    def run_main(self, mock_parse_args, **kwargs):
        mock_parse_args.return_value = make_args(**kwargs)
        main_impl()

    def discovered_config(self, mock_discover, mock_parse_args, **kwargs):
        """The config of the client that main_impl created (it is handed to discovery)."""
        self.run_main(mock_parse_args, discover=True, **kwargs)
        (client,) = mock_discover.call_args.args
        return client.config

    def test_select_fields_by_default_defaults_to_true(self, mock_sync, mock_discover, mock_parse_args):
        config = self.discovered_config(mock_discover, mock_parse_args)
        self.assertIs(config["select_fields_by_default"], True)
        mock_sync.assert_not_called()

    def test_select_fields_by_default_values(self, mock_sync, mock_discover, mock_parse_args):
        for configured, expected in [("true", True), ("false", False), ("False", False), (True, True), (False, False)]:
            with self.subTest(configured=configured):
                config = self.discovered_config(mock_discover, mock_parse_args,
                                                config={"select_fields_by_default": configured})
                self.assertIs(config["select_fields_by_default"], expected)

    def test_invalid_select_fields_by_default(self, mock_sync, mock_discover, mock_parse_args):
        with self.assertRaises(ValueError) as ctx:
            self.run_main(mock_parse_args, config={"select_fields_by_default": "maybe"})
        self.assertIn("Invalid value for select_fields_by_default", str(ctx.exception))

    def test_credentials_are_required(self, mock_sync, mock_discover, mock_parse_args):
        args = make_args()
        args.config = {}
        mock_parse_args.return_value = args
        with self.assertRaises(ValueError) as ctx:
            main_impl()
        self.assertIn('Config must contain "api_key"', str(ctx.exception))

    def test_complete_oauth_settings_are_accepted(self, mock_sync, mock_discover, mock_parse_args):
        mock_parse_args.return_value = make_args()
        mock_parse_args.return_value.config = {"redirect_uri": "u", "client_id": "c", "client_secret": "s", "refresh_token": "r"}
        main_impl()

    def test_incomplete_oauth_settings_are_rejected(self, mock_sync, mock_discover, mock_parse_args):
        for missing in ("redirect_uri", "client_id", "client_secret", "refresh_token"):
            with self.subTest(missing=missing):
                settings = {"redirect_uri": "u", "client_id": "c", "client_secret": "s", "refresh_token": "r"}
                settings.pop(missing)
                mock_parse_args.return_value = make_args()
                mock_parse_args.return_value.config = settings
                with self.assertRaises(ValueError):
                    main_impl()

    def test_settings_do_not_leak_between_runs(self, mock_sync, mock_discover, mock_parse_args):
        first = self.discovered_config(mock_discover, mock_parse_args, config={"api_key": "first", "start_date": "2020"})
        second = self.discovered_config(mock_discover, mock_parse_args, config={"api_key": "second"})
        self.assertEqual(first["api_key"], "first")
        self.assertEqual(second["api_key"], "second")
        self.assertIsNone(second["start_date"])

    def test_discover_runs_discovery_with_a_client_built_from_the_config(self, mock_sync, mock_discover, mock_parse_args):
        self.run_main(mock_parse_args, discover=True, config={"start_date": "2020-01-01T00:00:00Z"})
        mock_sync.assert_not_called()
        (client,) = mock_discover.call_args.args
        self.assertIsInstance(client, Client)
        self.assertEqual(client.config["api_key"], "test-key")
        self.assertEqual(client.config["start_date"], "2020-01-01T00:00:00Z")

    def test_catalog_runs_a_sync_with_state_and_the_catalog_dict(self, mock_sync, mock_discover, mock_parse_args):
        catalog = MagicMock()
        catalog.to_dict.return_value = {"streams": []}
        self.run_main(mock_parse_args, catalog=catalog, state={"bookmarks": {"a": {}}})
        mock_discover.assert_not_called()
        state, catalog_dict, client = mock_sync.call_args.args
        self.assertEqual(state, {"bookmarks": {"a": {}}})
        self.assertEqual(catalog_dict, {"streams": []})
        self.assertEqual(client.config["api_key"], "test-key")

    def test_the_deprecated_properties_option_still_runs_a_sync(self, mock_sync, mock_discover, mock_parse_args):
        self.run_main(mock_parse_args, properties={"streams": ["x"]})
        self.assertEqual(mock_sync.call_args.args[1], {"streams": ["x"]})

    def test_nothing_selected_does_nothing(self, mock_sync, mock_discover, mock_parse_args):
        with self.assertLogs("root", level="INFO") as logs:
            self.run_main(mock_parse_args)
        self.assertIn("No properties were selected", "\n".join(logs.output))


class TestMain(unittest.TestCase):

    def test_errors_are_logged_as_critical_and_reraised(self):
        with patch("tap_hubspot.main_impl", side_effect=RuntimeError("boom")), \
                self.assertLogs("root", level="CRITICAL") as logs, self.assertRaises(RuntimeError):
            main()
        self.assertIn("boom", "\n".join(logs.output))

    def test_the_console_entry_point_exists(self):
        self.assertTrue(callable(tap_hubspot.main))


if __name__ == "__main__":
    unittest.main()
