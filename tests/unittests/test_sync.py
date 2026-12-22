"""Sync orchestration: stream selection, ordering/resume, children, error handling, field selection."""
import copy
import unittest
from collections import OrderedDict
from unittest.mock import patch

import singer

from tap_hubspot.client import Client
from tap_hubspot.exceptions import DependencyException, SourceUnavailableException, UriTooLongException
from tap_hubspot.streams import STREAMS
from tap_hubspot.streams.abstracts import BaseStream
from tap_hubspot.sync import (
    build_stream,
    clean_state,
    deselect_unselected_fields,
    do_sync,
    get_catalog_entry,
    get_selected_stream_ids,
    get_selected_streams,
    get_streams_to_sync,
    validate_dependencies
)
from helpers import STRING, catalog_entry, make_config, make_response


class FakeStream:
    def __init__(self, stream_id):
        self.tap_stream_id = stream_id


class TestGetStreamsToSync(unittest.TestCase):
    """A run interrupted in a stream restarts there; the streams before it move to the end."""

    def setUp(self):
        self.streams = [FakeStream("a"), FakeStream("b"), FakeStream("c")]

    def ids(self, state):
        return [s.tap_stream_id for s in get_streams_to_sync(self.streams, state)]

    def test_no_currently_syncing(self):
        self.assertEqual(self.ids({"this_stream": None}), ["a", "b", "c"])
        self.assertEqual(self.ids({}), ["a", "b", "c"])

    def test_first_middle_and_last_stream(self):
        self.assertEqual(self.ids({"currently_syncing": "a"}), ["a", "b", "c"])
        self.assertEqual(self.ids({"currently_syncing": "b"}), ["b", "c", "a"])
        self.assertEqual(self.ids({"currently_syncing": "c"}), ["c", "a", "b"])

    def test_unknown_currently_syncing_still_syncs_everything(self):
        self.assertEqual(self.ids({"currently_syncing": "zzz"}), ["a", "b", "c"])

    def test_no_streams(self):
        with self.assertRaises(Exception):
            get_streams_to_sync([], {"currently_syncing": "a"})


class TestCatalogHelpers(unittest.TestCase):

    def test_selected_stream_ids(self):
        catalog = {"streams": [catalog_entry("a", {"id": STRING}), catalog_entry("b", {"id": STRING}, selected=False),
                               {"tap_stream_id": "c", "metadata": []}]}
        self.assertEqual(get_selected_stream_ids(catalog), {"a"})

    def test_get_selected_streams_keeps_the_stream_order(self):
        streams = [FakeStream("a"), FakeStream("b"), FakeStream("c")]
        self.assertEqual([s.tap_stream_id for s in get_selected_streams(streams, {"c", "a"})], ["a", "c"])

    def test_catalog_entry_is_found_by_stream_name(self):
        entry = catalog_entry("cars", {"id": STRING})
        self.assertIs(get_catalog_entry({"streams": [catalog_entry("x", {}), entry]}, "cars"), entry)
        with self.assertRaises(IndexError):
            get_catalog_entry({"streams": []}, "cars")

    def test_clean_state_removes_the_deprecated_key(self):
        state = {"bookmarks": {"a": {"last_sync_duration": 3, "keep": 1}, "b": {}}}
        clean_state(state)
        self.assertEqual(state, {"bookmarks": {"a": {"keep": 1}, "b": {}}})

    def test_build_stream_attaches_only_selected_children(self):
        forms, subs = catalog_entry("forms", {"guid": STRING}), catalog_entry("form_submissions", {"conversionId": STRING})
        catalog = {"streams": [forms, subs]}
        client = Client(make_config())

        stream = build_stream(client, STREAMS["forms"], catalog, {"forms", "form_submissions"})
        self.assertEqual([c.tap_stream_id for c in stream.child_to_sync], ["form_submissions"])
        self.assertIs(stream.client, client)
        self.assertIs(stream.catalog, forms)

        stream = build_stream(client, STREAMS["forms"], catalog, {"forms"})
        self.assertEqual(stream.child_to_sync, [])


class TestValidateDependencies(unittest.TestCase):

    def test_child_without_its_parent_is_rejected(self):
        for child, parent in [("form_submissions", "forms"), ("list_memberships", "contact_lists"),
                              ("contacts_by_company", "companies")]:
            with self.subTest(child=child):
                with self.assertRaises(DependencyException) as ctx:
                    validate_dependencies({child})
                self.assertIn(f"To receive {child} data, you also need to select {parent}", str(ctx.exception))

    def test_all_violations_are_reported_together(self):
        with self.assertRaises(DependencyException) as ctx:
            validate_dependencies({"form_submissions", "list_memberships"})
        self.assertIn("form_submissions", str(ctx.exception))
        self.assertIn("list_memberships", str(ctx.exception))

    def test_valid_selections(self):
        self.assertIsNone(validate_dependencies({"forms", "form_submissions", "contacts"}))
        self.assertIsNone(validate_dependencies(set()))


class TestDeselectUnselectedFields(unittest.TestCase):
    """With select_fields_by_default=false, fields that were never explicitly selected are deselected."""

    def test_deselect_unselected_fields(self):
        catalog = {"streams": [
            {"stream_id": "one", "metadata": [
                {"breadcrumb": [], "metadata": {"selected": True}},
                {"breadcrumb": ["properties", "field1"], "metadata": {}},
                {"breadcrumb": ["properties", "field2"], "metadata": {"selected": True}},
                {"breadcrumb": ["properties", "field3"], "metadata": {"selected": False}}]},
            {"stream_id": "two", "metadata": [
                {"breadcrumb": [], "metadata": {"selected": False}},
                {"breadcrumb": ["properties", "field1"], "metadata": {}}]},
        ]}
        expected = copy.deepcopy(catalog)
        expected["streams"][0]["metadata"][1]["metadata"]["selected"] = False

        deselect_unselected_fields(catalog)
        self.assertEqual(catalog, expected)       # unselected streams are left alone


def dummy_streams(calls, **special):
    """Registry of recording streams: forms (+ child form_submissions), contacts, owners."""
    def make(stream_id, parent=None, children=(), action=None):
        class Dummy(BaseStream):
            tap_stream_id = stream_id
            key_properties = ["id"]
            replication_keys = ["updatedAt"]

            def sync(self, state, parent_obj=None):
                calls.append((stream_id, [c.tap_stream_id for c in self.child_to_sync],
                              singer.get_currently_syncing(state)))
                if action:
                    action()
                return state
        Dummy.parent, Dummy.parent_tap_stream_id, Dummy.children = parent, parent, list(children)
        return Dummy

    return OrderedDict((s.tap_stream_id, s) for s in [
        make("contacts", action=special.get("contacts")),
        make("forms", children=["form_submissions"], action=special.get("forms")),
        make("form_submissions", parent="forms"),
        make("owners", action=special.get("owners")),
    ])


@patch("singer.write_state")
@patch("tap_hubspot.sync.generate_custom_streams", return_value=[])
class TestDoSync(unittest.TestCase):

    def catalog(self, *ids, **kwargs):
        every = ["contacts", "forms", "form_submissions", "owners"]
        return {"streams": [catalog_entry(i, {"id": STRING}, selected=i in ids, **kwargs) for i in every]}

    def sync(self, catalog, state=None, config=None, calls=None, **special):
        calls = [] if calls is None else calls
        state = {} if state is None else state
        with patch("tap_hubspot.sync.STREAMS", dummy_streams(calls, **special)):
            do_sync(state, catalog, Client(config or make_config()))
        return state, calls

    def test_selected_streams_are_synced_in_order_with_their_selected_children(self, mock_custom, mock_state):
        _, calls = self.sync(self.catalog("owners", "forms", "form_submissions", "contacts"))
        self.assertEqual(calls, [("contacts", [], "contacts"), ("forms", ["form_submissions"], "forms"),
                                 ("owners", [], "owners")])       # the child is not synced on its own

    def test_parent_without_its_child_selected(self, mock_custom, mock_state):
        _, calls = self.sync(self.catalog("forms"))
        self.assertEqual(calls, [("forms", [], "forms")])

    def test_currently_syncing_is_set_per_stream_and_cleared_at_the_end(self, mock_custom, mock_state):
        written = []
        mock_state.side_effect = lambda state: written.append(state.get("currently_syncing"))
        state, _ = self.sync(self.catalog("contacts", "owners"))
        self.assertEqual(written, ["contacts", "owners", None])
        self.assertIsNone(state.get("currently_syncing"))

    def test_resume_starts_at_the_interrupted_stream(self, mock_custom, mock_state):
        _, calls = self.sync(self.catalog("contacts", "forms", "owners"), state={"currently_syncing": "forms"})
        self.assertEqual([c[0] for c in calls], ["forms", "owners", "contacts"])

    def test_a_forbidden_stream_is_logged_and_skipped(self, mock_custom, mock_state):
        def forbidden():
            raise SourceUnavailableException(b'{"message": "no access test-api-key"}')
        with self.assertLogs("root", level="ERROR") as logs:
            _, calls = self.sync(self.catalog("contacts", "owners"), contacts=forbidden)
        self.assertEqual([c[0] for c in calls], ["contacts", "owners"])
        self.assertNotIn("test-api-key", "\n".join(logs.output))           # credentials are redacted

    def test_uri_too_long_is_fatal(self, mock_custom, mock_state):
        def too_long():
            raise UriTooLongException("414")
        with self.assertLogs("root", level="CRITICAL") as logs, self.assertRaises(UriTooLongException):
            self.sync(self.catalog("contacts", "owners"), contacts=too_long)
        self.assertIn("please select fewer fields", "\n".join(logs.output))

    def test_other_errors_propagate_and_stop_the_sync(self, mock_custom, mock_state):
        def boom():
            raise RuntimeError("boom")
        calls = []
        with self.assertRaises(RuntimeError):
            self.sync(self.catalog("contacts", "owners"), calls=calls, contacts=boom)
        self.assertEqual([c[0] for c in calls], ["contacts"])

    def test_dependencies_are_validated_before_anything_is_synced(self, mock_custom, mock_state):
        calls = []
        with self.assertRaises(DependencyException):
            self.sync(self.catalog("contacts", "form_submissions"), calls=calls)
        self.assertEqual(calls, [])

    def test_streams_missing_from_the_registry_are_ignored(self, mock_custom, mock_state):
        catalog = self.catalog("contacts")
        catalog["streams"].append(catalog_entry("not_registered", {"id": STRING}))
        _, calls = self.sync(catalog)
        self.assertEqual([c[0] for c in calls], ["contacts"])

    def test_deprecated_state_keys_are_cleaned(self, mock_custom, mock_state):
        state, _ = self.sync(self.catalog("contacts"), state={"bookmarks": {"contacts": {"last_sync_duration": 1}}})
        self.assertNotIn("last_sync_duration", state["bookmarks"]["contacts"])

    def test_custom_objects_are_registered_with_the_catalog_and_client(self, mock_custom, mock_state):
        catalog = self.catalog("contacts")
        client = Client(make_config())
        with patch("tap_hubspot.sync.STREAMS", dummy_streams([])):
            do_sync({}, catalog, client)
        mock_custom.assert_called_once_with(mode="SYNC", catalog=catalog, client=client)

    def test_unselected_fields_are_deselected_only_when_select_fields_by_default_is_false(self, mock_custom, mock_state):
        for value, deselected in [(None, False), (True, False), (False, True)]:
            with self.subTest(select_fields_by_default=value), \
                    patch("tap_hubspot.sync.deselect_unselected_fields") as mock_deselect:
                catalog = self.catalog("contacts")
                self.sync(catalog, config=make_config(select_fields_by_default=value))
                self.assertEqual(mock_deselect.called, deselected)


@patch("time.sleep")
@patch("tap_hubspot.sync.generate_custom_streams", return_value=[])
@patch("singer.write_state")
class TestSyncWithRealStreams(unittest.TestCase):

    @patch("requests.Session.post", return_value=make_response(
        403, b'{"status":"error","category":"MISSING_SCOPES","message":"missing scopes"}', "Forbidden"))
    @patch("tap_hubspot.streams.abstracts.load_schema", return_value={"type": "object", "properties": {}})
    def test_a_forbidden_search_post_still_fails_the_tap_after_retries(self, mock_schema, mock_post, mock_state,
                                                                       mock_custom, mock_sleep):
        """Unlike a forbidden GET, a POST 403 during sync is not swallowed: it is retried and then fails."""
        catalog = {"streams": [catalog_entry("contact_lists", {"listId": STRING}, key_properties=("listId",))]}
        with self.assertRaises(Exception) as ctx:
            do_sync({}, catalog, Client(make_config()))
        self.assertIn("Giving up on request after 5 tries with url https://api.hubapi.com/crm/lists/2026-09/search",
                      str(ctx.exception))
        self.assertEqual(mock_post.call_count, 5)

    @patch("requests.Session.send", return_value=make_response(403, b'{"message": "forbidden"}', "Forbidden"))
    @patch("tap_hubspot.streams.abstracts.load_schema", return_value={"type": "object", "properties": {}})
    def test_a_forbidden_get_stream_is_skipped(self, mock_schema, mock_send, mock_state, mock_custom, mock_sleep):
        catalog = {"streams": [catalog_entry("forms", {"guid": STRING}, key_properties=("guid",))]}
        state = {}
        do_sync(state, catalog, Client(make_config()))
        self.assertEqual(mock_send.call_count, 1)
        mock_sleep.assert_not_called()
        self.assertIsNone(state.get("currently_syncing"))


if __name__ == "__main__":
    unittest.main()
