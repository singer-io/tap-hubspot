"""The tap's side of journal mode: reading changed records as polling does, and do_sync."""

import contextlib
import copy
import datetime
import io
import json
import re
import unittest
import urllib.parse
from unittest.mock import MagicMock, patch

import requests
import singer
from singer import metadata

import tap_hubspot
from tap_hubspot import journal_hydration, webhooks_journal
from tap_hubspot.journal_hydration import JournalRun
from tap_hubspot.webhooks_journal import ObjectChanges
from tap_hubspot.tests.unittests.journal_fakes import (
    FakeClient, baseline_polled_streams, entry, event, journal_bookmark, journal_state, off, response,
    steady_client, stored_ids, utc)


ASSOCIATION_LIST_SCHEMA = {
    "type": ["null", "object"],
    "properties": {
        "results": {
            "type": ["null", "array"],
            "items": {"type": ["null", "object"],
                      "properties": {"id": {"type": ["null", "string"]},
                                     "type": {"type": ["null", "string"]}}},
        }
    },
}
V3_SCHEMA = {
    "type": "object",
    "properties": {
        "id": {"type": ["null", "string"]},
        "updatedAt": {"type": ["null", "string"], "format": "date-time"},
        "archived": {"type": ["null", "boolean"]},
        "associations": {
            "type": ["null", "object"],
            "properties": {key: ASSOCIATION_LIST_SCHEMA
                           for key in ("companies", "contacts", "deals", "tickets")},
        },
        "properties": {"type": ["null", "object"],
                       "properties": {"email": {"type": ["null", "string"]}}},
        "property_email": {"type": ["null", "string"]},
    },
}


def v3_catalog(stream_id, associations_selected=True, schema=None):
    return {
        "stream": stream_id,
        "tap_stream_id": stream_id,
        "table_name": stream_id,
        "schema": V3_SCHEMA if schema is None else schema,
        "metadata": [
            {"breadcrumb": [], "metadata": {"selected": True}},
            {"breadcrumb": ["properties", "id"], "metadata": {"inclusion": "automatic"}},
            {"breadcrumb": ["properties", "updatedAt"], "metadata": {"inclusion": "automatic"}},
            {"breadcrumb": ["properties", "archived"], "metadata": {"inclusion": "available", "selected": True}},
            {"breadcrumb": ["properties", "associations"],
             "metadata": {"inclusion": "available", "selected": associations_selected}},
            {"breadcrumb": ["properties", "properties"], "metadata": {"inclusion": "available", "selected": True}},
            {"breadcrumb": ["properties", "property_email"],
             "metadata": {"inclusion": "available", "selected": True}},
        ],
    }


def shared_association_keys(schema_name):
    """The association keys of one of the tap's schema files."""
    with open(tap_hubspot.get_abs_path("schemas/{}.json".format(schema_name)), encoding="utf-8") as schema_file:
        return list(json.load(schema_file)["properties"]["associations"]["properties"])


def schema_with_association_keys(keys):
    schema = copy.deepcopy(V3_SCHEMA)
    schema["properties"]["associations"]["properties"] = {key: ASSOCIATION_LIST_SCHEMA for key in keys}
    return schema


def records_written(write_record):
    return [(c.args[0], c.args[1]) for c in write_record.call_args_list]


class TestParseEnabled(unittest.TestCase):

    def test_accepts_a_bool(self):
        self.assertIs(webhooks_journal.parse_enabled(True), True)
        self.assertIs(webhooks_journal.parse_enabled(False), False)

    def test_accepts_true_and_false_strings_in_any_case(self):
        for value, enabled in (("true", True), ("TRUE", True), ("True", True), ("false", False), ("FALSE", False)):
            self.assertIs(webhooks_journal.parse_enabled(value), enabled, value)

    def test_missing_or_empty_means_off(self):
        self.assertIs(webhooks_journal.parse_enabled(None), False)
        self.assertIs(webhooks_journal.parse_enabled(""), False)

    def test_other_values_are_rejected(self):
        for value in (" ", "yes", "1", 1, 0, ["contacts"], "contacts,deals"):
            with self.assertRaises(ValueError, msg=repr(value)):
                webhooks_journal.parse_enabled(value)

    @patch("tap_hubspot.do_discover")
    @patch("singer.utils.parse_args")
    def test_an_invalid_value_fails_the_run_before_it_starts(self, parse_args, discover):
        saved_config = copy.deepcopy(tap_hubspot.CONFIG)
        self.addCleanup(lambda: (tap_hubspot.CONFIG.clear(), tap_hubspot.CONFIG.update(saved_config)))
        parse_args.return_value = MagicMock(config={"api_key": "pat-123", "start_date": "2020-01-01T00:00:00Z",
                                                    "webhooks_journal": "yes"}, discover=True, state=None)
        with self.assertRaisesRegex(ValueError, "webhooks_journal"):
            tap_hubspot.main_impl()
        discover.assert_not_called()

    @patch("tap_hubspot.do_discover")
    @patch("singer.utils.parse_args")
    def test_a_string_value_is_stored_as_a_bool(self, parse_args, _discover):
        saved_config = copy.deepcopy(tap_hubspot.CONFIG)
        self.addCleanup(lambda: (tap_hubspot.CONFIG.clear(), tap_hubspot.CONFIG.update(saved_config)))
        parse_args.return_value = MagicMock(config={"api_key": "pat-123", "start_date": "2020-01-01T00:00:00Z",
                                                    "webhooks_journal": "TRUE"}, discover=True, state=None)
        tap_hubspot.main_impl()
        self.assertIs(tap_hubspot.CONFIG["webhooks_journal"], True)


class TestJournalBookmark(unittest.TestCase):
    """The journal keeps its state in bookmarks, under a key no stream id can be."""

    # HubSpot's rule for custom object names.
    CUSTOM_OBJECT_NAME = re.compile(r"[a-zA-Z][a-zA-Z0-9_-]*")

    def test_no_stream_the_tap_can_emit_has_the_journal_key(self):
        self.assertIsNone(self.CUSTOM_OBJECT_NAME.fullmatch(webhooks_journal.BOOKMARK_KEY))
        names = ["contacts", "cars", "Z-1_x"]
        catalog = {"streams": [{"tap_stream_id": stream_id} for stream_id in ("custom_object_contacts", "cars")]}
        with patch("tap_hubspot.gen_request_custom_objects",
                   return_value=[{"name": name, "objectTypeId": "2-1"} for name in names]), \
             patch("tap_hubspot.STREAMS", list(tap_hubspot.STREAMS)):
            custom_objects = tap_hubspot.generate_custom_streams("SYNC", catalog)
            stream_ids = [stream.tap_stream_id for stream in tap_hubspot.STREAMS] + list(custom_objects)
        self.assertIn("custom_object_contacts", stream_ids)
        for stream_id in stream_ids:
            self.assertTrue(stream_id[0].isalpha(), stream_id)
        self.assertNotIn(webhooks_journal.BOOKMARK_KEY, stream_ids)

    def test_cleaning_deprecated_bookmark_keys_leaves_the_journal_entry_alone(self):
        journal = {"portal_id": 123, "offset": off("o0")}
        state = {"bookmarks": {"contacts": {"last_sync_duration": 10},
                               webhooks_journal.BOOKMARK_KEY: copy.deepcopy(journal)}}
        tap_hubspot.clean_state(state)
        self.assertEqual(state["bookmarks"], {"contacts": {}, webhooks_journal.BOOKMARK_KEY: journal})

    def test_clearing_baseline_marks_skips_the_journal_entry(self):
        state = journal_state(baseline_polled=["contacts"])
        journal = copy.deepcopy(state["bookmarks"][webhooks_journal.BOOKMARK_KEY])
        # pylint: disable=protected-access
        webhooks_journal._clear_all_baseline_polled(state)
        self.assertEqual(state["bookmarks"], {"contacts": {}, webhooks_journal.BOOKMARK_KEY: journal})


class JournalConfigTestCase(unittest.TestCase):

    def setUp(self):
        self.saved_config = copy.deepcopy(tap_hubspot.CONFIG)
        tap_hubspot.CONFIG.update({"client_id": "client-id", "client_secret": "secret",
                                   "api_key": None, "hapikey": None, "access_token": "oauth-token",
                                   "refresh_token": "oauth-refresh-token", "redirect_uri": "https://example.com",
                                   "token_expires": datetime.datetime.utcnow() + datetime.timedelta(hours=1),
                                   "start_date": "2020-01-01T00:00:00Z",
                                   "webhooks_journal": True})

        patcher = patch.object(tap_hubspot, "TOKEN_PORTAL_ID", 123)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        tap_hubspot.CONFIG.clear()
        tap_hubspot.CONFIG.update(self.saved_config)


def tap_stream(stream_id, sync=None):
    return tap_hubspot.Stream(stream_id, sync or MagicMock(side_effect=lambda state, ctx: state),
                              ["id"], "updatedAt", "INCREMENTAL")


def journal_ctx():
    return tap_hubspot.Context({"streams": [v3_catalog(stream_id) for stream_id in
                                            ("contacts", "companies", "deals", "tickets", "owners", "cars")]})


@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestGetJournalStreams(JournalConfigTestCase):

    def ctx(self):
        return journal_ctx()

    def test_supported_selected_streams_get_journal_streams(self, _check):
        selected = [tap_stream("contacts"), tap_stream("owners"), tap_stream("deals")]
        streams, client = journal_hydration.get_journal_streams({}, selected, self.ctx(), {})
        self.assertEqual([(s.tap_stream_id, s.object_type_id) for s in streams],
                         [("contacts", "0-1"), ("deals", "0-3")])
        self.assertEqual(client.portal_id, 123)

    def test_off_when_not_configured(self, check):
        tap_hubspot.CONFIG["webhooks_journal"] = None
        self.assertEqual(journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {}), ([], None))
        check.assert_not_called()

    def test_off_when_configured_false(self, check):
        for value in (False, "false", "FALSE"):
            tap_hubspot.CONFIG["webhooks_journal"] = value
            self.assertEqual(journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {}),
                             ([], None))
        check.assert_not_called()

    def test_a_true_string_turns_it_on(self, _check):
        tap_hubspot.CONFIG["webhooks_journal"] = "True"
        streams, _ = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual([s.tap_stream_id for s in streams], ["contacts"])

    def test_streams_journal_mode_does_not_read_are_polled(self, check):
        result = journal_hydration.get_journal_streams({}, [tap_stream("owners")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_custom_objects_without_an_object_type_id_are_polled(self, _check):
        streams, _ = journal_hydration.get_journal_streams({}, [tap_stream("cars"), tap_stream("deals")],
                                                           self.ctx(), {"cars": None})
        self.assertEqual([s.tap_stream_id for s in streams], ["deals"])

    def test_each_sync_shares_one_new_run_across_its_streams(self, _check):
        with patch.object(journal_hydration, "make_journal_stream",
                          wraps=journal_hydration.make_journal_stream) as make:
            for _ in range(2):
                journal_hydration.get_journal_streams({}, [tap_stream("contacts"), tap_stream("deals")], self.ctx(), {})
        runs = [call.args[3] for call in make.call_args_list]
        self.assertIs(runs[0], runs[1])
        self.assertIs(runs[2], runs[3])
        self.assertIsNot(runs[0], runs[2])
        self.assertEqual(runs[2], JournalRun())

    def test_custom_objects_use_the_object_type_id_from_the_schemas_response(self, _check):
        streams, _ = journal_hydration.get_journal_streams({}, [tap_stream("cars")], self.ctx(), {"cars": "2-555"})
        self.assertEqual(streams[0].object_type_id, "2-555")

    def test_falls_back_to_polling_without_client_credentials(self, check):
        tap_hubspot.CONFIG["client_secret"] = None
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_with_api_key_auth(self, check):
        tap_hubspot.CONFIG["api_key"] = "pat-123"
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_when_the_token_request_fails(self, check):
        check.side_effect = webhooks_journal.JournalUnavailableException("HTTP 401 BAD_CLIENT_ID")
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            result = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        self.assertIn("BAD_CLIENT_ID", "".join(logs.output))

    def test_journal_streams_carry_their_associated_types(self, _check):
        streams, _ = journal_hydration.get_journal_streams({}, [tap_stream("contacts"), tap_stream("companies")],
                                                           journal_ctx(), {})
        self.assertEqual({s.tap_stream_id: s.associated_object_type_ids for s in streams},
                         {"contacts": ("0-3", "0-5"), "companies": ()})

    def test_journal_streams_carry_the_keys_polling_reads_their_bookmarks_from(self, _check):
        selected = [tap_stream("contacts"), tap_stream("companies"), tap_stream("deals"), tap_stream("cars")]
        streams, _ = journal_hydration.get_journal_streams({}, selected, self.ctx(), {"cars": "2-555"})
        self.assertEqual({s.tap_stream_id: s.bookmark_keys for s in streams},
                         {"contacts": ("updatedAt",), "cars": ("updatedAt",),
                          "companies": ("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
                          "deals": ("property_hs_lastmodifieddate", "hs_lastmodifieddate")})


@patch("singer.write_state")
@patch("tap_hubspot.generate_custom_streams", return_value={})
@patch("tap_hubspot.webhooks_journal.sync", side_effect=lambda state, client, streams: state)
@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestDoSyncWiring(JournalConfigTestCase):

    def catalog(self):
        return {"streams": [{"stream": s, "tap_stream_id": s, "schema": {},
                             "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}
                            for s in ("contacts", "owners", "deals")]}

    def test_journal_streams_sync_together_and_other_streams_poll(self, _check, journal_sync, _custom, _ws):
        streams = [tap_stream("contacts"), tap_stream("owners"), tap_stream("deals")]
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())

        journal_sync.assert_called_once()
        self.assertEqual([s.tap_stream_id for s in journal_sync.call_args.args[2]], ["contacts", "deals"])
        streams[0].sync.assert_not_called()
        streams[1].sync.assert_called_once()
        streams[2].sync.assert_not_called()

    def test_journal_mode_off_syncs_exactly_as_before(self, _check, journal_sync, _custom, _ws):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        streams = [tap_stream("contacts"), tap_stream("owners"), tap_stream("deals")]
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())

        journal_sync.assert_not_called()
        for polled in streams:
            polled.sync.assert_called_once()

    def test_journal_baseline_poll_runs_the_streams_normal_sync(self, _check, journal_sync, _custom, _ws):
        streams = [tap_stream("contacts"), tap_stream("owners"), tap_stream("deals")]
        journal_sync.side_effect = lambda state, client, journal_streams: journal_streams[0].poll(state)
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())
        streams[0].sync.assert_called_once()

    def test_journal_baseline_poll_reports_a_forbidden_stream(self, _check, journal_sync, _custom, _ws):
        forbidden = MagicMock(side_effect=tap_hubspot.SourceUnavailableException("HTTP 403"))
        streams = [tap_stream("contacts", forbidden), tap_stream("owners"), tap_stream("deals")]
        raised = []

        def journal(state, _client, journal_streams):
            try:
                journal_streams[0].poll(state)
            except webhooks_journal.StreamUnavailableException as exc:
                raised.append(exc)
            return state

        journal_sync.side_effect = journal
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())
        self.assertEqual(len(raised), 1)
        streams[1].sync.assert_called_once()


def assoc(*items):
    return {"results": [{"id": object_id, "type": type_name} for object_id, type_name in items]}


# How the v4 associations batch read reports each association type the fixtures use.
TYPE_IDS = {
    "contact_to_company": ("HUBSPOT_DEFINED", 1),
    "contact_to_company_unlabeled": ("HUBSPOT_DEFINED", 279),
    "billing_contact_to_company": ("HUBSPOT_DEFINED", 931),
    "contact_to_deal": ("HUBSPOT_DEFINED", 4),
    "contact_to_ticket": ("HUBSPOT_DEFINED", 15),
    "ticket_to_contact": ("HUBSPOT_DEFINED", 16),
    "ticket_to_company": ("HUBSPOT_DEFINED", 26),
    "ticket_to_company_unlabeled": ("HUBSPOT_DEFINED", 339),
    "escalation_company": ("USER_DEFINED", 21),
    "reseller": ("USER_DEFINED", 23),
    "car_to_contact": ("USER_DEFINED", 13),
    "partner_sync": ("INTEGRATOR_DEFINED", 40),
}


def v4_row(object_id, results):
    """
    List endpoint entries as a v4 batch read row: grouped by associated id, in an
    order unlike the list endpoint's, so a rebuild has to put them back in order.
    """
    by_id = {}
    for item in results:
        category, type_id = TYPE_IDS[item["type"]]
        by_id.setdefault(item["id"], []).append({"category": category, "typeId": type_id, "label": None})
    return {"from": {"id": object_id},
            "to": [{"toObjectId": int(to_id), "associationTypes": types[::-1]}
                   for to_id, types in reversed(list(by_id.items()))]}


class FakeBatchApi:
    """
    Serves the CRM v3 object batch read, the v4 associations batch read, the v3
    association types read and the v3 read by id for a set of records, as the
    endpoints would. Associations are given in the list endpoint's shape, by
    association to-type and record id. One given with paging stands for more than
    the list endpoint returns, so the v4 batch read returns one more. An id with
    nothing to return gets a not-found error in a 207 response.
    """

    def __init__(self, records, associations_by_path_type, forbidden=(), extra_errors=None, types=None, paged=()):
        self.records = {record["id"]: record for record in records}
        self.associations = associations_by_path_type
        # Paths answered with HTTP 403: the object read ("objects"), an association
        # to-type's batch read ("deals"), its types ("types/deals"), or the read by id ("get").
        self.forbidden = set(forbidden)
        # {path: [error]} added to every response for that path.
        self.extra_errors = extra_errors or {}
        # {to-type: [{"id", "name"}]} for the types read; by default every type in TYPE_IDS.
        self.types = types or {}
        # (to-type, record id) pairs whose v4 batch read row has a next page.
        self.paged = set(paged)
        self.calls = []
        self.get_calls = []

    def patched(self):
        stack = contextlib.ExitStack()
        stack.enter_context(patch("tap_hubspot.post_search_endpoint", side_effect=self))
        stack.enter_context(patch("tap_hubspot.request", side_effect=self.get))
        return stack

    def v4_results(self, path, object_id):
        listed = self.associations.get(path, {}).get(object_id)
        if not listed:
            return None
        results = list(listed["results"])
        if "paging" in listed:
            results.append({"id": str(max(int(item["id"]) for item in results) + 1), "type": results[-1]["type"]})
        return results

    def __call__(self, url, body, params=None, forbidden_as_unavailable=False):
        self.calls.append((url, body, params))
        ids = [item["id"] for item in body["inputs"]]
        is_association = "/crm/v4/associations/" in url
        path = url.split("/")[-3] if is_association else "objects"
        if path in self.forbidden:
            if forbidden_as_unavailable:
                raise tap_hubspot.SourceUnavailableException(b'{"category": "MISSING_SCOPES"}')
            raise requests.exceptions.HTTPError("403 Client Error: Forbidden")
        results, missing = [], []
        for object_id in ids:
            if is_association:
                to_list = self.v4_results(path, object_id)
                if to_list:
                    row = v4_row(object_id, to_list)
                    if (path, object_id) in self.paged:
                        row["paging"] = {"next": {"after": "v4-cursor"}}
                    results.append(row)
                else:
                    missing.append({"status": "error", "category": "OBJECT_NOT_FOUND",
                                    "subCategory": "crm.associations.NO_ASSOCIATIONS_FOUND",
                                    "context": {"fromObjectId": [object_id]}})
            elif object_id in self.records:
                record = copy.deepcopy(self.records[object_id])
                record.pop("associations", None)
                results.append(record)
            else:
                missing.append({"status": "error", "category": "OBJECT_NOT_FOUND", "context": {"ids": [object_id]}})
        errors = missing + self.extra_errors.get(path, [])
        body = {"status": "COMPLETE", "results": results}
        if errors:
            body.update(numErrors=len(errors), errors=errors)
        return response(207 if errors else 200, body)

    def get(self, url, params=None, missing_ok=False):
        self.get_calls.append((url, params))
        if url.endswith("/types"):
            path = url.split("/")[-2]
            if "types/" + path in self.forbidden:
                raise tap_hubspot.SourceUnavailableException(b'{"category": "MISSING_SCOPES"}')
            types = self.types.get(path, [{"id": str(type_id), "name": name}
                                          for name, (_, type_id) in TYPE_IDS.items()])
            return response(200, {"results": types})
        if "get" in self.forbidden:
            raise tap_hubspot.SourceUnavailableException(b'{"category": "MISSING_SCOPES"}')
        object_id = url.split("/")[-1]
        if object_id not in self.records:
            return None if missing_ok else response(404)
        associations = {}
        for to_type in params["associations"].split(","):
            listed = self.associations.get(to_type, {}).get(object_id)
            if listed:
                associations[journal_hydration.ASSOCIATION_RESPONSE_KEYS.get(to_type, to_type)] = copy.deepcopy(listed)
        return response(200, {"id": object_id, "properties": {}, **({"associations": associations} if associations else {})})

    def association_calls(self):
        return [url for url, _, _ in self.calls if "/crm/v4/associations/" in url]

    def types_calls(self):
        return [url for url, _ in self.get_calls if url.endswith("/types")]

    def by_id_calls(self):
        return [(url.split("/")[-1], params["associations"]) for url, params in self.get_calls
                if not url.endswith("/types")]


def contact(object_id, associations=None):
    row = {"id": object_id, "updatedAt": "2026-11-01T10:00:00.000Z", "archived": False,
           "properties": {"email": "{}@example.com".format(object_id)}}
    if associations:
        row["associations"] = associations
    return row


# Inline associations as the list endpoint returns them: keyed by the associated
# type's plural form, each type capped at the first 100 in association-type order.
CAPPED_COMPANIES = {
    "results": ([{"id": str(i), "type": "contact_to_company"} for i in range(1, 3)] +
                [{"id": str(i), "type": "contact_to_company_unlabeled"} for i in range(1, 99)]),
    "paging": {"next": {"after": "opaque", "link": "https://api.hubapi.com/next"}},
}
CONTACT_ROWS = [
    contact("101", {"companies": assoc(("7", "contact_to_company"), ("7", "contact_to_company_unlabeled")),
                    "deals": assoc(("3", "contact_to_deal"), ("9", "contact_to_deal")),
                    "tickets": assoc(("11", "contact_to_ticket"))}),
    contact("102"),
    contact("103", {"companies": CAPPED_COMPANIES}),
]
CONTACT_ASSOCIATIONS = {
    "companies": {"101": CONTACT_ROWS[0]["associations"]["companies"], "103": CAPPED_COMPANIES},
    "deals": {"101": CONTACT_ROWS[0]["associations"]["deals"]},
    "tickets": {"101": CONTACT_ROWS[0]["associations"]["tickets"]},
}


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(V3_SCHEMA))
class TestHydration(JournalConfigTestCase):

    def ctx(self, catalog):
        return tap_hubspot.Context({"streams": [catalog]})

    def polled(self, sync, stream_id, rows, write_record):
        with patch("tap_hubspot.request", return_value=response(200, {"results": copy.deepcopy(rows)})):
            sync({"currently_syncing": stream_id}, self.ctx(v3_catalog(stream_id)))
        written = records_written(write_record)
        write_record.reset_mock()
        return written

    def test_contacts_batch_read_with_associations_matches_polling(self, _load, write_record, _ws, _wst):
        polled = self.polled(tap_hubspot.sync_contacts, "contacts", CONTACT_ROWS, write_record)

        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts")), "contacts",
                                         ObjectChanges(["101", "102", "103"], []), utc(2026, 11, 2), JournalRun())

        self.assertEqual(records_written(write_record), polled)
        by_id = {record["id"]: record for _, record in polled}
        self.assertNotIn("associations", by_id["102"])
        self.assertEqual(set(by_id["101"]["associations"]), {"companies", "deals", "tickets"})
        self.assertEqual(by_id["103"]["associations"]["companies"]["results"][:3],
                         [{"id": "1", "type": "contact_to_company"}, {"id": "2", "type": "contact_to_company"},
                          {"id": "1", "type": "contact_to_company_unlabeled"}])
        self.assertEqual(len(by_id["103"]["associations"]["companies"]["results"]), 100)
        self.assertEqual(api.association_calls(),
                         [tap_hubspot.get_url("associations_batch_read", from_type="contacts", to_type=to_type)
                          for to_type in ("tickets", "companies", "deals")])
        self.assertEqual(api.types_calls(),
                         [tap_hubspot.get_url("association_types", from_type="contacts", to_type=to_type)
                          for to_type in ("tickets", "companies", "deals")])
        self.assertEqual(api.by_id_calls(), [])

    def test_tickets_map_singular_association_params_to_the_list_keys(self, _load, write_record, _ws, _wst):
        rows = [dict(contact("201", {"contacts": assoc(("5", "ticket_to_contact")),
                                     "companies": assoc(("6", "ticket_to_company"))})),
                contact("202")]
        polled = self.polled(tap_hubspot.sync_tickets, "tickets", rows, write_record)
        # sync_tickets lists active and archived tickets; the fixture answers both the same way.
        polled = polled[:len(rows)]

        api = FakeBatchApi(rows, {"contact": {"201": rows[0]["associations"]["contacts"]},
                                  "company": {"201": rows[0]["associations"]["companies"]}})
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("tickets")), "tickets",
                                         ObjectChanges(["201", "202"], []), utc(2026, 11, 2), JournalRun())

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(api.association_calls(),
                         [tap_hubspot.get_url("associations_batch_read", from_type="tickets", to_type=to_type)
                          for to_type in ("contact", "company", "deals")])

    def test_custom_objects_read_associations_from_the_qualified_type(self, _load, _wr, _ws, _wst):
        schema = schema_with_association_keys(shared_association_keys("shared/custom_objects"))
        api = FakeBatchApi([contact("301")], {"contacts": {"301": assoc(("5", "car_to_contact"))}})
        cars = tap_hubspot.Stream("cars", tap_hubspot.sync_custom_object_records, ["id"], "updatedAt", "INCREMENTAL")
        with api.patched(), patch("tap_hubspot.STREAMS", tap_hubspot.STREAMS + [cars]):
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("cars", schema=schema)), "cars",
                                         ObjectChanges(["301"], []), utc(2026, 11, 2), JournalRun())
        self.assertEqual(api.calls[0][0], tap_hubspot.get_url("custom_objects", object_name="cars") + "/batch/read")
        # The custom object schema has no key for the list endpoint's conversations key, so
        # polling never emits those, and a record with other associations doesn't need them read.
        self.assertEqual([url.split("/")[-3] for url in api.association_calls()],
                         ["emails", "meetings", "notes", "tasks", "calls", "contacts", "companies", "deals",
                          "tickets"])
        self.assertTrue(all("/associations/p_cars/" in url for url in api.association_calls()))

    def hydrate_tickets(self, api, ids, write_record):
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("tickets")), "tickets",
                                         ObjectChanges(ids, []), utc(2026, 11, 2), JournalRun())
        return {record["id"]: record for _, record in records_written(write_record)}

    def test_every_association_type_is_kept_in_the_list_endpoints_order(self, _load, write_record, _ws, _wst):
        # Primary and unlabeled to the same company; a company with only unlabeled and
        # user-defined types; a ticket with no primary company at all. The list endpoint
        # orders entries by category, then type id, then associated id.
        rows = [contact("201", {"companies": assoc(("10", "ticket_to_company"),
                                                   ("9", "ticket_to_company_unlabeled"),
                                                   ("10", "ticket_to_company_unlabeled"),
                                                   ("9", "escalation_company"), ("10", "reseller"))}),
                contact("202", {"companies": assoc(("12", "ticket_to_company_unlabeled"),
                                                   ("12", "escalation_company"))}),
                contact("203", {"companies": assoc(("8", "ticket_to_company"), ("8", "ticket_to_company_unlabeled")),
                                "contacts": assoc(("5", "ticket_to_contact"), ("6", "ticket_to_contact"))})]
        polled = self.polled(tap_hubspot.sync_tickets, "tickets", rows, write_record)[:len(rows)]

        api = FakeBatchApi(rows, {"company": {row["id"]: row["associations"]["companies"] for row in rows},
                                  "contact": {"203": rows[2]["associations"]["contacts"]}})
        self.hydrate_tickets(api, ["201", "202", "203"], write_record)

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(api.by_id_calls(), [])

    def test_association_types_are_read_once_per_pair_per_sync(self, _load, _write_record, _ws, _wst):
        ids = [str(i) for i in range(150)]
        companies = {object_id: assoc(("7", "ticket_to_company")) for object_id in ids}
        api = FakeBatchApi([contact(object_id) for object_id in ids], {"company": companies})
        catalog, run = v3_catalog("tickets"), JournalRun()
        with api.patched():
            for _ in range(2):
                journal_hydration.hydrate_and_emit({}, self.ctx(catalog), "tickets", ObjectChanges(ids, []),
                                             utc(2026, 11, 2), run)
        # Two chunks of ids, twice: four batch reads of company associations, one types read.
        self.assertEqual(api.association_calls().count(
            tap_hubspot.get_url("associations_batch_read", from_type="tickets", to_type="company")), 4)
        self.assertEqual(api.types_calls(),
                         [tap_hubspot.get_url("association_types", from_type="tickets", to_type="company")])

    def test_types_are_not_read_for_pairs_without_associations(self, _load, write_record, _ws, _wst):
        api = FakeBatchApi([contact("201")], {"contact": {"201": assoc(("5", "ticket_to_contact"))}})
        self.hydrate_tickets(api, ["201"], write_record)
        self.assertEqual(api.types_calls(),
                         [tap_hubspot.get_url("association_types", from_type="tickets", to_type="contact")])

    def test_associations_past_the_list_endpoints_limit_are_cut_where_it_pages(
            self, _load, write_record, _ws, _wst):
        # The list endpoint pages one ordered run of entries across every type.
        capped = {"results": ([{"id": str(i), "type": "ticket_to_company"} for i in (1, 2)] +
                              [{"id": str(i), "type": "ticket_to_company_unlabeled"} for i in range(1, 99)]),
                  "paging": {"next": {"after": "opaque", "link": "https://api.hubapi.com/next"}}}
        rows = [contact("201", {"companies": capped}), contact("202", {"companies": assoc(("7", "ticket_to_company"))})]
        polled = self.polled(tap_hubspot.sync_tickets, "tickets", rows, write_record)[:len(rows)]

        api = FakeBatchApi(rows, {"company": {row["id"]: row["associations"]["companies"] for row in rows}})
        self.hydrate_tickets(api, ["201", "202"], write_record)

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(api.by_id_calls(), [])

    def test_a_paged_association_batch_read_row_is_read_by_id_for_that_type(self, _load, write_record, _ws, _wst):
        rows = [contact("201", {"companies": assoc(("7", "ticket_to_company")),
                                "contacts": assoc(("5", "ticket_to_contact"))}),
                contact("202", {"companies": assoc(("8", "ticket_to_company"))})]
        polled = self.polled(tap_hubspot.sync_tickets, "tickets", rows, write_record)[:len(rows)]

        api = FakeBatchApi(rows, {"company": {row["id"]: row["associations"]["companies"] for row in rows},
                                  "contact": {"201": rows[0]["associations"]["contacts"]}},
                           paged={("company", "201")})
        self.hydrate_tickets(api, ["201", "202"], write_record)

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(api.by_id_calls(), [("201", "company")])
        self.assertEqual(api.get_calls[-1][1], {"associations": "company", "archived": False})

    def test_type_ids_without_a_single_name_are_read_by_id(self, _load, write_record, _ws, _wst):
        rows = [contact("201", {"companies": assoc(("7", "ticket_to_company"), ("7", "escalation_company"))}),
                contact("202", {"companies": assoc(("8", "ticket_to_company"))}),
                contact("203", {"companies": assoc(("9", "reseller"))}),
                contact("204", {"companies": assoc(("6", "partner_sync"))})]
        # 21 is listed twice and 23 not at all, as for a label made after the types were read.
        # 40's category has no known place in the list endpoint's order.
        types = {"company": [{"id": "26", "name": "ticket_to_company"}, {"id": "21", "name": "escalation_company"},
                             {"id": "21", "name": "other_label"}, {"id": "40", "name": "partner_sync"}]}
        api = FakeBatchApi(rows, {"company": {row["id"]: row["associations"]["companies"] for row in rows}},
                           types=types)
        by_id = self.hydrate_tickets(api, ["201", "202", "203", "204"], write_record)

        self.assertEqual(api.by_id_calls(), [("201", "company"), ("203", "company"), ("204", "company")])
        self.assertEqual({object_id: record["associations"]["companies"] for object_id, record in by_id.items()},
                         {row["id"]: row["associations"]["companies"] for row in rows})

    def test_forbidden_association_types_read_reads_that_type_by_id(self, _load, write_record, _ws, _wst):
        rows = [contact("201", {"companies": assoc(("7", "ticket_to_company")),
                                "contacts": assoc(("5", "ticket_to_contact"))})]
        api = FakeBatchApi(rows, {"company": {"201": rows[0]["associations"]["companies"]},
                                  "contact": {"201": rows[0]["associations"]["contacts"]}},
                           forbidden={"types/company"})
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            by_id = self.hydrate_tickets(api, ["201"], write_record)
        self.assertEqual(by_id["201"]["associations"], rows[0]["associations"])
        self.assertEqual(api.by_id_calls(), [("201", "company")])
        self.assertIn("company", "".join(logs.output))

    def test_forbidden_read_by_id_leaves_the_type_out(self, _load, write_record, _ws, _wst):
        rows = [contact("201", {"companies": assoc(("7", "ticket_to_company")),
                                "contacts": assoc(("5", "ticket_to_contact"))})]
        api = FakeBatchApi(rows, {"company": {"201": rows[0]["associations"]["companies"]},
                                  "contact": {"201": rows[0]["associations"]["contacts"]}},
                           forbidden={"get"}, paged={("company", "201")})
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            by_id = self.hydrate_tickets(api, ["201"], write_record)
        self.assertEqual(set(by_id["201"]["associations"]), {"contacts"})

    def test_contacts_read_only_the_association_types_polling_emits(self, load, write_record, _ws, _wst):
        # The contacts schema keeps contacts, deals and tickets associations, and polling asks
        # for tickets, companies and deals, so its companies associations are never emitted.
        schema = schema_with_association_keys(shared_association_keys("contacts"))
        self.assertEqual(set(schema["properties"]["associations"]["properties"]), {"contacts", "deals", "tickets"})
        load.side_effect = lambda stream_id: copy.deepcopy(schema)
        catalog = v3_catalog("contacts", schema=schema)
        with patch("tap_hubspot.request", return_value=response(200, {"results": copy.deepcopy(CONTACT_ROWS)})):
            tap_hubspot.sync_contacts({"currently_syncing": "contacts"}, self.ctx(catalog))
        polled = records_written(write_record)
        write_record.reset_mock()

        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(catalog), "contacts",
                                         ObjectChanges(["101", "102", "103"], []), utc(2026, 11, 2), JournalRun())

        self.assertEqual(records_written(write_record), polled)
        # Polling emits an empty associations object for 103, whose only associations are
        # companies, so companies are still read for the contacts nothing else answered.
        self.assertEqual({record["id"]: record.get("associations") for _, record in polled},
                         {"101": {"deals": CONTACT_ASSOCIATIONS["deals"]["101"],
                                  "tickets": CONTACT_ASSOCIATIONS["tickets"]["101"]},
                          "102": None, "103": {}})
        self.assertEqual([(url.split("/")[-3], body["inputs"]) for url, body, _ in api.calls[1:]],
                         [("tickets", [{"id": "101"}, {"id": "102"}, {"id": "103"}]),
                          ("deals", [{"id": "101"}, {"id": "102"}, {"id": "103"}]),
                          ("companies", [{"id": "102"}, {"id": "103"}])])

    def test_types_polling_never_emits_are_not_read_once_every_record_has_associations(
            self, load, _write_record, _ws, _wst):
        schema = schema_with_association_keys(shared_association_keys("contacts"))
        load.side_effect = lambda stream_id: copy.deepcopy(schema)
        api = FakeBatchApi(CONTACT_ROWS[:1], CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts", schema=schema)), "contacts",
                                         ObjectChanges(["101"], []), utc(2026, 11, 2), JournalRun())
        self.assertEqual([url.split("/")[-3] for url in api.association_calls()], ["tickets", "deals"])

    def test_batches_100_ids_and_skips_associations_when_not_emitted(self, _load, write_record, _ws, _wst):
        ids = [str(i) for i in range(150)]
        api = FakeBatchApi([contact(i) for i in ids], CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts", associations_selected=False)),
                                         "contacts", ObjectChanges(ids, []), utc(2026, 11, 2), JournalRun())

        self.assertEqual(len(api.calls), 2)
        url, body, params = api.calls[0]
        self.assertEqual(url, tap_hubspot.get_url("contacts") + "/batch/read")
        self.assertEqual(body, {"inputs": [{"id": i} for i in ids[:100]], "properties": ["email"]})
        self.assertEqual(params, {"archived": False})
        self.assertEqual(len(records_written(write_record)), 150)

    def test_ids_missing_from_the_batch_read_are_skipped(self, _load, write_record, _ws, _wst):
        api = FakeBatchApi([CONTACT_ROWS[0]], CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts")), "contacts",
                                         ObjectChanges(["999", "101"], []), utc(2026, 11, 2), JournalRun())
        self.assertEqual([record["id"] for _, record in records_written(write_record)], ["101"])
        self.assertTrue(all(call[1] == {"inputs": [{"id": "101"}]} for call in api.calls[1:]))

    def test_nothing_is_read_when_no_ids_were_found(self, _load, write_record, _ws, _wst):
        api = FakeBatchApi([], CONTACT_ASSOCIATIONS)
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts")), "contacts",
                                         ObjectChanges(["999"], []), utc(2026, 11, 2), JournalRun())
        self.assertEqual(len(api.calls), 1)
        write_record.assert_not_called()

    def test_deleted_contacts_are_not_read_or_emitted(self, _load, write_record, _ws, _wst):
        with patch("tap_hubspot.post_search_endpoint") as batch_read:
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("contacts")), "contacts",
                                         ObjectChanges([], ["101"]), utc(2026, 11, 2), JournalRun())
        batch_read.assert_not_called()
        write_record.assert_not_called()

    def test_deleted_tickets_are_read_as_archived_like_polling_does(self, _load, write_record, _ws, _wst):
        archived = dict(contact("101"), archived=True)
        api = FakeBatchApi([archived], {})
        with api.patched():
            journal_hydration.hydrate_and_emit({}, self.ctx(v3_catalog("tickets")), "tickets",
                                         ObjectChanges([], ["101"]), utc(2026, 11, 2), JournalRun())
        url, _, params = api.calls[0]
        self.assertEqual(url, tap_hubspot.get_url("tickets") + "/batch/read")
        self.assertEqual(params, {"archived": True})
        self.assertTrue(records_written(write_record)[0][1]["archived"])

    def test_bookmark_advances_from_hydrated_records_capped_at_the_newest_event_less_the_skew_margin(
            self, _load, _wr, _ws, _wst):
        ctx = self.ctx(v3_catalog("contacts"))
        state = {"bookmarks": {"contacts": {"updatedAt": "2026-10-01T00:00:00.000000Z"}}}

        def hydrate(state, row, ceiling):
            with FakeBatchApi([row], {}).patched():
                return journal_hydration.hydrate_and_emit(state, ctx, "contacts", ObjectChanges([row["id"]], []),
                                                    ceiling, JournalRun())

        state = hydrate(state, contact("101"), utc(2026, 11, 2))
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-01T10:00:00.000000Z")
        state = hydrate(state, contact("101"), utc(2026, 11, 1, 9))
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-01T10:00:00.000000Z")
        state = hydrate(state, dict(contact("101"), updatedAt="2026-11-05T00:00:00.000Z"), utc(2026, 11, 3))
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-02T23:55:00.000000Z")

    def test_baseline_poll_mark_in_the_bookmark_does_not_change_polling(self, _load, write_record, _ws, _wst):
        state = {"currently_syncing": "contacts",
                 "bookmarks": {"contacts": {"updatedAt": "2026-11-01T00:00:00.000000Z",
                                            webhooks_journal.BASELINE_POLLED_KEY: True}}}
        rows = [dict(contact("1"), updatedAt="2026-10-01T00:00:00.000Z"),
                dict(contact("2"), updatedAt="2026-11-02T00:00:00.000Z")]
        with patch("tap_hubspot.request", return_value=response(200, {"results": rows})):
            state = tap_hubspot.sync_contacts(state, self.ctx(v3_catalog("contacts")))
        self.assertEqual([record["id"] for _, record in records_written(write_record)], ["2"])
        self.assertEqual(state["bookmarks"]["contacts"],
                         {"updatedAt": "2026-11-02T00:00:00.000000Z", webhooks_journal.BASELINE_POLLED_KEY: True})

    def test_schema_is_written_once_per_run(self, load, _wr, write_schema, _wst):
        ctx = self.ctx(v3_catalog("contacts"))
        run = JournalRun()
        for _ in range(2):
            with FakeBatchApi([contact("101")], {}).patched():
                journal_hydration.hydrate_and_emit({}, ctx, "contacts", ObjectChanges(["101"], []),
                                             utc(2026, 11, 2), run)
        write_schema.assert_called_once()
        args = write_schema.call_args.args
        self.assertEqual((args[0],) + args[2:], ("contacts", ["id"], ["updatedAt"], None))
        load.assert_called_once_with("contacts")

    def journal_emit(self, stream_id, api, ids):
        journal_stream = journal_hydration.make_journal_stream(tap_stream(stream_id), self.ctx(v3_catalog(stream_id)), {}, JournalRun())
        with api.patched():
            return journal_stream.emit({}, ObjectChanges(ids, []), utc(2026, 11, 2))

    def test_forbidden_record_batch_read_makes_the_stream_unavailable_without_retrying(
            self, _load, write_record, _ws, _wst):
        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS, forbidden={"objects"})
        with self.assertRaises(webhooks_journal.StreamUnavailableException):
            self.journal_emit("contacts", api, ["101"])
        self.assertEqual(len(api.calls), 1)
        write_record.assert_not_called()

    def test_forbidden_association_type_is_left_out_of_the_records(self, _load, write_record, _ws, _wst):
        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS, forbidden={"deals"})
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            self.journal_emit("contacts", api, ["101", "102"])

        by_id = {record["id"]: record for _, record in records_written(write_record)}
        self.assertEqual(set(by_id["101"]["associations"]), {"companies", "tickets"})
        self.assertNotIn("associations", by_id["102"])
        self.assertIn("deals", "".join(logs.output))
        self.assertNotIn("oauth-token", "".join(logs.output))

    @patch("time.sleep")
    def test_record_batch_read_error_other_than_not_found_is_retried_then_raised(
            self, _sleep, _load, write_record, _ws, _wst):
        error = {"status": "error", "category": "INTERNAL_ERROR", "context": {"ids": ["101"]}}
        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS, extra_errors={"objects": [error]})
        with self.assertRaises(journal_hydration.BatchReadException):
            self.journal_emit("contacts", api, ["101", "999"])
        self.assertEqual(len(api.calls), 5)
        write_record.assert_not_called()

    @patch("time.sleep")
    def test_association_batch_read_error_other_than_not_found_is_raised(self, _sleep, _load, write_record, _ws, _wst):
        error = {"status": "error", "category": "RATE_LIMITS", "context": {"fromObjectId": ["101"]}}
        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS, extra_errors={"companies": [error]})
        with self.assertRaises(journal_hydration.BatchReadException):
            self.journal_emit("contacts", api, ["101"])
        write_record.assert_not_called()

    @patch("time.sleep")
    def test_batch_read_error_leaves_the_journal_offset_where_it_was(self, _sleep, _load, _wr, _ws, _wst):
        error = {"status": "error", "category": "INTERNAL_ERROR"}
        api = FakeBatchApi(CONTACT_ROWS, CONTACT_ASSOCIATIONS, extra_errors={"objects": [error]})
        client = FakeClient([], pages=[[entry(off("o1"), "u1")]], synced=["0-1"])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 101)]}}
        journal_stream = journal_hydration.make_journal_stream(tap_stream("contacts"), self.ctx(v3_catalog("contacts")), {}, JournalRun())
        state = journal_state(baseline_polled=["contacts"])

        with api.patched(), self.assertRaises(journal_hydration.BatchReadException):
            webhooks_journal.sync(state, client, [journal_stream])
        self.assertEqual(journal_bookmark(state)["offset"], off("o0"))
        self.assertEqual(baseline_polled_streams(state), ["contacts"])


DEALS_SCHEMA = {
    "type": "object",
    "properties": {
        "dealId": {"type": ["null", "integer"]},
        "portalId": {"type": ["null", "integer"]},
        "isDeleted": {"type": ["null", "boolean"]},
        "properties": {"type": ["null", "object"], "properties": {
            "dealname": {"type": ["null", "object"], "properties": {"value": {"type": ["null", "string"]}}},
            "hs_lastmodifieddate": {"type": ["null", "object"], "properties": {
                "value": {"type": ["null", "string"], "format": "date-time"},
                "timestamp": {"type": ["null", "string"], "format": "date-time"}}},
            "hs_v2_date_entered_closedwon": {"type": ["null", "object"], "properties": {
                "value": {"type": ["null", "string"], "format": "date-time"}}},
        }},
    },
}
DEAL_ROW = {
    "dealId": 55, "portalId": 123, "isDeleted": False,
    "properties": {"dealname": {"value": "Big deal"},
                   "hs_lastmodifieddate": {"value": "1762000000000", "timestamp": 1762000000000}},
}
DEALS_CATALOG = {
    "stream": "deals", "tap_stream_id": "deals", "schema": DEALS_SCHEMA,
    "metadata": [
        {"breadcrumb": [], "metadata": {"selected": True}},
        {"breadcrumb": ["properties", "dealId"], "metadata": {"inclusion": "automatic"}},
        {"breadcrumb": ["properties", "properties"], "metadata": {"inclusion": "available", "selected": True}},
        {"breadcrumb": ["properties", "property_hs_v2_date_entered_closedwon"],
         "metadata": {"inclusion": "available", "selected": True}},
    ],
}


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(DEALS_SCHEMA))
class TestDealHydration(JournalConfigTestCase):

    def test_deal_read_by_id_is_emitted_like_the_polled_deal(self, _load, write_record, _ws, _wst):
        ctx = tap_hubspot.Context({"streams": [DEALS_CATALOG]})
        v3 = response(200, {"results": [{"id": "55", "properties": {
            "hs_v2_date_entered_closedwon": "2026-11-01T00:00:00Z", "dealname": "ignored"}}]})
        state = {"currently_syncing": "deals"}

        paged = response(200, {"deals": [copy.deepcopy(DEAL_ROW)], "hasMore": False})
        with patch("tap_hubspot.request", return_value=paged), \
             patch("tap_hubspot.post_search_endpoint", return_value=v3):
            tap_hubspot.sync_deals(copy.deepcopy(state), ctx)
        polled = records_written(write_record)
        write_record.reset_mock()

        with patch("tap_hubspot.request", return_value=response(200, copy.deepcopy(DEAL_ROW))) as by_id, \
             patch("tap_hubspot.post_search_endpoint", return_value=v3) as v3_read:
            journal_hydration.hydrate_and_emit(copy.deepcopy(state), ctx, "deals", ObjectChanges(["55"], []),
                                         utc(2026, 11, 2), JournalRun())

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(polled[0][1]["properties"]["hs_v2_date_entered_closedwon"],
                         {"value": "2026-11-01T00:00:00.000000Z"})
        self.assertEqual(by_id.call_args.args[0], tap_hubspot.get_url("deals_detail", deal_id="55"))
        self.assertEqual(v3_read.call_args.args[1],
                         {"inputs": [{"id": "55"}], "properties": ["hs_v2_date_entered_closedwon"]})

    def test_deal_read_by_id_uses_the_polling_params_and_returns_only_what_polling_does(
            self, load, write_record, _ws, _wst):
        schema = copy.deepcopy(DEALS_SCHEMA)
        schema["properties"]["associations"] = {"type": ["null", "object"], "properties": {
            "associatedVids": {"type": ["null", "array"], "items": {"type": ["null", "integer"]}}}}
        load.side_effect = lambda stream_id: copy.deepcopy(schema)
        catalog = {"stream": "deals", "tap_stream_id": "deals", "schema": schema, "metadata": [
            {"breadcrumb": [], "metadata": {"selected": True}},
            {"breadcrumb": ["properties", "dealId"], "metadata": {"inclusion": "automatic"}},
            {"breadcrumb": ["properties", "properties"], "metadata": {"inclusion": "available"}},
            {"breadcrumb": ["properties", "associations"], "metadata": {"inclusion": "available"}}]}
        ctx = tap_hubspot.Context({"streams": [catalog]})
        state = {"currently_syncing": "deals"}

        # Without selected properties or associations the list returns neither.
        listed = {"dealId": 55, "portalId": 123, "isDeleted": False, "properties": {}}
        with patch("tap_hubspot.request", return_value=response(200, {"deals": [listed], "hasMore": False})) as paged:
            tap_hubspot.sync_deals(copy.deepcopy(state), ctx)
        polled = records_written(write_record)
        polled_params = dict(paged.call_args.args[1])
        write_record.reset_mock()

        by_id_row = dict(copy.deepcopy(DEAL_ROW), associations={"associatedVids": [1, 2]})
        with patch("tap_hubspot.request", return_value=response(200, by_id_row)) as by_id:
            journal_hydration.hydrate_and_emit(copy.deepcopy(state), ctx, "deals", ObjectChanges(["55"], []),
                                         utc(2026, 11, 2), JournalRun())

        self.assertEqual(records_written(write_record), polled)
        del polled_params["limit"]
        self.assertEqual(by_id.call_args.args[1], polled_params)
        self.assertEqual(polled_params, {"includeAssociations": False, "properties": []})

    def test_deal_read_by_id_keeps_associations_and_properties_when_polling_requests_them(
            self, _load, _write_record, _ws, _wst):
        catalog = copy.deepcopy(DEALS_CATALOG)
        catalog["metadata"].append({"breadcrumb": ["properties", "associations"],
                                    "metadata": {"inclusion": "available", "selected": True}})
        row = dict(copy.deepcopy(DEAL_ROW), associations={"associatedVids": [1]})
        with patch("tap_hubspot.request", return_value=response(200, row)) as by_id:
            records = journal_hydration.read_deals_by_id(["55"], tap_hubspot.get_deals_params(
                metadata.to_map(catalog["metadata"]))[0])
        self.assertEqual(records[0]["associations"], {"associatedVids": [1]})
        self.assertEqual(set(records[0]["properties"]), {"dealname", "hs_lastmodifieddate"})
        self.assertEqual(by_id.call_args.args[1],
                         {"includeAssociations": True, "properties": [], "includeAllProperties": True,
                          "allPropertiesFetchMode": "latest_version"})


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: {"type": "object", "properties": {
    "companyId": {"type": ["null", "integer"]}}})
class TestCompanyHydration(JournalConfigTestCase):

    def test_companies_are_read_by_id_and_drive_contacts_by_company(self, _load, write_record, _ws, _wst):
        catalog = {"stream": "companies", "tap_stream_id": "companies", "schema": {},
                   "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}
        child = {"stream": "contacts_by_company", "tap_stream_id": "contacts_by_company", "schema": {},
                 "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}
        ctx = tap_hubspot.Context({"streams": [catalog, child]})
        company = {"companyId": 9, "properties": {"hs_lastmodifieddate": {"value": "1762000000000",
                                                                          "timestamp": 1762000000000}}}

        with patch("tap_hubspot.request", side_effect=[response(200, company), None]) as by_id, \
             patch("tap_hubspot.write_contacts_by_company_records") as contacts_by_company:
            state = journal_hydration.hydrate_and_emit({}, ctx, "companies", ObjectChanges(["9", "10"], []),
                                                 utc(2026, 12, 1), JournalRun())

        self.assertEqual(by_id.call_args_list[0].args[0], tap_hubspot.get_url("companies_detail", company_id="9"))
        self.assertEqual(records_written(write_record), [("companies", {"companyId": 9})])
        contacts_by_company.assert_called_once()
        self.assertEqual(contacts_by_company.call_args.args[2], [9])
        self.assertEqual(state["currently_syncing"], "companies")
        self.assertEqual(state["bookmarks"]["companies"]["property_hs_lastmodifieddate"],
                         "2025-11-01T12:26:40.000000Z")


class TestRequestMissingOk(unittest.TestCase):

    @patch("tap_hubspot.get_params_and_headers", return_value=({}, {}))
    @patch("tap_hubspot.SESSION.send", return_value=MagicMock(status_code=404))
    def test_missing_record_returns_none_without_retrying(self, send, _headers):
        self.assertIsNone(tap_hubspot.request("https://api.hubapi.com/x", missing_ok=True))
        self.assertEqual(send.call_count, 1)


class TestRecordIdsInUrlPaths(unittest.TestCase):

    def test_record_id_read_by_id_is_percent_encoded(self):
        with patch("tap_hubspot.request", return_value=None) as by_id:
            journal_hydration.read_v1_records_by_id("deals_detail", "deal_id", ["5/../6?x"])
        self.assertEqual(by_id.call_args.args[0], tap_hubspot.get_url("deals_detail", deal_id="5%2F..%2F6%3Fx"))


@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestJournalPortal(JournalConfigTestCase):

    def ctx(self):
        return journal_ctx()

    def test_portal_id_in_the_config_is_never_used(self, check):
        tap_hubspot.CONFIG["portal_id"] = 123
        with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None), \
             self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            result = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        self.assertIn("portal id", "".join(logs.output))
        check.assert_not_called()

    def test_token_is_refreshed_first_when_none_was_acquired_yet(self, _check):
        tap_hubspot.CONFIG["token_expires"] = None

        def refresh():
            tap_hubspot.TOKEN_PORTAL_ID = 456

        with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None), \
             patch("tap_hubspot.acquire_access_token_from_refresh_token", side_effect=refresh) as acquire:
            _, client = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        acquire.assert_called_once()
        self.assertEqual(client.portal_id, 456)

    @patch("requests.post")
    def test_refresh_response_without_a_usable_hub_id_leaves_no_portal(self, post, _check):
        for body in ({}, {"hub_id": None}, {"hub_id": "12x"}, {"hub_id": True}):
            with self.subTest(body=body), patch.object(tap_hubspot, "TOKEN_PORTAL_ID", 4242):
                post.return_value = response(200, dict(body, access_token="a", refresh_token="r", expires_in=1800))
                tap_hubspot.acquire_access_token_from_refresh_token()
                self.assertIsNone(tap_hubspot.TOKEN_PORTAL_ID)

    def test_journal_client_redacts_the_crm_tokens(self, _check):
        _, client = journal_hydration.get_journal_streams({}, [tap_stream("contacts")], self.ctx(), {})
        self.assertEqual(client.redact("oauth-token oauth-refresh-token secret"), "********** ********** **********")

    @patch("requests.post")
    def test_portal_id_comes_from_the_refresh_response(self, post, _check):
        post.return_value = response(200, {"access_token": "a", "refresh_token": "r",
                                           "expires_in": 1800, "hub_id": 4242})
        with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None):
            tap_hubspot.acquire_access_token_from_refresh_token()
            self.assertEqual(tap_hubspot.TOKEN_PORTAL_ID, 4242)


def steady_server_subscription(_client, subscription_id):
    """The server's copy of a subscription that journal_state() stores."""
    return steady_client([]).get_subscription(subscription_id)


@patch("singer.write_state")
@patch("tap_hubspot.generate_custom_streams", return_value={})
@patch("tap_hubspot.webhooks_journal.sync", side_effect=lambda state, client, streams: state)
@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.get_subscription", new=steady_server_subscription)
@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.delete_subscription")
@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestUnusedSubscriptionsInSync(JournalConfigTestCase):

    def catalog(self):
        return {"streams": [{"stream": s, "tap_stream_id": s, "schema": {},
                             "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}
                            for s in ("contacts", "owners", "deals")]}

    def streams(self):
        return [tap_stream("contacts"), tap_stream("owners"), tap_stream("deals")]

    def test_journal_mode_off_deletes_the_stored_subscriptions_and_polls(self, check, delete, journal_sync, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        state = journal_state(baseline_polled=["contacts"], subscriptions={"0-1": 101})
        streams = self.streams()
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync(state, self.catalog())

        check.assert_called_once()
        delete.assert_called_once_with(101)
        self.assertEqual(stored_ids(state), {})
        self.assertEqual(baseline_polled_streams(state), ["contacts"])
        journal_sync.assert_not_called()
        streams[0].sync.assert_called_once()

    def test_journal_mode_off_with_nothing_stored_never_requests_a_token(self, check, delete, _js, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        with patch("tap_hubspot.STREAMS", self.streams()):
            tap_hubspot.do_sync({}, self.catalog())
        check.assert_not_called()
        delete.assert_not_called()

    def test_only_subscriptions_of_streams_not_in_journal_mode_are_deleted(self, _check, delete, journal_sync, _c, _ws):
        state = journal_state(subscriptions={"0-1": 101, "0-5": 105})
        with patch("tap_hubspot.STREAMS", self.streams()):
            tap_hubspot.do_sync(state, self.catalog())
        delete.assert_called_once_with(105)
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual([s.tap_stream_id for s in journal_sync.call_args.args[2]], ["contacts", "deals"])

    def test_deselected_journal_stream_has_its_subscription_deleted(self, _check, delete, journal_sync, _c, _ws):
        catalog = self.catalog()
        catalog["streams"][2]["metadata"][0]["metadata"]["selected"] = False
        state = journal_state(subscriptions={"0-1": 101, "0-3": 103})
        with patch("tap_hubspot.STREAMS", self.streams()):
            tap_hubspot.do_sync(state, catalog)
        delete.assert_called_once_with(103)
        self.assertEqual([s.tap_stream_id for s in journal_sync.call_args.args[2]], ["contacts"])

    def test_failed_delete_does_not_fail_the_sync(self, _check, delete, _js, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        delete.side_effect = webhooks_journal.WebhooksJournalException("HTTP 500")
        state = journal_state(subscriptions={"0-1": 101})
        streams = self.streams()
        with patch("tap_hubspot.STREAMS", streams), self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            tap_hubspot.do_sync(state, self.catalog())
        self.assertEqual(stored_ids(state), {"0-1": 101})
        streams[0].sync.assert_called_once()

    def test_subscriptions_are_kept_when_the_journal_cant_be_used(self, check, delete, _js, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        tap_hubspot.CONFIG["api_key"] = "pat-123"
        state = journal_state(subscriptions={"0-1": 101})
        with patch("tap_hubspot.STREAMS", self.streams()), \
             self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            tap_hubspot.do_sync(state, self.catalog())
        check.assert_not_called()
        delete.assert_not_called()
        self.assertEqual(stored_ids(state), {"0-1": 101})


CUSTOM_OBJECT_SCHEMA = tap_hubspot.load_schema_file("shared/custom_objects")


class TestJournalAssociatedObjectTypes(unittest.TestCase):

    def associated(self, stream_id, catalog=None, selected=()):
        catalog = catalog or v3_catalog(stream_id)
        ctx = tap_hubspot.Context({"streams": [catalog] + [v3_catalog(other) for other in selected]})
        return journal_hydration.get_journal_associated_object_type_ids(stream_id, ctx)

    def test_contacts_follow_the_tickets_and_deals_they_emit(self):
        # The contacts schema has no companies key, so polling never emits those.
        self.assertEqual(self.associated("contacts"), ("0-3", "0-5"))

    def test_tickets_follow_their_contacts_companies_and_deals(self):
        self.assertEqual(self.associated("tickets"), ("0-1", "0-2", "0-3"))

    def test_deals_follow_the_lists_they_emit_when_associations_are_requested(self):
        self.assertEqual(self.associated("deals"), ("0-1", "0-2", "0-3"))

    def test_deals_without_selected_associations_follow_none(self):
        catalog = v3_catalog("deals")
        catalog["metadata"] = [item for item in catalog["metadata"]
                               if item["breadcrumb"] != ["properties", "associations"]]
        self.assertEqual(self.associated("deals", catalog), ())

    def test_deselected_associations_follow_none(self):
        for stream_id in ("contacts", "tickets", "deals"):
            with self.subTest(stream_id=stream_id):
                self.assertEqual(self.associated(stream_id, v3_catalog(stream_id, associations_selected=False)), ())

    def test_companies_follow_contacts_only_for_contacts_by_company(self):
        self.assertEqual(self.associated("companies"), ())
        self.assertEqual(self.associated("companies", selected=["contacts_by_company"]), ("0-1",))

    def test_custom_objects_follow_the_engagements_and_records_they_emit(self):
        self.assertEqual(self.associated("cars", v3_catalog("cars", schema=CUSTOM_OBJECT_SCHEMA)),
                         ("0-1", "0-2", "0-27", "0-3", "0-46", "0-47", "0-48", "0-49", "0-5"))

    def test_custom_object_schema_without_associations_follows_none(self):
        schema = copy.deepcopy(CUSTOM_OBJECT_SCHEMA)
        del schema["properties"]["associations"]
        self.assertEqual(self.associated("cars", v3_catalog("cars", schema=schema)), ())

    def test_emitted_type_without_a_known_object_type_follows_every_type(self):
        schema = schema_with_association_keys(["contacts", "conversation sessions"])
        self.assertIsNone(self.associated("cars", v3_catalog("cars", schema=schema)))


def selected_catalog(stream_id, schema=None):
    return {"stream": stream_id, "tap_stream_id": stream_id, "table_name": stream_id, "schema": schema or {},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}


def company_row(company_id):
    return {"companyId": company_id,
            "properties": {"hs_lastmodifieddate": {"value": "1762000000000", "timestamp": 1762000000000}}}


COMPANY_SCHEMA = {"type": "object", "properties": {"companyId": {"type": ["null", "integer"]}}}
SCHEMAS = {"companies": COMPANY_SCHEMA,
           "contacts_by_company": {"type": "object", "properties": {"company-id": {"type": ["null", "string"]},
                                                                    "contact-id": {"type": ["null", "string"]}}}}


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(COMPANY_SCHEMA))
class TestCompaniesPollTwiceInOneRun(JournalConfigTestCase):

    def test_second_companies_poll_starts_from_the_first_page(self, _load, _wr, _ws, _wst):
        pages = [response(200, {"companies": [company_row(1)], "has-more": True, "offset": 5}),
                 response(200, {"companies": [company_row(2)], "has-more": False})]
        listed_params = []

        def request(url, params=None, **_kwargs):
            if url == tap_hubspot.get_url("companies_all"):
                listed_params.append(dict(params))
                return pages[(len(listed_params) - 1) % 2]
            return response(200, company_row(int(url.split("/")[-1])))

        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies")]})
        with patch("tap_hubspot.request", side_effect=request):
            for _ in range(2):
                tap_hubspot.sync_companies({"currently_syncing": "companies"}, ctx)

        self.assertEqual([params.get("offset") for params in listed_params], [None, 5, None, 5])
        self.assertNotIn("offset", tap_hubspot.default_company_params)


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(SCHEMAS[stream_id]))
class TestJournalContactsByCompany(JournalConfigTestCase):

    def test_journal_companies_write_contacts_by_company_without_an_offset(self, _load, write_record, _ws, write_state):
        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies"),
                                               selected_catalog("contacts_by_company")]})
        associations = response(200, {"results": [{"from": {"id": "9"}, "to": [{"id": "40"}]}]})
        with patch("tap_hubspot.request", return_value=response(200, company_row(9))), \
             patch("tap_hubspot.post_search_endpoint", return_value=associations):
            state = journal_hydration.hydrate_and_emit({}, ctx, "companies", ObjectChanges(["9"], []),
                                                       utc(2026, 12, 1), JournalRun())

        self.assertIn(("contacts_by_company", {"company-id": "9", "contact-id": "40"}),
                      [(call.args[0], call.args[1]) for call in write_record.call_args_list])
        self.assertIsNone(tap_hubspot.singer.get_offset(state, "contacts_by_company"))
        for call in write_state.call_args_list:
            self.assertIsNone(tap_hubspot.singer.get_offset(call.args[0], "contacts_by_company"))

    def test_polling_still_resumes_contacts_by_company_from_its_offset(self, _load, _wr, _ws, _wst):
        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies"),
                                               selected_catalog("contacts_by_company")]})
        associations = response(200, {"results": []})
        with patch("tap_hubspot.post_search_endpoint", return_value=associations):
            state = tap_hubspot._sync_contacts_by_company_batch_read(  # pylint: disable=protected-access
                {"currently_syncing": "companies"}, ctx, [7, 9])
        self.assertEqual(tap_hubspot.singer.get_offset(state, "contacts_by_company"), {"offset": 9})


def journal_stream_for(stream_id, sync, catalogs=None):
    stream = tap_hubspot.Stream(stream_id, sync, ["id"], "updatedAt", "INCREMENTAL")
    ctx = tap_hubspot.Context({"streams": catalogs or [selected_catalog(stream_id)]})
    return journal_hydration.make_journal_stream(stream, ctx, {}, JournalRun())


class TestJournalPollsStartOver(JournalConfigTestCase):

    def polled_state(self, stream_id, state, catalogs=None, restart=True):
        seen = []
        sync = MagicMock(side_effect=lambda state, ctx: seen.append(copy.deepcopy(state)) or state)
        stream = journal_stream_for(stream_id, sync, catalogs)
        with patch("singer.write_state"):
            stream.poll(stream.restart_poll(state) if restart else state)
        return seen[0]["bookmarks"]

    def test_companies_poll_drops_the_page_offsets_and_folds_in_the_earlier_sync_start(self):
        state = {"bookmarks": {
            "companies": {"property_hs_lastmodifieddate": "2026-11-10T00:00:00.000000Z",
                          "current_sync_start": "2026-11-05T00:00:00.000000Z", "offset": {"offset": 77}},
            "contacts_by_company": {"offset": {"offset": 70}}}}
        bookmarks = self.polled_state("companies", state, [selected_catalog("companies"),
                                                           selected_catalog("contacts_by_company")])
        self.assertEqual(bookmarks["companies"]["property_hs_lastmodifieddate"], "2026-11-05T00:00:00.000000Z")
        self.assertIsNone(bookmarks["companies"]["current_sync_start"])
        self.assertFalse(tap_hubspot.singer.get_offset({"bookmarks": bookmarks}, "companies"))
        self.assertFalse(tap_hubspot.singer.get_offset({"bookmarks": bookmarks}, "contacts_by_company"))

    def test_earlier_bookmark_is_kept_and_the_older_key_is_read(self):
        state = {"bookmarks": {"companies": {"hs_lastmodifieddate": "2026-11-01T00:00:00.000000Z",
                                             "current_sync_start": "2026-11-05T00:00:00.000000Z"}}}
        bookmarks = self.polled_state("companies", state)
        self.assertEqual(bookmarks["companies"]["property_hs_lastmodifieddate"], "2026-11-01T00:00:00.000000Z")
        self.assertIsNone(bookmarks["companies"]["current_sync_start"])

    def test_deals_poll_drops_its_page_offset(self):
        state = {"bookmarks": {"deals": {"property_hs_lastmodifieddate": "2026-11-10T00:00:00.000000Z",
                                         "offset": {"offset": 12}}}}
        bookmarks = self.polled_state("deals", state)
        self.assertEqual(bookmarks["deals"]["property_hs_lastmodifieddate"], "2026-11-10T00:00:00.000000Z")
        self.assertFalse(tap_hubspot.singer.get_offset({"bookmarks": bookmarks}, "deals"))

    def test_poll_without_progress_left_behind_leaves_the_bookmark_alone(self):
        state = {"bookmarks": {"contacts": {"updatedAt": "2026-11-10T00:00:00.000000Z"}}}
        bookmarks = self.polled_state("contacts", state)
        self.assertEqual(bookmarks, {"contacts": {"updatedAt": "2026-11-10T00:00:00.000000Z"}})

    def test_journal_streams_poll_without_restarting_resumes_from_the_page_offsets(self):
        state = {"bookmarks": {
            "companies": {"current_sync_start": "2026-11-05T00:00:00.000000Z", "offset": {"offset": 77}},
            "contacts_by_company": {"offset": {"offset": 70}}}}
        bookmarks = self.polled_state("companies", copy.deepcopy(state), [selected_catalog("companies"),
                                                                          selected_catalog("contacts_by_company")],
                                      restart=False)
        self.assertEqual(bookmarks, state["bookmarks"])

    @patch("singer.write_state")
    def test_polling_only_runs_still_resume_from_the_page_offset(self, _write_state):
        tap_hubspot.CONFIG["webhooks_journal"] = False
        seen = []
        stream = tap_hubspot.Stream("deals", MagicMock(side_effect=lambda state, ctx: seen.append(
            copy.deepcopy(state)) or state), ["dealId"], "property_hs_lastmodifieddate", "INCREMENTAL")
        state = {"bookmarks": {"deals": {"offset": {"offset": 12}}}}
        with patch("tap_hubspot.STREAMS", [stream]), \
             patch("tap_hubspot.generate_custom_streams", return_value={}):
            tap_hubspot.do_sync(state, {"streams": [selected_catalog("deals")]})
        self.assertEqual(seen[0]["bookmarks"]["deals"]["offset"], {"offset": 12})


class FakeTypesForbiddenApi:
    """Ticket batch reads with company associations, where the association types read is forbidden."""

    def __init__(self, ids):
        self.ids = ids
        self.get_calls = []

    def post(self, url, body, **_kwargs):
        ids = [item["id"] for item in body["inputs"]]
        if "/crm/v4/associations/" in url:
            return response(200, {"results": [
                {"from": {"id": object_id},
                 "to": [{"toObjectId": 7, "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 26}]}]}
                for object_id in ids]})
        return response(200, {"results": [{"id": object_id, "updatedAt": "2026-11-01T10:00:00.000Z",
                                           "properties": {}} for object_id in ids]})

    def get(self, url, *_args, **_kwargs):
        self.get_calls.append(url)
        if url.endswith("/types"):
            raise tap_hubspot.SourceUnavailableException(b'{"category": "MISSING_SCOPES"}')
        return response(200, {"id": url.split("/")[-1], "associations": {
            "companies": {"results": [{"id": "7", "type": "ticket_to_company"}]}}})


TICKET_SCHEMA = {"type": "object", "properties": {
    "id": {"type": ["null", "string"]},
    "updatedAt": {"type": ["null", "string"], "format": "date-time"},
    "associations": {"type": ["null", "object"], "properties": {"companies": {
        "type": ["null", "object"], "properties": {"results": {"type": ["null", "array"], "items": {
            "type": ["null", "object"], "properties": {"id": {"type": ["null", "string"]},
                                                       "type": {"type": ["null", "string"]}}}}}}}}}}


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(TICKET_SCHEMA))
class TestForbiddenAssociationTypes(JournalConfigTestCase):

    def test_records_are_read_by_id_and_the_types_are_asked_for_once_per_run(self, _load, write_record, _ws, _wst):
        ids = [str(i) for i in range(150)]
        api = FakeTypesForbiddenApi(ids)
        catalog = selected_catalog("tickets", TICKET_SCHEMA)
        catalog["metadata"].append({"breadcrumb": ["properties", "associations"],
                                    "metadata": {"inclusion": "available", "selected": True}})
        with patch("tap_hubspot.post_search_endpoint", side_effect=api.post), \
             patch("tap_hubspot.request", side_effect=api.get), \
             self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            journal_hydration.hydrate_and_emit({}, tap_hubspot.Context({"streams": [catalog]}), "tickets",
                                               ObjectChanges(ids, []), utc(2026, 11, 2), JournalRun())

        records = [call.args[1] for call in write_record.call_args_list]
        self.assertEqual(len(records), 150)
        self.assertTrue(all(record["associations"]["companies"]["results"] == [{"id": "7", "type": "ticket_to_company"}]
                            for record in records))
        self.assertEqual(len([url for url in api.get_calls if url.endswith("/types")]), 1)
        self.assertEqual(len([url for url in api.get_calls if not url.endswith("/types")]), 150)
        self.assertTrue(all("Webhooks Journal:" in line for line in logs.output))


class TestJournalBookmarkCeiling(JournalConfigTestCase):

    def test_bookmark_stops_short_of_the_newest_event_by_the_clock_skew_margin(self):
        state = journal_hydration.advance_journal_bookmark(
            {}, "contacts", tap_hubspot.V3_BOOKMARK_KEYS, utc(2026, 11, 1, 13), utc(2026, 11, 1, 12))
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"],
                         tap_hubspot.utils.strftime(utc(2026, 11, 1, 12) - webhooks_journal.CLOCK_SKEW_MARGIN))

    def test_record_older_than_the_margin_sets_the_bookmark_itself(self):
        state = journal_hydration.advance_journal_bookmark(
            {}, "deals", tap_hubspot.V1_BOOKMARK_KEYS, utc(2026, 11, 1, 10), utc(2026, 11, 1, 12))
        self.assertEqual(state["bookmarks"]["deals"]["property_hs_lastmodifieddate"], "2026-11-01T10:00:00.000000Z")


class TestJournalSpecs(unittest.TestCase):

    def test_each_spec_bookmarks_the_key_polling_replicates_by(self):
        replication_keys = {stream.tap_stream_id: stream.replication_key for stream in tap_hubspot.STREAMS}
        for stream_id, spec in journal_hydration.JOURNAL_SPECS.items():
            with self.subTest(stream_id=stream_id):
                self.assertEqual(spec.bookmark_keys[0], replication_keys[stream_id])
        self.assertEqual(journal_hydration.CUSTOM_OBJECT_SPEC.bookmark_keys[0], "updatedAt")

    def test_unknown_streams_are_read_as_custom_objects(self):
        self.assertIs(journal_hydration.get_spec("cars"), journal_hydration.CUSTOM_OBJECT_SPEC)


class TestCustomObjectTypeIds(unittest.TestCase):

    @patch("tap_hubspot.gen_request_custom_objects", return_value=[
        {"name": "cars", "objectTypeId": "2-555"}, {"name": "contacts", "objectTypeId": "2-9"}])
    def test_sync_mode_returns_each_custom_object_stream_with_its_object_type_id(self, _schemas):
        catalog = {"streams": [selected_catalog("cars"), selected_catalog("custom_object_contacts")]}
        with patch("tap_hubspot.STREAMS", list(tap_hubspot.STREAMS)):
            custom_objects = tap_hubspot.generate_custom_streams("SYNC", catalog)
            self.assertIn("cars", [stream.tap_stream_id for stream in tap_hubspot.STREAMS])
        self.assertEqual(custom_objects, {"cars": "2-555", "custom_object_contacts": "2-9"})


class TestPolledStreamErrors(JournalConfigTestCase):

    @patch("singer.write_state")
    def test_unavailable_stream_error_is_logged_without_credentials(self, _write_state):
        sync = MagicMock(side_effect=tap_hubspot.SourceUnavailableException(b"oauth-token Bearer abc.def"))
        stream = tap_hubspot.Stream("owners", sync, ["id"], "updatedAt", "INCREMENTAL")
        with self.assertLogs(tap_hubspot.LOGGER, level="ERROR") as logs:
            tap_hubspot.sync_stream({}, tap_hubspot.Context({"streams": []}), stream, {})
        self.assertNotIn("oauth-token", "".join(logs.output))
        self.assertNotIn("abc.def", "".join(logs.output))


class FakeCrmServer:
    """
    HubSpot's CRM HTTP endpoints over one set of contacts: the list endpoint
    polling reads and the batch reads journal mode reads answer from the same
    records, so both can be compared.
    """
    ASSOCIATION_TYPES = {"tickets": (16, "contact_to_ticket"), "deals": (4, "contact_to_deal"),
                         "companies": (1, "contact_to_company")}

    def __init__(self):
        self.contacts = {}
        # {(contact id, associated type): [associated ids]}
        self.associations = {}
        self.requests = []

    def put_contact(self, contact_id, updated_at, email, **associations):
        self.contacts[contact_id] = {"updatedAt": updated_at, "email": email}
        for to_type, ids in associations.items():
            self.associations[(contact_id, to_type)] = list(ids)

    def associate(self, contact_id, to_type, to_id):
        self.associations.setdefault((contact_id, to_type), []).append(to_id)

    def _row(self, contact_id, properties):
        record = self.contacts[contact_id]
        return {"id": contact_id, "createdAt": "2026-01-01T00:00:00Z", "updatedAt": record["updatedAt"],
                "archived": False, "properties": {name: record.get(name) for name in properties}}

    def _associated_ids(self, contact_id, to_type):
        return sorted(self.associations.get((contact_id, to_type), []), key=int)

    def _listed(self, contact_id, properties, to_types):
        row = self._row(contact_id, properties)
        associations = {}
        for to_type in to_types:
            ids = self._associated_ids(contact_id, to_type)
            if ids:
                name = self.ASSOCIATION_TYPES[to_type][1]
                associations[to_type] = {"results": [{"id": to_id, "type": name} for to_id in ids]}
        if associations:
            row["associations"] = associations
        return row

    def send(self, prepared, **_kwargs):
        url = urllib.parse.urlsplit(prepared.url)
        params = {key: values[0] for key, values in urllib.parse.parse_qs(url.query).items()}
        self.requests.append(("GET", url.path))
        if url.path == "/crm/v3/schemas":
            return response(200, {"results": []})
        if url.path == "/crm/v3/properties/contacts":
            return response(200, {"results": [{"name": "email", "type": "string"}]})
        if url.path == "/crm/v3/objects/contacts":
            properties = params["properties"].split(",")
            to_types = params["associations"].split(",")
            return response(200, {"results": [self._listed(contact_id, properties, to_types)
                                              for contact_id in sorted(self.contacts, key=int)]})
        prefix = "/crm/v3/associations/contacts/"
        if url.path.startswith(prefix) and url.path.endswith("/types"):
            type_id, name = self.ASSOCIATION_TYPES[url.path[len(prefix):-len("/types")]]
            return response(200, {"results": [{"id": type_id, "name": name}]})
        raise AssertionError("unexpected GET " + url.path)

    def post(self, url, **kwargs):
        path = urllib.parse.urlsplit(url).path
        body = kwargs["json"]
        ids = [item["id"] for item in body["inputs"]]
        self.requests.append(("POST", path))
        if path == "/crm/v3/objects/contacts/batch/read":
            return response(200, {"results": [self._row(contact_id, body["properties"])
                                              for contact_id in ids if contact_id in self.contacts]})
        prefix = "/crm/v4/associations/contacts/"
        if path.startswith(prefix) and path.endswith("/batch/read"):
            to_type = path[len(prefix):-len("/batch/read")]
            type_id = self.ASSOCIATION_TYPES[to_type][0]
            return response(200, {"results": [
                {"from": {"id": contact_id},
                 "to": [{"toObjectId": int(to_id),
                         "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": type_id, "label": None}]}
                        for to_id in self._associated_ids(contact_id, to_type)]}
                for contact_id in ids if self._associated_ids(contact_id, to_type)]})
        raise AssertionError("unexpected POST " + path)


class TestJournalModeEndToEnd(JournalConfigTestCase):
    """do_sync through the journal sync, the tap's journal streams and hydration, over fake HTTP."""

    FIRST_RUN = utc(2026, 11, 30, 12)
    SECOND_RUN = utc(2026, 11, 30, 13)

    def setUp(self):
        super().setUp()
        tap_hubspot.CONFIG["webhooks_journal"] = True
        self.crm = FakeCrmServer()
        self.crm.put_contact("101", "2026-11-29T10:00:00.000Z", "a@example.com", tickets=["9"])
        self.crm.put_contact("102", "2026-11-29T11:00:00.000Z", "b@example.com")
        self.crm.put_contact("103", "2026-11-29T09:00:00.000Z", "c@example.com", deals=["5"])
        self.journal = FakeClient([], latest=off("pinned"))

    def run_sync(self, state, now):
        """(the Singer messages do_sync wrote, the final state) for one run at `now`."""
        output = io.StringIO()
        with patch.object(tap_hubspot.SESSION, "send", side_effect=self.crm.send), \
             patch("requests.post", side_effect=self.crm.post), \
             patch.object(webhooks_journal, "WebhooksJournalClient", lambda *_args, **_kwargs: self.journal), \
             patch.object(singer.utils, "now", return_value=now), \
             patch("time.sleep"), \
             patch("tap_hubspot.STREAMS", list(tap_hubspot.STREAMS)), \
             contextlib.redirect_stdout(output):
            tap_hubspot.do_sync(state, {"streams": [v3_catalog("contacts")]})
        messages = [json.loads(line) for line in output.getvalue().splitlines()]
        states = [message["value"] for message in messages if message["type"] == "STATE"]
        return messages, states[-1]

    @staticmethod
    def records(messages):
        return [(message["stream"], message["record"]) for message in messages if message["type"] == "RECORD"]

    def subscriptions(self, verified_at):
        return {"0-1": {"id": 1000, "verified_at": verified_at}}

    def test_first_run_polls_and_the_next_reads_changes_deletes_and_association_changes_from_the_journal(self):
        messages, state = self.run_sync({}, self.FIRST_RUN)

        self.assertEqual([(stream_id, record["id"], record["property_email"])
                          for stream_id, record in self.records(messages)],
                         [("contacts", "101", "a@example.com"), ("contacts", "102", "b@example.com"),
                          ("contacts", "103", "c@example.com")])
        self.assertEqual(state, {
            "currently_syncing": None,
            "bookmarks": {
                "contacts": {"updatedAt": "2026-11-29T11:00:00.000000Z", webhooks_journal.BASELINE_POLLED_KEY: True},
                webhooks_journal.BOOKMARK_KEY: {
                    "portal_id": 123, "offset": off("pinned"),
                    webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY: self.subscriptions("2026-11-30T12:00:00.000000Z"),
                    webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY: {
                        "0-1": {"id": 1001, "verified_at": "2026-11-30T12:00:00.000000Z"}}}}})

        self.crm.contacts["101"].update(updatedAt="2026-11-30T12:30:00.000Z", email="a2@example.com")
        del self.crm.contacts["102"]
        self.crm.associate("103", "tickets", "9")
        self.journal.pages = [[entry(off("o1"), "u1")]]
        self.journal.files = {"u1": {"journalEvents": [
            event("UPDATE", 101, occurred_at="2026-11-30T12:30:00Z"),
            event("DELETE", 102, occurred_at="2026-11-30T12:31:00Z"),
            dict(event("ASSOCIATION_ADDED", 0, occurred_at="2026-11-30T12:32:00Z"), type="association",
                 fromObjectTypeId="0-1", fromObjectId=103, toObjectTypeId="0-5", toObjectId=9)]}}
        del self.crm.requests[:]

        messages, state = self.run_sync(state, self.SECOND_RUN)

        self.assertNotIn(("GET", "/crm/v3/objects/contacts"), self.crm.requests)
        journal_records = self.records(messages)
        self.assertEqual([(record["id"], record["property_email"]) for _, record in journal_records],
                         [("101", "a2@example.com"), ("103", "c@example.com")])
        self.assertEqual(journal_records[1][1]["associations"]["tickets"],
                         {"results": [{"id": "9", "type": "contact_to_ticket"}]})
        self.assertEqual(state, {
            "currently_syncing": None,
            "bookmarks": {
                "contacts": {"updatedAt": "2026-11-30T12:27:00.000000Z", webhooks_journal.BASELINE_POLLED_KEY: True},
                webhooks_journal.BOOKMARK_KEY: {
                    "portal_id": 123, "offset": off("o1"),
                    webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY: self.subscriptions("2026-11-30T13:00:00.000000Z"),
                    webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY: {
                        "0-1": {"id": 1001, "verified_at": "2026-11-30T13:00:00.000000Z"}}}}})

        tap_hubspot.CONFIG["webhooks_journal"] = False
        polled, _ = self.run_sync({}, self.SECOND_RUN)
        polled_by_id = {record["id"]: (stream_id, record) for stream_id, record in self.records(polled)}
        self.assertEqual(journal_records, [polled_by_id["101"], polled_by_id["103"]])


if __name__ == "__main__":
    unittest.main()
