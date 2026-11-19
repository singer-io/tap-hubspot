import copy
import datetime
import unittest
from unittest.mock import MagicMock, patch

import requests

import tap_hubspot
from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import JournalStream, ObjectChanges


def utc(*args):
    return datetime.datetime(*args, tzinfo=datetime.timezone.utc)


def response(status_code, body=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body
    resp.text = text
    return resp


V3_SCHEMA = {
    "type": "object",
    "properties": {
        "id": {"type": ["null", "string"]},
        "updatedAt": {"type": ["null", "string"], "format": "date-time"},
        "archived": {"type": ["null", "boolean"]},
        "associations": {
            "type": ["null", "object"],
            "properties": {
                "companies": {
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
            },
        },
        "properties": {"type": ["null", "object"],
                       "properties": {"email": {"type": ["null", "string"]}}},
        "property_email": {"type": ["null", "string"]},
    },
}

V3_ROW = {
    "id": "101",
    "updatedAt": "2026-11-01T10:00:00.000Z",
    "archived": False,
    "properties": {"email": "a@example.com"},
    "associations": {"companies": {"results": [{"id": "7", "type": "contact_to_company"}]}},
}


def v3_catalog(stream_id, associations_selected=True):
    return {
        "stream": stream_id,
        "tap_stream_id": stream_id,
        "table_name": stream_id,
        "schema": V3_SCHEMA,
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


def records_written(write_record):
    return [(c.args[0], c.args[1]) for c in write_record.call_args_list]


class TestParseStreamList(unittest.TestCase):

    def test_accepts_a_list(self):
        self.assertEqual(webhooks_journal.parse_stream_list(["contacts", " deals "]), ["contacts", "deals"])

    def test_accepts_a_comma_separated_string(self):
        self.assertEqual(webhooks_journal.parse_stream_list("contacts, deals,,tickets "),
                         ["contacts", "deals", "tickets"])

    def test_accepts_a_json_list_string(self):
        self.assertEqual(webhooks_journal.parse_stream_list('["contacts", "companies"]'),
                         ["contacts", "companies"])

    def test_empty_values_mean_off(self):
        for value in (None, "", "  ", []):
            self.assertEqual(webhooks_journal.parse_stream_list(value), [])


def event(action, object_id, object_type_id="0-1", occurred_at="2026-11-01T10:00:00.000Z"):
    return {"type": "crmObject", "portalId": 123, "action": action, "objectTypeId": object_type_id,
            "objectId": object_id, "occurredAt": occurred_at}


class TestCollapseEvents(unittest.TestCase):

    def test_collapses_to_one_change_per_object_with_last_action_winning(self):
        events = [event("CREATE", 1), event("UPDATE", 2), event("UPDATE", 1), event("UPDATE", 1)]
        changes, counts = webhooks_journal.collapse_events(events, {"0-1"})
        self.assertEqual(changes["0-1"], ObjectChanges(["2", "1"], []))
        self.assertEqual(counts["hydrate"], 4)

    def test_delete_as_last_action_suppresses_hydration(self):
        events = [event("UPDATE", 1), event("DELETE", 1), event("UPDATE", 2)]
        changes, _ = webhooks_journal.collapse_events(events, {"0-1"})
        self.assertEqual(changes["0-1"], ObjectChanges(["2"], ["1"]))

    def test_restore_after_delete_hydrates(self):
        changes, _ = webhooks_journal.collapse_events([event("DELETE", 1), event("RESTORE", 1)], {"0-1"})
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))

    def test_merge_hydrates_the_surviving_id(self):
        merge = dict(event("MERGE", 5), mergedObjectIds=[6, 7])
        changes, _ = webhooks_journal.collapse_events([merge], {"0-1"})
        self.assertEqual(changes["0-1"], ObjectChanges(["5"], []))

    def test_every_event_lands_in_a_reported_bucket(self):
        association = {"type": "association", "action": "ASSOCIATION_ADDED", "fromObjectId": 1, "toObjectId": 2}
        events = [event("UPDATE", 1), event("UPDATE", 9, "0-3"), association, "garbage", event("DELETE", 3)]
        changes, counts = webhooks_journal.collapse_events(events, {"0-1"})
        self.assertEqual(counts, {"hydrate": 1, "delete": 1, "other_object_type": 1, "unrecognized": 2})
        self.assertEqual(list(changes), ["0-1"])


class FakeClient:
    """Records the order of journal calls and replays scripted journal pages."""

    def __init__(self, log, pages=None, latest="offset-latest", portal_id=123):
        self.log = log
        self.pages = list(pages or [])
        self.latest = latest
        self.portal_id = portal_id
        self.failing_subscriptions = set()
        self.files = {}

    def ensure_subscription(self, object_type_id):
        self.log.append(("subscribe", object_type_id))
        if object_type_id in self.failing_subscriptions:
            raise webhooks_journal.WebhooksJournalError("HTTP 403")

    def latest_offset(self):
        self.log.append(("latest",))
        return self.latest

    def entries_after(self, offset, count=webhooks_journal.ENTRIES_PER_CHUNK):
        self.log.append(("entries_after", offset))
        page = self.pages.pop(0) if self.pages else []
        if isinstance(page, Exception):
            raise page
        return page

    def download_entry(self, url):
        return self.files[url]


def fake_stream(log, stream_id, object_type_id, emit=None):
    def poll(state):
        log.append(("poll", stream_id))
        return state

    def default_emit(state, changes, ceiling):
        log.append(("emit", stream_id, changes, ceiling, state[webhooks_journal.STATE_KEY].get("offset")))
        return state

    return JournalStream(stream_id, object_type_id, poll, emit or default_emit)


def entry(offset, url):
    return {"url": url, "currentOffset": offset, "expiresAt": "2026-11-01T11:00:00Z"}


@patch("singer.write_state")
class TestJournalSync(unittest.TestCase):

    def test_first_run_subscribes_then_pins_latest_then_polls_then_marks(self, _write_state):
        log = []
        client = FakeClient(log)
        state = {}
        streams = [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("subscribe", "0-1"), ("subscribe", "0-3"), ("latest",),
                               ("poll", "contacts"), ("poll", "deals"),
                               ("entries_after", "offset-latest")])
        self.assertEqual(state[webhooks_journal.STATE_KEY],
                         {"portal_id": 123, "offset": "offset-latest", "backfilled": ["contacts", "deals"]})

    def test_offset_is_written_only_after_the_chunk_is_emitted(self, write_state):
        log = []
        client = FakeClient(log, pages=[[entry("o1", "u1"), entry("o2", "u2")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1, occurred_at="2026-11-01T10:00:00Z")]},
                        "u2": {"journalEvents": [event("UPDATE", 2, occurred_at="2026-11-01T10:05:00Z"),
                                                 event("DELETE", 3)]}}
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o0", "backfilled": ["contacts"]}}
        streams = [fake_stream(log, "contacts", "0-1")]

        state = webhooks_journal.sync(state, client, streams)

        emits = [item for item in log if item[0] == "emit"]
        self.assertEqual(emits, [("emit", "contacts", ObjectChanges(["1", "2"], ["3"]),
                                  utc(2026, 11, 1, 10, 5), "o0")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], "o2")
        self.assertNotIn(("poll", "contacts"), log)
        self.assertTrue(write_state.called)

    def test_offset_does_not_move_when_emitting_fails(self, _write_state):
        log = []
        client = FakeClient(log, pages=[[entry("o1", "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1)]}}
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o0", "backfilled": ["contacts"]}}

        def failing_emit(state, changes, ceiling):
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", failing_emit)])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], "o0")

    def test_full_pages_keep_reading_from_the_newest_offset(self, _write_state):
        log = []
        full_page = [entry("o{}".format(i), "u") for i in range(webhooks_journal.ENTRIES_PER_CHUNK)]
        client = FakeClient(log, pages=[full_page, [entry("last", "u")]])
        client.files = {"u": {"journalEvents": []}}
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o-start", "backfilled": ["contacts"]}}

        state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        reads = [item for item in log if item[0] == "entries_after"]
        self.assertEqual(reads, [("entries_after", "o-start"), ("entries_after", "o99")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], "last")

    def test_aged_out_offset_repins_latest_and_polls_every_journal_stream_again(self, _write_state):
        log = []
        client = FakeClient(log, pages=[webhooks_journal.JournalOffsetNotFoundException("gone")],
                            latest="offset-new")
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o-old",
                                              "backfilled": ["contacts", "deals"]}}
        streams = [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")]

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log[2:], [("entries_after", "o-old"), ("latest",),
                                   ("poll", "contacts"), ("poll", "deals")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], "offset-new")
        self.assertEqual(state[webhooks_journal.STATE_KEY]["backfilled"], ["contacts", "deals"])

    def test_empty_journal_when_pinned_reads_from_earliest(self, _write_state):
        log = []
        client = FakeClient(log, latest=None)
        state = webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[-1], ("entries_after", None))
        self.assertIsNone(state[webhooks_journal.STATE_KEY]["offset"])

    def test_failed_subscription_polls_the_stream_and_forgets_its_backfill(self, _write_state):
        log = []
        client = FakeClient(log)
        client.failing_subscriptions = {"0-3"}
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o0",
                                              "backfilled": ["contacts", "deals"]}}

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertIn(("poll", "deals"), log)
        self.assertNotIn(("poll", "contacts"), log)
        self.assertEqual(state[webhooks_journal.STATE_KEY]["backfilled"], ["contacts"])

    def test_stream_not_opted_in_any_more_must_be_polled_again_before_rejoining(self, _write_state):
        log = []
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o0",
                                              "backfilled": ["contacts", "tickets"]}}
        state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["backfilled"], ["contacts"])

    def test_unreadable_stream_is_skipped_and_polled_from_its_bookmark_next_run(self, _write_state):
        log = []
        client = FakeClient(log, pages=[[entry("o1", "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        state = {webhooks_journal.STATE_KEY: {"portal_id": 123, "offset": "o0",
                                              "backfilled": ["contacts", "deals"]}}

        def forbidden(state, changes, ceiling):
            raise webhooks_journal.StreamUnavailableException("HTTP 403")

        with self.assertLogs(webhooks_journal.LOGGER, level="ERROR"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", forbidden),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertEqual(state[webhooks_journal.STATE_KEY]["backfilled"], ["deals"])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], "o1")
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])

    def test_state_for_another_portal_starts_over(self, _write_state):
        log = []
        state = {webhooks_journal.STATE_KEY: {"portal_id": 999, "offset": "o0", "backfilled": ["contacts"]}}
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertIn(("latest",), log)
        self.assertIn(("poll", "contacts"), log)
        self.assertEqual(state[webhooks_journal.STATE_KEY]["portal_id"], 123)


@patch("time.sleep")
class TestWebhooksJournalClient(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_journal_not_found_raises_offset_not_found(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(
            404, {"status": "error", "category": "OBJECT_NOT_FOUND",
                  "subCategory": "WebhooksJournalErrorType.JOURNAL_NOT_FOUND"})
        with self.assertRaises(webhooks_journal.JournalOffsetNotFoundException):
            client.entries_after("o1")
        self.assertEqual(client.session.request.call_count, 1)
        args, kwargs = client.session.request.call_args
        self.assertEqual(args[1], webhooks_journal.JOURNAL_URL + "/batch/o1/next/100")
        self.assertEqual(kwargs["params"], {"installPortalId": 123})
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_other_not_found_errors_are_not_mistaken_for_an_aged_out_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        with self.assertRaises(webhooks_journal.WebhooksJournalError) as raised:
            client.entries_after("o1")
        self.assertNotIsInstance(raised.exception, webhooks_journal.JournalOffsetNotFoundException)

    def test_reading_from_earliest_when_no_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"results": [entry("o1", "u1")]})
        self.assertEqual(client.entries_after(None), [entry("o1", "u1")])
        self.assertEqual(client.session.request.call_args.args[1],
                         webhooks_journal.JOURNAL_URL + "/batch/earliest/100")

    def test_page_with_failed_entries_is_retried_not_skipped(self, _sleep):
        client = self.client()
        failed = response(200, {"results": [entry("o2", "u2")], "errors": [{"context": {"offset": ["o1"]}}]})
        client.session.request.side_effect = [failed, response(200, {"results": [entry("o1", "u1")]})]
        self.assertEqual(client.entries_after("o0"), [entry("o1", "u1")])

    def test_latest_offset_of_an_empty_journal_is_none(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        self.assertIsNone(client.latest_offset())

    def test_subscription_is_upserted_for_the_portal(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 1})
        client.ensure_subscription("2-999")
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("POST", webhooks_journal.SUBSCRIPTIONS_URL))
        self.assertEqual(kwargs["json"], {"subscriptionType": "OBJECT", "objectTypeId": "2-999",
                                          "portalId": 123, "actions": webhooks_journal.OBJECT_ACTIONS})

    def test_token_auth_error_makes_the_journal_unavailable_without_retrying(self, _sleep):
        client = self.client()
        client.session.post.return_value = response(401, {"status": "BAD_CLIENT_ID"}, text="BAD_CLIENT_ID")
        with self.assertRaises(webhooks_journal.JournalUnavailableException):
            client.check_available()
        self.assertEqual(client.session.post.call_count, 1)

    def test_token_network_failure_makes_the_journal_unavailable(self, _sleep):
        client = self.client()
        client.session.post.side_effect = requests.exceptions.ConnectionError("down")
        with self.assertRaises(webhooks_journal.JournalUnavailableException):
            client.check_available()

    def test_token_is_requested_with_client_credentials(self, _sleep):
        client = self.client()
        client.check_available()
        client.check_available()
        self.assertEqual(client.session.post.call_count, 1)
        data = client.session.post.call_args.kwargs["data"]
        self.assertEqual(data["grant_type"], "client_credentials")
        self.assertEqual(data["scope"], webhooks_journal.SCOPES)


class JournalConfigTestCase(unittest.TestCase):

    def setUp(self):
        self.saved_config = copy.deepcopy(tap_hubspot.CONFIG)
        tap_hubspot.CONFIG.update({"client_id": "client-id", "client_secret": "secret", "portal_id": 123,
                                   "api_key": None, "hapikey": None, "access_token": "oauth-token",
                                   "start_date": "2020-01-01T00:00:00Z",
                                   "webhooks_journal_streams": "contacts,deals"})

    def tearDown(self):
        tap_hubspot.CONFIG.clear()
        tap_hubspot.CONFIG.update(self.saved_config)


def stream(stream_id, sync=None):
    return tap_hubspot.Stream(stream_id, sync or MagicMock(side_effect=lambda state, ctx: state),
                              ["id"], "updatedAt", "INCREMENTAL")


@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestGetJournalStreams(JournalConfigTestCase):

    def ctx(self):
        return tap_hubspot.Context({"streams": []})

    def test_opted_in_selected_streams_get_journal_streams(self, _check):
        selected = [stream("contacts"), stream("owners"), stream("deals")]
        streams, client = tap_hubspot.get_journal_streams(selected, self.ctx(), [])
        self.assertEqual([(s.tap_stream_id, s.object_type_id) for s in streams],
                         [("contacts", "0-1"), ("deals", "0-3")])
        self.assertEqual(client.portal_id, 123)

    def test_off_when_not_configured(self, check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        self.assertEqual(tap_hubspot.get_journal_streams([stream("contacts")], self.ctx(), []), ([], None))
        check.assert_not_called()

    def test_unsupported_streams_are_polled_with_a_warning(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = ["owners"]
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = tap_hubspot.get_journal_streams([stream("owners")], self.ctx(), [])
        self.assertEqual(result, ([], None))

    def test_custom_objects_use_the_object_type_id_from_the_schemas_response(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = ["cars"]
        with patch.dict(tap_hubspot.CUSTOM_OBJECT_TYPE_IDS, {"cars": "2-555"}):
            streams, _ = tap_hubspot.get_journal_streams([stream("cars")], self.ctx(), ["cars"])
        self.assertEqual(streams[0].object_type_id, "2-555")

    def test_falls_back_to_polling_without_client_credentials(self, check):
        tap_hubspot.CONFIG["client_secret"] = None
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = tap_hubspot.get_journal_streams([stream("contacts")], self.ctx(), [])
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_with_api_key_auth(self, check):
        tap_hubspot.CONFIG["api_key"] = "pat-123"
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = tap_hubspot.get_journal_streams([stream("contacts")], self.ctx(), [])
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_when_the_token_request_fails(self, check):
        check.side_effect = webhooks_journal.JournalUnavailableException("HTTP 401 BAD_CLIENT_ID")
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            result = tap_hubspot.get_journal_streams([stream("contacts")], self.ctx(), [])
        self.assertEqual(result, ([], None))
        self.assertIn("BAD_CLIENT_ID", "".join(logs.output))


@patch("singer.write_state")
@patch("tap_hubspot.generate_custom_streams", return_value=[])
@patch("tap_hubspot.webhooks_journal.sync", side_effect=lambda state, client, streams: state)
@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestDoSyncWiring(JournalConfigTestCase):

    def catalog(self):
        return {"streams": [{"stream": s, "tap_stream_id": s, "schema": {},
                             "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}
                            for s in ("contacts", "owners", "deals")]}

    def test_journal_streams_sync_together_and_other_streams_poll(self, _check, journal_sync, _custom, _ws):
        streams = [stream("contacts"), stream("owners"), stream("deals")]
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())

        journal_sync.assert_called_once()
        self.assertEqual([s.tap_stream_id for s in journal_sync.call_args.args[2]], ["contacts", "deals"])
        streams[0].sync.assert_not_called()
        streams[1].sync.assert_called_once()
        streams[2].sync.assert_not_called()

    def test_streams_not_opted_in_sync_exactly_as_before(self, _check, journal_sync, _custom, _ws):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        streams = [stream("contacts"), stream("owners"), stream("deals")]
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())

        journal_sync.assert_not_called()
        for polled in streams:
            polled.sync.assert_called_once()

    def test_journal_backfill_poll_runs_the_streams_normal_sync(self, _check, journal_sync, _custom, _ws):
        streams = [stream("contacts"), stream("owners"), stream("deals")]
        journal_sync.side_effect = lambda state, client, journal_streams: journal_streams[0].poll(state)
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync({}, self.catalog())
        streams[0].sync.assert_called_once()


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(V3_SCHEMA))
class TestHydration(JournalConfigTestCase):

    def ctx(self, catalog):
        return tap_hubspot.Context({"streams": [catalog]})

    def test_v3_record_read_by_id_is_emitted_like_the_polled_record(self, _load, write_record, _ws, _wst):
        catalog = v3_catalog("contacts")
        ctx = self.ctx(catalog)
        state = {"currently_syncing": "contacts"}

        with patch("tap_hubspot.request", return_value=response(200, {"results": [copy.deepcopy(V3_ROW)]})):
            tap_hubspot.sync_contacts(copy.deepcopy(state), ctx)
        polled = records_written(write_record)
        write_record.reset_mock()

        with patch("tap_hubspot.request", return_value=response(200, copy.deepcopy(V3_ROW))) as by_id:
            tap_hubspot.hydrate_and_emit(copy.deepcopy(state), ctx, "contacts",
                                         ObjectChanges(["101"], []), utc(2026, 11, 2), {})
        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(polled[0][1]["associations"],
                         {"companies": {"results": [{"id": "7", "type": "contact_to_company"}]}})
        url, params = by_id.call_args.args
        self.assertEqual(url, tap_hubspot.get_url("contacts") + "/101")
        self.assertEqual(params, {"properties": "email", "associations": "tickets,companies,deals",
                                  "archived": False})

    def test_v3_records_are_batch_read_when_associations_are_not_emitted(self, _load, write_record, _ws, _wst):
        catalog = v3_catalog("contacts", associations_selected=False)
        ids = [str(i) for i in range(150)]
        batches = [response(200, {"results": [dict(V3_ROW, id=i) for i in ids[:100]]}),
                   response(200, {"results": [dict(V3_ROW, id=i) for i in ids[100:]]})]
        with patch("tap_hubspot.post_search_endpoint", side_effect=batches) as batch_read:
            tap_hubspot.hydrate_and_emit({}, self.ctx(catalog), "contacts", ObjectChanges(ids, []),
                                         utc(2026, 11, 2), {})

        self.assertEqual(batch_read.call_count, 2)
        url, body = batch_read.call_args_list[0].args
        self.assertEqual(url, tap_hubspot.get_url("contacts") + "/batch/read")
        self.assertEqual(body, {"inputs": [{"id": i} for i in ids[:100]], "properties": ["email"]})
        self.assertEqual(batch_read.call_args_list[0].kwargs, {"params": {"archived": False}})
        self.assertEqual(len(records_written(write_record)), 150)
        self.assertNotIn("associations", records_written(write_record)[0][1])

    def test_records_gone_when_hydrated_are_skipped(self, _load, write_record, _ws, _wst):
        catalog = v3_catalog("contacts")
        with patch("tap_hubspot.request", side_effect=[None, response(200, copy.deepcopy(V3_ROW))]):
            tap_hubspot.hydrate_and_emit({}, self.ctx(catalog), "contacts", ObjectChanges(["100", "101"], []),
                                         utc(2026, 11, 2), {})
        self.assertEqual([record["id"] for _, record in records_written(write_record)], ["101"])

    def test_deleted_contacts_are_not_read_or_emitted(self, _load, write_record, _ws, _wst):
        with patch("tap_hubspot.request") as by_id:
            tap_hubspot.hydrate_and_emit({}, self.ctx(v3_catalog("contacts")), "contacts",
                                         ObjectChanges([], ["101"]), utc(2026, 11, 2), {})
        by_id.assert_not_called()
        write_record.assert_not_called()

    def test_deleted_tickets_are_read_as_archived_like_polling_does(self, _load, write_record, _ws, _wst):
        archived = dict(copy.deepcopy(V3_ROW), archived=True)
        with patch("tap_hubspot.request", return_value=response(200, archived)) as by_id:
            tap_hubspot.hydrate_and_emit({}, self.ctx(v3_catalog("tickets")), "tickets",
                                         ObjectChanges([], ["101"]), utc(2026, 11, 2), {})
        url, params = by_id.call_args.args
        self.assertEqual(url, tap_hubspot.get_url("tickets") + "/101")
        self.assertTrue(params["archived"])
        self.assertTrue(records_written(write_record)[0][1]["archived"])

    def test_bookmark_advances_from_hydrated_records_capped_at_the_newest_event(self, _load, _wr, _ws, _wst):
        catalog = v3_catalog("contacts")
        ctx = self.ctx(catalog)
        state = {"bookmarks": {"contacts": {"updatedAt": "2026-10-01T00:00:00.000000Z"}}}
        with patch("tap_hubspot.request", return_value=response(200, copy.deepcopy(V3_ROW))):
            state = tap_hubspot.hydrate_and_emit(state, ctx, "contacts", ObjectChanges(["101"], []),
                                                 utc(2026, 11, 2), {})
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-01T10:00:00.000000Z")

        with patch("tap_hubspot.request", return_value=response(200, copy.deepcopy(V3_ROW))):
            state = tap_hubspot.hydrate_and_emit(state, ctx, "contacts", ObjectChanges(["101"], []),
                                                 utc(2026, 11, 1, 9), {})
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-01T10:00:00.000000Z")

        newer = dict(copy.deepcopy(V3_ROW), updatedAt="2026-11-05T00:00:00.000Z")
        with patch("tap_hubspot.request", return_value=response(200, newer)):
            state = tap_hubspot.hydrate_and_emit(state, ctx, "contacts", ObjectChanges(["101"], []),
                                                 utc(2026, 11, 3), {})
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-03T00:00:00.000000Z")

    def test_schema_is_written_once_per_run(self, load, _wr, write_schema, _wst):
        ctx = self.ctx(v3_catalog("contacts"))
        run_schemas = {}
        for _ in range(2):
            with patch("tap_hubspot.request", return_value=response(200, copy.deepcopy(V3_ROW))):
                tap_hubspot.hydrate_and_emit({}, ctx, "contacts", ObjectChanges(["101"], []),
                                             utc(2026, 11, 2), run_schemas)
        write_schema.assert_called_once()
        args = write_schema.call_args.args
        self.assertEqual((args[0],) + args[2:], ("contacts", ["id"], ["updatedAt"], None))
        load.assert_called_once_with("contacts")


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
            tap_hubspot.hydrate_and_emit(copy.deepcopy(state), ctx, "deals", ObjectChanges(["55"], []),
                                         utc(2026, 11, 2), {})

        self.assertEqual(records_written(write_record), polled)
        self.assertEqual(polled[0][1]["properties"]["hs_v2_date_entered_closedwon"],
                         {"value": "2026-11-01T00:00:00.000000Z"})
        self.assertEqual(by_id.call_args.args[0], tap_hubspot.get_url("deals_detail", deal_id="55"))
        self.assertEqual(v3_read.call_args.args[1],
                         {"inputs": [{"id": "55"}], "properties": ["hs_v2_date_entered_closedwon"]})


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
             patch("tap_hubspot._sync_contacts_by_company_batch_read",
                   side_effect=lambda state, ctx, ids: state) as contacts_by_company:
            state = tap_hubspot.hydrate_and_emit({}, ctx, "companies", ObjectChanges(["9", "10"], []),
                                                 utc(2026, 12, 1), {})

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


class TestPortalIdFromToken(unittest.TestCase):

    @patch("requests.post")
    def test_portal_id_comes_from_the_refresh_response(self, post):
        saved = copy.deepcopy(tap_hubspot.CONFIG)
        post.return_value = response(200, {"access_token": "a", "refresh_token": "r",
                                           "expires_in": 1800, "hub_id": 4242})
        try:
            tap_hubspot.acquire_access_token_from_refresh_token()
            self.assertEqual(tap_hubspot.CONFIG["portal_id"], 4242)
        finally:
            tap_hubspot.CONFIG.clear()
            tap_hubspot.CONFIG.update(saved)


if __name__ == "__main__":
    unittest.main()
