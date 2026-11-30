import contextlib
import copy
import datetime
import gzip
import io
import json
import uuid
import unittest
from unittest.mock import MagicMock, patch

import requests
import singer
from singer import metadata

import tap_hubspot
from tap_hubspot import journal_hydration, webhooks_journal
from tap_hubspot.journal_hydration import JournalRun
from tap_hubspot.webhooks_journal import JournalStream, ObjectChanges


def utc(*args):
    return datetime.datetime(*args, tzinfo=datetime.timezone.utc)


def response(status_code, body=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body
    resp.text = text
    return resp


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

V3_ROW = {
    "id": "101",
    "updatedAt": "2026-11-01T10:00:00.000Z",
    "archived": False,
    "properties": {"email": "a@example.com"},
    "associations": {"companies": {"results": [{"id": "7", "type": "contact_to_company"}]}},
}


def v3_catalog(stream_id, associations_selected=True, schema=V3_SCHEMA):
    return {
        "stream": stream_id,
        "tap_stream_id": stream_id,
        "table_name": stream_id,
        "schema": schema,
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
    with open(tap_hubspot.get_abs_path("schemas/{}.json".format(schema_name))) as schema_file:
        return list(json.load(schema_file)["properties"]["associations"]["properties"])


def schema_with_association_keys(keys):
    schema = copy.deepcopy(V3_SCHEMA)
    schema["properties"]["associations"]["properties"] = {key: ASSOCIATION_LIST_SCHEMA for key in keys}
    return schema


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


def off(name):
    """A journal offset, which the journal issues as a UUID."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, name))


def event(action, object_id, object_type_id="0-1", occurred_at="2026-11-01T10:00:00.000Z"):
    return {"type": "crmObject", "portalId": 123, "action": action, "objectTypeId": object_type_id,
            "objectId": object_id, "occurredAt": occurred_at}


class TestCollapseEvents(unittest.TestCase):

    def test_collapses_to_one_change_per_object_with_last_action_winning(self):
        events = [event("CREATE", 1), event("UPDATE", 2), event("UPDATE", 1), event("UPDATE", 1)]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["2", "1"], []))
        self.assertEqual(counts["changed"], 4)

    def test_delete_as_last_action_suppresses_hydration(self):
        events = [event("UPDATE", 1), event("DELETE", 1), event("UPDATE", 2)]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["2"], ["1"]))

    def test_restore_after_delete_hydrates(self):
        changes, _, _ = webhooks_journal.collapse_events([event("DELETE", 1), event("RESTORE", 1)], {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))

    def test_merge_hydrates_the_surviving_id(self):
        merge = dict(event("MERGE", 5), mergedObjectIds=[6, 7])
        changes, _, _ = webhooks_journal.collapse_events([merge], {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["5"], []))

    def test_every_event_lands_in_a_reported_bucket(self):
        association = {"type": "association", "action": "ASSOCIATION_ADDED", "fromObjectId": 1, "toObjectId": 2}
        events = [event("UPDATE", 1), event("UPDATE", 9, "0-3"), association, "garbage", event("DELETE", 3)]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(counts, {"changed": 1, "deleted": 1, "association": 0, "other_object_type": 1,
                                  "other_portal": 0, "unrecognized": 2})
        self.assertEqual(list(changes), ["0-1"])

    def test_the_action_that_occurred_last_wins_whatever_the_file_order(self):
        events = [event("DELETE", 1, occurred_at="2026-11-01T10:00:02.000Z"),
                  event("RESTORE", 1, occurred_at="2026-11-01T10:00:01.000Z"),
                  event("DELETE", 2, occurred_at="2026-11-01T10:00:01.000Z"),
                  event("RESTORE", 2, occurred_at="2026-11-01T10:00:02.000Z")]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["2"], ["1"]))

    def test_ticket_deleted_after_an_update_listed_later_is_a_delete(self):
        events = [event("DELETE", 7, "0-5", occurred_at="2026-11-01T10:00:05.000Z"),
                  event("UPDATE", 7, "0-5", occurred_at="2026-11-01T10:00:04.000Z")]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-5"}, 123)
        self.assertEqual(changes["0-5"], ObjectChanges([], ["7"]))

    def test_events_that_occurred_together_keep_their_file_order(self):
        events = [event("DELETE", 1), event("RESTORE", 1), event("RESTORE", 2), event("DELETE", 2)]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], ["2"]))

    def test_order_spans_every_file_in_the_chunk_and_accepts_epoch_millis(self):
        first_file = [event("UPDATE", 1, occurred_at=1762000002000)]
        second_file = [event("DELETE", 1, occurred_at="1762000001000")]
        changes, latest, _ = webhooks_journal.collapse_events(first_file + second_file, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))
        self.assertEqual(latest, {"0-1": datetime.datetime.fromtimestamp(1762000002, datetime.timezone.utc)})

    def test_newest_occurred_at_is_reported_per_object_type(self):
        events = [event("UPDATE", 1, "0-1", occurred_at="2026-11-01T10:00:00Z"),
                  event("DELETE", 2, "0-1", occurred_at="2026-11-01T11:00:00Z"),
                  event("UPDATE", 3, "0-3", occurred_at="2026-11-01T12:00:00Z"),
                  event("UPDATE", 4, "0-2", occurred_at="2026-11-01T13:00:00Z"),
                  dict(event("UPDATE", 5, "0-3"), occurredAt=None)]
        _, latest, _ = webhooks_journal.collapse_events(events, {"0-1", "0-3"}, 123)
        self.assertEqual(latest, {"0-1": utc(2026, 11, 1, 11), "0-3": utc(2026, 11, 1, 12)})


PENDING = "SUBSCRIPTION_UPDATE_PENDING"


def steady_id(object_type_id):
    """The id earlier syncs got for the object type's subscription, e.g. 101 for 0-1."""
    return 100 + int(object_type_id.split("-")[1])


def steady_association_id(object_type_id):
    """The id earlier syncs got for the object type's association subscription, e.g. 201 for 0-1."""
    return 200 + int(object_type_id.split("-")[1])


# Object types whose subscriptions earlier syncs wrote.
STEADY_TYPES = ("0-1", "0-3", "0-5")
STEADY_SUBSCRIPTIONS = {object_type_id: steady_id(object_type_id) for object_type_id in STEADY_TYPES}
VERIFIED_AT = "2026-11-01T09:00:00.000000Z"


def stored(subscriptions, verified_at=VERIFIED_AT):
    """Subscription ids as the state stores them, last seen right at verified_at."""
    return {object_type_id: {"id": subscription_id, "verified_at": verified_at}
            for object_type_id, subscription_id in subscriptions.items()}


def stored_ids(state, key=webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY):
    return {object_type_id: entry["id"]
            for object_type_id, entry in state[webhooks_journal.STATE_KEY].get(key, {}).items()}


def stored_association_ids(state):
    return stored_ids(state, webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY)


def journal_state(offset=off("o0"), backfilled=(), portal_id=123, subscriptions=STEADY_SUBSCRIPTIONS,
                  association_subscriptions=None, **fields):
    """State after earlier journal syncs: each backfilled stream is marked in its bookmarks."""
    state = {webhooks_journal.STATE_KEY: dict({"portal_id": portal_id, "offset": offset}, **fields)}
    if subscriptions is not None:
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = stored(subscriptions)
    if association_subscriptions is not None:
        state[webhooks_journal.STATE_KEY][webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY] = stored(
            association_subscriptions)
    for stream_id in backfilled:
        state.setdefault("bookmarks", {})[stream_id] = {webhooks_journal.BASELINE_POLLED_KEY: True}
    return state


def backfilled(state):
    return sorted(stream_id for stream_id, bookmark in state.get("bookmarks", {}).items()
                  if bookmark.get(webhooks_journal.BASELINE_POLLED_KEY))


class FakeClient:  # pylint: disable=too-many-instance-attributes
    """
    Records the order of journal calls, replays scripted journal pages and keeps
    subscriptions the way the server does. A pending subscription reads as
    pending `reads_until_active[id]` more times (default 0), then as ACTIVE.
    """

    def __init__(self, log, pages=None, latest=off("latest"), portal_id=123, synced=()):
        self.log = log
        self.pages = list(pages or [])
        self.latest = latest
        self.portal_id = portal_id
        self.failing_subscriptions = set()
        self.failing_association_subscriptions = set()
        self.files = {}
        self.subscriptions = {}
        self.failing_deletes = set()
        self.write_status = "ACTIVE"
        self.reads_until_active = {}
        for object_type_id in synced:
            self.subscription(object_type_id)

    def subscription(self, object_type_id, subscription_id=None, **fields):
        """Put a subscription on the fake server, as the tap would have written it."""
        subscription_id = subscription_id or steady_id(object_type_id)
        self.subscriptions[subscription_id] = dict({
            "id": subscription_id, "subscriptionType": "OBJECT", "objectTypeId": object_type_id,
            "portalId": self.portal_id, "actions": list(webhooks_journal.OBJECT_ACTIONS),
            "properties": [], "objectIds": [], "includeSensitivePropertiesChanged": True,
            "status": "ACTIVE", "deletedAt": None}, **fields)
        return subscription_id

    def association_subscription(self, object_type_id, associated_object_type_ids, subscription_id=None,
                                 **fields):
        """Put an association subscription on the fake server, as the tap would have written it."""
        subscription_id = subscription_id or steady_association_id(object_type_id)
        subscription = {
            "id": subscription_id, "subscriptionType": "ASSOCIATION", "objectTypeId": object_type_id,
            "portalId": self.portal_id, "actions": list(webhooks_journal.ASSOCIATION_ACTIONS),
            "status": "ACTIVE", "deletedAt": None}
        # The server leaves the list out when it matches every type.
        if associated_object_type_ids is not None:
            subscription["associatedObjectTypeIds"] = list(associated_object_type_ids)
        self.subscriptions[subscription_id] = dict(subscription, **fields)
        return subscription_id

    def _id_to_write(self, subscription_type, object_type_id):
        live = [sid for sid, sub in self.subscriptions.items()
                if sub["subscriptionType"] == subscription_type and sub["objectTypeId"] == object_type_id
                and not sub["deletedAt"]]
        return live[0] if live else 1000 + len(self.subscriptions)

    def _written(self, subscription_id):
        written = dict(self.subscriptions[subscription_id])
        if self.write_status is None:
            del written["status"]
        return written

    def write_subscription(self, body, _description):
        object_type_id = body["objectTypeId"]
        if body["subscriptionType"] == "OBJECT":
            self.log.append(("subscribe", object_type_id))
            if object_type_id in self.failing_subscriptions:
                raise webhooks_journal.WebhooksJournalException("HTTP 403")
            subscription_id = self._id_to_write("OBJECT", object_type_id)
            self.subscription(object_type_id, subscription_id, status=self.write_status)
            return self._written(subscription_id)
        associated_object_type_ids = body.get("associatedObjectTypeIds")
        if associated_object_type_ids is not None:
            associated_object_type_ids = tuple(associated_object_type_ids)
        self.log.append(("subscribe_associations", object_type_id, associated_object_type_ids))
        if object_type_id in self.failing_association_subscriptions:
            raise webhooks_journal.WebhooksJournalException("HTTP 400")
        subscription_id = self._id_to_write("ASSOCIATION", object_type_id)
        self.association_subscription(object_type_id, associated_object_type_ids, subscription_id,
                                      status=self.write_status)
        return self._written(subscription_id)

    def get_subscription(self, subscription_id):
        self.log.append(("read_subscription", subscription_id))
        current = self.subscriptions.get(subscription_id)
        if current is None:
            return None
        if current["status"] == PENDING:
            remaining = self.reads_until_active.get(subscription_id, 0)
            if remaining > 0:
                self.reads_until_active[subscription_id] = remaining - 1
            else:
                current["status"] = "ACTIVE"
        result = dict(current)
        if result["status"] is None:
            del result["status"]
        return result

    def delete_subscription(self, subscription_id):
        self.log.append(("delete_subscription", subscription_id))
        if subscription_id in self.failing_deletes:
            raise webhooks_journal.WebhooksJournalException("HTTP 500")
        self.subscriptions.pop(subscription_id, None)

    def redact(self, message):
        return webhooks_journal.redact(message)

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


def steady_client(log, **kwargs):
    """A client whose server has the subscriptions that journal_state() stores."""
    return FakeClient(log, synced=STEADY_TYPES, **kwargs)


def fake_stream(log, stream_id, object_type_id, emit=None, poll_error=None, bookmark_keys=("updatedAt",),
                polled_bookmarks=None, associated=()):
    def poll(state):
        log.append(("poll", stream_id))
        if polled_bookmarks is not None:
            polled_bookmarks.append(copy.deepcopy(state.get("bookmarks", {}).get(stream_id)))
        if poll_error:
            raise poll_error
        return state

    def default_emit(state, changes, ceiling):
        log.append(("emit", stream_id, changes, ceiling, state[webhooks_journal.STATE_KEY].get("offset")))
        return state

    return JournalStream(stream_id, object_type_id, poll, emit or default_emit, bookmark_keys, associated)


def write_object_subscription(client, object_type_id):
    return webhooks_journal.OBJECT_SUBSCRIPTIONS.write(
        client, JournalStream("stream", object_type_id, None, None))


def write_association_subscription(client, object_type_id, associated_object_type_ids):
    return webhooks_journal.ASSOCIATION_SUBSCRIPTIONS.write(
        client, JournalStream("stream", object_type_id, None, None, (), associated_object_type_ids))


def entry(offset, url):
    return {"url": url, "currentOffset": offset, "expiresAt": "2026-11-01T11:00:00Z"}


class FakeTime:
    """Stands in for the time module: sleeping only advances the clock."""

    def __init__(self, log=None):
        self.now = 0.0
        self.sleeps = []
        self.log = log

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds
        if self.log is not None:
            self.log.append(("sleep", seconds))


class JournalSyncTestCase(unittest.TestCase):

    def setUp(self):
        self.time = FakeTime()
        patcher = patch.object(webhooks_journal, "time", self.time)
        patcher.start()
        self.addCleanup(patcher.stop)

    def recording(self, log):
        self.time.log = log
        return FakeClient(log)


@patch("singer.write_state")
class TestJournalSync(JournalSyncTestCase):

    def test_first_run_subscribes_then_pins_latest_then_polls_then_marks(self, _write_state):
        log = []
        client = FakeClient(log)
        state = {}
        streams = [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("subscribe", "0-1"), ("subscribe", "0-3"), ("latest",),
                               ("poll", "contacts"), ("poll", "deals"),
                               ("entries_after", off("latest"))])
        journal = dict(state[webhooks_journal.STATE_KEY])
        self.assertEqual(stored_ids(state), {"0-1": 1000, "0-3": 1001})
        del journal[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]
        self.assertEqual(journal, {"portal_id": 123, "offset": off("latest")})
        self.assertEqual(backfilled(state), ["contacts", "deals"])

    def test_offset_is_written_only_after_the_chunk_is_emitted(self, write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1"), entry(off("o2"), "u2")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1, occurred_at="2026-11-01T10:00:00Z")]},
                        "u2": {"journalEvents": [event("UPDATE", 2, occurred_at="2026-11-01T10:05:00Z"),
                                                 event("DELETE", 3)]}}
        state = journal_state(backfilled=["contacts"])
        streams = [fake_stream(log, "contacts", "0-1")]

        state = webhooks_journal.sync(state, client, streams)

        emits = [item for item in log if item[0] == "emit"]
        self.assertEqual(emits, [("emit", "contacts", ObjectChanges(["1", "2"], ["3"]),
                                  utc(2026, 11, 1, 10, 5), off("o0"))])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o2"))
        self.assertNotIn(("poll", "contacts"), log)
        self.assertTrue(write_state.called)

    def test_offset_does_not_move_when_emitting_fails(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1)]}}
        state = journal_state(backfilled=["contacts"])

        def failing_emit(state, changes, ceiling):
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", failing_emit)])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o0"))

    def test_full_pages_keep_reading_from_the_newest_offset(self, _write_state):
        log = []
        full_page = [entry(off("o{}".format(i)), "u") for i in range(webhooks_journal.ENTRIES_PER_CHUNK)]
        client = steady_client(log, pages=[full_page, [entry(off("last"), "u")]])
        client.files = {"u": {"journalEvents": []}}
        state = journal_state(off("o-start"), ["contacts"])

        state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        reads = [item for item in log if item[0] == "entries_after"]
        self.assertEqual(reads, [("entries_after", off("o-start")), ("entries_after", off("o99"))])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("last"))

    def test_aged_out_offset_repins_latest_and_polls_every_journal_stream_again(self, _write_state):
        log = []
        client = steady_client(log, pages=[webhooks_journal.JournalOffsetNotFoundException("gone")],
                            latest=off("new"))
        state = journal_state(off("o-old"), ["contacts", "deals"])
        streams = [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")]

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log[2:], [("entries_after", off("o-old")), ("latest",),
                                   ("poll", "contacts"), ("poll", "deals")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("new"))
        self.assertEqual(backfilled(state), ["contacts", "deals"])

    def test_empty_journal_when_pinned_reads_from_earliest(self, _write_state):
        log = []
        client = steady_client(log, latest=None)
        state = webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[-1], ("entries_after", None))
        self.assertIsNone(state[webhooks_journal.STATE_KEY]["offset"])

    def test_failed_subscription_polls_the_stream_and_forgets_its_backfill(self, _write_state):
        log = []
        # The deals subscription is gone from the server and can't be written again.
        client = FakeClient(log, synced=["0-1"])
        client.failing_subscriptions = {"0-3"}
        state = journal_state(backfilled=["contacts", "deals"])

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertIn(("poll", "deals"), log)
        self.assertNotIn(("poll", "contacts"), log)
        self.assertEqual(backfilled(state), ["contacts"])

    def test_stream_not_opted_in_any_more_must_be_polled_again_before_rejoining(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts", "tickets"])
        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(backfilled(state), ["contacts"])

    def test_unreadable_stream_is_skipped_and_polled_from_its_bookmark_next_run(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        state = journal_state(backfilled=["contacts", "deals"])

        def forbidden(state, changes, ceiling):
            raise webhooks_journal.StreamUnavailableException("HTTP 403")

        with self.assertLogs(webhooks_journal.LOGGER, level="ERROR"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", forbidden),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertEqual(backfilled(state), ["deals"])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o1"))
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])

    def test_state_for_another_portal_starts_over(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts"], portal_id=999)
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertIn(("latest",), log)
        self.assertIn(("poll", "contacts"), log)
        self.assertEqual(state[webhooks_journal.STATE_KEY]["portal_id"], 123)

    def test_reset_table_polls_that_stream_from_the_start_again(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts", "deals"])
        # Resetting a table removes the stream's bookmarks and nothing else.
        del state["bookmarks"]["contacts"]

        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1"),
                                                                  fake_stream(log, "deals", "0-3")])

        self.assertEqual([item for item in log if item[0] == "poll"], [("poll", "contacts")])
        self.assertNotIn(("latest",), log)
        self.assertEqual(backfilled(state), ["contacts", "deals"])

    def test_stream_unreadable_while_backfilling_is_not_marked_or_read_from_the_journal(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        forbidden = webhooks_journal.StreamUnavailableException("HTTP 403")

        with self.assertLogs(webhooks_journal.LOGGER, level="ERROR"):
            state = webhooks_journal.sync(journal_state(backfilled=["deals"]), client,
                                          [fake_stream(log, "contacts", "0-1", poll_error=forbidden),
                                           fake_stream(log, "deals", "0-3")])

        self.assertEqual(backfilled(state), ["deals"])
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o1"))

    def test_ceiling_is_the_newest_event_of_each_streams_own_object_type(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [
            event("UPDATE", 1, "0-1", occurred_at="2026-11-01T10:00:00Z"),
            event("UPDATE", 2, "0-3", occurred_at="2026-11-01T12:00:00Z")]}}

        webhooks_journal.sync(journal_state(backfilled=["contacts", "deals"]), client,
                              [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")])

        ceilings = {item[1]: item[3] for item in log if item[0] == "emit"}
        self.assertEqual(ceilings, {"contacts": utc(2026, 11, 1, 10), "deals": utc(2026, 11, 1, 12)})


def iso(moment):
    return singer.utils.strftime(moment)


@patch("singer.write_state")
class TestEmptyJournal(JournalSyncTestCase):

    def test_pinning_an_empty_journal_records_when_it_was_seen_empty(self, _write_state):
        before = singer.utils.now()
        state = webhooks_journal.sync({}, FakeClient([], latest=None), [fake_stream([], "contacts", "0-1")])
        confirmed = singer.utils.strptime_to_utc(
            state[webhooks_journal.STATE_KEY][webhooks_journal.CONFIRMED_EMPTY_KEY])
        self.assertGreaterEqual(confirmed, before.replace(microsecond=0))

    def test_still_empty_journal_refreshes_when_it_was_seen_empty(self, _write_state):
        log = []
        seen = singer.utils.now() - datetime.timedelta(days=1)
        state = journal_state(None, ["contacts"], confirmed_empty_at=iso(seen))

        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[-1], ("entries_after", None))
        self.assertNotIn(("poll", "contacts"), log)
        confirmed = state[webhooks_journal.STATE_KEY][webhooks_journal.CONFIRMED_EMPTY_KEY]
        self.assertGreater(singer.utils.strptime_to_utc(confirmed), seen)

    def test_journal_seen_empty_longer_ago_than_retention_polls_again_and_pins(self, _write_state):
        log = []
        seen = (singer.utils.now() - webhooks_journal.JOURNAL_RETENTION
                + webhooks_journal.EMPTY_JOURNAL_SAFETY_MARGIN - datetime.timedelta(minutes=1))
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]], latest=off("new"))
        state = journal_state(None, ["contacts"], confirmed_empty_at=iso(seen))

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[1:], [("latest",), ("poll", "contacts")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("new"))
        self.assertNotIn(webhooks_journal.CONFIRMED_EMPTY_KEY, state[webhooks_journal.STATE_KEY])
        self.assertEqual(backfilled(state), ["contacts"])

    def test_no_offset_without_a_time_seen_empty_counts_as_aged_out(self, _write_state):
        log = []
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            webhooks_journal.sync(journal_state(None, ["contacts"]), steady_client(log),
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertNotIn(("entries_after", None), log)
        self.assertIn(("poll", "contacts"), log)

    def test_first_entries_read_from_earliest_replace_the_time_seen_empty(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1)]}}
        state = journal_state(None, ["contacts"], confirmed_empty_at=iso(singer.utils.now()))

        state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o1"))
        self.assertNotIn(webhooks_journal.CONFIRMED_EMPTY_KEY, state[webhooks_journal.STATE_KEY])


def synced_state(subscriptions, backfilled_ids):
    return journal_state(backfilled=backfilled_ids, subscriptions=dict(subscriptions))


@patch("singer.write_state")
class TestSubscriptionSetUp(JournalSyncTestCase):

    def assert_rewritten_and_polled_again(self, log, client, state):
        self.assertEqual(log, [("read_subscription", 101), ("subscribe", "0-1"),
                               ("sleep", 2), ("read_subscription", 101),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(client.subscriptions[101]["actions"], webhooks_journal.OBJECT_ACTIONS)
        self.assertEqual(client.subscriptions[101]["properties"], [])
        self.assertEqual(client.subscriptions[101]["objectIds"], [])
        self.assertNotIn("actionOverrides", client.subscriptions[101])
        self.assertTrue(client.subscriptions[101]["includeSensitivePropertiesChanged"])
        self.assertEqual(backfilled(state), ["contacts"])

    def assert_drift_rewrites(self, **fields):
        log = []
        client = self.recording(log)
        client.subscription("0-1", **fields)
        client.write_status = PENDING

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assert_rewritten_and_polled_again(log, client, state)

    def test_first_run_waits_for_the_new_subscription_before_pinning_and_polling(self, write_state):
        log = []
        client = self.recording(log)
        client.write_status = PENDING
        client.reads_until_active = {1000: 1}

        state = webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("subscribe", "0-1"),
                               ("sleep", 2), ("read_subscription", 1000),
                               ("sleep", 4), ("read_subscription", 1000),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("latest",), ("poll", "contacts"), ("entries_after", off("latest"))])
        self.assertEqual(stored_ids(state), {"0-1": 1000})
        self.assertEqual(backfilled(state), ["contacts"])
        self.assertEqual(stored_ids(write_state.call_args_list[0].args[0]),
                         {"0-1": 1000})

    def test_unchanged_active_subscription_is_read_once_and_not_written(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1")

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 101), ("entries_after", off("o0"))])
        self.assertEqual(self.time.sleeps, [])
        self.assertEqual(backfilled(state), ["contacts"])

    def test_changed_actions_rewrite_the_subscription_and_poll_the_stream_again(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", actions=["CREATE", "UPDATE"])
        client.write_status = PENDING

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assert_rewritten_and_polled_again(log, client, state)

    def test_property_filter_rewrites_the_subscription_and_polls_the_stream_again(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", properties=["email"])
        client.write_status = PENDING

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assert_rewritten_and_polled_again(log, client, state)

    def test_sensitive_property_changes_turned_off_or_missing_rewrite_the_subscription(self, _write_state):
        for value in (False, None):
            with self.subTest(includeSensitivePropertiesChanged=value):
                self.assert_drift_rewrites(includeSensitivePropertiesChanged=value)

    def test_object_id_filter_rewrites_the_subscription_and_polls_the_stream_again(self, _write_state):
        self.assert_drift_rewrites(objectIds=[1001])

    def test_action_overrides_rewrite_the_subscription_and_poll_the_stream_again(self, _write_state):
        self.assert_drift_rewrites(actionOverrides={"UPDATE": {"properties": ["email"]}})

    def test_empty_object_ids_and_action_overrides_are_not_drift(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", objectIds=[], actionOverrides={})

        webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                              [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 101), ("entries_after", off("o0"))])

    def test_rewrite_that_reads_active_straight_away_still_polls_the_stream_again(self, write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", actions=["CREATE"])
        written = []
        write_state.side_effect = lambda state: written.append(backfilled(state))

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 101), ("subscribe", "0-1"),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(written[0], [])
        self.assertEqual(backfilled(state), ["contacts"])

    def test_subscription_recreated_under_a_new_id_reading_active_polls_the_stream_again(self, _write_state):
        log = []
        client = self.recording(log)

        state = webhooks_journal.sync(synced_state({"0-1": 999}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 999), ("subscribe", "0-1"),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_missing_subscription_is_created_again_and_its_id_stored(self, _write_state):
        log = []
        client = self.recording(log)
        client.write_status = PENDING

        state = webhooks_journal.sync(synced_state({"0-1": 999}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[:2], [("read_subscription", 999), ("subscribe", "0-1")])
        self.assertIn(("poll", "contacts"), log)
        self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_deleted_subscription_is_created_again_and_its_id_stored(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", deletedAt="2026-11-19T10:00:00Z")
        client.write_status = PENDING

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[:2], [("read_subscription", 101), ("subscribe", "0-1")])
        self.assertLess(log.index(("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS)),
                        log.index(("poll", "contacts")))
        self.assertEqual(stored_ids(state), {"0-1": 1001})

    def test_pending_subscription_found_by_reading_is_waited_for_and_polled_again(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", status=PENDING)
        client.reads_until_active = {101: 1}

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 101),
                               ("sleep", 2), ("read_subscription", 101),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(backfilled(state), ["contacts"])

    def test_pending_subscriptions_are_waited_for_together(self, _write_state):
        log = []
        client = self.recording(log)
        client.write_status = PENDING
        client.reads_until_active = {1001: 2}

        webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1"),
                                           fake_stream(log, "deals", "0-3")])

        margin = webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS
        self.assertEqual(log[:12], [("subscribe", "0-1"), ("subscribe", "0-3"),
                                    ("sleep", 2), ("read_subscription", 1000),
                                    ("read_subscription", 1001),
                                    ("sleep", 4), ("read_subscription", 1001),
                                    ("sleep", 8), ("read_subscription", 1001),
                                    ("sleep", margin), ("latest",), ("poll", "contacts")])
        self.assertEqual(self.time.sleeps, [2, 4, 8, margin])

    def test_poll_interval_backs_off_to_its_cap(self, _write_state):
        log = []
        client = self.recording(log)
        client.write_status = PENDING
        client.reads_until_active = {1000: 5}

        webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(self.time.sleeps, [2, 4, 8, 10, 10, 10,
                                            webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS])

    def test_subscription_still_pending_at_the_deadline_is_polled_and_checked_next_run(self, _write_state):
        log = []
        client = self.recording(log)
        client.pages = [[entry(off("o1"), "u1")]]
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        client.subscription("0-1", status=PENDING)
        client.reads_until_active = {101: 1000}
        client.subscription("0-3")
        state = synced_state({"0-1": 101, "0-3": 103}, ["contacts", "deals"])

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertIn("subscription 101 is not active", "\n".join(logs.output))
        self.assertEqual(self.time.now, webhooks_journal.SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS)
        self.assertIn(("poll", "contacts"), log)
        self.assertNotIn(("poll", "deals"), log)
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])
        self.assertEqual(backfilled(state), ["deals"])
        self.assertEqual(stored_ids(state),
                         {"0-1": 101, "0-3": 103})

    def test_subscription_that_cant_be_read_while_waiting_is_polled_instead(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", status=PENDING)
        client.reads_until_active = {101: 1}
        reads = [client.get_subscription]

        def read_once_then_fail(subscription_id):
            if not reads:
                raise webhooks_journal.WebhooksJournalException("HTTP 403")
            return reads.pop()(subscription_id)

        client.get_subscription = read_once_then_fail
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                          [fake_stream(log, "contacts", "0-1")])

        self.assertIn(("poll", "contacts"), log)
        self.assertNotIn(("entries_after", off("o0")), log)
        self.assertEqual(backfilled(state), [])
        self.assertEqual(stored_ids(state), {"0-1": 101})

    def test_write_without_a_status_is_waited_for_like_a_pending_one(self, _write_state):
        log = []
        client = self.recording(log)
        client.write_status = None

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(synced_state({}, ["contacts"]), client,
                                          [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[:3], [("subscribe", "0-1"), ("sleep", 2), ("read_subscription", 1000)])
        self.assertEqual(self.time.now, webhooks_journal.SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS)
        self.assertIn(("poll", "contacts"), log)
        self.assertNotIn(("entries_after", off("o0")), log)
        self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_read_without_a_status_does_not_count_as_active(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1", status=None)

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                          [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[:3], [("read_subscription", 101), ("sleep", 2), ("read_subscription", 101)])
        self.assertIn(("poll", "contacts"), log)
        self.assertNotIn(("entries_after", off("o0")), log)
        self.assertEqual(backfilled(state), [])

    def test_state_without_stored_subscriptions_writes_and_polls_each_once_then_only_reads(self, write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1")
        state = journal_state(backfilled=["contacts"], subscriptions=None)
        streams = [fake_stream(log, "contacts", "0-1")]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("subscribe", "0-1"),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(backfilled(state), ["contacts"])
        self.assertEqual(stored_ids(write_state.call_args.args[0]),
                         {"0-1": 101})

        del log[:]
        webhooks_journal.sync(state, client, streams)
        self.assertEqual(log, [("read_subscription", 101), ("entries_after", off("o0"))])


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
            client.entries_after(off("o1"))
        self.assertEqual(client.session.request.call_count, 1)
        args, kwargs = client.session.request.call_args
        self.assertEqual(args[1], webhooks_journal.JOURNAL_URL + "/batch/{}/next/100".format(off("o1")))
        self.assertEqual(kwargs["params"], {"installPortalId": 123})
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_any_not_found_reading_after_an_offset_means_the_offset_aged_out(self, _sleep):
        client = self.client()
        for body in ({"category": "OBJECT_NOT_FOUND"}, {"subCategory": "SOMETHING_ELSE"}, None):
            client.session.request.return_value = response(404, body)
            with self.assertRaises(webhooks_journal.JournalOffsetNotFoundException):
                client.entries_after(off("o1"))

    def test_not_found_reading_from_earliest_is_an_error_not_an_aged_out_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.entries_after(None)
        self.assertNotIsInstance(raised.exception, webhooks_journal.JournalOffsetNotFoundException)

    def test_reading_from_earliest_when_no_offset(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"results": [entry(off("o1"), "u1")]})
        self.assertEqual(client.entries_after(None), [entry(off("o1"), "u1")])
        self.assertEqual(client.session.request.call_args.args[1],
                         webhooks_journal.JOURNAL_URL + "/batch/earliest/100")

    def test_page_with_failed_entries_is_retried_not_skipped(self, _sleep):
        client = self.client()
        failed = response(200, {"results": [entry(off("o2"), "u2")], "errors": [{"context": {"offset": [off("o1")]}}]})
        client.session.request.side_effect = [failed, response(200, {"results": [entry(off("o1"), "u1")]})]
        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])

    def test_latest_offset_of_an_empty_journal_is_none(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        self.assertIsNone(client.latest_offset())

    def test_subscription_is_written_for_the_portal(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 1, "status": "ACTIVE"})
        self.assertEqual(write_object_subscription(client, "2-999"), {"id": 1, "status": "ACTIVE"})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("POST", webhooks_journal.SUBSCRIPTIONS_URL))
        self.assertEqual(kwargs["json"], {"subscriptionType": "OBJECT", "objectTypeId": "2-999",
                                          "portalId": 123, "actions": webhooks_journal.OBJECT_ACTIONS,
                                          "includeSensitivePropertiesChanged": True})

    def test_written_subscription_without_an_id_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_object_subscription(client, "0-1")

    def test_subscription_is_read_by_id(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 7, "status": "ACTIVE"})
        self.assertEqual(client.get_subscription(7), {"id": 7, "status": "ACTIVE"})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("GET", webhooks_journal.SUBSCRIPTIONS_URL + "/7"))
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_missing_subscription_reads_as_none_without_retrying(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        self.assertIsNone(client.get_subscription(7))
        self.assertEqual(client.session.request.call_count, 1)

    def test_failed_subscription_read_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text="MISSING_SCOPES")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.get_subscription(7)

    def test_failed_download_is_retried_and_never_logs_the_presigned_query_string(self, _sleep):
        client = self.client()
        url = "https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json?X-Amz-Signature=s3cr3t"
        client.session.get.side_effect = requests.exceptions.SSLError(
            "Max retries exceeded with url: /prod/123/o1.json?X-Amz-Signature=s3cr3t (Caused by SSLError)")
        with self.assertLogs("backoff", level="INFO") as logs, \
             self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.download_entry(url)
        self.assertEqual(client.session.get.call_count, 5)
        self.assertIsNone(raised.exception.__context__)
        self.assertIsNone(raised.exception.__cause__)
        self.assertIn("https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json", str(raised.exception))
        for message in logs.output + [str(raised.exception)]:
            self.assertNotIn("s3cr3t", message)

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

    def test_token_requests_the_scope_to_read_subscriptions_by_id(self, _sleep):
        client = self.client()
        client.check_available()
        self.assertEqual(set(client.session.post.call_args.kwargs["data"]["scope"].split()),
                         {"developer.webhooks_journal.read",
                          "developer.webhooks_journal.subscriptions.read",
                          "developer.webhooks_journal.subscriptions.write"})


class JournalConfigTestCase(unittest.TestCase):

    def setUp(self):
        self.saved_config = copy.deepcopy(tap_hubspot.CONFIG)
        tap_hubspot.CONFIG.update({"client_id": "client-id", "client_secret": "secret",
                                   "api_key": None, "hapikey": None, "access_token": "oauth-token",
                                   "refresh_token": "oauth-refresh-token",
                                   "token_expires": datetime.datetime.utcnow() + datetime.timedelta(hours=1),
                                   "start_date": "2020-01-01T00:00:00Z",
                                   "webhooks_journal_streams": "contacts,deals"})

        patcher = patch.object(tap_hubspot, "TOKEN_PORTAL_ID", 123)
        patcher.start()
        self.addCleanup(patcher.stop)

    def tearDown(self):
        tap_hubspot.CONFIG.clear()
        tap_hubspot.CONFIG.update(self.saved_config)


def stream(stream_id, sync=None):
    return tap_hubspot.Stream(stream_id, sync or MagicMock(side_effect=lambda state, ctx: state),
                              ["id"], "updatedAt", "INCREMENTAL")


def journal_ctx():
    return tap_hubspot.Context({"streams": [v3_catalog(stream_id) for stream_id in
                                            ("contacts", "companies", "deals", "tickets", "owners", "cars")]})


@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestGetJournalStreams(JournalConfigTestCase):

    def ctx(self):
        return journal_ctx()

    def test_opted_in_selected_streams_get_journal_streams(self, _check):
        selected = [stream("contacts"), stream("owners"), stream("deals")]
        streams, client = journal_hydration.get_journal_streams({}, selected, self.ctx(), {})
        self.assertEqual([(s.tap_stream_id, s.object_type_id) for s in streams],
                         [("contacts", "0-1"), ("deals", "0-3")])
        self.assertEqual(client.portal_id, 123)

    def test_off_when_not_configured(self, check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        self.assertEqual(journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {}), ([], None))
        check.assert_not_called()

    def test_unsupported_streams_are_polled_with_a_warning(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = ["owners"]
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = journal_hydration.get_journal_streams({}, [stream("owners")], self.ctx(), {})
        self.assertEqual(result, ([], None))

    def test_each_sync_shares_one_new_run_across_its_streams(self, _check):
        with patch.object(journal_hydration, "make_journal_stream",
                          wraps=journal_hydration.make_journal_stream) as make:
            for _ in range(2):
                journal_hydration.get_journal_streams({}, [stream("contacts"), stream("deals")], self.ctx(), {})
        runs = [call.args[3] for call in make.call_args_list]
        self.assertIs(runs[0], runs[1])
        self.assertIs(runs[2], runs[3])
        self.assertIsNot(runs[0], runs[2])
        self.assertEqual(runs[2], JournalRun())

    def test_custom_objects_use_the_object_type_id_from_the_schemas_response(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = ["cars"]
        streams, _ = journal_hydration.get_journal_streams({}, [stream("cars")], self.ctx(), {"cars": "2-555"})
        self.assertEqual(streams[0].object_type_id, "2-555")

    def test_falls_back_to_polling_without_client_credentials(self, check):
        tap_hubspot.CONFIG["client_secret"] = None
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_with_api_key_auth(self, check):
        tap_hubspot.CONFIG["api_key"] = "pat-123"
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            result = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        check.assert_not_called()

    def test_falls_back_to_polling_when_the_token_request_fails(self, check):
        check.side_effect = webhooks_journal.JournalUnavailableException("HTTP 401 BAD_CLIENT_ID")
        with self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            result = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        self.assertIn("BAD_CLIENT_ID", "".join(logs.output))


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

    def test_journal_backfill_poll_reports_a_forbidden_stream(self, _check, journal_sync, _custom, _ws):
        forbidden = MagicMock(side_effect=tap_hubspot.SourceUnavailableException("HTTP 403"))
        streams = [stream("contacts", forbidden), stream("owners"), stream("deals")]
        raised = []

        def journal(state, client, journal_streams):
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

    def test_association_types_are_read_once_per_pair_per_sync(self, _load, write_record, _ws, _wst):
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
            self, load, write_record, _ws, _wst):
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

    def test_backfill_marker_in_the_bookmark_does_not_change_polling(self, _load, write_record, _ws, _wst):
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
        journal_stream = journal_hydration.make_journal_stream(stream(stream_id), self.ctx(v3_catalog(stream_id)), {}, JournalRun())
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
        journal_stream = journal_hydration.make_journal_stream(stream("contacts"), self.ctx(v3_catalog("contacts")), {}, JournalRun())
        state = journal_state(backfilled=["contacts"])

        with api.patched(), self.assertRaises(journal_hydration.BatchReadException):
            webhooks_journal.sync(state, client, [journal_stream])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o0"))
        self.assertEqual(backfilled(state), ["contacts"])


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
            self, _load, write_record, _ws, _wst):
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


class TestPortalIdFromToken(unittest.TestCase):

    @patch("requests.post")
    def test_portal_id_comes_from_the_refresh_response(self, post):
        saved = copy.deepcopy(tap_hubspot.CONFIG)
        post.return_value = response(200, {"access_token": "a", "refresh_token": "r",
                                           "expires_in": 1800, "hub_id": 4242})
        try:
            with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None):
                tap_hubspot.acquire_access_token_from_refresh_token()
                self.assertEqual(tap_hubspot.TOKEN_PORTAL_ID, 4242)
        finally:
            tap_hubspot.CONFIG.clear()
            tap_hubspot.CONFIG.update(saved)




@patch("singer.write_state")
class TestDeleteUnusedSubscriptions(unittest.TestCase):

    def test_subscriptions_of_types_not_read_from_the_journal_are_deleted(self, write_state):
        log = []
        client = steady_client(log)
        state = journal_state(backfilled=["contacts", "deals", "tickets"])

        state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 103), ("delete_subscription", 103),
                               ("read_subscription", 105), ("delete_subscription", 105)])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(backfilled(state), ["contacts", "deals", "tickets"])
        self.assertEqual(set(client.subscriptions), {101})
        write_state.assert_called_once()

    def test_without_journal_streams_every_stored_subscription_is_deleted(self, _write_state):
        log = []
        state = webhooks_journal.delete_unused_subscriptions(
            journal_state(backfilled=["contacts"]), steady_client(log), [])
        self.assertEqual([item[1] for item in log if item[0] == "delete_subscription"], [101, 103, 105])
        self.assertEqual(stored_ids(state), {})
        self.assertEqual(backfilled(state), ["contacts"])

    def test_failed_delete_keeps_the_id_to_try_again_next_run_without_failing(self, _write_state):
        log = []
        client = steady_client(log)
        client.failing_deletes = {103}
        state = journal_state(backfilled=["contacts", "deals"])

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])

        self.assertIn("subscription 103", "\n".join(logs.output))
        self.assertEqual(stored_ids(state), {"0-1": 101, "0-3": 103})
        self.assertEqual(backfilled(state), ["contacts", "deals"])

        del log[:]
        client.failing_deletes = set()
        state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [("read_subscription", 103), ("delete_subscription", 103)])
        self.assertEqual(stored_ids(state), {"0-1": 101})

    def test_stored_id_the_server_would_not_issue_is_dropped_without_a_request(self, _write_state):
        log = []
        state = journal_state(subscriptions=None)
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-3": {"id": "1/../2"}}
        state = webhooks_journal.delete_unused_subscriptions(state, steady_client(log), [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [])
        self.assertEqual(stored_ids(state), {})

    def test_subscriptions_stored_for_another_portal_are_forgotten_and_never_deleted(self, write_state):
        log = []
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(
                journal_state(portal_id=999, backfilled=["contacts"]), steady_client(log),
                [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [])
        self.assertIn("portal 999", "\n".join(logs.output))
        self.assertNotIn(webhooks_journal.STATE_KEY, state)
        self.assertEqual(backfilled(state), [])
        write_state.assert_called_once()

    def test_stream_that_rejoins_after_its_subscription_was_deleted_gets_a_baseline_poll(self, _write_state):
        log = []
        client = steady_client(log)
        state = journal_state(backfilled=["contacts", "deals"])
        state = webhooks_journal.delete_unused_subscriptions(state, client, [])

        del log[:]
        with patch.object(webhooks_journal, "time", FakeTime()):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "deals", "0-3")])

        self.assertEqual(log[:2], [("subscribe", "0-3"), ("poll", "deals")])
        self.assertEqual(backfilled(state), ["deals"])

    def test_stream_left_out_of_a_journal_sync_loses_its_mark_there(self, _write_state):
        log = []
        client = steady_client(log)
        state = journal_state(backfilled=["contacts", "deals"])
        streams = [fake_stream(log, "contacts", "0-1")]
        state = webhooks_journal.delete_unused_subscriptions(state, client, streams)
        self.assertEqual(backfilled(state), ["contacts", "deals"])

        with patch.object(webhooks_journal, "time", FakeTime()):
            state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(backfilled(state), ["contacts"])

    def test_state_without_subscriptions_is_left_alone(self, write_state):
        log = []
        for state in ({}, journal_state(subscriptions=None)):
            webhooks_journal.delete_unused_subscriptions(state, steady_client(log), [])
        self.assertEqual(log, [])
        write_state.assert_not_called()


def with_bookmark(state, stream_id, **bookmarks):
    state.setdefault("bookmarks", {}).setdefault(stream_id, {}).update(bookmarks)
    return state


@patch("singer.write_state")
class TestRewindOnDrift(JournalSyncTestCase):

    def sync_contacts(self, client, state, **kwargs):
        polled = []
        webhooks_journal.sync(state, client, [fake_stream([], "contacts", "0-1", polled_bookmarks=polled,
                                                          **kwargs)])
        return polled

    def drifted_client(self):
        client = FakeClient([])
        client.subscription("0-1", actions=["CREATE"])
        return client

    def test_drifted_subscription_polls_from_before_it_was_last_seen_right(self, _write_state):
        state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                              updatedAt="2026-11-10T00:00:00.000000Z")
        polled = self.sync_contacts(self.drifted_client(), state)
        # Last seen right at 09:00, less the clock skew margin.
        self.assertEqual(polled[0]["updatedAt"], "2026-11-01T08:55:00.000000Z")

    def test_bookmark_already_before_then_is_kept(self, _write_state):
        state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                              updatedAt="2026-10-01T00:00:00.000000Z")
        polled = self.sync_contacts(self.drifted_client(), state)
        self.assertEqual(polled[0]["updatedAt"], "2026-10-01T00:00:00.000000Z")

    def test_deleted_or_missing_subscription_rewinds_too(self, _write_state):
        deleted = FakeClient([])
        deleted.subscription("0-1", deletedAt="2026-11-19T10:00:00Z")
        for client in (deleted, FakeClient([])):
            with self.subTest(deleted=client is deleted):
                state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                                      updatedAt="2026-11-10T00:00:00.000000Z")
                polled = self.sync_contacts(client, state)
                self.assertEqual(polled[0]["updatedAt"], "2026-11-01T08:55:00.000000Z")

    def test_without_a_time_it_was_last_seen_right_every_bookmark_key_is_removed(self, _write_state):
        state = with_bookmark(journal_state(backfilled=["companies"], subscriptions=None), "companies",
                              property_hs_lastmodifieddate="2026-11-10T00:00:00.000000Z",
                              hs_lastmodifieddate="2026-11-09T00:00:00.000000Z",
                              current_sync_start="2026-11-10T00:00:00.000000Z")
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-2": {"id": 102}}
        client = FakeClient([])
        client.subscription("0-2", properties=["name"])
        polled = []

        webhooks_journal.sync(state, client, [fake_stream(
            [], "companies", "0-2", bookmark_keys=("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
            polled_bookmarks=polled)])

        self.assertEqual(polled[0], {"current_sync_start": "2026-11-10T00:00:00.000000Z"})

    def test_only_the_older_bookmark_key_is_rewound_when_it_is_the_one_stored(self, _write_state):
        state = with_bookmark(journal_state(backfilled=["deals"], subscriptions={"0-3": 103}), "deals",
                              hs_lastmodifieddate="2026-11-10T00:00:00.000000Z")
        client = FakeClient([])
        client.subscription("0-3", objectIds=[1])
        polled = []

        webhooks_journal.sync(state, client, [fake_stream(
            [], "deals", "0-3", bookmark_keys=("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
            polled_bookmarks=polled)])

        self.assertEqual(polled[0], {"hs_lastmodifieddate": "2026-11-01T08:55:00.000000Z"})

    def test_subscription_seen_right_and_active_records_when(self, _write_state):
        client = FakeClient([])
        client.subscription("0-1")
        state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                              updatedAt="2026-11-10T00:00:00.000000Z")
        before = singer.utils.now().replace(microsecond=0)

        polled = self.sync_contacts(client, state)

        self.assertEqual(polled, [])
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-10T00:00:00.000000Z")
        verified_at = state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"]
        self.assertGreaterEqual(singer.utils.strptime_to_utc(verified_at), before)

    def test_pending_subscription_does_not_count_as_seen_right(self, _write_state):
        client = FakeClient([])
        client.subscription("0-1", status=PENDING)
        client.reads_until_active = {101: 1}
        state = synced_state({"0-1": 101}, ["contacts"])
        self.sync_contacts(client, state)
        self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"], VERIFIED_AT)

    def test_written_subscription_records_when_it_was_written(self, _write_state):
        state = {}
        before = singer.utils.now().replace(microsecond=0)
        self.sync_contacts(FakeClient([]), state)
        verified_at = state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"]
        self.assertGreaterEqual(singer.utils.strptime_to_utc(verified_at), before)


class TestEventChecks(unittest.TestCase):

    def test_events_for_another_portal_are_counted_apart_and_not_acted_on(self):
        events = [event("UPDATE", 1), dict(event("UPDATE", 2), portalId=999), dict(event("UPDATE", 3), portalId="123"),
                  {key: value for key, value in event("UPDATE", 4).items() if key != "portalId"}]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"].changed_ids, ["1", "3"])
        self.assertEqual(counts["other_portal"], 2)

    def test_object_ids_that_are_not_digits_are_unrecognized(self):
        bad = ["12a", "1/../2", "", True, -5, 1.5, None, "١٢"]
        events = [event("UPDATE", object_id) for object_id in bad] + [event("UPDATE", 12), event("UPDATE", "13")]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"].changed_ids, ["12", "13"])
        self.assertEqual(counts["unrecognized"], len(bad))


@patch("singer.write_state")
class TestJournalValuesFromState(JournalSyncTestCase):

    def test_chunk_with_an_event_for_another_portal_fails_before_emitting_or_moving_the_offset(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), dict(event("UPDATE", 2), portalId=999)]}}
        state = journal_state(backfilled=["contacts"])

        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        self.assertIn("portal other than 123", str(raised.exception))
        self.assertNotIn("emit", [item[0] for item in log])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o0"))

    def test_stored_subscription_id_the_server_would_not_issue_is_written_again(self, _write_state):
        for bad_id in ("1/../2", "sub-1", True, -1, None):
            with self.subTest(bad_id=bad_id):
                log = []
                state = journal_state(backfilled=["contacts"], subscriptions=None)
                state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-1": {"id": bad_id}}
                state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
                self.assertEqual(log[0], ("subscribe", "0-1"))
                self.assertNotIn("read_subscription", [item[0] for item in log])
                self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_stored_offset_the_journal_would_not_issue_counts_as_aged_out(self, _write_state):
        for bad_offset in ("../latest", "o0", 42, off("o0") + "/x"):
            with self.subTest(bad_offset=bad_offset):
                log = []
                with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
                    state = webhooks_journal.sync(journal_state(bad_offset, ["contacts"]), steady_client(log),
                                                  [fake_stream(log, "contacts", "0-1")])
                self.assertNotIn("entries_after", [item[0] for item in log])
                self.assertEqual(log[1:], [("latest",), ("poll", "contacts")])
                self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("latest"))


@patch("singer.write_state")
class TestReadsWithinARun(JournalSyncTestCase):

    def two_chunks(self, first_events, second_events):
        log = []
        full_page = [entry(off("p1-{}".format(i)), "u1") for i in range(webhooks_journal.ENTRIES_PER_CHUNK)]
        client = steady_client(log, pages=[full_page, [entry(off("p2"), "u2")]])
        client.files = {"u1": {"journalEvents": first_events}, "u2": {"journalEvents": second_events}}
        return log, client

    def emitted(self, log):
        return [(item[1], item[2]) for item in log if item[0] == "emit"]

    def test_change_a_read_started_after_is_not_read_again(self, _write_state):
        log, client = self.two_chunks(
            [event("UPDATE", 1, occurred_at="2026-11-01T11:00:00Z")],
            [event("UPDATE", 1, occurred_at="2026-11-01T11:54:00Z"),
             event("UPDATE", 2, occurred_at="2026-11-01T11:54:00Z")])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(backfilled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(self.emitted(log), [("contacts", ObjectChanges(["1"], [])),
                                             ("contacts", ObjectChanges(["2"], []))])

    def test_change_within_the_clock_skew_margin_of_the_read_is_read_again(self, _write_state):
        log, client = self.two_chunks(
            [event("UPDATE", 1, occurred_at="2026-11-01T11:00:00Z")],
            [event("UPDATE", 1, occurred_at="2026-11-01T11:56:00Z")])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(backfilled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(self.emitted(log), [("contacts", ObjectChanges(["1"], [])),
                                             ("contacts", ObjectChanges(["1"], []))])

    def test_change_without_a_time_is_read_again(self, _write_state):
        log, client = self.two_chunks([event("UPDATE", 1)], [dict(event("UPDATE", 1), occurredAt=None)])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(backfilled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(len(self.emitted(log)), 2)

    def test_ticket_read_as_changed_is_still_read_as_deleted(self, _write_state):
        # Reading a changed ticket doesn't return it once deleted, so its delete is still read.
        log, client = self.two_chunks(
            [event("UPDATE", 7, "0-5", occurred_at="2026-11-01T10:00:00Z")],
            [event("DELETE", 7, "0-5", occurred_at="2026-11-01T11:00:00Z")])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(backfilled=["tickets"]), client,
                                  [fake_stream(log, "tickets", "0-5")])
        self.assertEqual(self.emitted(log), [("tickets", ObjectChanges(["7"], [])),
                                             ("tickets", ObjectChanges([], ["7"]))])

    def test_reads_are_only_remembered_within_a_run(self, _write_state):
        events = [event("UPDATE", 1, occurred_at="2026-11-01T11:00:00Z")]
        state = journal_state(backfilled=["contacts"])
        log = []
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            for page in (off("a"), off("b")):
                client = steady_client(log, pages=[[entry(page, "u1")]])
                client.files = {"u1": {"journalEvents": events}}
                state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(len(self.emitted(log)), 2)


S3_URL = "https://journal-bucket.s3.us-east-1.amazonaws.com/prod/123/o1.json?X-Amz-Signature=s3cr3t"


def file_response(data, status_code=200, headers=None, gzipped=False):
    """A streamed download as requests returns it, reading from `data` (bytes or a JSON body)."""
    if not isinstance(data, bytes):
        data = json.dumps(data).encode("utf-8")
    resp = requests.Response()
    resp.status_code = status_code
    if gzipped:
        import urllib3  # pylint: disable=import-outside-toplevel
        resp.raw = urllib3.HTTPResponse(body=io.BytesIO(gzip.compress(data)), preload_content=False,
                                        headers={"Content-Encoding": "gzip"}, decode_content=True)
    else:
        resp.raw = io.BytesIO(data)
    resp.headers.update(headers or {})
    return resp


def exception_chain(exc):
    while exc is not None:
        yield exc
        exc = exc.__cause__ or exc.__context__


@patch("time.sleep")
class TestJournalFileDownload(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_journal_file_is_downloaded_without_the_apps_token(self, _sleep):
        client = self.client()
        client.check_available()
        client.session.get.return_value = file_response({"journalEvents": [event("UPDATE", 1)]})

        self.assertEqual(client.download_entry(S3_URL), {"journalEvents": [event("UPDATE", 1)]})

        args, kwargs = client.session.get.call_args
        self.assertEqual(args, (S3_URL,))
        self.assertNotIn("headers", kwargs)
        self.assertNotIn("auth", kwargs)
        self.assertFalse(kwargs["allow_redirects"])
        self.assertTrue(kwargs["stream"])
        client.session.request.assert_not_called()

    def test_presigned_s3_hosts_are_accepted(self, _sleep):
        client = self.client()
        for url in ("https://s3.amazonaws.com/bucket/f.json", "https://bucket.s3.amazonaws.com/f.json",
                    "https://bucket.s3.eu-central-1.amazonaws.com/f.json",
                    "https://s3.us-west-2.amazonaws.com/bucket/f.json",
                    "https://bucket.s3-us-west-2.amazonaws.com/f.json",
                    "https://bucket.s3.dualstack.ap-southeast-2.amazonaws.com/f.json",
                    "https://my.bucket.s3.us-gov-west-1.amazonaws.com:443/f.json?X-Amz-Signature=x"):
            with self.subTest(url=url):
                client.session.get.return_value = file_response({"journalEvents": []})
                self.assertEqual(client.download_entry(url), {"journalEvents": []})

    def test_url_that_is_not_https_on_the_journal_file_host_is_refused(self, _sleep):
        client = self.client()
        for url in ("http://bucket.s3.amazonaws.com/f.json", "https://example.com/f.json",
                    "https://s3.amazonaws.com.example.com/f.json", "https://bucket.s3.amazonaws.com:8443/f.json",
                    "https://user@bucket.s3.amazonaws.com/f.json", "https://bucket.s3.amazonaws.com:x/f.json",
                    "https://evil.example/?h=bucket.s3.amazonaws.com", "file:///etc/passwd", None, 42):
            with self.subTest(url=url):
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    client.download_entry(url)
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)
        client.session.get.assert_not_called()

    def test_redirect_is_an_error_and_is_not_followed(self, _sleep):
        client = self.client()
        client.session.get.return_value = file_response(b"", 302, {"Location": "https://example.com/x"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("redirected", str(raised.exception))
        self.assertEqual(client.session.get.call_count, 1)

    def test_file_declared_larger_than_the_cap_is_not_read(self, _sleep):
        client = self.client()
        body = file_response({"journalEvents": []},
                             headers={"Content-Length": str(webhooks_journal.MAX_JOURNAL_FILE_BYTES + 1)})
        body.iter_content = MagicMock()
        client.session.get.return_value = body
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))
        body.iter_content.assert_not_called()

    def test_streamed_file_over_the_wire_cap_is_an_error(self, _sleep):
        client = self.client()
        client.session.get.return_value = file_response({"journalEvents": [event("UPDATE", i) for i in range(50)]})
        with patch.object(webhooks_journal, "MAX_JOURNAL_FILE_BYTES", 1000), \
             patch.object(webhooks_journal, "JOURNAL_FILE_CHUNK_BYTES", 256), \
             self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))

    def test_file_over_the_cap_once_decompressed_is_an_error(self, _sleep):
        client = self.client()
        payload = {"journalEvents": [event("UPDATE", 1)] * 200}
        client.session.get.return_value = file_response(payload, gzipped=True)
        with patch.object(webhooks_journal, "MAX_JOURNAL_FILE_BYTES", 2000), \
             patch.object(webhooks_journal, "JOURNAL_FILE_CHUNK_BYTES", 256), \
             self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("larger than", str(raised.exception))

        client.session.get.return_value = file_response(payload, gzipped=True)
        self.assertEqual(client.download_entry(S3_URL), payload)

    def test_file_that_is_not_a_json_object_is_an_error(self, _sleep):
        client = self.client()
        for data in (b"not json", b"[]"):
            with self.subTest(data=data):
                client.session.get.return_value = file_response(data)
                with self.assertRaises(webhooks_journal.WebhooksJournalException):
                    client.download_entry(S3_URL)

    def test_connection_failure_mid_file_is_retried_without_the_presigned_query(self, _sleep):
        client = self.client()

        def broken_chunks(**_kwargs):
            yield b'{"journalEvents": '
            raise requests.exceptions.ChunkedEncodingError("Connection broken for " + S3_URL)

        def broken():
            body = file_response({"journalEvents": []})
            body.iter_content = broken_chunks
            return body

        client.session.get.side_effect = lambda *args, **kwargs: broken()
        with self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertEqual(client.session.get.call_count, 5)
        for exc in exception_chain(raised.exception):
            self.assertNotIn("s3cr3t", str(exc))
        self.assertIsNone(raised.exception.__context__)


@patch("time.sleep")
class TestJournalErrorRedaction(unittest.TestCase):

    CLIENT_SECRET = "client/secret+value"
    SECRETS = (CLIENT_SECRET, "client%2Fsecret%2Bvalue", "cc-token-value", "crm-access-value",
               "crm-refresh-value", "s3cr3t")

    def client(self):
        client = webhooks_journal.WebhooksJournalClient(
            "client-id", self.CLIENT_SECRET, "123", 30,
            other_secrets=lambda: ["crm-access-value", "crm-refresh-value"])
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token-value", "expires_in": 1800})
        return client

    def leaky_text(self):
        return ("client_secret={} encoded client_secret=client%2Fsecret%2Bvalue token cc-token-value "
                "Bearer cc-token-value crm crm-access-value refresh crm-refresh-value url {}".format(
                    self.CLIENT_SECRET, S3_URL))

    def assert_redacted(self, exc):
        for chained in exception_chain(exc):
            for secret in self.SECRETS:
                self.assertNotIn(secret, str(chained))
        self.assertIsNone(exc.__context__)
        self.assertIsNone(exc.__cause__)

    def test_server_error_body_never_carries_secrets_into_the_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text=self.leaky_text())
        for call in (lambda: client.get_subscription(7), lambda: write_object_subscription(client, "0-1"),
                     lambda: client.delete_subscription(7), client.latest_offset,
                     lambda: client.entries_after(off("o1"))):
            with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                call()
            self.assert_redacted(raised.exception)
            self.assertIn("HTTP 403", str(raised.exception))

    def test_journal_page_errors_never_carry_secrets_into_the_error_or_logs(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"results": [], "errors": [
            {"message": self.leaky_text(), "context": {"offset": [off("o1")]}}]})
        with self.assertLogs("backoff", level="INFO") as logs, \
             self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.entries_after(off("o0"))
        self.assert_redacted(raised.exception)
        for message in logs.output:
            for secret in self.SECRETS:
                self.assertNotIn(secret, message)

    def expire_token(self, client):
        client.check_available()
        client._token_expires = singer.utils.now() - datetime.timedelta(seconds=1)  # pylint: disable=protected-access

    def test_token_error_never_carries_secrets_into_the_error(self, _sleep):
        client = self.client()
        self.expire_token(client)
        client.session.post.return_value = response(400, text=self.leaky_text())
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assert_redacted(raised.exception)

    def test_network_error_never_chains_the_original_exception(self, _sleep):
        client = self.client()
        client.check_available()
        client.session.request.side_effect = requests.exceptions.ConnectionError(self.leaky_text())
        with self.assertRaises(webhooks_journal.RetryableJournalException) as raised:
            client.get_subscription(7)
        self.assert_redacted(raised.exception)

        self.expire_token(client)
        client.session.post.side_effect = requests.exceptions.ConnectionError(self.leaky_text())
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assert_redacted(raised.exception)

    def test_logged_subscription_errors_are_redacted(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text=self.leaky_text())
        with patch("singer.write_state"), \
             self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            webhooks_journal.sync(journal_state(), client, [fake_stream([], "contacts", "0-1")])
        output = "\n".join(logs.output)
        self.assertIn("HTTP 403", output)
        for secret in self.SECRETS:
            self.assertNotIn(secret, output)


@patch("time.sleep")
class TestMalformedResponses(unittest.TestCase):

    def client(self, token_response):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = token_response
        return client

    def test_unusable_token_response_makes_the_journal_unavailable(self, _sleep):
        not_json = response(200)
        not_json.json.side_effect = ValueError("not JSON")
        for token_response in (not_json, response(200, ["cc-token"]), response(200, {"expires_in": 1800}),
                               response(200, {"access_token": "cc-token"}),
                               response(200, {"access_token": "cc-token", "expires_in": "soon"}),
                               response(200, {"access_token": "cc-token", "expires_in": True}),
                               response(200, {"access_token": None, "expires_in": 1800})):
            with self.subTest(body=token_response.json.return_value):
                with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
                    self.client(token_response).check_available()
                self.assertIsNone(raised.exception.__context__)

    def test_journal_page_that_is_not_a_json_object_is_an_error(self, _sleep):
        not_json = response(200)
        not_json.json.side_effect = ValueError("not JSON")
        for page in (not_json, response(200, [entry(off("o1"), "u1")]), response(200, None),
                     response(200, {"results": "nope"}), response(200, {"results": [{"url": "u1"}]})):
            with self.subTest(body=page.json.return_value):
                client = self.client(response(200, {"access_token": "cc-token", "expires_in": 1800}))
                client.session.request.return_value = page
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    client.entries_after(off("o0"))
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)

    def test_subscription_responses_that_are_not_json_objects_are_errors(self, _sleep):
        client = self.client(response(200, {"access_token": "cc-token", "expires_in": 1800}))
        client.session.request.return_value = response(200, ["not", "an", "object"])
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.get_subscription(7)
        client.session.request.return_value = response(200, {"id": "../7"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_object_subscription(client, "0-1")


@patch("time.sleep")
class TestJournalClientPaths(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_subscription_is_deleted_by_id(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        client.delete_subscription(7)
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("DELETE", webhooks_journal.SUBSCRIPTIONS_URL + "/7"))
        self.assertEqual(kwargs["headers"], {"Authorization": "Bearer cc-token"})

    def test_subscription_already_gone_counts_as_deleted(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(404, {"category": "OBJECT_NOT_FOUND"})
        client.delete_subscription(7)
        self.assertEqual(client.session.request.call_count, 1)

    def test_failed_delete_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(403, text="MISSING_SCOPES")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            client.delete_subscription(7)

    def test_values_in_url_paths_are_percent_encoded(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(204)
        client.delete_subscription("1/../2")
        self.assertEqual(client.session.request.call_args.args[1],
                         webhooks_journal.SUBSCRIPTIONS_URL + "/1%2F..%2F2")
        client.session.request.return_value = response(404)
        client.get_subscription("7?x=1")
        self.assertEqual(client.session.request.call_args.args[1], webhooks_journal.SUBSCRIPTIONS_URL + "/7%3Fx%3D1")
        client.session.request.side_effect = [response(200, {"results": []}), response(204)]
        client.entries_after("a/b#c")
        self.assertEqual([call.args[1] for call in client.session.request.call_args_list[-2:]],
                         [webhooks_journal.JOURNAL_URL + "/batch/a%2Fb%23c/next/100",
                          webhooks_journal.JOURNAL_URL + "/offset/a%2Fb%23c/next"])


@patch("singer.write_state")
@patch("time.sleep")
class TestEmptyBatchAfterAnOffset(unittest.TestCase):
    """On the GA version, batch next answers an aged-out offset with an empty page."""

    BATCH_URL = webhooks_journal.JOURNAL_URL + "/batch/{}/next/100".format(off("o0"))
    NEXT_URL = webhooks_journal.JOURNAL_URL + "/offset/{}/next".format(off("o0"))

    def client(self, batch, next_entry):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        subscription = FakeClient([], synced=["0-1"]).get_subscription(101)
        routes = {
            ("GET", webhooks_journal.SUBSCRIPTIONS_URL + "/101"): lambda: response(200, subscription),
            ("GET", self.BATCH_URL): batch,
            ("GET", self.NEXT_URL): next_entry,
            ("GET", webhooks_journal.JOURNAL_URL + "/latest"):
                lambda: response(200, {"currentOffset": off("latest")}),
        }
        client.session.request.side_effect = lambda method, url, **kwargs: routes[(method, url)]()
        return client

    def requested(self, client):
        return [call.args[1] for call in client.session.request.call_args_list]

    def sync(self, client, log):
        state = journal_state(backfilled=["contacts"], subscriptions={"0-1": 101})
        return webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

    def test_offset_the_single_next_endpoint_cannot_find_is_treated_as_aged_out(self, _sleep, _write_state):
        log = []
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(404, {"category": "OBJECT_NOT_FOUND"}))

        state = self.sync(client, log)

        self.assertEqual(log, [("poll", "contacts")])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("latest"))
        self.assertEqual(backfilled(state), ["contacts"])
        self.assertEqual(self.requested(client)[1:], [self.BATCH_URL, self.NEXT_URL,
                                                      webhooks_journal.JOURNAL_URL + "/latest"])

    def test_nothing_after_the_offset_keeps_it_without_polling(self, _sleep, _write_state):
        log = []
        client = self.client(lambda: response(200, {"results": []}), lambda: response(204))

        state = self.sync(client, log)

        self.assertEqual(log, [])
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o0"))
        self.assertEqual(backfilled(state), ["contacts"])
        self.assertEqual(self.requested(client)[1:], [self.BATCH_URL, self.NEXT_URL])

    def test_entry_after_an_empty_page_retries_the_read_instead_of_trusting_it(self, _sleep, _write_state):
        pages = [response(200, {"results": []}), response(200, {"results": [entry(off("o1"), "u1")]})]
        client = self.client(lambda: pages.pop(0),
                             lambda: response(200, entry(off("o1"), "u1")))

        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])
        self.assertEqual(self.requested(client), [self.BATCH_URL, self.NEXT_URL, self.BATCH_URL])

    def test_entry_after_an_empty_page_every_time_fails_the_read(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(200, entry(off("o1"), "u1")))

        with self.assertRaises(webhooks_journal.RetryableJournalException):
            client.entries_after(off("o0"))
        self.assertEqual(self.requested(client), [self.BATCH_URL, self.NEXT_URL] * 5)

    def test_unexpected_single_next_response_is_an_error_not_an_aged_out_offset(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}),
                             lambda: response(403, text="MISSING_SCOPES"))

        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.entries_after(off("o0"))
        self.assertNotIsInstance(raised.exception, webhooks_journal.JournalOffsetNotFoundException)
        self.assertIn("HTTP 403", str(raised.exception))

    def test_page_with_entries_makes_no_single_next_request(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": [entry(off("o1"), "u1")]}),
                             lambda: response(204))

        self.assertEqual(client.entries_after(off("o0")), [entry(off("o1"), "u1")])
        self.assertEqual(self.requested(client), [self.BATCH_URL])

    def test_empty_read_from_the_earliest_entry_makes_no_single_next_request(self, _sleep, _write_state):
        client = self.client(lambda: response(200, {"results": []}), lambda: response(204))
        client.session.request.side_effect = None
        client.session.request.return_value = response(200, {"results": []})

        self.assertEqual(client.entries_after(None), [])
        self.assertEqual(self.requested(client), [webhooks_journal.JOURNAL_URL + "/batch/earliest/100"])


@patch("time.sleep")
class TestApiVersions(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        return client

    def test_journal_reads_use_the_ga_version(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"currentOffset": off("o1")})
        client.latest_offset()
        client.session.request.return_value = response(200, {"results": []})
        client.entries_after(None)
        client.session.request.side_effect = [response(200, {"results": []}), response(204)]
        client.entries_after(off("o0"))
        self.assertEqual([call.args for call in client.session.request.call_args_list], [
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/latest"),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/batch/earliest/100"),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/batch/{}/next/100".format(off("o0"))),
            ("GET", "https://api.hubapi.com/webhooks-journal/journal/2026-09/offset/{}/next".format(off("o0"))),
        ])

    def test_subscription_calls_use_the_beta_version(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"id": 7, "status": "ACTIVE"})
        write_object_subscription(client, "0-1")
        client.get_subscription(7)
        client.session.request.return_value = response(204)
        client.delete_subscription(7)
        self.assertEqual([call.args for call in client.session.request.call_args_list], [
            ("POST", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta"),
            ("GET", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta/7"),
            ("DELETE", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta/7"),
        ])


class TestRecordIdsInUrlPaths(unittest.TestCase):

    def test_record_id_read_by_id_is_percent_encoded(self):
        with patch("tap_hubspot.request", return_value=None) as by_id:
            journal_hydration.read_v1_records_by_id("deals_detail", "deal_id", ["5/../6?x"])
        self.assertEqual(by_id.call_args.args[0], tap_hubspot.get_url("deals_detail", deal_id="5%2F..%2F6%3Fx"))


@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestJournalPortalAndBookmarks(JournalConfigTestCase):

    def ctx(self):
        return journal_ctx()

    def test_portal_id_in_the_config_is_never_used(self, check):
        tap_hubspot.CONFIG["portal_id"] = 123
        with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None), \
             self.assertLogs(tap_hubspot.LOGGER, level="WARNING") as logs:
            result = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
        self.assertEqual(result, ([], None))
        self.assertIn("portal id", "".join(logs.output))
        check.assert_not_called()

    def test_token_is_refreshed_first_when_none_was_acquired_yet(self, _check):
        tap_hubspot.CONFIG["token_expires"] = None

        def refresh():
            tap_hubspot.TOKEN_PORTAL_ID = 456

        with patch.object(tap_hubspot, "TOKEN_PORTAL_ID", None), \
             patch("tap_hubspot.acquire_access_token_from_refresh_token", side_effect=refresh) as acquire:
            _, client = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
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
        _, client = journal_hydration.get_journal_streams({}, [stream("contacts")], self.ctx(), {})
        self.assertEqual(client.redact("oauth-token oauth-refresh-token secret"), "********** ********** **********")

    def test_journal_streams_carry_the_keys_polling_reads_their_bookmarks_from(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = "contacts,companies,deals,cars"
        selected = [stream("contacts"), stream("companies"), stream("deals"), stream("cars")]
        streams, _ = journal_hydration.get_journal_streams({}, selected, self.ctx(), {"cars": "2-555"})
        self.assertEqual({s.tap_stream_id: s.bookmark_keys for s in streams},
                         {"contacts": ("updatedAt",), "cars": ("updatedAt",),
                          "companies": ("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
                          "deals": ("property_hs_lastmodifieddate", "hs_lastmodifieddate")})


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
        return [stream("contacts"), stream("owners"), stream("deals")]

    def test_journal_mode_off_deletes_the_stored_subscriptions_and_polls(self, check, delete, journal_sync, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        state = journal_state(backfilled=["contacts"], subscriptions={"0-1": 101})
        streams = self.streams()
        with patch("tap_hubspot.STREAMS", streams):
            tap_hubspot.do_sync(state, self.catalog())

        check.assert_called_once()
        delete.assert_called_once_with(101)
        self.assertEqual(stored_ids(state), {})
        self.assertEqual(backfilled(state), ["contacts"])
        journal_sync.assert_not_called()
        streams[0].sync.assert_called_once()

    def test_journal_mode_off_with_nothing_stored_never_requests_a_token(self, check, delete, _js, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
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
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        delete.side_effect = webhooks_journal.WebhooksJournalException("HTTP 500")
        state = journal_state(subscriptions={"0-1": 101})
        streams = self.streams()
        with patch("tap_hubspot.STREAMS", streams), self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            tap_hubspot.do_sync(state, self.catalog())
        self.assertEqual(stored_ids(state), {"0-1": 101})
        streams[0].sync.assert_called_once()

    def test_subscriptions_are_kept_when_the_journal_cant_be_used(self, check, delete, _js, _c, _ws):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = None
        tap_hubspot.CONFIG["api_key"] = "pat-123"
        state = journal_state(subscriptions={"0-1": 101})
        with patch("tap_hubspot.STREAMS", self.streams()), \
             self.assertLogs(tap_hubspot.LOGGER, level="WARNING"):
            tap_hubspot.do_sync(state, self.catalog())
        check.assert_not_called()
        delete.assert_not_called()
        self.assertEqual(stored_ids(state), {"0-1": 101})


def association_event(action, from_id, from_type, to_id, to_type, occurred_at="2026-11-01T10:00:00.000Z",
                      association_type_id=1):
    return {"type": "association", "portalId": 123, "action": action, "fromObjectTypeId": from_type,
            "fromObjectId": from_id, "toObjectTypeId": to_type, "toObjectId": to_id,
            "associationTypeId": association_type_id, "associationCategory": "HUBSPOT_DEFINED",
            "isPrimary": False, "occurredAt": occurred_at}


# Tickets emit their contacts and companies; contacts emit their tickets.
ASSOCIATED = {"0-5": ("0-1", "0-2"), "0-1": ("0-5",)}


class TestAssociationEvents(unittest.TestCase):

    def collapse(self, events, object_type_ids=("0-1", "0-5"), associated=None):
        return webhooks_journal.collapse_events(events, set(object_type_ids), 123,
                                                ASSOCIATED if associated is None else associated)

    def test_association_change_re_reads_the_from_record(self):
        events = [association_event("ASSOCIATION_ADDED", 7, "0-5", 9, "0-2"),
                  association_event("ASSOCIATION_REMOVED", 8, "0-5", 3, "0-1")]
        changes, _, counts = self.collapse(events)
        self.assertEqual(changes, {"0-5": ObjectChanges(["7", "8"], [])})
        self.assertEqual(counts["association"], 2)

    def test_only_the_from_record_is_re_read_because_each_direction_is_its_own_event(self):
        changes, _, _ = self.collapse([association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1")])
        self.assertEqual(changes, {"0-5": ObjectChanges(["7"], [])})
        changes, _, _ = self.collapse([association_event("ASSOCIATION_ADDED", 3, "0-1", 7, "0-5")])
        self.assertEqual(changes, {"0-1": ObjectChanges(["3"], [])})

    def test_associated_type_the_stream_does_not_emit_is_another_object_type(self):
        events = [association_event("ASSOCIATION_ADDED", 3, "0-1", 9, "0-2"),
                  association_event("ASSOCIATION_ADDED", 9, "0-2", 3, "0-1")]
        changes, _, counts = self.collapse(events)
        self.assertEqual(changes, {})
        self.assertEqual(counts["other_object_type"], 2)

    def test_stream_without_associations_is_not_re_read_for_association_changes(self):
        changes, _, counts = self.collapse([association_event("ASSOCIATION_ADDED", 3, "0-1", 7, "0-5")],
                                           associated={"0-5": ("0-1",)})
        self.assertEqual(changes, {})
        self.assertEqual(counts["other_object_type"], 1)

    def test_any_associated_type_is_re_read_when_the_types_are_not_narrowed(self):
        changes, _, _ = self.collapse([association_event("ASSOCIATION_ADDED", 7, "0-5", 4, "0-49")],
                                      associated={"0-5": None})
        self.assertEqual(changes, {"0-5": ObjectChanges(["7"], [])})

    def test_association_removed_after_a_delete_does_not_bring_the_record_back(self):
        events = [event("DELETE", 7, "0-5", occurred_at="2026-11-01T10:00:00Z"),
                  association_event("ASSOCIATION_REMOVED", 7, "0-5", 3, "0-1", occurred_at="2026-11-01T10:00:01Z"),
                  association_event("ASSOCIATION_ADDED", 8, "0-5", 3, "0-1", occurred_at="2026-11-01T10:00:00Z"),
                  event("DELETE", 8, "0-5", occurred_at="2026-11-01T10:00:01Z")]
        changes, latest, _ = self.collapse(events)
        self.assertEqual(changes, {"0-5": ObjectChanges([], ["7", "8"])})
        self.assertEqual(latest, {"0-5": utc(2026, 11, 1, 10, 0, 1)})

    def test_restore_after_a_delete_then_an_association_change_hydrates(self):
        events = [event("DELETE", 7, "0-5", occurred_at="2026-11-01T10:00:00Z"),
                  event("RESTORE", 7, "0-5", occurred_at="2026-11-01T10:00:01Z"),
                  association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1", occurred_at="2026-11-01T10:00:02Z")]
        changes, _, _ = self.collapse(events)
        self.assertEqual(changes, {"0-5": ObjectChanges(["7"], [])})

    def test_object_and_association_events_order_together_and_set_the_ceiling(self):
        events = [association_event("ASSOCIATION_ADDED", 2, "0-5", 3, "0-1", occurred_at="2026-11-01T10:05:00Z"),
                  event("UPDATE", 1, "0-5", occurred_at="2026-11-01T10:00:00Z"),
                  event("UPDATE", 2, "0-5", occurred_at="2026-11-01T10:01:00Z")]
        changes, latest, counts = self.collapse(events)
        self.assertEqual(changes["0-5"].changed_ids, ["1", "2"])
        self.assertEqual(changes["0-5"].occurred_at["2"], utc(2026, 11, 1, 10, 5))
        self.assertEqual(latest, {"0-5": utc(2026, 11, 1, 10, 5)})
        self.assertEqual((counts["changed"], counts["association"]), (2, 1))

    def test_malformed_association_events_are_unrecognized_and_other_portals_counted(self):
        bad = [dict(association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1"), fromObjectId=value)
               for value in ("7a", "1/../2", True, None)]
        missing_type = association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1")
        del missing_type["fromObjectTypeId"]
        other_portal = dict(association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1"), portalId=999)
        unknown_action = association_event("ASSOCIATION_CHANGED", 7, "0-5", 3, "0-1")
        changes, _, counts = self.collapse(bad + [missing_type, other_portal, unknown_action])
        self.assertEqual(changes, {})
        self.assertEqual(counts["unrecognized"], 6)
        self.assertEqual(counts["other_portal"], 1)

    def test_without_association_streams_association_events_route_nowhere(self):
        changes, _, counts = webhooks_journal.collapse_events(
            [association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1")], {"0-5"}, 123)
        self.assertEqual(changes, {})
        self.assertEqual(counts["other_object_type"], 1)


TICKET_ASSOCIATED = ("0-1", "0-2")


def ticket_stream(log, associated=TICKET_ASSOCIATED, **kwargs):
    return fake_stream(log, "tickets", "0-5", associated=associated, **kwargs)


@patch("singer.write_state")
class TestAssociationSubscriptions(JournalSyncTestCase):

    def synced(self, log, associated=TICKET_ASSOCIATED, **fields):
        """A client with the ticket subscriptions earlier syncs wrote, and the state they left."""
        client = self.recording(log)
        client.subscription("0-5")
        client.association_subscription("0-5", associated, **fields)
        state = journal_state(backfilled=["tickets"], subscriptions={"0-5": 105},
                              association_subscriptions={"0-5": 205})
        return client, state

    def test_first_run_writes_both_subscriptions_then_pins_and_polls_once(self, _write_state):
        log = []
        client = self.recording(log)

        state = webhooks_journal.sync({}, client, [ticket_stream(log)])

        self.assertEqual(log, [("subscribe", "0-5"), ("subscribe_associations", "0-5", TICKET_ASSOCIATED),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("latest",), ("poll", "tickets"), ("entries_after", off("latest"))])
        self.assertEqual(stored_ids(state), {"0-5": 1000})
        self.assertEqual(stored_association_ids(state), {"0-5": 1001})
        self.assertEqual(client.subscriptions[1001]["associatedObjectTypeIds"], ["0-1", "0-2"])
        self.assertEqual(backfilled(state), ["tickets"])

    def test_stream_without_associations_gets_no_association_subscription(self, _write_state):
        log = []
        state = webhooks_journal.sync({}, self.recording(log), [ticket_stream(log, associated=())])
        self.assertNotIn("subscribe_associations", [item[0] for item in log])
        self.assertNotIn(webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY, state[webhooks_journal.STATE_KEY])

    def test_steady_subscriptions_are_each_read_once_and_not_written(self, _write_state):
        log = []
        client, state = self.synced(log)

        state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertEqual(log, [("read_subscription", 105), ("read_subscription", 205),
                               ("entries_after", off("o0"))])
        self.assertEqual(backfilled(state), ["tickets"])

    def test_association_subscription_missing_from_state_is_written_and_polls_the_stream_once(self, write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-5")
        state = journal_state(backfilled=["tickets"], subscriptions={"0-5": 105})
        streams = [ticket_stream(log)]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("read_subscription", 105),
                               ("subscribe_associations", "0-5", TICKET_ASSOCIATED),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "tickets"), ("entries_after", off("o0"))])
        self.assertEqual(stored_ids(state), {"0-5": 105})
        self.assertEqual(stored_association_ids(state), {"0-5": 1001})
        self.assertEqual(backfilled(state), ["tickets"])
        self.assertEqual(stored_association_ids(write_state.call_args_list[0].args[0]), {"0-5": 1001})

        del log[:]
        webhooks_journal.sync(state, client, streams)
        self.assertEqual(log, [("read_subscription", 105), ("read_subscription", 1001),
                               ("entries_after", off("o0"))])

    def test_changed_associated_types_rewrite_rewind_wait_and_poll_again(self, _write_state):
        log = []
        client, state = self.synced(log, associated=("0-1",))
        client.write_status = PENDING
        with_bookmark(state, "tickets", updatedAt="2026-11-10T00:00:00.000000Z")
        polled = []

        state = webhooks_journal.sync(state, client, [ticket_stream(log, polled_bookmarks=polled)])

        self.assertEqual(log, [("read_subscription", 105), ("read_subscription", 205),
                               ("subscribe_associations", "0-5", TICKET_ASSOCIATED),
                               ("sleep", 2), ("read_subscription", 205),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "tickets"), ("entries_after", off("o0"))])
        self.assertEqual(polled[0]["updatedAt"], "2026-11-01T08:55:00.000000Z")
        self.assertEqual(client.subscriptions[205]["associatedObjectTypeIds"], ["0-1", "0-2"])
        self.assertEqual(client.subscriptions[105]["actions"], webhooks_journal.OBJECT_ACTIONS)
        self.assertEqual(backfilled(state), ["tickets"])

    def test_other_changed_settings_rewrite_the_association_subscription(self, _write_state):
        for fields in ({"actions": ["ASSOCIATION_ADDED"]}, {"objectIds": [7]},
                       {"actionOverrides": {"ASSOCIATION_ADDED": {}}}, {"subscriptionType": "OBJECT"},
                       {"objectTypeId": "0-1"}, {"portalId": 999}, {"deletedAt": "2026-11-19T10:00:00Z"}):
            with self.subTest(fields=fields):
                log = []
                client, state = self.synced(log, **fields)
                webhooks_journal.sync(state, client, [ticket_stream(log)])
                self.assertIn(("subscribe_associations", "0-5", TICKET_ASSOCIATED), log)
                self.assertIn(("poll", "tickets"), log)

    def test_every_associated_type_matches_only_a_subscription_without_a_list(self, _write_state):
        for server_list, drifted in ((None, False), ([], False), (["0-1"], True)):
            with self.subTest(server_list=server_list):
                log = []
                client, state = self.synced(log, associated=server_list)
                webhooks_journal.sync(state, client, [ticket_stream(log, associated=None)])
                self.assertEqual(("subscribe_associations", "0-5", None) in log, drifted)

    def test_subscription_for_every_associated_type_covers_the_types_the_stream_wants(self, _write_state):
        for server_list in (None, []):
            with self.subTest(server_list=server_list):
                log = []
                client, state = self.synced(log, associated=server_list)
                webhooks_journal.sync(state, client, [ticket_stream(log)])
                self.assertEqual(log, [("read_subscription", 105), ("read_subscription", 205),
                                       ("entries_after", off("o0"))])

    def test_missing_association_subscription_is_written_again_and_its_id_stored(self, _write_state):
        log = []
        client, state = self.synced(log)
        del client.subscriptions[205]

        state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertEqual(log[:3], [("read_subscription", 105), ("read_subscription", 205),
                                   ("subscribe_associations", "0-5", TICKET_ASSOCIATED)])
        self.assertIn(("poll", "tickets"), log)
        self.assertEqual(stored_association_ids(state), {"0-5": 1001})

    def test_association_subscription_that_cant_be_written_polls_the_stream_and_keeps_the_object_one(
            self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-5")
        client.failing_association_subscriptions = {"0-5"}
        state = journal_state(backfilled=["tickets"], subscriptions={"0-5": 105})

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertEqual(log, [("read_subscription", 105),
                               ("subscribe_associations", "0-5", TICKET_ASSOCIATED), ("poll", "tickets")])
        self.assertEqual(stored_ids(state), {"0-5": 105})
        self.assertEqual(backfilled(state), [])

    def test_both_pending_subscriptions_are_waited_for_together(self, _write_state):
        log = []
        client = self.recording(log)
        client.write_status = PENDING
        client.reads_until_active = {1001: 1}

        webhooks_journal.sync({}, client, [ticket_stream(log)])

        self.assertEqual(log[:9], [("subscribe", "0-5"), ("subscribe_associations", "0-5", TICKET_ASSOCIATED),
                                   ("sleep", 2), ("read_subscription", 1000), ("read_subscription", 1001),
                                   ("sleep", 4), ("read_subscription", 1001),
                                   ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                                   ("latest",)])

    def test_association_subscription_still_pending_at_the_deadline_polls_the_stream(self, _write_state):
        log = []
        client, state = self.synced(log, status=PENDING)
        client.reads_until_active = {205: 1000}

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertIn("subscription 205 is not active", "\n".join(logs.output))
        self.assertIn(("poll", "tickets"), log)
        self.assertNotIn(("entries_after", off("o0")), log)
        self.assertEqual(backfilled(state), [])

    def test_object_and_association_entries_in_one_file_emit_each_record_once(self, _write_state):
        log = []
        client, state = self.synced(log)
        client.subscription("0-1")
        client.pages = [[entry(off("o1"), "u1")]]
        client.files = {"u1": {"journalEvents": [
            event("UPDATE", 1, "0-5", occurred_at="2026-11-01T10:00:00Z"),
            event("DELETE", 4, "0-5", occurred_at="2026-11-01T10:01:00Z"),
            association_event("ASSOCIATION_REMOVED", 4, "0-5", 3, "0-1", occurred_at="2026-11-01T10:02:00Z"),
            association_event("ASSOCIATION_ADDED", 2, "0-5", 9, "0-2", occurred_at="2026-11-01T10:05:00Z"),
            association_event("ASSOCIATION_ADDED", 9, "0-2", 2, "0-5", occurred_at="2026-11-01T10:05:00Z"),
            association_event("ASSOCIATION_ADDED", 1, "0-5", 3, "0-1", occurred_at="2026-11-01T09:59:00Z"),
            association_event("ASSOCIATION_ADDED", 3, "0-1", 1, "0-5", occurred_at="2026-11-01T09:59:00Z"),
            event("UPDATE", 5, "0-1", occurred_at="2026-11-01T10:03:00Z")]}}
        state["bookmarks"]["contacts"] = {webhooks_journal.BASELINE_POLLED_KEY: True}
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY].update(stored({"0-1": 101}))

        state = webhooks_journal.sync(state, client, [ticket_stream(log), fake_stream(log, "contacts", "0-1")])

        emits = {item[1]: (item[2], item[3]) for item in log if item[0] == "emit"}
        self.assertEqual(emits, {"tickets": (ObjectChanges(["1", "2"], ["4"]), utc(2026, 11, 1, 10, 5)),
                                 "contacts": (ObjectChanges(["5"], []), utc(2026, 11, 1, 10, 3))})
        self.assertEqual(state[webhooks_journal.STATE_KEY]["offset"], off("o1"))


@patch("singer.write_state")
class TestDeleteUnusedAssociationSubscriptions(unittest.TestCase):

    def client_and_state(self, log):
        client = FakeClient(log, synced=("0-1", "0-5"))
        client.association_subscription("0-1", ("0-5",))
        client.association_subscription("0-5", TICKET_ASSOCIATED)
        state = journal_state(backfilled=["contacts", "tickets"], subscriptions={"0-1": 101, "0-5": 105},
                              association_subscriptions={"0-1": 201, "0-5": 205})
        return client, state

    def test_stream_leaving_journal_mode_has_both_its_subscriptions_deleted(self, _write_state):
        log = []
        client, state = self.client_and_state(log)

        state = webhooks_journal.delete_unused_subscriptions(
            state, client, [fake_stream(log, "contacts", "0-1", associated=("0-5",))])

        self.assertEqual(log, [("read_subscription", 105), ("delete_subscription", 105),
                               ("read_subscription", 205), ("delete_subscription", 205)])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(stored_association_ids(state), {"0-1": 201})
        self.assertEqual(backfilled(state), ["contacts", "tickets"])

    def test_deselected_associations_delete_only_the_association_subscription(self, _write_state):
        log = []
        client, state = self.client_and_state(log)
        streams = [fake_stream(log, "contacts", "0-1"), ticket_stream(log)]

        state = webhooks_journal.delete_unused_subscriptions(state, client, streams)

        self.assertEqual(log, [("read_subscription", 201), ("delete_subscription", 201)])
        self.assertEqual(stored_ids(state), {"0-1": 101, "0-5": 105})
        self.assertEqual(stored_association_ids(state), {"0-5": 205})
        self.assertEqual(backfilled(state), ["contacts", "tickets"])

    def test_failed_association_delete_is_kept_to_try_again(self, _write_state):
        log = []
        client, state = self.client_and_state(log)
        client.failing_deletes = {201}

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(state, client, [])

        self.assertIn("association subscription 201", "\n".join(logs.output))
        self.assertEqual(stored_association_ids(state), {"0-1": 201})
        self.assertEqual(stored_ids(state), {})

    def test_only_association_subscriptions_stored_still_count_as_subscriptions(self, _write_state):
        state = journal_state(subscriptions=None, association_subscriptions={"0-1": 201})
        self.assertTrue(webhooks_journal.has_subscriptions(state))


@patch("time.sleep")
class TestAssociationSubscriptionClient(unittest.TestCase):

    def client(self):
        client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
        client.session = MagicMock()
        client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
        client.session.request.return_value = response(200, {"id": 9, "status": PENDING})
        return client

    def test_association_subscription_is_written_for_the_associated_types(self, _sleep):
        client = self.client()
        self.assertEqual(write_association_subscription(client, "0-5", ("0-1", "0-2")), {"id": 9, "status": PENDING})
        args, kwargs = client.session.request.call_args
        self.assertEqual(args, ("POST", "https://api.hubapi.com/webhooks-journal/subscriptions/2027-03-beta"))
        self.assertEqual(kwargs["json"], {"subscriptionType": "ASSOCIATION", "objectTypeId": "0-5", "portalId": 123,
                                          "actions": ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"],
                                          "associatedObjectTypeIds": ["0-1", "0-2"]})

    def test_every_associated_type_leaves_the_list_out(self, _sleep):
        client = self.client()
        write_association_subscription(client, "2-555", None)
        self.assertNotIn("associatedObjectTypeIds", client.session.request.call_args.kwargs["json"])

    def test_types_the_app_cant_read_make_it_subscribe_to_every_type(self, _sleep):
        client = self.client()
        missing_scope = response(400, {"status": "error", "category": "VALIDATION_ERROR",
                                       "subCategory": "WebhooksJournalSnapshotErrorType.MISSING_SCOPE"},
                                 text="Missing scope 'crm.objects.emails.read'")
        client.session.request.side_effect = [missing_scope, response(200, {"id": 9, "status": PENDING})]
        with self.assertLogs(webhooks_journal.LOGGER, level="INFO"):
            self.assertEqual(write_association_subscription(client, "2-555", ("0-1", "0-49")),
                             {"id": 9, "status": PENDING})
        bodies = [call.kwargs["json"] for call in client.session.request.call_args_list]
        self.assertEqual(bodies[0]["associatedObjectTypeIds"], ["0-1", "0-49"])
        self.assertNotIn("associatedObjectTypeIds", bodies[1])

    def test_missing_scope_for_every_type_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(
            400, {"subCategory": "WebhooksJournalSnapshotErrorType.MISSING_SCOPE"}, text="Missing scope")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "2-555", None)
        self.assertEqual(client.session.request.call_count, 1)

    def test_other_rejected_lists_are_not_retried_for_every_type(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(400, {"category": "VALIDATION_ERROR"}, text="bad")
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "0-5", ("0-1",))
        self.assertEqual(client.session.request.call_count, 1)

    def test_written_association_subscription_without_an_id_is_an_error(self, _sleep):
        client = self.client()
        client.session.request.return_value = response(200, {"status": "ACTIVE"})
        with self.assertRaises(webhooks_journal.WebhooksJournalException):
            write_association_subscription(client, "0-5", ("0-1",))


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



@patch("tap_hubspot.webhooks_journal.WebhooksJournalClient.check_available")
class TestJournalStreamAssociatedTypes(JournalConfigTestCase):

    def test_journal_streams_carry_their_associated_types(self, _check):
        tap_hubspot.CONFIG["webhooks_journal_streams"] = "contacts,companies"
        streams, _ = journal_hydration.get_journal_streams({}, [stream("contacts"), stream("companies")],
                                                           journal_ctx(), {})
        self.assertEqual({s.tap_stream_id: s.associated_object_type_ids for s in streams},
                         {"contacts": ("0-3", "0-5"), "companies": ()})


if __name__ == "__main__":
    unittest.main()
