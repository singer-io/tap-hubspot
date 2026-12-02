"""The journal sync: subscriptions, baseline polls, reading changes, expiry and deletes."""

import copy
import datetime
import unittest
import weakref
from unittest.mock import MagicMock, patch

import requests
import singer

from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import JournalStream, ObjectChanges
from tap_hubspot.tests.unittests.journal_fakes import (
    FakeClient, PAGE_OFFSET_KEY, PENDING, VERIFIED_AT, association_event, baseline_polled_streams, entry, event,
    fake_stream, journal_bookmark, journal_state, off, real_client, steady_client, steady_id, stored, stored_ids,
    utc)


def stored_association_ids(state):
    return stored_ids(state, webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY)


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
        journal = dict(journal_bookmark(state))
        self.assertEqual(stored_ids(state), {"0-1": 1000, "0-3": 1001})
        del journal[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]
        self.assertEqual(journal, {"portal_id": 123, "offset": off("latest")})
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals"])

    def test_offset_is_written_only_after_the_chunk_is_emitted(self, write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1"), entry(off("o2"), "u2")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1, occurred_at="2026-11-01T10:00:00Z")]},
                        "u2": {"journalEvents": [event("UPDATE", 2, occurred_at="2026-11-01T10:05:00Z"),
                                                 event("DELETE", 3)]}}
        state = journal_state(baseline_polled=["contacts"])
        streams = [fake_stream(log, "contacts", "0-1")]

        state = webhooks_journal.sync(state, client, streams)

        emits = [item for item in log if item[0] == "emit"]
        self.assertEqual(emits, [("emit", "contacts", ObjectChanges(["1", "2"], ["3"]),
                                  utc(2026, 11, 1, 10, 5), off("o0"))])
        self.assertEqual(journal_bookmark(state)["offset"], off("o2"))
        self.assertNotIn(("poll", "contacts"), log)
        self.assertTrue(write_state.called)

    def test_offset_does_not_move_when_emitting_fails(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1)]}}
        state = journal_state(baseline_polled=["contacts"])

        def failing_emit(state, changes, ceiling):
            raise RuntimeError("boom")

        with self.assertRaises(RuntimeError):
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", failing_emit)])
        self.assertEqual(journal_bookmark(state)["offset"], off("o0"))

    def test_full_pages_keep_reading_from_the_newest_offset(self, _write_state):
        log = []
        full_page = [entry(off("o{}".format(i)), "u") for i in range(webhooks_journal.ENTRIES_PER_CHUNK)]
        client = steady_client(log, pages=[full_page, [entry(off("last"), "u")]])
        client.files = {"u": {"journalEvents": []}}
        state = journal_state(off("o-start"), ["contacts"])

        state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        reads = [item for item in log if item[0] == "entries_after"]
        self.assertEqual(reads, [("entries_after", off("o-start")), ("entries_after", off("o99"))])
        self.assertEqual(journal_bookmark(state)["offset"], off("last"))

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
        self.assertEqual(journal_bookmark(state)["offset"], off("new"))
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals"])

    def test_empty_journal_when_pinned_reads_from_earliest(self, _write_state):
        log = []
        client = steady_client(log, latest=None)
        state = webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[-1], ("entries_after", None))
        self.assertIsNone(journal_bookmark(state)["offset"])

    def test_failed_subscription_polls_the_stream_and_clears_its_baseline_poll(self, _write_state):
        log = []
        # The deals subscription is gone from the server and can't be written again.
        client = FakeClient(log, synced=["0-1"])
        client.failing_subscriptions = {"0-3"}
        state = journal_state(baseline_polled=["contacts", "deals"])

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertIn(("poll", "deals"), log)
        self.assertNotIn(("poll", "contacts"), log)
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

    def test_stream_that_left_journal_mode_must_be_polled_again_before_rejoining(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts", "tickets"])
        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

    def test_unreadable_stream_is_skipped_and_polled_from_its_bookmark_next_run(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        state = journal_state(baseline_polled=["contacts", "deals"])

        def forbidden(state, changes, ceiling):
            raise webhooks_journal.StreamUnavailableException("HTTP 403")

        with self.assertLogs(webhooks_journal.LOGGER, level="ERROR"):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1", forbidden),
                                                          fake_stream(log, "deals", "0-3")])

        self.assertEqual(baseline_polled_streams(state), ["deals"])
        self.assertEqual(journal_bookmark(state)["offset"], off("o1"))
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])

    def test_state_for_another_portal_starts_over(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts"], portal_id=999)
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertIn(("latest",), log)
        self.assertIn(("poll", "contacts"), log)
        self.assertEqual(journal_bookmark(state)["portal_id"], 123)

    def test_reset_table_polls_that_stream_from_the_start_again(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts", "deals"])
        # Resetting a table removes the stream's bookmarks and nothing else.
        del state["bookmarks"]["contacts"]

        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1"),
                                                                  fake_stream(log, "deals", "0-3")])

        self.assertEqual([item for item in log if item[0] == "poll"], [("poll", "contacts")])
        self.assertNotIn(("latest",), log)
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals"])

    def test_stream_unreadable_during_its_baseline_poll_is_not_marked_or_read_from_the_journal(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2, "0-3")]}}
        forbidden = webhooks_journal.StreamUnavailableException("HTTP 403")

        with self.assertLogs(webhooks_journal.LOGGER, level="ERROR"):
            state = webhooks_journal.sync(journal_state(baseline_polled=["deals"]), client,
                                          [fake_stream(log, "contacts", "0-1", poll_error=forbidden),
                                           fake_stream(log, "deals", "0-3")])

        self.assertEqual(baseline_polled_streams(state), ["deals"])
        self.assertEqual([item[1] for item in log if item[0] == "emit"], ["deals"])
        self.assertEqual(journal_bookmark(state)["offset"], off("o1"))

    def test_ceiling_is_the_newest_event_of_each_streams_own_object_type(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [
            event("UPDATE", 1, "0-1", occurred_at="2026-11-01T10:00:00Z"),
            event("UPDATE", 2, "0-3", occurred_at="2026-11-01T12:00:00Z")]}}

        webhooks_journal.sync(journal_state(baseline_polled=["contacts", "deals"]), client,
                              [fake_stream(log, "contacts", "0-1"), fake_stream(log, "deals", "0-3")])

        ceilings = {item[1]: item[3] for item in log if item[0] == "emit"}
        self.assertEqual(ceilings, {"contacts": utc(2026, 11, 1, 10), "deals": utc(2026, 11, 1, 12)})


def iso(moment):
    return singer.utils.strftime(moment)


@patch("singer.write_state")
class TestRunSummary(JournalSyncTestCase):

    def test_logs_how_each_journal_stream_was_handled(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.failing_subscriptions = {"0-2"}
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("DELETE", 2), event("UPDATE", 4, "0-3"),
                                                 event("UPDATE", 9, "0-5")]}}
        state = journal_state(baseline_polled=["contacts", "tickets"])

        def unavailable(state, changes, ceiling):
            raise webhooks_journal.StreamUnavailableException("HTTP 403")

        streams = [fake_stream(log, "contacts", "0-1"), fake_stream(log, "companies", "0-2"),
                   fake_stream(log, "deals", "0-3"), fake_stream(log, "tickets", "0-5", unavailable)]
        with self.assertLogs(webhooks_journal.LOGGER, level="INFO") as logs:
            webhooks_journal.sync(state, client, streams)

        summaries = [line for line in logs.output if "run summary" in line]
        self.assertEqual(summaries, [
            "INFO:root:Webhooks Journal: run summary: "
            "contacts: 1 changed and 1 deleted ids read from the journal; "
            "companies: polled instead (subscription not ready); "
            "deals: baseline-polled, then 1 changed and 0 deleted ids read from the journal; "
            "tickets: skipped (stream unavailable)"])


@patch("singer.write_state")
class TestEmptyJournal(JournalSyncTestCase):

    def test_pinning_an_empty_journal_records_when_it_was_seen_empty(self, _write_state):
        before = singer.utils.now()
        state = webhooks_journal.sync({}, FakeClient([], latest=None), [fake_stream([], "contacts", "0-1")])
        confirmed = singer.utils.strptime_to_utc(
            journal_bookmark(state)[webhooks_journal.CONFIRMED_EMPTY_KEY])
        self.assertGreaterEqual(confirmed, before.replace(microsecond=0))

    def test_still_empty_journal_refreshes_when_it_was_seen_empty(self, _write_state):
        log = []
        seen = singer.utils.now() - datetime.timedelta(days=1)
        state = journal_state(None, ["contacts"], confirmed_empty_at=iso(seen))

        state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[-1], ("entries_after", None))
        self.assertNotIn(("poll", "contacts"), log)
        confirmed = journal_bookmark(state)[webhooks_journal.CONFIRMED_EMPTY_KEY]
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
        self.assertEqual(journal_bookmark(state)["offset"], off("new"))
        self.assertNotIn(webhooks_journal.CONFIRMED_EMPTY_KEY, journal_bookmark(state))
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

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

        self.assertEqual(journal_bookmark(state)["offset"], off("o1"))
        self.assertNotIn(webhooks_journal.CONFIRMED_EMPTY_KEY, journal_bookmark(state))


class Killed(Exception):
    """The run stopping part way, as when its process is killed."""


class TestInterruptedBaselinePoll(JournalSyncTestCase):
    """Each run starts from the state the previous one last wrote."""

    def run_sync(self, state, client, kill=False):
        """
        One run of a deals stream whose poll writes a page offset, then is killed
        or finishes. Returns ([(the deals bookmark each poll started from, the
        one last written before it)], the state last written).
        """
        polled = []
        written = [copy.deepcopy(state)]

        def poll(state):
            polled.append((copy.deepcopy(state["bookmarks"].get("deals")),
                           copy.deepcopy(written[-1].get("bookmarks", {}).get("deals"))))
            singer.write_bookmark(state, "deals", PAGE_OFFSET_KEY, {"offset": 5})
            singer.write_state(state)
            if kill:
                raise Killed()
            del state["bookmarks"]["deals"][PAGE_OFFSET_KEY]
            return state

        stream = fake_stream([], "deals", "0-3", poll=poll)
        with patch("singer.write_state", side_effect=lambda state: written.append(copy.deepcopy(state))), \
             self.assertLogs(webhooks_journal.LOGGER, level="INFO"):
            try:
                webhooks_journal.sync(copy.deepcopy(state), client, [stream])
            except Killed:
                pass
        return polled, written[-1]

    def test_first_baseline_poll_after_the_pin_starts_over_and_says_so_before_polling(self):
        # Left by a polling sync killed before journal mode was turned on.
        state = with_bookmark({}, "deals", offset={"offset": 3})

        polled, state = self.run_sync(state, FakeClient([]), kill=True)

        started = {webhooks_journal.BASELINE_POLL_STARTED_KEY: True}
        self.assertEqual(polled, [(started, started)])
        self.assertEqual(journal_bookmark(state)["offset"], off("latest"))

    def test_baseline_poll_killed_part_way_resumes_on_the_next_run(self):
        client = FakeClient([])
        _, state = self.run_sync(with_bookmark({}, "deals", offset={"offset": 3}), client, kill=True)

        polled, state = self.run_sync(state, client)

        self.assertEqual(polled[0][0], {webhooks_journal.BASELINE_POLL_STARTED_KEY: True,
                                        PAGE_OFFSET_KEY: {"offset": 5}})
        self.assertEqual(state["bookmarks"]["deals"], {webhooks_journal.BASELINE_POLLED_KEY: True})

    def test_repinning_starts_the_baseline_poll_over(self):
        expired = webhooks_journal.JournalOffsetNotFoundException("gone")
        for case, state in (
                ("offset aged out", journal_state(baseline_polled=["deals"])),
                ("journal state for another portal", journal_state(portal_id=999))):
            with self.subTest(case):
                with_bookmark(state, "deals", offset={"offset": 5},
                              **{webhooks_journal.BASELINE_POLL_STARTED_KEY: True})

                polled, state = self.run_sync(state, steady_client([], pages=[expired]), kill=True)

                started = {webhooks_journal.BASELINE_POLL_STARTED_KEY: True}
                self.assertEqual(polled, [(started, started)])
                self.assertEqual(journal_bookmark(state)["offset"], off("latest"))

    def test_poll_instead_of_the_journal_resumes_and_the_next_baseline_poll_starts_over(self):
        client = steady_client([])
        client.failing_subscriptions = {"0-3"}
        del client.subscriptions[steady_id("0-3")]
        state = with_bookmark(journal_state(), "deals", offset={"offset": 3},
                              **{webhooks_journal.BASELINE_POLL_STARTED_KEY: True})

        polled, state = self.run_sync(state, client, kill=True)
        self.assertEqual(polled[0][0], {PAGE_OFFSET_KEY: {"offset": 3}})
        self.assertEqual(polled[0][1], {PAGE_OFFSET_KEY: {"offset": 3}})

        polled, _ = self.run_sync(state, steady_client([]))
        self.assertEqual(polled[0][0], {webhooks_journal.BASELINE_POLL_STARTED_KEY: True})


def synced_state(subscriptions, baseline_polled_ids):
    return journal_state(baseline_polled=baseline_polled_ids, subscriptions=dict(subscriptions))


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
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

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
        self.assertEqual(baseline_polled_streams(state), ["contacts"])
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
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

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
        write_state.side_effect = lambda state: written.append(baseline_polled_streams(state))

        state = webhooks_journal.sync(synced_state({"0-1": 101}, ["contacts"]), client,
                                      [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 101), ("subscribe", "0-1"),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(written[0], [])
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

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
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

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
        self.assertEqual(baseline_polled_streams(state), ["deals"])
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
        self.assertEqual(baseline_polled_streams(state), [])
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
        self.assertEqual(baseline_polled_streams(state), [])

    def test_state_without_stored_subscriptions_writes_and_polls_each_once_then_only_reads(self, write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-1")
        state = journal_state(baseline_polled=["contacts"], subscriptions=None)
        streams = [fake_stream(log, "contacts", "0-1")]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("subscribe", "0-1"),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "contacts"), ("entries_after", off("o0"))])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(baseline_polled_streams(state), ["contacts"])
        self.assertEqual(stored_ids(write_state.call_args.args[0]),
                         {"0-1": 101})

        del log[:]
        webhooks_journal.sync(state, client, streams)
        self.assertEqual(log, [("read_subscription", 101), ("entries_after", off("o0"))])

    def test_stream_is_unmarked_and_the_state_written_before_it_is_polled_instead(self, write_state):
        log = []
        client = FakeClient(log, synced=["0-1"])
        client.failing_subscriptions = {"0-3"}
        write_state.side_effect = lambda state: log.append(("write_state", baseline_polled_streams(state)))
        state = journal_state(baseline_polled=["contacts", "deals"], subscriptions={"0-1": 101})

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                  fake_stream(log, "deals", "0-3")])

        poll = log.index(("poll", "deals"))
        self.assertEqual(log[poll - 1], ("write_state", ["contacts"]))


@patch("singer.write_state")
class TestDeleteUnusedSubscriptions(unittest.TestCase):

    def test_subscriptions_of_types_not_read_from_the_journal_are_deleted(self, write_state):
        log = []
        client = steady_client(log)
        state = journal_state(baseline_polled=["contacts", "deals", "tickets"])

        state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])

        self.assertEqual(log, [("read_subscription", 103), ("delete_subscription", 103),
                               ("read_subscription", 105), ("delete_subscription", 105)])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals", "tickets"])
        self.assertEqual(set(client.subscriptions), {101})
        write_state.assert_called_once()

    def test_without_journal_streams_every_stored_subscription_is_deleted(self, _write_state):
        log = []
        state = webhooks_journal.delete_unused_subscriptions(
            journal_state(baseline_polled=["contacts"]), steady_client(log), [])
        self.assertEqual([item[1] for item in log if item[0] == "delete_subscription"], [101, 103, 105])
        self.assertEqual(stored_ids(state), {})
        self.assertEqual(baseline_polled_streams(state), ["contacts"])

    def test_failed_delete_keeps_the_id_to_try_again_next_run_without_failing(self, _write_state):
        log = []
        client = steady_client(log)
        client.failing_deletes = {103}
        state = journal_state(baseline_polled=["contacts", "deals"])

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])

        self.assertIn("subscription 103", "\n".join(logs.output))
        self.assertEqual(stored_ids(state), {"0-1": 101, "0-3": 103})
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals"])

        del log[:]
        client.failing_deletes = set()
        state = webhooks_journal.delete_unused_subscriptions(state, client, [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [("read_subscription", 103), ("delete_subscription", 103)])
        self.assertEqual(stored_ids(state), {"0-1": 101})

    def test_stored_id_the_server_would_not_issue_is_dropped_without_a_request(self, _write_state):
        log = []
        state = journal_state(subscriptions=None)
        journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-3": {"id": "1/../2"}}
        state = webhooks_journal.delete_unused_subscriptions(state, steady_client(log), [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [])
        self.assertEqual(stored_ids(state), {})

    def test_subscriptions_stored_for_another_portal_are_forgotten_and_never_deleted(self, write_state):
        log = []
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(
                journal_state(portal_id=999, baseline_polled=["contacts"]), steady_client(log),
                [fake_stream([], "contacts", "0-1")])
        self.assertEqual(log, [])
        self.assertIn("portal 999", "\n".join(logs.output))
        self.assertNotIn(webhooks_journal.BOOKMARK_KEY, state["bookmarks"])
        self.assertEqual(baseline_polled_streams(state), [])
        write_state.assert_called_once()

    def test_stream_that_rejoins_after_its_subscription_was_deleted_gets_a_baseline_poll(self, _write_state):
        log = []
        client = steady_client(log)
        state = journal_state(baseline_polled=["contacts", "deals"])
        state = webhooks_journal.delete_unused_subscriptions(state, client, [])

        del log[:]
        with patch.object(webhooks_journal, "time", FakeTime()):
            state = webhooks_journal.sync(state, client, [fake_stream(log, "deals", "0-3")])

        self.assertEqual(log[:2], [("subscribe", "0-3"), ("poll", "deals")])
        self.assertEqual(baseline_polled_streams(state), ["deals"])

    def test_state_without_subscriptions_is_left_alone(self, write_state):
        log = []
        for state in ({}, journal_state(subscriptions=None)):
            webhooks_journal.delete_unused_subscriptions(state, steady_client(log), [])
        self.assertEqual(log, [])
        write_state.assert_not_called()

    def delete_deals(self, client, state=None):
        log = client.log
        state = state or journal_state(baseline_polled=["contacts", "deals"], subscriptions={"0-1": 101, "0-3": 103})
        state = webhooks_journal.delete_unused_subscriptions(
            state, client, [fake_stream(log, "contacts", "0-1")])
        return state

    def test_subscription_already_gone_is_forgotten_without_a_delete(self, _write_state):
        log = []
        state = self.delete_deals(FakeClient(log, synced=["0-1"]))
        self.assertEqual(log, [("read_subscription", 103)])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(baseline_polled_streams(state), ["contacts", "deals"])

    def test_subscription_deleted_on_the_server_is_forgotten_without_a_delete(self, _write_state):
        log = []
        client = FakeClient(log, synced=["0-1"])
        client.subscription("0-3", deletedAt="2026-11-19T10:00:00Z")
        state = self.delete_deals(client)
        self.assertEqual(log, [("read_subscription", 103)])
        self.assertEqual(stored_ids(state), {"0-1": 101})

    def test_subscription_that_is_no_longer_this_portals_for_the_type_is_forgotten_without_a_delete(
            self, _write_state):
        for fields in ({"portalId": 999}, {"portalId": None}, {"subscriptionType": "ASSOCIATION"},
                       {"objectTypeId": "0-1"}):
            with self.subTest(fields=fields):
                log = []
                client = FakeClient(log, synced=["0-1"])
                client.subscription("0-3", **fields)
                with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
                    state = self.delete_deals(client)
                self.assertEqual(log, [("read_subscription", 103)])
                self.assertIn(103, client.subscriptions)
                self.assertIn("without deleting it", "\n".join(logs.output))
                self.assertEqual(stored_ids(state), {"0-1": 101})

    def test_association_subscription_stored_for_an_object_one_is_not_deleted(self, _write_state):
        log = []
        client = FakeClient(log, synced=["0-1"])
        # The id stored as the association subscription is the server's OBJECT subscription.
        client.subscription("0-5", subscription_id=205)
        state = journal_state(subscriptions={"0-1": 101}, association_subscriptions={"0-5": 205})
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.delete_unused_subscriptions(
                state, client, [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(log, [("read_subscription", 205)])
        self.assertIn(205, client.subscriptions)
        self.assertEqual(stored_association_ids(state), {})

    def test_failed_read_keeps_the_subscription_to_try_again_next_run(self, _write_state):
        log = []
        client = steady_client(log)

        def failing_read(subscription_id):
            log.append(("read_subscription", subscription_id))
            raise webhooks_journal.WebhooksJournalException("HTTP 500")

        client.get_subscription = failing_read
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = self.delete_deals(client)
        self.assertEqual(log, [("read_subscription", 103)])
        self.assertIn("trying again next run", "\n".join(logs.output))
        self.assertEqual(stored_ids(state), {"0-1": 101, "0-3": 103})

    def test_another_portals_state_is_warned_about_once_across_delete_and_sync(self, _write_state):
        log = []
        client = FakeClient(log)
        state = journal_state(portal_id=999, baseline_polled=["contacts"])
        streams = [fake_stream(log, "contacts", "0-1")]
        with patch.object(webhooks_journal, "time", MagicMock()), \
             self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(state, client, streams)
            state = webhooks_journal.sync(state, client, streams)
        self.assertEqual(sum("portal 999" in line for line in logs.output), 1)
        self.assertNotIn("delete_subscription", [item[0] for item in log])
        self.assertEqual(journal_bookmark(state)[webhooks_journal.PORTAL_ID_KEY], 123)

    def client_and_state(self, log):
        client = FakeClient(log, synced=("0-1", "0-5"))
        client.association_subscription("0-1", ("0-5",))
        client.association_subscription("0-5", TICKET_ASSOCIATED)
        state = journal_state(baseline_polled=["contacts", "tickets"], subscriptions={"0-1": 101, "0-5": 105},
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
        self.assertEqual(baseline_polled_streams(state), ["contacts", "tickets"])

    def test_deselected_associations_delete_only_the_association_subscription(self, _write_state):
        log = []
        client, state = self.client_and_state(log)
        streams = [fake_stream(log, "contacts", "0-1"), ticket_stream(log)]

        state = webhooks_journal.delete_unused_subscriptions(state, client, streams)

        self.assertEqual(log, [("read_subscription", 201), ("delete_subscription", 201)])
        self.assertEqual(stored_ids(state), {"0-1": 101, "0-5": 105})
        self.assertEqual(stored_association_ids(state), {"0-5": 205})
        self.assertEqual(baseline_polled_streams(state), ["contacts", "tickets"])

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

    def test_drifted_subscription_polls_from_before_it_was_last_verified(self, _write_state):
        state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                              updatedAt="2026-11-10T00:00:00.000000Z")
        polled = self.sync_contacts(self.drifted_client(), state)
        # Last verified at 09:00, less the clock skew margin.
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

    def test_without_a_time_it_was_last_verified_every_bookmark_key_is_removed(self, _write_state):
        state = with_bookmark(journal_state(baseline_polled=["companies"], subscriptions=None), "companies",
                              property_hs_lastmodifieddate="2026-11-10T00:00:00.000000Z",
                              hs_lastmodifieddate="2026-11-09T00:00:00.000000Z",
                              current_sync_start="2026-11-10T00:00:00.000000Z")
        journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-2": {"id": 102}}
        client = FakeClient([])
        client.subscription("0-2", properties=["name"])
        polled = []

        webhooks_journal.sync(state, client, [fake_stream(
            [], "companies", "0-2", bookmark_keys=("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
            polled_bookmarks=polled)])

        self.assertEqual(polled[0], {"current_sync_start": "2026-11-10T00:00:00.000000Z",
                                     webhooks_journal.BASELINE_POLL_STARTED_KEY: True})

    def test_only_the_older_bookmark_key_is_rewound_when_it_is_the_one_stored(self, _write_state):
        state = with_bookmark(journal_state(baseline_polled=["deals"], subscriptions={"0-3": 103}), "deals",
                              hs_lastmodifieddate="2026-11-10T00:00:00.000000Z")
        client = FakeClient([])
        client.subscription("0-3", objectIds=[1])
        polled = []

        webhooks_journal.sync(state, client, [fake_stream(
            [], "deals", "0-3", bookmark_keys=("property_hs_lastmodifieddate", "hs_lastmodifieddate"),
            polled_bookmarks=polled)])

        self.assertEqual(polled[0], {"hs_lastmodifieddate": "2026-11-01T08:55:00.000000Z",
                                     webhooks_journal.BASELINE_POLL_STARTED_KEY: True})

    def test_subscription_verified_and_active_records_when(self, _write_state):
        client = FakeClient([])
        client.subscription("0-1")
        state = with_bookmark(synced_state({"0-1": 101}, ["contacts"]), "contacts",
                              updatedAt="2026-11-10T00:00:00.000000Z")
        before = singer.utils.now().replace(microsecond=0)

        polled = self.sync_contacts(client, state)

        self.assertEqual(polled, [])
        self.assertEqual(state["bookmarks"]["contacts"]["updatedAt"], "2026-11-10T00:00:00.000000Z")
        verified_at = journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"]
        self.assertGreaterEqual(singer.utils.strptime_to_utc(verified_at), before)

    def test_pending_subscription_does_not_count_as_verified(self, _write_state):
        client = FakeClient([])
        client.subscription("0-1", status=PENDING)
        client.reads_until_active = {101: 1}
        state = synced_state({"0-1": 101}, ["contacts"])
        self.sync_contacts(client, state)
        self.assertEqual(journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"], VERIFIED_AT)

    def test_written_subscription_records_when_it_was_written(self, _write_state):
        state = {}
        before = singer.utils.now().replace(microsecond=0)
        self.sync_contacts(FakeClient([]), state)
        verified_at = journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY]["0-1"]["verified_at"]
        self.assertGreaterEqual(singer.utils.strptime_to_utc(verified_at), before)


@patch("singer.write_state")
class TestJournalValuesFromState(JournalSyncTestCase):

    def test_chunk_with_an_event_for_another_portal_fails_before_emitting_or_moving_the_offset(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), dict(event("UPDATE", 2), portalId=999)]}}
        state = journal_state(baseline_polled=["contacts"])

        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])

        self.assertIn("portal other than 123", str(raised.exception))
        self.assertNotIn("emit", [item[0] for item in log])
        self.assertEqual(journal_bookmark(state)["offset"], off("o0"))

    def test_stored_subscription_id_the_server_would_not_issue_is_written_again(self, _write_state):
        for bad_id in ("1/../2", "sub-1", True, -1, None):
            with self.subTest(bad_id=bad_id):
                log = []
                state = journal_state(baseline_polled=["contacts"], subscriptions=None)
                journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-1": {"id": bad_id}}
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
                self.assertEqual(journal_bookmark(state)["offset"], off("latest"))

    def test_journal_state_that_is_not_an_object_starts_over(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts"])
        state["bookmarks"][webhooks_journal.BOOKMARK_KEY] = ["not", "an", "object"]
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(journal_bookmark(state)[webhooks_journal.PORTAL_ID_KEY], 123)
        self.assertIn(("latest",), log)
        self.assertIn(("poll", "contacts"), log)

    def test_stored_subscriptions_that_are_not_an_object_count_as_missing(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts"], subscriptions=None)
        journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = ["101"]
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(log[0], ("subscribe", "0-1"))
        self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_stored_subscription_entry_that_is_not_an_object_counts_as_missing(self, _write_state):
        log = []
        state = journal_state(baseline_polled=["contacts"], subscriptions=None)
        journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-1": 101}
        state = webhooks_journal.sync(state, FakeClient(log, synced=["0-1"]), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(log[0], ("subscribe", "0-1"))
        self.assertNotIn("read_subscription", [item[0] for item in log])
        self.assertEqual(stored_ids(state), {"0-1": 101})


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
            webhooks_journal.sync(journal_state(baseline_polled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(self.emitted(log), [("contacts", ObjectChanges(["1"], [])),
                                             ("contacts", ObjectChanges(["2"], []))])

    def test_change_within_the_clock_skew_margin_of_the_read_is_read_again(self, _write_state):
        log, client = self.two_chunks(
            [event("UPDATE", 1, occurred_at="2026-11-01T11:00:00Z")],
            [event("UPDATE", 1, occurred_at="2026-11-01T11:56:00Z")])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(baseline_polled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(self.emitted(log), [("contacts", ObjectChanges(["1"], [])),
                                             ("contacts", ObjectChanges(["1"], []))])

    def test_change_without_a_time_is_read_again(self, _write_state):
        log, client = self.two_chunks([event("UPDATE", 1)], [dict(event("UPDATE", 1), occurredAt=None)])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(baseline_polled=["contacts"]), client,
                                  [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(len(self.emitted(log)), 2)

    def test_ticket_read_as_changed_is_still_read_as_deleted(self, _write_state):
        # Reading a changed ticket doesn't return it once deleted, so its delete is still read.
        log, client = self.two_chunks(
            [event("UPDATE", 7, "0-5", occurred_at="2026-11-01T10:00:00Z")],
            [event("DELETE", 7, "0-5", occurred_at="2026-11-01T11:00:00Z")])
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            webhooks_journal.sync(journal_state(baseline_polled=["tickets"]), client,
                                  [fake_stream(log, "tickets", "0-5")])
        self.assertEqual(self.emitted(log), [("tickets", ObjectChanges(["7"], [])),
                                             ("tickets", ObjectChanges([], ["7"]))])

    def test_reads_are_only_remembered_within_a_run(self, _write_state):
        events = [event("UPDATE", 1, occurred_at="2026-11-01T11:00:00Z")]
        state = journal_state(baseline_polled=["contacts"])
        log = []
        with patch.object(webhooks_journal.utils, "now", return_value=utc(2026, 11, 1, 12)):
            for page in (off("a"), off("b")):
                client = steady_client(log, pages=[[entry(page, "u1")]])
                client.files = {"u1": {"journalEvents": events}}
                state = webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(len(self.emitted(log)), 2)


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
        state = journal_state(baseline_polled=["tickets"], subscriptions={"0-5": 105},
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
        self.assertEqual(baseline_polled_streams(state), ["tickets"])

    def test_stream_without_associations_gets_no_association_subscription(self, _write_state):
        log = []
        state = webhooks_journal.sync({}, self.recording(log), [ticket_stream(log, associated=())])
        self.assertNotIn("subscribe_associations", [item[0] for item in log])
        self.assertNotIn(webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY, journal_bookmark(state))

    def test_steady_subscriptions_are_each_read_once_and_not_written(self, _write_state):
        log = []
        client, state = self.synced(log)

        state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertEqual(log, [("read_subscription", 105), ("read_subscription", 205),
                               ("entries_after", off("o0"))])
        self.assertEqual(baseline_polled_streams(state), ["tickets"])

    def test_association_subscription_missing_from_state_is_written_and_polls_the_stream_once(self, write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-5")
        state = journal_state(baseline_polled=["tickets"], subscriptions={"0-5": 105})
        streams = [ticket_stream(log)]

        state = webhooks_journal.sync(state, client, streams)

        self.assertEqual(log, [("read_subscription", 105),
                               ("subscribe_associations", "0-5", TICKET_ASSOCIATED),
                               ("sleep", webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS),
                               ("poll", "tickets"), ("entries_after", off("o0"))])
        self.assertEqual(stored_ids(state), {"0-5": 105})
        self.assertEqual(stored_association_ids(state), {"0-5": 1001})
        self.assertEqual(baseline_polled_streams(state), ["tickets"])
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
        self.assertEqual(baseline_polled_streams(state), ["tickets"])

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
        state = journal_state(baseline_polled=["tickets"], subscriptions={"0-5": 105})

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, client, [ticket_stream(log)])

        self.assertEqual(log, [("read_subscription", 105),
                               ("subscribe_associations", "0-5", TICKET_ASSOCIATED), ("poll", "tickets")])
        self.assertEqual(stored_ids(state), {"0-5": 105})
        self.assertEqual(baseline_polled_streams(state), [])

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
        self.assertEqual(baseline_polled_streams(state), [])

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
        journal_bookmark(state)[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY].update(stored({"0-1": 101}))

        state = webhooks_journal.sync(state, client, [ticket_stream(log), fake_stream(log, "contacts", "0-1")])

        emits = {item[1]: (item[2], item[3]) for item in log if item[0] == "emit"}
        self.assertEqual(emits, {"tickets": (ObjectChanges(["1", "2"], ["4"]), utc(2026, 11, 1, 10, 5)),
                                 "contacts": (ObjectChanges(["5"], []), utc(2026, 11, 1, 10, 3))})
        self.assertEqual(journal_bookmark(state)["offset"], off("o1"))


MARGIN = webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS


@patch("singer.write_state")
class TestActivationMargin(JournalSyncTestCase):

    def test_subscription_written_as_active_waits_the_margin_before_pinning(self, _write_state):
        log = []
        client = self.recording(log)

        webhooks_journal.sync({}, client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(log[:4], [("subscribe", "0-1"), ("sleep", MARGIN), ("latest",), ("poll", "contacts")])

    def test_margin_is_waited_once_after_the_pending_subscriptions(self, _write_state):
        log = []
        client = self.recording(log)
        client.subscription("0-3", status=PENDING)
        client.reads_until_active = {103: 1}
        state = journal_state(baseline_polled=["contacts", "deals"], subscriptions={"0-3": 103})

        webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                              fake_stream(log, "deals", "0-3")])

        self.assertEqual(self.time.sleeps, [2, MARGIN])
        self.assertLess(log.index(("sleep", MARGIN)), log.index(("poll", "contacts")))

    def test_no_margin_for_a_written_subscription_whose_stream_is_polled_instead(self, _write_state):
        log = []
        client = self.recording(log)
        client.failing_association_subscriptions = {"0-5"}

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            webhooks_journal.sync({}, client, [fake_stream(log, "tickets", "0-5", associated=("0-1",))])

        self.assertEqual(self.time.sleeps, [])
        self.assertIn(("poll", "tickets"), log)


@patch("singer.write_state")
class TestJournalProgress(JournalSyncTestCase):

    def full_page(self, last_offset):
        page = [entry(off("{}-{}".format(last_offset, i)), "u") for i in range(webhooks_journal.ENTRIES_PER_CHUNK - 1)]
        return page + [entry(off(last_offset), "u")]

    def sync(self, client):
        client.files = {"u": {"journalEvents": [event("UPDATE", 1)]}}
        state = journal_state(baseline_polled=["contacts"])
        log = client.log
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])
        return state, raised.exception

    def test_page_ending_at_the_requested_offset_stops_the_sync(self, _write_state):
        log = []
        state, error = self.sync(steady_client(log, pages=[[entry(off("o0"), "u")]]))
        self.assertIn("again", str(error))
        self.assertNotIn("emit", [item[0] for item in log])
        self.assertEqual(journal_bookmark(state)[webhooks_journal.OFFSET_KEY], off("o0"))

    def test_page_ending_at_an_offset_read_earlier_this_run_stops_the_sync(self, _write_state):
        log = []
        client = steady_client(log, pages=[self.full_page("a"), self.full_page("b"), [entry(off("a"), "u")]])
        state, error = self.sync(client)
        self.assertIn("again", str(error))
        self.assertEqual(len([item for item in log if item[0] == "entries_after"]), 3)
        self.assertEqual(journal_bookmark(state)[webhooks_journal.OFFSET_KEY], off("b"))

    def test_page_ending_at_an_offset_the_journal_does_not_issue_stops_the_sync(self, _write_state):
        for bad_offset in ("o1", None, ["o1"], {"offset": off("o1")}):
            with self.subTest(bad_offset=bad_offset):
                log = []
                state, error = self.sync(steady_client(log, pages=[[entry(bad_offset, "u")]]))
                self.assertIn("does not issue", str(error))
                self.assertEqual(journal_bookmark(state)[webhooks_journal.OFFSET_KEY], off("o0"))


class JournalEvent(dict):
    """A dict that a weak reference can watch, to see when the tap lets go of it."""


@patch("singer.write_state")
class TestCompactingFiles(JournalSyncTestCase):

    def test_each_files_events_are_released_before_the_next_file_is_downloaded(self, _write_state):
        log = []
        client = steady_client(log, pages=[[entry(off("o1"), "u1"), entry(off("o2"), "u2"),
                                            entry(off("o3"), "u3")]])
        client.files = {"u1": {"journalEvents": [event("UPDATE", 1), event("UPDATE", 2)]},
                        "u2": {"journalEvents": [event("DELETE", 1, occurred_at="2026-11-01T10:00:01Z")]},
                        "u3": {"journalEvents": [event("UPDATE", 3)]}}
        held = []
        refs = []

        def download(url):
            held.append(sum(ref() is not None for ref in refs))
            events = [JournalEvent(item) for item in client.files[url]["journalEvents"]]
            refs.extend(weakref.ref(item) for item in events)
            return {"journalEvents": events}

        client.download_entry = download
        webhooks_journal.sync(journal_state(baseline_polled=["contacts"]), client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(held, [0, 0, 0])
        emits = [item[2] for item in log if item[0] == "emit"]
        self.assertEqual(emits, [ObjectChanges(["2", "3"], ["1"])])


class TestSubscriptionKinds(unittest.TestCase):

    def stream(self, associated):
        return JournalStream("tickets", "0-5", None, None, None, (), associated)

    def test_what_the_tap_writes_reads_back_as_not_drifted(self):
        for kind in webhooks_journal.SUBSCRIPTION_KINDS:
            for associated in (("0-1", "0-2"), None):
                with self.subTest(kind=kind.label, associated=associated):
                    stream = self.stream(associated)
                    server = dict(kind.body(stream, 123), id=1, status="ACTIVE", deletedAt=None, portalId="123")
                    self.assertFalse(kind.drifted(server, stream, 123))
                    self.assertTrue(kind.is_for(server, "0-5", 123))
                    self.assertFalse(kind.is_for(server, "0-1", 123))
                    self.assertFalse(kind.is_for(server, "0-5", 456))

    def test_malformed_settings_on_the_server_drift_without_raising(self):
        stream = self.stream(("0-1",))
        for kind in webhooks_journal.SUBSCRIPTION_KINDS:
            body = kind.body(stream, 123)
            for fields in ({"actions": [{"action": "CREATE"}]}, {"actions": "CREATE"}, {"portalId": [123]},
                           {"objectTypeId": ["0-5"]}):
                with self.subTest(kind=kind.label, fields=fields):
                    self.assertTrue(kind.drifted(dict(body, **fields), stream, 123))
        drifted = dict(webhooks_journal.ASSOCIATION_SUBSCRIPTIONS.body(stream, 123),
                       associatedObjectTypeIds=[{"id": "0-1"}])
        self.assertTrue(webhooks_journal.ASSOCIATION_SUBSCRIPTIONS.drifted(drifted, stream, 123))

    @patch("time.sleep")
    def test_failed_write_is_a_journal_error_whatever_the_kind(self, _sleep):
        client = real_client()
        client.session.request.side_effect = requests.exceptions.ConnectionError("down")
        for kind in webhooks_journal.SUBSCRIPTION_KINDS:
            with self.subTest(kind=kind.label):
                with self.assertRaises(webhooks_journal.RetryableJournalException):
                    kind.write(client, self.stream(("0-1",)))


if __name__ == "__main__":
    unittest.main()
