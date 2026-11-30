import unittest
import weakref
from unittest.mock import MagicMock, patch

import requests
import singer

from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import JournalStream, ObjectChanges
from tap_hubspot.tests.unittests.test_webhooks_journal import (
    PENDING, S3_URL, TYPE_STREAMS, FakeClient, JournalSyncTestCase, association_event, backfilled, entry,
    event, fake_stream, file_response, journal_state, off, response, steady_client, stored_association_ids,
    stored_ids)

MARGIN = webhooks_journal.SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS


def real_client():
    client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
    client.session = MagicMock()
    client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
    return client


@patch("singer.write_state")
class TestDeletingOnlyThisTapsSubscriptions(unittest.TestCase):

    def delete_deals(self, client, state=None):
        log = client.log
        state = state or journal_state(backfilled=["contacts", "deals"], subscriptions={"0-1": 101, "0-3": 103})
        state = webhooks_journal.delete_unused_subscriptions(
            state, client, [fake_stream(log, "contacts", "0-1")], TYPE_STREAMS)
        return state

    def test_subscription_already_gone_is_forgotten_without_a_delete(self, _write_state):
        log = []
        state = self.delete_deals(FakeClient(log, synced=["0-1"]))
        self.assertEqual(log, [("read_subscription", 103)])
        self.assertEqual(stored_ids(state), {"0-1": 101})
        self.assertEqual(backfilled(state), ["contacts"])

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
                state, client, [fake_stream(log, "contacts", "0-1")], TYPE_STREAMS)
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
        state = journal_state(portal_id=999, backfilled=["contacts"])
        streams = [fake_stream(log, "contacts", "0-1")]
        with patch.object(webhooks_journal, "time", MagicMock()), \
             self.assertLogs(webhooks_journal.LOGGER, level="WARNING") as logs:
            state = webhooks_journal.delete_unused_subscriptions(state, client, streams, TYPE_STREAMS)
            state = webhooks_journal.sync(state, client, streams)
        self.assertEqual(sum("portal 999" in line for line in logs.output), 1)
        self.assertNotIn("delete_subscription", [item[0] for item in log])
        self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.PORTAL_ID_KEY], 123)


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
        state = journal_state(backfilled=["contacts", "deals"], subscriptions={"0-3": 103})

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


class TestSetUpFailure(JournalSyncTestCase):

    @patch("singer.write_state")
    def test_stream_is_unmarked_and_the_state_written_before_it_is_polled_instead(self, write_state):
        log = []
        client = FakeClient(log, synced=["0-1"])
        client.failing_subscriptions = {"0-3"}
        write_state.side_effect = lambda state: log.append(("write_state", backfilled(state)))
        state = journal_state(backfilled=["contacts", "deals"], subscriptions={"0-1": 101})

        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1"),
                                                  fake_stream(log, "deals", "0-3")])

        poll = log.index(("poll", "deals"))
        self.assertEqual(log[poll - 1], ("write_state", ["contacts"]))


class TestUntimedEvents(unittest.TestCase):

    def test_untimed_restore_after_a_timed_delete_wins(self):
        events = [event("DELETE", 1, occurred_at="2026-11-01T10:00:00Z"), event("RESTORE", 1, occurred_at=None)]
        changes, latest, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))
        self.assertIsNone(changes["0-1"].occurred_at["1"])
        self.assertEqual(latest, {"0-1": singer.utils.strptime_to_utc("2026-11-01T10:00:00Z")})

    def test_untimed_event_wins_over_a_timed_one_listed_after_it(self):
        events = [event("RESTORE", 1, occurred_at=""), event("DELETE", 1, occurred_at="2026-11-01T10:00:00Z")]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))


class TestEventFieldTypes(unittest.TestCase):

    def test_object_type_ids_that_are_not_type_id_strings_are_unrecognized(self):
        bad = [["0-1"], {"id": "0-1"}, 1, None, "0-1x", "contacts", " 0-1", "0-"]
        events = [event("UPDATE", 1, object_type_id) for object_type_id in bad] + [event("UPDATE", 2)]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes, {"0-1": ObjectChanges(["2"], [])})
        self.assertEqual(counts["unrecognized"], len(bad))

    def test_association_type_ids_that_are_not_type_id_strings_are_unrecognized(self):
        good = association_event("ASSOCIATION_ADDED", 7, "0-5", 3, "0-1")
        bad = [dict(good, fromObjectTypeId=["0-5"]), dict(good, toObjectTypeId={"id": "0-1"}),
               dict(good, toObjectTypeId=None), dict(good, toObjectTypeId=1)]
        changes, _, counts = webhooks_journal.collapse_events(bad + [good], {"0-5"}, 123, {"0-5": {"0-1"}})
        self.assertEqual(changes, {"0-5": ObjectChanges(["7"], [])})
        self.assertEqual(counts["unrecognized"], len(bad))

    def test_portal_ids_that_are_not_ids_count_as_another_portal(self):
        events = [dict(event("UPDATE", 1), portalId=value) for value in ([123], {"id": 123}, 123.0, True)]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes, {})
        self.assertEqual(counts["other_portal"], len(events))

    def test_actions_that_are_not_strings_are_unrecognized(self):
        events = [dict(event("UPDATE", 1), action=value) for value in (["UPDATE"], {"UPDATE": 1}, None)]
        _, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(counts["unrecognized"], len(events))

    @patch("time.sleep")
    def test_journal_file_nested_too_deeply_to_parse_is_an_error(self, _sleep):
        client = real_client()
        depth = 200000
        client.session.get.return_value = file_response(
            b'{"journalEvents": ' + b"[" * depth + b"]" * depth + b"}")
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            client.download_entry(S3_URL)
        self.assertIn("not a JSON object", str(raised.exception))


@patch("singer.write_state")
class TestJournalProgress(JournalSyncTestCase):

    def full_page(self, last_offset):
        page = [entry(off("{}-{}".format(last_offset, i)), "u") for i in range(webhooks_journal.ENTRIES_PER_CHUNK - 1)]
        return page + [entry(off(last_offset), "u")]

    def sync(self, client):
        client.files = {"u": {"journalEvents": [event("UPDATE", 1)]}}
        state = journal_state(backfilled=["contacts"])
        log = client.log
        with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
            webhooks_journal.sync(state, client, [fake_stream(log, "contacts", "0-1")])
        return state, raised.exception

    def test_page_ending_at_the_requested_offset_stops_the_sync(self, _write_state):
        log = []
        state, error = self.sync(steady_client(log, pages=[[entry(off("o0"), "u")]]))
        self.assertIn("again", str(error))
        self.assertNotIn("emit", [item[0] for item in log])
        self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.OFFSET_KEY], off("o0"))

    def test_page_ending_at_an_offset_read_earlier_this_run_stops_the_sync(self, _write_state):
        log = []
        client = steady_client(log, pages=[self.full_page("a"), self.full_page("b"), [entry(off("a"), "u")]])
        state, error = self.sync(client)
        self.assertIn("again", str(error))
        self.assertEqual(len([item for item in log if item[0] == "entries_after"]), 3)
        self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.OFFSET_KEY], off("b"))

    def test_page_ending_at_an_offset_the_journal_does_not_issue_stops_the_sync(self, _write_state):
        for bad_offset in ("o1", None, ["o1"], {"offset": off("o1")}):
            with self.subTest(bad_offset=bad_offset):
                log = []
                state, error = self.sync(steady_client(log, pages=[[entry(bad_offset, "u")]]))
                self.assertIn("does not issue", str(error))
                self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.OFFSET_KEY], off("o0"))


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
        webhooks_journal.sync(journal_state(backfilled=["contacts"]), client, [fake_stream(log, "contacts", "0-1")])

        self.assertEqual(held, [0, 0, 0])
        emits = [item[2] for item in log if item[0] == "emit"]
        self.assertEqual(emits, [ObjectChanges(["2", "3"], ["1"])])


@patch("time.sleep")
class TestRedirects(unittest.TestCase):

    def test_token_request_does_not_follow_redirects(self, _sleep):
        client = real_client()
        client.session.post.return_value = response(302, text="Location: https://example.com/?client_secret=secret")
        with self.assertRaises(webhooks_journal.JournalUnavailableException) as raised:
            client.check_available()
        self.assertFalse(client.session.post.call_args.kwargs["allow_redirects"])
        self.assertIn("HTTP 302", str(raised.exception))
        self.assertNotIn("secret", str(raised.exception))

    def test_api_calls_do_not_follow_redirects_and_a_redirect_is_an_error(self, _sleep):
        client = real_client()
        client.session.request.return_value = response(301, text="cc-token")
        for call in (lambda: client.get_subscription(7), lambda: client.delete_subscription(7),
                     client.latest_offset, lambda: client.entries_after(off("o1")),
                     lambda: client.write_subscription({"objectTypeId": "0-1"}, "Writing")):
            with self.subTest(call=call):
                client.session.request.reset_mock()
                with self.assertRaises(webhooks_journal.WebhooksJournalException) as raised:
                    call()
                self.assertNotIsInstance(raised.exception, webhooks_journal.RetryableJournalException)
                self.assertIn("redirected (HTTP 301)", str(raised.exception))
                self.assertEqual(client.session.request.call_count, 1)
                self.assertFalse(client.session.request.call_args.kwargs["allow_redirects"])


@patch("singer.write_state")
class TestJournalStateValidation(JournalSyncTestCase):

    def test_journal_state_that_is_not_an_object_starts_over(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts"])
        state[webhooks_journal.STATE_KEY] = ["not", "an", "object"]
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, steady_client(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(state[webhooks_journal.STATE_KEY][webhooks_journal.PORTAL_ID_KEY], 123)
        self.assertIn(("latest",), log)
        self.assertIn(("poll", "contacts"), log)

    def test_stored_subscriptions_that_are_not_an_object_count_as_missing(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts"], subscriptions=None)
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = ["101"]
        with self.assertLogs(webhooks_journal.LOGGER, level="WARNING"):
            state = webhooks_journal.sync(state, FakeClient(log), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(log[0], ("subscribe", "0-1"))
        self.assertEqual(stored_ids(state), {"0-1": 1000})

    def test_stored_subscription_entry_that_is_not_an_object_counts_as_missing(self, _write_state):
        log = []
        state = journal_state(backfilled=["contacts"], subscriptions=None)
        state[webhooks_journal.STATE_KEY][webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = {"0-1": 101}
        state = webhooks_journal.sync(state, FakeClient(log, synced=["0-1"]), [fake_stream(log, "contacts", "0-1")])
        self.assertEqual(log[0], ("subscribe", "0-1"))
        self.assertNotIn("read_subscription", [item[0] for item in log])
        self.assertEqual(stored_ids(state), {"0-1": 101})


class TestSubscriptionKinds(unittest.TestCase):

    def stream(self, associated):
        return JournalStream("tickets", "0-5", None, None, (), associated)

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

    def test_only_object_subscriptions_clear_the_baseline_poll_when_deleted(self):
        self.assertTrue(webhooks_journal.OBJECT_SUBSCRIPTIONS.clears_baseline_on_delete)
        self.assertFalse(webhooks_journal.ASSOCIATION_SUBSCRIPTIONS.clears_baseline_on_delete)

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
