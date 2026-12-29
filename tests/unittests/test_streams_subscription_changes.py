"""subscription_changes: the date-based events API (`GET /events/event-occurrences/<version>`), one request chain per event type."""
import copy
import datetime
import unittest

from singer import utils

from tap_hubspot.client import STREAM_ACCESS_ENDPOINTS, Client, get_url
from tap_hubspot.exceptions import SourceUnavailableException
from tap_hubspot.schema import get_abs_path
from tap_hubspot.streams.subscription_changes import EVENT_TYPES, SubscriptionChanges, iso_milliseconds
from helpers import Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas, frozen_now, make_config, run_stream

STATUS, CONSENT = EVENT_TYPES
FRESH = "2024-06-01T12:00:00.000000Z"
START_DATE = "2024-01-01T00:00:00Z"


def entry(**kwargs):
    properties = utils.load_json(get_abs_path("schemas/subscription_changes.json"))["properties"]
    return catalog_entry("subscription_changes", properties, key_properties=("id",), replication_key="occurredAt", **kwargs)


def event(event_id, at="2024-05-31T10:00:00.000Z", event_type=STATUS, **properties):
    """One `ExternalUnifiedEvent` of the events API."""
    return {"eventType": event_type, "id": event_id, "objectId": "451", "objectType": "0-1", "occurredAt": at,
            "properties": {"hs_subscription": "2849", "hs_subscription_status": "SUBSCRIBED", **properties}}


def page(*events, after=None):
    body = {"results": list(events)}
    if after:
        body["paging"] = {"next": {"after": after}}
    return body


class SubscriptionCase(unittest.TestCase):

    # The lookback is disabled unless a test asks for it, so that the window is exactly the bookmark
    def config(self, start_date=START_DATE, lookback=0):
        return make_config(start_date=start_date, **({} if lookback is None else {"subscription_changes_lookback_hours": lookback}))

    def run_changes(self, *pages, state=None, start_date=START_DATE, now=None, lookback=0):
        script = Script(*pages)
        with frozen_now(*([now] if now else [])), fake_schemas(entry()), capture_singer() as output, fake_api(request=script):
            new_state = run_stream("subscription_changes", {} if state is None else state, entry(),
                                   config=self.config(start_date, lookback))
        return new_state, output, script

    def attempt(self, *pages, state=None, lookback=0):
        """Like `run_changes`, but returns what was written before an error too."""
        script = Script(*pages)
        error = None
        with frozen_now(), fake_schemas(entry()), capture_singer() as output, fake_api(request=script):
            try:
                run_stream("subscription_changes", copy.deepcopy(state or {}), entry(), config=self.config(START_DATE, lookback))
            except RuntimeError as exc:
                error = exc
        return output, script, error

    @staticmethod
    def last_state(output):
        return copy.deepcopy(output.states[-1]) if output.states else {}


class TestRequestAndOutput(SubscriptionCase):

    def test_one_get_chain_per_event_type_against_the_events_endpoint(self):
        _, _, script = self.run_changes(page(), page())
        self.assertEqual(script.urls, [get_url("subscription_changes")] * 2)
        self.assertTrue(script.urls[0].endswith("/events/event-occurrences/2026-09"))
        self.assertEqual([p["eventType"] for p in script.params], [STATUS, CONSENT])

    def test_the_window_runs_from_just_before_the_bookmark_to_the_sync_start(self):
        _, _, script = self.run_changes(page(), page())
        for params in script.params:
            self.assertEqual((params["occurredAfter"], params["occurredBefore"], params["limit"]),
                             ("2023-12-31T23:59:59.000Z", "2024-06-01T12:00:00.000Z", 100))
            self.assertNotIn("after", params)
            self.assertNotIn("properties", params)

    def test_events_are_emitted_as_the_api_returns_them(self):
        _, output, _ = self.run_changes(page(event("e1", hs_legal_basis="LEGITIMATE_INTEREST_PQL", custom_extra="x")), page())
        self.assertEqual(output.of("subscription_changes"), [{
            "id": "e1", "eventType": STATUS, "objectId": "451", "objectType": "0-1",
            "occurredAt": "2024-05-31T10:00:00.000000Z",
            "properties": {"hs_subscription": "2849", "hs_subscription_status": "SUBSCRIBED",
                           "hs_legal_basis": "LEGITIMATE_INTEREST_PQL", "custom_extra": "x"}}])

    def test_nothing_of_the_legacy_timeline_is_emitted(self):
        _, output, _ = self.run_changes(page(event("e1")), page())
        for legacy in ("timestamp", "portalId", "recipient", "changes", "hasMore"):
            self.assertNotIn(legacy, output.of("subscription_changes")[0])

    def test_both_event_types_are_read_and_written(self):
        _, output, _ = self.run_changes(page(event("e1")), page(event("e2", event_type=CONSENT, hs_business_unit_id="0")))
        self.assertEqual([(r["id"], r["eventType"]) for r in output.of("subscription_changes")], [("e1", STATUS), ("e2", CONSENT)])

    def test_primary_key_replication_key_and_alias(self):
        script = Script(page(), page())
        aliased = entry(alias="subs")
        with frozen_now(), fake_schemas(aliased), capture_singer() as output, fake_api(request=script):
            run_stream("subscription_changes", {}, aliased, config=self.config())
        self.assertEqual(output.schemas, [("subscription_changes", ["id"], ["occurredAt"], "subs")])
        self.assertEqual((SubscriptionChanges.key_properties, SubscriptionChanges.replication_keys, SubscriptionChanges.replication_method),
                         (["id"], ["occurredAt"], "INCREMENTAL"))

    def test_the_access_probe_checks_both_event_types(self):
        self.assertEqual(STREAM_ACCESS_ENDPOINTS["subscription_changes"],
                         {"endpoint": "subscription_changes", "params": [{"eventType": STATUS, "limit": 1},
                                                                         {"eventType": CONSENT, "limit": 1}]})

    def test_unexpected_responses_raise(self):
        for body in ({"unexpected": []}, {"results": {}}, {"results": None}):
            with self.subTest(body=body), self.assertRaises(RuntimeError) as ctx:
                self.run_changes(body)
            self.assertIn("Unexpected API response: results not in", str(ctx.exception))

    def test_an_api_error_stops_the_sync_without_a_bookmark(self):
        output, _, error = self.attempt(RuntimeError("Giving up on request after 5 tries"))
        self.assertIsNotNone(error)
        self.assertEqual([s for s in output.states if bookmark(s, "subscription_changes", "occurredAt")], [])

    def test_iso_milliseconds(self):
        self.assertEqual(iso_milliseconds(utils.strptime_to_utc("2024-06-01T12:00:00.123456Z")), "2024-06-01T12:00:00.123Z")


class TestPaginationAndState(SubscriptionCase):

    def test_every_page_is_read_with_its_cursor(self):
        _, output, script = self.run_changes(page(event("e1"), after="c1"), page(event("e2"), after="c2"), page(event("e3")), page())
        self.assertEqual([(p["eventType"], p.get("after")) for p in script.params],
                         [(STATUS, None), (STATUS, "c1"), (STATUS, "c2"), (CONSENT, None)])
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["e1", "e2", "e3"])

    def test_state_messages_follow_the_pages_and_the_event_types(self):
        state, output, _ = self.run_changes(page(event("e1"), after="c1"), page(event("e2")), page(event("e3", event_type=CONSENT)))
        saved = [s["bookmarks"]["subscription_changes"] for s in output.states]
        self.assertEqual(saved[0], {"current_sync_start": FRESH})
        self.assertEqual(saved[1]["offset"], {"event_type": STATUS, "after": "c1"})
        self.assertEqual(saved[2]["offset"], {"event_type": CONSENT})          # the first type is complete
        self.assertNotIn("offset", saved[3])
        self.assertEqual(state["bookmarks"]["subscription_changes"], {"occurredAt": "2024-05-31T10:00:00.000000Z"})
        self.assertEqual(output.states[-1], state)

    def test_the_cursor_is_stored_only_after_the_events_of_its_page_are_written(self):
        _, output, _ = self.run_changes(page(event("e1"), event("e2"), after="c1"), page(), page())
        records, states_seen, checked = 0, 0, False
        for kind in output.events:
            if kind == "record":
                records += 1
            elif kind == "state":
                offset = output.states[states_seen]["bookmarks"]["subscription_changes"].get("offset") or {}
                states_seen += 1
                if offset.get("after") == "c1":
                    self.assertEqual(records, 2)
                    checked = True
        self.assertTrue(checked)

    def test_events_before_the_bookmark_are_skipped_and_the_bookmark_is_an_event_time(self):
        state = {"bookmarks": {"subscription_changes": {"occurredAt": "2024-05-31T10:00:00.000000Z"}}}
        new_state, output, script = self.run_changes(
            page(event("old", "2024-05-31T09:59:59.500Z"), event("same", "2024-05-31T10:00:00.000Z"),
                 event("new", "2024-05-31T11:00:00.000Z")), page(), state=state)
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["same", "new"])
        self.assertEqual(script.params[0]["occurredAfter"], "2024-05-31T09:59:59.000Z")
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), "2024-05-31T11:00:00.000000Z")

    def test_the_bookmark_is_capped_by_the_sync_start(self):
        new_state, _, _ = self.run_changes(page(event("future", "2030-01-01T00:00:00.000Z")), page())
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), FRESH)

    def test_without_events_the_bookmark_stays_at_the_start(self):
        new_state, output, _ = self.run_changes(page(), page())
        self.assertEqual(output.count("subscription_changes"), 0)
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), "2024-01-01T00:00:00.000000Z")

    def test_the_legacy_bookmark_is_used_until_there_is_one_for_occurred_at(self):
        state = {"bookmarks": {"subscription_changes": {"startTimestamp": "2024-05-20T00:00:00.000000Z"}}}
        new_state, _, script = self.run_changes(page(), page(), state=state)
        self.assertEqual(script.params[0]["occurredAfter"], "2024-05-19T23:59:59.000Z")
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), "2024-05-20T00:00:00.000000Z")

    def test_an_event_without_a_time_is_written_and_does_not_move_the_bookmark(self):
        bare = event("e1")
        del bare["occurredAt"]
        new_state, output, _ = self.run_changes(page(bare, event("e2", "2024-05-31T11:00:00.000Z")), page())
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["e1", "e2"])
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), "2024-05-31T11:00:00.000000Z")


class TestCheckpointAndResume(SubscriptionCase):

    def test_a_failure_on_a_later_page_keeps_the_cursor_of_that_page(self):
        output, _, error = self.attempt(page(event("e1"), after="c1"), RuntimeError("boom"))
        self.assertIsNotNone(error)
        saved = self.last_state(output)["bookmarks"]["subscription_changes"]
        self.assertEqual(saved["offset"], {"event_type": STATUS, "after": "c1"})
        self.assertNotIn("occurredAt", saved)

    def test_resume_continues_at_the_stored_cursor_and_keeps_the_interrupted_window(self):
        interrupted, _, _ = self.attempt(page(event("e1"), after="c1"), RuntimeError("boom"))
        saved = self.last_state(interrupted)
        new_state, output, script = self.run_changes(page(event("e2")), page(event("e3", event_type=CONSENT)), state=saved,
                                                     now=utils.strptime_to_utc("2024-06-03T12:00:00Z"))
        self.assertEqual([(p["eventType"], p.get("after")) for p in script.params], [(STATUS, "c1"), (CONSENT, None)])
        self.assertEqual({p["occurredBefore"] for p in script.params}, {"2024-06-01T12:00:00.000Z"})     # not the new start
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["e2", "e3"])
        self.assertEqual(new_state["bookmarks"]["subscription_changes"], {"occurredAt": "2024-05-31T10:00:00.000000Z"})

    def test_no_event_is_skipped_across_an_interruption_in_the_second_event_type(self):
        interrupted, _, error = self.attempt(page(event("e1")), page(event("e2", event_type=CONSENT), after="c9"),
                                             RuntimeError("boom"))
        self.assertIsNotNone(error)
        saved = self.last_state(interrupted)
        self.assertEqual(saved["bookmarks"]["subscription_changes"]["offset"], {"event_type": CONSENT, "after": "c9"})
        _, resumed, script = self.run_changes(page(event("e3", event_type=CONSENT)), state=saved)
        self.assertEqual([(p["eventType"], p.get("after")) for p in script.params], [(CONSENT, "c9")])
        self.assertEqual(sorted({r["id"] for r in interrupted.of("subscription_changes") + resumed.of("subscription_changes")}),
                         ["e1", "e2", "e3"])

    def test_a_resume_between_the_two_event_types_skips_the_finished_one(self):
        interrupted, _, _ = self.attempt(page(event("e1")), RuntimeError("boom"))
        saved = self.last_state(interrupted)
        self.assertEqual(saved["bookmarks"]["subscription_changes"]["offset"], {"event_type": CONSENT})
        _, _, script = self.run_changes(page(), state=saved)
        self.assertEqual([p["eventType"] for p in script.params], [CONSENT])

    def test_a_failure_in_the_first_page_restarts_from_the_beginning(self):
        interrupted, _, _ = self.attempt(RuntimeError("boom"))
        saved = self.last_state(interrupted)
        self.assertNotIn("offset", saved["bookmarks"]["subscription_changes"])
        _, _, script = self.run_changes(page(), page(), state=saved)
        self.assertEqual([(p["eventType"], p.get("after")) for p in script.params], [(STATUS, None), (CONSENT, None)])

    def test_an_unknown_event_type_in_the_stored_offset_is_ignored(self):
        state = {"bookmarks": {"subscription_changes": {"offset": {"event_type": "something_else", "after": "x"}}}}
        _, _, script = self.run_changes(page(), page(), state=state)
        self.assertEqual([(p["eventType"], p.get("after")) for p in script.params], [(STATUS, None), (CONSENT, None)])


class TestLookbackAndLateEvents(SubscriptionCase):
    """HubSpot documents no maximum delay before an event can be retrieved: the last hours before the bookmark are read again."""

    BOOKMARK = {"bookmarks": {"subscription_changes": {"occurredAt": "2024-05-31T10:00:00.000000Z"}}}

    def test_the_default_is_24_hours_before_the_bookmark(self):
        new_state, output, script = self.run_changes(
            page(event("late", "2024-05-30T12:00:00.000Z"), event("too-old", "2024-05-30T09:00:00.000Z"),
                 event("current", "2024-05-31T10:00:00.000Z")), page(), state=copy.deepcopy(self.BOOKMARK), lookback=None)
        self.assertEqual(script.params[0]["occurredAfter"], "2024-05-30T09:59:59.000Z")
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["late", "current"])
        # the bookmark never goes back to the start of the lookback
        self.assertEqual(bookmark(new_state, "subscription_changes", "occurredAt"), "2024-05-31T10:00:00.000000Z")

    def test_an_event_that_arrives_late_is_found_by_the_next_sync(self):
        first, _, _ = self.run_changes(page(event("e1", "2024-05-31T10:00:00.000Z")), page(), lookback=None)
        late = event("late", "2024-05-31T08:00:00.000Z")        # occurred before the bookmark, became available afterwards
        _, output, _ = self.run_changes(page(event("e1", "2024-05-31T10:00:00.000Z"), late), page(), state=first, lookback=None)
        self.assertIn("late", [r["id"] for r in output.of("subscription_changes")])

    def test_without_a_lookback_the_window_starts_at_the_bookmark(self):
        _, output, script = self.run_changes(page(event("late", "2024-05-31T08:00:00.000Z")), page(), state=copy.deepcopy(self.BOOKMARK), lookback=0)
        self.assertEqual(script.params[0]["occurredAfter"], "2024-05-31T09:59:59.000Z")
        self.assertEqual(output.count("subscription_changes"), 0)

    def test_the_lookback_is_configurable(self):
        for configured, hours in (("6", 6), (6, 6), (0.5, 0.5), ("0", 0)):
            with self.subTest(configured=configured):
                _, _, script = self.run_changes(page(), page(), state=copy.deepcopy(self.BOOKMARK), lookback=configured)
                expected = utils.strptime_to_utc("2024-05-31T10:00:00Z") - datetime.timedelta(hours=hours, seconds=1)
                self.assertEqual(script.params[0]["occurredAfter"], iso_milliseconds(expected))

    def test_an_invalid_lookback_is_rejected(self):
        for configured in ("abc", -1, "-3", True):
            with self.subTest(configured=configured), self.assertRaises(ValueError):
                self.run_changes(page(), page(), lookback=configured)

    def test_events_read_again_keep_their_id_so_the_target_can_deduplicate_them(self):
        shared = event("e1", "2024-05-31T10:00:00.000Z")
        first, out1, _ = self.run_changes(page(shared), page(), lookback=None)
        _, out2, _ = self.run_changes(page(shared), page(), state=first, lookback=None)
        self.assertEqual([r["id"] for r in out1.of("subscription_changes")], ["e1"])
        self.assertEqual(out2.of("subscription_changes"), out1.of("subscription_changes"))

    def test_an_event_returned_twice_in_one_sync_is_written_once(self):
        """Pages can overlap when events arrive while the sync is paging."""
        _, output, _ = self.run_changes(page(event("e1"), event("e2"), after="c1"), page(event("e2"), event("e3")), page(), lookback=None)
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["e1", "e2", "e3"])

    def test_a_resumed_sync_reads_the_same_window(self):
        interrupted, first_script, _ = self.attempt(page(event("e1"), after="c1"), RuntimeError("boom"), state=copy.deepcopy(self.BOOKMARK), lookback=None)
        _, _, script = self.run_changes(page(event("e2")), page(), state=self.last_state(interrupted), lookback=None)
        self.assertEqual(script.params[0]["occurredAfter"], first_script.params[0]["occurredAfter"])
        self.assertEqual(script.params[0]["occurredBefore"], first_script.params[0]["occurredBefore"])
        self.assertEqual(script.params[0]["after"], "c1")


class TestAccessLoss(SubscriptionCase):
    """A permission that is lost (HubSpot 403) must not look like an empty stream or silently drop one event type."""

    def forbidden(self):
        return SourceUnavailableException(b'{"message": "Insufficient scopes, requires one of: [event-detail-read]"}')

    def test_a_forbidden_first_event_type_fails_the_sync_without_a_bookmark(self):
        output, _, error = self.attempt(self.forbidden())
        self.assertIsInstance(error, RuntimeError)
        self.assertIn(STATUS, str(error))
        self.assertIn("business-intelligence", str(error))
        self.assertEqual([s for s in output.states if bookmark(s, "subscription_changes", "occurredAt")], [])

    def test_a_forbidden_second_event_type_fails_the_sync_and_keeps_the_progress(self):
        output, _, error = self.attempt(page(event("e1")), self.forbidden())
        self.assertIsInstance(error, RuntimeError)
        self.assertIn(CONSENT, str(error))
        saved = self.last_state(output)["bookmarks"]["subscription_changes"]
        self.assertNotIn("occurredAt", saved)                       # not reported as a completed (empty) sync
        self.assertEqual(saved["offset"], {"event_type": CONSENT})
        self.assertEqual([r["id"] for r in output.of("subscription_changes")], ["e1"])

    def test_a_forbidden_page_in_the_middle_of_an_event_type_fails_the_sync(self):
        output, _, error = self.attempt(page(event("e1"), after="c1"), self.forbidden())
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(self.last_state(output)["bookmarks"]["subscription_changes"]["offset"], {"event_type": STATUS, "after": "c1"})

    def test_the_error_does_not_contain_the_raw_response(self):
        _, _, error = self.attempt(SourceUnavailableException(b'{"message": "no", "correlationId": "abc-123", "token": "secret-token"}'))
        self.assertNotIn("secret-token", str(error))

    def test_discovery_probes_both_event_types_and_either_forbidden_excludes_the_stream(self):
        for forbidden_call, expected_calls in ((0, 1), (1, 2)):
            client = Client(make_config())
            outcomes = [{"results": []}, {"results": []}]
            outcomes[forbidden_call] = self.forbidden()
            script = Script(*outcomes[:expected_calls])
            with self.subTest(forbidden_call=forbidden_call), fake_api(request=script):
                accessible, reason = client.check_stream_access("subscription_changes", return_reason=True)
            self.assertFalse(accessible)
            self.assertIn("Insufficient scopes", reason)
            self.assertEqual([p["eventType"] for p in script.params], [STATUS, CONSENT][:expected_calls])

    def test_discovery_accepts_the_stream_when_both_event_types_are_readable(self):
        script = Script({"results": []}, {"results": []})
        with fake_api(request=script):
            self.assertEqual(Client(make_config()).check_stream_access("subscription_changes", return_reason=True), (True, None))
        self.assertEqual([p["eventType"] for p in script.params], [STATUS, CONSENT])
        self.assertEqual(STREAM_ACCESS_ENDPOINTS["subscription_changes"]["params"][0], {"eventType": STATUS, "limit": 1})   # the constant is not modified


if __name__ == "__main__":
    unittest.main()
