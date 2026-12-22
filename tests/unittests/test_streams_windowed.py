"""email_events and subscription_changes: v1 endpoints read in time windows, each paged with offset / hasMore."""
import datetime
import unittest

from tap_hubspot.client import get_url
from helpers import (NOW, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas,
                     frozen_utcnow, make_config, run_stream)

DAY = 86400000


def ms(year, month, day, hour=0):
    return int(datetime.datetime(year, month, day, hour, tzinfo=datetime.timezone.utc).timestamp() * 1000)


def events_entry():
    return catalog_entry("email_events", {"id": STRING, "created": {"type": ["null", "string"], "format": "date-time"},
                                          "type": STRING}, replication_key="startTimestamp")


def subscriptions_entry():
    return catalog_entry("subscription_changes", {"timestamp": {"type": ["null", "string"], "format": "date-time"},
                                                  "portalId": {"type": ["null", "integer"]}, "recipient": STRING},
                         key_properties=("timestamp", "portalId", "recipient"), replication_key="startTimestamp")


def events(*ids, has_more=False, offset=None):
    body = {"events": [{"id": i, "created": ms(2024, 5, 31), "type": "SENT"} for i in ids], "hasMore": has_more}
    if offset is not None:
        body["offset"] = offset
    return body


def changes(*recipients, has_more=False, offset=None):
    body = {"timeline": [{"timestamp": ms(2024, 5, 31), "portalId": 1, "recipient": r} for r in recipients],
            "hasMore": has_more}
    if offset is not None:
        body["offset"] = offset
    return body


class WindowedCase(unittest.TestCase):

    def run_stream_(self, stream_id, entry, *pages, state=None, config=None):
        script = Script(*pages)
        with frozen_utcnow(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            new_state = run_stream(stream_id, {} if state is None else state, entry, config=config)
        return new_state, output, script


class TestEmailEvents(WindowedCase):

    def run_events(self, *pages, **kwargs):
        return self.run_stream_("email_events", events_entry(), *pages, **kwargs)

    def test_a_single_window_when_the_chunk_covers_the_whole_period(self):
        state, output, script = self.run_events(events("e1", "e2"), config=make_config(email_chunk_size=10 ** 13))
        start = ms(2024, 1, 1)
        self.assertEqual(script.urls, [get_url("email_events")])
        self.assertEqual(script.params, [{"startTimestamp": start, "endTimestamp": start + 10 ** 13, "limit": 1000}])
        self.assertEqual([r["id"] for r in output.of("email_events")], ["e1", "e2"])
        self.assertEqual(bookmark(state, "email_events", "startTimestamp"), "2024-01-01T00:00:00.000000Z")

    def test_consecutive_windows_up_to_now(self):
        """Start 2024-05-30, now 2024-06-01 12:00 and one-day windows: windows start on 05-30, 05-31 and 06-01."""
        state, _, script = self.run_events(events(), events(), events(),
                                           config=make_config(email_chunk_size=DAY, start_date="2024-05-30T00:00:00Z"))
        starts = [p["startTimestamp"] for p in script.params]
        self.assertEqual(starts, [ms(2024, 5, 30), ms(2024, 5, 31), ms(2024, 6, 1)])
        self.assertEqual([p["endTimestamp"] - p["startTimestamp"] for p in script.params], [DAY] * 3)
        self.assertEqual(bookmark(state, "email_events", "startTimestamp"), "2024-06-01T00:00:00.000000Z")

    def test_a_window_is_paged_with_offset_and_has_more(self):
        _, output, script = self.run_events(events("e1", has_more=True, offset="o1"), events("e2", has_more=True, offset="o2"),
                                            events("e3"), config=make_config(email_chunk_size=10 ** 13))
        self.assertEqual([p.get("offset") for p in script.params], [None, "o1", "o2"])
        self.assertEqual([r["id"] for r in output.of("email_events")], ["e1", "e2", "e3"])

    def test_the_offset_is_persisted_between_pages_and_cleared_when_the_window_is_done(self):
        state, output, _ = self.run_events(events("e1", has_more=True, offset="o1"), events("e2"),
                                           config=make_config(email_chunk_size=10 ** 13))
        offsets = [s["bookmarks"]["email_events"].get("offset") for s in output.states]
        self.assertEqual(offsets[0], {"offset": "o1"})
        self.assertEqual(offsets[-1], None)
        self.assertNotIn("offset", state["bookmarks"]["email_events"])

    def test_an_interrupted_run_resumes_with_the_saved_offset_and_window(self):
        state = {"bookmarks": {"email_events": {"startTimestamp": "2024-05-31T00:00:00.000000Z", "offset": {"offset": "o9"}}}}
        _, _, script = self.run_events(events("e1"), events(), state=state, config=make_config(email_chunk_size=DAY))
        self.assertEqual(script.params[0], {"startTimestamp": ms(2024, 5, 31), "endTimestamp": ms(2024, 6, 1),
                                            "limit": 1000, "offset": "o9"})

    def test_string_chunk_sizes_from_the_config_are_accepted(self):
        _, _, script = self.run_events(events(), config=make_config(email_chunk_size=str(10 ** 13)))
        self.assertEqual(len(script.params), 1)

    def test_the_bookmark_is_the_start_of_the_last_completed_window_not_the_record_time(self):
        state, _, _ = self.run_events(events("e1"), config=make_config(email_chunk_size=10 ** 13, start_date="2024-05-01T00:00:00Z"))
        self.assertEqual(bookmark(state, "email_events", "startTimestamp"), "2024-05-01T00:00:00.000000Z")

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_events({"unexpected": []}, config=make_config(email_chunk_size=10 ** 13))
        self.assertIn("Unexpected API response: events not in", str(ctx.exception))

    def test_schema_and_records_use_the_alias(self):
        entry = catalog_entry("email_events", {"id": STRING, "type": STRING}, replication_key="startTimestamp", alias="evts")
        script = Script(events("e1"))
        with frozen_utcnow(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            run_stream("email_events", {}, entry, config=make_config(email_chunk_size=10 ** 13))
        self.assertEqual(output.schemas, [("email_events", ["id"], ["startTimestamp"], "evts")])
        self.assertEqual(output.count("evts"), 1)


class TestSubscriptionChanges(WindowedCase):

    def run_changes(self, *pages, **kwargs):
        return self.run_stream_("subscription_changes", subscriptions_entry(), *pages, **kwargs)

    def test_requests_the_timeline_endpoint_with_its_own_chunk_size(self):
        _, output, script = self.run_changes(changes("a@example.com", "b@example.com"),
                                             config=make_config(subscription_chunk_size=10 ** 13, email_chunk_size=1))
        self.assertEqual(script.urls, [get_url("subscription_changes")])
        self.assertEqual(len(script.params), 1)             # the email chunk size is not used
        self.assertEqual([r["recipient"] for r in output.of("subscription_changes")], ["a@example.com", "b@example.com"])

    def test_windows_and_paging(self):
        _, output, script = self.run_changes(
            changes("a", has_more=True, offset="o1"), changes("b"), changes("c"),
            config=make_config(subscription_chunk_size=DAY, start_date="2024-05-31T00:00:00Z"))
        self.assertEqual([(p["startTimestamp"], p.get("offset")) for p in script.params],
                         [(ms(2024, 5, 31), None), (ms(2024, 5, 31), "o1"), (ms(2024, 6, 1), None)])
        self.assertEqual(output.count("subscription_changes"), 3)

    def test_composite_key_and_schema_message(self):
        _, output, _ = self.run_changes(changes("a"), config=make_config(subscription_chunk_size=10 ** 13))
        self.assertEqual(output.schemas, [("subscription_changes", ["timestamp", "portalId", "recipient"], ["startTimestamp"], None)])

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_changes({"events": []}, config=make_config(subscription_chunk_size=10 ** 13))
        self.assertIn("timeline not in", str(ctx.exception))

    def test_resume_offset(self):
        state = {"bookmarks": {"subscription_changes": {"startTimestamp": "2024-05-31T00:00:00.000000Z", "offset": {"offset": 7}}}}
        _, _, script = self.run_changes(changes("a"), changes(), state=state, config=make_config(subscription_chunk_size=DAY))
        self.assertEqual(script.params[0]["offset"], 7)


if __name__ == "__main__":
    unittest.main()
