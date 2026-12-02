"""Collapsing journal events into changes, and which events are acted on."""

import datetime
import unittest

import singer

from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import ObjectChanges
from tap_hubspot.tests.unittests.journal_fakes import association_event, event, utc


class TestCollapseEvents(unittest.TestCase):

    def test_collapses_to_one_change_per_object_with_last_action_winning(self):
        events = [event("CREATE", 1), event("UPDATE", 2), event("UPDATE", 1), event("UPDATE", 1)]
        changes, _, counts = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["2", "1"], []))
        self.assertEqual(counts["changed"], 4)

    def test_delete_as_last_action_is_a_delete(self):
        events = [event("UPDATE", 1), event("DELETE", 1), event("UPDATE", 2)]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["2"], ["1"]))

    def test_restore_after_delete_is_a_change(self):
        changes, _, _ = webhooks_journal.collapse_events([event("DELETE", 1), event("RESTORE", 1)], {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], []))

    def test_merge_changes_the_surviving_id(self):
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

    def test_untimed_last_change_is_read_both_ways_when_the_record_was_also_deleted_or_changed(self):
        at = "2026-11-01T10:00:00Z"
        for untimed, timed in ((event("RESTORE", 1, occurred_at=None), event("DELETE", 1, occurred_at=at)),
                               (event("DELETE", 1, occurred_at=None), event("RESTORE", 1, occurred_at=at)),
                               (event("DELETE", 1, occurred_at=""), event("UPDATE", 1, occurred_at=at)),
                               (event("DELETE", 1, occurred_at=None),
                                association_event("ASSOCIATION_ADDED", 1, "0-1", 9, "0-5", occurred_at=at))):
            for events in ([timed, untimed], [untimed, timed]):
                with self.subTest(untimed=untimed["action"], timed=timed["action"], first=events[0]["action"]):
                    changes, latest, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123, {"0-1": None})
                    self.assertEqual(changes["0-1"], ObjectChanges(["1"], ["1"]))
                    self.assertIsNone(changes["0-1"].occurred_at["1"])
                    self.assertEqual(latest, {"0-1": singer.utils.strptime_to_utc(at)})

    def test_untimed_last_change_agreeing_with_the_records_other_changes_is_read_one_way(self):
        events = [event("UPDATE", 1, occurred_at=None), event("UPDATE", 1, occurred_at="2026-11-01T10:00:00Z"),
                  event("DELETE", 2, occurred_at=None), event("DELETE", 2, occurred_at="2026-11-01T10:00:00Z")]
        changes, _, _ = webhooks_journal.collapse_events(events, {"0-1"}, 123)
        self.assertEqual(changes["0-1"], ObjectChanges(["1"], ["2"]))


class TestEventValidation(unittest.TestCase):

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

    def test_restore_after_a_delete_then_an_association_change_is_a_change(self):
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


if __name__ == "__main__":
    unittest.main()
