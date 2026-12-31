"""State and record helpers shared by the streams."""
import unittest

from tap_hubspot.streams.abstracts import (get_current_sync_start, get_selected_property_fields, get_start,
                                           lift_properties_and_versions, write_current_sync_start)
from helpers import catalog_entry, STRING

START_DATE = "2020-01-01T00:00:00Z"


def get_state(key, value):
    """A mock state"""
    return {"bookmarks": {"stream_id_1": {"offset": {}, key: value}}}


class TestGetStart(unittest.TestCase):

    def test_get_start_without_state_returns_the_start_date(self):
        self.assertEqual(get_start({}, "stream_id_1", "current_bookmark", "old_bookmark", START_DATE), START_DATE)
    def test_get_start_with_old_bookmark(self):
        """The older bookmark key is used when the current one is missing (deals/companies key change)."""
        state = get_state("old_bookmark", "OLD_BOOKMARK_VALUE")
        self.assertEqual(get_start(state, "stream_id_1", "current_bookmark", "old_bookmark"), "OLD_BOOKMARK_VALUE")

    def test_get_start_with_current_bookmark_and_no_old_bookmark(self):
        state = get_state("current_bookmark", "CURRENT_BOOKMARK_VALUE")
        self.assertEqual(get_start(state, "stream_id_1", "current_bookmark"), "CURRENT_BOOKMARK_VALUE")

    def test_get_start_with_empty_old_bookmark_falls_back_to_start_date(self):
        state = get_state("old_bookmark", "")
        self.assertEqual(get_start(state, "stream_id_1", "current_bookmark", "old_bookmark", START_DATE), START_DATE)

    def test_get_start_with_both_bookmarks_prefers_the_current_one(self):
        state = {"bookmarks": {"stream_id_1": {"current_bookmark": "NEW", "old_bookmark": "OLD"}}}
        self.assertEqual(get_start(state, "stream_id_1", "current_bookmark", "old_bookmark"), "NEW")


class TestCurrentSyncStart(unittest.TestCase):

    def test_roundtrip(self):
        import datetime
        state = {}
        start = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
        write_current_sync_start(state, "companies", start)
        self.assertEqual(state["bookmarks"]["companies"]["current_sync_start"], "2024-01-02T03:04:05.000000Z")
        self.assertEqual(get_current_sync_start(state, "companies"), start)

    def test_missing_and_cleared(self):
        state = {}
        self.assertIsNone(get_current_sync_start(state, "companies"))
        write_current_sync_start(state, "companies", None)
        self.assertIsNone(get_current_sync_start(state, "companies"))


class TestRecordHelpers(unittest.TestCase):

    def test_lift_properties_and_versions(self):
        record = {"properties": {"a": {"value": "1", "versions": [{"value": "1"}]}, "b": {"value": "2"}, "c": "plain"}}
        lifted = lift_properties_and_versions(record)
        self.assertEqual(lifted["property_a"], {"value": "1", "versions": [{"value": "1"}]})
        self.assertEqual(lifted["property_c"], "plain")
        self.assertEqual(lifted["properties_versions"], [{"value": "1"}])

    def test_versions_of_every_property_are_collected(self):
        record = {"properties": {"a": {"versions": [{"n": 1}]}, "b": {"versions": [{"n": 2}, {"n": 3}]}}}
        self.assertEqual(lift_properties_and_versions(record)["properties_versions"], [{"n": 1}, {"n": 2}, {"n": 3}])

    def test_record_without_properties_is_unchanged(self):
        self.assertEqual(lift_properties_and_versions({"id": 1}), {"id": 1})

    def test_selected_property_fields(self):
        entry = catalog_entry("contacts", {"id": STRING, "property_a": STRING, "property_b": STRING, "property_c": STRING,
                                           "other": STRING}, deselected=["property_b"])
        entry["metadata"].append({"breadcrumb": ["properties", "property_c"], "metadata": {"inclusion": "unsupported"}})
        from singer import metadata
        mdata = metadata.to_map(entry["metadata"])
        self.assertEqual(get_selected_property_fields(entry, mdata), "a")


if __name__ == "__main__":
    unittest.main()
