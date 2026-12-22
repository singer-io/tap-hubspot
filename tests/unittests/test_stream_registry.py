"""The stream contract: ids, order, keys, replication, parents. A change here changes the catalog and the state."""
import unittest

from tap_hubspot.streams import STREAMS
from tap_hubspot.streams.abstracts import BaseStream
from tap_hubspot.streams.custom_objects import CustomObject, make_custom_object_stream

# (key properties, replication keys, replication method, parent)
CONTRACT = {
    "subscription_changes": (["timestamp", "portalId", "recipient"], ["startTimestamp"], "INCREMENTAL", None),
    "email_events": (["id"], ["startTimestamp"], "INCREMENTAL", None),
    "contacts": (["id"], ["updatedAt"], "INCREMENTAL", None),
    "deals": (["dealId"], ["property_hs_lastmodifieddate"], "INCREMENTAL", None),
    "companies": (["companyId"], ["property_hs_lastmodifieddate"], "INCREMENTAL", None),
    "tickets": (["id"], ["updatedAt"], "INCREMENTAL", None),
    "owners": (["id"], ["updatedAt"], "INCREMENTAL", None),
    "forms": (["guid"], ["updatedAt"], "INCREMENTAL", None),
    "form_submissions": (["conversionId"], ["submittedAt"], "INCREMENTAL", "forms"),
    "workflows": (["id"], ["updatedAt"], "INCREMENTAL", None),
    "contact_lists": (["listId"], ["updatedAt"], "INCREMENTAL", None),
    "list_memberships": (["recordId", "listId"], ["membershipTimestamp"], "INCREMENTAL", "contact_lists"),
    "engagements": (["engagement_id"], ["lastUpdated"], "INCREMENTAL", None),
    "deal_pipelines": (["id"], ["updatedAt"], "INCREMENTAL", None),
    "campaigns": (["id"], [], "FULL_TABLE", None),
    "contacts_by_company": (["company-id", "contact-id"], [], "FULL_TABLE", "companies"),
}


class TestStreamRegistry(unittest.TestCase):

    def test_streams_and_sync_order(self):
        self.assertEqual(list(STREAMS), list(CONTRACT))

    def test_stream_attributes(self):
        for stream_id, (keys, replication_keys, method, parent) in CONTRACT.items():
            stream = STREAMS[stream_id]
            with self.subTest(stream=stream_id):
                self.assertEqual(stream.tap_stream_id, stream_id)
                self.assertEqual(stream.key_properties, keys)
                self.assertEqual(stream.replication_keys, replication_keys)
                self.assertEqual(stream.replication_method, method)
                self.assertEqual(stream.parent, parent)
                self.assertEqual(stream.parent_tap_stream_id, parent)
                self.assertEqual(stream.replication_key, replication_keys[0] if replication_keys else None)
                self.assertTrue(issubclass(stream, BaseStream))

    def test_children_match_parents(self):
        for stream_id, stream in STREAMS.items():
            for child in stream.children:
                self.assertEqual(STREAMS[child].parent, stream_id)
        for stream_id, stream in STREAMS.items():
            if stream.parent:
                self.assertIn(stream_id, STREAMS[stream.parent].children)

    def test_every_stream_implements_its_own_sync(self):
        for stream in STREAMS.values():
            with self.subTest(stream=stream.tap_stream_id):
                self.assertIsNot(stream.sync, BaseStream.sync, f"{stream.tap_stream_id} does not implement sync")

    def test_custom_object_streams(self):
        stream = make_custom_object_stream("cars")
        self.assertTrue(issubclass(stream, CustomObject))
        self.assertEqual((stream.tap_stream_id, stream.key_properties, stream.replication_keys, stream.replication_method),
                         ("cars", ["id"], ["updatedAt"], "INCREMENTAL"))
        self.assertEqual(stream.replication_key, "updatedAt")
        self.assertIsNone(stream.parent_tap_stream_id)
        self.assertIsNot(make_custom_object_stream("boats"), stream)


if __name__ == "__main__":
    unittest.main()
