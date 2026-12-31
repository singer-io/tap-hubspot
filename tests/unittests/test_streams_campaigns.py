"""campaigns: the v1 endpoint paged with `offset` and a has-more flag."""
import unittest

from tap_hubspot.client import get_url
from helpers import INTEGER, STRING, Script, capture_singer, catalog_entry, fake_api, fake_schemas, frozen_now, run_stream


class TestCampaigns(unittest.TestCase):

    def run_campaigns(self, *responses, alias=None):
        entry = catalog_entry("campaigns", {"id": INTEGER, "name": STRING}, replication_method="FULL_TABLE", alias=alias)
        script = Script(*responses)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            state = run_stream("campaigns", {}, entry)
        return state, output, script

    def test_listing_is_paged_and_every_campaign_is_read_from_its_detail_endpoint(self):
        state, output, script = self.run_campaigns(
            {"campaigns": [{"id": 41}], "hasMore": True, "offset": 1}, {"id": 41, "name": "a"},
            {"campaigns": [{"id": 42}], "hasMore": False, "offset": 2}, {"id": 42, "name": "b"})
        self.assertEqual(script.urls, [get_url("campaigns_all"), get_url("campaigns_detail", campaign_id=41),
                                       get_url("campaigns_all"), get_url("campaigns_detail", campaign_id=42)])
        self.assertEqual(script.params[0], {"limit": 500})
        self.assertEqual(script.params[2], {"limit": 500, "offset": 1})
        self.assertEqual([r["name"] for r in output.of("campaigns")], ["a", "b"])
        self.assertEqual(state.get("bookmarks", {}).get("campaigns"), {})        # full table: no bookmark

    def test_full_table_schema_has_no_bookmark_properties(self):
        _, output, _ = self.run_campaigns({"campaigns": [], "hasMore": False})
        self.assertEqual(output.schemas, [("campaigns", ["id"], None, None)])

    def test_the_alias_takes_the_bookmark_properties_slot_of_the_schema_message(self):
        """Existing quirk, kept so the emitted messages do not change."""
        _, output, _ = self.run_campaigns({"campaigns": [{"id": 41}], "hasMore": False}, {"id": 41, "name": "a"}, alias="hubspot_campaigns")
        self.assertEqual(output.schemas, [("campaigns", ["id"], "hubspot_campaigns", None)])
        self.assertEqual(output.count("hubspot_campaigns"), 1)

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError):
            self.run_campaigns({"unexpected": []})


if __name__ == "__main__":
    unittest.main()
