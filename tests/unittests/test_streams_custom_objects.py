"""Custom objects: one dynamically created stream class per HubSpot custom object (schema from the catalog)."""
import unittest
from unittest.mock import patch

from tap_hubspot.client import get_url
from tap_hubspot.exceptions import SourceUnavailableException
from tap_hubspot.streams import STREAMS
from tap_hubspot.streams.custom_objects import make_custom_object_stream
from helpers import (DATETIME, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, frozen_now, make_config,
                     run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"
CONFIG = make_config(start_date="2023-01-01T00:00:00Z")
ASSOCIATIONS = "emails,meetings,notes,tasks,calls,conversations,contacts,companies,deals,tickets"


def cars_entry(**kwargs):
    properties = {"id": STRING, "updatedAt": DATETIME, "properties": {"type": ["null", "object"]},
                  "property_model": STRING, "property_year": STRING}
    return catalog_entry("cars", properties, replication_key="updatedAt", table_name="cars", **kwargs)


def car(car_id, updated):
    return {"id": car_id, "updatedAt": updated, "properties": {"model": "Frontier"}}


def page(rows, after=None):
    body = {"results": rows}
    if after:
        body["paging"] = {"next": {"after": after}}
    return body


class CustomObjectCase(unittest.TestCase):

    def run_cars(self, *pages, state=None, entry=None):
        entry = entry or cars_entry()
        script = Script(*pages)
        registry = {"cars": make_custom_object_stream("cars")}
        with patch.dict(STREAMS, registry), frozen_now(), capture_singer() as output, fake_api(request=script), \
                patch("tap_hubspot.streams.abstracts.load_schema", side_effect=AssertionError("the catalog schema is used")):
            new_state = run_stream("cars", {} if state is None else state, entry, config=CONFIG)
        return new_state, output, script


class TestCustomObjects(CustomObjectCase):

    def test_request_url_and_params(self):
        _, _, script = self.run_cars(page([]))
        self.assertEqual(script.urls, [get_url("custom_objects", object_name="cars")])
        self.assertEqual(script.params[0], {"limit": 100, "associations": ASSOCIATIONS, "properties": "model,year",
                                            "archived": False})

    def test_only_selected_properties_are_requested(self):
        _, _, script = self.run_cars(page([]), entry=cars_entry(deselected=["property_year"]))
        self.assertEqual(script.params[0]["properties"], "model")

    def test_the_object_name_comes_from_the_catalog_table_name_not_the_stream_id(self):
        entry = catalog_entry("custom_object_campaigns", {"id": STRING, "updatedAt": DATETIME}, replication_key="updatedAt",
                              table_name="campaigns")
        script = Script(page([]))
        with patch.dict(STREAMS, {"custom_object_campaigns": make_custom_object_stream("custom_object_campaigns")}), \
                frozen_now(), capture_singer(), fake_api(request=script):
            run_stream("custom_object_campaigns", {}, entry, config=CONFIG)
        self.assertEqual(script.urls, [get_url("custom_objects", object_name="campaigns")])

    def test_cursor_paging(self):
        _, output, script = self.run_cars(page([car("1", "2024-03-01T00:00:00.000Z")], "a1"),
                                          page([car("2", "2024-03-02T00:00:00.000Z")], "a2"),
                                          page([car("3", "2024-03-03T00:00:00.000Z")]))
        self.assertEqual([p.get("after") for p in script.params], [None, "a1", "a2"])
        self.assertEqual([r["id"] for r in output.of("cars")], ["1", "2", "3"])

    def test_records_older_than_the_bookmark_are_skipped_and_the_bookmark_advances(self):
        state = {"currently_syncing": "cars", "bookmarks": {"cars": {"updatedAt": "2023-07-07T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_cars(page([car("old", "2023-01-01T00:00:00.000Z"),
                                                   car("11111", "2023-11-09T13:14:22.956Z")]), state=state)
        self.assertEqual([r["id"] for r in output.of("cars")], ["11111"])
        self.assertEqual(new_state, {"currently_syncing": "cars",
                                     "bookmarks": {"cars": {"updatedAt": "2023-11-09T13:14:22.956000Z"}}})

    def test_the_bookmark_is_capped_by_the_sync_start(self):
        new_state, _, _ = self.run_cars(page([car("1", "2030-01-01T00:00:00.000Z")]))
        self.assertEqual(bookmark(new_state, "cars", "updatedAt"), FRESH)

    def test_the_schema_comes_from_the_catalog(self):
        _, output, _ = self.run_cars(page([car("1", "2024-03-01T00:00:00.000Z")]))
        self.assertEqual(output.schemas, [("cars", ["id"], ["updatedAt"], None)])

    def test_records_are_emitted_under_the_catalog_stream_name_even_when_an_alias_is_set(self):
        """Existing behaviour: the alias is only used for the SCHEMA message."""
        _, output, _ = self.run_cars(page([car("1", "2024-03-01T00:00:00.000Z")]), entry=cars_entry(alias="my_cars"))
        self.assertEqual(output.schemas[0][3], "my_cars")
        self.assertEqual(output.count("cars"), 1)
        self.assertEqual(output.count("my_cars"), 0)

    def test_a_forbidden_custom_object_is_skipped_without_failing(self):
        _, output, script = self.run_cars(SourceUnavailableException(b'{"message": "no access"}'))
        self.assertEqual(output.count("cars"), 0)
        self.assertEqual(len(script.calls), 1)

    def test_the_bookmark_is_still_written_for_a_forbidden_object(self):
        new_state, _, _ = self.run_cars(SourceUnavailableException(b"{}"))
        self.assertEqual(bookmark(new_state, "cars", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_cars({"unexpected": []})
        self.assertIn("Unexpected API response: results not in", str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
