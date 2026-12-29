"""deal_pipelines and workflows: single-request streams filtered against the bookmark."""
import calendar
import datetime
import unittest
from unittest.mock import patch
from tap_hubspot.client import get_url
from helpers import (DATETIME, INTEGER, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas,
                     frozen_now, make_config, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"
CONFIG = make_config(start_date="2023-01-01T00:00:00Z")


def ms(date):
    return calendar.timegm(datetime.datetime.strptime(date, "%Y-%m-%d").timetuple()) * 1000


def pipeline(pipeline_id, updated):
    return {"id": pipeline_id, "label": "Pipeline", "updatedAt": updated, "createdAt": "2023-02-01T00:00:00.000Z"}


def workflow(workflow_id, updated):
    return {"id": workflow_id, "name": "Workflow", "updatedAt": ms(updated)}


class TestDealPipelines(unittest.TestCase):

    def run_pipelines(self, results, state=None, alias=None):
        entry = catalog_entry("deal_pipelines", {"id": STRING, "label": STRING, "updatedAt": DATETIME, "createdAt": DATETIME},
                              replication_key="updatedAt", alias=alias)
        script = Script({"results": results})
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            new_state = run_stream("deal_pipelines", {} if state is None else state, entry, config=CONFIG)
        return new_state, output, script

    def test_single_request_to_the_pipelines_endpoint(self):
        _, _, script = self.run_pipelines([])
        self.assertEqual(script.urls, [get_url("deal_pipelines")])
        self.assertEqual(len(script.calls), 1)

    def test_the_start_bookmark_is_written_before_the_request(self):
        _, output, _ = self.run_pipelines([])
        self.assertEqual(bookmark(output.states[0], "deal_pipelines", "updatedAt"), "2023-01-01T00:00:00Z")
        self.assertEqual(output.events[:2], ["schema", "state"])            # before any record is read

    def test_pipelines_updated_since_the_bookmark_are_written(self):
        state = {"bookmarks": {"deal_pipelines": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_pipelines(
            [pipeline("old", "2024-01-01T00:00:00.000Z"), pipeline("new", "2024-03-01T00:00:00.000Z")], state=state)
        self.assertEqual([r["id"] for r in output.of("deal_pipelines")], ["new"])
        self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_the_bookmark_is_capped_by_the_sync_start(self):
        new_state, output, _ = self.run_pipelines([pipeline("future", "2030-01-01T00:00:00.000Z")])
        self.assertEqual(output.count("deal_pipelines"), 1)
        self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), FRESH)

    def test_no_pipelines_keeps_the_start_as_bookmark(self):
        new_state, _, _ = self.run_pipelines([])
        self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_schema_message_and_alias(self):
        _, output, _ = self.run_pipelines([pipeline("p", "2024-03-01T00:00:00.000Z")], alias="pipes")
        self.assertEqual(output.schemas, [("deal_pipelines", ["id"], ["updatedAt"], "pipes")])
        self.assertEqual(output.count("pipes"), 1)


class TestDealPipelinesResponses(unittest.TestCase):
    """The endpoint returns every pipeline in one response (no paging); anything else is not read as complete."""

    def run_body(self, body, state=None):
        entry = catalog_entry("deal_pipelines", {"id": STRING, "label": STRING, "updatedAt": DATETIME, "createdAt": DATETIME},
                              replication_key="updatedAt")
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=Script(body)):
            new_state = run_stream("deal_pipelines", {} if state is None else state, entry, config=CONFIG)
        return new_state, output

    def test_a_response_without_usable_results_fails_the_sync(self):
        for name, body in [("missing", {}), ("null", {"results": None}), ("object", {"results": {}}),
                           ("not an object", [])]:
            with self.subTest(name), self.assertRaises(RuntimeError) as ctx:
                self.run_body(body)
            self.assertIn("Unexpected API response", str(ctx.exception))

    def test_an_empty_results_list_is_a_valid_response(self):
        new_state, output = self.run_body({"results": []})
        self.assertEqual(output.count("deal_pipelines"), 0)
        self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_a_next_page_is_not_silently_ignored(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_body({"results": [pipeline("p", "2024-03-01T00:00:00.000Z")], "paging": {"next": {"after": "2"}}})
        self.assertIn("next page", str(ctx.exception))

    def test_an_empty_paging_object_is_fine(self):
        _, output = self.run_body({"results": [pipeline("p", "2024-03-01T00:00:00.000Z")], "paging": {}})
        self.assertEqual(output.count("deal_pipelines"), 1)

    def test_a_pipeline_without_updated_at_is_written_and_does_not_move_the_bookmark(self):
        for name, updated in [("missing", None), ("null", "null")]:
            row = pipeline("p", None)
            if updated is None:
                del row["updatedAt"]
            with self.subTest(name), patch("tap_hubspot.streams.deal_pipelines.LOGGER") as logger:
                new_state, output = self.run_body({"results": [row, pipeline("q", "2024-03-01T00:00:00.000Z")]})
                self.assertEqual([r["id"] for r in output.of("deal_pipelines")], ["p", "q"])
                self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), "2024-03-01T00:00:00.000000Z")
                logger.warning.assert_called_once()

    def test_without_any_update_time_the_bookmark_stays_at_the_start(self):
        row = pipeline("p", None)
        del row["updatedAt"]
        new_state, output = self.run_body({"results": [row]})
        self.assertEqual(output.count("deal_pipelines"), 1)
        self.assertEqual(bookmark(new_state, "deal_pipelines", "updatedAt"), "2023-01-01T00:00:00.000000Z")


class TestWorkflows(unittest.TestCase):

    def run_workflows(self, workflows, state=None):
        entry = catalog_entry("workflows", {"id": INTEGER, "name": STRING, "updatedAt": DATETIME}, replication_key="updatedAt")
        script = Script({"workflows": workflows})
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            new_state = run_stream("workflows", {} if state is None else state, entry, config=CONFIG)
        return new_state, output, script

    def test_single_request_to_the_workflows_endpoint(self):
        _, _, script = self.run_workflows([])
        self.assertEqual(script.urls, [get_url("workflows")])

    def test_the_start_bookmark_is_written_before_the_request(self):
        _, output, _ = self.run_workflows([])
        self.assertEqual(bookmark(output.states[0], "workflows", "updatedAt"), "2023-01-01T00:00:00Z")

    def test_workflows_updated_since_the_bookmark_are_written(self):
        state = {"bookmarks": {"workflows": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_workflows([workflow(1, "2024-01-01"), workflow(2, "2024-03-01")], state=state)
        self.assertEqual([r["id"] for r in output.of("workflows")], [2])
        self.assertEqual(bookmark(new_state, "workflows", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_the_bookmark_is_capped_by_the_sync_start(self):
        new_state, _, _ = self.run_workflows([workflow(1, "2030-01-01")])
        self.assertEqual(bookmark(new_state, "workflows", "updatedAt"), FRESH)


if __name__ == "__main__":
    unittest.main()
