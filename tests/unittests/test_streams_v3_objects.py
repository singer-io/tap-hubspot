"""contacts, tickets and owners: v3 objects read with `paging.next.after` cursors and filtered against the bookmark."""
import unittest

from tap_hubspot.client import get_url
from helpers import (DATETIME, NOW, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas,
                     frozen_now, make_config, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"       # the frozen sync start time


def contacts_entry(**kwargs):
    properties = {"id": STRING, "updatedAt": DATETIME, "properties": {"type": ["null", "object"]},
                  "property_firstname": STRING, "property_score": STRING}
    return catalog_entry("contacts", properties, replication_key="updatedAt", **kwargs)


def row(record_id, updated_at, **extra):
    return {"id": record_id, "updatedAt": updated_at, "properties": {"firstname": "x"}, **extra}


def page(rows, after=None):
    body = {"results": rows}
    if after:
        body["paging"] = {"next": {"after": after}}
    return body


class V3StreamCase(unittest.TestCase):
    """Run one stream against scripted API pages."""

    def run_contacts(self, *pages, state=None, entry=None, config=None):
        entry = entry or contacts_entry()
        script = Script(*pages)
        with frozen_now(), fake_schemas(entry), capture_singer() as singer_output, fake_api(request=script):
            new_state = run_stream("contacts", {} if state is None else state, entry, config=config)
        return new_state, singer_output, script


class TestContacts(V3StreamCase):

    def test_request_url_and_params(self):
        _, _, script = self.run_contacts(page([]))
        self.assertEqual(script.urls, [get_url("contacts")])
        self.assertEqual(script.params[0], {"limit": 100, "properties": "firstname,score",
                                            "associations": "tickets,companies,deals"})

    def test_only_selected_properties_are_requested(self):
        entry = contacts_entry(deselected=["property_score"])
        _, _, script = self.run_contacts(page([]), entry=entry)
        self.assertEqual(script.params[0]["properties"], "firstname")

    def test_cursor_pagination_follows_paging_next_after(self):
        _, output, script = self.run_contacts(
            page([row("1", "2024-03-01T00:00:00.000Z")], after="c1"),
            page([row("2", "2024-03-02T00:00:00.000Z")], after="c2"),
            page([row("3", "2024-03-03T00:00:00.000Z")]))
        self.assertEqual([p.get("after") for p in script.params], [None, "c1", "c2"])
        self.assertEqual([r["id"] for r in output.of("contacts")], ["1", "2", "3"])

    def test_incremental_filter_keeps_records_equal_to_or_newer_than_the_bookmark(self):
        state = {"bookmarks": {"contacts": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_contacts(
            page([row("old", "2024-01-15T00:00:00.000Z"), row("equal", "2024-02-01T00:00:00.000Z"),
                  row("new", "2024-03-01T00:00:00.000Z")]), state=state)
        self.assertEqual([r["id"] for r in output.of("contacts")], ["equal", "new"])
        self.assertEqual(bookmark(new_state, "contacts", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_bookmark_never_passes_the_sync_start_time(self):
        new_state, output, _ = self.run_contacts(page([row("future", "2024-09-01T00:00:00.000Z")]))
        self.assertEqual(output.count("contacts"), 1)
        self.assertEqual(bookmark(new_state, "contacts", "updatedAt"), FRESH)

    def test_no_records_keeps_the_start_date_as_bookmark(self):
        new_state, output, _ = self.run_contacts(page([]))
        self.assertEqual(output.count("contacts"), 0)
        self.assertEqual(bookmark(new_state, "contacts", "updatedAt"), "2024-01-01T00:00:00.000000Z")

    def test_start_date_is_the_lower_bound_without_a_bookmark(self):
        _, output, _ = self.run_contacts(page([row("before", "2023-12-31T00:00:00.000Z"), row("after", "2024-01-02T00:00:00.000Z")]))
        self.assertEqual([r["id"] for r in output.of("contacts")], ["after"])

    def test_record_properties_are_lifted_to_property_fields(self):
        _, output, _ = self.run_contacts(page([row("1", "2024-03-01T00:00:00.000Z")]))
        self.assertEqual(output.of("contacts")[0]["property_firstname"], "x")

    def test_schema_message_carries_key_and_bookmark_properties(self):
        _, output, _ = self.run_contacts(page([]))
        self.assertEqual(output.schemas, [("contacts", ["id"], ["updatedAt"], None)])

    def test_stream_alias_is_used_on_schema_and_records(self):
        _, output, _ = self.run_contacts(page([row("1", "2024-03-01T00:00:00.000Z")]), entry=contacts_entry(alias="hubspot_contacts"))
        self.assertEqual(output.schemas[0][3], "hubspot_contacts")
        self.assertEqual(output.count("hubspot_contacts"), 1)

    def test_state_is_written_once_at_the_end(self):
        _, output, _ = self.run_contacts(page([row("1", "2024-03-01T00:00:00.000Z")]))
        self.assertEqual(output.events, ["schema", "record", "state"])
        self.assertEqual(bookmark(output.states[-1], "contacts", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_contacts({"unexpected": []})
        self.assertIn("Unexpected API response: results not in", str(ctx.exception))

    def test_older_state_for_other_streams_is_preserved(self):
        state = {"bookmarks": {"owners": {"updatedAt": "2024-02-02T00:00:00.000000Z"}}, "currently_syncing": "contacts"}
        new_state, _, _ = self.run_contacts(page([]), state=state)
        self.assertEqual(bookmark(new_state, "owners", "updatedAt"), "2024-02-02T00:00:00.000000Z")
        self.assertEqual(new_state["currently_syncing"], "contacts")


class TestTickets(unittest.TestCase):

    def run_tickets(self, *pages, state=None):
        properties = {"id": STRING, "updatedAt": DATETIME, "properties": {"type": ["null", "object"]},
                      "property_hs_all_team_ids": STRING}
        entry = catalog_entry("tickets", properties, replication_key="updatedAt")
        script = Script(*pages)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            new_state = run_stream("tickets", {} if state is None else state, entry)
        return new_state, output, script

    def test_active_and_archived_tickets_are_both_requested(self):
        """Without archived=true, deleted tickets would be silently omitted instead of replicated."""
        _, output, script = self.run_tickets(page([row("t1", "2024-03-01T00:00:00.000Z")]),
                                             page([row("t2", "2024-03-02T00:00:00.000Z")]))
        base = {"limit": 100, "associations": "contact,company,deals", "properties": "hs_all_team_ids"}
        self.assertEqual(script.urls, [get_url("tickets")] * 2)
        self.assertEqual(script.params, [{**base, "archived": False}, {**base, "archived": True}])
        self.assertEqual([r["id"] for r in output.of("tickets")], ["t1", "t2"])

    def test_both_passes_share_one_bookmark(self):
        new_state, _, _ = self.run_tickets(page([row("t1", "2024-03-05T00:00:00.000Z")]),
                                           page([row("t2", "2024-03-02T00:00:00.000Z")]))
        self.assertEqual(bookmark(new_state, "tickets", "updatedAt"), "2024-03-05T00:00:00.000000Z")

    def test_each_pass_is_paged(self):
        _, _, script = self.run_tickets(page([], after="a1"), page([]), page([]), )
        self.assertEqual([(p["archived"], p.get("after")) for p in script.params], [(False, None), (False, "a1"), (True, None)])


class TestOwners(unittest.TestCase):

    def test_active_and_archived_owners_with_a_limit_of_500(self):
        entry = catalog_entry("owners", {"id": STRING, "updatedAt": DATETIME}, replication_key="updatedAt")
        script = Script(page([{"id": "o1", "updatedAt": "2024-03-01T00:00:00.000Z"}]),
                        page([{"id": "o2", "updatedAt": "2024-03-02T00:00:00.000Z"}]))
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=script):
            state = run_stream("owners", {}, entry)
        self.assertEqual(script.urls, [get_url("owners")] * 2)
        self.assertEqual(script.params, [{"limit": 500, "archived": False}, {"limit": 500, "archived": True}])
        self.assertEqual([r["id"] for r in output.of("owners")], ["o1", "o2"])
        self.assertEqual(bookmark(state, "owners", "updatedAt"), "2024-03-02T00:00:00.000000Z")


if __name__ == "__main__":
    unittest.main()
