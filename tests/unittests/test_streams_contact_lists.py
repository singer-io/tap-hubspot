"""contact_lists (+ its child list_memberships): search POST with offset paging and a two-pass historic sync."""
import copy
import datetime
import unittest

from tap_hubspot.client import get_url
from helpers import (DATETIME, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas,
                     frozen_now, make_config, run_stream)

NOW = datetime.datetime(2024, 6, 1, tzinfo=datetime.timezone.utc)
FRESH = "2024-06-01T00:00:00.000000Z"


def lists_entry(**kwargs):
    properties = {"listId": STRING, "updatedAt": DATETIME, "name": STRING, "createdAt": DATETIME, "processingType": STRING}
    return catalog_entry("contact_lists", properties, key_properties=("listId",), replication_key="updatedAt", **kwargs)


def memberships_entry(**kwargs):
    properties = {"recordId": STRING, "listId": STRING, "membershipTimestamp": DATETIME}
    return catalog_entry("list_memberships", properties, key_properties=("recordId", "listId"),
                         replication_key="membershipTimestamp", parent="contact_lists", **kwargs)


def lst(list_id, updated_at):
    return {"listId": str(list_id), "updatedAt": updated_at, "name": "Test List", "createdAt": "2024-01-01T00:00:00Z",
            "processingType": "MANUAL"}


def search(lists, has_more=False, offset=0):
    return {"lists": lists, "hasMore": has_more, "offset": offset, "total": len(lists)}


class MembershipsRouter:
    """GET side effect for the memberships of a list: `pages` maps list id -> list of response pages."""

    def __init__(self, pages=None, default=None):
        self.pages = {k: list(v) for k, v in (pages or {}).items()}
        self.default = default if default is not None else {"results": []}
        self.calls = []

    def __call__(self, url, params=None):
        list_id = url.split("/")[-2]
        self.calls.append((url, dict(params)))
        remaining = self.pages.get(list_id)
        body = remaining.pop(0) if remaining else self.default
        from helpers import api_response
        return api_response(body)


def member(record_id, timestamp):
    return {"recordId": record_id, "membershipTimestamp": timestamp}


class ListsCase(unittest.TestCase):

    def run_lists(self, *searches, state=None, memberships=None, children=False, entry=None, now=NOW):
        entries = [entry or lists_entry()] + ([memberships_entry()] if children else [])
        post, router = Script(*searches), memberships or MembershipsRouter()
        # an early start date keeps the test data clear of the `start_date` boundary quirk
        config = make_config(start_date="2023-01-01T00:00:00Z")
        with frozen_now(now), fake_schemas(*entries), capture_singer() as output, fake_api(request=router, post=post):
            new_state = run_stream("contact_lists", {} if state is None else copy.deepcopy(state), *entries, config=config)
        return new_state, output, post, router

    def ids(self, output):
        return [r["listId"] for r in output.of("contact_lists")]


class TestHistoricSync(ListsCase):
    """No bookmark yet: read ascending and then descending to get past the API's 10,000 record ceiling."""

    def test_uses_both_sort_orders_and_emits_every_list(self):
        asc = [lst(1, "2024-01-01T00:00:00Z"), lst(2, "2024-01-02T00:00:00Z"), lst(3, "2024-01-03T00:00:00Z")]
        desc = [lst(6, "2024-05-01T00:00:00Z"), lst(5, "2024-04-01T00:00:00Z"), lst(4, "2024-03-01T00:00:00Z")]
        _, output, post, _ = self.run_lists(search(asc), search(desc))
        self.assertEqual([b["sort"] for b in post.bodies], ["HS_UPDATED_AT", "-HS_UPDATED_AT"])
        self.assertEqual(post.urls, [get_url("contact_lists")] * 2)
        self.assertEqual(self.ids(output), ["1", "2", "3", "6", "5", "4"])

    def test_the_start_moves_to_the_newest_list_seen_so_only_newer_lists_are_written_in_the_second_pass(self):
        asc = [lst(1, "2024-01-01T00:00:00Z"), lst(2, "2024-01-02T00:00:00Z"), lst(3, "2024-01-03T00:00:00Z")]
        desc = [lst(6, "2024-05-01T00:00:00Z"), lst(5, "2024-04-01T00:00:00Z"), lst(4, "2024-03-01T00:00:00Z"),
                lst(3, "2024-01-03T00:00:00Z"), lst(2, "2024-01-02T00:00:00Z"), lst(1, "2024-01-01T00:00:00Z")]
        _, output, _, _ = self.run_lists(search(asc), search(desc))
        # the boundary list (3) is written twice, the older ones (2, 1) are not repeated
        self.assertEqual(self.ids(output), ["1", "2", "3", "6", "5", "4", "3"])

    def test_the_same_lists_in_both_passes_are_only_repeated_at_the_boundary(self):
        lists = [lst(1, "2024-01-01T00:00:00Z"), lst(2, "2024-01-02T00:00:00Z"), lst(3, "2024-01-03T00:00:00Z")]
        _, output, _, _ = self.run_lists(search(lists), search(list(reversed(lists))))
        self.assertEqual(self.ids(output), ["1", "2", "3", "3"])

    def test_bookmark_is_the_newest_update_seen(self):
        new_state, _, _, _ = self.run_lists(search([lst(1, "2024-01-01T00:00:00Z"), lst(2, "2024-05-01T00:00:00Z")]), search([]))
        self.assertEqual(bookmark(new_state, "contact_lists", "updatedAt"), "2024-05-01T00:00:00.000000Z")

    def test_bookmark_is_capped_by_the_sync_start_time(self):
        new_state, output, _, _ = self.run_lists(search([lst(1, "2030-01-01T00:00:00Z")]), search([]))
        self.assertEqual(len(self.ids(output)), 1)
        self.assertEqual(bookmark(new_state, "contact_lists", "updatedAt"), FRESH)

    def test_every_page_of_both_passes_is_read(self):
        _, output, post, _ = self.run_lists(
            search([lst(1, "2024-01-01T00:00:00Z")], has_more=True, offset=250), search([lst(2, "2024-01-02T00:00:00Z")]),
            search([lst(4, "2024-01-04T00:00:00Z")], has_more=True, offset=250), search([lst(3, "2024-01-03T00:00:00Z")]))
        self.assertEqual([(b["sort"], b.get("offset")) for b in post.bodies],
                         [("HS_UPDATED_AT", None), ("HS_UPDATED_AT", 250), ("-HS_UPDATED_AT", None), ("-HS_UPDATED_AT", 250)])

    def test_request_body_asks_for_250_lists(self):
        _, _, post, _ = self.run_lists(search([]), search([]))
        self.assertEqual([b["count"] for b in post.bodies], [250, 250])

    def test_empty_response_writes_nothing_and_keeps_the_start_date_as_bookmark(self):
        new_state, output, _, _ = self.run_lists(search([]), search([]))
        self.assertEqual(self.ids(output), [])
        self.assertEqual(bookmark(new_state, "contact_lists", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_schema_message_and_alias(self):
        _, output, _, _ = self.run_lists(search([lst(1, "2024-01-01T00:00:00Z")]), search([]), entry=lists_entry(alias="lists"))
        self.assertEqual(output.schemas, [("contact_lists", ["listId"], ["updatedAt"], "lists")])
        self.assertEqual(output.count("lists"), 1)


class TestIncrementalSync(ListsCase):
    """With a bookmark only the descending pass runs: the newest lists first."""

    STATE = {"bookmarks": {"contact_lists": {"updatedAt": "2024-03-01T00:00:00.000000Z"}}}

    def test_only_the_descending_order_is_used(self):
        _, _, post, _ = self.run_lists(search([lst(2, "2024-04-01T00:00:00Z")]), state=self.STATE)
        self.assertEqual([b["sort"] for b in post.bodies], ["-HS_UPDATED_AT"])

    def test_only_lists_updated_since_the_bookmark_are_written(self):
        lists = [lst(3, "2024-05-01T00:00:00Z"), lst(2, "2024-03-01T00:00:00Z"), lst(1, "2024-02-01T00:00:00Z")]
        _, output, _, _ = self.run_lists(search(lists), state=self.STATE)
        self.assertEqual(self.ids(output), ["3", "2"])

    def test_all_pages_are_iterated_with_the_returned_offset(self):
        _, output, post, _ = self.run_lists(
            search([lst(5, "2024-05-05T00:00:00Z")], has_more=True, offset=250),
            search([lst(4, "2024-05-04T00:00:00Z")], has_more=True, offset=500),
            search([lst(3, "2024-05-03T00:00:00Z")]), state=self.STATE)
        self.assertEqual([b.get("offset") for b in post.bodies], [None, 250, 500])
        self.assertEqual(self.ids(output), ["5", "4", "3"])

    def test_bookmark_advances_to_the_newest_list(self):
        new_state, _, _, _ = self.run_lists(search([lst(3, "2024-05-20T00:00:00Z"), lst(1, "2024-04-01T00:00:00Z")]), state=self.STATE)
        self.assertEqual(bookmark(new_state, "contact_lists", "updatedAt"), "2024-05-20T00:00:00.000000Z")


class TestListMemberships(ListsCase):

    def test_memberships_are_read_for_every_list_including_ones_older_than_the_bookmark(self):
        state = {"bookmarks": {"contact_lists": {"updatedAt": "2024-03-01T00:00:00.000000Z"},
                               "list_memberships": {"membershipTimestamp": "2024-01-01T00:00:00.000000Z"}}}
        lists = [lst(7, "2024-05-01T00:00:00Z"), lst(8, "2024-01-15T00:00:00Z")]
        router = MembershipsRouter({"7": [{"results": [member("a", "2024-04-01T00:00:00.000Z")]}],
                                    "8": [{"results": [member("b", "2024-04-02T00:00:00.000Z")]}]})
        _, output, _, _ = self.run_lists(search(lists), state=state, memberships=router, children=True)
        self.assertEqual(self.ids(output), ["7"])                             # list 8 is older than its bookmark
        self.assertEqual([(m["listId"], m["recordId"]) for m in output.of("list_memberships")], [("7", "a"), ("8", "b")])

    def test_memberships_request_and_cursor_paging(self):
        router = MembershipsRouter({"7": [
            {"results": [member("a", "2024-04-01T00:00:00.000Z")], "paging": {"next": {"after": "c1"}}},
            {"results": [member("b", "2024-04-02T00:00:00.000Z")]}]})
        _, output, _, router = self.run_lists(search([lst(7, "2024-05-01T00:00:00Z")]), search([]), memberships=router, children=True)
        self.assertEqual(router.calls[0], (get_url("list_memberships", list_id="7"), {"limit": 250}))
        self.assertEqual(router.calls[1][1], {"limit": 250, "after": "c1"})
        self.assertEqual([m["recordId"] for m in output.of("list_memberships")], ["a", "b"])

    def test_the_child_schema_is_written_with_its_own_keys(self):
        _, output, _, _ = self.run_lists(search([]), search([]), children=True)
        self.assertEqual(output.schemas, [("contact_lists", ["listId"], ["updatedAt"], None),
                                          ("list_memberships", ["recordId", "listId"], ["membershipTimestamp"], None)])

    def test_the_child_start_moves_to_its_newest_membership_between_the_two_passes(self):
        lists = [lst(7, "2024-05-01T00:00:00Z")]
        pages = [{"results": [member("old", "2024-01-01T00:00:00.000Z"), member("new", "2024-02-01T00:00:00.000Z")]},
                 {"results": [member("old", "2024-01-01T00:00:00.000Z"), member("new", "2024-02-01T00:00:00.000Z")]}]
        router = MembershipsRouter({"7": pages})
        _, output, _, _ = self.run_lists(search(lists), search(lists), memberships=router, children=True)
        # pass 1 writes both; pass 2 only what is not older than the newest membership seen so far
        self.assertEqual([m["recordId"] for m in output.of("list_memberships")], ["old", "new", "new"])

    def test_child_bookmark_is_written_per_list_and_capped(self):
        router = MembershipsRouter({"7": [{"results": [member("a", "2030-01-01T00:00:00.000Z")]}]})
        new_state, _, _, _ = self.run_lists(search([lst(7, "2024-05-01T00:00:00Z")]), search([]), memberships=router, children=True)
        self.assertEqual(bookmark(new_state, "list_memberships", "membershipTimestamp"), FRESH)

    def test_the_child_bookmark_is_written_even_when_there_are_no_lists(self):
        new_state, output, _, _ = self.run_lists(search([]), search([]), children=True)
        self.assertEqual(output.count("list_memberships"), 0)
        self.assertEqual(bookmark(new_state, "list_memberships", "membershipTimestamp"), "2023-01-01T00:00:00.000000Z")

    def test_no_membership_requests_when_the_child_is_not_selected(self):
        _, _, _, router = self.run_lists(search([lst(7, "2024-05-01T00:00:00Z")]), search([]))
        self.assertEqual(router.calls, [])


if __name__ == "__main__":
    unittest.main()
