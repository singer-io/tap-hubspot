"""
Deals: associations beyond the first page, checkpoints and resume, field selection and an offline
discovery -> sync run. Everything is asserted on the Singer messages the tap writes to stdout.
"""
import contextlib
import copy
import io
import json
import unittest
from unittest.mock import patch

import singer
from singer import metadata

from tap_hubspot import discover as discover_module
from tap_hubspot.client import Client, get_url
from tap_hubspot.streams.deals import (ASSOCIATIONS_BATCH_SIZE, Deals, association_rows, is_identifier,
                                       with_remaining_associations)
from tap_hubspot.sync import do_sync
from helpers import NOW, api_response, fake_api, fake_schemas, frozen_now, make_config, run_stream
from test_streams_crm_objects import batch, deal, deals_entry, listed, page

SINGULAR = {"contacts": "contact", "companies": "company", "deals": "deal"}
LATER = NOW.replace(day=3)

# deal id -> associated object ids per object type (the full truth; the fake API pages it)
DEALS = {
    1: {"contacts": [101, 102, 103, 104, 105], "companies": [201]},
    2: {"contacts": [102]},
    3: {"contacts": [101, 102, 103], "deals": [301, 302, 303]},
    4: {},
    5: {"companies": [201, 202]},
}


class FakeHubspot:
    """
    The deals listing (pages of `page_size` deals, `listed` associations per collection and a continuation
    cursor when there are more), the objects batch read and the associations batch read (pages of `assoc_page`).
    `fail_at` makes the n-th API call (0-based, any kind) fail.
    """

    def __init__(self, deals=None, page_size=2, listed_per_collection=1, assoc_page=2, fail_at=None, updated=None):
        self.deals = copy.deepcopy(DEALS if deals is None else deals)
        self.page_size, self.listed, self.assoc_page, self.fail_at = page_size, listed_per_collection, assoc_page, fail_at
        self.updated = updated or {}      # deal id -> day of `updatedAt` (2024-03-01 by default)
        self.calls = []                   # (kind, params or body)

    def tick(self, kind, detail):
        self.calls.append((kind, copy.deepcopy(detail)))
        if self.fail_at == len(self.calls) - 1:
            raise RuntimeError("API failure")

    def of(self, kind):
        return [detail for name, detail in self.calls if name == kind]

    def listed_associations(self, deal_id, params):
        if not params.get("associations"):
            return None
        found = {}
        for object_type in params["associations"].split(","):
            items = self.deals[deal_id].get(object_type, [])
            if items:
                found[object_type] = {"results": [{"id": str(i), "type": f"deal_to_{SINGULAR[object_type]}"}
                                                  for i in items[:self.listed]]}
                if len(items) > self.listed:
                    found[object_type]["paging"] = {"next": {"after": "listing-cursor", "link": "https://api.hubapi.com/x"}}
        return found or None

    def get(self, url, params=None):
        assert url == get_url("deals_all"), url
        params = params or {}
        self.tick("list", params)
        ids = sorted(self.deals)
        start = int(params.get("after", 0))
        end = start + self.page_size
        rows = [listed(i, updated=self.updated.get(i, "2024-03-01"), associations=self.listed_associations(i, params))
                for i in ids[start:end]]
        return api_response(page(rows, after=end if end < len(ids) else None))

    def post(self, url, body, params=None, forbidden_as_unavailable=False):  # pylint: disable=unused-argument
        if url == get_url("deals_v3_batch_read"):
            self.tick("read", body)
            return api_response(batch(*[deal(int(item["id"]), updated=self.updated.get(int(item["id"]), "2024-03-01"))
                                        for item in body["inputs"]]))

        object_type = next(name for name, singular in SINGULAR.items()
                           if url == get_url("deals_associations_batch_read", to_object_type=singular))
        self.tick(f"associations:{object_type}", body)
        rows = []
        for item in body["inputs"]:
            items = self.deals[int(item["id"])].get(object_type, [])
            start = int(item.get("after", 0))
            row = {"from": {"id": item["id"]},
                   "to": [{"toObjectId": i, "associationTypes": [{"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}]}
                          for i in items[start:start + self.assoc_page]]}
            if start + self.assoc_page < len(items):
                row["paging"] = {"next": {"after": str(start + self.assoc_page), "link": "deprecated"}}
            rows.append(row)
        return api_response({"status": "COMPLETE", "results": rows})


class Emitted:
    """The Singer messages written to stdout, parsed back."""

    def __init__(self, text):
        self.messages = [singer.messages.parse_message(line) for line in text.splitlines() if line.startswith("{")]
        self.records = [m.record for m in self.messages if isinstance(m, singer.RecordMessage)]
        self.states = [m.value for m in self.messages if isinstance(m, singer.StateMessage)]
        self.schemas = [m for m in self.messages if isinstance(m, singer.SchemaMessage)]

    def ids(self):
        return [record["id"] for record in self.records]


def attempt(api, state=None, entry=None, now=NOW, fail_record=None, fail_bookmark=False):
    """
    One run of the deals stream. Returns what it emitted, the returned state and the error that stopped it.
    `fail_record=n` makes writing the n-th record fail, `fail_bookmark` fails the final bookmark update.
    """
    entry = entry or deals_entry()
    out = io.StringIO()
    error, new_state, written = None, None, []
    real_write_record, real_write_bookmark = singer.write_record, singer.write_bookmark

    def write_record(*args, **kwargs):
        if fail_record is not None and len(written) == fail_record:
            raise OSError("broken pipe")
        written.append(args[1]["id"])
        return real_write_record(*args, **kwargs)

    def write_bookmark(current, stream, key, value):
        if fail_bookmark and key == "updatedAt":
            raise OSError("killed")
        return real_write_bookmark(current, stream, key, value)

    with frozen_now(now), fake_schemas(entry), fake_api(request=api.get, post=api.post), \
            patch("singer.write_record", side_effect=write_record), \
            patch("singer.write_bookmark", side_effect=write_bookmark), contextlib.redirect_stdout(out):
        try:
            new_state = run_stream("deals", copy.deepcopy(state or {}), entry)
        except (RuntimeError, OSError) as exc:
            error = exc
    return Emitted(out.getvalue()), new_state, error


def last_state(emitted):
    """What a target would have saved: the last STATE message."""
    return copy.deepcopy(emitted.states[-1]) if emitted.states else {}


def with_selection(entry, **selected):
    """A copy of the catalog entry with nested breadcrumbs selected/deselected, e.g. `contacts=False`."""
    entry = copy.deepcopy(entry)
    for name, value in selected.items():
        breadcrumb = ["properties", "associations", "properties", name] if name in SINGULAR \
            else ["properties", "propertiesWithHistory", "properties", name.replace("history_", "")] \
            if name.startswith("history_") else ["properties", "properties", "properties", name]
        entry["metadata"].append({"breadcrumb": breadcrumb, "metadata": {"selected": value}})
    return entry


def found_associations(record):
    return {object_type: sorted(int(entry["id"]) for entry in collection["results"])
            for object_type, collection in (record.get("associations") or {}).items()}


class AssociationsCase(unittest.TestCase):

    def assert_complete(self, record, api):
        """Every association of the deal is in the record once, and no continuation cursor is left."""
        expected = {object_type: sorted(ids) for object_type, ids in api.deals[int(record["id"])].items() if ids}
        self.assertEqual(found_associations(record), expected, f"deal {record['id']}")
        for object_type, collection in (record.get("associations") or {}).items():
            self.assertNotIn("paging", collection)
            identities = [(entry["id"], entry["type"]) for entry in collection["results"]]
            self.assertEqual(len(identities), len(set(identities)), f"deal {record['id']} {object_type}")


class TestAssociationPagination(AssociationsCase):

    def test_every_page_of_every_collection_is_read_and_nothing_is_lost_or_repeated(self):
        api = FakeHubspot()
        emitted, _, error = attempt(api)
        self.assertIsNone(error)
        self.assertEqual(emitted.ids(), ["1", "2", "3", "4", "5"])
        for record in emitted.records:
            self.assert_complete(record, api)

    def test_the_nested_api_structure_is_kept(self):
        api = FakeHubspot()
        record = attempt(api)[0].records[0]
        contacts = record["associations"]["contacts"]
        self.assertEqual(set(contacts), {"results"})
        # the entry of the listing keeps its `type` and gains the association types of the batch read;
        # the others are described by their association types only
        self.assertEqual(contacts["results"][0], {"id": "101", "type": "deal_to_contact", "associationTypes": [
            {"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}]})
        self.assertEqual(contacts["results"][1], {"id": "102", "type": None, "associationTypes": [
            {"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}]})
        self.assertEqual(record["associations"]["companies"], {"results": [{"id": "201", "type": "deal_to_company"}]})

    def test_the_documented_cursor_is_used_not_the_one_of_the_listing(self):
        api = FakeHubspot({1: {"contacts": [101, 102, 103, 104, 105]}})
        attempt(api)
        bodies = api.of("associations:contacts")
        self.assertEqual(bodies, [{"inputs": [{"id": "1"}]}, {"inputs": [{"id": "1", "after": "2"}]},
                                  {"inputs": [{"id": "1", "after": "4"}]}])
        self.assertNotIn("listing-cursor", json.dumps(bodies))

    def test_collection_types_are_independent(self):
        api = FakeHubspot({1: {"contacts": [101, 102, 103], "companies": [201], "deals": [301, 302, 303, 304, 305]}},
                          assoc_page=2)
        emitted, _, _ = attempt(api)
        self.assert_complete(emitted.records[0], api)
        self.assertEqual(len(api.of("associations:contacts")), 2)
        self.assertEqual(len(api.of("associations:deals")), 3)
        self.assertEqual(api.of("associations:companies"), [])             # no next page: not requested

    def test_no_association_request_when_the_listing_has_no_next_page(self):
        api = FakeHubspot({1: {"contacts": [101]}, 2: {"companies": [201]}}, listed_per_collection=1)
        emitted, _, _ = attempt(api)
        self.assertEqual([name for name, _ in api.calls if name.startswith("associations")], [])
        self.assertEqual([found_associations(r) for r in emitted.records], [{"contacts": [101]}, {"companies": [201]}])

    def test_an_id_the_listing_already_names_is_not_added_twice(self):
        api = FakeHubspot({1: {"contacts": [101, 102, 103]}}, listed_per_collection=2, assoc_page=2)
        self.assert_complete(attempt(api)[0].records[0], api)

    def test_a_company_with_two_association_types_keeps_both_entries(self):
        api = FakeHubspot({1: {"companies": [201, 202]}}, listed_per_collection=1)
        api.listed_associations = lambda deal_id, params: {"companies": {
            "results": [{"id": "201", "type": "deal_to_company"}, {"id": "201", "type": "deal_to_company_unlabeled"}],
            "paging": {"next": {"after": "c", "link": "x"}}}}
        record = attempt(api)[0].records[0]
        self.assertEqual([(e["id"], e["type"]) for e in record["associations"]["companies"]["results"]],
                         [("201", "deal_to_company"), ("201", "deal_to_company_unlabeled"), ("202", None)])

    def test_many_deals_are_requested_in_batches(self):
        deals = {i: {"contacts": [1000 + i, 2000 + i]} for i in range(1, ASSOCIATIONS_BATCH_SIZE + 2)}
        api = FakeHubspot(deals, page_size=len(deals), assoc_page=1)
        emitted, _, error = attempt(api)
        self.assertIsNone(error)
        first_round = [body for body in api.of("associations:contacts") if "after" not in body["inputs"][0]]
        self.assertEqual([len(body["inputs"]) for body in first_round], [ASSOCIATIONS_BATCH_SIZE, 1])
        for record in emitted.records:
            self.assert_complete(record, api)

    def test_only_selected_association_types_are_requested_and_emitted(self):
        api = FakeHubspot()
        emitted, _, _ = attempt(api, entry=with_selection(deals_entry(), contacts=False))
        self.assertEqual(api.of("list")[0]["associations"], "companies,deals")
        self.assertEqual(api.of("associations:contacts"), [])
        for record in emitted.records:
            self.assertNotIn("contacts", record.get("associations", {}))
        self.assertEqual(found_associations(emitted.records[4]), {"companies": [201, 202]})

    def test_an_explicitly_selected_type_is_requested_next_to_an_unspecified_one(self):
        api = FakeHubspot()
        attempt(api, entry=with_selection(deals_entry(), companies=True, deals=False))
        self.assertEqual(api.of("list")[0]["associations"], "contacts,companies")

    def test_no_association_is_requested_when_associations_are_deselected(self):
        api = FakeHubspot()
        emitted, _, _ = attempt(api, entry=deals_entry(deselected=["associations"]))
        self.assertNotIn("associations", api.of("list")[0])
        self.assertFalse([name for name, _ in api.calls if name.startswith("associations")])
        self.assertFalse([record for record in emitted.records if "associations" in record])

    def test_all_three_types_deselected_requests_none(self):
        api = FakeHubspot()
        attempt(api, entry=with_selection(deals_entry(), contacts=False, companies=False, deals=False))
        self.assertNotIn("associations", api.of("list")[0])


class TestAssociationFailures(AssociationsCase):

    def test_a_failing_association_request_stops_the_sync_before_any_deal_of_the_page_is_written(self):
        # calls: list, read, contacts page 1 ... the second contacts request fails
        api = FakeHubspot({1: {"contacts": [101, 102, 103, 104, 105]}, 2: {"contacts": [101]}}, page_size=2)
        api.fail_at = 3
        emitted, _, error = attempt(api)
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(emitted.records, [])

    def test_errors_in_the_associations_response_are_never_tolerated(self):
        for name, response in [
                ("not found", {"status": "COMPLETE", "results": [], "numErrors": 1,
                               "errors": [{"category": "OBJECT_NOT_FOUND", "context": {"ids": ["1"]}}]}),
                ("pending", {"status": "PENDING", "results": []}),
                ("canceled", {"status": "CANCELED", "results": []}),
                ("unannounced errors", {"status": "COMPLETE", "results": [], "numErrors": 2}),
                ("no results", {"status": "COMPLETE"}),
                ("deal not answered", {"status": "COMPLETE", "results": []}),
                ("row without from", {"status": "COMPLETE", "results": [{"to": []}]}),
                ("row without to", {"status": "COMPLETE", "results": [{"from": {"id": "1"}}]}),
                ("unknown deal", {"status": "COMPLETE", "results": [{"from": {"id": "999"}, "to": []}]})]:
            with self.subTest(name):
                api = FakeHubspot({1: {"contacts": [101, 102, 103]}})
                api.post = self.broken_associations(api, response)
                emitted, _, error = attempt(api)
                self.assertIsInstance(error, RuntimeError)
                self.assertEqual(emitted.records, [])

    @staticmethod
    def broken_associations(api, response):
        original = api.post

        def post(url, body, params=None, forbidden_as_unavailable=False):
            if "associations" in url:
                api.tick("associations", body)
                return api_response(response)
            return original(url, body, params, forbidden_as_unavailable)
        return post

    def test_a_repeated_page_cursor_fails_instead_of_looping(self):
        api = FakeHubspot({1: {"contacts": [101, 102, 103, 104]}})
        original = api.post

        def post(url, body, params=None, forbidden_as_unavailable=False):
            if "associations" in url:
                api.tick("associations", body)
                return api_response({"status": "COMPLETE", "results": [
                    {"from": {"id": item["id"]}, "to": [{"toObjectId": 1, "associationTypes": []}],
                     "paging": {"next": {"after": "same", "link": "x"}}} for item in body["inputs"]]})
            return original(url, body, params, forbidden_as_unavailable)
        api.post = post
        _, _, error = attempt(api)
        self.assertIn("same page cursor twice", str(error))


TWO_DEALS = {1: {"contacts": [101, 102, 103, 104, 105]}, 2: {"contacts": [201, 202, 203, 204, 205]}}


def tampered(deals, tamper, **kwargs):
    """A fake API whose n-th associations batch read response is altered in place by `tamper(n, body, payload)`."""
    api = FakeHubspot(deals, **kwargs)
    original = api.post
    count = {"n": 0}

    def post(url, body, params=None, forbidden_as_unavailable=False):
        response = original(url, body, params, forbidden_as_unavailable)
        if "associations" in url:
            tamper(count["n"], body, response.json())
            count["n"] += 1
        return response
    api.post = post
    return api


class TestEveryAssociationResponseIsValidatedOnItsOwn(AssociationsCase):
    """
    Each response (first request and continuations alike) must hold exactly one well-formed row per deal id
    submitted in that very request; otherwise the page fails and none of its deals is written.
    """

    def assert_page_fails(self, api, *texts):
        emitted, _, error = attempt(api)
        self.assertIsInstance(error, RuntimeError)
        for text in texts:
            self.assertIn(text, str(error))
        self.assertEqual(emitted.records, [])                         # no deal of the page was written
        self.assertNotIn("offset", last_state(emitted)["bookmarks"]["deals"])   # and its cursor did not advance
        return error

    def test_the_setup_is_valid_without_tampering(self):
        api = tampered(TWO_DEALS, lambda n, body, payload: None)
        emitted, _, error = attempt(api)
        self.assertIsNone(error)
        for record in emitted.records:
            self.assert_complete(record, api)
        self.assertEqual([len(body["inputs"]) for body in api.of("associations:contacts")], [2, 2, 2])

    def test_a_continuation_that_answers_for_only_one_of_two_submitted_deals_fails(self):
        def tamper(n, body, payload):
            if n == 1:                                             # the continuation of both deals
                self.assertEqual(len(body["inputs"]), 2)
                payload["results"] = payload["results"][:1]
        self.assert_page_fails(tampered(TWO_DEALS, tamper), "did not answer for 1 deal(s)")

    def test_a_deal_answered_in_an_earlier_response_does_not_hide_a_missing_one_later(self):
        def tamper(n, body, payload):
            if n == 2:
                payload["results"] = [row for row in payload["results"] if row["from"]["id"] != "2"]
        self.assert_page_fails(tampered(TWO_DEALS, tamper), "did not answer for 1 deal(s)")

    def test_a_continuation_with_an_unexpected_deal_id_fails(self):
        def tamper(n, body, payload):
            if n == 1:
                payload["results"].append({"from": {"id": "999"}, "to": [{"toObjectId": 1, "associationTypes": []}]})
        error = self.assert_page_fails(tampered(TWO_DEALS, tamper), "were not requested")
        self.assertNotIn("999", str(error))

    def test_a_continuation_answering_for_the_wrong_deal_instead_of_the_right_one_fails(self):
        """Same number of rows as submitted, but one of them is not a submitted deal."""
        def tamper(n, body, payload):
            if n == 1:
                payload["results"][1]["from"]["id"] = "999"
        self.assert_page_fails(tampered(TWO_DEALS, tamper), "were not requested")

    def test_a_response_with_two_rows_for_the_same_deal_fails(self):
        for call in (0, 1):
            def tamper(n, body, payload, call=call):
                if n == call:
                    payload["results"].append(copy.deepcopy(payload["results"][0]))
            with self.subTest(call=call):
                self.assert_page_fails(tampered(TWO_DEALS, tamper), "more than one row for a deal")

    def test_two_rows_for_one_deal_and_none_for_the_other_fails(self):
        def tamper(n, body, payload):
            if n == 1:
                payload["results"][1] = copy.deepcopy(payload["results"][0])
        self.assert_page_fails(tampered(TWO_DEALS, tamper), "more than one row for a deal")

    def test_each_batch_of_deals_is_checked_against_its_own_request(self):
        deals = {i: {"contacts": [1000 + i, 2000 + i]} for i in range(1, ASSOCIATIONS_BATCH_SIZE + 2)}

        def tamper(n, body, payload):
            if n == 2:                                             # first request of the second batch (1 deal)
                self.assertEqual(len(body["inputs"]), 1)
                payload["results"] = []
        self.assert_page_fails(tampered(deals, tamper, page_size=len(deals), assoc_page=1), "did not answer for 1 deal(s)")

    def test_malformed_rows_fail(self):
        for name, change in [("no from", lambda row: row.pop("from")), ("from is not an object", lambda row: row.update({"from": "1"})),
                             ("null from id", lambda row: row["from"].update({"id": None})),
                             ("no to", lambda row: row.pop("to")), ("to is not a list", lambda row: row.update({"to": {}}))]:
            def tamper(n, body, payload, change=change):
                if n == 1:
                    change(payload["results"][0])
            with self.subTest(name):
                self.assert_page_fails(tampered(TWO_DEALS, tamper), "malformed row")

    def test_malformed_targets_fail_clearly(self):
        for name, target in [("a string", "101"), ("null", None), ("no toObjectId", {"associationTypes": []}),
                             ("null toObjectId", {"toObjectId": None, "associationTypes": []}),
                             ("empty toObjectId", {"toObjectId": "", "associationTypes": []})]:
            for call in (0, 1):
                def tamper(n, body, payload, target=target, call=call):
                    if n == call:
                        payload["results"][0]["to"].append(copy.deepcopy(target))
                with self.subTest(name, call=call):
                    self.assert_page_fails(tampered(TWO_DEALS, tamper), "malformed target")

    INVALID_IDS = [("empty", ""), ("blank", "   "),
                   ("whitespace", "\t\n "),
                   ("null", None), ("true", True),
                   ("false", False), ("list", [1]),
                   ("empty list", []), ("dict", {"id": 1}),
                   ("float", 1.5),
                   ("whitespace-padded string", " 1 ")
                ]
    VALID_IDS = [("string", lambda value: str(value)), ("integer", lambda value: int(value))]

    def test_an_invalid_from_id_fails_on_any_response(self):
        for name, invalid in self.INVALID_IDS:
            for call in (0, 1):
                def tamper(n, body, payload, invalid=invalid, call=call):
                    if n == call:
                        payload["results"][0]["from"]["id"] = copy.deepcopy(invalid)
                with self.subTest(name, call=call):
                    self.assert_page_fails(tampered(TWO_DEALS, tamper), "malformed row")

    def test_an_invalid_to_object_id_fails_on_any_response(self):
        for name, invalid in self.INVALID_IDS:
            for call in (0, 1):
                def tamper(n, body, payload, invalid=invalid, call=call):
                    if n == call:
                        payload["results"][0]["to"][0]["toObjectId"] = copy.deepcopy(invalid)
                with self.subTest(name, call=call):
                    self.assert_page_fails(tampered(TWO_DEALS, tamper), "malformed target")

    def test_string_and_integer_ids_are_both_valid(self):
        for name, convert in self.VALID_IDS:
            def tamper(n, body, payload, convert=convert):
                for row in payload["results"]:
                    row["from"]["id"] = convert(row["from"]["id"])
                    for target in row["to"]:
                        target["toObjectId"] = convert(target["toObjectId"])
            with self.subTest(name):
                api = tampered(TWO_DEALS, tamper)
                emitted, _, error = attempt(api)
                self.assertIsNone(error)
                self.assertEqual(emitted.ids(), ["1", "2"])
                for record in emitted.records:
                    self.assert_complete(record, api)

    def test_identifier_check_and_row_helper_directly(self):
        for value in ("1", 0, 7, 10 ** 12):
            self.assertTrue(is_identifier(value), repr(value))
        for _, value in self.INVALID_IDS:
            self.assertFalse(is_identifier(value), repr(value))
        rows = association_rows([{"from": {"id": 1}, "to": [{"toObjectId": "5"}, {"toObjectId": 6}]},
                                 {"from": {"id": "2"}, "to": []}], ["1", "2"], "label")
        self.assertEqual(sorted(rows), ["1", "2"])

    def test_a_listing_page_with_a_good_and_a_bad_continuation_writes_nothing(self):
        """Deal 1 is complete after the first round, deal 2 is not: neither is written."""
        def tamper(n, body, payload):
            if n == 1:
                payload["results"] = [row for row in payload["results"] if row["from"]["id"] == "1"]
        self.assert_page_fails(tampered(TWO_DEALS, tamper), "did not answer")

    def test_a_failure_on_the_second_listing_page_keeps_the_first_page_and_its_cursor(self):
        deals = {1: {"contacts": [101]}, 2: {"contacts": [102]}, **{i: {"contacts": [1000 + i, 2000 + i]} for i in (3, 4)}}

        def tamper(n, body, payload):
            payload["results"] = payload["results"][:1]
        emitted, _, error = attempt(tampered(deals, tamper))
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(emitted.ids(), ["1", "2"])
        self.assertEqual(last_state(emitted)["bookmarks"]["deals"]["offset"], {"after": "2"})


class TestAssociationTypesOfOverlappingIds(AssociationsCase):

    A = {"category": "HUBSPOT_DEFINED", "typeId": 3, "label": None}
    B = {"category": "USER_DEFINED", "typeId": 9, "label": "Decision maker"}

    def test_types_of_the_batch_read_are_merged_into_the_listing_entry_without_repeats(self):
        collection = {"results": [{"id": "101", "type": "deal_to_contact"}], "paging": {"next": {"after": "x"}}}
        merged = with_remaining_associations(collection, [
            {"toObjectId": 101, "associationTypes": [self.A, self.B]},
            {"toObjectId": 101, "associationTypes": [self.B]},
            {"toObjectId": 102, "associationTypes": [self.A]}])
        self.assertEqual(merged, {"results": [
            {"id": "101", "type": "deal_to_contact", "associationTypes": [self.A, self.B]},
            {"id": "102", "type": None, "associationTypes": [self.A]}]})

    def test_the_listing_types_are_kept_and_extended(self):
        collection = {"results": [{"id": "7", "type": "deal_to_company", "associationTypes": [self.A]},
                                  {"id": "7", "type": "deal_to_company_unlabeled"}]}
        merged = with_remaining_associations(collection, [{"toObjectId": "7", "associationTypes": [self.A, self.B]}])
        self.assertEqual([(e["id"], e["type"]) for e in merged["results"]],
                         [("7", "deal_to_company"), ("7", "deal_to_company_unlabeled")])
        self.assertEqual(merged["results"][0]["associationTypes"], [self.A, self.B])
        self.assertNotIn("associationTypes", merged["results"][1])        # the id is not described twice

    def test_an_overlapping_id_without_types_stays_as_listed_and_the_input_is_not_modified(self):
        collection = {"results": [{"id": "101", "type": "deal_to_contact"}]}
        original = copy.deepcopy(collection)
        merged = with_remaining_associations(collection, [{"toObjectId": 101, "associationTypes": []},
                                                          {"toObjectId": 103}])
        self.assertEqual(collection, original)
        self.assertEqual(merged["results"], [{"id": "101", "type": "deal_to_contact"},
                                             {"id": "103", "type": None, "associationTypes": []}])

    def test_a_synced_deal_has_the_extra_type_on_the_listed_entry_and_the_id_once(self):
        def tamper(n, body, payload):
            for row in payload["results"]:
                for target in row["to"]:
                    if target["toObjectId"] == 101:
                        target["associationTypes"].append(self.B)
        api = tampered({1: {"contacts": [101, 102, 103]}}, tamper)
        record = attempt(api)[0].records[0]
        results = record["associations"]["contacts"]["results"]
        self.assertEqual([e["id"] for e in results], ["101", "102", "103"])
        self.assertEqual(results[0]["type"], "deal_to_contact")
        self.assertEqual(results[0]["associationTypes"], [self.A, self.B])
        self.assert_complete(record, api)


class TestDealStateMessages(AssociationsCase):

    def test_successful_sync_state_messages(self):
        api = FakeHubspot()
        emitted, new_state, error = attempt(api)
        self.assertIsNone(error)
        deals_states = [state["bookmarks"]["deals"] for state in emitted.states]
        offsets = [state.get("offset") for state in deals_states if state.get("offset")]
        self.assertEqual(offsets, [{"after": "2"}, {"after": "4"}])         # one per page that has a successor
        final = deals_states[-1]
        self.assertEqual(final, {"updatedAt": "2024-03-01T00:00:00.000000Z"})   # bookmark only
        self.assertEqual(emitted.states[-1], new_state)
        self.assertEqual(deals_states[0], {"current_sync_start": "2024-06-01T12:00:00.000000Z"})

    def test_the_cursor_of_a_page_is_stored_only_after_its_deals_are_written(self):
        api = FakeHubspot()
        emitted = attempt(api)[0]
        written = 0
        for message in emitted.messages:
            if isinstance(message, singer.RecordMessage):
                written += 1
            elif isinstance(message, singer.StateMessage):
                offset = message.value["bookmarks"]["deals"].get("offset")
                if offset:
                    self.assertGreaterEqual(written, int(offset["after"]))     # cursor 2 => deals 1 and 2 are out

    def test_the_final_state_has_the_bookmark_and_no_offset_or_sync_start(self):
        _, new_state, _ = attempt(FakeHubspot())
        self.assertEqual(new_state["bookmarks"]["deals"], {"updatedAt": "2024-03-01T00:00:00.000000Z"})

    def test_a_failure_while_reading_a_later_association_page_keeps_the_cursor_of_that_page(self):
        api = FakeHubspot()
        # page 1: list, read, 3 contacts requests, 1 companies = call 0..4 ; page 2: list(5) read(6) contacts(7) ...
        api.fail_at = 8
        emitted, _, error = attempt(api)
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(emitted.ids(), ["1", "2"])
        self.assertEqual(last_state(emitted)["bookmarks"]["deals"]["offset"], {"after": "2"})

    def test_a_failure_while_writing_a_deal_keeps_the_cursor_of_its_page(self):
        api = FakeHubspot()
        emitted, _, error = attempt(api, fail_record=3)             # the second deal of page 2
        self.assertIsInstance(error, OSError)
        self.assertEqual(emitted.ids(), ["1", "2", "3"])
        self.assertEqual(last_state(emitted)["bookmarks"]["deals"]["offset"], {"after": "2"})
        # the page is read again on resume: deal 3 repeats, deal 4 is not skipped
        resumed, _, error = attempt(FakeHubspot(), state=last_state(emitted), now=LATER)
        self.assertIsNone(error)
        self.assertEqual(resumed.ids(), ["3", "4", "5"])

    def test_resume_requests_the_stored_cursor_and_keeps_the_original_sync_start(self):
        interrupted = attempt(FakeHubspot(fail_at=8))[0]
        saved = last_state(interrupted)
        self.assertEqual(saved["bookmarks"]["deals"]["current_sync_start"], "2024-06-01T12:00:00.000000Z")
        api = FakeHubspot()
        resumed, new_state, error = attempt(api, state=saved, now=LATER)
        self.assertIsNone(error)
        self.assertEqual(api.of("list")[0]["after"], "2")
        self.assertEqual(resumed.ids(), ["3", "4", "5"])
        self.assertNotIn("current_sync_start", new_state["bookmarks"]["deals"])
        self.assertNotIn("offset", new_state["bookmarks"]["deals"])

    def test_the_bookmark_of_a_resumed_sync_is_not_moved_past_the_interrupted_start(self):
        """A deal changed after its page was read in the interrupted run must stay ahead of the bookmark."""
        updated = {3: "2030-01-01", 4: "2030-01-01", 5: "2030-01-01"}
        saved = last_state(attempt(FakeHubspot(updated=updated, fail_at=8))[0])
        _, new_state, error = attempt(FakeHubspot(updated=updated), state=saved, now=LATER)
        self.assertIsNone(error)
        # capped by the start of the interrupted run (June 1st), not by the start of the resumed one (June 3rd)
        self.assertEqual(new_state["bookmarks"]["deals"]["updatedAt"], "2024-06-01T12:00:00.000000Z")

    def test_a_stale_sync_start_is_ignored_when_there_is_no_cursor_to_resume(self):
        state = {"bookmarks": {"deals": {"current_sync_start": "2020-01-01T00:00:00.000000Z"}}}
        _, new_state, _ = attempt(FakeHubspot(), state=state)
        self.assertEqual(new_state["bookmarks"]["deals"], {"updatedAt": "2024-03-01T00:00:00.000000Z"})


class TestInterruptionAndResume(AssociationsCase):
    """An interruption at any point never loses a deal or an association; repeats are fine."""

    def resume_and_check(self, interrupted, resume_state=None):
        resume_state = last_state(interrupted) if resume_state is None else resume_state
        api = FakeHubspot()
        resumed, new_state, error = attempt(api, state=resume_state, now=LATER)
        self.assertIsNone(error)
        everything = interrupted.records + resumed.records
        self.assertEqual(sorted({r["id"] for r in everything}), ["1", "2", "3", "4", "5"])
        for record in everything:
            self.assert_complete(record, api)
        self.assertEqual(new_state["bookmarks"]["deals"], {"updatedAt": "2024-03-01T00:00:00.000000Z"})
        return api, resumed

    def test_every_api_call_can_fail(self):
        calls = len(self.clean_api().calls)
        self.assertGreater(calls, 10)
        for call in range(calls):
            with self.subTest(failing_call=call):
                interrupted, _, error = attempt(FakeHubspot(fail_at=call))
                self.assertIsInstance(error, RuntimeError)
                self.resume_and_check(interrupted)

    def test_every_record_write_can_fail(self):
        for record in range(5):
            with self.subTest(failing_record=record):
                interrupted, _, error = attempt(FakeHubspot(), fail_record=record)
                self.assertIsInstance(error, OSError)
                self.resume_and_check(interrupted)

    def test_a_failure_just_before_the_final_bookmark_is_written(self):
        interrupted, _, error = attempt(FakeHubspot(), fail_bookmark=True)
        self.assertIsInstance(error, OSError)
        state = last_state(interrupted)["bookmarks"]["deals"]
        self.assertNotIn("offset", state)                          # the listing was complete ...
        self.assertNotIn("updatedAt", state)                       # ... but the bookmark is not there yet
        _, resumed = self.resume_and_check(interrupted)
        self.assertEqual(resumed.ids(), ["1", "2", "3", "4", "5"])    # so everything is read again: repeats only

    def test_a_failure_during_the_listing_of_the_second_page(self):
        interrupted, _, error = attempt(FakeHubspot(fail_at=5))
        self.assertIsInstance(error, RuntimeError)
        self.assertEqual(interrupted.ids(), ["1", "2"])
        api, _ = self.resume_and_check(interrupted)
        self.assertEqual(api.of("list")[0]["after"], "2")

    def test_a_failure_during_an_association_page_of_the_first_deal(self):
        interrupted, _, _ = attempt(FakeHubspot(fail_at=3))
        self.assertEqual(interrupted.records, [])
        self.assertNotIn("offset", last_state(interrupted)["bookmarks"]["deals"])
        self.resume_and_check(interrupted)

    def test_a_second_interruption_of_a_resumed_sync(self):
        first, _, _ = attempt(FakeHubspot(fail_at=8))
        second, _, error = attempt(FakeHubspot(fail_at=3), state=last_state(first), now=LATER)
        self.assertIsInstance(error, RuntimeError)
        api = FakeHubspot()
        resumed, _, error = attempt(api, state=last_state(second), now=LATER)
        self.assertIsNone(error)
        everything = first.records + second.records + resumed.records
        self.assertEqual(sorted({r["id"] for r in everything}), ["1", "2", "3", "4", "5"])

    @staticmethod
    def clean_api():
        api = FakeHubspot()
        attempt(api)
        return api


class TestSelectedFields(AssociationsCase):

    def test_a_deselected_property_is_not_emitted_but_the_others_are(self):
        emitted, _, _ = attempt(FakeHubspot(), entry=with_selection(deals_entry(), dealname=False))
        for record in emitted.records:
            self.assertNotIn("dealname", record["properties"])
            self.assertIn("hs_v2_date_entered_stage1", record["properties"])

    def test_the_history_of_a_deselected_property_is_neither_requested_nor_emitted(self):
        api = FakeHubspot()
        emitted, _, _ = attempt(api, entry=with_selection(deals_entry(), history_dealname=False))
        self.assertEqual(api.of("read")[0]["propertiesWithHistory"], ["hs_v2_date_entered_stage1"])
        for record in emitted.records:
            self.assertEqual(list(record["propertiesWithHistory"]), ["hs_v2_date_entered_stage1"])
            self.assertIn("dealname", record["properties"])

    def test_the_history_is_not_requested_at_all_when_every_history_is_deselected(self):
        api = FakeHubspot()
        entry = with_selection(deals_entry(), history_dealname=False, history_hs_v2_date_entered_stage1=False)
        emitted, _, _ = attempt(api, entry=entry)
        self.assertNotIn("propertiesWithHistory", api.of("read")[0])
        self.assertFalse([r for r in emitted.records if r.get("propertiesWithHistory")])

    def test_the_whole_history_deselected_is_not_requested_or_emitted(self):
        api = FakeHubspot()
        emitted, _, _ = attempt(api, entry=deals_entry(deselected=["propertiesWithHistory"]))
        self.assertNotIn("propertiesWithHistory", api.of("read")[0])
        self.assertFalse([r for r in emitted.records if "propertiesWithHistory" in r])

    def test_everything_is_emitted_by_default_with_the_automatic_fields(self):
        record = attempt(FakeHubspot())[0].records[0]
        for field in ("id", "createdAt", "updatedAt", "archived", "properties", "propertiesWithHistory", "associations"):
            self.assertIn(field, record)
        self.assertEqual(Deals.key_properties, ["id"])
        self.assertEqual(Deals.replication_keys, ["updatedAt"])

    def test_the_wanted_association_types_come_from_the_catalog_metadata(self):
        entry = with_selection(deals_entry(), contacts=False)
        stream = Deals(Client(make_config()), entry)
        self.assertEqual(stream.wanted_association_types(), ("companies", "deals"))
        self.assertEqual(metadata.to_map(entry["metadata"])[("properties", "associations")]["selected"], True)
        self.assertEqual(Deals(Client(make_config()), deals_entry(deselected=["associations"])).wanted_association_types(), ())


class TestOfflineDiscoveryAndSync(AssociationsCase):
    """discover -> catalog -> deals-only sync -> STATE -> resume, through the real catalog generation and `do_sync`."""

    PROPERTIES = [{"name": "dealname", "type": "string"}, {"name": "hs_v2_date_entered_stage1", "type": "datetime"}]

    def discover_catalog(self):
        def request(url, params=None):  # pylint: disable=unused-argument
            if "/crm/properties/" in url:
                return api_response({"results": self.PROPERTIES})
            if "crm-object-schemas" in url:
                return api_response({"results": []})
            return api_response({})

        with patch.object(Client, "request", side_effect=request), \
                patch.object(Client, "post_search_endpoint", return_value=api_response({})):
            return discover_module.discover_schemas(Client(make_config()))

    @staticmethod
    def deals_only(catalog, **selected):
        catalog = json.loads(json.dumps(catalog))                     # a catalog file round trip
        for entry in catalog["streams"]:
            mdata = metadata.to_map(entry["metadata"])
            mdata = metadata.write(mdata, (), "selected", entry["tap_stream_id"] == "deals")
            if entry["tap_stream_id"] == "deals":
                # what a catalog selection tool writes: every field of the stream explicitly selected
                for field in entry["schema"]["properties"]:
                    mdata = metadata.write(mdata, ("properties", field), "selected", True)
                for name, value in selected.items():
                    mdata = metadata.write(mdata, ("properties", "associations", "properties", name), "selected", value)
            entry["metadata"] = metadata.to_list(mdata)
        return catalog

    def sync(self, catalog, api, state=None, now=NOW):
        """Run `do_sync`; what was written before an error is kept in the result (`error`)."""
        out = io.StringIO()
        client = Client(make_config())
        error = None
        with frozen_now(now), fake_api(request=api.get, post=api.post), \
                patch("tap_hubspot.streams.abstracts.load_schema", side_effect=lambda stream_id, _client=None: next(
                    copy.deepcopy(e["schema"]) for e in catalog["streams"] if e["tap_stream_id"] == stream_id)), \
                patch("tap_hubspot.sync.generate_custom_streams", return_value=[]), \
                contextlib.redirect_stdout(out):
            try:
                do_sync(copy.deepcopy(state or {}), catalog, client)
            except RuntimeError as exc:
                error = exc
        emitted = Emitted(out.getvalue())
        emitted.error = error
        return emitted

    def test_the_discovered_deals_stream(self):
        catalog = self.discover_catalog()
        entry = next(e for e in catalog["streams"] if e["tap_stream_id"] == "deals")
        mdata = metadata.to_map(entry["metadata"])
        self.assertEqual(metadata.get(mdata, (), "table-key-properties"), ["id"])
        self.assertEqual(metadata.get(mdata, (), "forced-replication-method"), "INCREMENTAL")
        self.assertEqual(metadata.get(mdata, (), "valid-replication-keys"), ["updatedAt"])
        for field in ("id", "updatedAt"):
            self.assertEqual(metadata.get(mdata, ("properties", field), "inclusion"), "automatic")
        properties = entry["schema"]["properties"]
        for name in ("dealname", "hs_v2_date_entered_stage1"):
            self.assertIn(name, properties["properties"]["properties"])
            self.assertIn(name, properties["propertiesWithHistory"]["properties"])
        self.assertEqual(set(properties["associations"]["properties"]), {"contacts", "companies", "deals"})
        loaded = singer.catalog.Catalog.from_dict(json.loads(json.dumps(catalog)))
        self.assertIn("deals", [stream.tap_stream_id for stream in loaded.streams])

    def test_a_deals_only_sync_emits_valid_singer_messages_and_resumable_state(self):
        catalog = self.deals_only(self.discover_catalog())
        api = FakeHubspot()
        emitted = self.sync(catalog, api)
        self.assertEqual({schema.stream for schema in emitted.schemas}, {"deals"})
        self.assertEqual(emitted.ids(), ["1", "2", "3", "4", "5"])
        for record in emitted.records:
            self.assert_complete(record, api)
            self.assertEqual(list(record["propertiesWithHistory"]), ["dealname", "hs_v2_date_entered_stage1"])
        for state in emitted.states:
            json.dumps(state)
        self.assertEqual(emitted.states[-1]["bookmarks"]["deals"], {"updatedAt": "2024-03-01T00:00:00.000000Z"})
        self.assertNotIn("offset", emitted.states[-1]["bookmarks"]["deals"])
        schema = emitted.schemas[0]
        self.assertEqual((schema.key_properties, schema.bookmark_properties), (["id"], ["updatedAt"]))

    def test_association_types_are_deselected_independently_in_the_catalog(self):
        catalog = self.deals_only(self.discover_catalog(), contacts=False)
        api = FakeHubspot()
        emitted = self.sync(catalog, api)
        self.assertEqual(api.of("list")[0]["associations"], "companies,deals")
        self.assertEqual(api.of("associations:contacts"), [])
        self.assertTrue(emitted.records)
        for record in emitted.records:
            self.assertNotIn("contacts", record.get("associations", {}))

    def test_resume_from_the_emitted_state(self):
        catalog = self.deals_only(self.discover_catalog())
        interrupted = self.sync(catalog, FakeHubspot(fail_at=8))
        self.assertIsInstance(interrupted.error, RuntimeError)
        saved = last_state(interrupted)
        self.assertEqual(saved["bookmarks"]["deals"]["offset"], {"after": "2"})
        resumed = self.sync(catalog, FakeHubspot(), state=saved, now=LATER)
        self.assertIsNone(resumed.error)
        self.assertEqual(sorted(set(interrupted.ids() + resumed.ids())), ["1", "2", "3", "4", "5"])
        self.assertEqual(resumed.states[-1]["bookmarks"]["deals"], {"updatedAt": "2024-03-01T00:00:00.000000Z"})
        self.assertIsNone(resumed.states[-1]["currently_syncing"])


if __name__ == "__main__":
    unittest.main()
