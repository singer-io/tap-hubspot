"""companies and deals: the objects API output (cursor-paged list + batch read with property history)."""
import unittest

from singer import utils

from tap_hubspot.client import Client, get_url
from tap_hubspot.schema import get_abs_path, history_schema
from tap_hubspot.streams.companies import Companies
from tap_hubspot.streams.crm_history import BATCH_SIZE
from tap_hubspot.streams.deals import Deals, is_paged, unique_associations
from helpers import (STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas, frozen_now,
                     make_config, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"
PROPERTY_NAMES = ["industry", "name"]
LEGACY_FIELDS = ("portalId", "companyId", "dealId", "isDeleted", "properties_versions", "associatedVids")


def iso(day):
    return f"{day}T00:00:00.000Z"


def out(day):
    """How the transformer writes a date-time."""
    return f"{day}T00:00:00.000000Z"


def static(stream_id):
    return utils.load_json(get_abs_path(f"schemas/{stream_id}.json"))["properties"]


def listed(object_id, updated="2024-03-01", associations=None):
    """One result of the listing: what the API returns without `properties`."""
    row = {"id": str(object_id), "createdAt": iso("2024-01-02"), "archived": False,
           "properties": {"hs_object_id": str(object_id)}}
    if updated:
        row["updatedAt"] = iso(updated)
    if associations is not None:
        row["associations"] = associations
    return row


def page(rows, after=None):
    body = {"results": list(rows)}
    if after is not None:
        body["paging"] = {"next": {"after": str(after), "link": "https://api.hubapi.com/ignored"}}
    return body


def entry_of(value, day="2024-03-01", source="CRM_UI", source_id="user-1"):
    """One `ValueWithTimestamp` of `propertiesWithHistory`."""
    return {"value": value, "timestamp": iso(day), "sourceType": source, "sourceId": source_id,
            "sourceLabel": "label", "updatedByUserId": 7}


def read(object_id, properties=None, history=None, updated="2024-03-01", **extra):
    """One result of the batch read, as `SimplePublicObject`."""
    properties = {"name": "Acme", "industry": "Software"} if properties is None else properties
    body = {"id": str(object_id), "createdAt": iso("2024-01-02"), "updatedAt": iso(updated), "archived": False,
            "properties": properties,
            "propertiesWithHistory": {name: [entry_of(value)] for name, value in properties.items()}
            if history is None else history,
            "objectWriteTraceId": "internal-trace"}
    body.update(extra)
    return body


def batch(*results, **extra):
    return {"status": "COMPLETE", "results": list(results), **extra}


def entry_for(stream_id, key, names=PROPERTY_NAMES, deselected=(), **kwargs):
    """A catalog entry with the real static schema of the stream and the dynamic property schemas."""
    properties = dict(static(stream_id))
    properties["properties"] = {"type": ["null", "object"], "properties": {name: STRING for name in names}}
    properties["propertiesWithHistory"] = {"type": ["null", "object"],
                                           "properties": {name: history_schema() for name in names}}
    return catalog_entry(stream_id, properties, key_properties=(key,), replication_key="updatedAt",
                         deselected=deselected, **kwargs)


# ------------------------------------------------------------------------------------------------ companies
def companies_entry(**kwargs):
    return entry_for("companies", "id", **kwargs)


class CompaniesCase(unittest.TestCase):

    def run_companies(self, listings, reads=(), state=None, entry=None):
        entry = entry or companies_entry()
        get, post = Script(*listings), Script(*reads)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=get, post=post):
            new_state = run_stream("companies", {} if state is None else state, entry)
        return new_state, output, get, post


class TestCompaniesOutput(CompaniesCase):

    def test_listing_request(self):
        _, _, get, post = self.run_companies([page([])])
        self.assertEqual(get.urls, [get_url("companies_all")])
        self.assertEqual(get.params[0], {"limit": 100})
        self.assertEqual(post.calls, [])                      # nothing listed: nothing to read

    def test_changed_companies_are_batch_read_with_their_history(self):
        _, _, _, post = self.run_companies([page([listed(21), listed(22)])], [batch(read(21), read(22))])
        self.assertEqual(post.urls, [get_url("companies_batch_read")])
        self.assertEqual(post.bodies, [{"inputs": [{"id": "21"}, {"id": "22"}], "properties": PROPERTY_NAMES,
                                        "propertiesWithHistory": PROPERTY_NAMES}])

    def test_the_object_is_emitted_as_the_api_returns_it(self):
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(read(21))])
        record = output.of("companies")[0]
        self.assertEqual(record, {
            "id": "21", "createdAt": out("2024-01-02"), "updatedAt": out("2024-03-01"), "archived": False,
            "properties": {"name": "Acme", "industry": "Software"},
            "propertiesWithHistory": {
                "name": [{"value": "Acme", "timestamp": out("2024-03-01"), "sourceType": "CRM_UI",
                          "sourceId": "user-1", "sourceLabel": "label", "updatedByUserId": 7}],
                "industry": [{"value": "Software", "timestamp": out("2024-03-01"), "sourceType": "CRM_UI",
                              "sourceId": "user-1", "sourceLabel": "label", "updatedByUserId": 7}]}})

    def test_nothing_of_the_legacy_contract_is_emitted(self):
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(read(21))])
        record = output.of("companies")[0]
        for field in LEGACY_FIELDS + ("property_name", "objectWriteTraceId", "status"):
            self.assertNotIn(field, record)

    def test_property_names_are_the_keys_of_the_history_and_every_version_is_kept_in_the_order_returned(self):
        versions = {"name": [entry_of("Acme Corp", "2024-03-01", "API", "app-1"), entry_of("Acme", "2024-01-01")]}
        _, output, _, _ = self.run_companies([page([listed(21)])],
                                             [batch(read(21, {"name": "Acme Corp"}, history=versions))])
        history = output.of("companies")[0]["propertiesWithHistory"]
        self.assertEqual(list(history), ["name"])
        self.assertEqual([(v["value"], v["sourceType"], v["sourceId"]) for v in history["name"]],
                         [("Acme Corp", "API", "app-1"), ("Acme", "CRM_UI", "user-1")])

    def test_optional_fields_that_are_not_returned_are_not_made_up(self):
        bare = {"id": "21", "createdAt": iso("2024-01-02"), "updatedAt": iso("2024-03-01"),
                "properties": {"name": "Acme"}}
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(bare)])
        self.assertEqual(output.of("companies")[0], {"id": "21", "createdAt": out("2024-01-02"),
                                                     "updatedAt": out("2024-03-01"), "properties": {"name": "Acme"}})

    def test_a_property_without_a_value_or_history_is_as_the_api_returns_it(self):
        _, output, _, _ = self.run_companies([page([listed(21)])],
                                             [batch(read(21, {"name": None, "industry": "x"},
                                                        history={"industry": [entry_of("x")]}))])
        record = output.of("companies")[0]
        self.assertEqual(record["properties"], {"name": None, "industry": "x"})
        self.assertEqual(list(record["propertiesWithHistory"]), ["industry"])

    def test_an_archived_company_keeps_its_archive_metadata(self):
        archived = read(21, archived=True, archivedAt=iso("2024-04-01"), url="https://app.hubspot.com/c/21")
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(archived)])
        record = output.of("companies")[0]
        self.assertIs(record["archived"], True)
        self.assertEqual(record["archivedAt"], out("2024-04-01"))
        self.assertEqual(record["url"], "https://app.hubspot.com/c/21")

    def test_every_property_is_read_whatever_is_selected(self):
        entry = companies_entry(names=["industry", "name", "domain"], deselected=["properties"])
        _, _, _, post = self.run_companies([page([listed(21)])], [batch(read(21))], entry=entry)
        self.assertEqual(post.bodies[0]["properties"], ["domain", "industry", "name"])

    def test_the_history_is_not_requested_when_the_catalog_deselects_it(self):
        entry = companies_entry(deselected=["propertiesWithHistory"])
        _, output, _, post = self.run_companies([page([listed(21)])], [batch(read(21))], entry=entry)
        self.assertNotIn("propertiesWithHistory", post.bodies[0])
        self.assertEqual(post.bodies[0]["properties"], PROPERTY_NAMES)
        self.assertNotIn("propertiesWithHistory", output.of("companies")[0])

    def test_records_follow_the_order_of_the_listing_even_when_the_batch_is_answered_in_another_order(self):
        _, output, _, _ = self.run_companies([page([listed(21), listed(22)])], [batch(read(22), read(21))])
        self.assertEqual([r["id"] for r in output.of("companies")], ["21", "22"])

    def test_large_pages_are_read_in_batches_of_the_history_limit(self):
        ids = list(range(1, BATCH_SIZE * 2 + 21))
        reads = [batch(*[read(i) for i in ids[start:start + BATCH_SIZE]]) for start in range(0, len(ids), BATCH_SIZE)]
        _, output, _, post = self.run_companies([page([listed(i) for i in ids])], reads)
        self.assertEqual([len(body["inputs"]) for body in post.bodies], [50, 50, 20])
        self.assertEqual(output.count("companies"), len(ids))


class TestCompaniesKeysAndState(CompaniesCase):

    def test_schema_message_primary_key_and_replication_key(self):
        _, output, _, _ = self.run_companies([page([])])
        self.assertEqual(output.schemas, [("companies", ["id"], ["updatedAt"], None)])

    def test_alias(self):
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(read(21))],
                                             entry=companies_entry(alias="hubspot_companies"))
        self.assertEqual(output.count("hubspot_companies"), 1)

    def test_cursor_paging_and_in_flight_state(self):
        state, output, get, _ = self.run_companies(
            [page([listed(21)], after=22), page([listed(22)])], [batch(read(21)), batch(read(22))])
        self.assertEqual([p.get("after") for p in get.params], [None, "22"])
        self.assertIn({"after": "22"}, [s["bookmarks"]["companies"].get("offset") for s in output.states])
        self.assertNotIn("offset", state["bookmarks"]["companies"])               # cleared at the end
        self.assertEqual([r["id"] for r in output.of("companies")], ["21", "22"])

    def test_a_saved_cursor_resumes_the_listing(self):
        state = {"bookmarks": {"companies": {"offset": {"after": "55"}}}}
        _, _, get, _ = self.run_companies([page([])], state=state)
        self.assertEqual(get.params[0]["after"], "55")

    def test_an_in_flight_offset_of_the_legacy_endpoint_is_not_used_as_a_cursor(self):
        state = {"bookmarks": {"companies": {"offset": {"offset": 55}}}}
        new_state, _, get, _ = self.run_companies([page([])], state=state)
        self.assertNotIn("after", get.params[0])
        self.assertNotIn("offset", new_state["bookmarks"]["companies"])           # cleared once the listing is done

    def test_records_not_updated_since_the_bookmark_are_skipped_without_a_batch_read(self):
        state = {"bookmarks": {"companies": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        rows = [listed(21, updated="2024-01-15"), listed(22, updated="2024-03-01")]
        new_state, output, _, post = self.run_companies([page(rows)], [batch(read(22))], state=state)
        self.assertEqual([r["id"] for r in output.of("companies")], ["22"])
        self.assertEqual(post.bodies[0]["inputs"], [{"id": "22"}])
        self.assertEqual(bookmark(new_state, "companies", "updatedAt"), out("2024-03-01"))

    def test_a_record_updated_exactly_at_the_bookmark_is_read_again(self):
        state = {"bookmarks": {"companies": {"updatedAt": out("2024-02-01")}}}
        _, output, _, _ = self.run_companies([page([listed(21, updated="2024-02-01")])], [batch(read(21))], state=state)
        self.assertEqual(output.count("companies"), 1)

    def test_a_company_without_updated_at_is_always_synced(self):
        state = {"bookmarks": {"companies": {"updatedAt": out("2024-02-01")}}}
        _, output, _, _ = self.run_companies([page([listed(21, updated=None)])], [batch(read(21))], state=state)
        self.assertEqual(output.count("companies"), 1)

    def test_the_bookmark_of_the_previous_replication_key_is_used_until_there_is_one_for_updated_at(self):
        state = {"bookmarks": {"companies": {"property_hs_lastmodifieddate": "2024-02-15T00:00:00.000000Z"}}}
        new_state, output, _, _ = self.run_companies([page([listed(21, updated="2024-02-01")])], state=state)
        self.assertEqual(output.count("companies"), 0)
        self.assertEqual(bookmark(new_state, "companies", "updatedAt"), out("2024-02-15"))   # carried on, never rewound

    def test_the_new_bookmark_wins_over_the_previous_one(self):
        state = {"bookmarks": {"companies": {"updatedAt": out("2024-03-10"),
                                             "property_hs_lastmodifieddate": out("2024-01-01")}}}
        _, output, _, _ = self.run_companies([page([listed(21, updated="2024-03-05")])], state=state)
        self.assertEqual(output.count("companies"), 0)

    def test_bookmark_is_capped_by_the_sync_start_and_current_sync_start_is_cleared(self):
        new_state, output, _, _ = self.run_companies([page([listed(21, updated="2030-01-01")])],
                                                     [batch(read(21, updated="2030-01-01"))])
        self.assertEqual(bookmark(new_state, "companies", "updatedAt"), FRESH)
        self.assertIsNone(bookmark(new_state, "companies", "current_sync_start"))
        started = [s["bookmarks"]["companies"].get("current_sync_start") for s in output.states]
        self.assertEqual(started[0], FRESH)                 # written before the first record is read

    def test_a_stored_current_sync_start_is_kept_across_an_interrupted_run(self):
        state = {"bookmarks": {"companies": {"current_sync_start": "2024-05-20T00:00:00.000000Z"}}}
        new_state, _, _, _ = self.run_companies([page([listed(21, updated="2030-01-01")])], [batch(read(21))],
                                                state=state)
        self.assertEqual(bookmark(new_state, "companies", "updatedAt"), "2024-05-20T00:00:00.000000Z")

    def test_unexpected_listing_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_companies([{"unexpected": []}])
        self.assertIn("Unexpected API response: results not in", str(ctx.exception))


class TestBatchReadErrors(CompaniesCase):

    def run_one(self, response):
        return self.run_companies([page([listed(21), listed(22)])], [response])

    def test_a_company_deleted_since_the_listing_is_skipped(self):
        response = batch(read(22), numErrors=1, errors=[{"category": "OBJECT_NOT_FOUND", "context": {"ids": ["21"]}}])
        _, output, _, _ = self.run_one(response)
        self.assertEqual([r["id"] for r in output.of("companies")], ["22"])

    def test_any_other_error_fails_the_sync_without_leaking_ids(self):
        response = batch(read(22), numErrors=1, errors=[{"category": "MISSING_SCOPES", "context": {"ids": ["999888"]}}])
        with self.assertRaises(RuntimeError) as ctx:
            self.run_one(response)
        self.assertIn("MISSING_SCOPES", str(ctx.exception))
        self.assertNotIn("999888", str(ctx.exception))

    def test_errors_without_detail_fail_the_sync(self):
        with self.assertRaises(RuntimeError):
            self.run_one(batch(read(22), numErrors=1))

    def test_an_unfinished_batch_fails_the_sync(self):
        for status in ("PENDING", "PROCESSING", "CANCELED"):
            with self.subTest(status=status), self.assertRaises(RuntimeError):
                self.run_one({"status": status, "results": []})

    def test_a_response_without_results_fails_the_sync(self):
        with self.assertRaises(RuntimeError):
            self.run_one({"status": "COMPLETE"})

    def test_a_response_made_only_of_not_found_errors_is_fine(self):
        response = {"status": "COMPLETE", "numErrors": 2,
                    "errors": [{"category": "OBJECT_NOT_FOUND"}, {"category": "OBJECT_NOT_FOUND"}]}
        _, output, _, _ = self.run_one(response)
        self.assertEqual(output.count("companies"), 0)


def stream_of(stream_class, entry):
    return stream_class(Client(make_config()), entry)


class TestCheckBatchResponse(unittest.TestCase):
    """`CrmHistoryStream.check_batch_response` for both streams that use it."""

    STREAMS = (("companies", Companies, companies_entry), ("deals", Deals, lambda: entry_for("deals", "id")))

    def check(self, response, **kwargs):
        for name, stream_class, entry in self.STREAMS:
            with self.subTest(stream=name):
                yield stream_of(stream_class, entry()), response, kwargs

    def assert_fails(self, response, *texts, **kwargs):
        for stream, body, options in self.check(response, **kwargs):
            with self.assertRaises(RuntimeError) as ctx:
                stream.check_batch_response(body, **options)
            for text in texts:
                self.assertIn(text, str(ctx.exception))
            self.assertNotIn("secret-id", str(ctx.exception))

    def assert_passes(self, response, **kwargs):
        for stream, body, options in self.check(response, **kwargs):
            stream.check_batch_response(body, **options)

    def test_complete_responses_pass(self):
        self.assert_passes({"status": "COMPLETE", "results": []})
        self.assert_passes({"results": [{"id": "1"}]})
        self.assert_passes({"status": "COMPLETE", "results": [], "numErrors": 0, "errors": []})

    def test_only_object_not_found_errors_are_tolerated(self):
        self.assert_passes({"status": "COMPLETE", "results": [], "numErrors": 2,
                            "errors": [{"category": "OBJECT_NOT_FOUND"}, {"category": "OBJECT_NOT_FOUND"}]})

    def test_a_tolerated_error_names_the_records_it_counts(self):
        """One error may name several records, and numErrors then counts the records."""
        self.assert_passes({"status": "COMPLETE", "results": [], "numErrors": 3, "errors": [
            {"category": "OBJECT_NOT_FOUND", "context": {"ids": ["secret-id-1", "secret-id-2", "secret-id-3"]}}]})

    def test_unexpected_categories_fail_and_are_named_without_their_context(self):
        for category in ("MISSING_SCOPES", "VALIDATION_ERROR", "RATE_LIMITS", "INTERNAL_ERROR", "object_not_found"):
            with self.subTest(category=category):
                self.assert_fails({"status": "COMPLETE", "results": [], "numErrors": 1, "errors": [
                    {"category": category, "context": {"ids": ["secret-id"]}}]}, category, "unexpected categories")

    def test_a_tolerated_error_next_to_an_unexpected_one_fails(self):
        self.assert_fails({"results": [], "numErrors": 2, "errors": [
            {"category": "OBJECT_NOT_FOUND"}, {"category": "MISSING_SCOPES"}]}, "MISSING_SCOPES", "2 error(s) announced")

    def test_the_tolerated_categories_can_be_narrowed_by_the_caller(self):
        self.assert_fails({"results": [], "numErrors": 1, "errors": [{"category": "OBJECT_NOT_FOUND"}]},
                          "OBJECT_NOT_FOUND", tolerated=())

    def test_num_errors_greater_than_the_reported_errors_fails(self):
        self.assert_fails({"status": "COMPLETE", "results": [], "numErrors": 2,
                           "errors": [{"category": "OBJECT_NOT_FOUND"}]}, "2 error(s) announced, 1 detailed")
        self.assert_fails({"status": "COMPLETE", "results": [{"id": "1"}], "numErrors": 3}, "3 error(s) announced, 0 detailed")

    def test_num_errors_smaller_than_the_reported_errors_is_not_a_loss(self):
        self.assert_passes({"results": [], "numErrors": 1,
                            "errors": [{"category": "OBJECT_NOT_FOUND"}, {"category": "OBJECT_NOT_FOUND"}]})

    def test_malformed_error_details_fail(self):
        for name, errors in [("not a list", {"category": "OBJECT_NOT_FOUND"}), ("a string", "OBJECT_NOT_FOUND"),
                             ("entry is a string", ["OBJECT_NOT_FOUND"]), ("entry is null", [None]),
                             ("no category", [{"message": "boom"}]), ("null category", [{"category": None}])]:
            with self.subTest(name):
                self.assert_fails({"status": "COMPLETE", "results": [], "numErrors": 1, "errors": errors})

    def test_a_malformed_num_errors_fails(self):
        for value in ("1", 1.5, True, -1, [1]):
            with self.subTest(value=value):
                self.assert_fails({"status": "COMPLETE", "results": [], "numErrors": value}, "numErrors")

    def test_unfinished_statuses_fail_even_with_results(self):
        for status in ("PENDING", "PROCESSING", "CANCELED"):
            with self.subTest(status=status):
                self.assert_fails({"status": status, "results": [{"id": "1"}]}, "did not complete", status)

    def test_a_response_without_results_or_with_other_results_fails(self):
        self.assert_fails({"status": "COMPLETE"}, "results not in")
        self.assert_fails({"status": "COMPLETE", "results": {"id": "1"}}, "results is a dict")
        self.assert_fails([], "Unexpected API response")
        self.assert_fails(None, "Unexpected API response")

    def test_errors_without_results_are_fine_when_all_are_tolerated(self):
        self.assert_passes({"status": "COMPLETE", "numErrors": 1, "errors": [{"category": "OBJECT_NOT_FOUND"}]})


# ------------------------------------------------------------------------------------------------ deals
def deals_entry(**kwargs):
    return entry_for("deals", "id", names=["dealname", "hs_v2_date_entered_stage1"], **kwargs)


def deal(object_id, **kwargs):
    properties = {"dealname": "Big deal", "hs_v2_date_entered_stage1": iso("2024-02-01")}
    return read(object_id, properties, **kwargs)


def related(*pairs, after=None):
    """`CollectionResponseAssociatedId`: `results` of `{id, type}`, and `paging` when there are more."""
    collection = {"results": [{"id": str(i), "type": t} for i, t in pairs]}
    if after is not None:
        collection["paging"] = {"next": {"after": str(after), "link": "https://api.hubapi.com/ignored"}}
    return collection


class DealsCase(unittest.TestCase):

    def run_deals(self, listings, reads=(), state=None, entry=None):
        entry = entry or deals_entry()
        get, post = Script(*listings), Script(*reads)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=get, post=post):
            new_state = run_stream("deals", {} if state is None else state, entry)
        return new_state, output, get, post


class TestDealsOutput(DealsCase):

    def test_listing_request(self):
        _, _, get, _ = self.run_deals([page([])])
        self.assertEqual(get.urls, [get_url("deals_all")])
        self.assertEqual(get.params[0], {"limit": 100, "associations": "contacts,companies,deals"})

    def test_associations_are_requested_only_when_selected(self):
        _, _, get, _ = self.run_deals([page([])], entry=deals_entry(deselected=["associations"]))
        self.assertEqual(get.params[0], {"limit": 100})

    def test_changed_deals_are_batch_read_with_their_history(self):
        _, _, _, post = self.run_deals([page([listed(11)])], [batch(deal(11))])
        self.assertEqual(post.urls, [get_url("deals_v3_batch_read")])
        names = ["dealname", "hs_v2_date_entered_stage1"]
        self.assertEqual(post.bodies, [{"inputs": [{"id": "11"}], "properties": names, "propertiesWithHistory": names}])

    def test_the_object_is_emitted_as_the_api_returns_it(self):
        _, output, _, _ = self.run_deals([page([listed(11)])], [batch(deal(11))])
        record = output.of("deals")[0]
        self.assertEqual(record["id"], "11")
        self.assertEqual((record["createdAt"], record["updatedAt"], record["archived"]),
                         (out("2024-01-02"), out("2024-03-01"), False))
        self.assertEqual(record["properties"], {"dealname": "Big deal", "hs_v2_date_entered_stage1": iso("2024-02-01")})
        self.assertEqual(list(record["propertiesWithHistory"]), ["dealname", "hs_v2_date_entered_stage1"])
        self.assertEqual(record["propertiesWithHistory"]["dealname"][0]["sourceType"], "CRM_UI")
        for field in LEGACY_FIELDS + ("property_dealname", "objectWriteTraceId"):
            self.assertNotIn(field, record)
        self.assertNotIn("associations", record)                  # the batch read has none and none were listed

    def test_an_archived_deal_keeps_its_archive_metadata(self):
        archived = deal(11, archived=True, archivedAt=iso("2024-04-01"))
        _, output, _, _ = self.run_deals([page([listed(11)])], [batch(archived)])
        record = output.of("deals")[0]
        self.assertIs(record["archived"], True)
        self.assertEqual(record["archivedAt"], out("2024-04-01"))

    def test_missing_optional_fields_are_not_made_up(self):
        bare = {"id": "11", "createdAt": iso("2024-01-02"), "updatedAt": iso("2024-03-01"), "properties": {}}
        _, output, _, _ = self.run_deals([page([listed(11)])], [batch(bare)])
        self.assertEqual(output.of("deals")[0], {"id": "11", "createdAt": out("2024-01-02"),
                                                 "updatedAt": out("2024-03-01"), "properties": {}})

    def test_the_history_is_not_requested_when_the_catalog_deselects_it(self):
        _, output, _, post = self.run_deals([page([listed(11)])], [batch(deal(11))],
                                            entry=deals_entry(deselected=["propertiesWithHistory"]))
        self.assertNotIn("propertiesWithHistory", post.bodies[0])
        self.assertNotIn("propertiesWithHistory", output.of("deals")[0])


class TestDealsAssociations(DealsCase):
    """`associations` come from the listing (the batch read cannot return them) and keep the API structure."""

    def sync_with(self, associations, entry=None):
        _, output, get, post = self.run_deals([page([listed(11, associations=associations)])], [batch(deal(11))],
                                              entry=entry)
        return output.of("deals")[0].get("associations"), get, post

    def test_the_nested_structure_is_kept(self):
        found, _, _ = self.sync_with({"contacts": related((5, "deal_to_contact"), (6, "deal_to_contact")),
                                      "companies": related((7, "deal_to_company"))})
        self.assertEqual(found, {"contacts": {"results": [{"id": "5", "type": "deal_to_contact"},
                                                          {"id": "6", "type": "deal_to_contact"}]},
                                 "companies": {"results": [{"id": "7", "type": "deal_to_company"}]}})

    def test_an_entry_listed_twice_for_the_same_object_type_is_written_once(self):
        found, _, _ = self.sync_with({"companies": related((7, "deal_to_company"), (8, "deal_to_company"),
                                                           (7, "deal_to_company"))})
        self.assertEqual(found["companies"]["results"],
                         [{"id": "7", "type": "deal_to_company"}, {"id": "8", "type": "deal_to_company"}])

    def test_the_same_company_with_different_association_types_is_not_collapsed(self):
        """E.g. the primary association and the unlabeled one of the same company: two relationships."""
        found, _, _ = self.sync_with({"companies": related((7, "deal_to_company"), (7, "deal_to_company_unlabeled"))})
        self.assertEqual(found["companies"]["results"], [{"id": "7", "type": "deal_to_company"},
                                                         {"id": "7", "type": "deal_to_company_unlabeled"}])

    def test_the_same_id_under_different_object_types_is_not_collapsed(self):
        found, _, _ = self.sync_with({"contacts": related((7, "deal_to_contact")),
                                      "companies": related((7, "deal_to_company"))})
        self.assertEqual(found["contacts"]["results"], [{"id": "7", "type": "deal_to_contact"}])
        self.assertEqual(found["companies"]["results"], [{"id": "7", "type": "deal_to_company"}])

    def test_a_collection_with_more_pages_is_completed_before_the_deal_is_written(self):
        """The first page of the listing is never what is written when HubSpot reports a next page."""
        associations = {"contacts": related((5, "deal_to_contact"), after="6")}
        batch_read = {"status": "COMPLETE", "results": [
            {"from": {"id": "11"}, "to": [{"toObjectId": 5, "associationTypes": []},
                                          {"toObjectId": 6, "associationTypes": []}]}]}
        _, output, get, post = self.run_deals([page([listed(11, associations=associations)])],
                                              [batch(deal(11)), batch_read])
        found = output.of("deals")[0]["associations"]["contacts"]
        self.assertEqual([entry["id"] for entry in found["results"]], ["5", "6"])
        self.assertNotIn("paging", found)                       # nothing is left to page
        self.assertEqual(len(get.calls), 1)
        self.assertEqual(post.urls, [get_url("deals_v3_batch_read"),
                                     get_url("deals_associations_batch_read", to_object_type="contact")])

    def test_deals_without_associations_have_none(self):
        found, _, _ = self.sync_with({})
        self.assertEqual(found, {})
        found, _, _ = self.sync_with(None)
        self.assertIsNone(found)

    def test_associations_of_unchanged_deals_are_not_emitted(self):
        state = {"bookmarks": {"deals": {"updatedAt": out("2024-04-01")}}}
        _, output, _, post = self.run_deals([page([listed(11, associations={"contacts": related((5, "x"))})])],
                                            state=state)
        self.assertEqual(output.count("deals"), 0)
        self.assertEqual(post.calls, [])

    def test_unique_associations_and_is_paged_helpers(self):
        self.assertEqual(unique_associations(None), {})
        self.assertEqual(unique_associations({"contacts": {"paging": {}}}), {"contacts": {"paging": {}}})
        self.assertFalse(is_paged(None))
        self.assertFalse(is_paged({"contacts": related((1, "x"))}))
        self.assertTrue(is_paged({"contacts": related((1, "x")), "deals": related((2, "y"), after="3")}))

    def test_the_input_of_the_deduplication_is_not_modified(self):
        original = {"companies": related((7, "a"), (7, "a"))}
        unique_associations(original)
        self.assertEqual(len(original["companies"]["results"]), 2)


class TestDealsKeysAndState(DealsCase):

    def test_schema_message_primary_key_and_replication_key(self):
        _, output, _, _ = self.run_deals([page([listed(11)])], [batch(deal(11))], entry=deals_entry(alias="hubspot_deals"))
        self.assertEqual(output.schemas, [("deals", ["id"], ["updatedAt"], "hubspot_deals")])
        self.assertEqual(output.count("hubspot_deals"), 1)

    def test_cursor_paging_and_state(self):
        state, output, get, _ = self.run_deals([page([listed(11)], after=12), page([listed(12)])],
                                               [batch(deal(11)), batch(deal(12))])
        self.assertEqual([p.get("after") for p in get.params], [None, "12"])
        self.assertIn({"after": "12"}, [s["bookmarks"]["deals"].get("offset") for s in output.states])
        self.assertNotIn("offset", state["bookmarks"]["deals"])
        self.assertEqual([r["id"] for r in output.of("deals")], ["11", "12"])

    def test_a_saved_cursor_resumes_and_a_legacy_offset_does_not(self):
        _, _, get, _ = self.run_deals([page([])], state={"bookmarks": {"deals": {"offset": {"after": "33"}}}})
        self.assertEqual(get.params[0]["after"], "33")
        _, _, get, _ = self.run_deals([page([])], state={"bookmarks": {"deals": {"offset": {"offset": 33}}}})
        self.assertNotIn("after", get.params[0])

    def test_filtering_and_bookmark(self):
        state = {"bookmarks": {"deals": {"updatedAt": out("2024-02-01")}}}
        rows = [listed(11, updated="2024-01-15"), listed(12, updated="2024-03-01")]
        new_state, output, _, post = self.run_deals([page(rows)], [batch(deal(12))], state=state)
        self.assertEqual([r["id"] for r in output.of("deals")], ["12"])
        self.assertEqual(post.bodies[0]["inputs"], [{"id": "12"}])
        self.assertEqual(bookmark(new_state, "deals", "updatedAt"), out("2024-03-01"))

    def test_a_deal_without_updated_at_is_always_synced(self):
        state = {"bookmarks": {"deals": {"updatedAt": out("2024-02-01")}}}
        _, output, _, _ = self.run_deals([page([listed(11, updated=None)])], [batch(deal(11))], state=state)
        self.assertEqual(output.count("deals"), 1)

    def test_the_bookmark_of_the_previous_replication_key_is_used_until_there_is_one_for_updated_at(self):
        state = {"bookmarks": {"deals": {"property_hs_lastmodifieddate": out("2024-02-15")}}}
        new_state, output, _, _ = self.run_deals([page([listed(11, updated="2024-02-01")])], state=state)
        self.assertEqual(output.count("deals"), 0)
        self.assertEqual(bookmark(new_state, "deals", "updatedAt"), out("2024-02-15"))

    def test_bookmark_is_capped_by_the_sync_start(self):
        new_state, _, _, _ = self.run_deals([page([listed(11, updated="2030-01-01")])],
                                            [batch(deal(11, updated="2030-01-01"))])
        self.assertEqual(bookmark(new_state, "deals", "updatedAt"), FRESH)

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError):
            self.run_deals([{"unexpected": []}])

    def test_deals_use_the_documented_endpoints(self):
        self.assertEqual(Deals.batch_endpoint, "deals_v3_batch_read")
        self.assertTrue(get_url("deals_all").endswith("/crm/objects/2026-09/0-3"))


if __name__ == "__main__":
    unittest.main()
