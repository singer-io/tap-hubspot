"""companies and deals: the date-versioned objects API (cursor-paged list + batch read with property history)."""
import unittest

from singer import metadata

from tap_hubspot.client import get_url
from tap_hubspot.streams.crm_history import BATCH_SIZE, legacy_property, to_epoch_millis, to_legacy_record
from tap_hubspot.streams.deals import Deals, has_selected_custom_field, merge_responses, process_v3_deals_records
from helpers import (INTEGER, STRING, Script, bookmark, capture_singer, catalog_entry, fake_api, fake_schemas,
                     frozen_now, nested, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"
LIST_PROPERTIES = "createdate,hs_lastmodifieddate"


def iso(day):
    return f"{day}T00:00:00.000Z"


def listed(object_id, modified="2024-03-01", created="2024-01-02", associations=None):
    """One result of the listing: only the properties needed to find the records that changed."""
    properties = {}
    if modified:
        properties["hs_lastmodifieddate"] = iso(modified)
    if created:
        properties["createdate"] = iso(created)
    row = {"id": str(object_id), "properties": properties, "archived": False}
    if associations is not None:
        row["associations"] = associations
    return row


def page(rows, after=None):
    body = {"results": list(rows)}
    if after is not None:
        body["paging"] = {"next": {"after": str(after)}}
    return body


def history(value, day="2024-03-01", source="CRM_UI", source_id="user-1"):
    return {"value": value, "timestamp": iso(day), "sourceType": source, "sourceId": source_id,
            "sourceLabel": "label", "updatedByUserId": 7}


def read(object_id, properties=None, versions=None, archived=False):
    """One result of the batch read: flat values plus `propertiesWithHistory`."""
    properties = properties if properties is not None else {"hs_lastmodifieddate": iso("2024-03-01")}
    return {"id": str(object_id), "properties": properties, "archived": archived,
            "propertiesWithHistory": versions if versions is not None else {
                name: [history(value)] for name, value in properties.items()}}


def batch(*results, **extra):
    return {"status": "COMPLETE", "results": list(results), **extra}


# ------------------------------------------------------------------------------------------------ the helpers
class TestLegacyProperty(unittest.TestCase):

    def test_the_newest_history_entry_gives_the_timestamp_and_the_source_whatever_the_order(self):
        old, new = history("old", "2024-01-01", "API", "a"), history("new", "2024-02-01", "CRM_UI", "b")
        for entries in ([old, new], [new, old]):
            prop = legacy_property("new", entries)
            self.assertEqual((prop["value"], prop["timestamp"], prop["source"], prop["sourceId"]),
                             ("new", to_epoch_millis(iso("2024-02-01")), "CRM_UI", "b"))
            self.assertEqual([v["value"] for v in prop["versions"]], ["new", "old"])     # newest first

    def test_versions_use_the_legacy_names_and_have_no_source_vid(self):
        version = legacy_property("x", [history("x")])["versions"][0]
        self.assertEqual(version, {"value": "x", "timestamp": to_epoch_millis(iso("2024-03-01")),
                                   "source": "CRM_UI", "sourceId": "user-1"})

    def test_latest_only_keeps_one_version(self):
        prop = legacy_property("new", [history("old", "2024-01-01"), history("new", "2024-02-01")], latest_only=True)
        self.assertEqual([v["value"] for v in prop["versions"]], ["new"])

    def test_a_property_without_history_keeps_its_value_only(self):
        self.assertEqual(legacy_property("v", None), {"value": "v"})
        self.assertEqual(legacy_property("v", []), {"value": "v"})

    def test_the_current_value_wins_over_the_history(self):
        self.assertEqual(legacy_property("current", [history("older-value")])["value"], "current")

    def test_millisecond_timestamps(self):
        self.assertEqual(to_epoch_millis("2024-03-01T00:00:00.123Z"), 1709251200123)
        self.assertEqual(to_epoch_millis("2024-03-01T00:00:00Z"), 1709251200000)


class TestToLegacyRecord(unittest.TestCase):

    def test_record_shape(self):
        record = to_legacy_record(read(21, {"name": "Acme"}), "companyId")
        self.assertEqual(record["companyId"], 21)
        self.assertIsNone(record["portalId"])                      # not part of the objects API
        self.assertIs(record["isDeleted"], False)
        self.assertEqual(record["properties"]["name"]["value"], "Acme")
        self.assertEqual(record["properties"]["name"]["source"], "CRM_UI")

    def test_archived_objects_are_deleted(self):
        self.assertIs(to_legacy_record(read(21, archived=True), "companyId")["isDeleted"], True)

    def test_properties_without_a_value_or_history_are_left_out(self):
        record = to_legacy_record({"id": "1", "properties": {"a": None, "b": "x"}, "propertiesWithHistory": {}}, "dealId")
        self.assertEqual(list(record["properties"]), ["b"])

    def test_properties_that_only_have_history_are_kept(self):
        record = to_legacy_record({"id": "1", "properties": {}, "propertiesWithHistory": {"a": [history("h")]}}, "dealId")
        self.assertEqual(record["properties"]["a"]["value"], "h")

    def test_value_only_properties(self):
        record = to_legacy_record(read(1, {"hs_v2_date_entered_s": "2024-01-01", "name": "n"}), "dealId",
                                  value_only=lambda name: name.startswith("hs_v2"))
        self.assertEqual(record["properties"]["hs_v2_date_entered_s"], {"value": "2024-01-01"})
        self.assertIn("versions", record["properties"]["name"])


# ------------------------------------------------------------------------------------------------ companies
def companies_entry(extra=None, **kwargs):
    properties = {"portalId": INTEGER, "companyId": INTEGER, "properties": {"type": ["null", "object"]},
                  "property_hs_lastmodifieddate": nested(), "property_createdate": nested(), **(extra or {})}
    return catalog_entry("companies", properties, key_properties=("companyId",),
                         replication_key="property_hs_lastmodifieddate", **kwargs)


class CompaniesCase(unittest.TestCase):

    def run_companies(self, listings, reads=(), state=None, entry=None):
        entry = entry or companies_entry()
        get, post = Script(*listings), Script(*reads)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=get, post=post):
            new_state = run_stream("companies", {} if state is None else state, entry)
        return new_state, output, get, post


class TestCompanies(CompaniesCase):

    def test_listing_request(self):
        _, _, get, post = self.run_companies([page([])])
        self.assertEqual(get.urls, [get_url("companies_all")])
        self.assertEqual(get.params[0], {"limit": 100, "properties": LIST_PROPERTIES})
        self.assertEqual(post.calls, [])                      # nothing listed: nothing to read

    def test_changed_companies_are_batch_read_with_their_history_and_that_is_what_is_written(self):
        reads = [batch(read(21, {"hs_lastmodifieddate": iso("2024-03-01"), "createdate": iso("2024-01-02")}),
                       read(22, {"hs_lastmodifieddate": iso("2024-03-01"), "createdate": iso("2024-01-02")}))]
        _, output, _, post = self.run_companies([page([listed(21), listed(22)])], reads)
        self.assertEqual(post.urls, [get_url("companies_batch_read")])
        self.assertEqual(post.bodies, [{"inputs": [{"id": "21"}, {"id": "22"}],
                                        "properties": ["createdate", "hs_lastmodifieddate"],
                                        "propertiesWithHistory": ["createdate", "hs_lastmodifieddate"]}])
        records = output.of("companies")
        self.assertEqual([r["companyId"] for r in records], [21, 22])
        self.assertIsNone(records[0]["portalId"])
        self.assertEqual(records[0]["property_hs_lastmodifieddate"],
                         {"value": iso("2024-03-01"), "timestamp": "2024-03-01T00:00:00.000000Z",
                          "source": "CRM_UI", "sourceId": "user-1"})

    def test_all_properties_of_the_schema_are_read_when_the_nested_properties_field_is_selected(self):
        entry = companies_entry()
        entry["schema"]["properties"]["properties"] = {"type": ["null", "object"],
                                                       "properties": {"name": STRING, "industry": STRING}}
        _, _, _, post = self.run_companies([page([listed(21)])], [batch(read(21))], entry=entry)
        self.assertEqual(post.bodies[0]["properties"], ["createdate", "hs_lastmodifieddate", "industry", "name"])

    def test_every_property_is_read_and_the_transformer_keeps_the_selected_fields(self):
        """The legacy endpoints returned all properties whatever was selected, so the same is read."""
        entry = companies_entry({"property_name": nested()}, deselected=["property_createdate", "property_name"])
        reads = [batch(read(21, {"hs_lastmodifieddate": iso("2024-03-01"), "createdate": iso("2024-01-02"),
                                 "name": "Acme"}))]
        _, output, _, post = self.run_companies([page([listed(21)])], reads, entry=entry)
        self.assertEqual(post.bodies[0]["properties"], ["createdate", "hs_lastmodifieddate", "name"])
        record = output.of("companies")[0]
        self.assertIn("property_hs_lastmodifieddate", record)
        self.assertNotIn("property_createdate", record)
        self.assertNotIn("property_name", record)

    def test_records_follow_the_order_of_the_listing_even_when_the_batch_is_answered_in_another_order(self):
        reads = [batch(read(22), read(21))]
        _, output, _, _ = self.run_companies([page([listed(21), listed(22)])], reads)
        self.assertEqual([r["companyId"] for r in output.of("companies")], [21, 22])

    def test_large_pages_are_read_in_batches_of_the_history_limit(self):
        ids = list(range(1, BATCH_SIZE * 2 + 21))
        reads = [batch(*[read(i) for i in ids[start:start + BATCH_SIZE]]) for start in range(0, len(ids), BATCH_SIZE)]
        _, output, _, post = self.run_companies([page([listed(i) for i in ids])], reads)
        self.assertEqual([len(body["inputs"]) for body in post.bodies], [50, 50, 20])
        self.assertEqual(output.count("companies"), len(ids))

    def test_cursor_paging_and_in_flight_state(self):
        state, output, get, _ = self.run_companies(
            [page([listed(21)], after=22), page([listed(22)])], [batch(read(21)), batch(read(22))])
        self.assertEqual([p.get("after") for p in get.params], [None, "22"])
        in_flight = [s["bookmarks"]["companies"].get("offset") for s in output.states]
        self.assertIn({"after": "22"}, in_flight)
        self.assertNotIn("offset", state["bookmarks"]["companies"])               # cleared at the end
        self.assertEqual([r["companyId"] for r in output.of("companies")], [21, 22])

    def test_a_saved_cursor_resumes_the_listing(self):
        state = {"bookmarks": {"companies": {"offset": {"after": "55"}}}}
        _, _, get, _ = self.run_companies([page([])], state=state)
        self.assertEqual(get.params[0]["after"], "55")

    def test_an_in_flight_offset_of_the_legacy_endpoint_is_not_used_as_a_cursor(self):
        state = {"bookmarks": {"companies": {"offset": {"offset": 55}}}}
        new_state, _, get, _ = self.run_companies([page([])], state=state)
        self.assertNotIn("after", get.params[0])
        self.assertNotIn("offset", new_state["bookmarks"]["companies"])           # cleared once the listing is done

    def test_records_not_modified_since_the_bookmark_are_skipped_without_a_batch_read(self):
        state = {"bookmarks": {"companies": {"property_hs_lastmodifieddate": "2024-02-01T00:00:00.000000Z"}}}
        rows = [listed(21, modified="2024-01-15"), listed(22, modified="2024-03-01")]
        new_state, output, _, post = self.run_companies([page(rows)], [batch(read(22))], state=state)
        self.assertEqual([r["companyId"] for r in output.of("companies")], [22])
        self.assertEqual(post.bodies[0]["inputs"], [{"id": "22"}])
        self.assertEqual(bookmark(new_state, "companies", "property_hs_lastmodifieddate"), "2024-03-01T00:00:00.000000Z")

    def test_createdate_is_used_when_there_is_no_last_modified_date(self):
        state = {"bookmarks": {"companies": {"property_hs_lastmodifieddate": "2024-02-01T00:00:00.000000Z"}}}
        rows = [listed(21, modified=None, created="2024-01-05"), listed(22, modified=None, created="2024-04-01")]
        new_state, output, _, _ = self.run_companies([page(rows)], [batch(read(22))], state=state)
        self.assertEqual([r["companyId"] for r in output.of("companies")], [22])
        self.assertEqual(bookmark(new_state, "companies", "property_hs_lastmodifieddate"), "2024-04-01T00:00:00.000000Z")

    def test_a_company_without_any_timestamp_is_always_synced(self):
        _, output, _, _ = self.run_companies([page([listed(21, modified=None, created=None)])], [batch(read(21))])
        self.assertEqual(output.count("companies"), 1)

    def test_the_older_bookmark_key_is_honoured(self):
        state = {"bookmarks": {"companies": {"hs_lastmodifieddate": "2024-02-15T00:00:00.000000Z"}}}
        _, output, _, _ = self.run_companies([page([listed(21, modified="2024-02-01")])], state=state)
        self.assertEqual(output.count("companies"), 0)

    def test_bookmark_is_capped_by_the_sync_start_and_current_sync_start_is_cleared(self):
        new_state, output, _, _ = self.run_companies([page([listed(21, modified="2030-01-01")])], [batch(read(21))])
        self.assertEqual(bookmark(new_state, "companies", "property_hs_lastmodifieddate"), FRESH)
        self.assertIsNone(bookmark(new_state, "companies", "current_sync_start"))
        started = [s["bookmarks"]["companies"].get("current_sync_start") for s in output.states]
        self.assertEqual(started[0], FRESH)                 # written before the first record is read

    def test_a_stored_current_sync_start_is_kept_across_an_interrupted_run(self):
        state = {"bookmarks": {"companies": {"current_sync_start": "2024-05-20T00:00:00.000000Z"}}}
        new_state, _, _, _ = self.run_companies([page([listed(21, modified="2030-01-01")])], [batch(read(21))], state=state)
        self.assertEqual(bookmark(new_state, "companies", "property_hs_lastmodifieddate"), "2024-05-20T00:00:00.000000Z")

    def test_schema_message(self):
        _, output, _, _ = self.run_companies([page([])])
        self.assertEqual(output.schemas, [("companies", ["companyId"], ["property_hs_lastmodifieddate"], None)])

    def test_alias(self):
        _, output, _, _ = self.run_companies([page([listed(21)])], [batch(read(21))],
                                             entry=companies_entry(alias="hubspot_companies"))
        self.assertEqual(output.count("hubspot_companies"), 1)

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
        self.assertEqual([r["companyId"] for r in output.of("companies")], [22])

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


# ------------------------------------------------------------------------------------------------ deals
def deals_entry(extra=None, deselected=(), **kwargs):
    properties = {"portalId": INTEGER, "dealId": INTEGER, "isDeleted": {"type": ["null", "boolean"]},
                  "properties": {"type": ["null", "object"]},
                  "property_hs_lastmodifieddate": nested(), "property_dealname": nested(),
                  "property_hs_v2_date_entered_stage1": nested(), **(extra or {})}
    return catalog_entry("deals", properties, key_properties=("dealId",), replication_key="property_hs_lastmodifieddate",
                         deselected=deselected, **kwargs)


class DealsCase(unittest.TestCase):

    def run_deals(self, listings, reads=(), state=None, entry=None):
        entry = entry or deals_entry()
        get, post = Script(*listings), Script(*reads)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=get, post=post):
            new_state = run_stream("deals", {} if state is None else state, entry)
        return new_state, output, get, post


class TestDeals(DealsCase):

    def test_listing_request(self):
        _, _, get, _ = self.run_deals([page([])])
        self.assertEqual(get.urls, [get_url("deals_all")])
        self.assertEqual(get.params[0], {"limit": 100, "properties": LIST_PROPERTIES})

    def test_associations_are_requested_only_when_selected(self):
        for selected, expected in [(True, "contacts,companies,deals"), (False, None)]:
            with self.subTest(selected=selected):
                entry = deals_entry({"associations": {"type": ["null", "object"]}},
                                    deselected=[] if selected else ["associations"])
                _, _, get, _ = self.run_deals([page([])], entry=entry)
                self.assertEqual(get.params[0].get("associations"), expected)

    def test_changed_deals_are_batch_read_with_their_history(self):
        reads = [batch(read(11, {"hs_lastmodifieddate": iso("2024-03-01"), "dealname": "Big deal",
                                 "hs_v2_date_entered_stage1": "2024-02-01T00:00:00Z"}))]
        _, output, _, post = self.run_deals([page([listed(11)])], reads)
        self.assertEqual(post.urls, [get_url("deals_v3_batch_read")])
        self.assertEqual(post.bodies[0]["inputs"], [{"id": "11"}])
        self.assertEqual(post.bodies[0]["properties"], post.bodies[0]["propertiesWithHistory"])
        self.assertIn("hs_v2_date_entered_stage1", post.bodies[0]["properties"])
        record = output.of("deals")[0]
        self.assertEqual(record["dealId"], 11)
        self.assertIsNone(record["portalId"])
        self.assertIs(record["isDeleted"], False)
        self.assertEqual(record["property_dealname"]["value"], "Big deal")
        self.assertEqual(record["property_dealname"]["source"], "CRM_UI")

    def test_stage_timestamps_keep_the_bare_value_shape_they_always_had(self):
        reads = [batch(read(11, {"hs_lastmodifieddate": iso("2024-03-01"),
                                 "hs_v2_date_entered_stage1": "2024-02-01T00:00:00Z"}))]
        _, output, _, _ = self.run_deals([page([listed(11)])], reads)
        self.assertEqual(output.of("deals")[0]["property_hs_v2_date_entered_stage1"],
                         {"value": "2024-02-01T00:00:00Z"})

    def test_associations_fill_the_legacy_association_fields(self):
        entry = deals_entry({"associations": {"type": ["null", "object"],
                                              "properties": {"associatedVids": {"type": ["null", "array"],
                                                                                "items": INTEGER},
                                                             "associatedCompanyIds": {"type": ["null", "array"],
                                                                                      "items": INTEGER},
                                                             "associatedDealIds": {"type": ["null", "array"],
                                                                                   "items": INTEGER}}}})
        associations = {"contacts": {"results": [{"id": "5", "type": "deal_to_contact"}, {"id": "6", "type": "x"}]},
                        "companies": {"results": [{"id": "7", "type": "deal_to_company"}]}}
        _, output, _, _ = self.run_deals([page([listed(11, associations=associations)])], [batch(read(11))], entry=entry)
        self.assertEqual(output.of("deals")[0]["associations"],
                         {"associatedVids": [5, 6], "associatedCompanyIds": [7], "associatedDealIds": []})

    def test_cursor_paging_and_state(self):
        state, output, get, _ = self.run_deals([page([listed(11)], after=12), page([listed(12)])],
                                               [batch(read(11)), batch(read(12))])
        self.assertEqual([p.get("after") for p in get.params], [None, "12"])
        self.assertIn({"after": "12"}, [s["bookmarks"]["deals"].get("offset") for s in output.states])
        self.assertNotIn("offset", state["bookmarks"]["deals"])
        self.assertEqual([r["dealId"] for r in output.of("deals")], [11, 12])

    def test_a_saved_cursor_resumes_and_a_legacy_offset_does_not(self):
        _, _, get, _ = self.run_deals([page([])], state={"bookmarks": {"deals": {"offset": {"after": "33"}}}})
        self.assertEqual(get.params[0]["after"], "33")
        _, _, get, _ = self.run_deals([page([])], state={"bookmarks": {"deals": {"offset": {"offset": 33}}}})
        self.assertNotIn("after", get.params[0])

    def test_filtering_and_bookmark(self):
        state = {"bookmarks": {"deals": {"property_hs_lastmodifieddate": "2024-02-01T00:00:00.000000Z"}}}
        rows = [listed(11, modified="2024-01-15"), listed(12, modified="2024-03-01")]
        new_state, output, _, post = self.run_deals([page(rows)], [batch(read(12))], state=state)
        self.assertEqual([r["dealId"] for r in output.of("deals")], [12])
        self.assertEqual(post.bodies[0]["inputs"], [{"id": "12"}])
        self.assertEqual(bookmark(new_state, "deals", "property_hs_lastmodifieddate"), "2024-03-01T00:00:00.000000Z")

    def test_older_bookmark_key_and_createdate_fallback(self):
        state = {"bookmarks": {"deals": {"hs_lastmodifieddate": "2024-02-01T00:00:00.000000Z"}}}
        rows = [listed(11, modified=None, created="2024-01-05"), listed(12, modified=None, created="2024-04-01")]
        new_state, output, _, _ = self.run_deals([page(rows)], [batch(read(12))], state=state)
        self.assertEqual([r["dealId"] for r in output.of("deals")], [12])
        self.assertEqual(bookmark(new_state, "deals", "property_hs_lastmodifieddate"), "2024-04-01T00:00:00.000000Z")

    def test_bookmark_is_capped_by_the_sync_start(self):
        new_state, _, _, _ = self.run_deals([page([listed(11, modified="2030-01-01")])], [batch(read(11))])
        self.assertEqual(bookmark(new_state, "deals", "property_hs_lastmodifieddate"), FRESH)

    def test_schema_message_and_alias(self):
        _, output, _, _ = self.run_deals([page([listed(11)])], [batch(read(11))], entry=deals_entry(alias="hubspot_deals"))
        self.assertEqual(output.schemas, [("deals", ["dealId"], ["property_hs_lastmodifieddate"], "hubspot_deals")])
        self.assertEqual(output.count("hubspot_deals"), 1)

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError):
            self.run_deals([{"unexpected": []}])

    def test_the_deals_batch_read_goes_through_the_shared_reader(self):
        self.assertEqual(Deals.batch_endpoint, "deals_v3_batch_read")
        self.assertTrue(get_url("deals_all").endswith("/crm/objects/2026-09/0-3"))


class TestDealHelpers(unittest.TestCase):

    def test_process_v3_deals_records_keeps_only_the_stage_timestamp_fields(self):
        data = [{"properties": {"field1": "value1", "field2": "value2", "hs_v2_date_entered_field3": "value3",
                                "hs_v2_date_exited_field4": "value4", "hs_v2_latest_time_in_field5": "v5"}}]
        expected = {"hs_v2_date_entered_field3": {"value": "value3"}, "hs_v2_date_exited_field4": {"value": "value4"},
                    "hs_v2_latest_time_in_field5": {"value": "v5"}}
        self.assertEqual(process_v3_deals_records(data)[0]["properties"], expected)

    def test_merge_responses_merges_by_deal_id(self):
        v1 = [{"dealId": "1", "properties": {"field1": "value1"}}, {"dealId": "2", "properties": {"field3": "value3"}},
              {"dealId": "3", "properties": {"only": "v1"}}]
        v3 = [{"id": "1", "properties": {"field2": "value2"}}, {"id": "2", "properties": {"field4": "value4"}}]
        merge_responses(v1, v3)
        self.assertEqual(v1[0]["properties"], {"field1": "value1", "field2": "value2"})
        self.assertEqual(v1[1]["properties"], {"field3": "value3", "field4": "value4"})
        self.assertEqual(v1[2]["properties"], {"only": "v1"})

    def test_has_selected_custom_field(self):
        mdata = metadata.to_map([{"breadcrumb": ["properties", "property_a"], "metadata": {"inclusion": "available"}}])
        self.assertFalse(has_selected_custom_field(mdata))
        mdata[("properties", "property_a")]["selected"] = True
        self.assertTrue(has_selected_custom_field(mdata))
        self.assertTrue(has_selected_custom_field(metadata.to_map(
            [{"breadcrumb": ["properties", "property_b"], "metadata": {"inclusion": "automatic"}}])))


if __name__ == "__main__":
    unittest.main()
