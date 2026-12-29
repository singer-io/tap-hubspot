"""Dynamic property schemas, static schemas and catalog metadata."""
import unittest
from unittest.mock import patch

from tap_hubspot.client import Client
from tap_hubspot.schema import (get_custom_schema, get_field_type_schema, get_metadata,
                                load_schema, parse_custom_schema)
from tap_hubspot.streams import STREAMS
from helpers import api_response, make_config

PROPERTIES_BASE = "https://api.hubapi.com/crm/properties/2026-09"


def prop(name, type_):
    return {"name": name, "type": type_, "label": name, "fieldType": "text"}


class TestFieldTypes(unittest.TestCase):

    def test_type_mapping(self):
        self.assertEqual(get_field_type_schema("bool"), {"type": ["null", "boolean"]})
        self.assertEqual(get_field_type_schema("datetime"), {"type": ["null", "string"], "format": "date-time"})
        # 'N/A' can come back for numbers
        self.assertEqual(get_field_type_schema("number"), {"type": ["null", "number", "string"]})
        for other in ("string", "enumeration", "date", "phone_number"):
            self.assertEqual(get_field_type_schema(other), {"type": ["null", "string"]})

    def test_custom_object_and_ticket_properties_are_flat(self):
        self.assertEqual(parse_custom_schema("cars", [prop("model", "string")], is_custom_object=True),
                         {"model": {"type": ["null", "string"]}})
        self.assertEqual(parse_custom_schema("tickets", {"results": [prop("subject", "string")]}),
                         {"subject": {"type": ["null", "string"]}})


@patch.object(Client, "request")
class TestGetCustomSchema(unittest.TestCase):
    """The property metadata endpoints are the date-versioned `/crm/properties/2026-09/{object}`."""

    def setUp(self):
        self.client = Client(make_config())

    def test_companies_and_deals_use_the_dbv_urls_with_no_extra_params(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("name", "string")]})
        get_custom_schema("companies", self.client)
        mock_request.assert_called_with(f"{PROPERTIES_BASE}/companies")
        get_custom_schema("deals", self.client)
        mock_request.assert_called_with(f"{PROPERTIES_BASE}/deals")

    def test_companies_and_deals_properties_are_flat_typed_values(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("name", "string"), prop("size", "number"),
                                                              prop("founded", "datetime")]})
        for entity in ("companies", "deals"):
            schema = get_custom_schema(entity, self.client)
            self.assertEqual(set(schema), {"name", "size", "founded"})
            self.assertEqual(schema["name"], {"type": ["null", "string"]})
            self.assertEqual(schema["size"], {"type": ["null", "number", "string"]})
            self.assertEqual(schema["founded"], {"type": ["null", "string"], "format": "date-time"})

    def test_contacts_and_tickets_are_flat(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("email", "string")]})
        for entity in ("contacts", "tickets"):
            self.assertEqual(get_custom_schema(entity, self.client), {"email": {"type": ["null", "string"]}})

    def test_empty_results(self, mock_request):
        mock_request.return_value = api_response({"results": []})
        for entity in ("companies", "deals", "contacts", "tickets"):
            self.assertEqual(get_custom_schema(entity, self.client), {})

    def test_malformed_responses_fail_loudly(self, mock_request):
        """A properties response without `results` (or a legacy bare list) must not produce a silent empty schema."""
        for payload, error in [({}, KeyError), ([{"name": "a", "type": "string"}], TypeError),
                               ({"results": None}, TypeError), ({"results": [{"type": "string"}]}, KeyError)]:
            for entity in ("companies", "deals", "contacts", "tickets"):
                with self.subTest(payload=payload, entity=entity):
                    mock_request.return_value = api_response(payload)
                    with self.assertRaises(error):
                        get_custom_schema(entity, self.client)


@patch.object(Client, "request")
class TestLoadSchema(unittest.TestCase):

    def setUp(self):
        self.client = Client(make_config())

    def test_companies_schema(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("domain", "string")]})
        schema = load_schema("companies", self.client)["properties"]
        self.assertEqual(["id", "createdAt", "updatedAt", "archived", "archivedAt", "url"],
                         [name for name in schema if name not in ("properties", "propertiesWithHistory")])
        self.assertEqual(schema["properties"]["properties"], {"domain": {"type": ["null", "string"]}})
        history = schema["propertiesWithHistory"]["properties"]["domain"]
        self.assertEqual(history["type"], ["null", "array"])
        self.assertEqual(set(history["items"]["properties"]),
                         {"value", "timestamp", "sourceType", "sourceId", "sourceLabel", "updatedByUserId"})
        for legacy in ("companyId", "portalId", "isDeleted", "property_domain", "properties_versions"):
            self.assertNotIn(legacy, schema)

    def test_deals_properties_are_requested_once_and_keep_the_hs_v2_stage_fields(self, mock_request):
        mock_request.return_value = api_response({"results": [
            prop("dealname", "string"), prop("hs_v2_date_entered_stage", "datetime"),
            prop("hs_v2_date_exited_stage", "datetime"), prop("hs_v2_latest_time_in_stage", "datetime"),
            prop("hs_v2_other", "string")]})
        schema = load_schema("deals", self.client)["properties"]
        self.assertEqual([c.args[0] for c in mock_request.call_args_list], [f"{PROPERTIES_BASE}/deals"])
        for name in ("dealname", "hs_v2_date_entered_stage", "hs_v2_date_exited_stage", "hs_v2_latest_time_in_stage",
                     "hs_v2_other"):
            self.assertIn(name, schema["properties"]["properties"])
            self.assertIn(name, schema["propertiesWithHistory"]["properties"])
        self.assertEqual(schema["properties"]["properties"]["hs_v2_date_entered_stage"],
                         {"type": ["null", "string"], "format": "date-time"})
        self.assertIn("id", schema)

    def test_deals_schema_keeps_the_nested_associations_with_their_paging(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("dealname", "string")]})
        associations = load_schema("deals", self.client)["properties"]["associations"]["properties"]
        self.assertEqual(set(associations), {"contacts", "companies", "deals"})
        for collection in associations.values():
            self.assertEqual(set(collection["properties"]), {"results", "paging"})
            self.assertEqual(set(collection["properties"]["results"]["items"]["properties"]),
                             {"id", "type", "associationTypes"})
            self.assertEqual(set(collection["properties"]["paging"]["properties"]["next"]["properties"]),
                             {"after", "link"})
        for legacy in ("associatedVids", "associatedCompanyIds", "associatedDealIds", "dealId", "isDeleted"):
            self.assertNotIn(legacy, load_schema("deals", self.client)["properties"])

    def test_contacts_and_tickets_have_no_versions_field(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("email", "string")]})
        for entity in ("contacts", "tickets"):
            schema = load_schema(entity, self.client)
            self.assertNotIn("properties_versions", schema["properties"])
            self.assertIn("property_email", schema["properties"])

    def test_static_schemas_make_no_api_call(self, mock_request):
        for entity in ("forms", "contact_lists", "engagements", "campaigns", "owners", "deal_pipelines"):
            load_schema(entity, self.client)
        mock_request.assert_not_called()

    def test_every_standard_stream_has_a_schema_with_its_key_and_replication_properties(self, mock_request):
        mock_request.return_value = api_response({"results": [prop("hs_lastmodifieddate", "datetime")]})
        for stream_id, stream in STREAMS.items():
            with self.subTest(stream=stream_id):
                properties = load_schema(stream_id, self.client)["properties"]
                # `startTimestamp` (the windowed email streams) is a bookmark only, not a record field
                expected = list(stream.key_properties) + [k for k in stream.replication_keys if k != "startTimestamp"]
                for name in expected:
                    self.assertIn(name, properties)


class TestGetMetadata(unittest.TestCase):

    def metadata(self, stream_id, schema):
        return {tuple(m["breadcrumb"]): m["metadata"] for m in get_metadata(STREAMS[stream_id], schema)}

    def test_incremental_stream_metadata(self):
        schema = {"properties": {"id": {}, "updatedAt": {}, "other": {}}}
        mdata = self.metadata("tickets", schema)
        self.assertEqual(mdata[()]["table-key-properties"], ["id"])
        self.assertEqual(mdata[()]["forced-replication-method"], "INCREMENTAL")
        self.assertEqual(mdata[()]["valid-replication-keys"], ["updatedAt"])
        self.assertEqual(mdata[("properties", "id")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "updatedAt")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "other")]["inclusion"], "available")
        self.assertNotIn("parent-tap-stream-id", mdata[()])

    def test_full_table_streams_have_no_replication_keys(self):
        mdata = self.metadata("campaigns", {"properties": {"id": {}}})
        self.assertEqual(mdata[()]["forced-replication-method"], "FULL_TABLE")
        self.assertNotIn("valid-replication-keys", mdata[()])

    def test_engagements_synthesized_fields_are_automatic(self):
        mdata = self.metadata("engagements", {"properties": {"engagement": {}, "lastUpdated": {}, "engagement_id": {}, "x": {}}})
        self.assertEqual(mdata[("properties", "engagement")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "lastUpdated")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "x")]["inclusion"], "available")


if __name__ == "__main__":
    unittest.main()
