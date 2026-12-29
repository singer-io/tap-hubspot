"""Discovery: access probing, schema loading, catalog generation and custom objects."""
import unittest
from unittest.mock import MagicMock, patch

from tap_hubspot.client import ENDPOINTS, STREAM_ACCESS_ENDPOINTS, Client, get_url
from tap_hubspot.discover import _get_accessible_streams, discover_schemas, load_discovered_schema
from tap_hubspot.exceptions import HubspotForbiddenError, SourceUnavailableException
from tap_hubspot.streams import STREAMS
from tap_hubspot.streams.custom_objects import generate_custom_streams
from helpers import api_response, make_config, make_response

PROPS = [{"name": "createdate", "type": "datetime"}, {"name": "hs_lastmodifieddate", "type": "datetime"},
         {"name": "firstname", "type": "string"}]
CUSTOM_OBJECTS = [{"name": "cars", "properties": [{"name": "model", "type": "string"}]},
                  {"name": "campaigns", "properties": [{"name": "label", "type": "string"}]}]


def stream_classes(*ids):
    return [STREAMS[i] for i in ids]


def probe(forbidden=()):
    """A `check_stream_access` replacement: (accessible, reason) for the given stream."""
    def check(name, return_reason=False):
        accessible = name not in forbidden
        return (accessible, None if accessible else f"Missing scope for {name}")
    return check


@patch.object(Client, "check_stream_access")
class TestGetAccessibleStreams(unittest.TestCase):

    def setUp(self):
        self.streams = stream_classes("contacts", "companies", "deals", "contacts_by_company")
        self.client = Client(make_config())

    def ids(self, result):
        return [s.tap_stream_id for s in result]

    def test_all_accessible(self, mock_check):
        mock_check.side_effect = probe()
        self.assertEqual(self.ids(_get_accessible_streams(self.streams, self.client)),
                         ["contacts", "companies", "deals", "contacts_by_company"])

    def test_partial_access_keeps_children_of_accessible_parents(self, mock_check):
        mock_check.side_effect = probe(forbidden={"deals"})
        result = self.ids(_get_accessible_streams(self.streams, self.client))
        self.assertEqual(result, ["contacts", "companies", "contacts_by_company"])

    def test_child_excluded_when_parent_inaccessible(self, mock_check):
        mock_check.side_effect = probe(forbidden={"companies"})
        result = self.ids(_get_accessible_streams(self.streams, self.client))
        self.assertNotIn("companies", result)
        self.assertNotIn("contacts_by_company", result)
        self.assertIn("contacts", result)

    def test_all_inaccessible_raises(self, mock_check):
        mock_check.side_effect = probe(forbidden={"contacts", "companies", "deals"})
        with self.assertRaises(HubspotForbiddenError):
            _get_accessible_streams(self.streams, self.client)

    def test_children_are_never_probed(self, mock_check):
        mock_check.side_effect = probe()
        _get_accessible_streams(self.streams, self.client)
        self.assertNotIn("contacts_by_company", [c.args[0] for c in mock_check.call_args_list])

    def test_a_single_accessible_stream_is_enough(self, mock_check):
        mock_check.side_effect = probe(forbidden={"companies", "deals"})
        self.assertEqual(self.ids(_get_accessible_streams(self.streams, self.client)), ["contacts"])

    def test_warning_includes_the_forbidden_reason(self, mock_check):
        mock_check.side_effect = probe(forbidden={"deals"})
        with self.assertLogs("root", level="WARNING") as logs:
            _get_accessible_streams(self.streams, self.client)
        output = "\n".join(logs.output)
        self.assertIn("Reason: Missing scope for deals", output)
        self.assertIn("Excluding inaccessible streams: deals", output)

    def test_the_real_stream_list_survives_a_forbidden_parent(self, mock_check):
        mock_check.side_effect = probe(forbidden={"contact_lists", "forms"})
        result = self.ids(_get_accessible_streams(list(STREAMS.values()), self.client))
        for gone in ("contact_lists", "list_memberships", "forms", "form_submissions"):
            self.assertNotIn(gone, result)
        for kept in ("contacts", "companies", "contacts_by_company", "engagements", "deal_pipelines"):
            self.assertIn(kept, result)


class TestForbiddenPostThroughTheRealClient(unittest.TestCase):

    @patch("time.sleep")
    @patch("requests.Session.post", return_value=make_response(
        403, b'{"status":"error","category":"MISSING_SCOPES","message":"required scopes missing"}', "Forbidden"))
    @patch("requests.Session.send", return_value=make_response(200, b"{}"))
    def test_discovery_continues_past_forbidden_contact_lists(self, mock_send, mock_post, mock_sleep):
        accessible = [s.tap_stream_id for s in _get_accessible_streams(list(STREAMS.values()), Client(make_config()))]
        self.assertNotIn("contact_lists", accessible)
        self.assertNotIn("list_memberships", accessible)
        for stream_id in ("contacts", "deals", "companies", "owners", "engagements", "campaigns", "deal_pipelines",
                          "contacts_by_company"):
            self.assertIn(stream_id, accessible)
        mock_sleep.assert_not_called()


class TestDiscoverSchemas(unittest.TestCase):

    @patch("tap_hubspot.discover.generate_custom_streams", return_value=[])
    @patch("tap_hubspot.discover.load_discovered_schema", return_value=({"properties": {"id": {}}}, []))
    @patch("tap_hubspot.discover._get_accessible_streams")
    def test_only_accessible_streams_are_loaded(self, mock_accessible, mock_load, mock_custom):
        mock_accessible.return_value = stream_classes("contacts")
        result = discover_schemas(Client(make_config()))
        self.assertEqual([s["tap_stream_id"] for s in result["streams"]], ["contacts"])
        self.assertEqual(result["streams"][0]["stream"], "contacts")

    @patch("tap_hubspot.discover.generate_custom_streams", return_value=[])
    @patch("tap_hubspot.discover.load_discovered_schema", side_effect=SourceUnavailableException("403 Forbidden"))
    @patch("tap_hubspot.discover._get_accessible_streams")
    def test_a_stream_whose_properties_are_forbidden_is_skipped(self, mock_accessible, mock_load, mock_custom):
        mock_accessible.return_value = stream_classes("contacts")
        self.assertEqual(discover_schemas(Client(make_config(api_key="key")))["streams"], [])

    @patch("tap_hubspot.discover._get_accessible_streams", side_effect=HubspotForbiddenError("No access"))
    def test_no_accessible_stream_raises(self, mock_accessible):
        with self.assertRaises(HubspotForbiddenError):
            discover_schemas(Client(make_config()))


class FakeHubspot:
    """Answers the GET requests discovery makes."""

    def __init__(self, forbidden=(), custom_objects=None):
        self.forbidden = set(forbidden)
        self.custom_objects = CUSTOM_OBJECTS if custom_objects is None else custom_objects
        self.urls = []

    def request(self, url, params=None):  # pylint: disable=unused-argument
        self.urls.append(url)
        for fragment in self.forbidden:
            if fragment in url:
                raise SourceUnavailableException(b'{"message": "forbidden"}')
        if "/crm/properties/" in url:
            return api_response({"results": PROPS})
        if "crm-object-schemas" in url:
            return api_response({"results": self.custom_objects})
        return api_response({})


class TestDiscoveryEndToEnd(unittest.TestCase):
    """The whole catalog is generated from the (fake) API: access probes, dynamic schemas, metadata."""

    def discover(self, **kwargs):
        api = FakeHubspot(**kwargs)
        with patch.object(Client, "request", side_effect=api.request), \
                patch.object(Client, "post_search_endpoint", return_value=api_response({})):
            return api, {s["tap_stream_id"]: s for s in discover_schemas(Client(make_config()))["streams"]}

    def test_catalog_without_workflows(self):
        _, catalog = self.discover(forbidden=["/automation/v3/workflows"])
        standard = [s for s in STREAMS if s != "workflows"]
        self.assertEqual([s for s in catalog if s in STREAMS], standard)
        self.assertEqual(len(standard), 15)
        self.assertEqual({"cars", "custom_object_campaigns"}, set(catalog) - set(STREAMS))

    def test_workflows_are_included_when_accessible(self):
        _, catalog = self.discover()
        self.assertIn("workflows", catalog)

    def test_each_entry_has_schema_and_metadata(self):
        _, catalog = self.discover()
        for stream_id, entry in catalog.items():
            with self.subTest(stream=stream_id):
                self.assertEqual(entry["stream"], stream_id)
                self.assertTrue(entry["schema"]["properties"])
                mdata = {tuple(m["breadcrumb"]): m["metadata"] for m in entry["metadata"]}
                self.assertIn("table-key-properties", mdata[()])

    def test_dynamic_property_schemas(self):
        _, catalog = self.discover()
        for stream_id in ("contacts", "tickets"):
            self.assertIn("property_firstname", catalog[stream_id]["schema"]["properties"])
        self.assertEqual(catalog["contacts"]["schema"]["properties"]["property_firstname"], {"type": ["null", "string"]})

    def test_deals_properties_are_requested_once_for_the_deals_schema(self):
        api, _ = self.discover()
        self.assertEqual(api.urls.count(get_url("deals_properties")), 1)

    def test_the_deals_entry(self):
        _, catalog = self.discover()
        entry = catalog["deals"]
        mdata = {tuple(m["breadcrumb"]): m["metadata"] for m in entry["metadata"]}
        self.assertEqual(mdata[()]["table-key-properties"], ["id"])
        self.assertEqual(mdata[()]["forced-replication-method"], "INCREMENTAL")
        self.assertEqual(mdata[()]["valid-replication-keys"], ["updatedAt"])
        self.assertEqual(mdata[("properties", "id")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "updatedAt")]["inclusion"], "automatic")
        self.assertEqual(mdata[("properties", "associations")]["inclusion"], "available")
        self.assertEqual(set(entry["schema"]["properties"]["associations"]["properties"]),
                         {"contacts", "companies", "deals"})
        self.assertIn("firstname", entry["schema"]["properties"]["propertiesWithHistory"]["properties"])

        # companies and deals are emitted as the objects API returns them: flat `properties` and, next to them,
        # `propertiesWithHistory` keyed by property name; no lifted `property_*` fields
        for stream_id in ("companies", "deals"):
            properties = catalog[stream_id]["schema"]["properties"]
            self.assertEqual(properties["properties"]["properties"]["firstname"], {"type": ["null", "string"]})
            self.assertEqual(properties["propertiesWithHistory"]["properties"]["firstname"]["type"], ["null", "array"])
            self.assertFalse([name for name in properties if name.startswith("property_")])
            self.assertNotIn("properties_versions", properties)
            self.assertIn("id", properties)

        automatic = {tuple(m["breadcrumb"]): m["metadata"].get("inclusion") for m in catalog["companies"]["metadata"]}
        self.assertEqual(automatic[("properties", "id")], "automatic")
        self.assertEqual(automatic[("properties", "updatedAt")], "automatic")

    def test_child_streams_name_their_parent(self):
        _, catalog = self.discover()
        parents = {s: next(m["metadata"].get("parent-tap-stream-id") for m in e["metadata"] if list(m["breadcrumb"]) == [])
                   for s, e in catalog.items()}
        self.assertEqual({k: v for k, v in parents.items() if v},
                         {"form_submissions": "forms", "list_memberships": "contact_lists", "contacts_by_company": "companies"})

    def test_custom_objects_carry_their_object_name(self):
        _, catalog = self.discover()
        self.assertEqual(catalog["cars"]["table_name"], "cars")
        self.assertEqual(catalog["custom_object_campaigns"]["table_name"], "campaigns")
        self.assertIn("property_model", catalog["cars"]["schema"]["properties"])

    def test_forbidden_custom_object_schemas_are_skipped_without_failing(self):
        _, catalog = self.discover(forbidden=["crm-object-schemas"])
        self.assertNotIn("cars", catalog)
        self.assertIn("contacts", catalog)

    def test_forbidden_property_endpoint_drops_only_that_stream(self):
        _, catalog = self.discover(forbidden=["/crm/properties/2026-09/contacts"])
        self.assertNotIn("contacts", catalog)
        self.assertIn("companies", catalog)

    def test_load_discovered_schema_returns_schema_and_metadata(self):
        api = FakeHubspot()
        with patch.object(Client, "request", side_effect=api.request):
            schema, mdata = load_discovered_schema(STREAMS["tickets"], Client(make_config()))
        self.assertIn("property_firstname", schema["properties"])
        self.assertEqual(mdata[0]["metadata"]["table-key-properties"], ["id"])


class TestGenerateCustomStreams(unittest.TestCase):

    def setUp(self):
        patcher = patch.dict(STREAMS)           # SYNC mode registers classes in the shared registry
        patcher.start()
        self.addCleanup(patcher.stop)

    def discover_custom(self, objects, **kwargs):
        api = FakeHubspot(custom_objects=objects, **kwargs)
        with patch.object(Client, "request", side_effect=api.request):
            return generate_custom_streams("DISCOVER", client=Client(make_config()))

    def test_discover_returns_a_class_and_schema_per_object(self):
        streams = self.discover_custom(CUSTOM_OBJECTS)
        self.assertEqual([s["custom_object_name"] for s in streams], ["cars", "campaigns"])
        cars = streams[0]
        self.assertEqual(cars["stream"].tap_stream_id, "cars")
        self.assertEqual(streams[1]["stream"].tap_stream_id, "custom_object_campaigns")      # name collision
        props = cars["schema"]["properties"]
        self.assertEqual(props["properties"]["properties"], {"model": {"type": ["null", "string"]}})
        self.assertEqual(props["property_model"], {"type": ["null", "string"]})

    def test_every_standard_stream_name_is_renamed(self):
        objects = [{"name": name, "properties": []} for name in ("contacts", "deals", "boats")]
        ids = [s["stream"].tap_stream_id for s in self.discover_custom(objects)]
        self.assertEqual(ids, ["custom_object_contacts", "custom_object_deals", "boats"])

    def test_schemas_endpoint_is_paged(self):
        responses = iter([api_response({"results": [CUSTOM_OBJECTS[0]], "paging": {"next": {"after": "1"}}}),
                          api_response({"results": [CUSTOM_OBJECTS[1]]})])
        seen = []

        def fake_request(url, params=None):
            seen.append((url, dict(params)))          # the pager reuses (mutates) one params dict
            return next(responses)

        with patch.object(Client, "request", side_effect=fake_request):
            streams = generate_custom_streams("DISCOVER", client=Client(make_config()))
        self.assertEqual(len(streams), 2)
        self.assertEqual([params for _, params in seen], [{}, {"after": "1"}])
        self.assertEqual({url for url, _ in seen}, {get_url("custom_objects_schema")})

    def test_forbidden_schemas_endpoint_means_no_custom_streams(self):
        self.assertEqual(self.discover_custom(CUSTOM_OBJECTS, forbidden=["crm-object-schemas"]), [])

    def test_sync_registers_only_streams_present_in_the_catalog(self):
        api = FakeHubspot()
        catalog = {"streams": [{"tap_stream_id": "cars"}, {"tap_stream_id": "contacts"}]}
        with patch.object(Client, "request", side_effect=api.request):
            names = generate_custom_streams("SYNC", catalog=catalog, client=Client(make_config()))
        self.assertEqual(names, ["cars", "custom_object_campaigns"])
        self.assertIn("cars", STREAMS)
        self.assertNotIn("custom_object_campaigns", STREAMS)         # not in the catalog
        self.assertEqual(STREAMS["cars"].tap_stream_id, "cars")

    def test_sync_without_custom_objects_registers_nothing(self):
        before = dict(STREAMS)
        with patch.object(Client, "request", return_value=api_response({"results": []})):
            self.assertEqual(generate_custom_streams("SYNC", catalog={"streams": []}, client=Client(make_config())), [])
        self.assertEqual(dict(STREAMS), before)


class TestStreamAccessEndpointsMapping(unittest.TestCase):

    def test_all_parent_streams_have_an_access_probe(self):
        for stream_id, stream in STREAMS.items():
            if not stream.parent_tap_stream_id:
                self.assertIn(stream_id, STREAM_ACCESS_ENDPOINTS)

    def test_all_endpoints_exist(self):
        for stream_name, config in STREAM_ACCESS_ENDPOINTS.items():
            self.assertIn(config["endpoint"], ENDPOINTS, stream_name)

    def test_no_child_streams_in_access_endpoints(self):
        for stream_id, stream in STREAMS.items():
            if stream.parent_tap_stream_id:
                self.assertNotIn(stream_id, STREAM_ACCESS_ENDPOINTS)

    def test_post_probes_have_a_body(self):
        for stream_name, config in STREAM_ACCESS_ENDPOINTS.items():
            if config.get("method") == "POST":
                self.assertIn("body", config, stream_name)


if __name__ == "__main__":
    unittest.main()
