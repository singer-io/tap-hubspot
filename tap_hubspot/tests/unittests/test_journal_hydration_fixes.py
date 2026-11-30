import copy
import datetime
import unittest
from unittest.mock import MagicMock, patch

import tap_hubspot
from tap_hubspot import journal_hydration
from tap_hubspot.journal_hydration import JournalRun
from tap_hubspot.webhooks_journal import ObjectChanges


def utc(*args):
    return datetime.datetime(*args, tzinfo=datetime.timezone.utc)


def response(status_code, body=None):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body
    return resp


def selected_catalog(stream_id, schema=None):
    return {"stream": stream_id, "tap_stream_id": stream_id, "table_name": stream_id, "schema": schema or {},
            "metadata": [{"breadcrumb": [], "metadata": {"selected": True}}]}


def company(company_id):
    return {"companyId": company_id,
            "properties": {"hs_lastmodifieddate": {"value": "1762000000000", "timestamp": 1762000000000}}}


COMPANY_SCHEMA = {"type": "object", "properties": {"companyId": {"type": ["null", "integer"]}}}
SCHEMAS = {"companies": COMPANY_SCHEMA,
           "contacts_by_company": {"type": "object", "properties": {"company-id": {"type": ["null", "string"]},
                                                                    "contact-id": {"type": ["null", "string"]}}}}


class ConfigTestCase(unittest.TestCase):

    def setUp(self):
        saved = copy.deepcopy(tap_hubspot.CONFIG)
        self.addCleanup(lambda: (tap_hubspot.CONFIG.clear(), tap_hubspot.CONFIG.update(saved)))
        tap_hubspot.CONFIG.update({"start_date": "2020-01-01T00:00:00Z", "access_token": "oauth-token",
                                   "api_key": None, "hapikey": None})


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(COMPANY_SCHEMA))
class TestCompaniesPollTwiceInOneRun(ConfigTestCase):

    def test_second_companies_poll_starts_from_the_first_page(self, _load, _wr, _ws, _wst):
        pages = [response(200, {"companies": [company(1)], "has-more": True, "offset": 5}),
                 response(200, {"companies": [company(2)], "has-more": False})]
        listed_params = []

        def request(url, params=None, **_kwargs):
            if url == tap_hubspot.get_url("companies_all"):
                listed_params.append(dict(params))
                return pages[(len(listed_params) - 1) % 2]
            return response(200, company(int(url.split("/")[-1])))

        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies")]})
        with patch("tap_hubspot.request", side_effect=request):
            for _ in range(2):
                tap_hubspot.sync_companies({"currently_syncing": "companies"}, ctx)

        self.assertEqual([params.get("offset") for params in listed_params], [None, 5, None, 5])
        self.assertNotIn("offset", tap_hubspot.default_company_params)


@patch("singer.write_state")
@patch("singer.write_schema")
@patch("singer.write_record")
@patch("tap_hubspot.load_schema", side_effect=lambda stream_id: copy.deepcopy(SCHEMAS[stream_id]))
class TestJournalContactsByCompany(ConfigTestCase):

    def test_journal_companies_write_contacts_by_company_without_an_offset(self, _load, write_record, _ws, write_state):
        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies"),
                                               selected_catalog("contacts_by_company")]})
        associations = response(200, {"results": [{"from": {"id": "9"}, "to": [{"id": "40"}]}]})
        with patch("tap_hubspot.request", return_value=response(200, company(9))), \
             patch("tap_hubspot.post_search_endpoint", return_value=associations):
            state = journal_hydration.hydrate_and_emit({}, ctx, "companies", ObjectChanges(["9"], []),
                                                       utc(2026, 12, 1), JournalRun())

        self.assertIn(("contacts_by_company", {"company-id": "9", "contact-id": "40"}),
                      [(call.args[0], call.args[1]) for call in write_record.call_args_list])
        self.assertIsNone(tap_hubspot.singer.get_offset(state, "contacts_by_company"))
        for call in write_state.call_args_list:
            self.assertIsNone(tap_hubspot.singer.get_offset(call.args[0], "contacts_by_company"))

    def test_polling_still_resumes_contacts_by_company_from_its_offset(self, _load, _wr, _ws, _wst):
        ctx = tap_hubspot.Context({"streams": [selected_catalog("companies"),
                                               selected_catalog("contacts_by_company")]})
        associations = response(200, {"results": []})
        with patch("tap_hubspot.post_search_endpoint", return_value=associations):
            state = tap_hubspot._sync_contacts_by_company_batch_read(  # pylint: disable=protected-access
                {"currently_syncing": "companies"}, ctx, [7, 9])
        self.assertEqual(tap_hubspot.singer.get_offset(state, "contacts_by_company"), {"offset": 9})


class TestJournalSpecs(unittest.TestCase):

    def test_each_spec_bookmarks_the_key_polling_replicates_by(self):
        replication_keys = {stream.tap_stream_id: stream.replication_key for stream in tap_hubspot.STREAMS}
        for stream_id, spec in journal_hydration.JOURNAL_SPECS.items():
            with self.subTest(stream_id=stream_id):
                self.assertEqual(spec.bookmark_keys[0], replication_keys[stream_id])
        self.assertEqual(journal_hydration.CUSTOM_OBJECT_SPEC.bookmark_keys[0], "updatedAt")

    def test_unknown_streams_are_read_as_custom_objects(self):
        self.assertIs(journal_hydration.get_spec("cars"), journal_hydration.CUSTOM_OBJECT_SPEC)


class TestCustomObjectTypeIds(unittest.TestCase):

    @patch("tap_hubspot.gen_request_custom_objects", return_value=[
        {"name": "cars", "objectTypeId": "2-555"}, {"name": "contacts", "objectTypeId": "2-9"}])
    def test_sync_mode_returns_each_custom_object_stream_with_its_object_type_id(self, _schemas):
        catalog = {"streams": [selected_catalog("cars"), selected_catalog("custom_object_contacts")]}
        with patch("tap_hubspot.STREAMS", list(tap_hubspot.STREAMS)):
            custom_objects = tap_hubspot.generate_custom_streams("SYNC", catalog)
            self.assertIn("cars", [stream.tap_stream_id for stream in tap_hubspot.STREAMS])
        self.assertEqual(custom_objects, {"cars": "2-555", "custom_object_contacts": "2-9"})
        self.assertEqual(journal_hydration.get_journal_stream_ids_by_type(custom_objects)["2-555"], "cars")


class TestPolledStreamErrors(ConfigTestCase):

    @patch("singer.write_state")
    def test_unavailable_stream_error_is_logged_without_credentials(self, _write_state):
        sync = MagicMock(side_effect=tap_hubspot.SourceUnavailableException(b"oauth-token Bearer abc.def"))
        stream = tap_hubspot.Stream("owners", sync, ["id"], "updatedAt", "INCREMENTAL")
        with self.assertLogs(tap_hubspot.LOGGER, level="ERROR") as logs:
            tap_hubspot.sync_stream({}, tap_hubspot.Context({"streams": []}), stream, {})
        self.assertNotIn("oauth-token", "".join(logs.output))
        self.assertNotIn("abc.def", "".join(logs.output))


if __name__ == "__main__":
    unittest.main()
