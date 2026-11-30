import copy
import unittest
from unittest.mock import MagicMock, patch

import tap_hubspot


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


if __name__ == "__main__":
    unittest.main()
