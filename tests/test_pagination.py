from base import HubspotBaseTest
from tap_tester.base_suite_tests.pagination_test import PaginationTest


class HubspotPaginationTest(PaginationTest, HubspotBaseTest):
    """Ensure tap can replicate multiple pages of data for streams that use pagination."""

    @staticmethod
    def name():
        return "tap_tester_hubspot_pagination_test"

    def streams_to_test(self):
        streams_to_exclude = {
            # No access to this stream
            "workflows",
            "subscription_changes",
            # Insufficient test data available for these streams
            "email_events",
            "form_submissions",
            "owners",
            "campaigns",
            "deal_pipelines",
        }
        return self.expected_stream_names().difference(streams_to_exclude)
