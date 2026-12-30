from base import HubspotBaseTest
from tap_tester.base_suite_tests.discovery_test import DiscoveryTest


class HubspotDiscoveryTest(DiscoveryTest, HubspotBaseTest):
    """Test tap discovery mode and metadata conforms to standards."""

    @staticmethod
    def name():
        return "tap_tester_hubspot_discovery_test"

    def expected_automatic_fields(self, stream):
        expected = super().expected_automatic_fields(stream)

        if stream == "engagements":
            expected.add("engagement")

        return expected

    def streams_to_test(self):
        streams_to_exclude = {
            "email_events"
        }
        return self.expected_stream_names().difference(streams_to_exclude)
