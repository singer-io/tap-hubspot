from base import HubspotBaseTest
from tap_tester.base_suite_tests.automatic_fields_test import MinimumSelectionTest


class HubspotAutomaticFields(MinimumSelectionTest, HubspotBaseTest):
    """Test that with no fields selected for a stream automatic fields are
    still replicated."""

    @staticmethod
    def name():
        return "tap_tester_hubspot_automatic_fields_test"

    def expected_automatic_fields(self, stream):
        expected = super().expected_automatic_fields(stream)

        if stream == "engagements":
            expected.add("engagement")

        return expected

    def streams_to_test(self):
        streams_to_exclude = {
            "workflows",
            "subscription_changes",
            "email_events",
            "form_submissions"
        }
        return self.expected_stream_names().difference(streams_to_exclude)
