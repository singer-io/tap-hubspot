from base import HubspotBaseTest
from tap_tester.base_suite_tests.start_date_test import StartDateTest


class HubspotStartDateTest(StartDateTest, HubspotBaseTest):
    """Instantiate start date according to the desired data set and run the
    test."""

    @staticmethod
    def name():
        return "tap_tester_hubspot_start_date_test"

    def streams_to_test(self):
        streams_to_exclude = {
            # Full-table replication: start_date is not applicable.
            "campaigns",
            "contacts_by_company",
            # Insufficient data or no records in the test account.
            "owners",
            "email_events",
            "form_submissions",
            "deal_pipelines",
            # Inaccessible streams.
            "subscription_changes",
            "workflows",
        }
        return self.expected_stream_names().difference(streams_to_exclude)

    @property
    def start_date_1(self):
        return "2026-01-01T00:00:00Z"

    @property
    def start_date_2(self):
        return "2026-09-27T00:00:00Z"
