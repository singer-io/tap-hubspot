from base import HubspotBaseTest
from tap_tester.base_suite_tests.bookmark_test import BookmarkTest


class HubspotBookMarkTest(BookmarkTest, HubspotBaseTest):
    """Test tap sets a bookmark and respects it for the next sync of a
    stream."""
    bookmark_format = "%Y-%m-%dT%H:%M:%S.%fZ"
    initial_bookmarks = {
        "bookmarks": {
            "companies": {"updatedAt": "2026-03-22T00:00:00Z"},
            "contact_lists": {"updatedAt": "2026-03-22T00:00:00Z"},
            "contacts": {"updatedAt": "2026-03-23T00:00:00Z"},
            "deal_pipelines": {"updatedAt": "2026-06-07T00:00:00Z"},
            "deals": {"updatedAt": "2026-06-25T00:00:00Z"},
            "engagements": {"lastUpdated": "2014-08-22T00:00:00Z"},
            "forms": {"updatedAt": "2026-03-22T00:00:00Z"},
            "list_memberships": {"membershipTimestamp": "2026-03-22T00:00:00Z"},
            "tickets": {"updatedAt": "2026-03-22T00:00:00Z"},
        }
    }

    @staticmethod
    def name():
        return "tap_tester_hubspot_bookmark_test"

    def streams_to_test(self):
        streams_to_exclude = {
           # No access to this stream
           "workflows",
           "subscription_changes",
           # Insufficient test data available for these streams
           "email_events",
           "form_submissions",
           "owners",
           # FULL_TABLE streams - no bookmark support
           "campaigns",
           "contacts_by_company",
        }
        return self.expected_stream_names().difference(streams_to_exclude)
