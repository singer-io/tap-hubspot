from base import HubspotBaseTest
from tap_tester.base_suite_tests.interrupted_sync_test import InterruptedSyncTest


class HubspotInterruptedSyncTest(InterruptedSyncTest, HubspotBaseTest):
    """Test tap sets a bookmark and respects it for the next sync of a
    stream."""

    @staticmethod
    def name():
        return "tap_tester_hubspot_interrupted_sync_test"

    def streams_to_test(self):
        return {
            "companies",
            "contacts",
            "tickets",
            "deals",
            "engagements",
            "forms",
            "owners",
            "deal_pipelines",
        }

    def manipulate_state(self):
        return {
            "currently_syncing": "companies",
            "bookmarks": {
                "contacts": {"updatedAt": "2026-01-01T00:00:00Z"},
                "deals": {"updatedAt": "2026-01-01T00:00:00Z"},
                "companies": {"updatedAt": "2026-01-01T00:00:00.00Z"},
            },
        }
