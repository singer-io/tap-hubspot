import os

from tap_tester.base_suite_tests.base_case import BaseCase


class HubspotBaseTest(BaseCase):
    """
    Setup expectations for test sub classes.
    Metadata describing streams. A bunch of shared methods that are used
    in tap-tester tests. Shared tap-specific methods (as needed).
    """
    start_date = "2026-01-01T00:00:00Z"
    IS_FORBIDDEN_STREAM = "is_forbidden_stream"
    PARENT_TAP_STREAM_ID = "parent-tap-stream-id"

    @staticmethod
    def tap_name():
        """The name of the tap."""
        return "tap-hubspot"

    @staticmethod
    def get_type():
        return "platform.hubspot"

    @classmethod
    def expected_metadata(cls):
        """The expected streams and metadata about the streams"""
        return  {
            "campaigns": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.OBEYS_START_DATE: False
            },
            "companies": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 100,
            },
            "contact_lists": {
                cls.PRIMARY_KEYS: {"listId"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 98,
            },
            "list_memberships": {
                cls.PRIMARY_KEYS: {"recordId", "listId"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"membershipTimestamp"},
                cls.OBEYS_START_DATE: True,
                cls.PARENT_TAP_STREAM_ID: "contact_lists",
                cls.API_LIMIT: 100,
            },
            "contacts": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True
            },
            "contacts_by_company": {
                cls.PRIMARY_KEYS: {"company-id", "contact-id"},
                cls.REPLICATION_METHOD: cls.FULL_TABLE,
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True,
                cls.PARENT_TAP_STREAM_ID: "companies"
            },
            "deal_pipelines": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True
            },
            "deals": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.OBEYS_START_DATE: True,
                cls.API_LIMIT: 100,
            },
            "email_events": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"startTimestamp"},
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True
            },
            "engagements": {
                cls.PRIMARY_KEYS: {"engagement_id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"lastUpdated"},
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True
            },
            "forms": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.API_LIMIT: 98,
                cls.OBEYS_START_DATE: True
            },
            "form_submissions": {
                cls.PRIMARY_KEYS: {"conversionId"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"submittedAt"},
                cls.OBEYS_START_DATE: True,
                cls.PARENT_TAP_STREAM_ID: "forms"
            },
            "owners": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.OBEYS_START_DATE: True  # TODO is this a BUG?
            },
            "subscription_changes": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"occurredAt"},
                cls.API_LIMIT: 100,
                cls.IS_FORBIDDEN_STREAM: True,
                cls.OBEYS_START_DATE: True
            },
            "workflows": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.IS_FORBIDDEN_STREAM: True,
                cls.OBEYS_START_DATE: True
            },
            "tickets": {
                cls.PRIMARY_KEYS: {"id"},
                cls.REPLICATION_METHOD: cls.INCREMENTAL,
                cls.REPLICATION_KEYS: {"updatedAt"},
                cls.API_LIMIT: 100,
                cls.OBEYS_START_DATE: True
            },
        }

    @staticmethod
    def get_credentials():
        """Authentication information for the test account."""
        credentials_dict = {}
        creds = {'refresh_token': 'TAP_HUBSPOT_REFRESH_TOKEN',
                    'client_secret': 'TAP_HUBSPOT_CLIENT_SECRET',
                    'redirect_uri':  'TAP_HUBSPOT_REDIRECT_URI',
                    'client_id':     'TAP_HUBSPOT_CLIENT_ID'
                    }

        for cred in creds:
            credentials_dict[cred] = os.getenv(creds[cred])

        return credentials_dict

    def get_properties(self, original: bool = True):
            """Configuration of properties required for the tap."""
            return {
                "start_date": self.start_date
            }

    def expected_inaccessible_streams(self):
        """Return streams that are inaccessible (forbidden) for this account and should be absent from the catalog."""
        return {
            stream_name
            for stream_name, metadata in self.expected_metadata().items()
            if metadata.get(self.IS_FORBIDDEN_STREAM, False)
        }

    def expected_check_streams(self):
        """Return expected streams, excluding streams that are inaccessible (forbidden) for this account."""
        return set(self.expected_metadata().keys()) - self.expected_inaccessible_streams()

    def expected_stream_names(self):
        """Return streams expected to be present in the discovered catalog."""
        return self.expected_check_streams()
