from base import HubspotBaseTest
from tap_tester.base_suite_tests.all_fields_test import AllFieldsTest


class HubspotDiscoveryTest(AllFieldsTest, HubspotBaseTest):
    """Ensure running the tap with all streams and fields selected results in
    the replication of all fields."""
    KNOWN_EXTRA_FIELDS = {
        'deals': {
            'property_hs_date_entered_1258834',
            'property_hs_time_in_example_stage1660743867503491_315775040',
        },
    }

    KNOWN_MISSING_FIELDS = {
        'contacts': {
            'objectWriteTraceId',
        },
        'contact_lists': {
            'authorId',
            'teamIds',
            'internal',
            'ilsFilterBranch',
            'limitExempt',
            'deletedAt'
        },
        'email_events': {
            'portalSubscriptionStatus',
            'attempt',
            'source',
            'subscriptions',
            'sourceId',
            'replyTo',
            'suppressedMessage',
            'bcc',
            'suppressedReason',
            'cc',
        },
        'engagements': {
            'scheduledTasks',
        },
        'workflows': {
            'migrationStatus',
            'updateSource',
            'description',
            'originalAuthorUserId',
            'lastUpdatedByUserId',
            'creationSource',
            'portalId',
            'contactCounts',
        },
        'owners': {
            'activeSalesforceId',
            # Field is returned by API but not listed in official Hubspot documentation
            'userIdIncludingInactive',
            'type',
            'teams'
        },
        'forms': {
            'alwaysCreateNewCompany',
            'themeColor',
            'publishAt',
            'editVersion',
            'embedVersion',
            'enrichable',
            'themeName',
            'style',
            'spamNotificationsEnabled',
            'captchaVersion',
            'spamNotificationsRecipients',
            'thankYouMessageJson',
            'createMarketableContact',
            'kickbackEmailWorkflowId',
            'businessUnitId',
            'portableKey',
            'parentId',
            'kickbackEmailsJson',
            'unpublishAt',
            'internalUpdatedAt',
            'multivariateTest',
            'publishedAt',
            'customUid',
            'isPublished',
            'paymentSessionTemplateIds',
            'selectedExternalOptions',
            'captchaVersion',  # New field returned by API
            'spamNotificationsEnabled',  # New field returned by API
            'spamNotificationsRecipients',  # New field returned by API
            'processDeal',
            'archivedAt'
        },
        'companies': {
            'mergeAudits',
            'stateChanges',
            'isDeleted',
            'additionalDomains',
            'property_hs_analytics_latest_source',
            'property_hs_analytics_latest_source_data_2',
            'property_hs_analytics_latest_source_data_1',
            'property_hs_analytics_latest_source_timestamp',
            'archivedAt'
        },
        'campaigns': {
            'lastProcessingStateChangeAt',
            'lastProcessingFinishedAt',
            'processingState',
            'lastProcessingStartedAt',
            'numQueued',
            'subType'
        },
        'deals': {
            'imports',
            'property_hs_num_associated_deal_splits',
            'property_hs_is_active_shared_deal',
            'property_hs_is_deal_split',
            'property_hs_is_active_shared_deal',
            'stateChanges',
            'property_hs_num_associated_active_deal_registrations',
            'property_hs_num_associated_deal_registrations',
            'property_hs_analytics_latest_source',
            'property_hs_analytics_latest_source_timestamp_contact',
            'property_hs_analytics_latest_source_data_1_contact',
            'property_hs_analytics_latest_source_timestamp',
            'property_hs_analytics_latest_source_data_1',
            'property_hs_analytics_latest_source_contact',
            'property_hs_analytics_latest_source_company',
            'property_hs_analytics_latest_source_data_1_company',
            'property_hs_analytics_latest_source_data_2_company',
            'property_hs_analytics_latest_source_data_2',
            'property_hs_analytics_latest_source_data_2_contact',
            'property_hs_deal_score',
            'property_hs_is_active_shared_deal',
            'property_hs_v2_date_entered_appointmentscheduled',
            'property_hs_v2_date_exited_appointmentscheduled',
            'property_hs_v2_latest_time_in_appointmentscheduled',
            'property_hs_v2_cumulative_time_in_appointmentscheduled',
            'property_hs_v2_date_entered_qualifiedtobuy',
            'property_deal_currency_code',
            'archivedAt'
        },
        'deal_pipelines': {
            'archivedAt'
        },
        'subscription_changes':{
            'normalizedEmailId'
        }
    }

    @staticmethod
    def name():
        return "tap_tester_hubspot_all_fields_test"

    def streams_to_test(self):
        streams_to_exclude = {
            # No access to this stream
            "workflows",
            "subscription_changes",
            # Insufficient test data available for these streams
            "email_events",
            "form_submissions"
        }
        return self.expected_stream_names().difference(streams_to_exclude)
