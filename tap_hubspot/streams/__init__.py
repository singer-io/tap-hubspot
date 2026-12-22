from tap_hubspot.streams.campaigns import Campaigns
from tap_hubspot.streams.companies import Companies
from tap_hubspot.streams.contact_lists import ContactLists
from tap_hubspot.streams.contacts import Contacts
from tap_hubspot.streams.contacts_by_company import ContactsByCompany
from tap_hubspot.streams.deal_pipelines import DealPipelines
from tap_hubspot.streams.deals import Deals
from tap_hubspot.streams.email_events import EmailEvents
from tap_hubspot.streams.engagements import Engagements
from tap_hubspot.streams.form_submissions import FormSubmissions
from tap_hubspot.streams.forms import Forms
from tap_hubspot.streams.list_memberships import ListMemberships
from tap_hubspot.streams.owners import Owners
from tap_hubspot.streams.subscription_changes import SubscriptionChanges
from tap_hubspot.streams.tickets import Tickets
from tap_hubspot.streams.workflows import Workflows

# Registry of the standard streams, keyed by tap_stream_id. The order is the sync order.
# Custom objects are added at runtime (see custom_objects.generate_custom_streams).
STREAMS = {stream.tap_stream_id: stream for stream in [
    # Do these first as they are incremental
    SubscriptionChanges,
    EmailEvents,
    Contacts,
    Deals,
    Companies,
    Tickets,
    Owners,
    Forms,
    FormSubmissions,
    Workflows,
    ContactLists,
    ListMemberships,
    Engagements,
    DealPipelines,

    # Do these last as they are full table
    Campaigns,
    ContactsByCompany,
]}
