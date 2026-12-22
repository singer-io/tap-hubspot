# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import (
    get_current_sync_start,
    lift_properties_and_versions,
    write_current_sync_start
)
from tap_hubspot.streams.contacts_by_company import CONTACTS_BY_COMPANY
from tap_hubspot.streams.crm_history import CrmHistoryStream, to_legacy_record

# companies_recent only supports 10,000 results. If there are more than this,
# we'll need to use the companies_all endpoint
def use_recent_companies_endpoint(response):
    return response["total"] < 10000

# Listing only reads the properties needed to find the companies that changed; they are then read in full
# with their history by `Companies.read_objects`.
default_company_params = {
    'limit': 100, 'properties': "createdate,hs_lastmodifieddate"
}

# Number of company ids handed to `contacts_by_company` at once
CONTACTS_BY_COMPANY_BATCH_SIZE = 250


class Companies(CrmHistoryStream):
    tap_stream_id = "companies"
    key_properties = ["companyId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["property_hs_lastmodifieddate"]
    children = [CONTACTS_BY_COMPANY]
    batch_endpoint = "companies_batch_read"

    # The listing/batch read/offset/child handling is kept in one method
    def sync(self, state, parent_obj=None):  # pylint: disable=too-many-statements
        mdata = self.metadata
        bumble_bee = Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING)
        bookmark_key = 'property_hs_lastmodifieddate'
        bookmark_field_in_record = 'hs_lastmodifieddate'

        start = utils.strptime_to_utc(self.get_start(state, bookmark_key, older_bookmark_key=bookmark_field_in_record))
        LOGGER.info("sync_companies from %s", start)
        schema = self.load_schema()
        self.write_schema(schema)

        # Because this stream doesn't query by `lastUpdated`, it cycles
        # through the data set every time. The issue with this is that there
        # is a race condition by which records may be updated between the
        # start of this table's sync and the end, causing some updates to not
        # be captured, in order to combat this, we must store the current
        # sync's start in the state and not move the bookmark past this value.
        current_sync_start = get_current_sync_start(state, "companies") or utils.now()
        state = write_current_sync_start(state, "companies", current_sync_start)
        singer.write_state(state)

        url = get_url("companies_all")
        property_names = self.property_names()
        max_bk_value = start
        contacts_by_company = self.get_child(CONTACTS_BY_COMPANY)
        if contacts_by_company:
            contacts_by_company.write_schema()

            # This code handles the interrutped sync. When sync is interrupted,
            # last batch of `contacts_by_company` extraction may get interrupted.
            # So before ressuming, we should check between `companies` and `contacts_by_company`
            # whose offset is lagging behind and set that as an offset value for `companies`.
            # Both are company ids: the listing cursor of the objects API is the id of the next company.
            # Note, few of the records may get duplicated.
            if singer.get_offset(state, 'contacts_by_company', {}).get('offset'):
                companies_offset = singer.get_offset(state, 'companies', {}).get('after')
                contacts_by_company_offset = singer.get_offset(state, 'contacts_by_company').get('offset')
                if companies_offset and str(companies_offset).isdigit():
                    offset = min(int(companies_offset), contacts_by_company_offset)
                else:
                    offset = contacts_by_company_offset

                state = singer.set_offset(state, 'companies', 'after', str(offset))
                singer.write_state(state)

        # This list collects the recently modified company ids to extract `contacts_by_company` records in batch
        company_ids = []
        # The pager writes the cursor into the params it is given, so never hand it the shared module-level dict
        params = dict(default_company_params)
        with bumble_bee:
            for page in self.iter_pages(state, url, params):
                modified_ids, max_bk_value = self.changed_ids(page, start, max_bk_value)

                for company in self.read_objects(modified_ids, property_names):
                    record = to_legacy_record(company, 'companyId')
                    record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
                    singer.write_record("companies", record, self.stream_alias, time_extracted=utils.now())

                if contacts_by_company:
                    # Collect the recently modified company ids and, once a batch is complete, extract
                    # the `contacts_by_company` for the company ids collected
                    company_ids += modified_ids
                    while len(company_ids) >= CONTACTS_BY_COMPANY_BATCH_SIZE:
                        state = contacts_by_company.sync_batch(state, company_ids[:CONTACTS_BY_COMPANY_BATCH_SIZE], mdata)
                        company_ids = company_ids[CONTACTS_BY_COMPANY_BATCH_SIZE:]

        # Extract the records for last remaining company ids
        if contacts_by_company:
            state = contacts_by_company.sync_batch(state, company_ids, mdata)
            state = singer.clear_offset(state, "contacts_by_company")

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, current_sync_start)
        state = singer.write_bookmark(state, 'companies', bookmark_key, utils.strftime(new_bookmark))
        state = write_current_sync_start(state, 'companies', None)
        singer.write_state(state)
        return state
