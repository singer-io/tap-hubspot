# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import (
    get_current_sync_start,
    write_current_sync_start
)
from tap_hubspot.streams.contacts_by_company import CONTACTS_BY_COMPANY
from tap_hubspot.streams.crm_history import CrmHistoryStream


# Listing only finds the companies that changed (`id` and `updatedAt`); they are then read in full with their
# property history by `Companies.read_objects`.
default_company_params = {
    'limit': 100
}

# Number of company ids handed to `contacts_by_company` at once
CONTACTS_BY_COMPANY_BATCH_SIZE = 250

# The bookmark key of the releases that read the companies from the v2 endpoints (`hs_lastmodifieddate` property)
PREVIOUS_BOOKMARK_KEY = 'property_hs_lastmodifieddate'


class Companies(CrmHistoryStream):
    tap_stream_id = "companies"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]
    children = [CONTACTS_BY_COMPANY]
    batch_endpoint = "companies_batch_read"

    # The listing/batch read/offset/child handling is kept in one method
    def sync(self, state, parent_obj=None):  # pylint: disable=too-many-statements
        mdata = self.metadata
        bumble_bee = Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING)
        bookmark_key = 'updatedAt'

        # An existing connection keeps its position: the bookmark of the previous replication key is used until
        # this stream has written its own.
        start = utils.strptime_to_utc(self.get_start(state, bookmark_key, older_bookmark_key=PREVIOUS_BOOKMARK_KEY))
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

            # Resuming an interrupted sync only needs the listing cursor of `companies`: the associations of
            # every company of a page are written before the cursor of the next page is stored (see below), so
            # nothing before the stored cursor is missing. The offset of `contacts_by_company` is only a progress
            # marker and is not used as a listing cursor (the API does not guarantee that a company id can be one).
            # If the sync stopped within a page, that page is read again, so a few records may get duplicated.

        # The pager writes the cursor into the params it is given, so never hand it the shared module-level dict
        params = dict(default_company_params)
        # This list collects the recently modified company ids to extract `contacts_by_company` records in batch
        company_ids = []
        with bumble_bee:
            for page in self.iter_pages(state, url, params):
                modified_ids, max_bk_value = self.changed_ids(page, start, max_bk_value)

                for company in self.read_objects(modified_ids, property_names):
                    record = bumble_bee.transform(company, schema, mdata)
                    singer.write_record("companies", record, self.stream_alias, time_extracted=utils.now())

                if contacts_by_company:
                    company_ids += modified_ids

                    while len(company_ids) >= CONTACTS_BY_COMPANY_BATCH_SIZE:
                        state = contacts_by_company.sync_batch(
                            state,
                            company_ids[:CONTACTS_BY_COMPANY_BATCH_SIZE],
                            mdata
                        )
                        company_ids = company_ids[CONTACTS_BY_COMPANY_BATCH_SIZE:]

                    # Flush remaining IDs before iter_pages advances the parent cursor.
                    if company_ids:
                        state = contacts_by_company.sync_batch(
                            state, company_ids, mdata
                        )
                        company_ids = []

        if contacts_by_company:
            # Every batch is complete: the progress marker of `contacts_by_company` is no longer needed
            state = singer.clear_offset(state, "contacts_by_company")

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, current_sync_start)
        state = singer.write_bookmark(state, 'companies', bookmark_key, utils.strftime(new_bookmark))
        state = write_current_sync_start(state, 'companies', None)
        singer.write_state(state)
        return state
