# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class ContactLists(BaseStream):
    tap_stream_id = "contact_lists"
    key_properties = ["listId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]
    children = ["list_memberships"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'updatedAt'
        self.write_schema(schema)

        start = self.get_start(state, bookmark_key)
        max_bk_value = start

        LOGGER.info("sync_contact_lists from %s", start)

        list_memberships = self.get_child("list_memberships")
        if list_memberships:
            list_memberships.setup(state)

        url = get_url("contact_lists")
        has_synced_data = False

        # HubSpot's /crm/lists/2026-09/search endpoint enforces a hard 10,000 record offset ceiling.
        # To maximize coverage:
        #   - Historic sync (no bookmark): Fetch in BOTH ascending and descending order of HS_UPDATED_AT.
        #     This gives up to ~20K unique records. After the ascending pass, `start` is updated to
        #     `max_bk_value` so the descending pass only emits records newer than what was already seen,
        #     effectively deduplicating (with at most 1 record overlap at the boundary).
        #   - Incremental sync (bookmark present): Fetch only in descending order (-HS_UPDATED_AT).
        #     This retrieves the latest 10K updated records. Records older than the bookmark are
        #     still iterated (for list_memberships) but not written to contact_lists output.
        # Limitation: If total lists exceed ~20K, records in the "middle" may be missed on historic sync.
        if not singer.get_bookmark(state, "contact_lists", bookmark_key):
            sort_options = ["HS_UPDATED_AT", "-HS_UPDATED_AT"]
        else:
            sort_options = ["-HS_UPDATED_AT"]

        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()

        for _option in sort_options:
            body = {'count': 250, 'sort': _option}
            with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
                has_more = True
                while has_more:
                    data = self.client.post_search_endpoint(url, body).json()
                    for row in data["lists"]:
                        has_synced_data = True
                        record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                        if record[bookmark_key] >= start:
                            singer.write_record("contact_lists", record, self.stream_alias, time_extracted=utils.now())
                        if record[bookmark_key] >= max_bk_value:
                            max_bk_value = record[bookmark_key]

                        if list_memberships:
                            state = list_memberships.sync(state, parent_obj=row)

                    has_more = data.get('hasMore')
                    body["offset"] = data["offset"]

            # Update `start` so that the next pass (descending) only writes records
            # newer than what was already emitted in the ascending pass.
            start = max_bk_value
            if list_memberships:
                list_memberships.start = list_memberships.max_bk_value

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
        # Child stream list_memberships is INCREMENTAL and needs a bookmark even if no records are extracted
        if not has_synced_data and list_memberships:
            state = singer.write_bookmark(state, 'list_memberships', list_memberships.replication_keys[0], utils.strftime(new_bookmark))
        state = singer.write_bookmark(state, 'contact_lists', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)

        return state
