# pylint: disable=line-too-long,duplicate-code
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class ListMemberships(BaseStream):
    tap_stream_id = "list_memberships"
    key_properties = ["recordId", "listId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["membershipTimestamp"]
    parent = "contact_lists"

    # State of the current sync, filled in by setup()
    schema = None
    start = None
    max_bk_value = None

    def setup(self, state):
        """Called by the parent stream before it reads its records."""
        self.schema = self.load_schema()
        self.write_schema(self.schema)

        self.start = self.get_start(state)
        self.max_bk_value = self.start
        LOGGER.info("sync list_memberships from %s", self.start)

    def sync(self, state, parent_obj=None):
        """Sync the memberships of one list (`parent_obj` is the list record)."""
        list_id = parent_obj['listId']
        bookmark_key = self.replication_keys[0]
        mdata = self.metadata
        params = {
            'limit': 250
        }
        url = get_url("list_memberships", list_id=list_id)
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            for row in self.get_v3_records(url, params, "results", "paging"):
                record = bumble_bee.transform(lift_properties_and_versions(row), self.schema, mdata)
                record['listId'] = list_id

                if record[bookmark_key] >= self.start:
                    singer.write_record("list_memberships", record, self.stream_alias, time_extracted=time_extracted)
                if record[bookmark_key] >= self.max_bk_value:
                    self.max_bk_value = record[bookmark_key]

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(utils.strptime_to_utc(self.max_bk_value), sync_start_time) if self.max_bk_value else sync_start_time
        state = singer.write_bookmark(state, 'list_memberships', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)

        return state
