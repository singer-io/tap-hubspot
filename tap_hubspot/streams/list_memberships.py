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

    # State of the current sync, filled in by setup().
    schema = None
    start = None
    max_bk_value = None
    sync_start_time = None
    seen_memberships = None

    def setup(self, state):
        """Initialize the child stream once before processing parent lists."""
        self.schema = self.load_schema()
        self.write_schema(self.schema)

        self.start = self.get_start(state)
        self.max_bk_value = self.start
        self.sync_start_time = utils.now()
        self.seen_memberships = set()

        LOGGER.info("sync list_memberships from %s", self.start)

    def sync(self, state, parent_obj=None):
        """Sync memberships for one list without advancing the shared bookmark."""
        list_id = parent_obj['listId']
        bookmark_key = self.replication_keys[0]
        mdata = self.metadata
        params = {
            'limit': 250
        }
        url = get_url("list_memberships", list_id=list_id)
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for row in self.get_v3_records(url, params, "results", "paging"):
                record = bumble_bee.transform(
                    lift_properties_and_versions(row),
                    self.schema,
                    mdata
                )
                record['listId'] = list_id

                record_key = (record['recordId'], record['listId'])

                if record[bookmark_key] >= self.start:
                    if record_key not in self.seen_memberships:
                        singer.write_record(
                            "list_memberships",
                            record,
                            self.stream_alias,
                            time_extracted=time_extracted
                        )
                        self.seen_memberships.add(record_key)

                if record[bookmark_key] >= self.max_bk_value:
                    self.max_bk_value = record[bookmark_key]

        # Do not write the shared bookmark here. More parent lists may remain.
        return state

    def finish(self, state):
        """Advance the child bookmark once after all parent lists are processed."""
        bookmark_key = self.replication_keys[0]

        # Do not bookmark past the start of this sync. This allows records
        # updated while the sync is running to be picked up next time.
        new_bookmark = (
            min(
                utils.strptime_to_utc(self.max_bk_value),
                self.sync_start_time
            )
            if self.max_bk_value
            else self.sync_start_time
        )

        state = singer.write_bookmark(
            state,
            self.tap_stream_id,
            bookmark_key,
            utils.strftime(new_bookmark)
        )
        singer.write_state(state)

        return state
