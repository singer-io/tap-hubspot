# pylint: disable=line-too-long,duplicate-code
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class Workflows(BaseStream):
    tap_stream_id = "workflows"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'updatedAt'
        self.write_schema(schema)
        start = self.get_start(state, bookmark_key)
        max_bk_value = start

        state = singer.write_bookmark(state, 'workflows', bookmark_key, max_bk_value)
        singer.write_state(state)

        LOGGER.info("sync_workflows from %s", start)

        data = self.client.request(get_url("workflows")).json()
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            for row in data['workflows']:
                record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                if record[bookmark_key] >= start:
                    singer.write_record("workflows", record, self.stream_alias, time_extracted=time_extracted)
                if record[bookmark_key] >= max_bk_value:
                    max_bk_value = record[bookmark_key]

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
        state = singer.write_bookmark(state, 'workflows', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state
