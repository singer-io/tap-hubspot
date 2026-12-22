# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class DealPipelines(BaseStream):
    tap_stream_id = "deal_pipelines"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'updatedAt'
        self.write_schema(schema)
        LOGGER.info('sync_deal_pipelines')
        start = self.get_start(state, bookmark_key)
        start_dt = utils.strptime_to_utc(start)
        max_bk_value = start_dt

        state = singer.write_bookmark(state, 'deal_pipelines', bookmark_key, start)
        singer.write_state(state)

        LOGGER.info("sync_deal_pipelines from %s", start)

        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        data = self.client.request(get_url('deal_pipelines')).json()
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for row in data['results']:
                record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                modified_time = utils.strptime_to_utc(row[bookmark_key])
                if modified_time >= start_dt:
                    singer.write_record("deal_pipelines", record, self.stream_alias, time_extracted=time_extracted)
                if modified_time >= max_bk_value:
                    max_bk_value = modified_time
        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, 'deal_pipelines', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state
