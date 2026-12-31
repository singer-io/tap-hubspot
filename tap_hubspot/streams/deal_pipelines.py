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

        # Prevent the bookmark from advancing beyond this sync's start time.
        sync_start_time = utils.now()
        data = self.client.request(get_url('deal_pipelines')).json()
        time_extracted = utils.now()

        # The endpoint returns all pipelines without pagination.
        if not isinstance(data, dict) or not isinstance(data.get('results'), list):
            response_type = (
                list(data) if isinstance(data, dict)
                else type(data).__name__
            )
            raise RuntimeError(
                f"Unexpected API response: results not in {response_type}"
            )

        if ((data.get('paging') or {}).get('next') or {}).get('after'):
            raise RuntimeError(
                "Unexpected API response: the deal pipelines endpoint returned a next page"
            )

        without_update_time = 0
        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for row in data['results']:
                record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                # Write records without updatedAt, but don't use them to advance the bookmark.
                modified_time = utils.strptime_to_utc(row[bookmark_key]) if row.get(bookmark_key) else None
                if modified_time is None:
                    without_update_time += 1
                if modified_time is None or modified_time >= start_dt:
                    singer.write_record("deal_pipelines", record, self.stream_alias, time_extracted=time_extracted)
                if modified_time and modified_time >= max_bk_value:
                    max_bk_value = modified_time

        if without_update_time:
            LOGGER.warning(
                "deal_pipelines: %d pipeline(s) without updatedAt were written without a bookmark",
                without_update_time
            )

        # Keep the bookmark within the current sync window.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, 'deal_pipelines', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state
