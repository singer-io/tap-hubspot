# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions

def get_engagements_cursor(state, start):
    # Continue from the opaque cursor written after a successful modified/after sync.
    cursor = singer.get_bookmark(state, 'engagements', 'cursor')
    if cursor:
        return cursor

    # Support older state that stored the modified/after cursor as the after bookmark.
    previous_after = singer.get_bookmark(state, 'engagements', 'after')
    if previous_after:
        return previous_after

    # Migrate timestamp-based state by seeding modified/after with epoch millis.
    return int(utils.strptime_to_utc(start).timestamp() * 1000)


class Engagements(BaseStream):
    tap_stream_id = "engagements"
    key_properties = ["engagement_id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["lastUpdated"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'lastUpdated'
        self.write_schema(schema)
        start = self.get_start(state, bookmark_key)

        LOGGER.info("sync_engagements from %s", start)

        url = get_url("engagements_modified_after")

        inflight = singer.get_offset(state, 'engagements')
        if inflight and inflight.get('after'):
            cursor = inflight['after']
        else:
            cursor = get_engagements_cursor(state, start)

        params = {
            'limit': int(self.client.config.get('engagements_page_size') or 190),
            'after': cursor,
        }
        top_level_key = "results"

        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            with metrics.record_counter('engagements') as counter:
                while True:
                    data = self.client.request(url, dict(params)).json()

                    if data.get(top_level_key) is None:
                        raise RuntimeError("Unexpected API response: {} not in {}".format(top_level_key, data.keys()))

                    cursor = data.get('after', cursor)

                    for engagement in data[top_level_key]:
                        record = bumble_bee.transform(lift_properties_and_versions(engagement), schema, mdata)
                        if start is None or record['engagement'][bookmark_key] >= start:
                            record['engagement_id'] = record['engagement']['id']
                            record[bookmark_key] = record['engagement'][bookmark_key]
                            singer.write_record("engagements", record, self.stream_alias, time_extracted=time_extracted)
                            counter.increment()

                    if not data.get('hasMore', False):
                        break

                    params['after'] = cursor
                    state = singer.set_offset(state, 'engagements', 'after', cursor)
                    singer.write_state(state)

                LOGGER.info('Fetched %d engagements records', counter.value)

        state = singer.clear_offset(state, 'engagements')
        state = singer.write_bookmark(state, 'engagements', 'cursor', cursor)
        state = singer.clear_bookmark(state, 'engagements', bookmark_key)
        state = singer.clear_bookmark(state, 'engagements', 'after')
        state = singer.clear_bookmark(state, 'engagements', 'current_sync_start')
        singer.write_state(state)
        return state
