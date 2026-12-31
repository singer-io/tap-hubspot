# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import LegacyOffsetStream, lift_properties_and_versions


class Campaigns(LegacyOffsetStream):
    # NB> no suitable bookmark is available: https://developers.hubspot.com/docs/methods/email/get_campaigns_by_id
    tap_stream_id = "campaigns"
    key_properties = ["id"]
    replication_method = "FULL_TABLE"
    replication_keys = []

    def write_schema(self, schema):
        # NB> the stream alias takes the `bookmark_properties` position of the SCHEMA message (existing
        # behaviour, kept so the emitted messages stay unchanged).
        singer.write_schema(self.tap_stream_id, schema, self.key_properties, self.stream_alias)

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        self.write_schema(schema)
        LOGGER.info("sync_campaigns(NO bookmarks)")
        url = get_url("campaigns_all")
        params = {'limit': 500}

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for row in self.gen_request(state, url, params, "campaigns", "hasMore", ["offset"], ["offset"]):
                record = self.client.request(get_url("campaigns_detail", campaign_id=row['id'])).json()
                record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
                singer.write_record("campaigns", record, self.stream_alias, time_extracted=utils.now())

        return state
