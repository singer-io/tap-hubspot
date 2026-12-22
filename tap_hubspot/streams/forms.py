# pylint: disable=line-too-long,duplicate-code
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class Forms(BaseStream):
    tap_stream_id = "forms"
    key_properties = ["guid"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]
    children = ["form_submissions"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'updatedAt'

        self.write_schema(schema)
        start = self.get_start(state, bookmark_key)
        max_bk_value = start

        LOGGER.info("sync_forms from %s", start)

        form_submissions = self.get_child("form_submissions")
        if form_submissions:
            form_submissions.setup(state)

        data = self.client.request(get_url("forms")).json()
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            has_synced_data = False
            for row in data:
                has_synced_data = True
                record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)

                if record[bookmark_key] >= start:
                    singer.write_record("forms", record, self.stream_alias, time_extracted=time_extracted)
                if record[bookmark_key] >= max_bk_value:
                    max_bk_value = record[bookmark_key]

                if form_submissions:
                    state = form_submissions.sync(state, parent_obj=row)

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
        # Child stream form_submissions is INCREMENTAL and needs a bookmark even if no records are extracted
        if not has_synced_data and form_submissions:
            state = singer.write_bookmark(state, 'form_submissions', form_submissions.replication_keys[0], utils.strftime(new_bookmark))
        state = singer.write_bookmark(state, 'forms', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)

        return state
