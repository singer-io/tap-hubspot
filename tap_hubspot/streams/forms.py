import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream


class Forms(BaseStream):
    tap_stream_id = "forms"
    key_properties = ["id"]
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

        # Retrieve HubSpot forms using the maximum page size.
        params = {'formTypes': 'hubspot', 'limit': 100}
        url = get_url("forms")
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # Keep the bookmark within the current sync window.
            sync_start_time = utils.now()
            # Read all pages using cursor-based pagination.
            for row in self.get_v3_records(url, params, "results", "paging"):
                record = bumble_bee.transform(row, schema, mdata)

                # Write records without updatedAt without advancing the bookmark.
                updated_at = record.get(bookmark_key)
                if updated_at is None or updated_at >= start:
                    singer.write_record("forms", record, self.stream_alias, time_extracted=time_extracted)
                if updated_at is not None and updated_at >= max_bk_value:
                    max_bk_value = updated_at

                if form_submissions:
                    state = form_submissions.sync(state, parent_obj=row)

        # Prevent the bookmark from advancing beyond the sync start.
        new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)

        # Advance the shared child bookmark only after all forms are processed.
        if form_submissions:
            state = form_submissions.finish(state)
        state = singer.write_bookmark(state, 'forms', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)

        return state
