# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class FormSubmissions(BaseStream):
    tap_stream_id = "form_submissions"
    key_properties = ["conversionId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["submittedAt"]
    parent = "forms"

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
        LOGGER.info("sync form_submissions from %s", self.start)

    def sync(self, state, parent_obj=None):
        """Sync the submissions of one form (`parent_obj` is the form record)."""
        form_id = parent_obj['guid']
        bookmark_key = self.replication_keys[0]
        mdata = self.metadata
        url = get_url("form_submissions", form_id=form_id)
        params = {
            'limit': 50
        }
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            for row in self.get_v3_records(url, params, "results", "paging"):
                record = bumble_bee.transform(lift_properties_and_versions(row), self.schema, mdata)
                record['formId'] = form_id

                if record[bookmark_key] >= self.start:
                    singer.write_record("form_submissions", record, self.stream_alias, time_extracted=time_extracted)
                if record[bookmark_key] >= self.max_bk_value:
                    self.max_bk_value = record[bookmark_key]

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(utils.strptime_to_utc(self.max_bk_value), sync_start_time) if self.max_bk_value else sync_start_time
        state = singer.write_bookmark(state, 'form_submissions', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)

        return state
