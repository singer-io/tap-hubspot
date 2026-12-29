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
    sync_start_time = None

    def setup(self, state):
        """Called by the parent stream before it reads its records."""
        self.schema = self.load_schema()
        self.write_schema(self.schema)

        self.start = utils.strptime_to_utc(self.get_start(state))
        self.max_bk_value = self.start
        # To handle records submitted between start of the table sync and the end,
        # the bookmark does not move past the start of the sync.
        self.sync_start_time = utils.now()
        LOGGER.info("sync form_submissions from %s", self.start)

    def sync(self, state, parent_obj=None):
        """
        Write the submissions of one form (`parent_obj` is the form record).
        The bookmark is shared by all forms and is only moved by `finish`, once every form has been read.
        """
        form_id = parent_obj['id']
        bookmark_key = self.replication_keys[0]
        mdata = self.metadata
        url = get_url("form_submissions", form_id=form_id)
        params = {
            'limit': 50
        }
        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for row in self.get_v3_records(url, params, "results", "paging"):
                record = bumble_bee.transform(lift_properties_and_versions(row), self.schema, mdata)
                record['formId'] = form_id

                submitted_at = utils.strptime_to_utc(record[bookmark_key])
                if submitted_at >= self.start:
                    singer.write_record(
                        "form_submissions", record, self.stream_alias, time_extracted=time_extracted
                    )
                if submitted_at >= self.max_bk_value:
                    self.max_bk_value = submitted_at

        return state

    def finish(self, state):
        """
        Move the shared bookmark once the submissions of EVERY form have been written. Moving it after each form
        would let an interrupted sync skip the older submissions of the forms that were not read yet.
        """
        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(self.max_bk_value, self.sync_start_time)
        return singer.write_bookmark(
            state, 'form_submissions', self.replication_keys[0], utils.strftime(new_bookmark)
        )
