# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions


class ContactLists(BaseStream):
    tap_stream_id = "contact_lists"
    key_properties = ["listId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]
    children = ["list_memberships"]

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = 'updatedAt'
        self.write_schema(schema)

        start = self.get_start(state, bookmark_key)
        max_bk_value = start

        LOGGER.info("sync_contact_lists from %s", start)

        list_memberships = self.get_child("list_memberships")
        if list_memberships:
            list_memberships.setup(state)

        url = get_url("contact_lists")
        has_synced_data = False

        # Avoid duplicate lists across the historic sync passes.
        seen_list_ids = set()

        # The API enforces a 10,000-record offset limit.
        if not singer.get_bookmark(state, "contact_lists", bookmark_key):
            sort_options = ["HS_UPDATED_AT", "-HS_UPDATED_AT"]
        else:
            sort_options = ["-HS_UPDATED_AT"]

        sync_start_time = utils.now()

        try:
            for _option in sort_options:
                body = {'count': 250, 'sort': _option}
                with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
                    has_more = True
                    while has_more:
                        data = self.client.post_search_endpoint(url, body).json()

                        for row in data["lists"]:
                            record = bumble_bee.transform(
                                lift_properties_and_versions(row),
                                schema,
                                mdata
                            )
                            list_id = record['listId']

                            if list_id in seen_list_ids:
                                continue

                            seen_list_ids.add(list_id)
                            has_synced_data = True

                            if record[bookmark_key] >= start:
                                singer.write_record(
                                    "contact_lists",
                                    record,
                                    self.stream_alias,
                                    time_extracted=utils.now()
                                )

                            if record[bookmark_key] >= max_bk_value:
                                max_bk_value = record[bookmark_key]

                            if list_memberships:
                                state = list_memberships.sync(
                                    state,
                                    parent_obj=row
                                )

                        has_more = data.get('hasMore')
                        body["offset"] = data["offset"]

                start = max_bk_value

            if list_memberships:
                state = list_memberships.finish(state)

        except Exception:
            # Leave the child bookmark unfinalized so unfinished work can be replayed.
            raise

        new_bookmark = min(
            utils.strptime_to_utc(max_bk_value),
            sync_start_time
        )

        if not has_synced_data and not list_memberships:
            LOGGER.info("No contact lists returned.")

        state = singer.write_bookmark(
            state,
            self.tap_stream_id,
            bookmark_key,
            utils.strftime(new_bookmark)
        )
        singer.write_state(state)

        return state
