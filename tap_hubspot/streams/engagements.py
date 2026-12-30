# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions

def get_engagements_cursor(start):
    """Convert the timestamp bookmark into the initial API cursor."""
    return int(utils.strptime_to_utc(start).timestamp() * 1000)


class Engagements(BaseStream):
    tap_stream_id = "engagements"
    key_properties = ["engagement_id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["lastUpdated"]

    # pylint: disable=too-many-statements
    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        schema = self.load_schema()
        bookmark_key = "lastUpdated"
        self.write_schema(schema)
        start = self.get_start(state, bookmark_key)
        start_dt = utils.strptime_to_utc(start) if start else None

        if start_dt is None:
            raise RuntimeError(
                "Engagements requires a valid start date or replication bookmark."
            )

        url = get_url("engagements_modified_after")

        inflight = singer.get_offset(state, "engagements") or {}

        if inflight.get("sync_start_time"):
            sync_start_time = utils.strptime_to_utc(
                inflight["sync_start_time"]
            )
        else:
            sync_start_time = utils.now()

        max_bk_value = start_dt

        if inflight.get("max_last_updated"):
            max_bk_value = max(
                max_bk_value,
                utils.strptime_to_utc(inflight["max_last_updated"]),
            )

        # Only reuse an opaque cursor for an interrupted sync.
        # A fresh sync always starts from the timestamp bookmark.
        if inflight.get("after") is not None:
            cursor = inflight["after"]
        else:
            cursor = get_engagements_cursor(start)

        params = {
            "limit": int(
                self.client.config.get("engagements_page_size") or 190
            ),
            "after": cursor,
        }

        LOGGER.info("sync_engagements from %s", start)

        time_extracted = utils.now()

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
            with metrics.record_counter("engagements") as counter:
                while True:
                    data = self.client.request(url, dict(params)).json()

                    if data.get("results") is None:
                        raise RuntimeError(
                            "Unexpected API response: 'results' not in {}".format(
                                data.keys()
                            )
                        )

                    cursor = data.get("after", cursor)

                    # Sort records consistently when timestamps are identical.
                    rows = sorted(
                        data["results"],
                        key=lambda item: (
                            (item.get("engagement") or {}).get(bookmark_key) or "",
                            (item.get("engagement") or {}).get("id") or 0,
                        ),
                    )

                    for engagement in rows:
                        record = transformer.transform(
                            lift_properties_and_versions(engagement),
                            schema,
                            mdata,
                        )

                        engagement_data = record.get("engagement") or {}
                        record_updated_raw = engagement_data.get(bookmark_key)

                        if not record_updated_raw:
                            continue

                        record_updated = utils.strptime_to_utc(
                            record_updated_raw
                        )

                        if record_updated >= start_dt:
                            record["engagement_id"] = engagement_data["id"]
                            record[bookmark_key] = record_updated_raw

                            singer.write_record(
                                "engagements",
                                record,
                                self.stream_alias,
                                time_extracted=time_extracted,
                            )
                            counter.increment()

                        if record_updated > max_bk_value:
                            max_bk_value = record_updated

                    if not data.get("hasMore", False):
                        break

                    if cursor is None:
                        raise RuntimeError(
                            "Engagements API returned hasMore=True "
                            "without an after cursor."
                        )

                    params["after"] = cursor

                    # Save the in-flight cursor and its associated
                    # timestamp boundary/high-water mark.
                    state = singer.set_offset(state, "engagements", "after", cursor)
                    state = singer.set_offset(
                        state,
                        "engagements",
                        "sync_start_time",
                        utils.strftime(sync_start_time),
                    )
                    state = singer.set_offset(
                        state,
                        "engagements",
                        "max_last_updated",
                        utils.strftime(max_bk_value),
                    )
                    singer.write_state(state)

                LOGGER.info("Fetched %d engagements records", counter.value)

        # Never advance the bookmark beyond the original sync boundary.
        new_bookmark = min(max_bk_value, sync_start_time)

        # Never regress an existing durable replication bookmark.
        existing_bk = singer.get_bookmark(state, "engagements", bookmark_key)

        existing_dt = (utils.strptime_to_utc(existing_bk) if existing_bk else None)

        if existing_dt and existing_dt > new_bookmark:
            new_bookmark = existing_dt

        state = singer.clear_offset(state, "engagements")
        state = singer.write_bookmark(state, "engagements", bookmark_key, utils.strftime(new_bookmark))
        # Clean up obsolete bookmarks from previous implementations.
        state = singer.clear_bookmark(state, "engagements", "cursor")
        state = singer.clear_bookmark(state, "engagements", "after")
        state = singer.clear_bookmark(state, "engagements", "current_sync_start")

        singer.write_state(state)

        return state
