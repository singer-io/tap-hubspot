import datetime

import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, format_forbidden_reason, get_url
from tap_hubspot.exceptions import SourceUnavailableException
from tap_hubspot.streams.abstracts import BaseStream, get_current_sync_start, write_current_sync_start

# Each event type requires a separate request
EVENT_TYPES = ('e_communication_subscription_status_updated', 'e_communication_channel_consent_updated')

# Legacy bookmark used during state migration
PREVIOUS_BOOKMARK_KEY = 'startTimestamp'

PAGE_SIZE = 100

# Query slightly before the window start to avoid missing boundary events
OVERLAP = datetime.timedelta(seconds=1)

# Events are processed asynchronously with no documented maximum delivery delay.
# The lookback reduces the risk of missing late events but cannot guarantee lossless extraction.
# Events arriving after the lookback window may be missed by incremental syncs.
LOOKBACK_CONFIG = 'subscription_changes_lookback_hours'
DEFAULT_LOOKBACK_HOURS = 24


def iso_milliseconds(moment):
    """Format a UTC timestamp with millisecond precision."""
    moment = moment.astimezone(datetime.timezone.utc)
    return moment.strftime('%Y-%m-%dT%H:%M:%S.') + f"{moment.microsecond // 1000:03d}Z"


class SubscriptionChanges(BaseStream):
    """Extract subscription changes from HubSpot's date-versioned Events API."""

    tap_stream_id = "subscription_changes"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["occurredAt"]

    def lookback(self):
        """Return the configured late-event lookback period"""
        value = self.client.config.get(LOOKBACK_CONFIG)
        if value is None or value == '':
            return datetime.timedelta(hours=DEFAULT_LOOKBACK_HOURS)
        try:
            hours = float(value)
        except (TypeError, ValueError):
            hours = -1
        if isinstance(value, bool) or hours < 0:
            raise ValueError(
                f"Invalid value for {LOOKBACK_CONFIG}. It should be a number of hours, 0 or more."
            )
        return datetime.timedelta(hours=hours)

    def iter_events(self, state, event_type, params):
        """
        Yield the events of one event type,
        the cursor of the next page is stored after the current one is consumed.
        """
        stream_id = self.tap_stream_id
        url = get_url(stream_id)
        with metrics.record_counter(stream_id) as counter:
            while True:
                try:
                    data = self.client.request(url, params).json()
                except SourceUnavailableException as exc:
                    # Fail the sync rather than silently omit events.
                    raise RuntimeError(f"{stream_id}: HubSpot denied access to {event_type} events "
                                       f"(the events API needs the business-intelligence scope): "
                                       f"{format_forbidden_reason(exc, self.client.config)}") from exc
                if not isinstance(data.get('results'), list):
                    raise RuntimeError(f"Unexpected API response: results not in {list(data)}")

                for row in data['results']:
                    counter.increment()
                    yield row

                cursor = ((data.get('paging') or {}).get('next') or {}).get('after')
                if not cursor:
                    return
                params['after'] = cursor
                state = singer.clear_offset(state, stream_id)
                state = singer.set_offset(state, stream_id, 'event_type', event_type)
                state = singer.set_offset(state, stream_id, 'after', cursor)
                singer.write_state(state)

    def sync(self, state, parent_obj=None):
        stream_id = self.tap_stream_id
        bookmark_key = 'occurredAt'
        mdata = self.metadata
        schema = self.load_schema()
        self.write_schema(schema)

        # Fall back to the legacy bookmark for existing connections
        start = utils.strptime_to_utc(self.get_start(state, bookmark_key, older_bookmark_key=PREVIOUS_BOOKMARK_KEY))
        max_bk_value = start
        window_start = start - self.lookback()
        LOGGER.info("sync_subscription_changes from %s (bookmark %s)", window_start, start)

        # Preserve the original sync window and cursor when resuming
        offset = singer.get_offset(state, stream_id, {})
        resume_type = offset.get('event_type') if offset.get('event_type') in EVENT_TYPES else None
        sync_start_time = (get_current_sync_start(state, stream_id) if resume_type else None) or utils.now()
        state = write_current_sync_start(state, stream_id, sync_start_time)
        singer.write_state(state)

        event_types = EVENT_TYPES[EVENT_TYPES.index(resume_type):] if resume_type else EVENT_TYPES
        seen_ids = set()
        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            for position, event_type in enumerate(event_types):
                params = {'eventType': event_type, 'occurredAfter': iso_milliseconds(window_start - OVERLAP),
                          'occurredBefore': iso_milliseconds(sync_start_time), 'limit': PAGE_SIZE}
                if event_type == resume_type and offset.get('after'):
                    params['after'] = offset['after']

                for row in self.iter_events(state, event_type, params):
                    occurred_at = utils.strptime_to_utc(row['occurredAt']) if row.get('occurredAt') else None
                    # Write events without timestamps without advancing the bookmark
                    in_window = occurred_at is None or occurred_at >= window_start
                    # Deduplicate events across overlapping pages
                    if in_window and (row.get('id') is None or row['id'] not in seen_ids):
                        if row.get('id') is not None:
                            seen_ids.add(row['id'])
                        record = bumble_bee.transform(row, schema, mdata)
                        singer.write_record(stream_id, record, self.stream_alias, time_extracted=utils.now())
                    if occurred_at is not None and occurred_at >= max_bk_value:
                        max_bk_value = occurred_at

                # Resume from the next event type
                state = singer.clear_offset(state, stream_id)
                if position + 1 < len(event_types):
                    state = singer.set_offset(state, stream_id, 'event_type', event_types[position + 1])
                singer.write_state(state)

        # Never advance the bookmark beyond this sync's start time.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, stream_id, bookmark_key, utils.strftime(new_bookmark))
        state = singer.clear_bookmark(state, stream_id, 'current_sync_start')
        state = singer.clear_offset(state, stream_id)
        singer.write_state(state)
        return state
