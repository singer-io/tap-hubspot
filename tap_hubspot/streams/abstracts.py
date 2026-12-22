# pylint: disable=line-too-long
import datetime
import pytz

import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metadata
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.schema import load_schema

def get_start(state, tap_stream_id, bookmark_key, older_bookmark_key=None, start_date=None):
    """
    If the current bookmark_key is available in the state, then return the bookmark_key value.
    If it is not available then check and return the older_bookmark_key in the state for the existing connection.
    If none of the keys are available in the state for a particular stream, then return start_date.

    We have made this change because of an update in the replication key of the deals stream.
    So, if any existing connections have only older_bookmark_key in the state then tap should utilize that bookmark value.
    Then next time, the tap should use the current bookmark value.
    """
    current_bookmark = singer.get_bookmark(state, tap_stream_id, bookmark_key)
    if current_bookmark is None:
        if older_bookmark_key:
            previous_bookmark = singer.get_bookmark(state, tap_stream_id, older_bookmark_key)
            if previous_bookmark:
                return previous_bookmark

        return start_date
    return current_bookmark

def get_current_sync_start(state, tap_stream_id):
    current_sync_start_value = singer.get_bookmark(state, tap_stream_id, "current_sync_start")
    if current_sync_start_value is None:
        return current_sync_start_value
    return utils.strptime_to_utc(current_sync_start_value)

def write_current_sync_start(state, tap_stream_id, start):
    value = start
    if start is not None:
        value = utils.strftime(start)
    return singer.write_bookmark(state, tap_stream_id, "current_sync_start", value)

def get_selected_property_fields(catalog, mdata):

    fields = catalog.get("schema").get("properties").keys()
    property_field_names = []
    for field in fields:
        if "property_" in field:
            field_metadata = mdata.get(('properties', field))
            if utils.should_sync_field(field_metadata.get('inclusion'),
                                       field_metadata.get('selected')):
                property_field_names.append(field.split("property_", 1)[1])
    return ",".join(property_field_names)

# {"bookmarks" : {"contacts" : { "lastmodifieddate" : "2001-01-01"
#                                "offset" : {"vidOffset": 1234
#                                           "timeOffset": "3434434 }}
#                 "users" : { "timestamp" : "2001-01-01"}}
#  "currently_syncing" : "contacts"
# }
# }

def lift_properties_and_versions(record):
    for key, value in record.get('properties', {}).items():
        computed_key = "property_{}".format(key)
        record[computed_key] = value
        if isinstance(value, dict):
            versions = value.get('versions')
            if versions:
                if not record.get('properties_versions'):
                    record['properties_versions'] = []
                record['properties_versions'] += versions
    return record


class BaseStream:
    """
    Base class for every HubSpot stream.
    ~~~
    Provides:
     - The stream attributes used by discovery and the sync orchestration
       (tap_stream_id, key_properties, replication_method, replication_keys, parent, children)
     - Access to the catalog entry, the field metadata and the stream alias
     - Helpers shared by the stream implementations (bookmarks, schema loading, cursor pagination)
    Every stream implements `sync(state)` and returns the updated state. Child streams are driven by
    their parent (see `child_to_sync`) because HubSpot child bookmarks and schemas are handled while the
    parent is read.
    """

    tap_stream_id = None
    key_properties = []
    replication_method = "INCREMENTAL"
    replication_keys = []
    parent = None
    children = []

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        # Names used by schema.get_metadata
        cls.replication_key = cls.replication_keys[0] if cls.replication_keys else None
        cls.parent_tap_stream_id = cls.parent

    def __init__(self, client, catalog=None):
        self.client = client
        self.catalog = catalog or {}
        self.metadata = metadata.to_map(self.catalog.get('metadata'))
        self.stream_alias = self.catalog.get('stream_alias')
        self.child_to_sync = []

    def is_selected(self):
        return metadata.get(self.metadata, (), "selected")

    def get_child(self, stream_id):
        """The selected child stream object with the given id, if any."""
        for child in self.child_to_sync:
            if child.tap_stream_id == stream_id:
                return child
        return None

    def load_schema(self):
        return load_schema(self.tap_stream_id, self.client)

    def get_start(self, state, bookmark_key=None, older_bookmark_key=None):
        return get_start(state, self.tap_stream_id, bookmark_key or self.replication_key, older_bookmark_key,
                         self.client.config['start_date'])

    def write_schema(self, schema):
        singer.write_schema(self.tap_stream_id, schema, self.key_properties, self.replication_keys, self.stream_alias)

    def write_record(self, record, time_extracted=None):
        singer.write_record(self.tap_stream_id, record, self.stream_alias, time_extracted=time_extracted or utils.now())

    def get_v3_records(self, url, params, path, more_key):
        """
        Cursor-based API Pagination for v3 API endpoints.
        Used for multiple streams, such as tickets and contacts.
        """
        while True:
            data = self.client.request(url, params).json()

            if data.get(path) is None:
                raise RuntimeError(
                    "Unexpected API response: {} not in {}".format(path, data.keys()))

            for row in data[path]:
                yield row

            if not data.get(more_key) or not data[more_key].get('next'):
                break
            params['after'] = data.get(more_key).get('next').get('after')

    def sync(self, state, parent_obj=None):
        raise NotImplementedError


class V3ObjectStream(BaseStream):
    """
    Incremental streams read from a v3 CRM objects endpoint with `paging.next.after` cursors
    (contacts, tickets, owners). The API has no updated-since filter, so every record is read and
    filtered against the bookmark.
    """

    data_key = "results"
    paging_key = "paging"

    def get_params(self):
        """
        Query params for the request. May be a single dict, or a list of dicts: a list is used to issue
        multiple requests against the same endpoint (e.g. one with archived=False and one with
        archived=True) and merge the results into a single sync/bookmark pass, since HubSpot's v3 CRM
        APIs only return active (non-archived) records by default.
        """
        raise NotImplementedError

    def sync(self, state, parent_obj=None):
        stream_id = self.tap_stream_id
        primary_key = self.key_properties[0]
        bookmark_key = self.replication_keys[0]
        params = self.get_params()
        mdata = self.metadata

        bookmark_value = utils.strptime_with_tz(
            self.get_start(state, bookmark_key))
        max_bk_value = bookmark_value
        LOGGER.info(f"Sync {stream_id} from %s", bookmark_value)

        schema = self.load_schema()
        singer.write_schema(stream_id, schema, [primary_key],
                            [bookmark_key], self.stream_alias)

        url = get_url(stream_id)
        param_variants = params if isinstance(params, list) else [params]

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            with metrics.record_counter(stream_id) as counter:
                raw_count = 0
                for variant_params in param_variants:
                    for row in self.get_v3_records(url, variant_params, self.data_key, self.paging_key):
                        raw_count += 1
                        modified_time = utils.strptime_to_utc(row[bookmark_key])

                        if modified_time and modified_time >= bookmark_value:
                            record = transformer.transform(lift_properties_and_versions(row), schema, mdata)
                            singer.write_record(stream_id, record, self.stream_alias, time_extracted=utils.now())
                            if modified_time >= max_bk_value:
                                max_bk_value = modified_time
                            counter.increment()
                LOGGER.info("Fetched %d raw %s records, emitted %d after incremental filter", raw_count, stream_id, counter.value)

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, stream_id, bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state


class WindowedStream(BaseStream):
    """
    v1 email streams (email_events, subscription_changes): the API is queried in fixed-size time
    windows (`chunk_size_config`) and each window is paged with `offset` / `hasMore`.
    """

    data_key = None
    chunk_size_config = None

    def sync(self, state, parent_obj=None):
        entity_name = self.tap_stream_id
        schema = self.load_schema()
        bookmark_key = self.replication_keys[0]

        singer.write_schema(entity_name, schema, self.key_properties, [bookmark_key], self.stream_alias)

        start = self.get_start(state, bookmark_key)
        LOGGER.info("sync_%s from %s", entity_name, start)

        now = datetime.datetime.utcnow().replace(tzinfo=pytz.UTC)
        now_ts = int(now.timestamp() * 1000)

        start_ts = int(utils.strptime_with_tz(start).timestamp() * 1000)
        url = get_url(entity_name)

        mdata = self.metadata

        window_size = int(self.client.config[self.chunk_size_config])

        with metrics.record_counter(entity_name) as counter:
            while start_ts < now_ts:
                end_ts = start_ts + window_size
                params = {
                    'startTimestamp': start_ts,
                    'endTimestamp': end_ts,
                    'limit': 1000,
                }
                with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
                    while True:
                        our_offset = singer.get_offset(state, entity_name)
                        if bool(our_offset) and our_offset.get('offset') is not None:
                            params['offset'] = our_offset.get('offset')

                        data = self.client.request(url, params).json()
                        time_extracted = utils.now()

                        if data.get(self.data_key) is None:
                            raise RuntimeError("Unexpected API response: {} not in {}".format(self.data_key, data.keys()))

                        for row in data[self.data_key]:
                            counter.increment()
                            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                            singer.write_record(entity_name,
                                                record,
                                                self.stream_alias,
                                                time_extracted=time_extracted)
                        if data.get('hasMore'):
                            state = singer.set_offset(state, entity_name, 'offset', data['offset'])
                            singer.write_state(state)
                        else:
                            state = singer.clear_offset(state, entity_name)
                            singer.write_state(state)
                            break
                window_start = datetime.datetime.fromtimestamp(start_ts / 1000, datetime.timezone.utc)
                state = singer.write_bookmark(state, entity_name, 'startTimestamp', utils.strftime(window_start))
                singer.write_state(state)
                start_ts = end_ts

        state = singer.clear_offset(state, entity_name)
        singer.write_state(state)
        return state


class LegacyOffsetStream(BaseStream):  # pylint: disable=abstract-method
    """
    v1/v2 streams paged with an `offset` returned next to a "has more" flag (campaigns).
    """

    def gen_request(self, state, url, params, path, more_key, offset_keys, offset_targets):
        tap_stream_id = self.tap_stream_id
        if len(offset_keys) != len(offset_targets):
            raise ValueError("Number of offset_keys must match number of offset_targets")

        if singer.get_offset(state, tap_stream_id):
            params.update(singer.get_offset(state, tap_stream_id))

        with metrics.record_counter(tap_stream_id) as counter:
            while True:
                data = self.client.request(url, params).json()

                if data.get(path) is None:
                    raise RuntimeError("Unexpected API response: {} not in {}".format(path, data.keys()))

                for row in data[path]:
                    counter.increment()
                    yield row

                if not data.get(more_key, False):
                    break

                state = singer.clear_offset(state, tap_stream_id)
                for key, target in zip(offset_keys, offset_targets):
                    if key in data:
                        params[target] = data[key]
                        state = singer.set_offset(state, tap_stream_id, target, data[key])

                singer.write_state(state)

        state = singer.clear_offset(state, tap_stream_id)
        singer.write_state(state)
