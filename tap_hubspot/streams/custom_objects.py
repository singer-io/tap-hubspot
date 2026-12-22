# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, get_url, sanitize_error_message
from tap_hubspot.exceptions import SourceUnavailableException
from tap_hubspot.schema import get_abs_path, load_shared_schema_refs, parse_custom_schema
from tap_hubspot.streams.abstracts import BaseStream, get_selected_property_fields, lift_properties_and_versions
from tap_hubspot.streams import STREAMS

def gen_request_custom_objects(client, tap_stream_id, url, params, path, more_key):
    """
    Cursor-based API Pagination : Used in custom_objects stream implementation
    """
    try:
        with metrics.record_counter(tap_stream_id) as counter:
            has_more = True
            while has_more:
                data = client.request(url, params).json()

                if data.get(path) is None:
                    raise RuntimeError(
                        "Unexpected API response: {} not in {}".format(path, data.keys()))

                for row in data[path]:
                    counter.increment()
                    yield row

                has_more = data.get(more_key)
                params['after'] = data.get(more_key, {}).get('next', {}).get('after', None)
                if params['after'] is None:
                    break
    except SourceUnavailableException as ex:
        LOGGER.warning(sanitize_error_message(str(ex), client.config))
        return []

class CustomObject(BaseStream):
    """
    Records of a HubSpot custom object. One subclass is generated per custom object (see
    `make_custom_object_stream`); the schema comes from the catalog and the object name from `table_name`.
    """
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]

    def sync(self, state, parent_obj=None):
        """
        Synchronize records from a data source
        """
        stream_id = self.tap_stream_id
        catalog = self.catalog
        mdata = self.metadata
        primary_key = "id"
        bookmark_key = "updatedAt"

        params = {'limit': 100,
                  'associations': 'emails,meetings,notes,tasks,calls,conversations,contacts,companies,deals,tickets',
                  'properties': get_selected_property_fields(catalog, mdata),
                  'archived': False
                  }

        url = get_url("custom_objects", object_name=catalog["table_name"])
        max_bk_value = bookmark_value = utils.strptime_with_tz(
            self.get_start(state, bookmark_key))

        LOGGER.info("Sync record for %s from %s", stream_id, bookmark_value)
        schema = catalog.get('schema')
        singer.write_schema(stream_id, schema, [primary_key],
                            [bookmark_key], self.stream_alias)

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            for row in gen_request_custom_objects(self.client, stream_id, url, params, 'results', "paging"):
                # parsing the string formatted date to datetime object
                modified_time = utils.strptime_to_utc(row[bookmark_key])

                # Checking the bookmark value is present on the record and it
                # is greater than or equal to defined previous bookmark value
                if modified_time and modified_time >= bookmark_value:
                    # transforms the data and filters out the selected fields from the catalog
                    record = transformer.transform(lift_properties_and_versions(row), schema, mdata)
                    singer.write_record(stream_id, record, catalog.get(
                        'stream'), time_extracted=utils.now())
                if modified_time and modified_time >= max_bk_value:
                    max_bk_value = modified_time

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, stream_id, bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state

def make_custom_object_stream(stream_id):
    """Create the stream class for a custom object."""
    return type(f"CustomObject_{stream_id}", (CustomObject,), {"tap_stream_id": stream_id})

def generate_custom_streams(mode, catalog=None, *, client):
    """
    - In DISCOVER mode, fetch the custom schema from the API endpoint and set the schema for the custom objects.
    - In SYNC mode, extend STREAMS for the custom objects.

    Args:
        mode (str): The mode indicating whether to DISCOVER or SYNC custom streams.
        catalog (dict): The catalog containing stream information.
        client (Client): The API client.

    Returns:
        List[dict] or List[str]: Returns list of custom streams (contains dictionary) in DISCOVER mode and a list of custom object names in SYNC mode.
    """
    custom_objects_schema_url = get_url("custom_objects_schema")
    standard_streams = list(STREAMS)
    if mode == "DISCOVER":
        custom_streams = []
        # Load Hubspot's shared schemas
        refs = load_shared_schema_refs()
        for custom_object in gen_request_custom_objects(client, "custom_objects_schema", custom_objects_schema_url, {}, 'results', "paging"):
            custom_object_name = custom_object["name"]
            stream_id = f'custom_object_{custom_object_name}' if custom_object_name in standard_streams else custom_object_name
            schema = utils.load_json(get_abs_path('schemas/shared/custom_objects.json'))
            custom_schema = parse_custom_schema(stream_id, custom_object["properties"], is_custom_object=True)
            schema["properties"]["properties"] = {
                "type": ["null", "object"],
                "properties": custom_schema,
            }

            # Move properties to top level
            custom_schema_top_level = {'property_{}'.format(k): v for k, v in custom_schema.items()}
            schema['properties'].update(custom_schema_top_level)

            final_schema = singer.resolve_schema_references(schema, refs)
            custom_streams.append({"custom_object_name": custom_object_name,
                                   "stream": make_custom_object_stream(stream_id),
                                   "schema": final_schema})

        return custom_streams

    if mode == "SYNC":
        rename_stream = lambda stream: f'custom_object_{stream}' if stream in standard_streams else stream
        custom_objects = [rename_stream(custom_object["name"]) for custom_object in gen_request_custom_objects(client, "custom_objects_schema", custom_objects_schema_url, {}, 'results', "paging")]
        if len(custom_objects) > 0:
            for stream in catalog["streams"]:
                if stream["tap_stream_id"] in custom_objects:
                    STREAMS[stream["tap_stream_id"]] = make_custom_object_stream(stream["tap_stream_id"])
        return custom_objects
