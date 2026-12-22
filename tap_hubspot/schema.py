# pylint: disable=line-too-long
import json
import os

from singer import metadata
from singer import utils

from tap_hubspot.client import get_url

V3_PREFIXES = {'hs_v2_date_entered', 'hs_v2_date_exited', 'hs_v2_latest_time_in'}

def get_field_type_schema(field_type):
    if field_type == "bool":
        return {"type": ["null", "boolean"]}

    if field_type == "datetime":
        return {"type": ["null", "string"],
                "format": "date-time"}

    if field_type == "number":
        # A value like 'N/A' can be returned for this type,
        # so we have to let this be a string sometimes
        return {"type": ["null", "number", "string"]}

    return {"type": ["null", "string"]}

def get_field_schema(field_type, extras=False):
    if extras:
        return {
            "type": ["null", "object"],
            "properties": {
                "value": get_field_type_schema(field_type),
                "timestamp": get_field_type_schema("datetime"),
                "source": get_field_type_schema("string"),
                "sourceId": get_field_type_schema("string"),
            }
        }

    return get_field_type_schema(field_type)

def parse_custom_schema(entity_name, data, is_custom_object=False):
    if is_custom_object:
        return {
            field['name']: get_field_type_schema(field['type'])
            for field in data
        }
    if entity_name == "tickets":
        return {
            field['name']: get_field_type_schema(field['type'])
            for field in data["results"]
        }

    return {
        field['name']: get_field_schema(field['type'], entity_name != 'contacts')
        for field in data
    }

def get_custom_schema(entity_name, client):
    # The properties API returns {"results": [...]}. `dataSensitivity` is left at its default
    # (non_sensitive) because the legacy v1/v2 property endpoints never exposed sensitive properties.
    res = client.request(get_url(entity_name + "_properties")).json()
    return parse_custom_schema(entity_name, res if entity_name == "tickets" else res["results"])

def get_v3_schema(entity_name, client):
    url = get_url("deals_v3_properties")
    return parse_custom_schema(entity_name, client.request(url).json()['results'])

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

def load_schema(entity_name, client):
    schema = utils.load_json(get_abs_path('schemas/{}.json'.format(entity_name)))
    if entity_name in ["contacts", "companies", "deals", "tickets"]:
        custom_schema = get_custom_schema(entity_name, client)

        schema['properties']['properties'] = {
            "type": ["null", "object"],
            "properties": custom_schema,
        }

        if entity_name in ["deals"]:
            v3_schema = get_v3_schema(entity_name, client)
            for key, value in v3_schema.items():
                if any(prefix in key for prefix in V3_PREFIXES):
                    custom_schema[key] = value

        # Move properties to top level
        custom_schema_top_level = {'property_{}'.format(k): v for k, v in custom_schema.items()}
        schema['properties'].update(custom_schema_top_level)

        # Exclude properties_versions field for tickets stream. As the versions are not present in
        # the api response.
        if entity_name not in ["tickets", "contacts"]:
            # Make properties_versions selectable and share the same schema.
            versions_schema = utils.load_json(get_abs_path('schemas/versions.json'))
            schema['properties']['properties_versions'] = versions_schema

    return schema

def load_shared_schema_refs():
    shared_schemas_path = get_abs_path('schemas/shared')

    shared_file_names = [f for f in os.listdir(shared_schemas_path)
                         if os.path.isfile(os.path.join(shared_schemas_path, f))]

    shared_schema_refs = {}
    for shared_file in shared_file_names:
        with open(os.path.join(shared_schemas_path, shared_file)) as data_file:
            shared_schema_refs[shared_file] = json.load(data_file)

    return shared_schema_refs

def get_metadata(stream, schema):
    mdata = metadata.new()

    mdata = metadata.write(mdata, (), 'table-key-properties', stream.key_properties)
    mdata = metadata.write(mdata, (), 'forced-replication-method', stream.replication_method)

    if stream.replication_key:
        mdata = metadata.write(mdata, (), 'valid-replication-keys', [stream.replication_key])

    for field_name in schema['properties'].keys():
        if field_name in stream.key_properties or field_name == stream.replication_key:
            mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'automatic')
        else:
            mdata = metadata.write(mdata, ('properties', field_name), 'inclusion', 'available')

    # The engagements stream has nested data that we synthesize; The engagement field needs to be automatic
    if stream.tap_stream_id == "engagements":
        mdata = metadata.write(mdata, ('properties', 'engagement'), 'inclusion', 'automatic')
        mdata = metadata.write(mdata, ('properties', 'lastUpdated'), 'inclusion', 'automatic')

    if stream.parent_tap_stream_id:
        mdata = metadata.write(mdata, (), 'parent-tap-stream-id', stream.parent_tap_stream_id)

    return metadata.to_list(mdata)
