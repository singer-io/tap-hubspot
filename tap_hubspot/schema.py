import json
import os

from singer import metadata
from singer import utils

from tap_hubspot.client import get_url

# Streams emitted as the date-versioned objects API returns them
CRM_OBJECT_ENTITIES = ("companies", "deals")

def get_field_type_schema(field_type):
    if field_type == "bool":
        return {"type": ["null", "boolean"]}

    if field_type == "datetime":
        return {"type": ["null", "string"],
                "format": "date-time"}

    if field_type == "number":
        # HubSpot may return non-numeric values such as 'N/A'
        return {"type": ["null", "number", "string"]}

    return {"type": ["null", "string"]}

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
        field['name']: get_field_type_schema(field['type'])
        for field in data
    }

def history_schema():
    """Schema for property history entries."""
    return {
        "type": ["null", "array"],
        "items": {
            "type": ["null", "object"],
            "properties": {
                "value": {"type": ["null", "string"]},
                "timestamp": {"type": ["null", "string"], "format": "date-time"},
                "sourceType": {"type": ["null", "string"]},
                "sourceId": {"type": ["null", "string"]},
                "sourceLabel": {"type": ["null", "string"]},
                "updatedByUserId": {"type": ["null", "integer"]},
            },
        },
    }

def get_custom_schema(entity_name, client):
    # Fetch property definitions, deal stage properties are included in the same response.
    # Preserve the default non-sensitive metadata behavior.
    res = client.request(get_url(entity_name + "_properties")).json()
    return parse_custom_schema(entity_name, res if entity_name == "tickets" else res["results"])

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

        if entity_name in CRM_OBJECT_ENTITIES:
            # Preserve the Objects API structure, including property history.
            schema['properties']['propertiesWithHistory'] = {
                "type": ["null", "object"],
                "properties": {name: history_schema() for name in custom_schema},
            }
            return schema

        # Flatten custom properties for legacy stream schemas.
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

    # Keep synthesized engagement fields automatically selected.
    if stream.tap_stream_id == "engagements":
        mdata = metadata.write(mdata, ('properties', 'engagement'), 'inclusion', 'automatic')
        mdata = metadata.write(mdata, ('properties', 'lastUpdated'), 'inclusion', 'automatic')

    if stream.parent_tap_stream_id:
        mdata = metadata.write(mdata, (), 'parent-tap-stream-id', stream.parent_tap_stream_id)

    return metadata.to_list(mdata)
