# pylint: disable=line-too-long
import json
import sys

from tap_hubspot.client import LOGGER
from tap_hubspot.exceptions import HubspotForbiddenError, SourceUnavailableException
from tap_hubspot.client import sanitize_error_message
from tap_hubspot.schema import get_metadata, load_schema
from tap_hubspot.streams.custom_objects import generate_custom_streams
from tap_hubspot.streams import STREAMS

def _get_accessible_streams(streams, client):
    """
    Filter the list of streams to only those the credentials can read.
    Child streams are included if their parent is accessible.
    Raises HubspotForbiddenError if no parent streams are accessible.
    """
    accessible_streams = []
    inaccessible_streams = []

    for stream in streams:
        # Child streams inherit access from their parent
        if stream.parent_tap_stream_id:
            accessible_streams.append(stream)
            continue

        has_access, forbidden_reason = client.check_stream_access(stream.tap_stream_id, return_reason=True)

        if has_access:
            accessible_streams.append(stream)
        else:
            reason_suffix = f" Reason: {forbidden_reason}" if forbidden_reason else ""
            LOGGER.warning(
                "Stream '%s' is not accessible with the provided credentials (403 Forbidden). "
                "Excluding from catalog.%s",
                stream.tap_stream_id,
                reason_suffix,
            )
            inaccessible_streams.append(stream)

    # Prune child streams whose parent was excluded
    excluded_parent_ids = {s.tap_stream_id for s in inaccessible_streams}
    streams_with_accessible_parents = []
    for stream in accessible_streams:
        if stream.parent_tap_stream_id and stream.parent_tap_stream_id in excluded_parent_ids:
            LOGGER.warning(
                "Stream '%s' excluded from catalog because its parent stream '%s' is not accessible.",
                stream.tap_stream_id,
                stream.parent_tap_stream_id,
            )
            inaccessible_streams.append(stream)
        else:
            streams_with_accessible_parents.append(stream)
    accessible_streams = streams_with_accessible_parents

    # If ALL parent streams are inaccessible, raise error
    parent_streams = [s for s in streams if not s.parent_tap_stream_id]
    inaccessible_parent_streams = [s for s in inaccessible_streams if not s.parent_tap_stream_id]
    if inaccessible_parent_streams and len(inaccessible_parent_streams) == len(parent_streams):
        raise HubspotForbiddenError(
            "403 Forbidden: No read access to supported streams. Data collection cannot start."
        )

    if inaccessible_streams:
        LOGGER.warning(
            "Excluding inaccessible streams: %s",
            ", ".join(s.tap_stream_id for s in inaccessible_streams),
        )

    return accessible_streams

def load_discovered_schema(stream, client):
    schema = load_schema(stream.tap_stream_id, client)
    mdata = get_metadata(stream, schema)

    return schema, mdata

def discover_schemas(client):
    result = {'streams': []}

    # Filter streams based on access checks before loading schemas
    accessible_streams = _get_accessible_streams(list(STREAMS.values()), client)

    for stream in accessible_streams:
        LOGGER.info('Loading schema for %s', stream.tap_stream_id)
        try:
            schema, mdata = load_discovered_schema(stream, client)
            result['streams'].append({'tap_stream_id': stream.tap_stream_id,
                                      'schema': schema,
                                      'stream': stream.tap_stream_id,
                                      'metadata': mdata})
        except SourceUnavailableException as ex:
            # Skip the discovery mode on the streams were the required scopes are missing
            LOGGER.warning(sanitize_error_message(str(ex), client.config))

    for custom_stream in generate_custom_streams(mode="DISCOVER", client=client):
        LOGGER.info('Loading schema for Custom Object - %s', custom_stream["stream"].tap_stream_id)
        result['streams'].append({'stream': custom_stream["stream"].tap_stream_id,
                                  'tap_stream_id': custom_stream["stream"].tap_stream_id,
                                  "table_name": custom_stream["custom_object_name"],
                                  'schema': custom_stream["schema"],
                                  'metadata': get_metadata(custom_stream["stream"], custom_stream["schema"])})

    return result

def do_discover(client):
    LOGGER.info('Loading schemas')
    json.dump(discover_schemas(client), sys.stdout, indent=4)
