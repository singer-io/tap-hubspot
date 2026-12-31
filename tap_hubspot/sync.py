# pylint: disable=line-too-long,duplicate-code
import itertools

import singer
from singer import metadata

from tap_hubspot.client import LOGGER, sanitize_error_message
from tap_hubspot.exceptions import DependencyException, SourceUnavailableException, UriTooLongException
from tap_hubspot.streams.custom_objects import generate_custom_streams
from tap_hubspot.streams import STREAMS

def clean_state(state):
    """ Clear deprecated keys out of state. """
    for stream, bookmark_map in state.get("bookmarks", {}).items():
        if "last_sync_duration" in bookmark_map:
            LOGGER.info("%s - Removing last_sync_duration from state.", stream)
            state["bookmarks"][stream].pop("last_sync_duration", None)

def get_streams_to_sync(streams, state):
    target_stream = singer.get_currently_syncing(state)
    result = streams
    if target_stream:
        skipped = list(itertools.takewhile(
            lambda x: x.tap_stream_id != target_stream, streams))
        rest = list(itertools.dropwhile(
            lambda x: x.tap_stream_id != target_stream, streams))
        result = rest + skipped # Move skipped streams to end
    if not result:
        # A plain Exception is kept: callers and the logs have always seen this error type.
        raise Exception(f'Unknown stream {target_stream} in state')  # pylint: disable=broad-exception-raised
    return result

def get_selected_stream_ids(catalog):
    """The ids of the streams selected in the catalog."""
    selected_stream_ids = set()
    for stream in catalog.get('streams'):
        mdata = metadata.to_map(stream['metadata'])
        if metadata.get(mdata, (), 'selected'):
            selected_stream_ids.add(stream['tap_stream_id'])
    return selected_stream_ids

def get_catalog_entry(catalog, tap_stream_id):
    return [c for c in catalog.get('streams') if c.get('stream') == tap_stream_id][0]

def get_selected_streams(remaining_streams, selected_stream_ids):
    return [stream for stream in remaining_streams if stream.tap_stream_id in selected_stream_ids]

def deselect_unselected_fields(catalog):
    """
    If a field isn't manually deselected, it will be included in the sync by default,
    so we must explicitly deselect any such fields in the catalog.
    """
    LOGGER.info("Deselecting unselected fields")
    for stream in catalog.get('streams'):
        mdata = stream['metadata']
        if mdata[0].get('metadata', {}).get('selected'):
            for breadcrumb in mdata:
                if breadcrumb.get('breadcrumb') and breadcrumb.get('metadata', {}).get('selected') is None:
                    LOGGER.info("Deselecting %s", breadcrumb['breadcrumb'][1])
                    breadcrumb['metadata']['selected'] = False

def validate_dependencies(selected_stream_ids):
    errs = []
    msg_tmpl = ("Unable to extract {0} data. "
                "To receive {0} data, you also need to select {1}.")

    for stream in STREAMS.values():
        if stream.parent_tap_stream_id:
            if stream.tap_stream_id in selected_stream_ids and stream.parent_tap_stream_id not in selected_stream_ids:
                errs.append(msg_tmpl.format(stream.tap_stream_id, stream.parent_tap_stream_id))
    if errs:
        raise DependencyException(" ".join(errs))

def build_stream(client, stream_class, catalog, selected_stream_ids):
    """Create a stream object from its catalog entry, with the selected child streams attached."""
    stream = stream_class(client, get_catalog_entry(catalog, stream_class.tap_stream_id))
    for child_id in stream_class.children:
        if child_id in selected_stream_ids:
            stream.child_to_sync.append(STREAMS[child_id](client, get_catalog_entry(catalog, child_id)))
    return stream

def do_sync(state, catalog, client):
    # If select_fields_by_default is not provided, default to True
    if client.config.get('select_fields_by_default') is False:
        deselect_unselected_fields(catalog)

    # Registers the custom objects of the catalog in STREAMS; they are then synced like the standard streams.
    generate_custom_streams(mode="SYNC", catalog=catalog, client=client)
    clean_state(state)

    selected_stream_ids = get_selected_stream_ids(catalog)
    validate_dependencies(selected_stream_ids)

    remaining_streams = get_streams_to_sync(list(STREAMS.values()), state)
    selected_streams = get_selected_streams(remaining_streams, selected_stream_ids)
    LOGGER.info('Starting sync. Will sync these streams: %s',
                [stream.tap_stream_id for stream in selected_streams])
    for stream_class in selected_streams:
        if stream_class.parent_tap_stream_id:
            # These streams are synced as part of their parent streams
            continue

        LOGGER.info('Syncing %s', stream_class.tap_stream_id)
        state = singer.set_currently_syncing(state, stream_class.tap_stream_id)
        singer.write_state(state)

        try:
            stream = build_stream(client, stream_class, catalog, selected_stream_ids)
            state = stream.sync(state)
        except SourceUnavailableException as ex:
            LOGGER.error(sanitize_error_message(str(ex), client.config))
        except UriTooLongException as ex:
            LOGGER.fatal("For stream - %s, please select fewer fields. "
                         "The current selection exceeds Hubspot's maximum character allowance.",
                         stream_class.tap_stream_id)
            raise ex
    state = singer.set_currently_syncing(state, None)
    singer.write_state(state)
    LOGGER.info("Sync completed")
