# pylint: disable=line-too-long
"""
Reading of CRM objects (companies, deals) from HubSpot's date-versioned objects API.

The legacy v1/v2 endpoints returned every property as `{value, timestamp, source, sourceId, versions}`.
The objects API returns flat values, so the records are rebuilt in that shape from two calls:
 - a cursor-paged list (`GET`, up to 100 records) used to find the records that changed, and
 - a batch read (`POST`, up to 50 ids because history is requested) that returns the properties with their history.
"""
import singer
from singer import metrics
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import BaseStream

# HubSpot caps list pages and batch reads at 50 records when `propertiesWithHistory` is used
BATCH_SIZE = 50

IGNORED_BATCH_ERRORS = {'OBJECT_NOT_FOUND'}

UNFINISHED_BATCH_STATUSES = {'PENDING', 'PROCESSING', 'CANCELED'}


def to_epoch_millis(value):
    """ISO 8601 timestamp to the epoch milliseconds the legacy endpoints returned."""
    return int(round(utils.strptime_with_tz(value).timestamp() * 1000))


def legacy_property(value, history, latest_only=False):
    """
    Rebuild the legacy `{value, timestamp, source, sourceId, versions}` object of one property.
    `history` is the property's `propertiesWithHistory` list (`sourceType` is what the legacy API called
    `source`); the newest entry gives the timestamp and the source of the current value. `sourceVid` has
    no equivalent in the objects API, so it is never populated. A property without history keeps its value only.
    """
    entries = sorted((entry for entry in history or [] if entry.get('timestamp')),
                     key=lambda entry: utils.strptime_with_tz(entry['timestamp']), reverse=True)
    if not entries:
        return {'value': value}

    versions = [{'value': entry.get('value'), 'timestamp': to_epoch_millis(entry['timestamp']),
                 'source': entry.get('sourceType'), 'sourceId': entry.get('sourceId')} for entry in entries]
    newest = versions[0]
    return {'value': newest['value'] if value is None else value,
            'timestamp': newest['timestamp'],
            'source': newest['source'],
            'sourceId': newest['sourceId'],
            'versions': versions[:1] if latest_only else versions}


def to_legacy_record(obj, id_key, latest_only=False, value_only=lambda name: False):
    """
    A legacy-shaped record from an objects API result. `portalId` is not part of the objects API and stays
    null; `isDeleted` is the object's `archived` flag. Properties for which `value_only(name)` is true are
    reduced to their value (the shape the tap has always given the calculated `hs_v2_*` deal properties).
    """
    flat = obj.get('properties') or {}
    history = obj.get('propertiesWithHistory') or {}
    properties = {}
    for name in list(flat) + [name for name in history if name not in flat]:
        value = flat.get(name)
        entries = history.get(name)
        if value is None and not entries:
            continue
        properties[name] = {'value': value} if value_only(name) else legacy_property(value, entries, latest_only)
    return {'portalId': None, id_key: int(obj['id']), 'isDeleted': bool(obj.get('archived')), 'properties': properties}


class CrmHistoryStream(BaseStream):  # pylint: disable=abstract-method  # `sync` is implemented by the concrete streams
    """Base of the streams read with `iter_pages` and `read_objects` (companies, deals)."""

    batch_endpoint = None

    def property_names(self):
        """
        Every property of the schema, as the legacy endpoints returned them whatever was selected (the
        transformer then keeps the selected fields only). They are sent in the request body, so their
        number is not limited by the length of a URL.
        """
        schema = self.catalog['schema']['properties']
        names = {field[len('property_'):] for field in schema if field.startswith('property_')}
        names |= set(schema.get('properties', {}).get('properties', {}))
        return sorted(names)

    @staticmethod
    def modified_time(row):
        """`hs_lastmodifieddate`, or `createdate` when there is none, of a listed record (None: always sync it)."""
        properties = row.get('properties') or {}
        value = properties.get('hs_lastmodifieddate') or properties.get('createdate')
        return utils.strptime_with_tz(value) if value else None

    def changed_ids(self, page, start, max_bk_value):
        """
        The ids of the listed records modified since `start` (or without any timestamp), and the newest
        modification time seen so far.
        """
        ids = []
        for row in page:
            modified_time = self.modified_time(row)
            if modified_time and modified_time >= max_bk_value:
                max_bk_value = modified_time
            if not modified_time or modified_time >= start:
                ids.append(int(row['id']))
        return ids, max_bk_value

    def iter_pages(self, state, url, params):
        """
        Yield the results of every page of a cursor-paged listing. The cursor of the next page is kept in the
        state (`offset.after`) once the current page has been consumed, so that an interrupted sync resumes there.
        """
        stream_id = self.tap_stream_id
        saved_cursor = singer.get_offset(state, stream_id, {}).get('after')
        if saved_cursor:
            params['after'] = str(saved_cursor)

        with metrics.record_counter(stream_id) as counter:
            while True:
                data = self.client.request(url, params).json()
                if data.get('results') is None:
                    raise RuntimeError(f"Unexpected API response: results not in {data.keys()}")

                counter.increment(len(data['results']))
                yield data['results']

                cursor = ((data.get('paging') or {}).get('next') or {}).get('after')
                if not cursor:
                    break
                params['after'] = cursor
                state = singer.clear_offset(state, stream_id)
                state = singer.set_offset(state, stream_id, 'after', cursor)
                singer.write_state(state)

        state = singer.clear_offset(state, stream_id)
        singer.write_state(state)

    def check_batch_response(self, response):
        """
        Fail on anything but a complete batch whose only errors are objects that no longer exist, so that
        records are not silently dropped.
        """
        stream_id = self.tap_stream_id
        if response.get('status') in UNFINISHED_BATCH_STATUSES:
            raise RuntimeError(f"{stream_id} batch read did not complete: {response['status']}")

        errors = response.get('errors') or []
        categories = [error.get('category') if isinstance(error, dict) else None for error in errors]
        unexpected = sorted({str(category) for category in categories
                             if category not in IGNORED_BATCH_ERRORS})
        # Only counts and categories are reported, since error contexts can hold record ids
        if unexpected or (response.get('numErrors') and not errors):
            raise RuntimeError(f"{stream_id} batch read returned partial errors: "
                               f"{response.get('numErrors') or len(errors)} error(s), "
                               f"unexpected categories: {unexpected or 'unknown'}")
        if response.get('results') is None and not errors:
            raise RuntimeError(f"Unexpected API response: results not in {response.keys()}")
        if errors:
            LOGGER.info("%s: %d record(s) were deleted before they could be read",
                        stream_id, len(errors))

    def read_objects(self, ids, property_names):
        """
        Read the objects with their property history, in the order of `ids`. Objects deleted since the
        listing (OBJECT_NOT_FOUND) are skipped.
        """
        url = get_url(self.batch_endpoint)
        objects = {}
        for start in range(0, len(ids), BATCH_SIZE):
            body = {'inputs': [{'id': str(object_id)} for object_id in ids[start:start + BATCH_SIZE]],
                    'properties': property_names,
                    'propertiesWithHistory': property_names}
            response = self.client.post_search_endpoint(url, body).json()
            self.check_batch_response(response)
            objects.update({str(obj['id']): obj for obj in response.get('results') or []})

        return [objects[str(object_id)] for object_id in ids if str(object_id) in objects]
