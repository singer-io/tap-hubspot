# pylint: disable=line-too-long
"""
Read companies and deals using HubSpot's date-versioned Objects API.

List requests identify changed records, batch reads retrieve their properties and property history.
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


def reported_errors(error):
    """Return the number of records represented by an error entry."""
    context = error.get('context') if isinstance(error, dict) else None
    ids = context.get('ids') if isinstance(context, dict) else None
    return max(1, len(ids)) if isinstance(ids, list) else 1


class CrmHistoryStream(BaseStream):  # pylint: disable=abstract-method
    """Base stream for reading CRM objects and property history."""

    batch_endpoint = None

    def property_names(self):
        """Return all schema property names for the batch request."""
        return sorted(self.catalog['schema']['properties'].get('properties', {}).get('properties', {}))

    def is_wanted(self, field):
        """Check whether a top-level field is selected."""
        return self.metadata.get(('properties', field), {}).get('selected') is not False

    @staticmethod
    def modified_time(row):
        """Return a record's updatedAt timestamp, if available."""
        value = row.get('updatedAt')
        return utils.strptime_with_tz(value) if value else None

    def changed_ids(self, page, start, max_bk_value):
        """
        Return changed record IDs and the latest modification timestamp.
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
        """Yield listing pages and checkpoint the next cursor after each page."""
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
                # Persist the next page cursor
                state = singer.clear_offset(state, stream_id)
                state = singer.set_offset(state, stream_id, 'after', cursor)
                singer.write_state(state)

        state = singer.clear_offset(state, stream_id)
        singer.write_state(state)

    def check_batch_response(self, response, tolerated=frozenset(IGNORED_BATCH_ERRORS), label=None):
        """
        Validate batch completeness and reject unexpected errors.
        Only tolerated errors, such as deleted objects, are skipped.
        """
        stream_id = self.tap_stream_id
        label = label or f"{stream_id} batch read"
        if not isinstance(response, dict):
            raise RuntimeError(
                f"Unexpected API response: {type(response).__name__} instead of an object"
            )

        if response.get('status') in UNFINISHED_BATCH_STATUSES:
            raise RuntimeError(f"{label} did not complete: {response['status']}")

        errors = [] if response.get('errors') is None else response['errors']
        if not isinstance(errors, list):
            raise RuntimeError(
                f"{label} returned malformed errors: a {type(errors).__name__} instead of a list"
            )

        categories = [error.get('category') if isinstance(error, dict) else None for error in errors]
        unexpected = sorted({str(category) for category in categories if category not in tolerated})

        num_errors = response.get('numErrors')
        invalid_num_errors = (
            isinstance(num_errors, bool) or
            not isinstance(num_errors, int) or
            num_errors < 0
        )
        if num_errors is not None and invalid_num_errors:
            raise RuntimeError(
                f"{label} returned a malformed numErrors: {type(num_errors).__name__}"
            )

        # Error counts may represent individual errors or affected records.
        reported = sum(reported_errors(error) for error in errors)
        if unexpected or (num_errors or 0) > reported:
            raise RuntimeError(
                f"{label} returned partial errors: "
                f"{max(num_errors or 0, len(errors))} error(s) announced, {len(errors)} detailed, "
                f"unexpected categories: {unexpected or 'unknown'}"
            )

        if not errors and response.get('results') is None:
            raise RuntimeError(f"Unexpected API response: results not in {response.keys()}")

        if response.get('results') is not None and not isinstance(response['results'], list):
            raise RuntimeError(
                f"Unexpected API response: results is a {type(response['results']).__name__}"
            )
        if errors:
            LOGGER.info("%s: %d record(s) were deleted before they could be read", stream_id, len(errors))

    def history_names(self, property_names):
        """Return selected properties whose history should be retrieved."""
        if not self.is_wanted('propertiesWithHistory'):
            return []
        return [name for name in property_names
                if self.metadata.get(('properties', 'propertiesWithHistory', 'properties', name), {})
                .get('selected') is not False]

    def read_objects(self, ids, property_names):
        """
        Read objects in batches, including selected property history.
        Skip objects deleted after the listing request.
        """
        url = get_url(self.batch_endpoint)
        history = self.history_names(property_names)
        objects = {}
        for start in range(0, len(ids), BATCH_SIZE):
            body = {'inputs': [{'id': str(object_id)} for object_id in ids[start:start + BATCH_SIZE]],
                    'properties': property_names}
            if history:
                body['propertiesWithHistory'] = history
            response = self.client.post_search_endpoint(url, body).json()
            self.check_batch_response(response)
            objects.update({str(obj['id']): obj for obj in response.get('results') or []})

        return [objects[str(object_id)] for object_id in ids if str(object_id) in objects]
