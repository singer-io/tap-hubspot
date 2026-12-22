# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import metrics
from singer import utils

from tap_hubspot.client import get_url
from tap_hubspot.streams.abstracts import BaseStream, lift_properties_and_versions

CONTACTS_BY_COMPANY = "contacts_by_company"

IGNORED_ASSOCIATION_ERRORS = {'OBJECT_NOT_FOUND'}

UNFINISHED_BATCH_STATUSES = {'PENDING', 'PROCESSING', 'CANCELED'}

default_contacts_by_company_params = {'count' : 100}

def _next_contacts_input(row, seen_cursors):
    """
    Return the request input for the next page of a company's associations, or None when
    there are no more pages. Cursors are tracked per company, since different companies can
    legitimately be handed the same cursor value.
    """
    after = ((row.get('paging') or {}).get('next') or {}).get('after')
    if not after:
        return None

    company_cursors = seen_cursors.setdefault(str(row['from']['id']), set())
    if after in company_cursors:
        raise RuntimeError("Associations batch read returned the same page cursor twice for a company")
    company_cursors.add(after)
    return {'id': row['from']['id'], 'after': after}

def _write_contacts_by_company_rows(row, writer):
    """Write one record per associated contact; `writer` transforms and emits a record."""
    company_id = row['from']['id']
    # Deduplicate contacts within this page, separate pages do not overlap.
    written = set()
    for contact in row['to']:
        if contact['toObjectId'] in written:
            continue
        written.add(contact['toObjectId'])
        writer({'company-id': company_id, 'contact-id': contact['toObjectId']})

class ContactsByCompany(BaseStream):
    """
    Associations of the companies read by the parent `companies` stream. The parent hands over its
    company ids in batches (`sync_batch`) instead of one parent record at a time.
    """
    tap_stream_id = CONTACTS_BY_COMPANY
    key_properties = ["company-id", "contact-id"]
    replication_method = "FULL_TABLE"
    replication_keys = []
    parent = "companies"

    def write_schema(self, schema=None):
        # NB> to do: support stream aliasing and field selection
        schema = schema or self.load_schema()
        singer.write_schema(self.tap_stream_id, schema, self.key_properties)

    def _get_rows(self, url, inputs):
        """
        Request one round of the associations batch read and return its result rows.
        HubSpot answers 207 with OBJECT_NOT_FOUND errors for companies without associations,
        which are ignored. Any other error fails the sync so associations are not silently dropped.
        """
        response = self.client.post_search_endpoint(url, {'inputs': inputs}).json()

        # An unfinished batch has no usable results, so advancing the offset would skip those associations.
        if response.get('status') in UNFINISHED_BATCH_STATUSES:
            raise RuntimeError(f"Associations batch read did not complete: {response['status']}")

        errors = response.get('errors') or []
        categories = [error.get('category') if isinstance(error, dict) else None for error in errors]
        unexpected = sorted({str(category) for category in categories if category not in IGNORED_ASSOCIATION_ERRORS})
        # Errors without any detail cannot be classified. Only counts and categories are
        # reported, since error contexts can hold record ids.
        if unexpected or (response.get('numErrors') and not errors):
            raise RuntimeError(f"Associations batch read returned partial errors: "
                               f"{response.get('numErrors') or len(errors)} error(s), "
                               f"unexpected categories: {unexpected or 'unknown'}")

        # A response made only of ignored errors may carry no results at all.
        if response.get('results') is None and not errors:
            raise RuntimeError(f"Unexpected API response: results not in {response.keys()}")
        return response.get('results') or []

    def _iter_rows(self, url, company_ids):
        """
        Yield the associations rows of every company, following each company's own paging cursor.
        Companies with more contacts than fit in one response come back with a cursor and are
        requested again, alone, until none is left.
        """
        inputs = [{'id': company_id} for company_id in company_ids]
        seen_cursors = {}
        while inputs:
            next_inputs = []
            for row in self._get_rows(url, inputs):
                yield row
                next_input = _next_contacts_input(row, seen_cursors)
                if next_input:
                    next_inputs.append(next_input)
            inputs = next_inputs

    def sync(self, state, parent_obj=None):
        raise NotImplementedError(
            "contacts_by_company is synced in batches by its parent, see sync_batch"
        )

    def sync_batch(self, state, company_ids, mdata):
        """
        Write the contacts of a batch of companies. `mdata` is the metadata of the parent `companies`
        stream, which is what has always been used to transform these records.
        """
        # Return state as it is if company ids list is empty
        if len(company_ids) == 0:
            return state

        schema = self.load_schema()
        url = get_url("contacts_by_company_v3")

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            with metrics.record_counter(CONTACTS_BY_COMPANY) as counter:
                def write_record(record):
                    counter.increment()
                    record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
                    singer.write_record("contacts_by_company", record, time_extracted=utils.now())

                for row in self._iter_rows(url, company_ids):
                    _write_contacts_by_company_rows(row, write_record)

        # Only advance the offset once every page of the batch has been written.
        state = singer.set_offset(state, "contacts_by_company", 'offset', company_ids[-1])
        singer.write_state(state)
        return state
