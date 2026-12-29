# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.streams.abstracts import get_current_sync_start, write_current_sync_start
from tap_hubspot.streams.crm_history import CrmHistoryStream

# Objects the listing is asked for associations with (`associations` parameter of the list endpoint), and the
# object type each one is read with in the associations batch read (`/crm/associations/<version>/deal/<type>/batch/read`)
ASSOCIATION_OBJECT_TYPES = {'contacts': 'contact', 'companies': 'company', 'deals': 'deal'}

# Deals per request of the associations batch read
ASSOCIATIONS_BATCH_SIZE = 100

# The bookmark key of the releases that read the deals from the v1 endpoints (`hs_lastmodifieddate` property)
PREVIOUS_BOOKMARK_KEY = 'property_hs_lastmodifieddate'


def next_cursor(collection):
    """The `paging.next.after` cursor of one association collection (None on its last page)."""
    if not isinstance(collection, dict):
        return None
    return ((collection.get('paging') or {}).get('next') or {}).get('after')

def is_paged(associations):
    """True when HubSpot reports more associations than the listing returned (`paging.next`)."""
    return any(next_cursor(collection) for collection in (associations or {}).values())

def unique_collection(collection):
    """
    One association collection (`{results: [{id, type}, ...], paging}`) minus repeated entries. An entry is only
    a repeat when the very same `id` and `type` is listed twice: the same id with another association `type`
    (for instance a company that is both the primary and an unlabeled association) is a different relationship.
    """
    if not isinstance(collection, dict) or collection.get('results') is None:
        return collection
    seen = set()
    results = []
    for entry in collection['results']:
        identity = (entry.get('id'), entry.get('type'))
        if identity not in seen:
            seen.add(identity)
            results.append(entry)
    return {**collection, 'results': results}

def unique_associations(associations):
    """
    The `associations` of a listed deal as the API returned them, minus repeated entries (see `unique_collection`).
    Every key is an associated object type; the same id under another object type is a different relationship.
    """
    return {object_type: unique_collection(collection) for object_type, collection in (associations or {}).items()}

def is_identifier(value):
    """A HubSpot object id as an API returns it: a non-empty (not blank) string or an integer, never a boolean."""
    if isinstance(value, bool):
        return False
    return isinstance(value, int) or (
        isinstance(value, str) and bool(value) and value == value.strip()
    )

def association_rows(results, submitted_ids, label):
    """
    The rows of one associations batch read response as `{deal_id: row}`, checked against the deal ids submitted in
    that same request: exactly one well-formed row per submitted id, none missing, repeated or unexpected.
    Only counts are reported, never ids.
    """
    rows = {}
    for row in results:
        source = row.get('from') if isinstance(row, dict) else None
        if not isinstance(source, dict) or not is_identifier(source.get('id')) or not isinstance(row.get('to'), list):
            raise RuntimeError(f"Unexpected API response: malformed row in the {label}")
        if any(not isinstance(target, dict) or not is_identifier(target.get('toObjectId')) for target in row['to']):
            raise RuntimeError(f"Unexpected API response: malformed target in the {label}")
        deal_id = str(source['id'])
        if deal_id in rows:
            raise RuntimeError(f"The {label} returned more than one row for a deal")
        rows[deal_id] = row
    submitted = {str(deal_id) for deal_id in submitted_ids}
    if set(rows) - submitted:
        raise RuntimeError(f"The {label} returned {len(set(rows) - submitted)} row(s) for deals that were not requested")
    if submitted - set(rows):
        raise RuntimeError(f"The {label} did not answer for {len(submitted - set(rows))} deal(s)")
    return rows

def with_remaining_associations(collection, targets):
    """
    A listed association collection completed with `targets`, the `to` entries of every page of the associations
    batch read (`{toObjectId, associationTypes: [{category, typeId, label}]}`).
    The entries of the listing are kept, with their `type`; the association types the batch read reports for an object
    the listing already names are merged (without repeats) into its first entry. Associated objects the listing does
    not name are added as
    `{id, type: None, associationTypes}`: the batch read describes the association by its `associationTypes`, and
    no mapping to the `type` name of the listing (`deal_to_contact`, ...) is documented, so none is made up.
    `paging` is dropped since no page is left (HubSpot omits it on a last page).
    """
    results = []
    known = {}
    for entry in collection.get('results') or []:
        # entries are copied: the listing's own objects are never modified
        entry = dict(entry)
        results.append(entry)
        known.setdefault(str(entry.get('id')), entry)
    added = {}
    for target in targets:
        object_id = str(target['toObjectId'])
        # An object the listing already names keeps its entry (and its `type`); the association types the batch
        # read reports for it are merged into the first one rather than dropped.
        entry = known.get(object_id) or added.setdefault(object_id, {'id': object_id, 'type': None, 'associationTypes': []})
        merged = list(entry.get('associationTypes') or [])
        for association_type in target.get('associationTypes') or []:
            if association_type not in merged:
                merged.append(association_type)
        if merged:
            entry['associationTypes'] = merged
    return {**{key: value for key, value in collection.items() if key != 'paging'},
            'results': results + list(added.values())}


class Deals(CrmHistoryStream):
    tap_stream_id = "deals"
    key_properties = ["id"]
    replication_method = "INCREMENTAL"
    replication_keys = ["updatedAt"]
    batch_endpoint = "deals_v3_batch_read"

    def wanted_association_types(self):
        """
        The object types whose associations are read. `associations` has to be selected; a type is then read unless
        the catalog explicitly deselects it (breadcrumb `properties.associations.properties.<type>`).
        """
        if self.metadata.get(('properties', 'associations'), {}).get('selected') is not True:
            return ()
        return tuple(object_type for object_type in ASSOCIATION_OBJECT_TYPES
                     if self.metadata.get(('properties', 'associations', 'properties', object_type), {})
                     .get('selected') is not False)

    def read_associations(self, deal_ids, object_type):
        """
        Every association of the deals to one object type, as `{deal_id: [to entry, ...]}`, read from the
        associations batch read and following the cursor each deal is handed back until none is left.
        A response that is not complete, reports any error or does not answer for a deal fails the sync:
        a deal must never be written with associations missing.
        """
        label = f"deals {object_type} associations batch read"
        url = get_url('deals_associations_batch_read', to_object_type=ASSOCIATION_OBJECT_TYPES[object_type])
        found = {deal_id: [] for deal_id in deal_ids}
        for start in range(0, len(deal_ids), ASSOCIATIONS_BATCH_SIZE):
            inputs = [{'id': deal_id} for deal_id in deal_ids[start:start + ASSOCIATIONS_BATCH_SIZE]]
            seen_cursors = {}
            while inputs:
                response = self.client.post_search_endpoint(url, {'inputs': inputs}).json()
                self.check_batch_response(response, tolerated=(), label=label)
                # Every response is checked against what was submitted in its own request, continuations included
                rows = association_rows(response['results'], [item['id'] for item in inputs], label)
                next_inputs = []
                for deal_id, row in rows.items():
                    found[deal_id].extend(row['to'])
                    after = next_cursor(row)
                    if after:
                        if after in seen_cursors.setdefault(deal_id, set()):
                            raise RuntimeError(f"The {label} returned the same page cursor twice for a deal")
                        seen_cursors[deal_id].add(after)
                        next_inputs.append({'id': deal_id, 'after': after})
                inputs = next_inputs
        return found

    def complete_associations(self, associations, wanted):
        """
        `associations` is `{deal_id: associations as listed}`. Returns them deduplicated and, for every wanted type
        the listing has more pages of (`paging.next`), completed with the associations read from the beginning with
        the associations batch read, whose cursors are the documented ones (the cursor of the listing is not
        handed to it). Types are independent: each has its own request and cursors, and none is requested unless
        the listing reported a next page for it.
        """
        complete = {deal_id: unique_associations(found) for deal_id, found in associations.items()}
        for object_type in wanted:
            paged = [deal_id for deal_id, found in complete.items() if next_cursor(found.get(object_type))]
            if not paged:
                continue
            LOGGER.info("deals: reading every %s association of %d deal(s) with more than one page", object_type, len(paged))
            remaining = self.read_associations(paged, object_type)
            for deal_id in paged:
                complete[deal_id][object_type] = unique_collection(
                    with_remaining_associations(complete[deal_id][object_type], remaining[deal_id]))
        return complete

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        bookmark_key = 'updatedAt'

        # An existing connection keeps its position:
        # the bookmark of the previous replication key is used until this stream has written its own.
        start = utils.strptime_with_tz(self.get_start(state, bookmark_key, older_bookmark_key=PREVIOUS_BOOKMARK_KEY))
        max_bk_value = start
        LOGGER.info("sync_deals from %s", start)
        # Listing finds the deals that changed (`id` and `updatedAt`); they are then read in full with their
        # property history. The batch read cannot return associations, so they come from the listing.
        params = {'limit': 100}

        schema = self.load_schema()
        self.write_schema(schema)

        wanted = self.wanted_association_types()
        if wanted:
            params['associations'] = ",".join(wanted)

        property_names = self.property_names()
        url = get_url('deals_all')

        # To handle records updated between start of the table sync and the end, store the current sync start in
        # the state and not move the bookmark past this value. A sync that resumes from a saved listing cursor keeps
        # the start of the interrupted one: deals changed after their page was read would otherwise fall behind
        # the bookmark of the resumed run.
        resuming = bool(singer.get_offset(state, self.tap_stream_id, {}).get('after'))
        sync_start_time = (get_current_sync_start(state, self.tap_stream_id) if resuming else None) or utils.now()
        state = write_current_sync_start(state, self.tap_stream_id, sync_start_time)
        singer.write_state(state)

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # The cursor of the next page is only stored once every deal of the current page is written (see
            # `iter_pages`), so an interruption anywhere in a page reads that page again: deals can repeat, none is skipped.
            for page in self.iter_pages(state, url, params):
                modified_ids, max_bk_value = self.changed_ids(page, start, max_bk_value)
                listed = {str(row['id']): row['associations'] for row in page
                          if row.get('associations') is not None and int(row['id']) in modified_ids}

                deals = self.read_objects(modified_ids, property_names)
                # The associations beyond the first page are read before any deal of the page is written
                associations = self.complete_associations(
                    {str(deal['id']): listed[str(deal['id'])] for deal in deals if str(deal['id']) in listed}, wanted)

                for deal in deals:
                    if str(deal['id']) in associations:
                        deal = {**deal, 'associations': associations[str(deal['id'])]}
                    record = bumble_bee.transform(deal, schema, mdata)
                    singer.write_record("deals", record, self.stream_alias, time_extracted=utils.now())

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, 'deals', bookmark_key, utils.strftime(new_bookmark))
        state = singer.clear_bookmark(state, 'deals', 'current_sync_start')
        singer.write_state(state)
        return state
