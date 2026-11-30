"""
Webhooks Journal mode's side of the tap: read the records the journal says
changed through the endpoints polling reads them from, and emit them as polling
would. Calls the tap's helpers through the module, so patching them in
tap_hubspot (for example tap_hubspot.request) applies here too.
"""
import collections
import re
import urllib.parse

import attr
import backoff
import singer
from singer import metadata, metrics, utils
from singer import Transformer, UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING

import tap_hubspot as tap
from tap_hubspot import webhooks_journal

LOGGER = singer.get_logger()

HYDRATION_BATCH_SIZE = 100
# The property deals and companies read their modified time from.
V1_LAST_MODIFIED_PROPERTY = 'hs_lastmodifieddate'
# The category batch reads give an id they found nothing for: no such record, or
# no associations of the requested type.
BATCH_READ_NOT_FOUND = "OBJECT_NOT_FOUND"
# The list endpoint keys inline associations by the associated type's lowercased
# plural form, which differs from some of the names the streams request them by.
ASSOCIATION_RESPONSE_KEYS = {"contact": "contacts", "company": "companies",
                             "conversations": "conversation sessions"}
# The list endpoint orders inline associations by category, then type id, then
# associated id, and returns the first this many per associated type.
ASSOCIATION_CATEGORY_ORDER = {"HUBSPOT_DEFINED": 0, "USER_DEFINED": 1}
LIST_ASSOCIATIONS_LIMIT = 100
# The object type of each association type the v3 streams request, and of each
# association list in a v1 deal.
ASSOCIATION_OBJECT_TYPE_IDS = {"contact": "0-1", "contacts": "0-1", "company": "0-2", "companies": "0-2",
                               "deals": "0-3", "tickets": "0-5", "tasks": "0-27", "notes": "0-46",
                               "meetings": "0-47", "calls": "0-48", "emails": "0-49"}
DEAL_ASSOCIATION_OBJECT_TYPE_IDS = {"associatedVids": "0-1", "associatedCompanyIds": "0-2",
                                    "associatedDealIds": "0-3"}


class BatchReadException(Exception):
    """A batch read reported an error other than not finding an id."""


@attr.s
class JournalRun:
    """What the journal streams of one sync share. Made once per sync."""
    # {stream id: schema}, each written once per run as polling does.
    schemas = attr.ib(default=attr.Factory(dict))
    # {(from type, to type): {type id: list endpoint type name}, or None when
    # the types can't be read}.
    association_type_names = attr.ib(default=attr.Factory(dict))


@attr.s(frozen=True)
class JournalSpec:
    """How one stream is read from the journal."""
    # None for custom objects, whose ids come from the schemas response.
    object_type_id = attr.ib()
    bookmark_keys = attr.ib()
    # (STATE, ctx, stream_id, catalog, mdata, changes, ceiling, run) -> STATE
    emit = attr.ib()
    # (ctx, stream_id, catalog, mdata) -> the object types whose association
    # changes alter the emitted records: () for none, None for any.
    associated_types = attr.ib()
    # Whether deleted records are read and emitted, as polling lists them.
    reads_deleted = attr.ib(default=False)
    # Other streams whose page offset the stream's poll resumes from.
    child_offset_stream_ids = attr.ib(default=())


@attr.s(frozen=True)
class V3Source:
    """Where a v3 stream's records are read from and how they are written."""
    url = attr.ib()
    params = attr.ib()
    from_type = attr.ib()
    load_schema = attr.ib()
    record_stream_alias = attr.ib()


def chunks(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def split_names(value):
    return [name for name in value.split(',') if name]


def quote_path_segment(value):
    return urllib.parse.quote(str(value), safe='')


def is_field_emitted(mdata, field_name):
    """Mirrors singer's Transformer, which only drops deselected or unsupported fields."""
    field_mdata = mdata.get(('properties', field_name), {})
    if field_mdata.get('inclusion') == 'automatic':
        return True
    return field_mdata.get('selected') is not False and field_mdata.get('inclusion') != 'unsupported'


def get_key_properties(stream_id):
    return next(stream.key_properties for stream in tap.STREAMS if stream.tap_stream_id == stream_id)


@backoff.on_exception(backoff.constant,
                      BatchReadException,
                      max_tries=5,
                      jitter=None,
                      interval=10)
def post_batch_read(url, body, params=None):
    """
    A batch read's response body. A forbidden read raises SourceUnavailableException.
    Any per-id error other than not found is raised (after retries) rather than
    read as a missing id, so the change it belongs to isn't skipped.
    """
    data = tap.post_search_endpoint(url, body, params=params, forbidden_as_unavailable=True).json()
    errors = [error for error in data.get('errors') or []
              if not isinstance(error, dict) or error.get('category') != BATCH_READ_NOT_FOUND]
    if errors:
        raise BatchReadException("Batch read {} returned errors: {}".format(url, tap.sanitize_error_message(errors)))
    return data


def get_emitted_association_types(association_types, schema):
    """
    The association types whose response key the Transformer keeps. It drops
    keys the schema's associations object doesn't list, so polling never emits
    those types.
    """
    association_schema = schema.get('properties', {}).get('associations', {})
    keys = association_schema.get('properties') or {}
    patterns = association_schema.get('patternProperties') or {}
    if not keys and not patterns:
        return association_types
    return [name for name in association_types
            if ASSOCIATION_RESPONSE_KEYS.get(name, name) in keys
            or any(re.match(pattern, ASSOCIATION_RESPONSE_KEYS.get(name, name)) for pattern in patterns)]


def get_association_type_names(run, from_type, to_type):
    """
    The list endpoint's name for each of a pair's association types, by type id,
    read once per sync. An id listed more than once has no single name, so it is
    left out and records with that type are read the way polling reads them.
    None when the types can't be read, so every record is read that way.
    """
    key = (from_type, to_type)
    if key not in run.association_type_names:
        url = tap.get_url('association_types', from_type=from_type, to_type=to_type)
        try:
            types = tap.request(url).json().get('results') or []
        except tap.SourceUnavailableException as ex:
            LOGGER.warning("Webhooks Journal: reading %s associations of %s records one record at a time, "
                           "because their association types can't be read: %s",
                           to_type, from_type, tap.sanitize_error_message(ex))
            run.association_type_names[key] = None
            return None
        id_counts = collections.Counter(str(association_type['id']) for association_type in types)
        run.association_type_names[key] = {str(association_type['id']): association_type['name']
                                           for association_type in types
                                           if id_counts[str(association_type['id'])] == 1}
    return run.association_type_names[key]


def build_list_associations(row, type_names):
    """
    A v4 associations batch read row in the list endpoint's shape: one entry per
    associated record and association type, in the list endpoint's order, cut at
    its limit. Past the limit the list endpoint also returns a paging cursor, which
    no schema emits. None when the row can't be matched: a paged row may lack
    entries that sort into the first page, and a type without a known name or
    category can't be named or placed.
    """
    if row.get('paging'):
        return None
    entries = []
    for associated in row['to']:
        for association_type in associated['associationTypes']:
            name = type_names.get(str(association_type['typeId']))
            category = ASSOCIATION_CATEGORY_ORDER.get(association_type['category'])
            if name is None or category is None:
                return None
            entries.append(((category, int(association_type['typeId']), int(associated['toObjectId'])),
                            {'id': str(associated['toObjectId']), 'type': name}))
    entries.sort(key=lambda entry: entry[0])
    return {'results': [entry for _, entry in entries[:LIST_ASSOCIATIONS_LIMIT]]}


def add_associations_read_by_id(url, from_type, record, to_types, archived):
    """Add the list endpoint's associations of to_types to a record, from the v3 read by id."""
    try:
        resp = tap.request(f"{url}/{quote_path_segment(record['id'])}",
                           {'associations': ','.join(to_types), 'archived': archived}, missing_ok=True)
    except tap.SourceUnavailableException as ex:
        LOGGER.warning("Webhooks Journal: leaving %s associations out of %s record %s: %s",
                       ",".join(to_types), from_type, record['id'], tap.sanitize_error_message(ex))
        return
    if resp is None:
        LOGGER.warning("Webhooks Journal: leaving %s associations out of %s record %s: it was not found",
                       ",".join(to_types), from_type, record['id'])
        return
    associations = resp.json().get('associations') or {}
    for to_type in to_types:
        key = ASSOCIATION_RESPONSE_KEYS.get(to_type, to_type)
        if key in associations:
            record['associations'][key] = associations[key]


def get_association_types_to_read(params, mdata, schema):
    """
    (the association types to read, in reading order; those the schema emits).
    A type the schema drops only decides whether a record emits an empty
    associations object, so it is read last, for records no other type answered.
    """
    if not is_field_emitted(mdata, 'associations'):
        return [], set()
    requested = split_names(params['associations'])
    emitted = set(get_emitted_association_types(requested, schema))
    return ([name for name in requested if name in emitted] +
            [name for name in requested if name not in emitted]), emitted


def batch_read_records(url, object_ids, properties, archived):
    """{id: record} for the ids the v3 batch read found."""
    body = {'inputs': [{'id': object_id} for object_id in object_ids], 'properties': properties}
    data = post_batch_read(url + '/batch/read', body, params={'archived': archived})
    return {record['id']: record for record in data.get('results', [])}


def read_association_rows(from_type, to_type, by_id, object_ids):
    """
    The v4 batch read's rows of the records' to_type associations. The list
    endpoint leaves out types with no associations, and the whole field when
    there are none, which the batch read matches by returning no row for that id.
    """
    url = tap.get_url('associations_batch_read', from_type=from_type, to_type=to_type)
    body = {'inputs': [{'id': object_id} for object_id in object_ids]}
    return [row for row in post_batch_read(url, body).get('results', [])
            if row.get('to') and str(row['from']['id']) in by_id]


def warn_associations_left_out(from_type, to_type, ex):
    # A token that can't read a type gets no rows for it, so the type's key is
    # left out, as it is for records without associations.
    LOGGER.warning("Webhooks Journal: leaving %s associations out of %s records: %s",
                   to_type, from_type, tap.sanitize_error_message(ex))


def attach_associations(run, from_type, to_type, by_id, object_ids):
    """
    Add the records' to_type associations rebuilt in the list endpoint's shape.
    Returns the ids of records whose associations of the type can't be rebuilt.
    """
    try:
        rows = read_association_rows(from_type, to_type, by_id, object_ids)
    except tap.SourceUnavailableException as ex:
        warn_associations_left_out(from_type, to_type, ex)
        return []
    type_names = get_association_type_names(run, from_type, to_type) if rows else {}
    unbuilt = []
    for row in rows:
        record = by_id[str(row['from']['id'])]
        associations = record.setdefault('associations', {})
        rebuilt = build_list_associations(row, type_names) if type_names is not None else None
        if rebuilt is None:
            unbuilt.append(record['id'])
        else:
            associations[ASSOCIATION_RESPONSE_KEYS.get(to_type, to_type)] = rebuilt
    return unbuilt


def mark_records_with_dropped_type_associations(from_type, to_type, by_id, object_ids):
    """
    Give records that have associations of a type the schema drops an empty
    associations object, as the list endpoint returns the field for them and
    the Transformer then empties it. Records that already have one are skipped.
    """
    unanswered = [object_id for object_id in object_ids if 'associations' not in by_id[object_id]]
    if not unanswered:
        return
    try:
        rows = read_association_rows(from_type, to_type, by_id, unanswered)
    except tap.SourceUnavailableException as ex:
        warn_associations_left_out(from_type, to_type, ex)
        return
    for row in rows:
        by_id[str(row['from']['id'])].setdefault('associations', {})


def read_v3_records_by_id(run, source, object_ids, archived, mdata, schema):
    """
    Batch read v3 records with the properties and associations of the stream's list
    request, and rebuild them in the list endpoint's shape. Associations come from
    the v4 batch read, which returns every association type of a pair, where the v3
    one leaves out unlabeled and user-defined types. A record whose associations of
    a type can't be rebuilt is read on its own for that type, from the v3 read by
    id, which returns them as the list endpoint does. Ids the batch read doesn't
    return are skipped.
    """
    properties = split_names(source.params['properties'])
    association_types, emitted_types = get_association_types_to_read(source.params, mdata, schema)
    records = []
    for chunk in chunks(object_ids, HYDRATION_BATCH_SIZE):
        by_id = batch_read_records(source.url, chunk, properties, archived)
        found_ids = [object_id for object_id in chunk if object_id in by_id]
        read_alone = collections.defaultdict(list)
        for to_type in association_types:
            if not found_ids:
                break
            if to_type in emitted_types:
                for object_id in attach_associations(run, source.from_type, to_type, by_id, found_ids):
                    read_alone[object_id].append(to_type)
            else:
                mark_records_with_dropped_type_associations(source.from_type, to_type, by_id, found_ids)

        for object_id, to_types in read_alone.items():
            add_associations_read_by_id(source.url, source.from_type, by_id[object_id], to_types, archived)

        records.extend(by_id[object_id] for object_id in found_ids)
    return records


def read_v1_records_by_id(endpoint, id_key, object_ids, params=None):
    records = []
    for object_id in object_ids:
        resp = tap.request(tap.get_url(endpoint, **{id_key: quote_path_segment(object_id)}),
                           dict(params or {}), missing_ok=True)
        if resp is not None:
            records.append(resp.json())
    return records


def write_journal_schema(run, stream_id, load, bookmark_properties=None, stream_alias=None):
    if stream_id not in run.schemas:
        run.schemas[stream_id] = load()
        singer.write_schema(stream_id, run.schemas[stream_id], get_key_properties(stream_id),
                            bookmark_properties, stream_alias)
    return run.schemas[stream_id]


def emit_journal_records(stream_id, records, schema, mdata, stream_alias, get_modified_time):
    """Transform and write records the way the polling sync does. Returns the newest modified time."""
    max_modified = None
    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        # Polling counts deals and companies as it lists them, so journal mode,
        # which lists nothing, adds a counter of the ones it emits.
        with metrics.record_counter(stream_id) as counter:
            for row in records:
                modified_time = get_modified_time(row)
                record = transformer.transform(tap.lift_properties_and_versions(row), schema, mdata)
                singer.write_record(stream_id, record, stream_alias, time_extracted=utils.now())
                counter.increment()
                if modified_time and (max_modified is None or modified_time > max_modified):
                    max_modified = modified_time
    return max_modified


def advance_journal_bookmark(STATE, stream_id, bookmark_keys, max_modified, ceiling):
    """
    Keep the polling bookmark moving in journal mode so turning it off resumes incrementally.
    Capped at the newest event consumed, less the clock skew margin: a hydrated record can
    be newer than changes to other records that are still further along in the journal.
    """
    if max_modified is None or ceiling is None:
        return STATE
    bookmark_key = bookmark_keys[0]
    older_bookmark_key = bookmark_keys[1] if len(bookmark_keys) > 1 else None
    candidate = min(max_modified, ceiling - webhooks_journal.CLOCK_SKEW_MARGIN)
    current = utils.strptime_to_utc(tap.get_start(STATE, stream_id, bookmark_key, older_bookmark_key))
    if candidate > current:
        STATE = singer.write_bookmark(STATE, stream_id, bookmark_key, utils.strftime(candidate))
    return STATE


def get_v1_row_modified_time(row):
    return tap.get_v1_modified_time(row['properties'], V1_LAST_MODIFIED_PROPERTY)


def emit_companies(STATE, ctx, stream_id, catalog, mdata, changes, ceiling, run):
    bookmark_keys = get_spec(stream_id).bookmark_keys
    schema = write_journal_schema(run, stream_id, lambda: tap.load_schema(stream_id),
                                  [bookmark_keys[0]], catalog.get('stream_alias'))
    records = read_v1_records_by_id('companies_detail', 'company_id', changes.changed_ids)
    max_modified = emit_journal_records(stream_id, records, schema, mdata, catalog.get('stream_alias'),
                                        get_v1_row_modified_time)

    if tap.CONTACTS_BY_COMPANY in ctx.selected_stream_ids:
        write_journal_schema(run, tap.CONTACTS_BY_COMPANY, lambda: tap.load_schema(tap.CONTACTS_BY_COMPANY))
        company_ids = [record['companyId'] for record in records]
        # Polling reads these once per page of companies, so reading them in the
        # same batches keeps each request to the size polling sends.
        for chunk in chunks(company_ids, tap.default_company_params['limit']):
            tap.write_contacts_by_company_records(STATE, ctx, chunk)

    return advance_journal_bookmark(STATE, stream_id, bookmark_keys, max_modified, ceiling)


def read_deals_by_id(deal_ids, params):
    """
    Read deals by id with the params polling lists them with, trimmed to what that
    list request returns: the by-id endpoint ignores those params and always
    returns associations and every property.
    """
    detail_params = {key: value for key, value in params.items() if key != 'limit'}
    records = read_v1_records_by_id('deals_detail', 'deal_id', deal_ids, detail_params)
    for record in records:
        if not params['includeAssociations']:
            record.pop('associations', None)
        if not params.get('includeAllProperties'):
            record['properties'] = {name: value for name, value in record.get('properties', {}).items()
                                    if name in params['properties']}
    return records


def emit_deals(STATE, _ctx, stream_id, catalog, mdata, changes, ceiling, run):
    bookmark_keys = get_spec(stream_id).bookmark_keys
    schema = write_journal_schema(run, stream_id, lambda: tap.load_schema(stream_id),
                                  [bookmark_keys[0]], catalog.get('stream_alias'))
    params, v3_fields = tap.get_deals_params(mdata)
    records = []
    for chunk in chunks(changes.changed_ids, HYDRATION_BATCH_SIZE):
        chunk_records = read_deals_by_id(chunk, params)
        if v3_fields and chunk_records:
            tap.merge_responses(chunk_records, tap.process_v3_deals_records(tap.get_v3_deals(v3_fields, chunk_records)))
        records.extend(chunk_records)
    max_modified = emit_journal_records(stream_id, records, schema, mdata, catalog.get('stream_alias'),
                                        get_v1_row_modified_time)
    return advance_journal_bookmark(STATE, stream_id, bookmark_keys, max_modified, ceiling)


def contacts_source(catalog, mdata):
    return V3Source(tap.get_url('contacts'), tap.get_contacts_params(catalog, mdata), 'contacts',
                    lambda: tap.load_schema('contacts'), catalog.get('stream_alias'))


def tickets_source(catalog, mdata):
    return V3Source(tap.get_url('tickets'), tap.get_tickets_params(catalog, mdata), 'tickets',
                    lambda: tap.load_schema('tickets'), catalog.get('stream_alias'))


def custom_object_source(catalog, mdata):
    # Polling writes custom object records under the catalog's stream name, while
    # it writes their schema under the stream alias, so the same is done here.
    return V3Source(tap.get_url("custom_objects", object_name=catalog["table_name"]),
                    tap.get_custom_object_params(catalog, mdata), "p_{}".format(catalog["table_name"]),
                    lambda: catalog.get('schema'), catalog.get('stream'))


def v3_emitter(get_source):
    def emit(STATE, _ctx, stream_id, catalog, mdata, changes, ceiling, run):
        spec = get_spec(stream_id)
        source = get_source(catalog, mdata)
        bookmark_key = spec.bookmark_keys[0]
        schema = write_journal_schema(run, stream_id, source.load_schema, [bookmark_key],
                                      catalog.get('stream_alias'))
        records = read_v3_records_by_id(run, source, changes.changed_ids, False, mdata, schema)
        if spec.reads_deleted:
            # Polling replicates these deleted records as archived ones.
            records += read_v3_records_by_id(run, source, changes.deleted_ids, True, mdata, schema)
        max_modified = emit_journal_records(stream_id, records, schema, mdata, source.record_stream_alias,
                                            lambda row: utils.strptime_to_utc(row[bookmark_key]))
        return advance_journal_bookmark(STATE, stream_id, spec.bookmark_keys, max_modified, ceiling)
    return emit


def get_associated_type_ids(stream_id, names, by_name):
    object_type_ids = [by_name.get(name) for name in names]
    if None in object_type_ids:
        LOGGER.info("Webhooks Journal: %s emits associations of a type without a known object "
                    "type id, so it subscribes to association changes of every type", stream_id)
        return None
    return tuple(sorted(set(object_type_ids)))


def companies_associated_types(ctx, _stream_id, _catalog, _mdata):
    # Companies carry no associations, but contacts_by_company is emitted with them.
    return ("0-1",) if tap.CONTACTS_BY_COMPANY in ctx.selected_stream_ids else ()


def deals_associated_types(_ctx, stream_id, _catalog, mdata):
    params, _ = tap.get_deals_params(mdata)
    if not is_field_emitted(mdata, 'associations') or not params['includeAssociations']:
        return ()
    keys = tap.load_schema_file(stream_id)['properties'].get('associations', {}).get('properties') or {}
    if not keys:
        # A deal read by id returns every list, and the Transformer keeps them all.
        return None
    return get_associated_type_ids(stream_id, list(keys), DEAL_ASSOCIATION_OBJECT_TYPE_IDS)


def v3_associated_types(requested_key, get_schema):
    def associated_types(_ctx, stream_id, catalog, mdata):
        schema = get_schema(stream_id, catalog)
        if not is_field_emitted(mdata, 'associations') or 'associations' not in schema.get('properties', {}):
            return ()
        names = get_emitted_association_types(split_names(tap.V3_REQUESTED_ASSOCIATIONS[requested_key]), schema)
        return get_associated_type_ids(stream_id, names, ASSOCIATION_OBJECT_TYPE_IDS)
    return associated_types


def schema_file(stream_id, _catalog):
    return tap.load_schema_file(stream_id)


def catalog_schema(_stream_id, catalog):
    return catalog.get('schema') or {}


JOURNAL_SPECS = {
    "contacts": JournalSpec("0-1", tap.V3_BOOKMARK_KEYS, v3_emitter(contacts_source),
                            v3_associated_types("contacts", schema_file)),
    "companies": JournalSpec("0-2", tap.V1_BOOKMARK_KEYS, emit_companies, companies_associated_types,
                             child_offset_stream_ids=(tap.CONTACTS_BY_COMPANY,)),
    "deals": JournalSpec("0-3", tap.V1_BOOKMARK_KEYS, emit_deals, deals_associated_types),
    "tickets": JournalSpec("0-5", tap.V3_BOOKMARK_KEYS, v3_emitter(tickets_source),
                           v3_associated_types("tickets", schema_file), reads_deleted=True),
}
CUSTOM_OBJECT_SPEC = JournalSpec(None, tap.V3_BOOKMARK_KEYS, v3_emitter(custom_object_source),
                                 v3_associated_types("custom_objects", catalog_schema))


def get_spec(stream_id):
    return JOURNAL_SPECS.get(stream_id, CUSTOM_OBJECT_SPEC)


def hydrate_and_emit(STATE, ctx, stream_id, changes, ceiling, run):
    """
    Read the changed records through the stream's own endpoints and emit them
    whole. Deleted records are only emitted for streams whose polling lists them.
    """
    spec = get_spec(stream_id)
    if not changes.changed_ids and not (spec.reads_deleted and changes.deleted_ids):
        return STATE
    catalog = ctx.get_catalog_from_id(stream_id)
    mdata = metadata.to_map(catalog.get('metadata'))
    STATE = singer.set_currently_syncing(STATE, stream_id)
    return spec.emit(STATE, ctx, stream_id, catalog, mdata, changes, ceiling, run)


def restart_interrupted_poll(STATE, stream_id):
    """
    Make the poll cover every change up to the journal offset pinned before it.
    A poll that stopped part way leaves a page offset, which would make this one
    skip the records listed before it, and companies also leave the time it
    started, which this one would take as its own. Clear both, first moving the
    bookmark back to that time if it is later.
    """
    spec = get_spec(stream_id)
    for offset_stream_id in (stream_id,) + spec.child_offset_stream_ids:
        if singer.get_offset(STATE, offset_stream_id):
            STATE = singer.clear_offset(STATE, offset_stream_id)
    started = tap.get_current_sync_start(STATE, stream_id)
    if started is not None:
        bookmark_key = spec.bookmark_keys[0]
        older_bookmark_key = spec.bookmark_keys[1] if len(spec.bookmark_keys) > 1 else None
        bookmark = utils.strptime_to_utc(tap.get_start(STATE, stream_id, bookmark_key, older_bookmark_key))
        STATE = singer.write_bookmark(STATE, stream_id, bookmark_key, utils.strftime(min(bookmark, started)))
        STATE = tap.write_current_sync_start(STATE, stream_id, None)
    return STATE


def make_journal_stream(stream, ctx, custom_objects, run):
    stream_id = stream.tap_stream_id
    spec = get_spec(stream_id)

    def poll(STATE):
        STATE = restart_interrupted_poll(STATE, stream_id)
        try:
            return tap.run_stream_sync(STATE, ctx, stream, custom_objects)
        except tap.SourceUnavailableException as ex:
            raise webhooks_journal.StreamUnavailableException(tap.sanitize_error_message(ex)) from ex

    def emit(STATE, changes, ceiling):
        try:
            return hydrate_and_emit(STATE, ctx, stream_id, changes, ceiling, run)
        except tap.SourceUnavailableException as ex:
            raise webhooks_journal.StreamUnavailableException(tap.sanitize_error_message(ex)) from ex

    return webhooks_journal.JournalStream(stream_id, spec.object_type_id or custom_objects[stream_id], poll, emit,
                                          spec.bookmark_keys, get_journal_associated_object_type_ids(stream_id, ctx))


def get_journal_associated_object_type_ids(stream_id, ctx):
    """
    The object types whose association changes alter the records the stream emits:
    () when it emits no associations, or None when a type it emits has no known id.
    """
    catalog = ctx.get_catalog_from_id(stream_id)
    mdata = metadata.to_map(catalog.get('metadata'))
    return get_spec(stream_id).associated_types(ctx, stream_id, catalog, mdata)


def get_journal_stream_ids_by_type(custom_objects):
    """Every stream that can be read from the journal, by object type id."""
    stream_ids = {spec.object_type_id: stream_id for stream_id, spec in JOURNAL_SPECS.items()}
    stream_ids.update({object_type_id: stream_id for stream_id, object_type_id in custom_objects.items()
                       if object_type_id})
    return stream_ids


def get_journal_stream_ids(selected_streams, custom_objects):
    """The selected streams opted in to journal mode that can be read from the journal."""
    requested = webhooks_journal.parse_stream_list(tap.CONFIG.get('webhooks_journal_streams'))
    supported = [stream_id for stream_id in requested
                 if stream_id in JOURNAL_SPECS or (stream_id in custom_objects and custom_objects[stream_id])]
    unsupported = [stream_id for stream_id in requested if stream_id not in supported]
    if unsupported:
        LOGGER.warning("Webhooks Journal: %s can't be read from the journal and will be polled",
                       ", ".join(unsupported))
    return [stream.tap_stream_id for stream in selected_streams if stream.tap_stream_id in supported]


def get_journal_client():
    """A client for the journal, or (None, why it can't be used this run)."""
    if tap.CONFIG.get('api_key') or tap.CONFIG.get('hapikey'):
        return None, "it needs OAuth credentials, not an API key"
    if not (tap.CONFIG.get('client_id') and tap.CONFIG.get('client_secret')):
        return None, "client_id and client_secret are required"
    # Only the token can say which portal the sync reads, so the journal is read for that one.
    portal_id = tap.get_token_portal_id()
    if portal_id is None:
        return None, "the OAuth token response did not include the portal id"
    client = webhooks_journal.WebhooksJournalClient(
        tap.CONFIG['client_id'], tap.CONFIG['client_secret'], portal_id, tap.get_request_timeout(),
        other_secrets=lambda: [tap.CONFIG.get('access_token'), tap.CONFIG.get('refresh_token')])
    try:
        client.check_available()
    except webhooks_journal.JournalUnavailableException as ex:
        return None, client.redact(ex)
    return client, None


def get_journal_streams(STATE, selected_streams, ctx, custom_objects):
    """
    The selected streams opted in to journal mode, and a client for the journal
    when it is usable this run and there are journal streams, or subscriptions
    in the state that may need deleting. Otherwise the client is None.
    custom_objects is generate_custom_streams' {stream id: object type id}.
    """
    stream_ids = get_journal_stream_ids(selected_streams, custom_objects)
    if not stream_ids and not webhooks_journal.has_subscriptions(STATE):
        return [], None

    client, reason = get_journal_client()
    if reason:
        if stream_ids:
            LOGGER.warning("Webhooks Journal: unavailable for this run, so %s will be polled: %s",
                           ", ".join(stream_ids), reason)
        else:
            LOGGER.warning("Webhooks Journal: subscriptions this sync no longer uses can't be deleted "
                           "this run: %s", reason)
        return [], None

    run = JournalRun()
    return [make_journal_stream(stream, ctx, custom_objects, run)
            for stream in selected_streams if stream.tap_stream_id in stream_ids], client
