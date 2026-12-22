# pylint: disable=line-too-long
import singer
from singer import Transformer
from singer import UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING
from singer import utils

from tap_hubspot.client import LOGGER, get_url
from tap_hubspot.schema import V3_PREFIXES
from tap_hubspot.streams.crm_history import CrmHistoryStream, to_legacy_record
from tap_hubspot.streams.abstracts import lift_properties_and_versions

# Objects API association names, and the legacy `associations` field each one fills
ASSOCIATION_FIELDS = {'contacts': 'associatedVids', 'companies': 'associatedCompanyIds', 'deals': 'associatedDealIds'}

# Kept for backward compatibility: the legacy v1 flow used these to merge a v3 batch read into the v1 page.
# The batch read of the objects API now returns every property, so `Deals.sync` no longer needs them.
def has_selected_custom_field(mdata):
    top_level_custom_props = [x for x in mdata if len(x) == 2 and 'property_' in x[1]]
    for prop in top_level_custom_props:
        # Return 'True' if the custom field is automatic.
        if (mdata.get(prop, {}).get('selected') is True) or (mdata.get(prop, {}).get('inclusion') == "automatic"):
            return True
    return False

def merge_responses(v1_data, v3_data):
    for v1_record in v1_data:
        v1_id = v1_record.get('dealId')
        for v3_record in v3_data:
            v3_id = v3_record.get('id')
            if str(v1_id) == v3_id:
                v1_record['properties'] = {**v1_record['properties'],
                                           **v3_record['properties']}

def process_v3_deals_records(v3_data):
    """
    This function:
    1. filters out fields that don't contain 'hs_v2_date_entered_*' and
       'hs_v2_date_exited_*'
    2. changes a key value pair in `properties` to a key paired to an
       object with a key 'value' and the original value
    """
    transformed_v3_data = []
    for record in v3_data:
        new_properties = {field_name : {'value': field_value}
                          for field_name, field_value in record['properties'].items()
                          if any(prefix in field_name for prefix in V3_PREFIXES)}
        transformed_v3_data.append({**record, 'properties' : new_properties})
    return transformed_v3_data

def is_stage_timestamp(name):
    """The calculated `hs_v2_*` properties, which the tap has always emitted as a bare `value`."""
    return any(prefix in name for prefix in V3_PREFIXES)

def legacy_associations(row):
    """The legacy `associations` object of a listed deal, filled from the objects API `associations`."""
    associations = row.get('associations') or {}
    return {field: [int(item['id']) for item in (associations.get(name) or {}).get('results') or []]
            for name, field in ASSOCIATION_FIELDS.items()}


class Deals(CrmHistoryStream):
    tap_stream_id = "deals"
    key_properties = ["dealId"]
    replication_method = "INCREMENTAL"
    replication_keys = ["property_hs_lastmodifieddate"]
    batch_endpoint = "deals_v3_batch_read"

    def sync(self, state, parent_obj=None):
        mdata = self.metadata
        bookmark_key = 'property_hs_lastmodifieddate'
        # The Bookmark field('hs_lastmodifieddate') available in the record is different from
        # the tap's bookmark key(property_hs_lastmodifieddate).
        # `hs_lastmodifieddate` is available in the properties field at the nested level.
        # As `hs_lastmodifieddate` is not available at the 1st level it can not be marked as automatic inclusion.
        # tap includes all nested fields of the properties field as custom fields in the schema by appending the
        # prefix `property_` along with each field.
        # That's why bookmark_key is `property_hs_lastmodifieddate` so that we can mark it as automatic inclusion.

        last_modified_date = 'hs_lastmodifieddate'

        # Tap was used to write bookmark using replication key `hs_lastmodifieddate`.
        # Now, as the replication key gets changed to "property_hs_lastmodifieddate", `get_start` function would return
        # bookmark value of older bookmark key(`hs_lastmodifieddate`) if it is available.
        # So, here `older_bookmark_key` is the previous bookmark key that may be available in the state of
        # the existing connection.

        start = utils.strptime_with_tz(self.get_start(state, bookmark_key, older_bookmark_key=last_modified_date))
        max_bk_value = start
        LOGGER.info("sync_deals from %s", start)
        # Listing only reads what is needed to find the deals that changed; they are then read in full
        # with their property history. The associations are only available when listing.
        params = {'limit': 100, 'properties': "createdate,hs_lastmodifieddate"}

        schema = self.load_schema()
        self.write_schema(schema)

        # Check if we should include associations
        for key in mdata.keys():
            if 'associations' in key:
                assoc_mdata = mdata.get(key)
                if (assoc_mdata.get('selected') and assoc_mdata.get('selected') is True):
                    params['associations'] = ",".join(ASSOCIATION_FIELDS)

        property_names = self.property_names()
        url = get_url('deals_all')

        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            # To handle records updated between start of the table sync and the end,
            # store the current sync start in the state and not move the bookmark past this value.
            sync_start_time = utils.now()
            for page in self.iter_pages(state, url, params):
                modified_ids, max_bk_value = self.changed_ids(page, start, max_bk_value)
                associations = {int(row['id']): legacy_associations(row) for row in page
                                if 'associations' in params and int(row['id']) in modified_ids}

                for deal in self.read_objects(modified_ids, property_names):
                    row = to_legacy_record(deal, 'dealId', latest_only=True, value_only=is_stage_timestamp)
                    if row['dealId'] in associations:
                        row['associations'] = associations[row['dealId']]
                    record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                    singer.write_record("deals", record, self.stream_alias, time_extracted=utils.now())

        # Don't bookmark past the start of this sync to account for updated records during the sync.
        new_bookmark = min(max_bk_value, sync_start_time)
        state = singer.write_bookmark(state, 'deals', bookmark_key, utils.strftime(new_bookmark))
        singer.write_state(state)
        return state
