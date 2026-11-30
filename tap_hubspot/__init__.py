#!/usr/bin/env python3
import collections
import datetime
import pytz
import itertools
import os
import re
import urllib.parse
import sys
import json
# pylint: disable=import-error,too-many-statements
import attr
import backoff
import requests
import singer
import singer.messages
from singer import metrics
from singer import metadata
from singer import utils
from singer import (transform,
                    UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING,
                    Transformer, _transform_datetime)
from tap_hubspot import webhooks_journal

LOGGER = singer.get_logger()
SESSION = requests.Session()

REQUEST_TIMEOUT = 300
class InvalidAuthException(Exception):
    pass

class SourceUnavailableException(Exception):
    pass

class BatchReadError(Exception):
    """A batch read reported an error other than not finding an id."""

class DependencyException(Exception):
    pass

class UriTooLongException(Exception):
    pass

class HubspotForbiddenError(Exception):
    pass

class DataFields:
    offset = 'offset'

class StateFields:
    offset = 'offset'
    this_stream = 'this_stream'

BASE_URL = "https://api.hubapi.com"

CONTACTS_BY_COMPANY = "contacts_by_company"

JOURNAL_OBJECT_TYPE_IDS = {"contacts": "0-1", "companies": "0-2", "deals": "0-3", "tickets": "0-5"}
# Filled from the schemas response when the custom object streams are set up for a sync.
CUSTOM_OBJECT_TYPE_IDS = {}
HYDRATION_BATCH_SIZE = 100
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
# {(from_type, to_type): {type id: list endpoint type name}}, read once per sync.
ASSOCIATION_TYPE_NAMES = {}
# The keys each journal stream's polling sync reads its bookmark from, in the order it tries them.
V1_BOOKMARK_KEYS = ('property_hs_lastmodifieddate', 'hs_lastmodifieddate')
V3_BOOKMARK_KEYS = ('updatedAt',)
JOURNAL_BOOKMARK_KEYS = {"companies": V1_BOOKMARK_KEYS, "deals": V1_BOOKMARK_KEYS}
# The association types each v3 stream's list request asks for.
V3_REQUESTED_ASSOCIATIONS = {
    "contacts": "tickets,companies,deals",
    "tickets": "contact,company,deals",
    "custom_objects": "emails,meetings,notes,tasks,calls,conversations,contacts,companies,deals,tickets",
}
# The object type of each association type the v3 streams request, and of each
# association list in a v1 deal.
ASSOCIATION_OBJECT_TYPE_IDS = {"contact": "0-1", "contacts": "0-1", "company": "0-2", "companies": "0-2",
                               "deals": "0-3", "tickets": "0-5", "tasks": "0-27", "notes": "0-46",
                               "meetings": "0-47", "calls": "0-48", "emails": "0-49"}
DEAL_ASSOCIATION_OBJECT_TYPE_IDS = {"associatedVids": "0-1", "associatedCompanyIds": "0-2",
                                    "associatedDealIds": "0-3"}

DEFAULT_CHUNK_SIZE = 1000 * 60 * 60 * 24

V3_PREFIXES = {'hs_v2_date_entered', 'hs_v2_date_exited', 'hs_v2_latest_time_in'}

CONFIG = {
    "access_token": None,
    "token_expires": None,
    "email_chunk_size": DEFAULT_CHUNK_SIZE,
    "subscription_chunk_size": DEFAULT_CHUNK_SIZE,

    # in config.json
    "api_key": None,
    "redirect_uri": None,
    "client_id": None,
    "client_secret": None,
    "refresh_token": None,
    "start_date": None,
    "hapikey": None,
    "include_inactives": None,
    "select_fields_by_default": None,
    "webhooks_journal_streams": None,
}

# The portal the OAuth token belongs to, from the token response. Kept out of
# CONFIG so that no config value can stand in for it.
TOKEN_PORTAL_ID = None

# Maps each parent stream to the endpoint key and minimal params for access probing.
# Child streams are excluded since their access is governed by the parent.
STREAM_ACCESS_ENDPOINTS = {
    "subscription_changes": {"endpoint": "subscription_changes", "params": {"startTimestamp": 0, "endTimestamp": 1, "limit": 1}},
    "email_events":         {"endpoint": "email_events", "params": {"startTimestamp": 0, "endTimestamp": 1, "limit": 1}},
    "contacts":             {"endpoint": "contacts", "params": {"limit": 1}},
    "deals":                {"endpoint": "deals_all", "params": {"limit": 1}},
    "companies":            {"endpoint": "companies_all", "params": {"limit": 1}},
    "tickets":              {"endpoint": "tickets", "params": {"limit": 1}},
    "owners":               {"endpoint": "owners", "params": {"limit": 1}},
    "forms":                {"endpoint": "forms"},
    "workflows":            {"endpoint": "workflows"},
    "contact_lists":        {"endpoint": "contact_lists", "method": "POST", "body": {"count": 1}},
    "engagements":          {"endpoint": "engagements_modified_after", "params": {"limit": 1}},
    "campaigns":            {"endpoint": "campaigns_all", "params": {"limit": 1}},
    "deal_pipelines":       {"endpoint": "deal_pipelines"},
}

ENDPOINTS = {
    "contacts_properties":  "/crm/v3/properties/contacts",
    "contacts":         "/crm/v3/objects/contacts",

    "companies_properties": "/companies/v2/properties",
    "companies_all":        "/companies/v2/companies/paged",
    "companies_recent":     "/companies/v2/companies/recent/modified",
    "companies_detail":     "/companies/v2/companies/{company_id}",
    "contacts_by_company_v3": "/crm/v3/associations/company/contact/batch/read",
    "associations_batch_read": "/crm/v4/associations/{from_type}/{to_type}/batch/read",
    "association_types":    "/crm/v3/associations/{from_type}/{to_type}/types",

    "deals_properties":     "/properties/v1/deals/properties",
    "deals_all":            "/deals/v1/deal/paged",
    "deals_recent":         "/deals/v1/deal/recent/modified",
    "deals_detail":         "/deals/v1/deal/{deal_id}",

    "deals_v3_batch_read":  "/crm/v3/objects/deals/batch/read",
    "deals_v3_properties":  "/crm/v3/properties/deals",

    "deal_pipelines":       "/deals/v1/pipelines",

    "campaigns_all":        "/email/public/v1/campaigns/by-id",
    "campaigns_detail":     "/email/public/v1/campaigns/{campaign_id}",

    "engagements_modified_after": "/engagements/v1/engagements/modified/after",

    "subscription_changes": "/email/public/v1/subscriptions/timeline",
    "email_events":         "/email/public/v1/events",
    "contact_lists":        "/crm/v3/lists/search",
    "forms":                "/forms/v2/forms",
    "workflows":            "/automation/v3/workflows",
    "owners":               "/crm/v3/owners/",

    "tickets_properties":   "/crm/v3/properties/tickets",
    "tickets":              "/crm/v4/objects/tickets",

    "form_submissions":   "/form-integrations/v1/submissions/forms/{form_id}",
    "list_memberships":   "/crm/v3/lists/{list_id}/memberships",

    "custom_objects_schema":        "/crm/v3/schemas",
    "custom_objects": "/crm/v3/objects/p_{object_name}"
}

def get_start(state, tap_stream_id, bookmark_key, older_bookmark_key=None):
    """
    If the current bookmark_key is available in the state, then return the bookmark_key value.
    If it is not available then check and return the older_bookmark_key in the state for the existing connection.
    If none of the keys are available in the state for a particular stream, then return start_date.

    We have made this change because of an update in the replication key of the deals stream.
    So, if any existing connections have only older_bookmark_key in the state then tap should utilize that bookmark value.
    Then next time, the tap should use the current bookmark value.
    """
    current_bookmark = singer.get_bookmark(state, tap_stream_id, bookmark_key)
    if current_bookmark is None:
        if older_bookmark_key:
            previous_bookmark = singer.get_bookmark(state, tap_stream_id, older_bookmark_key)
            if previous_bookmark:
                return previous_bookmark

        return CONFIG['start_date']
    return current_bookmark

def get_current_sync_start(state, tap_stream_id):
    current_sync_start_value = singer.get_bookmark(state, tap_stream_id, "current_sync_start")
    if current_sync_start_value is None:
        return current_sync_start_value
    return utils.strptime_to_utc(current_sync_start_value)

def write_current_sync_start(state, tap_stream_id, start):
    value = start
    if start is not None:
        value = utils.strftime(start)
    return singer.write_bookmark(state, tap_stream_id, "current_sync_start", value)

def get_engagements_cursor(state, start):
    # Continue from the opaque cursor written after a successful modified/after sync.
    cursor = singer.get_bookmark(state, 'engagements', 'cursor')
    if cursor:
        return cursor

    # Support older state that stored the modified/after cursor as the after bookmark.
    previous_after = singer.get_bookmark(state, 'engagements', 'after')
    if previous_after:
        return previous_after

    # Migrate timestamp-based state by seeding modified/after with epoch millis.
    return int(utils.strptime_to_utc(start).timestamp() * 1000)

def clean_state(state):
    """ Clear deprecated keys out of state. """
    for stream, bookmark_map in state.get("bookmarks", {}).items():
        if "last_sync_duration" in bookmark_map:
            LOGGER.info("%s - Removing last_sync_duration from state.", stream)
            state["bookmarks"][stream].pop("last_sync_duration", None)

def get_selected_property_fields(catalog, mdata):

    fields = catalog.get("schema").get("properties").keys()
    property_field_names = []
    for field in fields:
        if "property_" in field:
            field_metadata = mdata.get(('properties', field))
            if utils.should_sync_field(field_metadata.get('inclusion'),
                                       field_metadata.get('selected')):
                property_field_names.append(field.split("property_", 1)[1])
    return ",".join(property_field_names)

def get_url(endpoint, **kwargs):
    if endpoint not in ENDPOINTS:
        raise ValueError("Invalid endpoint {}".format(endpoint))

    return BASE_URL + ENDPOINTS[endpoint].format(**kwargs)


def get_field_type_schema(field_type):
    if field_type == "bool":
        return {"type": ["null", "boolean"]}

    elif field_type == "datetime":
        return {"type": ["null", "string"],
                "format": "date-time"}

    elif field_type == "number":
        # A value like 'N/A' can be returned for this type,
        # so we have to let this be a string sometimes
        return {"type": ["null", "number", "string"]}

    else:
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
    else:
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


def get_custom_schema(entity_name):
    res = request(get_url(entity_name + "_properties")).json()
    return parse_custom_schema(entity_name, res if entity_name != "contacts" else res["results"])

def get_v3_schema(entity_name):
    url = get_url("deals_v3_properties")
    return parse_custom_schema(entity_name, request(url).json()['results'])

def get_abs_path(path):
    return os.path.join(os.path.dirname(os.path.realpath(__file__)), path)

def load_associated_company_schema():
    associated_company_schema = load_schema("companies")
    #pylint: disable=line-too-long
    associated_company_schema['properties']['company-id'] = associated_company_schema['properties'].pop('companyId')
    associated_company_schema['properties']['portal-id'] = associated_company_schema['properties'].pop('portalId')
    return associated_company_schema

def load_schema_file(entity_name):
    """The stream's schema file, without the properties load_schema reads from HubSpot."""
    return utils.load_json(get_abs_path('schemas/{}.json'.format(entity_name)))

def load_schema(entity_name):
    schema = load_schema_file(entity_name)
    if entity_name in ["contacts", "companies", "deals", "tickets"]:
        custom_schema = get_custom_schema(entity_name)

        schema['properties']['properties'] = {
            "type": ["null", "object"],
            "properties": custom_schema,
        }

        if entity_name in ["deals"]:
            v3_schema = get_v3_schema(entity_name)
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

#pylint: disable=invalid-name
def acquire_access_token_from_refresh_token():
    payload = {
        "grant_type": "refresh_token",
        "redirect_uri": CONFIG['redirect_uri'],
        "refresh_token": CONFIG['refresh_token'],
        "client_id": CONFIG['client_id'],
        "client_secret": CONFIG['client_secret'],
    }


    resp = requests.post(BASE_URL + "/oauth/2026-03/token", data=payload, timeout=get_request_timeout())
    if resp.status_code == 403:
        raise InvalidAuthException(resp.content)

    resp.raise_for_status()
    auth = resp.json()
    CONFIG['access_token'] = auth['access_token']
    CONFIG['refresh_token'] = auth['refresh_token']
    global TOKEN_PORTAL_ID # pylint: disable=global-statement
    TOKEN_PORTAL_ID = int(auth['hub_id']) if webhooks_journal.is_digits(auth.get('hub_id')) else None
    CONFIG['token_expires'] = (
        datetime.datetime.utcnow() +
        datetime.timedelta(seconds=auth['expires_in'] - 600))
    LOGGER.info("Token refreshed. Expires at %s", CONFIG['token_expires'])

def on_giveup(details):
    if len(details['args']) == 2:
        url, params = details['args']
    else:
        url = details['args']
        params = {}

    raise Exception("Giving up on request after {} tries with url {} and params {}" \
                    .format(details['tries'], url, params))

def sanitize_error_message(error_message):
    """Redact credentials from error messages before logging."""
    message = str(error_message)
    credentials = [CONFIG.get('access_token'), CONFIG.get('api_key'), CONFIG.get('hapikey')]
    for credential in credentials:
        if credential:
            message = message.replace(credential, 10 * '*')

    message = re.sub(r'Bearer\s+[A-Za-z0-9\-\._~\+/]+=*', 'Bearer **********', message, flags=re.IGNORECASE)
    return message

def format_forbidden_reason(error):
    """Extract a concise, sanitized 403 reason for discovery warnings."""
    if isinstance(error, requests.exceptions.HTTPError) and error.response is not None:
        status_code = error.response.status_code
        reason = error.response.reason or "Forbidden"
        response_text = (error.response.text or "").strip()
        if response_text:
            return sanitize_error_message(f"HTTP {status_code} {reason}: {response_text}")
        return f"HTTP {status_code} {reason}"

    raw_error = error.args[0] if getattr(error, 'args', None) else error
    if isinstance(raw_error, bytes):
        raw_error = raw_error.decode('utf-8', errors='replace')

    try:
        parsed_error = json.loads(raw_error)
        if isinstance(parsed_error, dict):
            reason = parsed_error.get('message') or parsed_error.get('error') or parsed_error.get('status')
            if reason:
                return sanitize_error_message(reason)
    except (TypeError, json.JSONDecodeError):
        pass

    return sanitize_error_message(raw_error or "HTTP 403 Forbidden")

def get_params_and_headers(params):
    """
    This function makes a params object and headers object based on the
    authentication values available. If there is an `hapikey` in the config, we
    need that in `params` and not in the `headers`. Otherwise, we need to get an
    `access_token` to put in the `headers` and not in the `params`
    """
    params = params or {}
    hapikey = CONFIG['hapikey']
    api_key = CONFIG['api_key']
    if api_key is not None:
        headers = {'Authorization': 'Bearer {}'.format(CONFIG['api_key'])}
    elif hapikey is None:
        if CONFIG['token_expires'] is None or CONFIG['token_expires'] < datetime.datetime.utcnow():
            acquire_access_token_from_refresh_token()
        headers = {'Authorization': 'Bearer {}'.format(CONFIG['access_token'])}
    else:
        params['hapikey'] = hapikey
        headers = {}

    if 'user_agent' in CONFIG:
        headers['User-Agent'] = CONFIG['user_agent']

    return params, headers


# backoff for Timeout error is already included in "requests.exceptions.RequestException"
# as it is a parent class of "Timeout" error
@backoff.on_exception(backoff.constant,
                      (requests.exceptions.RequestException,
                       requests.exceptions.HTTPError),
                      max_tries=5,
                      jitter=None,
                      on_giveup=on_giveup,
                      interval=10)
def request(url, params=None, missing_ok=False):

    params, headers = get_params_and_headers(params)

    req = requests.Request('GET', url, params=params, headers=headers).prepare()
    with metrics.http_request_timer(url) as timer:
        resp = SESSION.send(req, timeout=get_request_timeout())
        timer.tags[metrics.Tag.http_status_code] = resp.status_code
        if resp.status_code == 401:
            reason = sanitize_error_message(resp.text or resp.content)
            raise InvalidAuthException(
                f"HTTP 401 Unauthorized. Verify the configured credentials or OAuth token. {reason}"
            )
        if resp.status_code == 403:
            raise SourceUnavailableException(resp.content)
        elif resp.status_code == 414:
            raise UriTooLongException(resp.content)
        elif resp.status_code == 404 and missing_ok:
            return None
        resp.raise_for_status()

    return resp

def check_stream_access(stream_name, return_reason=False):
    """
    Probe the HubSpot API endpoint for the given stream with a minimal request
    to verify that the credentials have read access.

    Returns True if accessible, False if a 403 Forbidden error is raised.
    Child streams always return True (access is governed by their parent).
    If return_reason is True, returns a tuple: (is_accessible, forbidden_reason).
    """
    access_config = STREAM_ACCESS_ENDPOINTS.get(stream_name)
    if access_config is None:
        is_accessible, reason = True, None
        return (is_accessible, reason) if return_reason else is_accessible

    endpoint = access_config["endpoint"]
    url = get_url(endpoint)
    method = access_config.get("method", "GET")
    params = access_config.get("params")

    is_accessible, reason = True, None
    try:
        if method == "POST":
            body = access_config.get("body", {})
            post_search_endpoint(url, body, params=params, forbidden_as_unavailable=True)
        else:
            request(url, params=params)
    except SourceUnavailableException as exc:
        is_accessible, reason = False, format_forbidden_reason(exc)
    except requests.exceptions.HTTPError as exc:
        if exc.response is not None and exc.response.status_code == 403:
            is_accessible, reason = False, format_forbidden_reason(exc)
        else:
            raise

    return (is_accessible, reason) if return_reason else is_accessible

def _get_accessible_streams(streams):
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

        access_check = check_stream_access(stream.tap_stream_id, return_reason=True)
        if isinstance(access_check, tuple):
            has_access, forbidden_reason = access_check
        else:
            has_access = access_check
            forbidden_reason = None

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


# {"bookmarks" : {"contacts" : { "lastmodifieddate" : "2001-01-01"
#                                "offset" : {"vidOffset": 1234
#                                           "timeOffset": "3434434 }}
#                 "users" : { "timestamp" : "2001-01-01"}}
#  "currently_syncing" : "contacts"
# }
# }

def lift_properties_and_versions(record):
    for key, value in record.get('properties', {}).items():
        computed_key = "property_{}".format(key)
        record[computed_key] = value
        if isinstance(value, dict):
            versions = value.get('versions')
            if versions:
                if not record.get('properties_versions'):
                    record['properties_versions'] = []
                record['properties_versions'] += versions
    return record

# backoff for Timeout error is already included in "requests.exceptions.RequestException"
# as it is a parent class of "Timeout" error
@backoff.on_exception(backoff.constant,
                      (requests.exceptions.RequestException,
                       requests.exceptions.HTTPError),
                      max_tries=5,
                      jitter=None,
                      on_giveup=on_giveup,
                      interval=10)
def post_search_endpoint(url, data, params=None, forbidden_as_unavailable=False):

    params, headers = get_params_and_headers(params)
    headers['content-type'] = "application/json"

    with metrics.http_request_timer(url) as _:
        resp = requests.post(
            url=url,
            json=data,
            params=params,
            timeout=get_request_timeout(),
            headers=headers
        )

        if resp.status_code == 401:
            reason = sanitize_error_message(resp.text or resp.content)
            raise InvalidAuthException(
                f"HTTP 401 Unauthorized. Verify the configured credentials or OAuth token. {reason}"
            )
        # Only the discovery probe and journal hydration opt in: do_sync logs
        # SourceUnavailableException and exits 0, which would hide a forbidden POST
        # during sync.
        if resp.status_code == 403 and forbidden_as_unavailable:
            raise SourceUnavailableException(resp.content)

        resp.raise_for_status()

    return resp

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

def get_v3_deals(v3_fields, v1_data):
    v1_ids = [{'id': str(record['dealId'])} for record in v1_data]

    v3_body = {'inputs': v1_ids,
               'properties': v3_fields}
    v3_url = get_url('deals_v3_batch_read')
    v3_resp = post_search_endpoint(v3_url, v3_body)
    return v3_resp.json()['results']

#pylint: disable=line-too-long
def gen_request(STATE, tap_stream_id, url, params, path, more_key, offset_keys, offset_targets, v3_fields=None):
    if len(offset_keys) != len(offset_targets):
        raise ValueError("Number of offset_keys must match number of offset_targets")

    if singer.get_offset(STATE, tap_stream_id):
        params.update(singer.get_offset(STATE, tap_stream_id))

    with metrics.record_counter(tap_stream_id) as counter:
        while True:
            data = request(url, params).json()

            if data.get(path) is None:
                raise RuntimeError("Unexpected API response: {} not in {}".format(path, data.keys()))

            if v3_fields:
                v3_data = get_v3_deals(v3_fields, data[path])

                # The shape of v3_data is different than the V1 response,
                # so we transform v3 to look like v1
                transformed_v3_data = process_v3_deals_records(v3_data)
                merge_responses(data[path], transformed_v3_data)

            for row in data[path]:
                counter.increment()
                yield row

            if not data.get(more_key, False):
                break

            STATE = singer.clear_offset(STATE, tap_stream_id)
            for key, target in zip(offset_keys, offset_targets):
                if key in data:
                    params[target] = data[key]
                    STATE = singer.set_offset(STATE, tap_stream_id, target, data[key])

            singer.write_state(STATE)

    STATE = singer.clear_offset(STATE, tap_stream_id)
    singer.write_state(STATE)


default_contact_params = {
    'showListMemberships': True,
    'includeVersion': True,
    'count': 100,
}

def get_contacts_params(catalog, mdata):
    return {
        'limit': 100,
        'properties': get_selected_property_fields(catalog, mdata),
        'associations': V3_REQUESTED_ASSOCIATIONS['contacts']
    }

def sync_contacts(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    stream_id = "contacts"
    params = get_contacts_params(catalog, mdata)

    return sync_v3_stream(STATE, ctx, stream_id, params)

class ValidationPredFailed(Exception):
    pass

# companies_recent only supports 10,000 results. If there are more than this,
# we'll need to use the companies_all endpoint
def use_recent_companies_endpoint(response):
    return response["total"] < 10000

default_contacts_by_company_params = {'count' : 100}

# NB> to do: support stream aliasing and field selection
def _sync_contacts_by_company_batch_read(STATE, ctx, company_ids):
    # Return state as it is if company ids list is empty
    if len(company_ids) == 0:
        return STATE

    schema = load_schema(CONTACTS_BY_COMPANY)
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    url = get_url("contacts_by_company_v3")

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        with metrics.record_counter(CONTACTS_BY_COMPANY) as counter:
            body = {'inputs': [{'id': company_id} for company_id in company_ids]}
            contacts_to_company_rows = post_search_endpoint(url, body).json()
            for row in contacts_to_company_rows['results']:
                for contact in row['to']:
                    counter.increment()
                    record = {'company-id' : row['from']['id'],
                              'contact-id' : contact['id']}
                    record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
                    singer.write_record("contacts_by_company", record, time_extracted=utils.now())
    STATE = singer.set_offset(STATE, "contacts_by_company", 'offset', company_ids[-1])
    singer.write_state(STATE)
    return STATE

default_company_params = {
    'limit': 250, 'properties': ["createdate", "hs_lastmodifieddate"]
}

def get_v1_modified_time(row_properties, last_modified_key):
    """Modified time of a v1 (deals/companies) record; HubSpot returns timestamps in millis."""
    for key in (last_modified_key, 'createdate'):
        if key in row_properties:
            timestamp_millis = row_properties[key]['timestamp'] / 1000.0
            return datetime.datetime.fromtimestamp(timestamp_millis, datetime.timezone.utc)
    return None

def sync_companies(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    bumble_bee = Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING)
    bookmark_key = 'property_hs_lastmodifieddate'
    bookmark_field_in_record = 'hs_lastmodifieddate'

    start = utils.strptime_to_utc(get_start(STATE, "companies", bookmark_key, older_bookmark_key=bookmark_field_in_record))
    LOGGER.info("sync_companies from %s", start)
    schema = load_schema('companies')
    singer.write_schema("companies", schema, ["companyId"], [bookmark_key], catalog.get('stream_alias'))

    # Because this stream doesn't query by `lastUpdated`, it cycles
    # through the data set every time. The issue with this is that there
    # is a race condition by which records may be updated between the
    # start of this table's sync and the end, causing some updates to not
    # be captured, in order to combat this, we must store the current
    # sync's start in the state and not move the bookmark past this value.
    current_sync_start = get_current_sync_start(STATE, "companies") or utils.now()
    STATE = write_current_sync_start(STATE, "companies", current_sync_start)
    singer.write_state(STATE)

    url = get_url("companies_all")
    max_bk_value = start
    if CONTACTS_BY_COMPANY in ctx.selected_stream_ids:
        contacts_by_company_schema = load_schema(CONTACTS_BY_COMPANY)
        singer.write_schema('contacts_by_company', contacts_by_company_schema, ["company-id", "contact-id"])

        # This code handles the interrutped sync. When sync is interrupted,
        # last batch of `contacts_by_company` extraction may get interrupted.
        # So before ressuming, we should check between `companies` and `contacts_by_company`
        # whose offset is lagging behind and set that as an offset value for `companies`.
        # Note, few of the records may get duplicated.
        if singer.get_offset(STATE, 'contacts_by_company', {}).get('offset'):
            companies_offset = singer.get_offset(STATE, 'companies', {}).get('offset')
            contacts_by_company_offset = singer.get_offset(STATE, 'contacts_by_company').get('offset')
            if companies_offset:
                offset = min(companies_offset, contacts_by_company_offset)
            else:
                offset = contacts_by_company_offset

            STATE = singer.set_offset(STATE, 'companies', 'offset', offset)
            singer.write_state(STATE)

    # This list collects the recently modified company ids to extract `contacts_by_company` records in batch
    company_ids = []
    with bumble_bee:
        # gen_request writes each page's offset into the params, so copy them for this sync.
        for row in gen_request(STATE, 'companies', url, dict(default_company_params), 'companies', 'has-more', ['offset'], ['offset']):
            modified_time = get_v1_modified_time(row['properties'], bookmark_field_in_record)

            if modified_time and modified_time >= max_bk_value:
                max_bk_value = modified_time

            if not modified_time or modified_time >= start:
                record = request(get_url("companies_detail", company_id=row['companyId'])).json()
                record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
                singer.write_record("companies", record, catalog.get('stream_alias'), time_extracted=utils.now())

            if CONTACTS_BY_COMPANY in ctx.selected_stream_ids:
                # Collect the recently modified company id
                if not modified_time or modified_time >= start:
                    company_ids.append(row['companyId'])

                # Once batch size reaches set limit, extract the `contacts_by_company` for company ids collected
                if len(company_ids) >= default_company_params['limit']:
                    STATE = _sync_contacts_by_company_batch_read(STATE, ctx, company_ids)
                    company_ids = []    # reset the list

    # Extract the records for last remaining company ids
    if CONTACTS_BY_COMPANY in ctx.selected_stream_ids:
        STATE = _sync_contacts_by_company_batch_read(STATE, ctx, company_ids)
        STATE = singer.clear_offset(STATE, "contacts_by_company")

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(max_bk_value, current_sync_start)
    STATE = singer.write_bookmark(STATE, 'companies', bookmark_key, utils.strftime(new_bookmark))
    STATE = write_current_sync_start(STATE, 'companies', None)
    singer.write_state(STATE)
    return STATE

def has_selected_custom_field(mdata):
    top_level_custom_props = [x for x in mdata if len(x) == 2 and 'property_' in x[1]]
    for prop in top_level_custom_props:
        # Return 'True' if the custom field is automatic.
        if (mdata.get(prop, {}).get('selected') is True) or (mdata.get(prop, {}).get('inclusion') == "automatic"):
            return True
    return False

def sync_deals(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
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

    start = utils.strptime_with_tz(get_start(STATE, "deals", bookmark_key, older_bookmark_key=last_modified_date))
    max_bk_value = start
    LOGGER.info("sync_deals from %s", start)

    schema = load_schema("deals")
    singer.write_schema("deals", schema, ["dealId"], [bookmark_key], catalog.get('stream_alias'))

    params, v3_fields = get_deals_params(mdata)
    url = get_url('deals_all')

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        for row in gen_request(STATE, 'deals', url, params, 'deals', "hasMore", ["offset"], ["offset"], v3_fields=v3_fields):
            modified_time = get_v1_modified_time(row['properties'], last_modified_date)
            if modified_time and modified_time >= max_bk_value:
                max_bk_value = modified_time

            if not modified_time or modified_time >= start:
                record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                singer.write_record("deals", record, catalog.get('stream_alias'), time_extracted=utils.now())

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(max_bk_value, sync_start_time)
    STATE = singer.write_bookmark(STATE, 'deals', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)
    return STATE

def get_deals_params(mdata):
    params = {'limit': 100,
              'includeAssociations': False,
              'properties' : []}

    # Check if we should  include associations
    for key in mdata.keys():
        if 'associations' in key:
            assoc_mdata = mdata.get(key)
            if (assoc_mdata.get('selected') and assoc_mdata.get('selected') is True):
                params['includeAssociations'] = True

    v3_fields = None
    has_selected_properties = mdata.get(('properties', 'properties'), {}).get('selected')
    if has_selected_properties or has_selected_custom_field(mdata):
        # On 2/12/20, hubspot added a lot of additional properties for
        # deals, and appending all of them to requests ended up leading to
        # 414 (url-too-long) errors. Hubspot recommended we use the
        # `includeAllProperties` and `allpropertiesFetchMode` params
        # instead.
        params['includeAllProperties'] = True
        params['allPropertiesFetchMode'] = 'latest_version'

        # Grab selected `hs_v2_date_entered/exited` fields to call the v3 endpoint with
        v3_fields = [breadcrumb[1].replace('property_', '')
                     for breadcrumb, mdata_map in mdata.items()
                     if breadcrumb
                     and (mdata_map.get('selected') is True or has_selected_properties)
                     and any(prefix in breadcrumb[1] for prefix in V3_PREFIXES)]
    return params, v3_fields


def get_v3_records(url, params, path, more_key):
    """
    Cursor-based API Pagination for v3 API endpoints.
    Used for multiple streams, such as tickets and contacts.
    """
    while True:
        data = request(url, params).json()

        if data.get(path) is None:
            raise RuntimeError(
                "Unexpected API response: {} not in {}".format(path, data.keys()))

        for row in data[path]:
            yield row

        if not data.get(more_key) or not data[more_key].get('next'):
            break
        params['after'] = data.get(more_key).get('next').get('after')

def sync_v3_stream(STATE, ctx, stream_id, params, primary_key="id", bookmark_key="updatedAt"):
    """
    Function to sync streams that are using v3 endpoints

    `params` may be a single dict of query params, or a list of dicts. A list is
    used to issue multiple requests against the same endpoint (e.g. one with
    archived=False and one with archived=True) and merge the results into a
    single sync/bookmark pass, since HubSpot's v3 CRM APIs only return
    active (non-archived) records by default.
    """
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))

    bookmark_value = utils.strptime_with_tz(
        get_start(STATE, stream_id, bookmark_key))
    max_bk_value = bookmark_value
    LOGGER.info(f"Sync {stream_id} from %s", bookmark_value)

    schema = load_schema(stream_id)
    singer.write_schema(stream_id, schema, [primary_key],
                        [bookmark_key], catalog.get('stream_alias'))

    url = get_url(stream_id)
    param_variants = params if isinstance(params, list) else [params]

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        with metrics.record_counter(stream_id) as counter:
            raw_count = 0
            for variant_params in param_variants:
                for row in get_v3_records(url, variant_params, 'results', "paging"):
                    raw_count += 1
                    modified_time = utils.strptime_to_utc(row[bookmark_key])

                    if modified_time and modified_time >= bookmark_value:
                        record = transformer.transform(lift_properties_and_versions(row), schema, mdata)
                        singer.write_record(stream_id, record, catalog.get(
                            'stream_alias'), time_extracted=utils.now())
                        if modified_time >= max_bk_value:
                            max_bk_value = modified_time
                        counter.increment()
            LOGGER.info("Fetched %d raw %s records, emitted %d after incremental filter", raw_count, stream_id, counter.value)

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(max_bk_value, sync_start_time)
    STATE = singer.write_bookmark(STATE, stream_id, bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)
    return STATE

def get_tickets_params(catalog, mdata):
    return {'limit': 100,
            'associations': V3_REQUESTED_ASSOCIATIONS['tickets'],
            'properties': get_selected_property_fields(catalog, mdata),
            }

def sync_tickets(STATE, ctx):
    """
    Function to sync `tickets` stream records

    HubSpot's CRM v4 objects endpoint only returns active records unless
    archived=true is requested, so deleted tickets would otherwise be
    silently omitted instead of replicated with archived=true.
    """
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    stream_id = "tickets"
    base_params = get_tickets_params(catalog, mdata)
    params = [
        {**base_params, 'archived': False},
        {**base_params, 'archived': True},
    ]
    return sync_v3_stream(STATE, ctx, stream_id, params)

# NB> no suitable bookmark is available: https://developers.hubspot.com/docs/methods/email/get_campaigns_by_id
def sync_campaigns(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema("campaigns")
    singer.write_schema("campaigns", schema, ["id"], catalog.get('stream_alias'))
    LOGGER.info("sync_campaigns(NO bookmarks)")
    url = get_url("campaigns_all")
    params = {'limit': 500}

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        for row in gen_request(STATE, 'campaigns', url, params, "campaigns", "hasMore", ["offset"], ["offset"]):
            record = request(get_url("campaigns_detail", campaign_id=row['id'])).json()
            record = bumble_bee.transform(lift_properties_and_versions(record), schema, mdata)
            singer.write_record("campaigns", record, catalog.get('stream_alias'), time_extracted=utils.now())

    return STATE


def sync_entity_chunked(STATE, catalog, entity_name, key_properties, path):
    schema = load_schema(entity_name)
    bookmark_key = 'startTimestamp'

    singer.write_schema(entity_name, schema, key_properties, [bookmark_key], catalog.get('stream_alias'))

    start = get_start(STATE, entity_name, bookmark_key)
    LOGGER.info("sync_%s from %s", entity_name, start)

    now = datetime.datetime.utcnow().replace(tzinfo=pytz.UTC)
    now_ts = int(now.timestamp() * 1000)

    start_ts = int(utils.strptime_with_tz(start).timestamp() * 1000)
    url = get_url(entity_name)

    mdata = metadata.to_map(catalog.get('metadata'))

    if entity_name == 'email_events':
        window_size = int(CONFIG['email_chunk_size'])
    elif entity_name == 'subscription_changes':
        window_size = int(CONFIG['subscription_chunk_size'])

    with metrics.record_counter(entity_name) as counter:
        while start_ts < now_ts:
            end_ts = start_ts + window_size
            params = {
                'startTimestamp': start_ts,
                'endTimestamp': end_ts,
                'limit': 1000,
            }
            with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
                while True:
                    our_offset = singer.get_offset(STATE, entity_name)
                    if bool(our_offset) and our_offset.get('offset') is not None:
                        params[StateFields.offset] = our_offset.get('offset')

                    data = request(url, params).json()
                    time_extracted = utils.now()

                    if data.get(path) is None:
                        raise RuntimeError("Unexpected API response: {} not in {}".format(path, data.keys()))

                    for row in data[path]:
                        counter.increment()
                        record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                        singer.write_record(entity_name,
                                            record,
                                            catalog.get('stream_alias'),
                                            time_extracted=time_extracted)
                    if data.get('hasMore'):
                        STATE = singer.set_offset(STATE, entity_name, 'offset', data['offset'])
                        singer.write_state(STATE)
                    else:
                        STATE = singer.clear_offset(STATE, entity_name)
                        singer.write_state(STATE)
                        break
            STATE = singer.write_bookmark(STATE, entity_name, 'startTimestamp', utils.strftime(datetime.datetime.fromtimestamp((start_ts / 1000), datetime.timezone.utc)))  # pylint: disable=line-too-long
            singer.write_state(STATE)
            start_ts = end_ts

    STATE = singer.clear_offset(STATE, entity_name)
    singer.write_state(STATE)
    return STATE

def sync_subscription_changes(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    STATE = sync_entity_chunked(STATE, catalog, "subscription_changes", ["timestamp", "portalId", "recipient"],
                                "timeline")
    return STATE

def sync_email_events(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    STATE = sync_entity_chunked(STATE, catalog, "email_events", ["id"], "events")
    return STATE

def sync_list_memberships(list_id, STATE, schema, catalog, bookmark_key, start, max_bk_value):

    mdata = metadata.to_map(catalog.get('metadata'))
    params = {
        'limit': 250
    }
    url = get_url("list_memberships", list_id=list_id)
    time_extracted = utils.now()

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        for row in get_v3_records(url, params, "results", "paging"):
            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
            record['listId'] = list_id

            if record[bookmark_key] >= start:
                singer.write_record("list_memberships", record, catalog.get('stream_alias'), time_extracted=time_extracted)
            if record[bookmark_key] >= max_bk_value:
                max_bk_value = record[bookmark_key]

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time) if max_bk_value else sync_start_time
    STATE = singer.write_bookmark(STATE, 'list_memberships', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)

    return STATE, max_bk_value

def sync_contact_lists(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema("contact_lists")
    bookmark_key = 'updatedAt'
    singer.write_schema("contact_lists", schema, ["listId"], [bookmark_key], catalog.get('stream_alias'))

    start = get_start(STATE, "contact_lists", bookmark_key)
    max_bk_value = start

    LOGGER.info("sync_contact_lists from %s", start)

    fs_max_bk_value = None
    if "list_memberships" in ctx.selected_stream_ids:
        fs_schema = load_schema("list_memberships")
        fs_catalog = ctx.get_catalog_from_id("list_memberships")
        fs_bookmark_key = 'membershipTimestamp'

        singer.write_schema("list_memberships", fs_schema, ["recordId", "listId"], [fs_bookmark_key], fs_catalog.get('stream_alias'))

        fs_start = get_start(STATE, "list_memberships", fs_bookmark_key)
        fs_max_bk_value = fs_start
        LOGGER.info("sync list_memberships from %s", fs_start)

    url = get_url("contact_lists")
    has_synced_data = False

    # HubSpot's /crm/v3/lists/search endpoint enforces a hard 10,000 record offset ceiling.
    # To maximize coverage:
    #   - Historic sync (no bookmark): Fetch in BOTH ascending and descending order of HS_UPDATED_AT.
    #     This gives up to ~20K unique records. After the ascending pass, `start` is updated to
    #     `max_bk_value` so the descending pass only emits records newer than what was already seen,
    #     effectively deduplicating (with at most 1 record overlap at the boundary).
    #   - Incremental sync (bookmark present): Fetch only in descending order (-HS_UPDATED_AT).
    #     This retrieves the latest 10K updated records. Records older than the bookmark are
    #     still iterated (for list_memberships) but not written to contact_lists output.
    # Limitation: If total lists exceed ~20K, records in the "middle" may be missed on historic sync.
    if not singer.get_bookmark(STATE, "contact_lists", bookmark_key):
        sort_options = ["HS_UPDATED_AT", "-HS_UPDATED_AT"]
    else:
        sort_options = ["-HS_UPDATED_AT"]

    # To handle records updated between start of the table sync and the end,
    # store the current sync start in the state and not move the bookmark past this value.
    sync_start_time = utils.now()

    for _option in sort_options:
        body = {'count': 250, 'sort': _option}
        with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
            has_more = True
            while has_more:
                data = post_search_endpoint(url, body).json()
                for row in data["lists"]:
                    has_synced_data = True
                    record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
                    if record[bookmark_key] >= start:
                        singer.write_record("contact_lists", record, catalog.get('stream_alias'), time_extracted=utils.now())
                    if record[bookmark_key] >= max_bk_value:
                        max_bk_value = record[bookmark_key]

                    if "list_memberships" in ctx.selected_stream_ids:
                        STATE, fs_max_bk_value = sync_list_memberships(row['listId'], STATE, fs_schema, fs_catalog, fs_bookmark_key, fs_start, fs_max_bk_value)

                has_more = data.get('hasMore')
                body["offset"] = data["offset"]

        # Update `start` so that the next pass (descending) only writes records
        # newer than what was already emitted in the ascending pass.
        start = max_bk_value
        fs_start = fs_max_bk_value

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
    # Child stream list_memberships is INCREMENTAL and needs a bookmark even if no records are extracted
    if not has_synced_data and "list_memberships" in ctx.selected_stream_ids:
        STATE = singer.write_bookmark(STATE, 'list_memberships', fs_bookmark_key, utils.strftime(new_bookmark))
    STATE = singer.write_bookmark(STATE, 'contact_lists', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)

    return STATE

def sync_form_submissions(form_id, STATE, schema, catalog, bookmark_key, start, max_bk_value):

    mdata = metadata.to_map(catalog.get('metadata'))
    url = get_url("form_submissions", form_id=form_id)
    params = {
        'limit': 50
    }
    time_extracted = utils.now()

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        for row in get_v3_records(url, params, "results", "paging"):
            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
            record['formId'] = form_id

            if record[bookmark_key] >= start:
                singer.write_record("form_submissions", record, catalog.get('stream_alias'), time_extracted=time_extracted)
            if record[bookmark_key] >= max_bk_value:
                max_bk_value = record[bookmark_key]

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time) if max_bk_value else sync_start_time
    STATE = singer.write_bookmark(STATE, 'form_submissions', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)

    return STATE, max_bk_value

def sync_forms(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema("forms")
    bookmark_key = 'updatedAt'

    singer.write_schema("forms", schema, ["guid"], [bookmark_key], catalog.get('stream_alias'))
    start = get_start(STATE, "forms", bookmark_key)
    max_bk_value = start

    LOGGER.info("sync_forms from %s", start)

    if "form_submissions" in ctx.selected_stream_ids:
        fs_schema = load_schema("form_submissions")
        fs_catalog = ctx.get_catalog_from_id("form_submissions")
        fs_bookmark_key = 'submittedAt'

        singer.write_schema("form_submissions", fs_schema, ["conversionId"], [fs_bookmark_key], fs_catalog.get('stream_alias'))

        fs_start = get_start(STATE, "form_submissions", fs_bookmark_key)
        fs_max_bk_value = fs_start
        LOGGER.info("sync form_submissions from %s", fs_start)

    data = request(get_url("forms")).json()
    time_extracted = utils.now()

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        has_synced_data = False
        for row in data:
            has_synced_data = True
            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)

            if record[bookmark_key] >= start:
                singer.write_record("forms", record, catalog.get('stream_alias'), time_extracted=time_extracted)
            if record[bookmark_key] >= max_bk_value:
                max_bk_value = record[bookmark_key]

            if "form_submissions" in ctx.selected_stream_ids:
                STATE, fs_max_bk_value = sync_form_submissions(row['guid'], STATE, fs_schema, fs_catalog, fs_bookmark_key, fs_start, fs_max_bk_value)

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
    # Child stream form_submissions is INCREMENTAL and needs a bookmark even if no records are extracted
    if not has_synced_data and "form_submissions" in ctx.selected_stream_ids:
        STATE = singer.write_bookmark(STATE, 'form_submissions', fs_bookmark_key, utils.strftime(new_bookmark))
    STATE = singer.write_bookmark(STATE, 'forms', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)

    return STATE

def sync_workflows(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema("workflows")
    bookmark_key = 'updatedAt'
    singer.write_schema("workflows", schema, ["id"], [bookmark_key], catalog.get('stream_alias'))
    start = get_start(STATE, "workflows", bookmark_key)
    max_bk_value = start

    STATE = singer.write_bookmark(STATE, 'workflows', bookmark_key, max_bk_value)
    singer.write_state(STATE)

    LOGGER.info("sync_workflows from %s", start)

    data = request(get_url("workflows")).json()
    time_extracted = utils.now()

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        for row in data['workflows']:
            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
            if record[bookmark_key] >= start:
                singer.write_record("workflows", record, catalog.get('stream_alias'), time_extracted=time_extracted)
            if record[bookmark_key] >= max_bk_value:
                max_bk_value = record[bookmark_key]

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(utils.strptime_to_utc(max_bk_value), sync_start_time)
    STATE = singer.write_bookmark(STATE, 'workflows', bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)
    return STATE

def sync_owners(STATE, ctx):
    """
    Function to sync `owners` stream records

    HubSpot's v3 owners endpoint only returns active owners by default;
    deactivated/archived owners require a separate archived=true request.
    """
    stream_id = "owners"
    params = [
        {'limit': 500, 'archived': False},
        {'limit': 500, 'archived': True},
    ]
    return sync_v3_stream(STATE, ctx, stream_id, params)

def sync_engagements(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema("engagements")
    bookmark_key = 'lastUpdated'
    singer.write_schema("engagements", schema, ["engagement_id"], [bookmark_key], catalog.get('stream_alias'))
    start = get_start(STATE, "engagements", bookmark_key)

    LOGGER.info("sync_engagements from %s", start)

    url = get_url("engagements_modified_after")

    inflight = singer.get_offset(STATE, 'engagements')
    if inflight and inflight.get('after'):
        cursor = inflight['after']
    else:
        cursor = get_engagements_cursor(STATE, start)

    params = {
        'limit': int(CONFIG.get('engagements_page_size') or 190),
        'after': cursor,
    }
    top_level_key = "results"

    time_extracted = utils.now()

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        with metrics.record_counter('engagements') as counter:
            while True:
                data = request(url, dict(params)).json()

                if data.get(top_level_key) is None:
                    raise RuntimeError("Unexpected API response: {} not in {}".format(top_level_key, data.keys()))

                cursor = data.get('after', cursor)

                for engagement in data[top_level_key]:
                    record = bumble_bee.transform(lift_properties_and_versions(engagement), schema, mdata)
                    if start is None or record['engagement'][bookmark_key] >= start:
                        record['engagement_id'] = record['engagement']['id']
                        record[bookmark_key] = record['engagement'][bookmark_key]
                        singer.write_record("engagements", record, catalog.get('stream_alias'), time_extracted=time_extracted)
                        counter.increment()

                if not data.get('hasMore', False):
                    break

                params['after'] = cursor
                STATE = singer.set_offset(STATE, 'engagements', 'after', cursor)
                singer.write_state(STATE)

            LOGGER.info('Fetched %d engagements records', counter.value)

    STATE = singer.clear_offset(STATE, 'engagements')
    STATE = singer.write_bookmark(STATE, 'engagements', 'cursor', cursor)
    STATE = singer.clear_bookmark(STATE, 'engagements', bookmark_key)
    STATE = singer.clear_bookmark(STATE, 'engagements', 'after')
    STATE = singer.clear_bookmark(STATE, 'engagements', 'current_sync_start')
    singer.write_state(STATE)
    return STATE

def sync_deal_pipelines(STATE, ctx):
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    schema = load_schema('deal_pipelines')
    singer.write_schema('deal_pipelines', schema, ['pipelineId'], catalog.get('stream_alias'))
    LOGGER.info('sync_deal_pipelines')
    data = request(get_url('deal_pipelines')).json()
    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as bumble_bee:
        for row in data:
            record = bumble_bee.transform(lift_properties_and_versions(row), schema, mdata)
            singer.write_record("deal_pipelines", record, catalog.get('stream_alias'), time_extracted=utils.now())
    singer.write_state(STATE)
    return STATE

def gen_request_custom_objects(tap_stream_id, url, params, path, more_key):
    """
    Cursor-based API Pagination : Used in custom_objects stream implementation
    """
    try:
        with metrics.record_counter(tap_stream_id) as counter:
            has_more = True
            while has_more:
                data = request(url, params).json()

                if data.get(path) is None:
                    raise RuntimeError(
                        "Unexpected API response: {} not in {}".format(path, data.keys()))

                for row in data[path]:
                    counter.increment()
                    yield row

                has_more = data.get(more_key)
                params['after'] = data.get(more_key, {}).get('next', {}).get('after', None)
                if params['after'] is None:
                    break
    except SourceUnavailableException as ex:
        warning_message = str(ex).replace(CONFIG['access_token'] or CONFIG['api_key'], 10 * '*')
        LOGGER.warning(warning_message)
        return []

def sync_custom_objects(stream_id, primary_key, bookmark_key, catalog, STATE, params, is_custom_object=False):
    """
    Synchronize records from a data source
    """
    mdata = metadata.to_map(catalog.get('metadata'))
    if is_custom_object:
        url = get_url("custom_objects", object_name=catalog["table_name"])
    else:
        url = get_url(stream_id)
    max_bk_value = bookmark_value = utils.strptime_with_tz(
        get_start(STATE, stream_id, bookmark_key))

    LOGGER.info(f"Sync record for {stream_id} from {bookmark_value}")
    schema = catalog.get('schema')
    singer.write_schema(stream_id, schema, [primary_key],
                        [bookmark_key], catalog.get('stream_alias'))

    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        # To handle records updated between start of the table sync and the end,
        # store the current sync start in the state and not move the bookmark past this value.
        sync_start_time = utils.now()
        for row in gen_request_custom_objects(stream_id, url, params, 'results', "paging"):
            # parsing the string formatted date to datetime object
            modified_time = utils.strptime_to_utc(row[bookmark_key])

            # Checking the bookmark value is present on the record and it
            # is greater than or equal to defined previous bookmark value
            if modified_time and modified_time >= bookmark_value:
                # transforms the data and filters out the selected fields from the catalog
                record = transformer.transform(lift_properties_and_versions(row), schema, mdata)
                singer.write_record(stream_id, record, catalog.get(
                    'stream'), time_extracted=utils.now())
            if modified_time and modified_time >= max_bk_value:
                max_bk_value = modified_time

    # Don't bookmark past the start of this sync to account for updated records during the sync.
    new_bookmark = min(max_bk_value, sync_start_time)
    STATE = singer.write_bookmark(STATE, stream_id, bookmark_key, utils.strftime(new_bookmark))
    singer.write_state(STATE)
    return STATE


def get_custom_object_params(catalog, mdata):
    return {'limit': 100,
            'associations': V3_REQUESTED_ASSOCIATIONS['custom_objects'],
            'properties': get_selected_property_fields(catalog, mdata),
            'archived': False
            }

def sync_custom_object_records(STATE, ctx, stream_id):
    """
    Function to sync records for each `custom_object` stream
    """
    catalog = ctx.get_catalog_from_id(singer.get_currently_syncing(STATE))
    mdata = metadata.to_map(catalog.get('metadata'))
    primary_key = "id"
    bookmark_key = "updatedAt"

    params = get_custom_object_params(catalog, mdata)
    return sync_custom_objects(stream_id, primary_key, bookmark_key, catalog, STATE, params, is_custom_object=True)


@attr.s
class Stream:
    tap_stream_id = attr.ib()
    sync = attr.ib()
    key_properties = attr.ib()
    replication_key = attr.ib()
    replication_method = attr.ib()
    parent_tap_stream_id = attr.ib(default=None)

STREAMS = [
    # Do these first as they are incremental
    Stream('subscription_changes', sync_subscription_changes, ['timestamp', 'portalId', 'recipient'], 'startTimestamp', 'INCREMENTAL'),
    Stream('email_events', sync_email_events, ['id'], 'startTimestamp', 'INCREMENTAL'),
    Stream('contacts', sync_contacts, ["id"], 'updatedAt', 'INCREMENTAL'),
    Stream('deals', sync_deals, ["dealId"], 'property_hs_lastmodifieddate', 'INCREMENTAL'),
    Stream('companies', sync_companies, ["companyId"], 'property_hs_lastmodifieddate', 'INCREMENTAL'),
    Stream('tickets', sync_tickets, ['id'], 'updatedAt', 'INCREMENTAL'),
    Stream('owners', sync_owners, ["id"], 'updatedAt', 'INCREMENTAL'),
    Stream('forms', sync_forms, ['guid'], 'updatedAt', 'INCREMENTAL'),
    Stream('form_submissions', sync_form_submissions, ['conversionId'], 'submittedAt', 'INCREMENTAL', 'forms'),
    Stream('workflows', sync_workflows, ['id'], 'updatedAt', 'INCREMENTAL'),
    Stream('contact_lists', sync_contact_lists, ["listId"], 'updatedAt', 'INCREMENTAL'),
    Stream('list_memberships', sync_list_memberships, ["recordId", "listId"], 'membershipTimestamp', 'INCREMENTAL', 'contact_lists'),
    Stream('engagements', sync_engagements, ["engagement_id"], 'lastUpdated', 'INCREMENTAL'),

    # Do these last as they are full table
    Stream('campaigns', sync_campaigns, ["id"], None, 'FULL_TABLE'),
    Stream('deal_pipelines', sync_deal_pipelines, ['pipelineId'], None, 'FULL_TABLE'),
    Stream('contacts_by_company', _sync_contacts_by_company_batch_read, ['company-id', 'contact-id'], None, 'FULL_TABLE', 'companies')
]

# pylint: disable=inconsistent-return-statements
def generate_custom_streams(mode, catalog=None):
    """
    - In DISCOVER mode, fetch the custom schema from the API endpoint and set the schema for the custom objects.
    - In SYNC mode, extend STREAMS for the custom objects.

    Args:
        mode (str): The mode indicating whether to DISCOVER or SYNC custom streams.
        catalog (dict): The catalog containing stream information.

    Returns:
        List[dict] or List[str]: Returns list of custom streams (contains dictionary) in DISCOVER mode and a list of custom object names in SYNC mode.
    """
    custom_objects_schema_url = get_url("custom_objects_schema")
    standard_streams = [stream.tap_stream_id for stream in STREAMS]
    if mode == "DISCOVER":
        custom_streams = []
        # Load Hubspot's shared schemas
        refs = load_shared_schema_refs()
        for custom_object in gen_request_custom_objects("custom_objects_schema", custom_objects_schema_url, {}, 'results', "paging"):
            custom_object_name = custom_object["name"]
            stream_id = f'custom_object_{custom_object_name}' if custom_object_name in standard_streams else custom_object_name
            schema = utils.load_json(get_abs_path('schemas/shared/custom_objects.json'))
            custom_schema = parse_custom_schema(stream_id, custom_object["properties"], is_custom_object=True)
            schema["properties"]["properties"] = {
                "type": ["null", "object"],
                "properties": custom_schema,
            }

            # Move properties to top level
            custom_schema_top_level = {'property_{}'.format(k): v for k, v in custom_schema.items()}
            schema['properties'].update(custom_schema_top_level)

            final_schema = singer.resolve_schema_references(schema, refs)
            custom_streams.append({"custom_object_name": custom_object_name,
                                   "stream": Stream(stream_id, sync_custom_object_records, ['id'], 'updatedAt', 'INCREMENTAL'),
                                   "schema": final_schema})

        return custom_streams

    elif mode == "SYNC":
        rename_stream = lambda stream: f'custom_object_{stream}' if stream in standard_streams else stream
        custom_objects = []
        for custom_object in gen_request_custom_objects("custom_objects_schema", custom_objects_schema_url, {}, 'results', "paging"):
            custom_objects.append(rename_stream(custom_object["name"]))
            CUSTOM_OBJECT_TYPE_IDS[custom_objects[-1]] = custom_object.get("objectTypeId")
        if len(custom_objects) > 0:
            for stream in catalog["streams"]:
                if stream["tap_stream_id"] in custom_objects:
                    STREAMS.append(Stream(stream["tap_stream_id"], sync_custom_object_records, ['id'], 'updatedAt', 'INCREMENTAL'))
        return custom_objects

def load_shared_schema_refs():
    shared_schemas_path = get_abs_path('schemas/shared')

    shared_file_names = [f for f in os.listdir(shared_schemas_path)
                         if os.path.isfile(os.path.join(shared_schemas_path, f))]

    shared_schema_refs = {}
    for shared_file in shared_file_names:
        with open(os.path.join(shared_schemas_path, shared_file)) as data_file:
            shared_schema_refs[shared_file] = json.load(data_file)

    return shared_schema_refs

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
        raise Exception('Unknown stream {} in state'.format(target_stream))
    return result

def get_selected_streams(remaining_streams, ctx):
    selected_streams = []
    for stream in remaining_streams:
        if stream.tap_stream_id in ctx.selected_stream_ids:
            selected_streams.append(stream)
    return selected_streams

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

def chunks(items, size):
    for start in range(0, len(items), size):
        yield items[start:start + size]

def is_field_emitted(mdata, field_name):
    """Mirrors singer's Transformer, which only drops deselected or unsupported fields."""
    field_mdata = mdata.get(('properties', field_name), {})
    if field_mdata.get('inclusion') == 'automatic':
        return True
    return field_mdata.get('selected') is not False and field_mdata.get('inclusion') != 'unsupported'

@backoff.on_exception(backoff.constant,
                      BatchReadError,
                      max_tries=5,
                      jitter=None,
                      interval=10)
def post_batch_read(url, body, params=None):
    """
    A batch read's response body. A forbidden read raises SourceUnavailableException.
    Any per-id error other than not found is raised (after retries) rather than
    read as a missing id, so the change it belongs to isn't skipped.
    """
    data = post_search_endpoint(url, body, params=params, forbidden_as_unavailable=True).json()
    errors = [error for error in data.get('errors') or []
              if not isinstance(error, dict) or error.get('category') != BATCH_READ_NOT_FOUND]
    if errors:
        raise BatchReadError("Batch read {} returned errors: {}".format(url, sanitize_error_message(errors)))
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

def get_association_type_names(from_type, to_type):
    """
    The list endpoint's name for each of a pair's association types, by type id,
    read once per sync. An id listed more than once has no single name, so it is
    left out and records with that type are read the way polling reads them.
    """
    key = (from_type, to_type)
    if key not in ASSOCIATION_TYPE_NAMES:
        url = get_url('association_types', from_type=from_type, to_type=to_type)
        types = request(url).json().get('results') or []
        id_counts = collections.Counter(str(association_type['id']) for association_type in types)
        ASSOCIATION_TYPE_NAMES[key] = {str(association_type['id']): association_type['name']
                                       for association_type in types
                                       if id_counts[str(association_type['id'])] == 1}
    return ASSOCIATION_TYPE_NAMES[key]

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
    path_id = urllib.parse.quote(str(record['id']), safe='')
    try:
        resp = request(f"{url}/{path_id}", {'associations': ','.join(to_types), 'archived': archived},
                       missing_ok=True)
    except SourceUnavailableException as ex:
        LOGGER.warning("Leaving %s associations out of %s record %s: %s",
                       ",".join(to_types), from_type, record['id'], sanitize_error_message(ex))
        return
    if resp is None:
        LOGGER.warning("Leaving %s associations out of %s record %s: it was not found",
                       ",".join(to_types), from_type, record['id'])
        return
    associations = resp.json().get('associations') or {}
    for to_type in to_types:
        key = ASSOCIATION_RESPONSE_KEYS.get(to_type, to_type)
        if key in associations:
            record['associations'][key] = associations[key]

def read_v3_records_by_id(url, from_type, params, object_ids, archived, mdata, schema):
    """
    Batch read v3 records with the properties and associations of the stream's list
    request, and rebuild them in the list endpoint's shape. Associations come from
    the v4 batch read, which returns every association type of a pair, where the v3
    one leaves out unlabeled and user-defined types. A record whose associations of
    a type can't be rebuilt is read on its own for that type, from the v3 read by
    id, which returns them as the list endpoint does. Ids the batch read doesn't
    return are skipped.
    """
    records = []
    properties = [name for name in params['properties'].split(',') if name]
    association_types = []
    emitted_types = set()
    if is_field_emitted(mdata, 'associations'):
        requested_types = [name for name in params['associations'].split(',') if name]
        emitted_types = set(get_emitted_association_types(requested_types, schema))
        # A type the schema drops only decides whether a record emits an empty
        # associations object, so it is read last, for records no other type answered.
        association_types = ([name for name in requested_types if name in emitted_types] +
                             [name for name in requested_types if name not in emitted_types])
    for chunk in chunks(object_ids, HYDRATION_BATCH_SIZE):
        body = {'inputs': [{'id': object_id} for object_id in chunk], 'properties': properties}
        data = post_batch_read(url + '/batch/read', body, params={'archived': archived})
        by_id = {record['id']: record for record in data.get('results', [])}
        found_ids = [object_id for object_id in chunk if object_id in by_id]
        read_alone = {}

        for to_type in association_types:
            emitted = to_type in emitted_types
            assoc_ids = found_ids if emitted else [
                object_id for object_id in found_ids if 'associations' not in by_id[object_id]]
            if not assoc_ids:
                continue
            assoc_url = get_url('associations_batch_read', from_type=from_type, to_type=to_type)
            assoc_body = {'inputs': [{'id': object_id} for object_id in assoc_ids]}
            try:
                # The list endpoint leaves out types with no associations, and the
                # whole field when there are none, which the batch read matches by
                # returning no row for that id.
                assoc_rows = [row for row in post_batch_read(assoc_url, assoc_body).get('results', [])
                              if row.get('to') and str(row['from']['id']) in by_id]
                type_names = get_association_type_names(from_type, to_type) if emitted and assoc_rows else {}
            except SourceUnavailableException as ex:
                # A token that can't read a type gets no rows for it, so the type's
                # key is left out, as it is for records without associations.
                LOGGER.warning("Leaving %s associations out of %s records: %s",
                               to_type, from_type, sanitize_error_message(ex))
                continue
            for row in assoc_rows:
                record = by_id[str(row['from']['id'])]
                associations = record.setdefault('associations', {})
                if not emitted:
                    continue
                rebuilt = build_list_associations(row, type_names)
                if rebuilt is None:
                    read_alone.setdefault(record['id'], []).append(to_type)
                else:
                    associations[ASSOCIATION_RESPONSE_KEYS.get(to_type, to_type)] = rebuilt

        for object_id, to_types in read_alone.items():
            add_associations_read_by_id(url, from_type, by_id[object_id], to_types, archived)

        records.extend(by_id[object_id] for object_id in found_ids)
    return records

def read_v1_records_by_id(endpoint, id_key, object_ids, params=None):
    records = []
    for object_id in object_ids:
        path_id = urllib.parse.quote(str(object_id), safe='')
        resp = request(get_url(endpoint, **{id_key: path_id}), dict(params or {}), missing_ok=True)
        if resp is not None:
            records.append(resp.json())
    return records

def write_journal_schema(run_schemas, stream_id, load, key_properties, bookmark_properties=None, stream_alias=None):
    if stream_id not in run_schemas:
        run_schemas[stream_id] = load()
        singer.write_schema(stream_id, run_schemas[stream_id], key_properties, bookmark_properties, stream_alias)
    return run_schemas[stream_id]

def emit_journal_records(stream_id, records, schema, mdata, stream_alias, get_modified_time):
    """Transform and write records the way the polling sync does. Returns the newest modified time."""
    max_modified = None
    with Transformer(UNIX_MILLISECONDS_INTEGER_DATETIME_PARSING) as transformer:
        with metrics.record_counter(stream_id) as counter:
            for row in records:
                modified_time = get_modified_time(row)
                record = transformer.transform(lift_properties_and_versions(row), schema, mdata)
                singer.write_record(stream_id, record, stream_alias, time_extracted=utils.now())
                counter.increment()
                if modified_time and (max_modified is None or modified_time > max_modified):
                    max_modified = modified_time
    return max_modified

def advance_journal_bookmark(STATE, stream_id, bookmark_key, max_modified, ceiling, older_bookmark_key=None):
    """
    Keep the polling bookmark moving in journal mode so turning it off resumes incrementally.
    Capped at the newest event consumed: a hydrated record can be newer than changes to
    other records that are still further along in the journal.
    """
    if max_modified is None or ceiling is None:
        return STATE
    candidate = min(max_modified, ceiling)
    current = utils.strptime_to_utc(get_start(STATE, stream_id, bookmark_key, older_bookmark_key))
    if candidate > current:
        STATE = singer.write_bookmark(STATE, stream_id, bookmark_key, utils.strftime(candidate))
    return STATE

def emit_journal_companies(STATE, ctx, catalog, mdata, changes, ceiling, run_schemas):
    bookmark_key, older_bookmark_key = JOURNAL_BOOKMARK_KEYS['companies']
    schema = write_journal_schema(run_schemas, 'companies', lambda: load_schema('companies'),
                                  ["companyId"], [bookmark_key], catalog.get('stream_alias'))
    records = read_v1_records_by_id('companies_detail', 'company_id', changes.upserted_ids)
    company_ids = [record['companyId'] for record in records]
    max_modified = emit_journal_records(
        'companies', records, schema, mdata, catalog.get('stream_alias'),
        lambda row: get_v1_modified_time(row['properties'], 'hs_lastmodifieddate'))

    if CONTACTS_BY_COMPANY in ctx.selected_stream_ids:
        write_journal_schema(run_schemas, CONTACTS_BY_COMPANY, lambda: load_schema(CONTACTS_BY_COMPANY),
                             ["company-id", "contact-id"])
        for chunk in chunks(company_ids, default_company_params['limit']):
            STATE = _sync_contacts_by_company_batch_read(STATE, ctx, chunk)
        STATE = singer.clear_offset(STATE, CONTACTS_BY_COMPANY)

    return advance_journal_bookmark(STATE, 'companies', bookmark_key, max_modified, ceiling,
                                    older_bookmark_key=older_bookmark_key)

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

def emit_journal_deals(STATE, catalog, mdata, changes, ceiling, run_schemas):
    bookmark_key, older_bookmark_key = JOURNAL_BOOKMARK_KEYS['deals']
    schema = write_journal_schema(run_schemas, 'deals', lambda: load_schema('deals'),
                                  ["dealId"], [bookmark_key], catalog.get('stream_alias'))
    params, v3_fields = get_deals_params(mdata)
    records = []
    for chunk in chunks(changes.upserted_ids, HYDRATION_BATCH_SIZE):
        chunk_records = read_deals_by_id(chunk, params)
        if v3_fields and chunk_records:
            merge_responses(chunk_records, process_v3_deals_records(get_v3_deals(v3_fields, chunk_records)))
        records.extend(chunk_records)
    max_modified = emit_journal_records(
        'deals', records, schema, mdata, catalog.get('stream_alias'),
        lambda row: get_v1_modified_time(row['properties'], 'hs_lastmodifieddate'))
    return advance_journal_bookmark(STATE, 'deals', bookmark_key, max_modified, ceiling,
                                    older_bookmark_key=older_bookmark_key)

def emit_journal_v3_stream(STATE, stream_id, catalog, mdata, changes, ceiling, run_schemas):
    if stream_id == 'contacts':
        url, params = get_url('contacts'), get_contacts_params(catalog, mdata)
        from_type, load, stream_alias = 'contacts', lambda: load_schema('contacts'), catalog.get('stream_alias')
    elif stream_id == 'tickets':
        url, params = get_url('tickets'), get_tickets_params(catalog, mdata)
        from_type, load, stream_alias = 'tickets', lambda: load_schema('tickets'), catalog.get('stream_alias')
    else:
        url = get_url("custom_objects", object_name=catalog["table_name"])
        params = get_custom_object_params(catalog, mdata)
        from_type = "p_{}".format(catalog["table_name"])
        load, stream_alias = lambda: catalog.get('schema'), catalog.get('stream')

    bookmark_key, = V3_BOOKMARK_KEYS
    schema = write_journal_schema(run_schemas, stream_id, load, ["id"], [bookmark_key], catalog.get('stream_alias'))
    records = read_v3_records_by_id(url, from_type, params, changes.upserted_ids, False, mdata, schema)
    if stream_id == 'tickets':
        # Polling replicates deleted tickets as archived records, so read deleted ones too.
        records += read_v3_records_by_id(url, from_type, params, changes.deleted_ids, True, mdata, schema)
    max_modified = emit_journal_records(stream_id, records, schema, mdata, stream_alias,
                                        lambda row: utils.strptime_to_utc(row[bookmark_key]))
    return advance_journal_bookmark(STATE, stream_id, bookmark_key, max_modified, ceiling)

def hydrate_and_emit(STATE, ctx, stream_id, changes, ceiling, run_schemas):
    """
    Read the changed records through the stream's own endpoints and emit them
    whole. Deleted records are not emitted (except tickets), because polling
    never returns them for these streams.
    """
    if not changes.upserted_ids and not (stream_id == 'tickets' and changes.deleted_ids):
        return STATE
    catalog = ctx.get_catalog_from_id(stream_id)
    mdata = metadata.to_map(catalog.get('metadata'))
    STATE = singer.set_currently_syncing(STATE, stream_id)
    if stream_id == 'companies':
        return emit_journal_companies(STATE, ctx, catalog, mdata, changes, ceiling, run_schemas)
    if stream_id == 'deals':
        return emit_journal_deals(STATE, catalog, mdata, changes, ceiling, run_schemas)
    return emit_journal_v3_stream(STATE, stream_id, catalog, mdata, changes, ceiling, run_schemas)

def make_journal_stream(stream, ctx, custom_objects, run_schemas):
    stream_id = stream.tap_stream_id

    def poll(STATE):
        try:
            return run_stream_sync(STATE, ctx, stream, custom_objects)
        except SourceUnavailableException as ex:
            raise webhooks_journal.StreamUnavailableException(sanitize_error_message(ex)) from ex

    def emit(STATE, changes, ceiling):
        try:
            return hydrate_and_emit(STATE, ctx, stream_id, changes, ceiling, run_schemas)
        except SourceUnavailableException as ex:
            raise webhooks_journal.StreamUnavailableException(sanitize_error_message(ex)) from ex

    object_type_id = JOURNAL_OBJECT_TYPE_IDS.get(stream_id) or CUSTOM_OBJECT_TYPE_IDS[stream_id]
    return webhooks_journal.JournalStream(stream_id, object_type_id, poll, emit,
                                          JOURNAL_BOOKMARK_KEYS.get(stream_id, V3_BOOKMARK_KEYS),
                                          get_journal_associated_object_type_ids(stream_id, ctx))

def get_emitted_association_names(stream_id, catalog, mdata):
    """The association types, as the stream requests them, whose associations polling emits."""
    if stream_id == 'deals':
        schema = load_schema_file('deals')
        if not get_deals_params(mdata)[0]['includeAssociations']:
            return []
        keys = schema['properties'].get('associations', {}).get('properties') or {}
        # A deal read by id returns every list, and the Transformer keeps the schema's.
        return list(keys) if keys else None
    if stream_id in ('contacts', 'tickets'):
        schema, requested = load_schema_file(stream_id), V3_REQUESTED_ASSOCIATIONS[stream_id]
    else:
        schema, requested = catalog.get('schema') or {}, V3_REQUESTED_ASSOCIATIONS['custom_objects']
    if 'associations' not in schema.get('properties', {}):
        return []
    return get_emitted_association_types([name for name in requested.split(',') if name], schema)

def get_journal_associated_object_type_ids(stream_id, ctx):
    """
    The object types whose association changes alter the records the stream emits:
    () when it emits no associations, or None when a type it emits has no known id.
    """
    if stream_id == 'companies':
        # Companies carry no associations, but contacts_by_company is emitted with them.
        return ("0-1",) if CONTACTS_BY_COMPANY in ctx.selected_stream_ids else ()
    catalog = ctx.get_catalog_from_id(stream_id)
    mdata = metadata.to_map(catalog.get('metadata'))
    if not is_field_emitted(mdata, 'associations'):
        return ()
    names = get_emitted_association_names(stream_id, catalog, mdata)
    if names is None:
        return None
    by_name = DEAL_ASSOCIATION_OBJECT_TYPE_IDS if stream_id == 'deals' else ASSOCIATION_OBJECT_TYPE_IDS
    object_type_ids = [by_name.get(name) for name in names]
    if None in object_type_ids:
        LOGGER.info("Webhooks Journal: %s emits associations of a type without a known object "
                    "type id, so it subscribes to association changes of every type", stream_id)
        return None
    return tuple(sorted(set(object_type_ids)))

def get_journal_stream_ids_by_type():
    """Every stream that can be read from the journal, by object type id."""
    stream_ids = {object_type_id: stream_id for stream_id, object_type_id in JOURNAL_OBJECT_TYPE_IDS.items()}
    stream_ids.update({object_type_id: stream_id for stream_id, object_type_id in CUSTOM_OBJECT_TYPE_IDS.items()
                       if object_type_id})
    return stream_ids

def get_token_portal_id():
    if CONFIG['token_expires'] is None:
        acquire_access_token_from_refresh_token()
    return TOKEN_PORTAL_ID

def get_journal_client():
    """A client for the journal, or (None, why it can't be used this run)."""
    if CONFIG.get('api_key') or CONFIG.get('hapikey'):
        return None, "it needs OAuth credentials, not an API key"
    if not (CONFIG.get('client_id') and CONFIG.get('client_secret')):
        return None, "client_id and client_secret are required"
    # Only the token can say which portal the sync reads, so the journal is read for that one.
    portal_id = get_token_portal_id()
    if portal_id is None:
        return None, "the OAuth token response did not include the portal id"
    client = webhooks_journal.WebhooksJournalClient(
        CONFIG['client_id'], CONFIG['client_secret'], portal_id, get_request_timeout(),
        other_secrets=lambda: [CONFIG.get('access_token'), CONFIG.get('refresh_token')])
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
    """
    requested = webhooks_journal.parse_stream_list(CONFIG.get('webhooks_journal_streams'))
    supported = set(JOURNAL_OBJECT_TYPE_IDS) | {stream_id for stream_id in custom_objects
                                                if CUSTOM_OBJECT_TYPE_IDS.get(stream_id)}
    unsupported = [stream_id for stream_id in requested if stream_id not in supported]
    if unsupported:
        LOGGER.warning("Webhooks Journal: %s can't be read from the journal and will be polled",
                       ", ".join(unsupported))
    streams = [stream for stream in selected_streams
               if stream.tap_stream_id in requested and stream.tap_stream_id in supported]
    if not streams and not webhooks_journal.has_subscriptions(STATE):
        return [], None

    client, reason = get_journal_client()
    if reason:
        if streams:
            LOGGER.warning("Webhooks Journal mode is unavailable for this run, so %s will be polled: %s",
                           ", ".join(stream.tap_stream_id for stream in streams), reason)
        else:
            LOGGER.warning("Webhooks Journal subscriptions this sync no longer uses can't be deleted "
                           "this run: %s", reason)
        return [], None

    run_schemas = {}
    ASSOCIATION_TYPE_NAMES.clear()
    return [make_journal_stream(stream, ctx, custom_objects, run_schemas) for stream in streams], client

def run_stream_sync(STATE, ctx, stream, custom_objects):
    LOGGER.info('Syncing %s', stream.tap_stream_id)
    STATE = singer.set_currently_syncing(STATE, stream.tap_stream_id)
    singer.write_state(STATE)

    try:
        if stream.tap_stream_id in custom_objects:
            STATE = stream.sync(STATE, ctx, stream.tap_stream_id)
        else:
            STATE = stream.sync(STATE, ctx) # pylint: disable=not-callable
    except UriTooLongException as ex:
        LOGGER.fatal(f"For stream - {stream.tap_stream_id}, please select fewer fields. "
                     f"The current selection exceeds Hubspot's maximum character allowance.")
        raise ex
    return STATE

def sync_stream(STATE, ctx, stream, custom_objects):
    try:
        return run_stream_sync(STATE, ctx, stream, custom_objects)
    except SourceUnavailableException as ex:
        error_message = str(ex).replace(CONFIG['access_token'] or CONFIG['api_key'], 10 * '*')
        LOGGER.error(error_message)
    return STATE

def do_sync(STATE, catalog):
    # If select_fields_by_default is not provided, default to True
    if CONFIG.get('select_fields_by_default') is False:
        deselect_unselected_fields(catalog)

    custom_objects = generate_custom_streams(mode="SYNC", catalog=catalog)
    clean_state(STATE)

    ctx = Context(catalog)
    validate_dependencies(ctx)

    remaining_streams = get_streams_to_sync(STREAMS, STATE)
    selected_streams = get_selected_streams(remaining_streams, ctx)
    LOGGER.info('Starting sync. Will sync these streams: %s',
                [stream.tap_stream_id for stream in selected_streams])
    journal_streams, journal_client = get_journal_streams(STATE, selected_streams, ctx, custom_objects)
    journal_stream_ids = {stream.tap_stream_id for stream in journal_streams}
    if journal_client:
        STATE = webhooks_journal.delete_unused_subscriptions(
            STATE, journal_client, journal_streams, get_journal_stream_ids_by_type())
    journal_synced = False
    for stream in selected_streams:
        if stream.parent_tap_stream_id:
            # These streams are synced as part of their parent streams
            continue

        if stream.tap_stream_id in journal_stream_ids:
            # The journal is shared by every journal stream, so they all sync together
            # where the first of them would have synced.
            if not journal_synced:
                STATE = webhooks_journal.sync(STATE, journal_client, journal_streams)
                journal_synced = True
            continue

        STATE = sync_stream(STATE, ctx, stream, custom_objects)
    STATE = singer.set_currently_syncing(STATE, None)
    singer.write_state(STATE)
    LOGGER.info("Sync completed")

class Context:
    def __init__(self, catalog):
        self.selected_stream_ids = set()

        for stream in catalog.get('streams'):
            mdata = metadata.to_map(stream['metadata'])
            if metadata.get(mdata, (), 'selected'):
                self.selected_stream_ids.add(stream['tap_stream_id'])

        self.catalog = catalog

    def get_catalog_from_id(self, tap_stream_id):
        return [c for c in self.catalog.get('streams') if c.get('stream') == tap_stream_id][0]

def validate_dependencies(ctx):
    errs = []
    msg_tmpl = ("Unable to extract {0} data. "
                "To receive {0} data, you also need to select {1}.")

    for stream in STREAMS:
        if stream.parent_tap_stream_id:
            if stream.tap_stream_id in ctx.selected_stream_ids and stream.parent_tap_stream_id not in ctx.selected_stream_ids:
                errs.append(msg_tmpl.format(stream.tap_stream_id, stream.parent_tap_stream_id))
    if errs:
        raise DependencyException(" ".join(errs))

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

def load_discovered_schema(stream):
    schema = load_schema(stream.tap_stream_id)
    mdata = get_metadata(stream, schema)

    return schema, mdata

def discover_schemas():
    result = {'streams': []}

    # Filter streams based on access checks before loading schemas
    accessible_streams = _get_accessible_streams(STREAMS)

    for stream in accessible_streams:
        LOGGER.info('Loading schema for %s', stream.tap_stream_id)
        try:
            schema, mdata = load_discovered_schema(stream)
            result['streams'].append({'stream': stream.tap_stream_id,
                                      'tap_stream_id': stream.tap_stream_id,
                                      'schema': schema,
                                      'metadata': mdata})
        except SourceUnavailableException as ex:
            # Skip the discovery mode on the streams were the required scopes are missing
            warning_message = str(ex).replace(CONFIG['access_token'] or CONFIG['api_key'], 10 * '*')
            LOGGER.warning(warning_message)

    for custom_stream in generate_custom_streams(mode="DISCOVER"):
        LOGGER.info('Loading schema for Custom Object - %s', custom_stream["stream"].tap_stream_id)
        result['streams'].append({'stream': custom_stream["stream"].tap_stream_id,
                                  'tap_stream_id': custom_stream["stream"].tap_stream_id,
                                  "table_name": custom_stream["custom_object_name"],
                                  'schema': custom_stream["schema"],
                                  'metadata': get_metadata(custom_stream["stream"], custom_stream["schema"])})

    return result

def do_discover():
    LOGGER.info('Loading schemas')
    json.dump(discover_schemas(), sys.stdout, indent=4)

def get_request_timeout():
    # Get `request_timeout` value from config.
    config_request_timeout = CONFIG.get('request_timeout')
    # if config request_timeout is other than 0, "0" or "" then use request_timeout
    if config_request_timeout and float(config_request_timeout):
        request_timeout = float(config_request_timeout)
    else:
        # If value is 0, "0", "" or not passed then it set default to 300 seconds.
        request_timeout = REQUEST_TIMEOUT
    return request_timeout

def main_impl():
    args = utils.parse_args(["start_date"])

    CONFIG.update(args.config)

    if CONFIG['api_key'] is None and (CONFIG['redirect_uri'] is None or CONFIG['client_id'] is None or CONFIG['client_secret'] is None or CONFIG['refresh_token'] is None):
        raise ValueError('Config must contain "api_key" or all of ("redirect_uri", "client_id", "client_secret", "refresh_token")')

    STATE = {}

    if str(CONFIG.get('select_fields_by_default')).lower() not in ['none', 'true', 'false']:
        raise ValueError(
            "Invalid value for select_fields_by_default. It should be either 'true' or 'false'.")

    CONFIG['select_fields_by_default'] = (
        str(CONFIG.get('select_fields_by_default', 'true')).lower() != 'false')

    if args.state:
        STATE.update(args.state)

    if args.discover:
        do_discover()
    elif args.catalog:
        do_sync(STATE, args.catalog.to_dict())
    elif args.properties:
        do_sync(STATE, args.properties)
    else:
        LOGGER.info("No properties were selected")

def main():
    try:
        main_impl()
    except Exception as exc:
        LOGGER.critical(exc)
        raise exc

if __name__ == '__main__':
    main()
