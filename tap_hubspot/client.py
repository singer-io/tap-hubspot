# pylint: disable=line-too-long
import datetime
import json
import logging
import re
import sys
import traceback
import backoff
import requests

import singer
from singer import metrics

from tap_hubspot.exceptions import InvalidAuthException, SourceUnavailableException, UriTooLongException

LOGGER = singer.get_logger()

REQUEST_TIMEOUT = 300

BASE_URL = "https://api.hubapi.com"

DEFAULT_CHUNK_SIZE = 1000 * 60 * 60 * 24

def default_config():
    """Return default configuration values."""
    return {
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
    }

CRM_API_VERSION = "2026-09"

# Maps each parent stream to the endpoint key and minimal params for access probing.
# Child streams are excluded since their access is governed by the parent.
STREAM_ACCESS_ENDPOINTS = {
    "subscription_changes": {"endpoint": "subscription_changes", "params": [
        {"eventType": "e_communication_subscription_status_updated", "limit": 1},
        {"eventType": "e_communication_channel_consent_updated", "limit": 1}]},
    "email_events":         {"endpoint": "email_events", "params": {"startTimestamp": 0, "endTimestamp": 1, "limit": 1}},
    "contacts":             {"endpoint": "contacts", "params": {"limit": 1}},
    "deals":                {"endpoint": "deals_all", "params": {"limit": 1}},
    "companies":            {"endpoint": "companies_all", "params": {"limit": 1}},
    "tickets":              {"endpoint": "tickets", "params": {"limit": 1}},
    "owners":               {"endpoint": "owners", "params": {"limit": 1}},
    "forms":                {"endpoint": "forms", "params": {"formTypes": "hubspot", "limit": 1}},
    "workflows":            {"endpoint": "workflows"},
    "contact_lists":        {"endpoint": "contact_lists", "method": "POST", "body": {"count": 1}},
    "engagements":          {"endpoint": "engagements_modified_after", "params": {"limit": 1}},
    "campaigns":            {"endpoint": "campaigns_all", "params": {"limit": 1}},
    "deal_pipelines":       {"endpoint": "deal_pipelines"},
}

ENDPOINTS = {
    "contacts_properties":  f"/crm/properties/{CRM_API_VERSION}/contacts",
    "contacts":             f"/crm/objects/{CRM_API_VERSION}/contacts",

    "companies_properties": f"/crm/properties/{CRM_API_VERSION}/companies",
    "companies_all":        f"/crm/objects/{CRM_API_VERSION}/companies",
    "companies_batch_read": f"/crm/objects/{CRM_API_VERSION}/companies/batch/read",
    "contacts_by_company_v3": f"/crm/associations/{CRM_API_VERSION}/company/contact/batch/read",

    "deals_properties":     f"/crm/properties/{CRM_API_VERSION}/deals",
    # HubSpot's generic Objects API uses object type ID 0-3 for deals.
    "deals_all":            f"/crm/objects/{CRM_API_VERSION}/0-3",

    "deals_v3_batch_read":  f"/crm/objects/{CRM_API_VERSION}/deals/batch/read",
    "deals_associations_batch_read": f"/crm/associations/{CRM_API_VERSION}/deal/{{to_object_type}}/batch/read",

    "deal_pipelines":       f"/crm/pipelines/{CRM_API_VERSION}/deals",

    "campaigns_all":        "/email/public/v1/campaigns/by-id",
    "campaigns_detail":     "/email/public/v1/campaigns/{campaign_id}",

    "engagements_modified_after": "/engagements/v1/engagements/modified/after",

    # Communication preferences migration guide: the subscription timeline is now served as events
    "subscription_changes": f"/events/event-occurrences/{CRM_API_VERSION}",
    "email_events":         "/email/public/v1/events",
    "contact_lists":        f"/crm/lists/{CRM_API_VERSION}/search",
    "forms":                "/marketing/v3/forms",
    "workflows":            "/automation/v3/workflows",
    "owners":               f"/crm/owners/{CRM_API_VERSION}",

    "tickets_properties":   f"/crm/properties/{CRM_API_VERSION}/tickets",
    "tickets":              f"/crm/objects/{CRM_API_VERSION}/tickets",

    "form_submissions":     "/form-integrations/v1/submissions/forms/{form_id}",
    "list_memberships":     f"/crm/lists/{CRM_API_VERSION}/{{list_id}}/memberships",

    "custom_objects_schema": f"/crm-object-schemas/{CRM_API_VERSION}/schemas",
    "custom_objects":        f"/crm/objects/{CRM_API_VERSION}/p_{{object_name}}"
}

def get_url(endpoint, **kwargs):
    if endpoint not in ENDPOINTS:
        raise ValueError(f"Invalid endpoint {endpoint}")

    return BASE_URL + ENDPOINTS[endpoint].format(**kwargs)

def sanitize_error_message(error_message, config):
    """Redact credentials from error messages before logging."""
    message = str(error_message)
    credentials = [config.get('access_token'), config.get('api_key'), config.get('hapikey')]
    for credential in credentials:
        if credential:
            message = message.replace(credential, 10 * '*')

    message = re.sub(r'Bearer\s+[A-Za-z0-9\-\._~\+/]+=*', 'Bearer **********', message, flags=re.IGNORECASE)
    # `requests` puts the full URL, query string included, in HTTPError/ConnectionError messages
    message = re.sub(r'(hapikey=)[^&\s\)\'"]+', r'\1**********', message, flags=re.IGNORECASE)
    return message

def format_forbidden_reason(error, config):
    """Extract a concise, sanitized 403 reason for discovery warnings."""
    if isinstance(error, requests.exceptions.HTTPError) and error.response is not None:
        status_code = error.response.status_code
        reason = error.response.reason or "Forbidden"
        response_text = (error.response.text or "").strip()
        if response_text:
            return sanitize_error_message(f"HTTP {status_code} {reason}: {response_text}", config)
        return f"HTTP {status_code} {reason}"

    raw_error = error.args[0] if getattr(error, 'args', None) else error
    if isinstance(raw_error, bytes):
        raw_error = raw_error.decode('utf-8', errors='replace')

    try:
        parsed_error = json.loads(raw_error)
        if isinstance(parsed_error, dict):
            reason = parsed_error.get('message') or parsed_error.get('error') or parsed_error.get('status')
            if reason:
                return sanitize_error_message(reason, config)
    except (TypeError, json.JSONDecodeError):
        pass

    return sanitize_error_message(raw_error or "HTTP 403 Forbidden", config)

CREDENTIAL_PARAMS = {'hapikey', 'api_key', 'access_token', 'refresh_token', 'client_secret'}

def describe_request(details):
    """Return safe request details for logging without exposing POST bodies."""
    # The first positional argument of the decorated methods is the client itself.
    _, url, *rest = details['args'] if len(details['args']) > 1 else (None, details['kwargs'].get('url'))
    if details['target'].__name__ != 'request':
        return f"url {url}"
    params = rest[0] if rest else details['kwargs'].get('params')
    params = {key: '**********' if key in CREDENTIAL_PARAMS else value for key, value in (params or {}).items()}
    return f"url {url} and params {params}"

def on_giveup(details):
    client = details['args'][0]
    # Preserve the existing exception type.
    raise Exception(sanitize_error_message(  # pylint: disable=broad-exception-raised
        f"Giving up on request after {details['tries']} tries with {describe_request(details)}", client.config))

def _failure_reason(details):
    """Format the exception from a failed request attempt."""
    # Backoff 2.x provides the exception in details.
    exc = details.get('exception') or sys.exc_info()[1]
    return traceback.format_exception_only(type(exc), exc)[-1].rstrip("\n")

def log_backoff(details):
    """Log retry attempts with credentials redacted."""
    client = details['args'][0]
    logging.getLogger('backoff').info("Backing off %s(...) for %.1fs (%s)", details['target'].__name__,
                                      details['wait'], sanitize_error_message(_failure_reason(details), client.config))

def log_giveup(details):
    """Log exhausted retries with credentials redacted"""
    client = details['args'][0]
    logging.getLogger('backoff').error("Giving up %s(...) after %d tries (%s)", details['target'].__name__,
                                       details['tries'], sanitize_error_message(_failure_reason(details), client.config))

# backoff for Timeout error is already included in "requests.exceptions.RequestException"
# as it is a parent class of "Timeout" error
retry_request = backoff.on_exception(backoff.constant,
                                     (requests.exceptions.RequestException,
                                      requests.exceptions.HTTPError),
                                     max_tries=5,
                                     jitter=None,
                                     on_giveup=[log_giveup, on_giveup],
                                     on_backoff=log_backoff,
                                     logger=None,
                                     interval=10)


class Client:
    """
    HubSpot API client.
    ~~~
    Performs:
     - Authentication (api_key, hapikey or OAuth refresh token)
     - Request execution, timeouts and retries
     - HTTP error to exception mapping
     - Stream access probing for discovery
    """

    def __init__(self, config=None, session=None):
        # Keep configuration and refreshed OAuth tokens on the client instance.
        self.config = {**default_config(), **(config or {})}
        self.session = session or requests.Session()

    def get_request_timeout(self):
        # Use the configured timeout, or the default when unset or zero.
        config_request_timeout = self.config.get('request_timeout')
        if config_request_timeout and float(config_request_timeout):
            request_timeout = float(config_request_timeout)
        else:
            request_timeout = REQUEST_TIMEOUT
        return request_timeout

    def acquire_access_token_from_refresh_token(self):
        payload = {
            "grant_type": "refresh_token",
            "redirect_uri": self.config['redirect_uri'],
            "refresh_token": self.config['refresh_token'],
            "client_id": self.config['client_id'],
            "client_secret": self.config['client_secret'],
        }

        resp = self.session.post(
            BASE_URL + "/oauth/2026-03/token",
            data=payload,
            timeout=self.get_request_timeout()
        )
        if resp.status_code == 403:
            raise InvalidAuthException(resp.content)

        resp.raise_for_status()
        auth = resp.json()
        self.config['access_token'] = auth['access_token']
        self.config['refresh_token'] = auth['refresh_token']
        self.config['token_expires'] = (
            datetime.datetime.now(datetime.timezone.utc) +
            datetime.timedelta(seconds=auth['expires_in'] - 600))
        LOGGER.info("Token refreshed. Expires at %s", self.config['token_expires'])

    def get_params_and_headers(self, params):
        """Build authentication headers and query parameters"""
        params = params or {}
        hapikey = self.config['hapikey']
        api_key = self.config['api_key']
        if api_key is not None:
            headers = {'Authorization': f"Bearer {self.config['api_key']}"}
        elif hapikey is None:
            if (self.config['token_expires'] is None or
                self.config['token_expires'] < datetime.datetime.now(datetime.timezone.utc)):
                self.acquire_access_token_from_refresh_token()
            headers = {'Authorization': f"Bearer {self.config['access_token']}"}
        else:
            params['hapikey'] = hapikey
            headers = {}

        if 'user_agent' in self.config:
            headers['User-Agent'] = self.config['user_agent']

        return params, headers

    @retry_request
    def request(self, url, params=None):
        params, headers = self.get_params_and_headers(params)

        req = requests.Request('GET', url, params=params, headers=headers).prepare()
        with metrics.http_request_timer(url) as timer:
            resp = self.session.send(req, timeout=self.get_request_timeout())
            timer.tags[metrics.Tag.http_status_code] = resp.status_code
            if resp.status_code == 401:
                reason = sanitize_error_message(resp.text or resp.content, self.config)
                raise InvalidAuthException(
                    f"HTTP 401 Unauthorized. Verify the configured credentials or OAuth token. {reason}"
                )
            if resp.status_code == 403:
                raise SourceUnavailableException(resp.content)
            if resp.status_code == 414:
                raise UriTooLongException(resp.content)
            resp.raise_for_status()

        return resp

    @retry_request
    def post_search_endpoint(self, url, data, params=None, forbidden_as_unavailable=False):

        params, headers = self.get_params_and_headers(params)
        headers['content-type'] = "application/json"

        with metrics.http_request_timer(url) as _:
            resp = self.session.post(
                url=url,
                json=data,
                params=params,
                timeout=self.get_request_timeout(),
                headers=headers
            )

            if resp.status_code == 401:
                reason = sanitize_error_message(resp.text or resp.content, self.config)
                raise InvalidAuthException(
                    f"HTTP 401 Unauthorized. Verify the configured credentials or OAuth token. {reason}"
                )
            # Only discovery probes treat a forbidden POST as an unavailable stream.
            if resp.status_code == 403 and forbidden_as_unavailable:
                raise SourceUnavailableException(resp.content)

            resp.raise_for_status()

        return resp

    def check_stream_access(self, stream_name, return_reason=False):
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
        # All request variants must succeed for the stream to be accessible.
        variants = params if isinstance(params, list) else [params]

        is_accessible, reason = True, None
        for variant in variants:
            try:
                if method == "POST":
                    body = access_config.get("body", {})
                    self.post_search_endpoint(url, body, params=variant, forbidden_as_unavailable=True)
                else:
                    self.request(url, params=dict(variant) if variant else variant)
            except SourceUnavailableException as exc:
                is_accessible, reason = False, format_forbidden_reason(exc, self.config)
            except requests.exceptions.HTTPError as exc:
                if exc.response is not None and exc.response.status_code == 403:
                    is_accessible, reason = False, format_forbidden_reason(exc, self.config)
                else:
                    raise
            if not is_accessible:
                break

        return (is_accessible, reason) if return_reason else is_accessible
