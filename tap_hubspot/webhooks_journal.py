"""
Webhooks Journal support for the CRM object streams.

The journal only tells the tap which records changed. Records are still read
through each stream's existing endpoints, so a stream in journal mode emits
the same records, schema and bookmarks as polling does.

This module knows nothing about CRM endpoints: the tap hands it one
JournalStream per journal stream, carrying the stream's polling sync and the
function that turns collapsed changes into emitted records.
"""
import collections
import copy
import datetime
import json
import re
import time
import urllib.parse

import attr
import backoff
import requests
import singer
from singer import utils

LOGGER = singer.get_logger()

BASE_URL = "https://api.hubapi.com"
JOURNAL_API_VERSION = "2026-09"
# Of the subscription API versions, only this beta was observed to report a
# subscription's status and accept the sensitive property opt-in. A failing
# subscription call only makes that stream poll.
SUBSCRIPTIONS_API_VERSION = "2027-03-beta"
JOURNAL_URL = "{}/webhooks-journal/journal/{}".format(BASE_URL, JOURNAL_API_VERSION)
SUBSCRIPTIONS_URL = "{}/webhooks-journal/subscriptions/{}".format(BASE_URL, SUBSCRIPTIONS_API_VERSION)
TOKEN_URL = BASE_URL + "/oauth/2026-03/token"
SCOPES = " ".join(["developer.webhooks_journal.read",
                   "developer.webhooks_journal.subscriptions.read",
                   "developer.webhooks_journal.subscriptions.write"])

ENTRIES_PER_CHUNK = 100
OBJECT_ACTIONS = ["CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE"]
CHANGED_ACTIONS = frozenset(OBJECT_ACTIONS) - {"DELETE"}
ASSOCIATION_ACTIONS = ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"]

# The journal's own state is a pseudo-stream entry in bookmarks. Custom object
# names must start with a letter, so no stream id can start with an underscore.
BOOKMARK_KEY = "_webhooks_journal"
PORTAL_ID_KEY = "portal_id"
OFFSET_KEY = "offset"
CONFIRMED_EMPTY_KEY = "confirmed_empty_at"
OBJECT_SUBSCRIPTIONS_KEY = "object_subscriptions"
ASSOCIATION_SUBSCRIPTIONS_KEY = "association_subscriptions"
SUBSCRIPTION_ID_KEY = "id"
VERIFIED_AT_KEY = "verified_at"
# Kept in each stream's bookmarks, so resetting a table also makes it poll again.
BASELINE_POLLED_KEY = "webhooks_journal_baseline_polled"
# Set once the stream's baseline poll has started over after the offset was
# pinned, so a later run resumes that poll instead of starting over again.
BASELINE_POLL_STARTED_KEY = "webhooks_journal_baseline_poll_started"

JOURNAL_RETENTION = datetime.timedelta(days=3)
# Allows for clock skew and the time between checking and reading.
EMPTY_JOURNAL_SAFETY_MARGIN = datetime.timedelta(hours=12)
# Allows for skew between this machine's clock and HubSpot's change times.
CLOCK_SKEW_MARGIN = datetime.timedelta(minutes=5)

OBJECT_SUBSCRIPTION_TYPE = "OBJECT"
ASSOCIATION_SUBSCRIPTION_TYPE = "ASSOCIATION"
SUBSCRIPTION_ACTIVE = "ACTIVE"
# Observed on the subscriptions API: events matching a new or changed
# subscription are dropped, not delayed, until it reads as ACTIVE, so the tap
# waits for that before pinning or polling.
SUBSCRIPTION_POLL_INITIAL_SECONDS = 2
SUBSCRIPTION_POLL_MAX_SECONDS = 10
SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS = 180
# Observed on the 2027-03-beta subscriptions API: a subscription can read as
# ACTIVE a few seconds before it matches every change. 10 seconds covers that gap.
SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS = 10

# Journal files are presigned Amazon S3 URLs, virtual-hosted or path style,
# global or regional.
JOURNAL_FILE_HOST_PATTERN = re.compile(
    r"(?:[a-z0-9][a-z0-9.-]*\.)?s3(?:\.dualstack)?(?:[.-][a-z]{2}(?:-[a-z]+)+-[0-9]+)?\.amazonaws\.com")
# Journal files hold a few megabytes of events. The cap, on the bytes read off
# the connection and on the decoded bytes alike, only stops a runaway download.
MAX_JOURNAL_FILE_BYTES = 64 * 1024 * 1024
JOURNAL_FILE_CHUNK_BYTES = 1024 * 1024

# The journal issues offsets as UUIDs.
OFFSET_PATTERN = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
DIGITS_PATTERN = re.compile(r"[0-9]+")
OBJECT_TYPE_ID_PATTERN = re.compile(r"[0-9]+-[0-9]+")
REDACTED = "**********"


class WebhooksJournalException(Exception):
    pass


class JournalUnavailableException(WebhooksJournalException):
    """The client credentials token could not be obtained, so the journal can't be used this run."""


class JournalOffsetNotFoundException(WebhooksJournalException):
    """The stored offset has aged out of the journal."""


class StreamUnavailableException(Exception):
    """A stream's records could not be read (for example HTTP 403) while emitting changes."""


class RetryableJournalException(WebhooksJournalException):
    pass


class MissingScopeException(WebhooksJournalException):
    """The app may not subscribe to an object type it can't read on the portal."""


def parse_enabled(value):
    """
    Whether the webhooks_journal config value turns journal mode on. Accepts a
    bool or "true"/"false" in any case, since some runners pass every config
    value as a string. Missing or empty means off, since a form can send an
    untouched field as an empty string.
    """
    if value is None or value == "" or isinstance(value, bool):
        return value is True
    if str(value).lower() not in ("true", "false"):
        raise ValueError("Invalid value for webhooks_journal. It should be either 'true' or 'false'.")
    return str(value).lower() == "true"


def redact(message, secrets=()):
    """
    The message without the given secrets, bearer tokens or query strings, which
    for journal files are presigned credentials. Every journal error goes through this.
    """
    message = str(message)
    for secret in secrets:
        if secret:
            secret = str(secret)
            message = message.replace(secret, REDACTED).replace(
                urllib.parse.quote(secret, safe=""), REDACTED)
    message = re.sub(r"\?[^\s'\")]*", "?<redacted>", message)
    return re.sub(r"Bearer\s+[A-Za-z0-9\-._~+/]+=*", "Bearer " + REDACTED, message, flags=re.IGNORECASE)


def is_digits(value):
    """Whether value is a non-negative integer or a string of ASCII digits, as HubSpot ids are."""
    if isinstance(value, bool):
        return False
    if isinstance(value, int):
        return value >= 0
    return isinstance(value, str) and DIGITS_PATTERN.fullmatch(value) is not None


def is_object_type_id(value):
    """Whether value is an object type id string such as "0-1" or "2-123"."""
    return isinstance(value, str) and OBJECT_TYPE_ID_PATTERN.fullmatch(value) is not None


def is_offset(value):
    return isinstance(value, str) and OFFSET_PATTERN.fullmatch(value) is not None


def _path_segment(value):
    return urllib.parse.quote(str(value), safe="")


def _is_journal_file_url(url):
    if not isinstance(url, str):
        return False
    try:
        parsed = urllib.parse.urlsplit(url)
        port = parsed.port
    except ValueError:
        return False
    return (parsed.scheme == "https" and port in (None, 443)
            and parsed.username is None and parsed.password is None
            and parsed.hostname is not None
            and JOURNAL_FILE_HOST_PATTERN.fullmatch(parsed.hostname) is not None)


@attr.s
class ObjectChanges:
    # Records to read again: created, updated, restored, merged into, or with changed associations.
    changed_ids = attr.ib(default=attr.Factory(list))
    deleted_ids = attr.ib(default=attr.Factory(list))
    # {id: when its last change occurred, or None when that is unknown}
    occurred_at = attr.ib(default=attr.Factory(dict), cmp=False, repr=False)


def parse_occurred_at(value):
    """An occurredAt (ISO 8601, or epoch milliseconds) as a UTC datetime, or None."""
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        if isinstance(value, (int, float)) or is_digits(value):
            return datetime.datetime.fromtimestamp(int(value) / 1000.0, datetime.timezone.utc)
        return utils.strptime_to_utc(value)
    except (ValueError, OverflowError, TypeError):
        return None


def _changed_object(event):
    """(action, object type id, object id) of the record the event changed, or None."""
    action = event.get("action") if isinstance(event, dict) else None
    if not isinstance(action, str):
        return None
    if action in OBJECT_ACTIONS:
        type_key, id_key = "objectTypeId", "objectId"
    elif action in ASSOCIATION_ACTIONS:
        # Each direction of an association is its own event, keyed by its from object.
        type_key, id_key = "fromObjectTypeId", "fromObjectId"
        if not is_object_type_id(event.get("toObjectTypeId")):
            return None
    else:
        return None
    if not (is_object_type_id(event.get(type_key)) and is_digits(event.get(id_key))):
        return None
    return action, event[type_key], str(event[id_key])


def _emits_association(associated_object_type_ids, object_type_id, to_object_type_id):
    if object_type_id not in associated_object_type_ids:
        return False
    emitted = associated_object_type_ids[object_type_id]
    return emitted is None or to_object_type_id in emitted


def _new_counts():
    return {"changed": 0, "deleted": 0, "association": 0, "other_object_type": 0, "other_portal": 0,
            "unrecognized": 0}


def _compact_events(events, object_type_ids, portal_id, associated_object_type_ids, counts):
    """
    Keep only what collapsing needs from each event, so a chunk's files aren't all
    held as parsed JSON. Returns [(occurredAt or None, action, object type id, object id)]
    for the events to act on, and counts every event into a bucket of `counts`.
    """
    compacted = []
    for event in events:
        changed = _changed_object(event)
        if changed is None:
            counts["unrecognized"] += 1
            continue
        action, object_type_id, object_id = changed
        event_portal_id = event.get("portalId")
        if not is_digits(event_portal_id) or str(event_portal_id) != str(portal_id):
            counts["other_portal"] += 1
            continue
        if action in ASSOCIATION_ACTIONS:
            routed = _emits_association(associated_object_type_ids, object_type_id, event["toObjectTypeId"])
        else:
            routed = object_type_id in object_type_ids
        if not routed:
            counts["other_object_type"] += 1
            continue
        if action in ASSOCIATION_ACTIONS:
            counts["association"] += 1
        else:
            counts["changed" if action in CHANGED_ACTIONS else "deleted"] += 1
        compacted.append((parse_occurred_at(event.get("occurredAt")), action, object_type_id, object_id))
    return compacted


def _occurred_order(change):
    # An event without a usable occurredAt can't be placed, so it sorts after
    # every timed one: a change it reports then isn't hidden by an older timed
    # change to the same record.
    occurred_at = change[0]
    return (0, occurred_at) if occurred_at is not None else (1,)


def _collapse(compacted):
    """
    The last change of each (objectTypeId, objectId) from _compact_events output.
    Returns ({object_type_id: ObjectChanges}, {object_type_id: newest occurredAt}).
    """
    # Events within a chunk are not in occurredAt order. The sort is stable, so
    # events that occurred at the same time keep their order in the files.
    compacted.sort(key=_occurred_order)
    last_change = {}
    latest = {}
    # {(object type id, object id): whether it has DELETE events, whether it has others}
    kinds = {}
    for occurred_at, action, object_type_id, object_id in compacted:
        if occurred_at is not None:
            latest[object_type_id] = occurred_at
        key = (object_type_id, object_id)
        deleted, other = kinds.get(key, (False, False))
        kinds[key] = (deleted or action == "DELETE", other or action != "DELETE")
        # Deleting a record removes its associations, which doesn't bring it back.
        if action in ASSOCIATION_ACTIONS and last_change.get(key, (None,))[0] == "DELETE":
            continue
        # Re-inserting keeps the dict ordered by each object's most recent event.
        last_change.pop(key, None)
        last_change[key] = (action, occurred_at)

    changes = {}
    for (object_type_id, object_id), (action, occurred_at) in last_change.items():
        object_changes = changes.setdefault(object_type_id, ObjectChanges())
        # An untimed last change may have come before the record's other ones, so
        # when they disagree on whether it was deleted it is read both ways: the
        # read that finds nothing is skipped.
        both = occurred_at is None and all(kinds[(object_type_id, object_id)])
        if action != "DELETE" or both:
            object_changes.changed_ids.append(object_id)
        if action == "DELETE" or both:
            object_changes.deleted_ids.append(object_id)
        object_changes.occurred_at[object_id] = occurred_at
    return changes, latest


def collapse_events(events, object_type_ids, portal_id, associated_object_type_ids=None):
    """
    Reduce journal events to one change per (objectTypeId, objectId): the action
    that occurred last wins. An association change re-reads the from record when
    its stream emits associations of the to type ({object_type_id: types, or None
    for any}), unless the record was deleted. Returns ({object_type_id: ObjectChanges},
    {object_type_id: newest occurredAt}, {bucket: count}) so the caller can log
    every event it did not act on.
    """
    counts = _new_counts()
    compacted = _compact_events(events, object_type_ids, portal_id, associated_object_type_ids or {}, counts)
    changes, latest = _collapse(compacted)
    return changes, latest, counts


_retry = backoff.on_exception(backoff.constant,
                              (requests.exceptions.RequestException, RetryableJournalException),
                              max_tries=5,
                              jitter=None,
                              interval=10)


def _json_body(response):
    try:
        return response.json()
    except (ValueError, RecursionError):
        return None


class WebhooksJournalClient:  # pylint: disable=too-many-instance-attributes
    """
    The journal and subscription APIs authenticate as the app with a client
    credentials token, separate from the OAuth token used for CRM reads.

    Every error it raises is redacted and raised outside the `except` that caught
    the original, so no traceback carries a URL or credential through a chained exception.
    """

    def __init__(self, client_id, client_secret, portal_id, timeout, other_secrets=None):
        self.client_id = client_id
        self.client_secret = client_secret
        self.portal_id = int(portal_id)
        self.timeout = timeout
        self.session = requests.Session()
        self._access_token = None
        self._token_expires = None
        # () -> secrets that are not the journal's own but may appear in its errors.
        self._other_secrets = other_secrets or (lambda: ())

    def redact(self, message):
        return redact(message, [self.client_secret, self._access_token] + list(self._other_secrets()))

    def _call(self, description, send, *args, **kwargs):
        error = None
        try:
            return send(*args, **kwargs)
        except requests.exceptions.RequestException as exc:
            # requests puts the URL in its messages, which for journal files is presigned.
            error = RetryableJournalException(self.redact("{} failed: {}".format(description, exc)))
        raise error

    def _raise_for_redirect(self, response, description):
        # Redirects are never followed: one could send the token or the download elsewhere.
        if 300 <= response.status_code < 400:
            raise WebhooksJournalException(self.redact("{} was redirected (HTTP {})".format(
                description, response.status_code)))

    def _raise_for_retryable(self, response, description):
        if response.status_code == 429 or response.status_code >= 500:
            raise RetryableJournalException(self.redact("{} returned HTTP {}".format(
                description, response.status_code)))

    def _error(self, description, response):
        return WebhooksJournalException(self.redact("{} failed: HTTP {} {}".format(
            description, response.status_code, response.text)))

    def _body(self, response, description):
        body = _json_body(response)
        if not isinstance(body, dict):
            raise WebhooksJournalException(self.redact("{} returned a body that is not a JSON object".format(
                description)))
        return body

    @_retry
    def _request_token(self):
        description = "Client credentials token request"
        response = self._call(description, self.session.post, TOKEN_URL, data={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": SCOPES,
        }, timeout=self.timeout, allow_redirects=False)
        self._raise_for_retryable(response, description)
        return response

    def _token(self):
        if self._access_token and utils.now() < self._token_expires:
            return self._access_token
        failure = None
        response = None
        try:
            response = self._request_token()
        except RetryableJournalException as exc:
            failure = str(exc)
        if failure is None and response.status_code != 200:
            failure = "HTTP {} {}".format(response.status_code, response.text)
        body = None
        if failure is None:
            body = _json_body(response)
            if not (isinstance(body, dict) and isinstance(body.get("access_token"), str)
                    and body["access_token"]
                    and isinstance(body.get("expires_in"), (int, float))
                    and not isinstance(body.get("expires_in"), bool)):
                failure = "the response has no usable access_token and expires_in"
        if failure is not None:
            raise JournalUnavailableException(self.redact(
                "Could not get a Webhooks Journal client credentials token: {}".format(failure)))
        self._access_token = body["access_token"]
        self._token_expires = utils.now() + datetime.timedelta(seconds=body["expires_in"] - 60)
        return self._access_token

    def check_available(self):
        self._token()

    def _send(self, method, url, **kwargs):
        description = "{} {}".format(method, url)
        headers = {"Authorization": "Bearer {}".format(self._token())}
        response = self._call(description, self.session.request, method, url, headers=headers,
                              timeout=self.timeout, allow_redirects=False, **kwargs)
        self._raise_for_redirect(response, description)
        self._raise_for_retryable(response, description)
        return response

    @staticmethod
    def _subscription_url(subscription_id):
        return "{}/{}".format(SUBSCRIPTIONS_URL, _path_segment(subscription_id))

    @_retry
    def write_subscription(self, body, description):
        """Create or replace the subscription the body describes and return it as written."""
        response = self._send("POST", SUBSCRIPTIONS_URL, json=body)
        if response.status_code == 400 and _is_missing_scope(response):
            raise MissingScopeException(self.redact("{} failed: HTTP 400 {}".format(description, response.text)))
        if response.status_code not in (200, 201):
            raise self._error(description, response)
        subscription = self._body(response, description)
        if not is_digits(subscription.get("id")):
            raise WebhooksJournalException(self.redact("{} returned no usable id: {}".format(
                description, response.text)))
        return subscription

    @_retry
    def get_subscription(self, subscription_id):
        """The subscription, or None when it doesn't exist."""
        description = "Reading subscription {}".format(subscription_id)
        response = self._send("GET", self._subscription_url(subscription_id))
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise self._error(description, response)
        return self._body(response, description)

    @_retry
    def delete_subscription(self, subscription_id):
        """Delete the subscription. One that is already gone counts as deleted."""
        response = self._send("DELETE", self._subscription_url(subscription_id))
        if response.status_code not in (200, 204, 404):
            raise self._error("Deleting subscription {}".format(subscription_id), response)

    @_retry
    def latest_offset(self):
        """The offset of the newest entry for this portal, or None when the journal is empty."""
        description = "Reading the latest journal offset"
        response = self._send("GET", JOURNAL_URL + "/latest",
                              params={"installPortalId": self.portal_id})
        if response.status_code == 204:
            return None
        if response.status_code != 200:
            raise self._error(description, response)
        body = self._body(response, description)
        if "currentOffset" not in body:
            raise WebhooksJournalException("{} returned no currentOffset".format(description))
        return body["currentOffset"]

    @_retry
    def entries_after(self, offset, count=ENTRIES_PER_CHUNK):
        """Up to `count` entries after `offset`, or the earliest entries when `offset` is None."""
        if offset is None:
            url = "{}/batch/earliest/{}".format(JOURNAL_URL, int(count))
        else:
            url = "{}/batch/{}/next/{}".format(JOURNAL_URL, _path_segment(offset), int(count))
        description = "Reading the journal"
        response = self._send("GET", url, params={"installPortalId": self.portal_id})
        # Whatever the 404 says, the offset can't be read from, and polling again is always safe.
        if response.status_code == 404 and offset is not None:
            raise JournalOffsetNotFoundException(self.redact(
                "Journal offset {} is no longer in the journal".format(offset)))
        if response.status_code != 200:
            raise self._error(description, response)
        body = self._body(response, description)
        # A failed entry can't be skipped without losing its events, so retry the page.
        if body.get("errors"):
            raise RetryableJournalException(self.redact(
                "{} returned errors: {}".format(description, body["errors"])))
        entries = body.get("results", [])
        if not isinstance(entries, list) or not all(
                isinstance(entry, dict) and "url" in entry and "currentOffset" in entry
                for entry in entries):
            raise WebhooksJournalException("{} returned entries without a url and currentOffset".format(
                description))
        if not entries and offset is not None:
            self._check_nothing_after(offset)
        return entries

    def _check_nothing_after(self, offset):
        """
        Batch next was observed to answer an aged-out offset with the same empty
        page as being caught up, so ask the single next endpoint, which tells them apart.
        """
        description = "Reading the journal entry after the stored offset"
        url = "{}/offset/{}/next".format(JOURNAL_URL, _path_segment(offset))
        response = self._send("GET", url, params={"installPortalId": self.portal_id})
        if response.status_code == 404:
            raise JournalOffsetNotFoundException(self.redact(
                "Journal offset {} is no longer in the journal".format(offset)))
        if response.status_code == 200:
            raise RetryableJournalException(
                "The journal returned no entries after the stored offset, but has one")
        if response.status_code != 204:
            raise self._error(description, response)

    @_retry
    def download_entry(self, url):
        """The journal file at a presigned URL, fetched without the app's token."""
        description = "Journal file download from {}".format(url)
        if not _is_journal_file_url(url):
            raise WebhooksJournalException(self.redact(
                "{} refused: not an https URL on the journal file host".format(description)))
        response = self._call(description, self.session.get, url, timeout=self.timeout,
                              allow_redirects=False, stream=True)
        try:
            return self._read_journal_file(response, description)
        finally:
            response.close()

    def _read_journal_file(self, response, description):
        self._raise_for_redirect(response, description)
        self._raise_for_retryable(response, description)
        # The body of a failed download can echo the signature, so it is left out.
        if response.status_code != 200:
            raise WebhooksJournalException(self.redact("{} failed: HTTP {}".format(
                description, response.status_code)))
        too_large = WebhooksJournalException(self.redact("{} is larger than {} bytes".format(
            description, MAX_JOURNAL_FILE_BYTES)))
        length = response.headers.get("Content-Length")
        if is_digits(length) and int(length) > MAX_JOURNAL_FILE_BYTES:
            raise too_large
        content = bytearray()
        chunks = response.iter_content(chunk_size=JOURNAL_FILE_CHUNK_BYTES)
        while True:
            # next(chunks, None) through _call, so a connection error mid-file is redacted too.
            chunk = self._call(description, next, chunks, None)
            if chunk is None:
                break
            content.extend(chunk)
            if len(content) > MAX_JOURNAL_FILE_BYTES or _wire_bytes(response) > MAX_JOURNAL_FILE_BYTES:
                raise too_large
        try:
            body = json.loads(bytes(content))
        except (ValueError, RecursionError):
            body = None
        if not isinstance(body, dict):
            raise WebhooksJournalException(self.redact("{} is not a JSON object".format(description)))
        return body


def _is_missing_scope(response):
    body = _json_body(response)
    return isinstance(body, dict) and str(body.get("subCategory", "")).endswith("MISSING_SCOPE")


def _wire_bytes(response):
    """Bytes read off the connection so far, before any content decoding."""
    tell = getattr(response.raw, "tell", None)
    read = tell() if callable(tell) else 0
    return read if isinstance(read, int) else 0


@attr.s
class JournalStream:
    tap_stream_id = attr.ib()
    object_type_id = attr.ib()
    # (STATE) -> STATE: the stream's normal polling sync. Raises
    # StreamUnavailableException when the stream can't be read (for example HTTP 403).
    poll = attr.ib()
    # (STATE) -> STATE: drops what an interrupted poll left behind, so the next
    # poll lists every record again instead of resuming.
    restart_poll = attr.ib()
    # (STATE, ObjectChanges, bookmark_ceiling) -> STATE: reads the changed ids and
    # emits them; may raise StreamUnavailableException. The ceiling is the newest
    # occurredAt among the consumed events of the stream's object type.
    emit = attr.ib()
    # The keys polling reads the stream's bookmark from, in the order it tries them.
    bookmark_keys = attr.ib(default=())
    # The associated object types whose association changes alter the stream's
    # emitted records: () when it emits no associations, None for any type.
    associated_object_type_ids = attr.ib(default=())


def _has_associations(stream):
    return stream.associated_object_type_ids is None or len(stream.associated_object_type_ids) > 0


def _journal_state(STATE):
    return STATE["bookmarks"][BOOKMARK_KEY]


def _stored_journal_state(STATE):
    return STATE.get("bookmarks", {}).get(BOOKMARK_KEY)


def _validate_journal_state(STATE, portal_id):
    """
    Drop journal state that is malformed or belongs to another portal, so later
    reads can trust it. Returns the journal state, or None when there is none.
    """
    journal_state = _stored_journal_state(STATE)
    if isinstance(journal_state, dict) and journal_state.get(PORTAL_ID_KEY) == portal_id:
        for kind in SUBSCRIPTION_KINDS:
            if not isinstance(journal_state.get(kind.state_key, {}), dict):
                LOGGER.warning("Webhooks Journal: stored %ss are not a JSON object; treating them as missing",
                               kind.label)
                del journal_state[kind.state_key]
        return journal_state
    if isinstance(journal_state, dict):
        # The app's subscriptions on that portal may be in use by another connection.
        LOGGER.warning("Webhooks Journal: state belongs to portal %s, not %s; starting over. Its "
                       "subscriptions are forgotten, not deleted.", journal_state.get(PORTAL_ID_KEY), portal_id)
    elif journal_state is not None:
        LOGGER.warning("Webhooks Journal: state is not a JSON object; starting over")
    STATE.get("bookmarks", {}).pop(BOOKMARK_KEY, None)
    # A baseline poll only counts together with the offset pinned before it.
    _clear_all_baseline_polled(STATE)
    return None


def _start_journal_state(STATE, portal_id):
    if _validate_journal_state(STATE, portal_id) is None:
        singer.write_bookmark(STATE, BOOKMARK_KEY, PORTAL_ID_KEY, portal_id)


def _is_baseline_polled(STATE, stream_id):
    return singer.get_bookmark(STATE, stream_id, BASELINE_POLLED_KEY) is True


def _is_baseline_poll_started(STATE, stream_id):
    return singer.get_bookmark(STATE, stream_id, BASELINE_POLL_STARTED_KEY) is True


def _mark_baseline_poll_started(STATE, stream_id):
    singer.write_bookmark(STATE, stream_id, BASELINE_POLL_STARTED_KEY, True)


def _mark_baseline_polled(STATE, stream_id):
    singer.write_bookmark(STATE, stream_id, BASELINE_POLLED_KEY, True)
    STATE["bookmarks"][stream_id].pop(BASELINE_POLL_STARTED_KEY, None)


def _clear_baseline_marks(bookmark):
    if isinstance(bookmark, dict):
        bookmark.pop(BASELINE_POLLED_KEY, None)
        bookmark.pop(BASELINE_POLL_STARTED_KEY, None)


def _clear_baseline_polled(STATE, stream_id):
    _clear_baseline_marks(STATE.get("bookmarks", {}).get(stream_id))


def _clear_all_baseline_polled(STATE, keep=()):
    for stream_id, bookmark in STATE.get("bookmarks", {}).items():
        if stream_id not in keep and stream_id != BOOKMARK_KEY:
            _clear_baseline_marks(bookmark)


def _parse_time(value):
    try:
        return utils.strptime_to_utc(value) if isinstance(value, str) else None
    except (ValueError, OverflowError, TypeError):
        return None


def _rewind(STATE, stream, verified_at):
    """
    Move the stream's bookmark back to before its subscription was last verified,
    so the poll that follows covers every change it may have dropped.
    """
    bookmark = STATE.get("bookmarks", {}).get(stream.tap_stream_id)
    if not isinstance(bookmark, dict):
        return
    target = verified_at - CLOCK_SKEW_MARGIN if verified_at else None
    for key in stream.bookmark_keys:
        if key not in bookmark:
            continue
        if target is None:
            del bookmark[key]
            continue
        bookmarked = _parse_time(bookmark[key])
        if bookmarked is None or bookmarked > target:
            bookmark[key] = utils.strftime(target)
    LOGGER.info("Webhooks Journal: polling %s again from %s", stream.tap_stream_id,
                utils.strftime(target) if target else "the start date")


def _poll(STATE, stream):
    """Returns (STATE, whether the stream could be read)."""
    try:
        return stream.poll(STATE), True
    except StreamUnavailableException as exc:
        # Polling logs and skips an unreadable stream, so do the same.
        LOGGER.error("Webhooks Journal: skipping %s for this run: %s", stream.tap_stream_id, exc)
        return STATE, False


def has_subscriptions(STATE):
    journal_state = _stored_journal_state(STATE)
    return isinstance(journal_state, dict) and any(
        journal_state.get(kind.state_key) for kind in SUBSCRIPTION_KINDS)


def _subscriptions(STATE, kind):
    # Only the id and when it was last verified are stored: the server is the
    # source of truth for the settings.
    return _journal_state(STATE).setdefault(kind.state_key, {})


def _stored_entry(subscription_id, verified_at):
    return {SUBSCRIPTION_ID_KEY: subscription_id, VERIFIED_AT_KEY: utils.strftime(verified_at)}


def _stored(subscriptions, object_type_id):
    """
    (id, verified_at) of the stored subscription. The id is None when the entry is
    missing, malformed or not an id the server issues, which counts as no subscription.
    """
    stored = subscriptions.get(object_type_id)
    if not isinstance(stored, dict):
        return None, None
    subscription_id = stored.get(SUBSCRIPTION_ID_KEY)
    return (subscription_id if is_digits(subscription_id) else None,
            _parse_time(stored.get(VERIFIED_AT_KEY)))


def _is_active(subscription):
    # A subscription without a status is not known to be in use, so it is waited for.
    return subscription.get("status") == SUBSCRIPTION_ACTIVE


def _string_set(value):
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return set(value)
    return None


class _SubscriptionKind:
    """
    One kind of subscription a journal stream keeps: what the tap writes for a
    stream (body), and whether a subscription read from the server still is that.
    """
    state_key = None
    label = None
    subscription_type = None
    actions = ()
    # Settings that narrow which changes match; the tap never sets them.
    filter_fields = ("objectIds", "actionOverrides")

    def wanted(self, stream):  # pylint: disable=unused-argument
        return True

    def _identity(self, object_type_id, portal_id):
        return {"subscriptionType": self.subscription_type, "objectTypeId": object_type_id,
                "portalId": portal_id}

    def body(self, stream, portal_id):
        return dict(self._identity(stream.object_type_id, portal_id), actions=list(self.actions))

    def _field_matches(self, field, wanted, server_value):
        if field == "portalId":
            return is_digits(server_value) and str(server_value) == str(wanted)
        if field == "actions":
            return _string_set(server_value) == set(wanted)
        return isinstance(server_value, type(wanted)) and server_value == wanted

    def _matches(self, wanted_fields, server_subscription):
        return all(self._field_matches(field, wanted, server_subscription.get(field))
                   for field, wanted in wanted_fields.items())

    def is_for(self, server_subscription, object_type_id, portal_id):
        """Whether the server's subscription is this kind, for the object type on the portal."""
        return self._matches(self._identity(object_type_id, portal_id), server_subscription)

    def drifted(self, server_subscription, stream, portal_id):
        """Whether the server's subscription is not what body() would write for the stream."""
        return (not self._matches(self.body(stream, portal_id), server_subscription)
                or any(server_subscription.get(field) for field in self.filter_fields))

    def description(self, stream):
        return "Writing the {} {}".format(stream.object_type_id, self.label)

    def write(self, client, stream):
        return client.write_subscription(self.body(stream, client.portal_id), self.description(stream))


class _ObjectSubscriptions(_SubscriptionKind):
    state_key = OBJECT_SUBSCRIPTIONS_KEY
    label = "object subscription"
    subscription_type = OBJECT_SUBSCRIPTION_TYPE
    actions = OBJECT_ACTIONS
    filter_fields = ("properties",) + _SubscriptionKind.filter_fields

    def body(self, stream, portal_id):
        # No property filter means UPDATE events fire for a change to any property.
        # Without the sensitive flag, an update to only sensitive properties
        # produces no event, while polling still returns the record. Only the
        # names of those properties are delivered, never their values.
        return dict(super().body(stream, portal_id), includeSensitivePropertiesChanged=True)


class _AssociationSubscriptions(_SubscriptionKind):
    """
    An association change alone doesn't always change the record's last modified
    time, so polling can miss it, and it is not an OBJECT event.
    """
    state_key = ASSOCIATION_SUBSCRIPTIONS_KEY
    label = "association subscription"
    subscription_type = ASSOCIATION_SUBSCRIPTION_TYPE
    actions = ASSOCIATION_ACTIONS

    def wanted(self, stream):
        return _has_associations(stream)

    def body(self, stream, portal_id):
        """Leaves the associated types out when the stream wants every type."""
        body = super().body(stream, portal_id)
        if stream.associated_object_type_ids is not None:
            body["associatedObjectTypeIds"] = list(stream.associated_object_type_ids)
        return body

    def _field_matches(self, field, wanted, server_value):
        if field == "associatedObjectTypeIds":
            # The server stores an empty list as no list. No list matches every type, which
            # covers any list the stream wants: the events of other types are not routed.
            return not server_value or _string_set(server_value) == set(wanted)
        return super()._field_matches(field, wanted, server_value)

    def drifted(self, server_subscription, stream, portal_id):
        # A stream that wants every type needs a subscription without a list.
        return (super().drifted(server_subscription, stream, portal_id)
                or (stream.associated_object_type_ids is None
                    and bool(server_subscription.get("associatedObjectTypeIds"))))

    def write(self, client, stream):
        body = self.body(stream, client.portal_id)
        if "associatedObjectTypeIds" not in body:
            return client.write_subscription(body, self.description(stream))
        try:
            return client.write_subscription(body, self.description(stream))
        except MissingScopeException as exc:
            # Polling can't read associations of a type the app can't read either.
            # Leaving the field out matches every type, and replaces an earlier list.
            LOGGER.info("Webhooks Journal: subscribing to %s association changes of every type: %s",
                        stream.object_type_id, exc)
        every_type = {field: value for field, value in body.items() if field != "associatedObjectTypeIds"}
        return client.write_subscription(every_type, self.description(stream))


OBJECT_SUBSCRIPTIONS = _ObjectSubscriptions()
ASSOCIATION_SUBSCRIPTIONS = _AssociationSubscriptions()
SUBSCRIPTION_KINDS = (OBJECT_SUBSCRIPTIONS, ASSOCIATION_SUBSCRIPTIONS)


@attr.s(frozen=True)
class _SubscriptionSetUp:
    subscription_id = attr.ib()
    # Whether it read as ACTIVE, either when read back or straight from the write.
    active = attr.ib()
    written = attr.ib()


def _set_up_subscription(STATE, client, stream, kind):
    """
    Read back the stored subscription and write it only when it is missing, deleted
    or not what the tap needs, because every write drops events until the server
    applies it. Returns a _SubscriptionSetUp.
    """
    subscriptions = _subscriptions(STATE, kind)
    object_type_id = stream.object_type_id
    subscription_id, verified_at = _stored(subscriptions, object_type_id)
    if subscription_id is not None:
        checked_at = utils.now()
        server_subscription = client.get_subscription(subscription_id)
        if (server_subscription is not None and not server_subscription.get("deletedAt")
                and not kind.drifted(server_subscription, stream, client.portal_id)):
            active = _is_active(server_subscription)
            if active:
                subscriptions[object_type_id] = _stored_entry(subscription_id, checked_at)
            return _SubscriptionSetUp(subscription_id, active, written=False)
        LOGGER.info("Webhooks Journal: %s %s for %s is missing or changed; "
                    "writing it again", kind.label, subscription_id, object_type_id)
        # The bookmark may already be past changes the subscription didn't match.
        _rewind(STATE, stream, verified_at)
    written_at = utils.now()
    written = kind.write(client, stream)
    subscriptions[object_type_id] = _stored_entry(written["id"], written_at)
    return _SubscriptionSetUp(written["id"], _is_active(written), written=True)


def _forget_or_delete(client, kind, object_type_id, stored):
    """
    Delete an unused stored subscription when the server still has it as this
    tap wrote it. Returns whether to forget it: False only when a request failed,
    so it is tried again next run.
    """
    subscription_id, _ = _stored({object_type_id: stored}, object_type_id)
    if subscription_id is None:
        return True
    try:
        server_subscription = client.get_subscription(subscription_id)
        if server_subscription is None or server_subscription.get("deletedAt"):
            LOGGER.info("Webhooks Journal: %s %s for %s, which this sync no longer uses, is already gone",
                        kind.label, subscription_id, object_type_id)
            return True
        if not kind.is_for(server_subscription, object_type_id, client.portal_id):
            LOGGER.warning("Webhooks Journal: %s %s is no longer this portal's %s subscription for %s; "
                           "forgetting it without deleting it", kind.label, subscription_id,
                           kind.subscription_type, object_type_id)
            return True
        client.delete_subscription(subscription_id)
    except (WebhooksJournalException, requests.exceptions.RequestException) as exc:
        LOGGER.warning("Webhooks Journal: could not delete %s %s for %s, which "
                       "this sync no longer uses; trying again next run: %s",
                       kind.label, subscription_id, object_type_id, client.redact(exc))
        return False
    LOGGER.info("Webhooks Journal: deleted %s %s for %s, which this sync "
                "no longer uses", kind.label, subscription_id, object_type_id)
    return True


def delete_unused_subscriptions(STATE, client, streams):
    """
    Delete the stored subscriptions that this run's journal streams don't use, so
    the app stops recording those changes. Subscriptions stored for another portal
    are forgotten, never deleted. One that can't be deleted stays stored and is
    tried again next run; this never fails the sync.

    Baseline marks are left to sync(): it clears those of streams it doesn't read
    the journal for, and a stream that comes back finds its subscription gone and
    writes it, which clears its mark.
    """
    had_journal_state = BOOKMARK_KEY in STATE.get("bookmarks", {})
    journal_state = _validate_journal_state(STATE, client.portal_id)
    if journal_state is None:
        if had_journal_state:
            singer.write_state(STATE)
        return STATE
    changed = False
    for kind in SUBSCRIPTION_KINDS:
        subscriptions = journal_state.get(kind.state_key, {})
        in_use = {stream.object_type_id for stream in streams if kind.wanted(stream)}
        for object_type_id in [key for key in subscriptions if key not in in_use]:
            changed = True
            if _forget_or_delete(client, kind, object_type_id, subscriptions[object_type_id]):
                del subscriptions[object_type_id]
    if changed:
        singer.write_state(STATE)
    return STATE


def _await_active(client, waiting):
    """
    Wait for subscriptions that aren't ACTIVE yet, all against one deadline,
    because their events are dropped until they are. `waiting` is
    {key: (stream, subscription id)}. Returns (the streams that didn't become
    ACTIVE, the ids of the streams with one that did).
    """
    if not waiting:
        return [], set()
    waiting = dict(waiting)
    not_active = []
    activated = set()
    deadline = time.monotonic() + SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS
    interval = SUBSCRIPTION_POLL_INITIAL_SECONDS
    while waiting:
        time.sleep(max(min(interval, deadline - time.monotonic()), 0))
        interval = min(interval * 2, SUBSCRIPTION_POLL_MAX_SECONDS)
        for key, (stream, subscription_id) in list(waiting.items()):
            try:
                server_subscription = client.get_subscription(subscription_id)
            except (WebhooksJournalException, requests.exceptions.RequestException) as exc:
                LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream.tap_stream_id,
                               client.redact(exc))
                not_active.append(stream)
                del waiting[key]
                continue
            if server_subscription is not None and _is_active(server_subscription):
                activated.add(stream.tap_stream_id)
                del waiting[key]
        if waiting and time.monotonic() >= deadline:
            for stream, subscription_id in waiting.values():
                LOGGER.warning("Webhooks Journal: polling %s instead: subscription %s is not "
                               "active after %d seconds", stream.tap_stream_id, subscription_id,
                               SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS)
                not_active.append(stream)
            break
    return not_active, activated


def _pin_latest_offset(STATE, client):
    # Pinned before the baseline polls so that every change made while they run
    # is also in the journal from here on. Overlap only re-emits records.
    pinned_at = utils.now()
    offset = client.latest_offset()
    # A baseline poll only counts, finished or started, together with the offset pinned before it.
    _clear_all_baseline_polled(STATE)
    journal_state = _journal_state(STATE)
    # A stored None means the journal was empty when pinned: read from the earliest entry.
    journal_state[OFFSET_KEY] = offset
    if offset is None:
        journal_state[CONFIRMED_EMPTY_KEY] = utils.strftime(pinned_at)
    else:
        journal_state.pop(CONFIRMED_EMPTY_KEY, None)
    LOGGER.info("Webhooks Journal: pinned offset %s", client.redact(offset))
    singer.write_state(STATE)
    return STATE


def _baseline_poll(STATE, streams):
    """
    Poll each stream that hasn't been polled since the offset was pinned, so the
    journal only has to cover changes after that. A poll interrupted before the
    pin skipped the changes made since to the records it had already listed, so
    the first baseline poll after the pin starts over; one interrupted after it
    resumes. Returns (STATE, the streams whose changes can be read from the
    journal).
    """
    ready = []
    for stream in streams:
        if not _is_baseline_polled(STATE, stream.tap_stream_id):
            LOGGER.info("Webhooks Journal: baseline poll of %s before reading its changes from the journal",
                        stream.tap_stream_id)
            if not _is_baseline_poll_started(STATE, stream.tap_stream_id):
                STATE = stream.restart_poll(STATE)
                _mark_baseline_poll_started(STATE, stream.tap_stream_id)
                singer.write_state(STATE)
            STATE, polled = _poll(STATE, stream)
            if not polled:
                continue
            _mark_baseline_polled(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
        ready.append(stream)
    return STATE, ready


def _read_entries(STATE, client):
    journal_state = _journal_state(STATE)
    offset = journal_state[OFFSET_KEY]
    if offset is not None:
        if not is_offset(offset):
            raise JournalOffsetNotFoundException("The stored journal offset is not one the journal issues")
        return client.entries_after(offset)

    # Reading from the earliest entry can't tell that entries added since the
    # journal was last seen empty have aged out, so that is tracked here.
    confirmed_empty_at = journal_state.get(CONFIRMED_EMPTY_KEY)
    read_at = utils.now()
    seen_empty = _parse_time(confirmed_empty_at)
    if seen_empty is None or read_at - seen_empty > JOURNAL_RETENTION - EMPTY_JOURNAL_SAFETY_MARGIN:
        raise JournalOffsetNotFoundException(
            "The journal was last seen empty at {}, so entries added since may be gone".format(
                confirmed_empty_at))
    entries = client.entries_after(None)
    if not entries:
        journal_state[CONFIRMED_EMPTY_KEY] = utils.strftime(read_at)
        singer.write_state(STATE)
    return entries


def _journal_events(journal_file):
    events = journal_file.get("journalEvents", [])
    if not isinstance(events, list):
        raise WebhooksJournalException("A journal file's journalEvents is not a list")
    return events


def _next_offset(client, entries, requested, read_offsets):
    """
    The offset to store after the chunk. A page that doesn't move past the offsets
    already read this run would be read forever, so that stops the sync.
    """
    offset = entries[-1]["currentOffset"]
    if not is_offset(offset):
        raise WebhooksJournalException("The journal returned an offset it does not issue")
    if offset == requested or offset in read_offsets:
        raise WebhooksJournalException(client.redact(
            "The journal returned offset {} again after offset {}, so reading stopped".format(
                offset, requested)))
    read_offsets.add(offset)
    return offset


def _compact_file(client, url, object_type_ids, associated, counts):
    # Returning drops the parsed file before the next one is downloaded.
    events = _journal_events(client.download_entry(url))
    return _compact_events(events, object_type_ids, client.portal_id, associated, counts)


def _read_chunk(client, entries, streams_by_type):
    """
    Download and collapse the chunk's files one at a time. Returns
    ({object_type_id: ObjectChanges}, {object_type_id: newest occurredAt}).
    """
    associated = {object_type_id: stream.associated_object_type_ids
                  for object_type_id, stream in streams_by_type.items() if _has_associations(stream)}
    object_type_ids = set(streams_by_type)
    counts = _new_counts()
    compacted = []
    for entry in entries:
        compacted.extend(_compact_file(client, entry["url"], object_type_ids, associated, counts))
    LOGGER.info("Webhooks Journal: %d entries, events by outcome %s", len(entries), counts)
    if counts["other_portal"]:
        raise WebhooksJournalException(
            "The journal returned {} events for a portal other than {}, so nothing from these "
            "entries was emitted".format(counts["other_portal"], client.portal_id))
    return _collapse(compacted)


def _not_read_since(changes, object_type_id, read_started):
    """
    The changes without the ids that a read started after the change occurred
    already returned this run, so reading them again would only re-emit them.
    """
    def unread(bucket, object_id):
        started = read_started.get((object_type_id, bucket, object_id))
        occurred_at = changes.occurred_at.get(object_id)
        return started is None or occurred_at is None or started <= occurred_at + CLOCK_SKEW_MARGIN

    changed = [object_id for object_id in changes.changed_ids if unread("changed", object_id)]
    deleted = [object_id for object_id in changes.deleted_ids if unread("deleted", object_id)]
    return ObjectChanges(changed, deleted,
                         {object_id: changes.occurred_at.get(object_id) for object_id in changed + deleted})


def _emit_chunk(STATE, changes, latest, streams_by_type, read_started):
    """
    Emit each stream's changes. A stream that can't be read is dropped from
    `streams_by_type` for the rest of the run. `read_started` is
    {(object type, bucket, id): when the last read of it started}.
    """
    for object_type_id, object_changes in changes.items():
        stream = streams_by_type[object_type_id]
        unread = _not_read_since(object_changes, object_type_id, read_started)
        skipped = (len(object_changes.changed_ids) + len(object_changes.deleted_ids)
                   - len(unread.changed_ids) - len(unread.deleted_ids))
        if skipped:
            LOGGER.info("Webhooks Journal: %d %s changes were already read this run after they "
                        "occurred", skipped, stream.tap_stream_id)
        if not unread.changed_ids and not unread.deleted_ids:
            continue
        started = utils.now()
        try:
            STATE = stream.emit(STATE, unread, latest.get(object_type_id))
        except StreamUnavailableException as exc:
            # Polling logs and skips an unreadable stream, so do the same, and
            # poll it from its bookmark next run instead of losing these changes.
            LOGGER.error("Webhooks Journal: skipping %s for this run: %s",
                         stream.tap_stream_id, exc)
            _clear_baseline_polled(STATE, stream.tap_stream_id)
            del streams_by_type[object_type_id]
            continue
        for bucket, object_ids in (("changed", unread.changed_ids), ("deleted", unread.deleted_ids)):
            for object_id in object_ids:
                read_started[(object_type_id, bucket, object_id)] = started
    return STATE


def _consume(STATE, client, streams):
    """
    Returns (STATE, {stream id: (changed ids read, deleted ids read)}) for the
    streams that were still readable at the end.
    """
    streams_by_type = {stream.object_type_id: stream for stream in streams}
    read_started = {}
    read_offsets = set()
    while streams_by_type:
        requested = _journal_state(STATE).get(OFFSET_KEY)
        entries = _read_entries(STATE, client)
        if not entries:
            break
        offset = _next_offset(client, entries, requested, read_offsets)
        changes, latest = _read_chunk(client, entries, streams_by_type)
        STATE = _emit_chunk(STATE, changes, latest, streams_by_type, read_started)

        # Only after the chunk's records are out, so a crash re-reads the chunk.
        journal_state = _journal_state(STATE)
        journal_state[OFFSET_KEY] = offset
        journal_state.pop(CONFIRMED_EMPTY_KEY, None)
        singer.write_state(STATE)
        if len(entries) < ENTRIES_PER_CHUNK:
            break
    read = collections.Counter((object_type_id, bucket) for object_type_id, bucket, _ in read_started)
    return STATE, {stream.tap_stream_id: (read[(type_id, "changed")], read[(type_id, "deleted")])
                   for type_id, stream in streams_by_type.items()}


def _all_subscriptions(STATE):
    journal_state = _journal_state(STATE)
    return [copy.deepcopy(journal_state.get(kind.state_key)) for kind in SUBSCRIPTION_KINDS]


def _set_up_subscriptions(STATE, client, streams):
    """
    Make sure each of every stream's subscriptions is in use before anything is
    pinned or polled. Returns (STATE, the streams that can read the journal); the
    rest have been polled instead.
    """
    ready = []
    waiting = {}
    # Streams with a subscription written this run that read ACTIVE straight away.
    activated = set()
    stored = _all_subscriptions(STATE)
    for stream in streams:
        try:
            set_ups = [(kind, _set_up_subscription(STATE, client, stream, kind))
                       for kind in SUBSCRIPTION_KINDS if kind.wanted(stream)]
        except (WebhooksJournalException, requests.exceptions.RequestException) as exc:
            LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream.tap_stream_id,
                           client.redact(exc))
            # Written first, so a crash during the poll can't leave it marked.
            _clear_baseline_polled(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
            STATE, _ = _poll(STATE, stream)
            continue
        ready.append(stream)
        if any(set_up.written or not set_up.active for _, set_up in set_ups):
            # Changes that the subscription in use didn't match never reached the
            # journal, so the stream gets a baseline poll again once this one is in
            # use. A write that reads ACTIVE straight away still leaves that gap
            # behind it. Written now so a failed run can't forget that.
            _clear_baseline_polled(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
        for kind, set_up in set_ups:
            if not set_up.active:
                waiting[(stream.tap_stream_id, kind.state_key)] = (stream, set_up.subscription_id)
            elif set_up.written:
                activated.add(stream.tap_stream_id)
    if _all_subscriptions(STATE) != stored:
        singer.write_state(STATE)

    not_active_streams, activated_while_waiting = _await_active(client, waiting)
    not_active = {stream.tap_stream_id for stream in not_active_streams}
    if (activated | activated_while_waiting) - not_active:
        time.sleep(SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS)
    for stream in ready:
        if stream.tap_stream_id in not_active:
            STATE, _ = _poll(STATE, stream)
    return STATE, [stream for stream in ready if stream.tap_stream_id not in not_active]


def sync(STATE, client, streams):
    """
    Sync the journal streams. A stream whose subscription can't be set up, or
    doesn't become active in time, is polled instead. Ends with one log line
    saying how each stream was handled. Call client.check_available() first:
    once this starts, journal errors fail the sync like any other API error.
    """
    _start_journal_state(STATE, client.portal_id)
    STATE, ready = _set_up_subscriptions(STATE, client, streams)
    outcomes = {stream.tap_stream_id: "polled instead (subscription not ready)"
                for stream in streams}

    # A stream whose events weren't consumed for some offsets needs a new
    # baseline poll before its events can be trusted.
    _clear_all_baseline_polled(STATE, keep={stream.tap_stream_id for stream in ready})
    if ready:
        STATE = _sync_ready(STATE, client, ready, outcomes)
    LOGGER.info("Webhooks Journal: run summary: %s", "; ".join(
        "{}: {}".format(stream_id, outcome) for stream_id, outcome in outcomes.items()))
    return STATE


def _sync_ready(STATE, client, ready, outcomes):
    """
    Read the journal for the streams whose subscriptions are in use, noting in
    `outcomes` how each went.
    """
    if OFFSET_KEY not in _journal_state(STATE):
        STATE = _pin_latest_offset(STATE, client)
    baseline = {stream.tap_stream_id for stream in ready
                if not _is_baseline_polled(STATE, stream.tap_stream_id)}
    STATE, readable = _baseline_poll(STATE, ready)
    for stream in ready:
        outcomes[stream.tap_stream_id] = "skipped (stream unavailable)"

    try:
        STATE, ids_read = _consume(STATE, client, readable)
    except JournalOffsetNotFoundException as exc:
        LOGGER.warning("Webhooks Journal: %s. Changes since then may have aged out, so every "
                       "journal stream gets a baseline poll from its bookmark again.", client.redact(exc))
        STATE = _pin_latest_offset(STATE, client)
        STATE, polled = _baseline_poll(STATE, ready)
        for stream in polled:
            outcomes[stream.tap_stream_id] = "baseline-polled again (offset aged out)"
        return STATE
    for stream_id, (changed, deleted) in ids_read.items():
        outcomes[stream_id] = "{}{} changed and {} deleted ids read from the journal".format(
            "baseline-polled, then " if stream_id in baseline else "", changed, deleted)
    return STATE
