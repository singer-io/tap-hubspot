"""
Webhooks Journal support for the CRM object streams.

The journal only tells the tap which records changed. Records are still read
through each stream's existing endpoints, so a stream in journal mode emits
the same records, schema and bookmarks as polling does.

This module knows nothing about CRM endpoints: the tap hands it one
JournalStream per opted-in stream, carrying the stream's polling sync and the
function that turns collapsed changes into emitted records.
"""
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
# Only the beta reports a subscription's status and accepts the sensitive
# property opt-in. A failing subscription call only makes that stream poll.
SUBSCRIPTIONS_API_VERSION = "2027-03-beta"
JOURNAL_URL = "{}/webhooks-journal/journal/{}".format(BASE_URL, JOURNAL_API_VERSION)
SUBSCRIPTIONS_URL = "{}/webhooks-journal/subscriptions/{}".format(BASE_URL, SUBSCRIPTIONS_API_VERSION)
TOKEN_URL = BASE_URL + "/oauth/2026-03/token"
SCOPES = ("developer.webhooks_journal.read developer.webhooks_journal.subscriptions.read "
          "developer.webhooks_journal.subscriptions.write")

ENTRIES_PER_CHUNK = 100
OBJECT_ACTIONS = ["CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE"]
HYDRATE_ACTIONS = {"CREATE", "UPDATE", "RESTORE", "MERGE"}
ASSOCIATION_ACTIONS = ["ASSOCIATION_ADDED", "ASSOCIATION_REMOVED"]
STATE_KEY = "webhooks_journal"
ASSOCIATION_SUBSCRIPTIONS_KEY = "association_subscriptions"
# Kept in each stream's bookmarks, so resetting a table also makes it poll again.
BACKFILLED_KEY = "webhooks_journal_backfilled"
CONFIRMED_EMPTY_KEY = "confirmed_empty_at"
VERIFIED_AT_KEY = "verified_at"

JOURNAL_RETENTION = datetime.timedelta(days=3)
# Allows for clock skew and the time between checking and reading.
EMPTY_JOURNAL_SAFETY_MARGIN = datetime.timedelta(hours=12)
# Allows for skew between this machine's clock and HubSpot's change times.
CLOCK_SKEW_MARGIN = datetime.timedelta(minutes=5)

SUBSCRIPTION_TYPE = "OBJECT"
ASSOCIATION_SUBSCRIPTION_TYPE = "ASSOCIATION"
SUBSCRIPTION_ACTIVE = "ACTIVE"
# A new or changed subscription drops (not delays) matching events until the
# server reports it ACTIVE, so the tap waits for that before pinning or polling.
SUBSCRIPTION_POLL_INITIAL_SECONDS = 2
SUBSCRIPTION_POLL_MAX_SECONDS = 10
SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS = 180
# Changes can still go unrecorded for a few seconds after a subscription first reads as ACTIVE.
SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS = 10
# Servers that don't report a status get a fixed wait after a write instead.
UNCONFIRMED_SUBSCRIPTION_WAIT_SECONDS = 60

# Journal files are presigned Amazon S3 URLs, virtual-hosted or path style,
# global or regional.
JOURNAL_FILE_HOST_PATTERN = re.compile(
    r"(?:[a-z0-9][a-z0-9.-]*\.)?s3(?:\.dualstack)?(?:[.-][a-z]{2}(?:-[a-z]+)+-[0-9]+)?\.amazonaws\.com")
# Journal files hold a few megabytes of events. The caps only stop a runaway download.
MAX_JOURNAL_FILE_WIRE_BYTES = 64 * 1024 * 1024
MAX_JOURNAL_FILE_BYTES = 64 * 1024 * 1024
JOURNAL_FILE_CHUNK_BYTES = 1024 * 1024

# The journal issues offsets as UUIDs.
OFFSET_PATTERN = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
DIGITS_PATTERN = re.compile(r"[0-9]+")
REDACTED = "**********"


class WebhooksJournalError(Exception):
    pass


class JournalUnavailableException(WebhooksJournalError):
    """The client credentials token could not be obtained, so the journal can't be used this run."""


class JournalOffsetNotFoundException(WebhooksJournalError):
    """The stored offset has aged out of the journal."""


class StreamUnavailableException(Exception):
    """A stream's records could not be read (for example HTTP 403) while emitting changes."""


class RetryableJournalError(WebhooksJournalError):
    pass


class MissingScopeError(WebhooksJournalError):
    """The app may not subscribe to an object type it can't read on the portal."""


def parse_stream_list(value):
    """
    Accept a JSON list, a JSON-encoded list string, or a comma-separated string,
    since some runners pass every config value as a string.
    """
    if value is None:
        return []
    if isinstance(value, str):
        value = value.strip()
        if value.startswith("["):
            value = json.loads(value)
        else:
            value = value.split(",")
    return [str(stream).strip() for stream in value if str(stream).strip()]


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
    upserted_ids = attr.ib(default=attr.Factory(list))
    deleted_ids = attr.ib(default=attr.Factory(list))
    # {id: when its last change occurred, or None when that is unknown}
    occurred_at = attr.ib(default=attr.Factory(dict), cmp=False, repr=False)


_EARLIEST = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)


def parse_occurred_at(value):
    """An occurredAt (ISO 8601, or epoch milliseconds) as a UTC datetime, or None."""
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        if isinstance(value, (int, float)) or (isinstance(value, str) and value.isdigit()):
            return datetime.datetime.fromtimestamp(int(value) / 1000.0, datetime.timezone.utc)
        return utils.strptime_to_utc(value)
    except (ValueError, OverflowError, TypeError):
        return None


def _changed_object(event):
    """(action, object type id, object id) of the record the event changed, or None."""
    action = event.get("action") if isinstance(event, dict) else None
    if action in OBJECT_ACTIONS:
        type_key, id_key = "objectTypeId", "objectId"
    elif action in ASSOCIATION_ACTIONS:
        # Each direction of an association is its own event, keyed by its from object.
        type_key, id_key = "fromObjectTypeId", "fromObjectId"
    else:
        return None
    if type_key not in event or not is_digits(event.get(id_key)):
        return None
    return action, event[type_key], str(event[id_key])


def _emits_association(associated_object_type_ids, object_type_id, to_object_type_id):
    if object_type_id not in associated_object_type_ids:
        return False
    emitted = associated_object_type_ids[object_type_id]
    return emitted is None or to_object_type_id in emitted


def collapse_events(events, object_type_ids, portal_id, associated_object_type_ids=None):
    """
    Reduce journal events to one change per (objectTypeId, objectId): the action
    that occurred last wins. An association change re-reads the from record when
    its stream emits associations of the to type ({object_type_id: types, or None
    for any}), unless the record was deleted. Returns ({object_type_id: ObjectChanges},
    {object_type_id: newest occurredAt}, {bucket: count}) so the caller can log
    every event it did not act on.
    """
    associated_object_type_ids = associated_object_type_ids or {}
    counts = {"hydrate": 0, "delete": 0, "association": 0, "other_object_type": 0, "other_portal": 0,
              "unrecognized": 0}
    timed = []
    for event in events:
        changed = _changed_object(event)
        if changed is None:
            counts["unrecognized"] += 1
            continue
        action, object_type_id, object_id = changed
        if str(event.get("portalId")) != str(portal_id):
            counts["other_portal"] += 1
            continue
        if action in ASSOCIATION_ACTIONS:
            routed = _emits_association(associated_object_type_ids, object_type_id, event.get("toObjectTypeId"))
        else:
            routed = object_type_id in object_type_ids
        if not routed:
            counts["other_object_type"] += 1
            continue
        if action in ASSOCIATION_ACTIONS:
            counts["association"] += 1
        else:
            counts["hydrate" if action in HYDRATE_ACTIONS else "delete"] += 1
        timed.append((parse_occurred_at(event.get("occurredAt")) or _EARLIEST, action, object_type_id, object_id))

    # Events within a chunk are not in occurredAt order. The sort is stable, so
    # events that occurred at the same time keep their order in the files.
    timed.sort(key=lambda item: item[0])
    last_change = {}
    latest = {}
    for occurred_at, action, object_type_id, object_id in timed:
        if occurred_at is not _EARLIEST:
            latest[object_type_id] = occurred_at
        key = (object_type_id, object_id)
        # Deleting a record removes its associations, which doesn't bring it back.
        if action in ASSOCIATION_ACTIONS and last_change.get(key, (None,))[0] == "DELETE":
            continue
        # Re-inserting keeps the dict ordered by each object's most recent event.
        last_change.pop(key, None)
        last_change[key] = (action, None if occurred_at is _EARLIEST else occurred_at)

    changes = {}
    for (object_type_id, object_id), (action, occurred_at) in last_change.items():
        object_changes = changes.setdefault(object_type_id, ObjectChanges())
        if action == "DELETE":
            object_changes.deleted_ids.append(object_id)
        else:
            object_changes.upserted_ids.append(object_id)
        object_changes.occurred_at[object_id] = occurred_at
    return changes, latest, counts


_retry = backoff.on_exception(backoff.constant,
                              (requests.exceptions.RequestException, RetryableJournalError),
                              max_tries=5,
                              jitter=None,
                              interval=10)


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
            error = RetryableJournalError(self.redact("{} failed: {}".format(description, exc)))
        raise error

    def _raise_for_retryable(self, response, description):
        if response.status_code == 429 or response.status_code >= 500:
            raise RetryableJournalError(self.redact("{} returned HTTP {}".format(
                description, response.status_code)))

    def _error(self, description, response):
        return WebhooksJournalError(self.redact("{} failed: HTTP {} {}".format(
            description, response.status_code, response.text)))

    def _body(self, response, description):
        try:
            body = response.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise WebhooksJournalError(self.redact("{} returned a body that is not a JSON object".format(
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
        }, timeout=self.timeout)
        self._raise_for_retryable(response, description)
        return response

    def _token(self):
        if self._access_token and datetime.datetime.utcnow() < self._token_expires:
            return self._access_token
        failure = None
        response = None
        try:
            response = self._request_token()
        except RetryableJournalError as exc:
            failure = str(exc)
        if failure is None and response.status_code != 200:
            failure = "HTTP {} {}".format(response.status_code, response.text)
        body = None
        if failure is None:
            try:
                body = response.json()
            except ValueError:
                body = None
            if not (isinstance(body, dict) and isinstance(body.get("access_token"), str)
                    and body["access_token"]
                    and isinstance(body.get("expires_in"), (int, float))
                    and not isinstance(body.get("expires_in"), bool)):
                failure = "the response has no usable access_token and expires_in"
        if failure is not None:
            raise JournalUnavailableException(self.redact(
                "Could not get a Webhooks Journal client credentials token: {}".format(failure)))
        self._access_token = body["access_token"]
        self._token_expires = (datetime.datetime.utcnow() +
                               datetime.timedelta(seconds=body["expires_in"] - 60))
        return self._access_token

    def check_available(self):
        self._token()

    def _send(self, method, url, **kwargs):
        description = "{} {}".format(method, url)
        headers = {"Authorization": "Bearer {}".format(self._token())}
        response = self._call(description, self.session.request, method, url, headers=headers,
                              timeout=self.timeout, **kwargs)
        self._raise_for_retryable(response, description)
        return response

    @staticmethod
    def _subscription_url(subscription_id):
        return "{}/{}".format(SUBSCRIPTIONS_URL, _path_segment(subscription_id))

    def upsert_subscription(self, object_type_id):
        """Create or replace this portal's subscription for the object type and return it."""
        # No property filter means UPDATE events fire for a change to any property.
        # Without the sensitive flag, an update to only sensitive properties
        # produces no event, while polling still returns the record. Only the
        # names of those properties are delivered, never their values.
        body = {
            "subscriptionType": SUBSCRIPTION_TYPE,
            "objectTypeId": object_type_id,
            "portalId": self.portal_id,
            "actions": OBJECT_ACTIONS,
            "includeSensitivePropertiesChanged": True,
        }
        return self._upsert(body, "Creating the {} subscription".format(object_type_id))

    def upsert_association_subscription(self, object_type_id, associated_object_type_ids):
        """
        Create or replace this portal's association subscription for the object type,
        for the given associated types or, when None, every type, and return it.
        """
        body = {
            "subscriptionType": ASSOCIATION_SUBSCRIPTION_TYPE,
            "objectTypeId": object_type_id,
            "portalId": self.portal_id,
            "actions": ASSOCIATION_ACTIONS,
        }
        description = "Creating the {} association subscription".format(object_type_id)
        if associated_object_type_ids is None:
            return self._upsert(body, description)
        try:
            return self._upsert(dict(body, associatedObjectTypeIds=list(associated_object_type_ids)), description)
        except MissingScopeError as exc:
            # Polling can't read associations of a type the app can't read either.
            # Leaving the field out matches every type, and replaces an earlier list.
            LOGGER.info("Webhooks Journal: subscribing to %s association changes of every type: %s",
                        object_type_id, exc)
        return self._upsert(body, description)

    @_retry
    def _upsert(self, body, description):
        response = self._send("POST", SUBSCRIPTIONS_URL, json=body)
        if response.status_code == 400 and _is_missing_scope(response):
            raise MissingScopeError(self.redact("{} failed: HTTP 400 {}".format(description, response.text)))
        if response.status_code not in (200, 201):
            raise self._error(description, response)
        subscription = self._body(response, description)
        if not is_digits(subscription.get("id")):
            raise WebhooksJournalError(self.redact("{} returned no usable id: {}".format(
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
            raise WebhooksJournalError("{} returned no currentOffset".format(description))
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
            raise RetryableJournalError(self.redact(
                "{} returned errors: {}".format(description, body["errors"])))
        entries = body.get("results", [])
        if not isinstance(entries, list) or not all(
                isinstance(entry, dict) and "url" in entry and "currentOffset" in entry
                for entry in entries):
            raise WebhooksJournalError("{} returned entries without a url and currentOffset".format(
                description))
        if not entries and offset is not None:
            self._check_nothing_after(offset)
        return entries

    def _check_nothing_after(self, offset):
        """
        Batch next answers an aged-out offset with the same empty page as being
        caught up, so ask the single next endpoint, which tells them apart.
        """
        description = "Reading the journal entry after the stored offset"
        url = "{}/offset/{}/next".format(JOURNAL_URL, _path_segment(offset))
        response = self._send("GET", url, params={"installPortalId": self.portal_id})
        if response.status_code == 404:
            raise JournalOffsetNotFoundException(self.redact(
                "Journal offset {} is no longer in the journal".format(offset)))
        if response.status_code == 200:
            raise RetryableJournalError(
                "The journal returned no entries after the stored offset, but has one")
        if response.status_code != 204:
            raise self._error(description, response)

    @_retry
    def download_entry(self, url):
        """The journal file at a presigned URL, fetched without the app's token."""
        description = "Journal file download from {}".format(url)
        if not _is_journal_file_url(url):
            raise WebhooksJournalError(self.redact(
                "{} refused: not an https URL on the journal file host".format(description)))
        response = self._call(description, self.session.get, url, timeout=self.timeout,
                              allow_redirects=False, stream=True)
        try:
            return self._read_journal_file(response, description)
        finally:
            response.close()

    def _read_journal_file(self, response, description):
        if 300 <= response.status_code < 400:
            raise WebhooksJournalError(self.redact("{} was redirected (HTTP {})".format(
                description, response.status_code)))
        self._raise_for_retryable(response, description)
        # The body of a failed download can echo the signature, so it is left out.
        if response.status_code != 200:
            raise WebhooksJournalError(self.redact("{} failed: HTTP {}".format(
                description, response.status_code)))
        too_large = WebhooksJournalError(self.redact("{} is larger than {} bytes".format(
            description, MAX_JOURNAL_FILE_BYTES)))
        length = response.headers.get("Content-Length")
        if is_digits(length) and int(length) > MAX_JOURNAL_FILE_WIRE_BYTES:
            raise too_large
        content = bytearray()
        chunks = response.iter_content(chunk_size=JOURNAL_FILE_CHUNK_BYTES)
        while True:
            chunk = self._call(description, next, chunks, None)
            if chunk is None:
                break
            content.extend(chunk)
            if len(content) > MAX_JOURNAL_FILE_BYTES or _wire_bytes(response) > MAX_JOURNAL_FILE_WIRE_BYTES:
                raise too_large
        try:
            body = json.loads(bytes(content))
        except ValueError:
            body = None
        if not isinstance(body, dict):
            raise WebhooksJournalError(self.redact("{} is not a JSON object".format(description)))
        return body


def _is_missing_scope(response):
    try:
        body = response.json()
    except ValueError:
        return False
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
    # (STATE, ObjectChanges, bookmark_ceiling) -> STATE: turns changes into records. The
    # ceiling is the newest occurredAt among the consumed events of the stream's object type.
    # Hydrates the changed ids and emits them today; may raise StreamUnavailableException.
    emit = attr.ib()
    # The keys polling reads the stream's bookmark from, in the order it tries them.
    bookmark_keys = attr.ib(default=())
    # The associated object types whose association changes alter the stream's
    # emitted records: () when it emits no associations, None for any type.
    associated_object_type_ids = attr.ib(default=())


def _has_associations(stream):
    return stream.associated_object_type_ids is None or len(stream.associated_object_type_ids) > 0


def _journal_state(STATE, portal_id):
    journal_state = STATE.get(STATE_KEY)
    if not journal_state or journal_state.get("portal_id") != portal_id:
        if journal_state:
            LOGGER.warning("Webhooks Journal state belongs to portal %s, not %s; starting over",
                           journal_state.get("portal_id"), portal_id)
        journal_state = {"portal_id": portal_id}
        STATE[STATE_KEY] = journal_state
        # A backfill only counts together with the offset pinned before it.
        _unmark_all(STATE)
    return journal_state


def _is_backfilled(STATE, stream_id):
    return singer.get_bookmark(STATE, stream_id, BACKFILLED_KEY) is True


def _mark(STATE, stream_id):
    singer.write_bookmark(STATE, stream_id, BACKFILLED_KEY, True)


def _unmark(STATE, stream_id):
    bookmark = STATE.get("bookmarks", {}).get(stream_id)
    if isinstance(bookmark, dict):
        bookmark.pop(BACKFILLED_KEY, None)


def _unmark_all(STATE, keep=()):
    for stream_id, bookmark in STATE.get("bookmarks", {}).items():
        if stream_id not in keep and isinstance(bookmark, dict):
            bookmark.pop(BACKFILLED_KEY, None)


def _parse_time(value):
    try:
        return utils.strptime_to_utc(value) if isinstance(value, str) else None
    except (ValueError, OverflowError, TypeError):
        return None


def _rewind(STATE, stream, verified_at):
    """
    Move the stream's bookmark back to before its subscription was last known to
    be right, so the poll that follows covers every change it may have dropped.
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
        current = _parse_time(bookmark[key])
        if current is None or current > target:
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


def _subscriptions(STATE, client, kind):
    # Only the id and when it was last seen right are stored: the server is the
    # source of truth for the settings.
    return _journal_state(STATE, client.portal_id).setdefault(kind.state_key, {})


def has_subscriptions(STATE):
    journal_state = STATE.get(STATE_KEY)
    return isinstance(journal_state, dict) and any(
        journal_state.get(kind.state_key) for kind in SUBSCRIPTION_KINDS)


def _stored(subscriptions, object_type_id):
    """
    (id, verified_at) of the stored subscription. The id is None when it is
    missing or not an id the server issues, which counts as no subscription.
    """
    stored = subscriptions.get(object_type_id)
    if not isinstance(stored, dict):
        stored = {"id": stored}
    subscription_id = stored.get("id")
    return (subscription_id if is_digits(subscription_id) else None,
            _parse_time(stored.get(VERIFIED_AT_KEY)))


def _status(subscription):
    # Servers that predate the status field only return subscriptions in use.
    return subscription.get("status") or SUBSCRIPTION_ACTIVE


def _drifted(subscription, portal_id, stream):
    return (subscription.get("subscriptionType") != SUBSCRIPTION_TYPE
            or subscription.get("objectTypeId") != stream.object_type_id
            or str(subscription.get("portalId")) != str(portal_id)
            or set(subscription.get("actions") or []) != set(OBJECT_ACTIONS)
            or bool(subscription.get("properties"))
            or bool(subscription.get("objectIds"))
            or bool(subscription.get("actionOverrides"))
            or subscription.get("includeSensitivePropertiesChanged") is not True)


def _association_drifted(subscription, portal_id, stream):
    wanted = stream.associated_object_type_ids
    # The server stores an empty list as no list. No list matches every type, which
    # covers any list the stream wants: the events of other types are not routed.
    current = subscription.get("associatedObjectTypeIds") or []
    return (subscription.get("subscriptionType") != ASSOCIATION_SUBSCRIPTION_TYPE
            or subscription.get("objectTypeId") != stream.object_type_id
            or str(subscription.get("portalId")) != str(portal_id)
            or set(subscription.get("actions") or []) != set(ASSOCIATION_ACTIONS)
            or bool(subscription.get("objectIds"))
            or bool(subscription.get("actionOverrides"))
            or (bool(current) and (wanted is None or set(current) != set(wanted))))


@attr.s(frozen=True)
class _SubscriptionKind:
    state_key = attr.ib()
    label = attr.ib()
    # (stream) -> whether the stream needs a subscription of this kind
    wanted = attr.ib()
    # (subscription, portal_id, stream) -> whether it is not what the stream needs
    drifted = attr.ib()
    # (client, stream) -> the subscription as written
    upsert = attr.ib()


OBJECT_SUBSCRIPTIONS = _SubscriptionKind(
    "subscriptions", "subscription", lambda stream: True, _drifted,
    lambda client, stream: client.upsert_subscription(stream.object_type_id))
# An association change alone doesn't always change the record's last modified
# time, so polling can miss it, and it is not an OBJECT event.
ASSOCIATION_SUBSCRIPTIONS = _SubscriptionKind(
    ASSOCIATION_SUBSCRIPTIONS_KEY, "association subscription", _has_associations, _association_drifted,
    lambda client, stream: client.upsert_association_subscription(
        stream.object_type_id, stream.associated_object_type_ids))
SUBSCRIPTION_KINDS = (OBJECT_SUBSCRIPTIONS, ASSOCIATION_SUBSCRIPTIONS)


def _set_up_subscription(STATE, client, stream, kind):
    """
    Returns (subscription id, status, whether it was written), where a None
    status means the server didn't say whether a write is in use yet. Writes
    only when the stored subscription is missing, deleted or not what the tap
    needs, because every write drops events until the server applies it.
    """
    subscriptions = _subscriptions(STATE, client, kind)
    object_type_id = stream.object_type_id
    subscription_id, verified_at = _stored(subscriptions, object_type_id)
    if subscription_id is not None:
        checked_at = utils.now()
        current = client.get_subscription(subscription_id)
        if (current is not None and not current.get("deletedAt")
                and not kind.drifted(current, client.portal_id, stream)):
            status = _status(current)
            if status == SUBSCRIPTION_ACTIVE:
                subscriptions[object_type_id] = {"id": subscription_id,
                                                 VERIFIED_AT_KEY: utils.strftime(checked_at)}
            return subscription_id, status, False
        LOGGER.info("Webhooks Journal: %s %s for %s is missing or changed; "
                    "writing it again", kind.label, subscription_id, object_type_id)
        # The bookmark may already be past changes the subscription didn't match.
        _rewind(STATE, stream, verified_at)
    written_at = utils.now()
    written = kind.upsert(client, stream)
    subscriptions[object_type_id] = {"id": written["id"], VERIFIED_AT_KEY: utils.strftime(written_at)}
    return written["id"], written.get("status"), True


def delete_unused_subscriptions(STATE, client, streams, stream_ids_by_type):
    """
    Delete the stored subscriptions that the journal streams of this run don't
    use, so the app stops recording those changes. One that can't be deleted
    stays stored and is tried again next run; this never fails the sync.
    """
    journal_state = STATE.get(STATE_KEY)
    if not isinstance(journal_state, dict):
        return STATE
    deleted_any = False
    for kind in SUBSCRIPTION_KINDS:
        subscriptions = journal_state.get(kind.state_key)
        if not isinstance(subscriptions, dict):
            continue
        if journal_state.get("portal_id") != client.portal_id:
            # None of another portal's subscriptions are read from this run.
            in_use = set()
        else:
            in_use = {stream.object_type_id for stream in streams if kind.wanted(stream)}
        unused = [key for key in subscriptions if key not in in_use]
        deleted_any = deleted_any or bool(unused)
        for object_type_id in unused:
            stream_id = stream_ids_by_type.get(object_type_id)
            if stream_id and kind is OBJECT_SUBSCRIPTIONS:
                # Its changes are no longer read, so it polls again before it can rejoin.
                _unmark(STATE, stream_id)
            subscription_id, _ = _stored(subscriptions, object_type_id)
            if subscription_id is not None:
                try:
                    client.delete_subscription(subscription_id)
                except (WebhooksJournalError, requests.exceptions.RequestException) as exc:
                    LOGGER.warning("Webhooks Journal: could not delete %s %s for %s, which "
                                   "this sync no longer uses; trying again next run: %s",
                                   kind.label, subscription_id, object_type_id, client.redact(exc))
                    continue
                LOGGER.info("Webhooks Journal: deleted %s %s for %s, which this sync "
                            "no longer uses", kind.label, subscription_id, object_type_id)
            del subscriptions[object_type_id]
    if deleted_any:
        singer.write_state(STATE)
    return STATE


def _await_active(client, waiting):
    """
    Poll the subscriptions in `waiting` ({key: (stream, subscription id)})
    together against one deadline. Returns the streams that didn't become ACTIVE.
    """
    if not waiting:
        return []
    waiting = dict(waiting)
    not_active = []
    deadline = time.monotonic() + SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS
    interval = SUBSCRIPTION_POLL_INITIAL_SECONDS
    any_active = False
    while waiting:
        time.sleep(max(min(interval, deadline - time.monotonic()), 0))
        interval = min(interval * 2, SUBSCRIPTION_POLL_MAX_SECONDS)
        for key, (stream, subscription_id) in list(waiting.items()):
            try:
                current = client.get_subscription(subscription_id)
            except (WebhooksJournalError, requests.exceptions.RequestException) as exc:
                LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream.tap_stream_id,
                               client.redact(exc))
                not_active.append(stream)
                del waiting[key]
                continue
            if current is not None and _status(current) == SUBSCRIPTION_ACTIVE:
                any_active = True
                del waiting[key]
        if waiting and time.monotonic() >= deadline:
            for stream, subscription_id in waiting.values():
                LOGGER.warning("Webhooks Journal: polling %s instead: subscription %s is not "
                               "active after %d seconds", stream.tap_stream_id, subscription_id,
                               SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS)
                not_active.append(stream)
            break
    if any_active:
        time.sleep(SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS)
    return not_active


def _pin_latest_offset(STATE, client):
    # Pinned before the backfill polls so that every change made while they run
    # is also in the journal from here on. Overlap only re-emits records.
    pinned_at = utils.now()
    offset = client.latest_offset()
    journal_state = _journal_state(STATE, client.portal_id)
    # A stored None means the journal was empty when pinned: read from the earliest entry.
    journal_state["offset"] = offset
    if offset is None:
        journal_state[CONFIRMED_EMPTY_KEY] = utils.strftime(pinned_at)
    else:
        journal_state.pop(CONFIRMED_EMPTY_KEY, None)
    LOGGER.info("Webhooks Journal: pinned offset %s", client.redact(offset))
    singer.write_state(STATE)
    return STATE


def _backfill(STATE, streams):
    """
    Poll each stream that hasn't been since the offset was pinned. Returns
    (STATE, the streams whose changes can be read from the journal).
    """
    ready = []
    for stream in streams:
        if not _is_backfilled(STATE, stream.tap_stream_id):
            LOGGER.info("Webhooks Journal: polling %s once before reading its changes from the journal",
                        stream.tap_stream_id)
            STATE, polled = _poll(STATE, stream)
            if not polled:
                continue
            _mark(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
        ready.append(stream)
    return STATE, ready


def _read_entries(STATE, client):
    journal_state = _journal_state(STATE, client.portal_id)
    offset = journal_state["offset"]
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
        raise WebhooksJournalError("A journal file's journalEvents is not a list")
    return events


def _not_read_since(changes, object_type_id, read_started):
    """
    The changes without the ids that a read started after the change occurred
    already returned this run, so reading them again would only re-emit them.
    """
    def unread(bucket, object_id):
        started = read_started.get((object_type_id, bucket, object_id))
        occurred_at = changes.occurred_at.get(object_id)
        return started is None or occurred_at is None or started <= occurred_at + CLOCK_SKEW_MARGIN

    upserted = [object_id for object_id in changes.upserted_ids if unread("upserted", object_id)]
    deleted = [object_id for object_id in changes.deleted_ids if unread("deleted", object_id)]
    return ObjectChanges(upserted, deleted,
                         {object_id: changes.occurred_at.get(object_id) for object_id in upserted + deleted})


def _consume(STATE, client, streams):
    streams_by_type = {stream.object_type_id: stream for stream in streams}
    # {(object type, bucket, id): when the last read of it started}, for this run only.
    read_started = {}
    while streams_by_type:
        entries = _read_entries(STATE, client)
        if not entries:
            break

        events = []
        for entry in entries:
            events.extend(_journal_events(client.download_entry(entry["url"])))
        associated = {object_type_id: stream.associated_object_type_ids
                      for object_type_id, stream in streams_by_type.items() if _has_associations(stream)}
        changes, latest, counts = collapse_events(events, set(streams_by_type), client.portal_id, associated)
        LOGGER.info("Webhooks Journal: %d entries, events by outcome %s", len(entries), counts)
        if counts["other_portal"]:
            raise WebhooksJournalError(
                "The journal returned {} events for a portal other than {}, so nothing from these "
                "entries was emitted".format(counts["other_portal"], client.portal_id))

        for object_type_id, object_changes in changes.items():
            stream = streams_by_type[object_type_id]
            unread = _not_read_since(object_changes, object_type_id, read_started)
            skipped = (len(object_changes.upserted_ids) + len(object_changes.deleted_ids)
                       - len(unread.upserted_ids) - len(unread.deleted_ids))
            if skipped:
                LOGGER.info("Webhooks Journal: %d %s changes were already read this run after they "
                            "occurred", skipped, stream.tap_stream_id)
            if not unread.upserted_ids and not unread.deleted_ids:
                continue
            started = utils.now()
            try:
                STATE = stream.emit(STATE, unread, latest.get(object_type_id))
            except StreamUnavailableException as exc:
                # Polling logs and skips an unreadable stream, so do the same, and
                # poll it from its bookmark next run instead of losing these changes.
                LOGGER.error("Webhooks Journal: skipping %s for this run: %s",
                             stream.tap_stream_id, exc)
                _unmark(STATE, stream.tap_stream_id)
                del streams_by_type[object_type_id]
                continue
            for bucket, object_ids in (("upserted", unread.upserted_ids), ("deleted", unread.deleted_ids)):
                for object_id in object_ids:
                    read_started[(object_type_id, bucket, object_id)] = started

        # Only after the chunk's records are out, so a crash re-reads the chunk.
        journal_state = _journal_state(STATE, client.portal_id)
        journal_state["offset"] = entries[-1]["currentOffset"]
        journal_state.pop(CONFIRMED_EMPTY_KEY, None)
        singer.write_state(STATE)
        if len(entries) < ENTRIES_PER_CHUNK:
            break
    return STATE


def _all_subscriptions(STATE, client):
    journal_state = _journal_state(STATE, client.portal_id)
    return [copy.deepcopy(journal_state.get(kind.state_key)) for kind in SUBSCRIPTION_KINDS]


def _set_up_subscriptions(STATE, client, streams):
    """
    Make sure each of every stream's subscriptions is in use before anything is
    pinned or polled. Returns (STATE, the streams that can read the journal); the
    rest have been polled instead.
    """
    active = []
    waiting = {}
    unconfirmed_since = None
    stored = _all_subscriptions(STATE, client)
    for stream in streams:
        try:
            set_up = [(kind, _set_up_subscription(STATE, client, stream, kind))
                      for kind in SUBSCRIPTION_KINDS if kind.wanted(stream)]
        except (WebhooksJournalError, requests.exceptions.RequestException) as exc:
            LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream.tap_stream_id,
                           client.redact(exc))
            STATE, _ = _poll(STATE, stream)
            continue
        active.append(stream)
        if any(written or status != SUBSCRIPTION_ACTIVE for _, (_, status, written) in set_up):
            # Changes that the subscription in use didn't match never reached the
            # journal, so the stream is polled again once this one is in use. A
            # write that reads ACTIVE straight away still leaves that gap behind
            # it. Written now so a failed run can't forget that.
            _unmark(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
        for kind, (subscription_id, status, _) in set_up:
            if status == SUBSCRIPTION_ACTIVE:
                continue
            if status is None:
                unconfirmed_since = time.monotonic()
            else:
                waiting[(stream.tap_stream_id, kind.state_key)] = (stream, subscription_id)
    if _all_subscriptions(STATE, client) != stored:
        singer.write_state(STATE)

    not_active = {stream.tap_stream_id for stream in _await_active(client, waiting)}
    if unconfirmed_since is not None:
        remaining = unconfirmed_since + UNCONFIRMED_SUBSCRIPTION_WAIT_SECONDS - time.monotonic()
        if remaining > 0:
            LOGGER.info("Webhooks Journal: waiting %d seconds for subscription changes to apply",
                        remaining)
            time.sleep(remaining)
    for stream in active:
        if stream.tap_stream_id in not_active:
            STATE, _ = _poll(STATE, stream)
    active = [stream for stream in active if stream.tap_stream_id not in not_active]
    return STATE, active


def sync(STATE, client, streams):
    """
    Sync the opted-in streams from the journal. A stream whose subscription
    can't be set up, or doesn't become active in time, is polled instead. Call
    client.check_available() first: once this starts, journal errors fail the
    sync like any other API error.
    """
    STATE, active = _set_up_subscriptions(STATE, client, streams)

    # A stream whose events weren't consumed for some offsets has to be polled
    # again before its events can be trusted.
    _unmark_all(STATE, keep={stream.tap_stream_id for stream in active})
    if not active:
        return STATE

    if "offset" not in _journal_state(STATE, client.portal_id):
        STATE = _pin_latest_offset(STATE, client)
    STATE, ready = _backfill(STATE, active)

    try:
        STATE = _consume(STATE, client, ready)
    except JournalOffsetNotFoundException as exc:
        LOGGER.warning("Webhooks Journal: %s. Changes since then may have aged out, so every "
                       "journal stream is polled from its bookmark again.", client.redact(exc))
        _unmark_all(STATE)
        STATE = _pin_latest_offset(STATE, client)
        STATE, _ = _backfill(STATE, active)
    return STATE
