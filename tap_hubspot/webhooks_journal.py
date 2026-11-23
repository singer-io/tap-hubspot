"""
Webhooks Journal support for the CRM object streams.

The journal only tells the tap which records changed. Records are still read
through each stream's existing endpoints, so a stream in journal mode emits
the same records, schema and bookmarks as polling does.

This module knows nothing about CRM endpoints: the tap hands it one
JournalStream per opted-in stream, carrying the stream's polling sync and the
function that turns collapsed changes into emitted records.
"""
import datetime
import json
import re
import time

import attr
import backoff
import requests
import singer
from singer import utils

LOGGER = singer.get_logger()

BASE_URL = "https://api.hubapi.com"
# 2027-03-beta is the first version that answers an aged-out offset with a 404
# JOURNAL_NOT_FOUND. Earlier versions return an empty page instead, which looks
# the same as being caught up and would silently skip changes.
API_VERSION = "2027-03-beta"
JOURNAL_URL = "{}/webhooks-journal/journal/{}".format(BASE_URL, API_VERSION)
SUBSCRIPTIONS_URL = "{}/webhooks-journal/subscriptions/{}".format(BASE_URL, API_VERSION)
TOKEN_URL = BASE_URL + "/oauth/2026-03/token"
SCOPES = ("developer.webhooks_journal.read developer.webhooks_journal.subscriptions.read "
          "developer.webhooks_journal.subscriptions.write")

ENTRIES_PER_CHUNK = 100
OBJECT_ACTIONS = ["CREATE", "UPDATE", "DELETE", "MERGE", "RESTORE"]
HYDRATE_ACTIONS = {"CREATE", "UPDATE", "RESTORE", "MERGE"}
STATE_KEY = "webhooks_journal"
# Kept in each stream's bookmarks, so resetting a table also makes it poll again.
BACKFILLED_KEY = "webhooks_journal_backfilled"
CONFIRMED_EMPTY_KEY = "confirmed_empty_at"

JOURNAL_RETENTION = datetime.timedelta(days=3)
# Allows for clock skew and the time between checking and reading.
EMPTY_JOURNAL_SAFETY_MARGIN = datetime.timedelta(hours=12)

SUBSCRIPTION_TYPE = "OBJECT"
SUBSCRIPTION_ACTIVE = "ACTIVE"
# A new or changed subscription drops (not delays) matching events until the
# server reports it ACTIVE, so the tap waits for that before pinning or polling.
SUBSCRIPTION_POLL_INITIAL_SECONDS = 2
SUBSCRIPTION_POLL_MAX_SECONDS = 10
SUBSCRIPTION_ACTIVATION_TIMEOUT_SECONDS = 180
# Some matching hosts apply a change a few seconds after the status turns ACTIVE.
SUBSCRIPTION_ACTIVATION_MARGIN_SECONDS = 10
# Servers that don't report a status get a fixed wait after a write instead.
UNCONFIRMED_SUBSCRIPTION_WAIT_SECONDS = 60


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


@attr.s
class ObjectChanges:
    upserted_ids = attr.ib(default=attr.Factory(list))
    deleted_ids = attr.ib(default=attr.Factory(list))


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


def collapse_events(events, object_type_ids):
    """
    Reduce journal events to one change per (objectTypeId, objectId): the action
    that occurred last wins. Returns ({object_type_id: ObjectChanges},
    {object_type_id: newest occurredAt}, {bucket: count}) so the caller can log
    every event it did not act on.
    """
    counts = {"hydrate": 0, "delete": 0, "other_object_type": 0, "unrecognized": 0}
    timed = []
    for event in events:
        action = event.get("action") if isinstance(event, dict) else None
        if action not in OBJECT_ACTIONS or "objectId" not in event or "objectTypeId" not in event:
            counts["unrecognized"] += 1
            continue
        if event["objectTypeId"] not in object_type_ids:
            counts["other_object_type"] += 1
            continue
        counts["hydrate" if action in HYDRATE_ACTIONS else "delete"] += 1
        timed.append((parse_occurred_at(event.get("occurredAt")) or _EARLIEST, event))

    # Events within a chunk are not in occurredAt order. The sort is stable, so
    # events that occurred at the same time keep their order in the files.
    timed.sort(key=lambda item: item[0])
    last_action = {}
    latest = {}
    for occurred_at, event in timed:
        key = (event["objectTypeId"], str(event["objectId"]))
        # Re-inserting keeps the dict ordered by each object's most recent event.
        last_action.pop(key, None)
        last_action[key] = event["action"]
        if occurred_at is not _EARLIEST:
            latest[event["objectTypeId"]] = occurred_at

    changes = {}
    for (object_type_id, object_id), action in last_action.items():
        object_changes = changes.setdefault(object_type_id, ObjectChanges())
        if action == "DELETE":
            object_changes.deleted_ids.append(object_id)
        else:
            object_changes.upserted_ids.append(object_id)
    return changes, latest, counts


def _redact_url(url):
    # Journal file URLs are presigned: the query string is a credential.
    return url.split("?", 1)[0]


def _redact_query_strings(message):
    return re.sub(r"\?[^\s'\")]*", "?<redacted>", message)


def _raise_for_retryable(response, description):
    if response.status_code == 429 or response.status_code >= 500:
        raise RetryableJournalError("{} returned HTTP {}".format(description, response.status_code))


_retry = backoff.on_exception(backoff.constant,
                              (requests.exceptions.RequestException, RetryableJournalError),
                              max_tries=5,
                              jitter=None,
                              interval=10)


class WebhooksJournalClient:
    """
    The journal and subscription APIs authenticate as the app with a client
    credentials token, separate from the OAuth token used for CRM reads.
    """

    def __init__(self, client_id, client_secret, portal_id, timeout):
        self.client_id = client_id
        self.client_secret = client_secret
        self.portal_id = int(portal_id)
        self.timeout = timeout
        self.session = requests.Session()
        self._access_token = None
        self._token_expires = None

    @_retry
    def _request_token(self):
        response = self.session.post(TOKEN_URL, data={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": SCOPES,
        }, timeout=self.timeout)
        _raise_for_retryable(response, "Client credentials token request")
        return response

    def _token(self):
        if self._access_token and datetime.datetime.utcnow() < self._token_expires:
            return self._access_token
        try:
            response = self._request_token()
        except (requests.exceptions.RequestException, RetryableJournalError) as exc:
            raise JournalUnavailableException(
                "Could not get a Webhooks Journal client credentials token: {}".format(exc)
            ) from exc
        if response.status_code != 200:
            raise JournalUnavailableException(
                "Could not get a Webhooks Journal client credentials token: HTTP {} {}".format(
                    response.status_code, response.text))
        body = response.json()
        self._access_token = body["access_token"]
        self._token_expires = (datetime.datetime.utcnow() +
                               datetime.timedelta(seconds=body["expires_in"] - 60))
        return self._access_token

    def check_available(self):
        self._token()

    def _send(self, method, url, **kwargs):
        headers = {"Authorization": "Bearer {}".format(self._token())}
        response = self.session.request(method, url, headers=headers, timeout=self.timeout,
                                        **kwargs)
        _raise_for_retryable(response, "{} {}".format(method, url))
        return response

    @_retry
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
        response = self._send("POST", SUBSCRIPTIONS_URL, json=body)
        if response.status_code not in (200, 201):
            raise WebhooksJournalError("Creating the {} subscription failed: HTTP {} {}".format(
                object_type_id, response.status_code, response.text))
        subscription = response.json()
        if not isinstance(subscription, dict) or subscription.get("id") is None:
            raise WebhooksJournalError("Creating the {} subscription returned no id: {}".format(
                object_type_id, response.text))
        return subscription

    @_retry
    def get_subscription(self, subscription_id):
        """The subscription, or None when it doesn't exist."""
        response = self._send("GET", "{}/{}".format(SUBSCRIPTIONS_URL, subscription_id))
        if response.status_code == 404:
            return None
        if response.status_code != 200:
            raise WebhooksJournalError("Reading subscription {} failed: HTTP {} {}".format(
                subscription_id, response.status_code, response.text))
        return response.json()

    @_retry
    def latest_offset(self):
        """The offset of the newest entry for this portal, or None when the journal is empty."""
        response = self._send("GET", JOURNAL_URL + "/latest",
                              params={"installPortalId": self.portal_id})
        if response.status_code == 204:
            return None
        if response.status_code != 200:
            raise WebhooksJournalError("Reading the latest journal offset failed: HTTP {} {}"
                                       .format(response.status_code, response.text))
        return response.json()["currentOffset"]

    @_retry
    def entries_after(self, offset, count=ENTRIES_PER_CHUNK):
        """Up to `count` entries after `offset`, or the earliest entries when `offset` is None."""
        if offset is None:
            url = "{}/batch/earliest/{}".format(JOURNAL_URL, count)
        else:
            url = "{}/batch/{}/next/{}".format(JOURNAL_URL, offset, count)
        response = self._send("GET", url, params={"installPortalId": self.portal_id})
        # Whatever the 404 says, the offset can't be read from, and polling again is always safe.
        if response.status_code == 404 and offset is not None:
            raise JournalOffsetNotFoundException(
                "Journal offset {} is no longer in the journal".format(offset))
        if response.status_code != 200:
            raise WebhooksJournalError("Reading the journal failed: HTTP {} {}".format(
                response.status_code, response.text))
        body = response.json()
        # A failed entry can't be skipped without losing its events, so retry the page.
        if body.get("errors"):
            raise RetryableJournalError(
                "Reading the journal returned errors: {}".format(body["errors"]))
        return body.get("results", [])

    @_retry
    def download_entry(self, url):
        try:
            response = self.session.get(url, timeout=self.timeout)
        except requests.exceptions.RequestException as exc:
            # requests puts the presigned URL in its messages, which backoff and the
            # failed sync would log, so raise without it (and without the original).
            raise RetryableJournalError("Journal file download from {} failed: {}".format(
                _redact_url(url), _redact_query_strings(str(exc)))) from None
        _raise_for_retryable(response, "Journal file download from {}".format(_redact_url(url)))
        if response.status_code != 200:
            raise WebhooksJournalError("Journal file download from {} failed: HTTP {}".format(
                _redact_url(url), response.status_code))
        return response.json()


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
    STATE.get("bookmarks", {}).get(stream_id, {}).pop(BACKFILLED_KEY, None)


def _unmark_all(STATE, keep=()):
    for stream_id, bookmark in STATE.get("bookmarks", {}).items():
        if stream_id not in keep and isinstance(bookmark, dict):
            bookmark.pop(BACKFILLED_KEY, None)


def _poll(STATE, stream):
    """Returns (STATE, whether the stream could be read)."""
    try:
        return stream.poll(STATE), True
    except StreamUnavailableException as exc:
        # Polling logs and skips an unreadable stream, so do the same.
        LOGGER.error("Webhooks Journal: skipping %s for this run: %s", stream.tap_stream_id, exc)
        return STATE, False


def _subscriptions(STATE, client):
    # Only the id is stored: the server is the source of truth for the settings.
    # State from before subscriptions were stored has none, so each is written once.
    return _journal_state(STATE, client.portal_id).setdefault("subscriptions", {})


def _status(subscription):
    # Servers that predate the status field only return subscriptions in use.
    return subscription.get("status") or SUBSCRIPTION_ACTIVE


def _drifted(subscription, portal_id, object_type_id):
    return (subscription.get("subscriptionType") != SUBSCRIPTION_TYPE
            or subscription.get("objectTypeId") != object_type_id
            or str(subscription.get("portalId")) != str(portal_id)
            or set(subscription.get("actions") or []) != set(OBJECT_ACTIONS)
            or bool(subscription.get("properties"))
            or bool(subscription.get("objectIds"))
            or bool(subscription.get("actionOverrides"))
            or subscription.get("includeSensitivePropertiesChanged") is not True)


def _set_up_subscription(STATE, client, object_type_id):
    """
    Returns (subscription id, status, whether it was written), where a None
    status means the server didn't say whether a write is in use yet. Writes
    only when the stored subscription is missing, deleted or not what the tap
    needs, because every write drops events until the server applies it.
    """
    subscriptions = _subscriptions(STATE, client)
    subscription_id = subscriptions.get(object_type_id)
    if subscription_id is not None:
        current = client.get_subscription(subscription_id)
        if (current is not None and not current.get("deletedAt")
                and not _drifted(current, client.portal_id, object_type_id)):
            return subscription_id, _status(current), False
        LOGGER.info("Webhooks Journal: subscription %s for %s is missing or changed; "
                    "writing it again", subscription_id, object_type_id)
    written = client.upsert_subscription(object_type_id)
    subscriptions[object_type_id] = written["id"]
    return written["id"], written.get("status"), True


def _await_active(client, waiting):
    """
    Poll the subscriptions in `waiting` ({tap_stream_id: (stream, subscription id)})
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
        for stream_id, (stream, subscription_id) in list(waiting.items()):
            try:
                current = client.get_subscription(subscription_id)
            except (WebhooksJournalError, requests.exceptions.RequestException) as exc:
                LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream_id, exc)
                not_active.append(stream)
                del waiting[stream_id]
                continue
            if current is not None and _status(current) == SUBSCRIPTION_ACTIVE:
                any_active = True
                del waiting[stream_id]
        if waiting and time.monotonic() >= deadline:
            for stream_id, (stream, subscription_id) in waiting.items():
                LOGGER.warning("Webhooks Journal: polling %s instead: subscription %s is not "
                               "active after %d seconds", stream_id, subscription_id,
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
    LOGGER.info("Webhooks Journal: pinned offset %s", offset)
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
    if journal_state["offset"] is not None:
        return client.entries_after(journal_state["offset"])

    # Reading from the earliest entry can't tell that entries added since the
    # journal was last seen empty have aged out, so that is tracked here.
    confirmed_empty_at = journal_state.get(CONFIRMED_EMPTY_KEY)
    read_at = utils.now()
    if (confirmed_empty_at is None or read_at - utils.strptime_to_utc(confirmed_empty_at)
            > JOURNAL_RETENTION - EMPTY_JOURNAL_SAFETY_MARGIN):
        raise JournalOffsetNotFoundException(
            "The journal was last seen empty at {}, so entries added since may be gone".format(
                confirmed_empty_at))
    entries = client.entries_after(None)
    if not entries:
        journal_state[CONFIRMED_EMPTY_KEY] = utils.strftime(read_at)
        singer.write_state(STATE)
    return entries


def _consume(STATE, client, streams):
    streams_by_type = {stream.object_type_id: stream for stream in streams}
    while streams_by_type:
        entries = _read_entries(STATE, client)
        if not entries:
            break

        events = []
        for entry in entries:
            events.extend(client.download_entry(entry["url"]).get("journalEvents", []))
        changes, latest, counts = collapse_events(events, set(streams_by_type))
        LOGGER.info("Webhooks Journal: %d entries, events by outcome %s", len(entries), counts)

        for object_type_id, object_changes in changes.items():
            stream = streams_by_type[object_type_id]
            try:
                STATE = stream.emit(STATE, object_changes, latest.get(object_type_id))
            except StreamUnavailableException as exc:
                # Polling logs and skips an unreadable stream, so do the same, and
                # poll it from its bookmark next run instead of losing these changes.
                LOGGER.error("Webhooks Journal: skipping %s for this run: %s",
                             stream.tap_stream_id, exc)
                _unmark(STATE, stream.tap_stream_id)
                del streams_by_type[object_type_id]

        # Only after the chunk's records are out, so a crash re-reads the chunk.
        journal_state = _journal_state(STATE, client.portal_id)
        journal_state["offset"] = entries[-1]["currentOffset"]
        journal_state.pop(CONFIRMED_EMPTY_KEY, None)
        singer.write_state(STATE)
        if len(entries) < ENTRIES_PER_CHUNK:
            break
    return STATE


def _set_up_subscriptions(STATE, client, streams):
    """
    Make sure every stream's subscription is in use before anything is pinned
    or polled. Returns (STATE, the streams that can read the journal); the rest
    have been polled instead.
    """
    active = []
    waiting = {}
    unconfirmed_since = None
    stored_ids = dict(_subscriptions(STATE, client))
    for stream in streams:
        try:
            subscription_id, status, written = _set_up_subscription(
                STATE, client, stream.object_type_id)
        except (WebhooksJournalError, requests.exceptions.RequestException) as exc:
            LOGGER.warning("Webhooks Journal: polling %s instead: %s", stream.tap_stream_id, exc)
            STATE, _ = _poll(STATE, stream)
            continue
        active.append(stream)
        if written or status != SUBSCRIPTION_ACTIVE:
            # Changes that the subscription in use didn't match never reached the
            # journal, so the stream is polled again once this one is in use. A
            # write that reads ACTIVE straight away still leaves that gap behind
            # it. Written now so a failed run can't forget that.
            _unmark(STATE, stream.tap_stream_id)
            singer.write_state(STATE)
        if status == SUBSCRIPTION_ACTIVE:
            continue
        if status is None:
            unconfirmed_since = time.monotonic()
        else:
            waiting[stream.tap_stream_id] = (stream, subscription_id)
    if _subscriptions(STATE, client) != stored_ids:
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
                       "journal stream is polled from its bookmark again.", exc)
        _unmark_all(STATE)
        STATE = _pin_latest_offset(STATE, client)
        STATE, _ = _backfill(STATE, active)
    return STATE
