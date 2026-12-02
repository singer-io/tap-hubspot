"""Fakes and builders shared by the Webhooks Journal tests."""

import copy
import datetime
import uuid
from unittest.mock import MagicMock

from tap_hubspot import webhooks_journal
from tap_hubspot.webhooks_journal import JournalStream


def utc(*args):
    return datetime.datetime(*args, tzinfo=datetime.timezone.utc)


def response(status_code, body=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = body
    resp.text = text
    return resp


def off(name):
    """A journal offset, which the journal issues as a UUID."""
    return str(uuid.uuid5(uuid.NAMESPACE_URL, name))


def event(action, object_id, object_type_id="0-1", occurred_at="2026-11-01T10:00:00.000Z"):
    return {"type": "crmObject", "portalId": 123, "action": action, "objectTypeId": object_type_id,
            "objectId": object_id, "occurredAt": occurred_at}


PENDING = "SUBSCRIPTION_UPDATE_PENDING"


def steady_id(object_type_id):
    """The id earlier syncs got for the object type's subscription, e.g. 101 for 0-1."""
    return 100 + int(object_type_id.split("-")[1])


def steady_association_id(object_type_id):
    """The id earlier syncs got for the object type's association subscription, e.g. 201 for 0-1."""
    return 200 + int(object_type_id.split("-")[1])


# Object types whose subscriptions earlier syncs wrote.
STEADY_TYPES = ("0-1", "0-3", "0-5")
STEADY_SUBSCRIPTIONS = {object_type_id: steady_id(object_type_id) for object_type_id in STEADY_TYPES}
VERIFIED_AT = "2026-11-01T09:00:00.000000Z"


def stored(subscriptions, verified_at=VERIFIED_AT):
    """Subscription ids as the state stores them, last verified at verified_at."""
    return {object_type_id: {"id": subscription_id, "verified_at": verified_at}
            for object_type_id, subscription_id in subscriptions.items()}


def journal_bookmark(state):
    """The journal's own entry in the state's bookmarks."""
    return state["bookmarks"][webhooks_journal.BOOKMARK_KEY]


def stored_ids(state, key=webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY):
    return {object_type_id: entry["id"]
            for object_type_id, entry in journal_bookmark(state).get(key, {}).items()}


def journal_state(offset=off("o0"), baseline_polled=(), portal_id=123, subscriptions=STEADY_SUBSCRIPTIONS,
                  association_subscriptions=None, **fields):
    """State after earlier journal syncs: each baseline-polled stream is marked in its bookmarks."""
    journal = dict({"portal_id": portal_id, "offset": offset}, **fields)
    if subscriptions is not None:
        journal[webhooks_journal.OBJECT_SUBSCRIPTIONS_KEY] = stored(subscriptions)
    if association_subscriptions is not None:
        journal[webhooks_journal.ASSOCIATION_SUBSCRIPTIONS_KEY] = stored(association_subscriptions)
    state = {"bookmarks": {webhooks_journal.BOOKMARK_KEY: journal}}
    for stream_id in baseline_polled:
        state["bookmarks"][stream_id] = {webhooks_journal.BASELINE_POLLED_KEY: True}
    return state


def baseline_polled_streams(state):
    return sorted(stream_id for stream_id, bookmark in state.get("bookmarks", {}).items()
                  if bookmark.get(webhooks_journal.BASELINE_POLLED_KEY))


class FakeClient:  # pylint: disable=too-many-instance-attributes
    """
    Records the order of journal calls, replays scripted journal pages and keeps
    subscriptions the way the server does. A pending subscription reads as
    pending `reads_until_active[id]` more times (default 0), then as ACTIVE.
    """

    def __init__(self, log, pages=None, latest=off("latest"), portal_id=123, synced=()):
        self.log = log
        self.pages = list(pages or [])
        self.latest = latest
        self.portal_id = portal_id
        self.failing_subscriptions = set()
        self.failing_association_subscriptions = set()
        self.files = {}
        self.subscriptions = {}
        self.failing_deletes = set()
        self.write_status = "ACTIVE"
        self.reads_until_active = {}
        for object_type_id in synced:
            self.subscription(object_type_id)

    def subscription(self, object_type_id, subscription_id=None, **fields):
        """Put a subscription on the fake server, as the tap would have written it."""
        subscription_id = subscription_id or steady_id(object_type_id)
        self.subscriptions[subscription_id] = dict({
            "id": subscription_id, "subscriptionType": "OBJECT", "objectTypeId": object_type_id,
            "portalId": self.portal_id, "actions": list(webhooks_journal.OBJECT_ACTIONS),
            "properties": [], "objectIds": [], "includeSensitivePropertiesChanged": True,
            "status": "ACTIVE", "deletedAt": None}, **fields)
        return subscription_id

    def association_subscription(self, object_type_id, associated_object_type_ids, subscription_id=None,
                                 **fields):
        """Put an association subscription on the fake server, as the tap would have written it."""
        subscription_id = subscription_id or steady_association_id(object_type_id)
        subscription = {
            "id": subscription_id, "subscriptionType": "ASSOCIATION", "objectTypeId": object_type_id,
            "portalId": self.portal_id, "actions": list(webhooks_journal.ASSOCIATION_ACTIONS),
            "status": "ACTIVE", "deletedAt": None}
        # The server leaves the list out when it matches every type.
        if associated_object_type_ids is not None:
            subscription["associatedObjectTypeIds"] = list(associated_object_type_ids)
        self.subscriptions[subscription_id] = dict(subscription, **fields)
        return subscription_id

    def _id_to_write(self, subscription_type, object_type_id):
        live = [sid for sid, sub in self.subscriptions.items()
                if sub["subscriptionType"] == subscription_type and sub["objectTypeId"] == object_type_id
                and not sub["deletedAt"]]
        return live[0] if live else 1000 + len(self.subscriptions)

    def _written(self, subscription_id):
        written = dict(self.subscriptions[subscription_id])
        if self.write_status is None:
            del written["status"]
        return written

    def write_subscription(self, body, _description):
        object_type_id = body["objectTypeId"]
        if body["subscriptionType"] == "OBJECT":
            self.log.append(("subscribe", object_type_id))
            if object_type_id in self.failing_subscriptions:
                raise webhooks_journal.WebhooksJournalException("HTTP 403")
            subscription_id = self._id_to_write("OBJECT", object_type_id)
            self.subscription(object_type_id, subscription_id, status=self.write_status)
            return self._written(subscription_id)
        associated_object_type_ids = body.get("associatedObjectTypeIds")
        if associated_object_type_ids is not None:
            associated_object_type_ids = tuple(associated_object_type_ids)
        self.log.append(("subscribe_associations", object_type_id, associated_object_type_ids))
        if object_type_id in self.failing_association_subscriptions:
            raise webhooks_journal.WebhooksJournalException("HTTP 400")
        subscription_id = self._id_to_write("ASSOCIATION", object_type_id)
        self.association_subscription(object_type_id, associated_object_type_ids, subscription_id,
                                      status=self.write_status)
        return self._written(subscription_id)

    def get_subscription(self, subscription_id):
        self.log.append(("read_subscription", subscription_id))
        current = self.subscriptions.get(subscription_id)
        if current is None:
            return None
        if current["status"] == PENDING:
            remaining = self.reads_until_active.get(subscription_id, 0)
            if remaining > 0:
                self.reads_until_active[subscription_id] = remaining - 1
            else:
                current["status"] = "ACTIVE"
        result = dict(current)
        if result["status"] is None:
            del result["status"]
        return result

    def delete_subscription(self, subscription_id):
        self.log.append(("delete_subscription", subscription_id))
        if subscription_id in self.failing_deletes:
            raise webhooks_journal.WebhooksJournalException("HTTP 500")
        self.subscriptions.pop(subscription_id, None)

    def check_available(self):
        self.log.append(("check_available",))

    def redact(self, message):
        return webhooks_journal.redact(message)

    def latest_offset(self):
        self.log.append(("latest",))
        return self.latest

    def entries_after(self, offset, _count=webhooks_journal.ENTRIES_PER_CHUNK):
        self.log.append(("entries_after", offset))
        page = self.pages.pop(0) if self.pages else []
        if isinstance(page, Exception):
            raise page
        return page

    def download_entry(self, url):
        return self.files[url]


def steady_client(log, **kwargs):
    """A client whose server has the subscriptions that journal_state() stores."""
    return FakeClient(log, synced=STEADY_TYPES, **kwargs)


# Where a fake stream's poll keeps its page offset, which restarting the poll drops.
PAGE_OFFSET_KEY = "offset"


def fake_stream(log, stream_id, object_type_id, emit=None, poll_error=None, bookmark_keys=("updatedAt",),
                polled_bookmarks=None, associated=(), poll=None):
    def default_poll(state):
        log.append(("poll", stream_id))
        if polled_bookmarks is not None:
            polled_bookmarks.append(copy.deepcopy(state.get("bookmarks", {}).get(stream_id)))
        if poll_error:
            raise poll_error
        return state

    def restart_poll(state):
        bookmark = state.get("bookmarks", {}).get(stream_id)
        if isinstance(bookmark, dict):
            bookmark.pop(PAGE_OFFSET_KEY, None)
        return state

    def default_emit(state, changes, ceiling):
        log.append(("emit", stream_id, changes, ceiling, journal_bookmark(state).get("offset")))
        return state

    return JournalStream(stream_id, object_type_id, poll or default_poll, restart_poll, emit or default_emit, bookmark_keys,
                         associated)


def entry(offset, url):
    return {"url": url, "currentOffset": offset, "expiresAt": "2026-11-01T11:00:00Z"}


def association_event(action, from_id, from_type, to_id, to_type, occurred_at="2026-11-01T10:00:00.000Z",
                      association_type_id=1):
    return {"type": "association", "portalId": 123, "action": action, "fromObjectTypeId": from_type,
            "fromObjectId": from_id, "toObjectTypeId": to_type, "toObjectId": to_id,
            "associationTypeId": association_type_id, "associationCategory": "HUBSPOT_DEFINED",
            "isPrimary": False, "occurredAt": occurred_at}


def real_client():
    client = webhooks_journal.WebhooksJournalClient("client-id", "secret", "123", 30)
    client.session = MagicMock()
    client.session.post.return_value = response(200, {"access_token": "cc-token", "expires_in": 1800})
    return client
