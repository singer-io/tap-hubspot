import contextlib
import copy
import datetime
import types
from unittest.mock import MagicMock, patch

import requests

from tap_hubspot.client import Client, default_config
from tap_hubspot.streams import STREAMS
from tap_hubspot.sync import build_stream, get_selected_stream_ids

STRING = {"type": ["null", "string"]}
DATETIME = {"type": ["null", "string"], "format": "date-time"}
INTEGER = {"type": ["null", "integer"]}


def make_config(**overrides):
    """A complete client config (the defaults the tap itself always has), with a fake api_key."""
    config = {**default_config(), "api_key": "test-api-key", "start_date": "2024-01-01T00:00:00Z",
              "select_fields_by_default": True}
    config.update(overrides)
    return config


def make_response(status_code=200, body=b'{}', reason=None):
    """A real Response: unlike a MagicMock, a 4xx/5xx Response is falsy and raises in raise_for_status."""
    response = requests.Response()
    response.status_code = status_code
    response.reason = reason
    response._content = body if isinstance(body, bytes) else body.encode()
    return response


def api_response(payload):
    """What `Client.request` / `Client.post_search_endpoint` return: an object with `.json()`."""
    mock = MagicMock()
    mock.json.return_value = payload
    return mock


def catalog_entry(stream_id, properties, key_properties=("id",), replication_key=None, selected=True,
                  automatic=(), deselected=(), alias=None, table_name=None, parent=None,
                  replication_method="INCREMENTAL"):
    """
    A catalog entry as found in a catalog file. Every property is selected unless it is listed in
    `deselected`; key properties and the replication key are automatic.
    """
    automatic = set(automatic) | set(key_properties) | ({replication_key} if replication_key else set())
    metadata = [{"breadcrumb": [], "metadata": {
        "table-key-properties": list(key_properties), "forced-replication-method": replication_method,
        "selected": selected}}]
    if replication_key:
        metadata[0]["metadata"]["valid-replication-keys"] = [replication_key]
    if parent:
        metadata[0]["metadata"]["parent-tap-stream-id"] = parent
    for name in properties:
        if name in automatic:
            metadata.append({"breadcrumb": ["properties", name], "metadata": {"inclusion": "automatic"}})
        else:
            metadata.append({"breadcrumb": ["properties", name],
                             "metadata": {"inclusion": "available", "selected": name not in deselected}})
    entry = {"stream": stream_id, "tap_stream_id": stream_id, "stream_alias": alias,
             "schema": {"type": "object", "properties": copy.deepcopy(properties)}, "metadata": metadata}
    if table_name:
        entry["table_name"] = table_name
    return entry


class Recorder:
    """Collects the Singer messages a stream writes."""

    def __init__(self):
        self.records = []      # (stream, record)
        self.schemas = []      # (stream, key_properties, bookmark_properties, stream_alias)
        self.states = []       # deep copies
        self.events = []       # ordered: "record" | "state" | "schema"

    def write_record(self, stream, record, stream_alias=None, time_extracted=None):  # pylint: disable=unused-argument
        self.events.append("record")
        self.records.append((stream_alias or stream, record))

    def write_schema(self, stream, schema, key_properties, bookmark_properties=None, stream_alias=None):  # pylint: disable=unused-argument
        self.events.append("schema")
        self.schemas.append((stream, list(key_properties), bookmark_properties, stream_alias))

    def write_state(self, state):
        self.events.append("state")
        self.states.append(copy.deepcopy(state))

    def of(self, stream):
        return [record for name, record in self.records if name == stream]

    def count(self, stream):
        return len(self.of(stream))


@contextlib.contextmanager
def capture_singer():
    recorder = Recorder()
    with patch("singer.write_record", side_effect=recorder.write_record), \
            patch("singer.write_schema", side_effect=recorder.write_schema), \
            patch("singer.write_state", side_effect=recorder.write_state):
        yield recorder


@contextlib.contextmanager
def fake_api(request=None, post=None):
    """Replace the HTTP-level client methods. `request` / `post` are side effects (list, callable or exception)."""
    with patch.object(Client, "request", side_effect=request) as mock_request, \
            patch.object(Client, "post_search_endpoint", side_effect=post) as mock_post:
        yield mock_request, mock_post


@contextlib.contextmanager
def fake_schemas(*entries):
    """`load_schema` returns the schema of the given catalog entries (so no properties API call is made)."""
    schemas = {entry["tap_stream_id"]: entry["schema"] for entry in entries}
    with patch("tap_hubspot.streams.abstracts.load_schema",
               side_effect=lambda stream_id, client=None: copy.deepcopy(schemas[stream_id])):
        yield


def run_stream(stream_id, state, *entries, config=None, selected_ids=None):
    """
    Build the stream exactly like `sync.do_sync` does (children attached when selected in the catalog)
    and sync it. Returns the new state.
    """
    catalog = {"streams": list(entries)}
    client = Client(config if config is not None else make_config())
    selected = get_selected_stream_ids(catalog) if selected_ids is None else set(selected_ids)
    stream = build_stream(client, STREAMS[stream_id], catalog, selected)
    return stream.sync(state)


NOW = datetime.datetime(2024, 6, 1, 12, 0, 0, tzinfo=datetime.timezone.utc)


@contextlib.contextmanager
def frozen_now(now=NOW):
    """`singer.utils.now()` (sync start time, `time_extracted`) returns a fixed instant."""
    with patch("singer.utils.now", return_value=now):
        yield now


@contextlib.contextmanager
def frozen_utcnow(now=NOW):
    """`datetime.datetime.utcnow()` as used by the windowed streams is fixed too."""
    class FrozenDatetime(datetime.datetime):
        @classmethod
        def utcnow(cls):
            return cls(now.year, now.month, now.day, now.hour, now.minute, now.second)

    module = types.SimpleNamespace(datetime=FrozenDatetime, timezone=datetime.timezone, timedelta=datetime.timedelta)
    with patch("tap_hubspot.streams.abstracts.datetime", module), frozen_now(now):
        yield now


def bookmark(state, stream, key):
    return state.get("bookmarks", {}).get(stream, {}).get(key)


class Script:
    """
    Side effect for `Client.request` / `Client.post_search_endpoint`: returns the scripted responses in
    order (an exception instance is raised) and records a deep copy of every call, because the pagers
    reuse and mutate one params dict. `calls[i]` is `(args, kwargs)`; `urls` / `params` shortcuts apply
    to GET calls and `bodies` to POST calls.
    """

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, *args, **kwargs):
        self.calls.append(copy.deepcopy((args, kwargs)))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response if isinstance(response, MagicMock) else api_response(response)

    @property
    def urls(self):
        return [args[0] for args, _ in self.calls]

    @property
    def params(self):
        return [args[1] if len(args) > 1 else kwargs.get("params") for args, kwargs in self.calls]

    @property
    def bodies(self):
        return [args[1] for args, _ in self.calls]


def nested(type_=STRING):
    """Schema of a v1/v2 property: the value with its timestamp and source."""
    return {"type": ["null", "object"],
            "properties": {"value": type_, "timestamp": DATETIME, "source": STRING, "sourceId": STRING}}
