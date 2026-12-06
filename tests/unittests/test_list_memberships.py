import json
from unittest.mock import Mock, patch

import pytest
import requests

import tap_hubspot


START = "2025-01-01T00:00:00Z"
UNSUPPORTED_OBJECT_TYPE = "ListError.INVALID_OBJECT_TYPE_FOR_LIST"


@pytest.mark.parametrize("subcategory", [UNSUPPORTED_OBJECT_TYPE, "ListError.OTHER"])
def test_invalid_membership_response(subcategory):
    state = {"bookmarks": {"list_memberships": {"membershipTimestamp": START}}}
    response = requests.Response()
    response.status_code = 400
    response._content = json.dumps({
        "message": "The object type is not valid for this portal.",
        "subCategory": subcategory,
    }).encode()

    with (
        patch.dict(tap_hubspot.CONFIG, {"api_key": "test-key"}),
        patch.object(tap_hubspot.SESSION, "send", return_value=response) as send,
        patch("backoff._sync.time.sleep"),
        patch.object(tap_hubspot.singer, "write_state") as write_state,
    ):
        args = (
            "42", state, tap_hubspot.load_schema("list_memberships"),
            {"metadata": []}, "membershipTimestamp", START, START,
        )
        if subcategory == UNSUPPORTED_OBJECT_TYPE:
            assert tap_hubspot.sync_list_memberships(*args) == (state, START)
            assert send.call_count == 1
        else:
            with pytest.raises(Exception, match="Giving up on request after 5 tries"):
                tap_hubspot.sync_list_memberships(*args)

    write_state.assert_not_called()


def test_unsupported_object_type_on_later_page_fails_the_sync():
    state = {"bookmarks": {"list_memberships": {"membershipTimestamp": START}}}
    first_page = requests.Response()
    first_page.status_code = 200
    first_page._content = json.dumps({
        "results": [],
        "paging": {"next": {"after": "next-page"}},
    }).encode()
    second_page = requests.Response()
    second_page.status_code = 400
    second_page._content = json.dumps({"subCategory": UNSUPPORTED_OBJECT_TYPE}).encode()

    with (
        patch.dict(tap_hubspot.CONFIG, {"api_key": "test-key"}),
        patch.object(tap_hubspot.SESSION, "send", side_effect=[first_page, second_page]) as send,
        patch.object(tap_hubspot.singer, "write_state") as write_state,
    ):
        with pytest.raises(tap_hubspot.UnsupportedListObjectType, match=UNSUPPORTED_OBJECT_TYPE):
            tap_hubspot.sync_list_memberships(
                "42", state, tap_hubspot.load_schema("list_memberships"),
                {"metadata": []}, "membershipTimestamp", START, START,
            )

    assert "after=next-page" in send.call_args.args[0].url
    write_state.assert_not_called()


def test_contact_list_sync_continues_to_the_next_list():
    state = {
        "currently_syncing": "contact_lists",
        "bookmarks": {"contact_lists": {"updatedAt": START}},
    }
    timestamp = "2025-02-01T00:00:00Z"
    context = Mock(selected_stream_ids={"contact_lists", "list_memberships"})
    context.get_catalog_from_id.return_value = {"metadata": []}
    list_search = Mock()
    list_search.json.return_value = {
        "lists": [
            {"listId": "42", "updatedAt": timestamp},
            {"listId": "43", "updatedAt": timestamp},
        ],
        "hasMore": False,
        "offset": 2,
    }

    def send_memberships(request, **_kwargs):
        response = requests.Response()
        if "/42/memberships" in request.url:
            response.status_code = 400
            payload = {"subCategory": UNSUPPORTED_OBJECT_TYPE}
        else:
            assert "/43/memberships" in request.url
            response.status_code = 200
            payload = {"results": [{"recordId": "100", "membershipTimestamp": timestamp}]}
        response._content = json.dumps(payload).encode()
        return response

    with (
        patch.dict(tap_hubspot.CONFIG, {"api_key": "test-key", "start_date": START}),
        patch.object(tap_hubspot, "post_search_endpoint", return_value=list_search),
        patch.object(tap_hubspot.SESSION, "send", side_effect=send_memberships) as send,
        patch.object(tap_hubspot.singer, "write_record") as write_record,
        patch.object(tap_hubspot.singer, "write_schema"),
        patch.object(tap_hubspot.singer, "write_state"),
        patch("backoff._sync.time.sleep"),
    ):
        result = tap_hubspot.sync_contact_lists(state, context)

    assert send.call_count == 2
    membership, = [
        call.args[1] for call in write_record.call_args_list
        if call.args[0] == "list_memberships"
    ]
    assert membership["recordId"] == "100"
    assert membership["listId"] == "43"
    assert tap_hubspot.utils.strptime_to_utc(
        tap_hubspot.singer.get_bookmark(result, "list_memberships", "membershipTimestamp")
    ) == tap_hubspot.utils.strptime_to_utc(timestamp)
