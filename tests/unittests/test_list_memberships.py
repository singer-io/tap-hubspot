import json
from unittest.mock import patch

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
