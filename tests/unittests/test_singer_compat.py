"""The singer-python behaviour the tap relies on (state helpers, message output); guards dependency upgrades."""
import contextlib
import io
import json
import unittest

import singer


def written_messages(write):
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        write()
    return out.getvalue().splitlines()


class TestStateHelpers(unittest.TestCase):
    """Bookmarks and offsets are the resume state of the tap: the way they are stored must not change."""

    def test_write_bookmark_is_still_available_and_stores_the_value(self):
        state = singer.write_bookmark({}, "contacts", "updatedAt", "2024-01-01T00:00:00.000000Z")
        self.assertEqual(state, {"bookmarks": {"contacts": {"updatedAt": "2024-01-01T00:00:00.000000Z"}}})
        self.assertEqual(singer.get_bookmark(state, "contacts", "updatedAt"), "2024-01-01T00:00:00.000000Z")
        self.assertEqual(singer.get_bookmark(state, "contacts", "missing", "default"), "default")

    def test_offset_and_bookmark_helpers_update_the_given_state_in_place(self):
        """
        The streams hand their state to helpers that return it; they rely on the caller's dict being the
        one updated (singer-python 6.9.0), e.g. `CrmHistoryStream.iter_pages` clearing the offsets.
        """
        state = {}
        for result in (singer.set_offset(state, "deals", "after", "5"),
                       singer.write_bookmark(state, "deals", "updatedAt", "2024-01-01T00:00:00.000000Z")):
            self.assertIs(result, state)
        self.assertEqual(state, {"bookmarks": {"deals": {"offset": {"after": "5"},
                                                         "updatedAt": "2024-01-01T00:00:00.000000Z"}}})
        self.assertIs(singer.clear_offset(state, "deals"), state)
        self.assertNotIn("offset", state["bookmarks"]["deals"])
        self.assertIs(singer.clear_bookmark(state, "deals", "updatedAt"), state)
        self.assertEqual(state, {"bookmarks": {"deals": {}}})

    def test_offsets_are_nested_under_the_stream_bookmark_and_cleared_by_removing_the_key(self):
        state = singer.set_offset({}, "companies", "offset", 42)
        self.assertEqual(state, {"bookmarks": {"companies": {"offset": {"offset": 42}}}})
        self.assertEqual(singer.get_offset(state, "companies"), {"offset": 42})

        state = singer.clear_offset(state, "companies")
        self.assertEqual(state, {"bookmarks": {"companies": {}}})
        self.assertIsNone(singer.get_offset(state, "companies"))
        self.assertEqual(singer.get_offset({}, "companies", {}), {})

    def test_clear_bookmark_and_currently_syncing(self):
        state = singer.write_bookmark({}, "engagements", "after", "x")
        state = singer.clear_bookmark(state, "engagements", "after")
        self.assertIsNone(singer.get_bookmark(state, "engagements", "after"))

        state = singer.set_currently_syncing(state, "engagements")
        self.assertEqual(singer.get_currently_syncing(state), "engagements")
        self.assertIsNone(singer.get_currently_syncing(singer.set_currently_syncing(state, None)))


class TestMessageOutput(unittest.TestCase):

    def test_non_ascii_text_is_escaped_in_records(self):
        lines = written_messages(lambda: singer.write_record("contacts", {"name": "Zoë 日本"}))
        self.assertEqual(json.loads(lines[0])["record"]["name"], "Zoë 日本")
        self.assertTrue(lines[0].isascii())

    def test_nan_and_infinity_fail_instead_of_being_written_as_invalid_json(self):
        """
        singer-python 6.x refuses values that are not valid JSON (5.x wrote a bare `NaN`).
        HubSpot never returns them; if one ever shows up the sync must fail loudly, not emit a broken line.
        """
        for value in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value), self.assertRaises(ValueError):
                written_messages(lambda: singer.write_record("contacts", {"id": 1, "score": value}))

    def test_state_message_format(self):
        lines = written_messages(lambda: singer.write_state({"bookmarks": {"contacts": {"updatedAt": "x"}}}))
        self.assertEqual(json.loads(lines[0]), {"type": "STATE", "value": {"bookmarks": {"contacts": {"updatedAt": "x"}}}})


if __name__ == "__main__":
    unittest.main()
