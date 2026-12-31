
"""Engagements: the combined v1 modified/after endpoint with opaque pagination cursors."""
import calendar
import copy
import datetime
import unittest
from unittest.mock import patch

import singer

from tap_hubspot.client import get_url
from helpers import (
    DATETIME,
    INTEGER,
    Script,
    capture_singer,
    catalog_entry,
    fake_api,
    fake_schemas,
    frozen_now,
    make_config,
    run_stream,
)

URL = get_url("engagements_modified_after")


def ms(date):
    return calendar.timegm(
        datetime.datetime.strptime(date, "%Y-%m-%d").timetuple()
    ) * 1000


def engagements_entry(**kwargs):
    properties = {
        "engagement_id": INTEGER,
        "lastUpdated": DATETIME,
        "engagement": {
            "type": ["null", "object"],
            "properties": {
                "id": INTEGER,
                "lastUpdated": DATETIME,
            },
        },
    }
    return catalog_entry(
        "engagements",
        properties,
        key_properties=("engagement_id",),
        replication_key="lastUpdated",
        automatic=("engagement",),
        **kwargs
    )


def engagement(engagement_id, updated="2024-03-01"):
    return {
        "engagement": {
            "id": engagement_id,
            "lastUpdated": ms(updated),
        },
        "associations": {},
        "metadata": {},
    }


def page(results=(), has_more=False, after=None):
    body = {"results": list(results), "hasMore": has_more}
    if after is not None:
        body["after"] = after
    return body


class EngagementsCase(unittest.TestCase):

    def run_engagements(self, *pages, state=None, config=None, entry=None):
        entry = entry or engagements_entry()
        script = Script(*pages)

        with (
            frozen_now(),
            fake_schemas(entry),
            capture_singer() as output,
            fake_api(request=script),
        ):
            new_state = run_stream(
                "engagements",
                {} if state is None else state,
                entry,
                config=config or make_config(
                    start_date="2023-01-01T00:00:00Z"
                ),
            )

        return new_state, output, script


class TestEngagementsRequests(EngagementsCase):

    def test_request_url_and_default_page_size(self):
        _, _, script = self.run_engagements(page())

        self.assertEqual(script.urls, [URL])
        self.assertEqual(script.params[0]["limit"], 190)

    def test_the_first_request_after_a_timestamp_bookmark_starts_from_its_epoch_milliseconds(self):
        state = {
            "bookmarks": {
                "engagements": {
                    "lastUpdated": "2023-06-15T00:00:00.000000Z"
                }
            }
        }
        _, _, script = self.run_engagements(page(), state=state)

        self.assertEqual(script.params[0]["after"], 1686787200000)

    def test_without_any_state_the_start_date_seeds_the_cursor(self):
        _, _, script = self.run_engagements(page())

        self.assertEqual(script.params[0]["after"], ms("2023-01-01"))

    def test_an_in_flight_offset_wins_over_an_obsolete_cursor_bookmark(self):
        state = {
            "bookmarks": {
                "engagements": {
                    "cursor": "old-cursor",
                    "offset": {
                        "after": "inflight-cursor-xyz",
                    },
                }
            }
        }
        _, _, script = self.run_engagements(page(), state=state)

        self.assertEqual(
            script.params[0]["after"],
            "inflight-cursor-xyz",
        )

    def test_the_page_size_comes_from_the_config(self):
        for configured, expected in [
            (50, 50),
            ("3", 3),
            (None, 190),
            ("", 190),
        ]:
            with self.subTest(configured=configured):
                config = make_config(
                    start_date="2023-01-01T00:00:00Z",
                    engagements_page_size=configured,
                )
                _, _, script = self.run_engagements(
                    page(),
                    config=config,
                )

                self.assertEqual(script.params[0]["limit"], expected)


class TestEngagementsPagingAndState(EngagementsCase):

    def test_pages_follow_the_returned_cursor(self):
        _, output, script = self.run_engagements(
            page([engagement(1)], True, "c1"),
            page([engagement(2)], True, "c2"),
            page([engagement(3)], False, "c3"),
        )

        self.assertEqual(
            [p["after"] for p in script.params][1:],
            ["c1", "c2"],
        )
        self.assertEqual(
            [r["engagement_id"] for r in output.of("engagements")],
            [1, 2, 3],
        )

    def test_the_timestamp_bookmark_is_durable_and_in_flight_offset_is_cleared(self):
        state, _, _ = self.run_engagements(
            page([], True, "cursor-page-1"),
            page([], False, "cursor-page-2"),
        )

        self.assertIsNone(singer.get_offset(state, "engagements"))
        self.assertEqual(
            singer.get_bookmark(
                state,
                "engagements",
                "lastUpdated",
            ),
            "2023-01-01T00:00:00.000000Z",
        )
        self.assertIsNone(
            singer.get_bookmark(state, "engagements", "cursor")
        )

    def test_the_cursor_for_page_two_is_persisted_before_page_two_is_fetched(self):
        """An interrupted run can resume from the next page."""
        snapshots = []
        entry = engagements_entry()
        script = Script(
            page([], True, "cursor-page-1"),
            page([], False, "cursor-page-2"),
        )

        with (
            frozen_now(),
            fake_schemas(entry),
            fake_api(request=script),
            patch(
                "singer.write_state",
                side_effect=lambda state: snapshots.append(
                    copy.deepcopy(state)
                ),
            ),
            patch("singer.write_schema"),
        ):
            run_stream(
                "engagements",
                {},
                entry,
                config=make_config(
                    start_date="2023-01-01T00:00:00Z"
                ),
            )

        in_flight = [
            singer.get_offset(state, "engagements")
            for state in snapshots
            if singer.get_offset(state, "engagements")
        ]

        self.assertTrue(
            any(
                offset.get("after") == "cursor-page-1"
                for offset in in_flight
            )
        )
        self.assertEqual(
            script.params[1]["after"],
            "cursor-page-1",
        )
        self.assertIsNone(
            singer.get_offset(snapshots[-1], "engagements")
        )
        self.assertIsNone(
            singer.get_bookmark(
                snapshots[-1],
                "engagements",
                "cursor",
            )
        )

    def test_obsolete_cursor_bookmark_is_cleared_when_response_has_no_cursor(self):
        state, _, _ = self.run_engagements(
            page([]),
            state={
                "bookmarks": {
                    "engagements": {
                        "cursor": "keep-me",
                    }
                }
            },
        )

        self.assertIsNone(
            singer.get_bookmark(state, "engagements", "cursor")
        )

    def test_current_sync_start_is_cleared(self):
        state, _, _ = self.run_engagements(
            page(),
            state={
                "bookmarks": {
                    "engagements": {
                        "current_sync_start": "2024-01-01T00:00:00.000000Z"
                    }
                }
            },
        )

        self.assertNotIn(
            "current_sync_start",
            state["bookmarks"]["engagements"],
        )


class TestEngagementRecords(EngagementsCase):

    def test_records_are_given_an_id_and_the_last_updated_of_the_engagement(self):
        _, output, _ = self.run_engagements(
            page([engagement(42, "2024-03-01")])
        )

        record = output.of("engagements")[0]

        self.assertEqual(record["engagement_id"], 42)
        self.assertEqual(
            record["lastUpdated"],
            "2024-03-01T00:00:00.000000Z",
        )

    def test_engagements_older_than_the_start_are_skipped(self):
        state = {
            "bookmarks": {
                "engagements": {
                    "lastUpdated": "2024-02-01T00:00:00.000000Z",
                    "cursor": "obsolete-cursor",
                }
            }
        }
        _, output, _ = self.run_engagements(
            page([
                engagement(1, "2024-01-01"),
                engagement(2, "2024-03-01"),
            ]),
            state=state,
        )

        self.assertEqual(
            [r["engagement_id"] for r in output.of("engagements")],
            [2],
        )

    def test_schema_message_and_alias(self):
        _, output, _ = self.run_engagements(
            page([engagement(1)]),
            entry=engagements_entry(alias="hubspot_engagements"),
        )

        self.assertEqual(
            output.schemas,
            [(
                "engagements",
                ["engagement_id"],
                ["lastUpdated"],
                "hubspot_engagements",
            )],
        )
        self.assertEqual(output.count("hubspot_engagements"), 1)

    def test_unexpected_response_raises(self):
        with self.assertRaisesRegex(
            RuntimeError,
            "Unexpected API response:",
        ):
            self.run_engagements({"unexpected": []})
