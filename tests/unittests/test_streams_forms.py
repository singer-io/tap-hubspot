"""forms (+ its child form_submissions): a full listing filtered by the bookmark, and per-form cursor-paged submissions."""
import calendar
import datetime
import unittest

from tap_hubspot.client import get_url
from helpers import (DATETIME, NOW, STRING, Script, api_response, bookmark, capture_singer, catalog_entry, fake_api,
                     fake_schemas, frozen_now, make_config, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"


def ms(date, hour=0):
    return calendar.timegm(datetime.datetime.strptime(date, "%Y-%m-%d").replace(hour=hour).timetuple()) * 1000


def forms_entry(**kwargs):
    return catalog_entry("forms", {"guid": STRING, "name": STRING, "updatedAt": DATETIME}, key_properties=("guid",),
                         replication_key="updatedAt", **kwargs)


def submissions_entry(**kwargs):
    return catalog_entry("form_submissions", {"conversionId": STRING, "submittedAt": DATETIME, "formId": STRING},
                         key_properties=("conversionId",), replication_key="submittedAt", parent="forms", **kwargs)


def form(guid, updated="2024-03-01"):
    return {"guid": guid, "name": f"form {guid}", "updatedAt": ms(updated)}


def submission(conversion_id, submitted="2024-03-02"):
    return {"conversionId": conversion_id, "submittedAt": ms(submitted), "values": []}


class FormsRouter:
    """GET side effect: the (bare list) forms listing and the cursor-paged submissions of each form."""

    def __init__(self, forms, submissions=None):
        self.forms = forms
        self.submissions = {k: list(v) for k, v in (submissions or {}).items()}
        self.calls = []

    def __call__(self, url, params=None):
        self.calls.append((url, dict(params) if params else None))
        if url == get_url("forms"):
            return api_response(self.forms)
        guid = url.rsplit("/", 1)[1]
        pages = self.submissions.get(guid)
        return api_response(pages.pop(0) if pages else {"results": []})

    def submission_calls(self):
        return [c for c in self.calls if c[0] != get_url("forms")]


class FormsCase(unittest.TestCase):

    def run_forms(self, forms, submissions=None, state=None, children=False, config=None, entry=None):
        entries = [entry or forms_entry()] + ([submissions_entry()] if children else [])
        router = FormsRouter(forms, submissions)
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=router):
            new_state = run_stream("forms", {} if state is None else state, *entries,
                                   config=config or make_config(start_date="2023-01-01T00:00:00Z"))
        return new_state, output, router


class TestForms(FormsCase):

    def test_request(self):
        _, _, router = self.run_forms([])
        self.assertEqual(router.calls, [(get_url("forms"), None)])

    def test_forms_updated_since_the_bookmark_are_written(self):
        state = {"bookmarks": {"forms": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_forms([form("a", "2024-01-15"), form("b", "2024-02-01"), form("c", "2024-03-01")], state=state)
        self.assertEqual([r["guid"] for r in output.of("forms")], ["b", "c"])
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_bookmark_is_capped_by_the_sync_start_time(self):
        new_state, _, _ = self.run_forms([form("a", "2030-01-01")])
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), FRESH)

    def test_no_forms_keeps_the_start_date_as_bookmark(self):
        new_state, output, _ = self.run_forms([])
        self.assertEqual(output.count("forms"), 0)
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_schema_message_and_alias(self):
        _, output, _ = self.run_forms([form("a")], entry=forms_entry(alias="hubspot_forms"))
        self.assertEqual(output.schemas, [("forms", ["guid"], ["updatedAt"], "hubspot_forms")])
        self.assertEqual(output.count("hubspot_forms"), 1)


class TestFormSubmissions(FormsCase):

    def test_submissions_are_requested_for_every_form_with_a_limit_of_50(self):
        _, _, router = self.run_forms([form("a"), form("b")], children=True)
        self.assertEqual(router.submission_calls(), [(get_url("form_submissions", form_id="a"), {"limit": 50}),
                                                     (get_url("form_submissions", form_id="b"), {"limit": 50})])

    def test_the_form_id_is_added_to_each_submission(self):
        _, output, _ = self.run_forms([form("a"), form("b")], {"a": [{"results": [submission("c1")]}],
                                                                "b": [{"results": [submission("c2")]}]}, children=True)
        self.assertEqual([(r["conversionId"], r["formId"]) for r in output.of("form_submissions")], [("c1", "a"), ("c2", "b")])

    def test_submissions_are_paged_with_a_cursor(self):
        pages = {"a": [{"results": [submission("c1")], "paging": {"next": {"after": "n1"}}}, {"results": [submission("c2")]}]}
        _, output, router = self.run_forms([form("a")], pages, children=True)
        self.assertEqual([p[1].get("after") for p in router.submission_calls()], [None, "n1"])
        self.assertEqual(output.count("form_submissions"), 2)

    def test_submissions_are_read_for_forms_that_are_older_than_the_form_bookmark(self):
        """The child has its own bookmark, so every form is visited."""
        state = {"bookmarks": {"forms": {"updatedAt": "2024-05-01T00:00:00.000000Z"}}}
        _, output, router = self.run_forms([form("old", "2024-01-01")], {"old": [{"results": [submission("c1")]}]}, state=state, children=True)
        self.assertEqual(output.count("forms"), 0)
        self.assertEqual(output.count("form_submissions"), 1)
        self.assertEqual(len(router.submission_calls()), 1)

    def test_submissions_older_than_their_bookmark_are_skipped(self):
        state = {"bookmarks": {"form_submissions": {"submittedAt": "2024-03-01T00:00:00.000000Z"}}}
        subs = {"a": [{"results": [submission("old", "2024-02-01"), submission("new", "2024-04-01")]}]}
        new_state, output, _ = self.run_forms([form("a")], subs, state=state, children=True)
        self.assertEqual([r["conversionId"] for r in output.of("form_submissions")], ["new"])
        self.assertEqual(bookmark(new_state, "form_submissions", "submittedAt"), "2024-04-01T00:00:00.000000Z")

    def test_the_child_bookmark_follows_the_newest_submission_across_forms_and_is_capped(self):
        subs = {"a": [{"results": [submission("c1", "2024-03-01")]}], "b": [{"results": [submission("c2", "2030-01-01")]}]}
        new_state, _, _ = self.run_forms([form("a"), form("b")], subs, children=True)
        self.assertEqual(bookmark(new_state, "form_submissions", "submittedAt"), FRESH)

    def test_the_child_bookmark_is_written_even_when_there_are_no_forms(self):
        new_state, output, router = self.run_forms([], children=True)
        self.assertEqual(output.count("form_submissions"), 0)
        self.assertEqual(router.submission_calls(), [])
        self.assertEqual(bookmark(new_state, "form_submissions", "submittedAt"), "2023-01-01T00:00:00.000000Z")

    def test_no_submission_requests_when_the_child_is_not_selected(self):
        _, output, router = self.run_forms([form("a")])
        self.assertEqual(router.submission_calls(), [])
        self.assertEqual(output.count("form_submissions"), 0)

    def test_child_schema_is_written_with_its_own_keys(self):
        _, output, _ = self.run_forms([], children=True)
        self.assertEqual(output.schemas, [("forms", ["guid"], ["updatedAt"], None),
                                          ("form_submissions", ["conversionId"], ["submittedAt"], None)])

    def test_unexpected_submissions_response_raises(self):
        with self.assertRaises(RuntimeError):
            self.run_forms([form("a")], {"a": [{"unexpected": []}]}, children=True)


if __name__ == "__main__":
    unittest.main()
