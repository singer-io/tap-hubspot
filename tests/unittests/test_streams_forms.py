"""forms (+ its child form_submissions): a full listing filtered by the bookmark, and per-form cursor-paged submissions."""
import calendar
import copy
import datetime
import unittest

from singer import utils

from tap_hubspot.client import get_url
from tap_hubspot.schema import get_abs_path
from helpers import (DATETIME, NOW, STRING, Script, api_response, bookmark, capture_singer, catalog_entry, fake_api,
                     fake_schemas, frozen_now, make_config, run_stream)

FRESH = "2024-06-01T12:00:00.000000Z"


def ms(date, hour=0):
    return calendar.timegm(datetime.datetime.strptime(date, "%Y-%m-%d").replace(hour=hour).timetuple()) * 1000


def forms_entry(**kwargs):
    return catalog_entry("forms", {"id": STRING, "name": STRING, "updatedAt": DATETIME}, key_properties=("id",),
                         replication_key="updatedAt", **kwargs)


def submissions_entry(**kwargs):
    return catalog_entry("form_submissions", {"conversionId": STRING, "submittedAt": DATETIME, "formId": STRING},
                         key_properties=("conversionId",), replication_key="submittedAt", parent="forms", **kwargs)


def form(form_id, updated="2024-03-01"):
    """One form of the v3 list (`HubSpotFormDefinition`)."""
    return {"id": form_id, "name": f"form {form_id}", "formType": "hubspot", "archived": False,
            "createdAt": f"{updated}T00:00:00.000Z", "updatedAt": f"{updated}T00:00:00.000Z"}


def submission(conversion_id, submitted="2024-03-02"):
    return {"conversionId": conversion_id, "submittedAt": ms(submitted), "values": []}


class FormsRouter:
    """GET side effect: the cursor-paged v3 forms listing and the cursor-paged submissions of each form."""

    def __init__(self, forms, submissions=None, form_pages=None):
        self.form_pages = list(form_pages) if form_pages is not None else [{"results": forms}]
        self.submissions = {k: list(v) for k, v in (submissions or {}).items()}
        self.calls = []

    def __call__(self, url, params=None):
        self.calls.append((url, dict(params) if params else None))
        if url == get_url("forms"):
            return api_response(self.form_pages.pop(0))
        form_id = url.rsplit("/", 1)[1]
        pages = self.submissions.get(form_id)
        page = pages.pop(0) if pages else {"results": []}
        if isinstance(page, Exception):
            raise page
        return api_response(page)

    def submission_calls(self):
        return [c for c in self.calls if c[0] != get_url("forms")]


class FormsCase(unittest.TestCase):

    def run_forms(self, forms, submissions=None, state=None, children=False, config=None, entry=None, form_pages=None):
        entries = [entry or forms_entry()] + ([submissions_entry()] if children else [])
        router = FormsRouter(forms, submissions, form_pages)
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=router):
            new_state = run_stream("forms", {} if state is None else state, *entries,
                                   config=config or make_config(start_date="2023-01-01T00:00:00Z"))
        return new_state, output, router


class TestForms(FormsCase):

    def test_request_is_the_v3_list_of_hubspot_forms(self):
        _, _, router = self.run_forms([])
        self.assertEqual(router.calls, [(get_url("forms"), {"formTypes": "hubspot", "limit": 100})])
        self.assertTrue(get_url("forms").endswith("/marketing/v3/forms"))

    def test_forms_updated_since_the_bookmark_are_written(self):
        state = {"bookmarks": {"forms": {"updatedAt": "2024-02-01T00:00:00.000000Z"}}}
        new_state, output, _ = self.run_forms([form("a", "2024-01-15"), form("b", "2024-02-01"), form("c", "2024-03-01")], state=state)
        self.assertEqual([r["id"] for r in output.of("forms")], ["b", "c"])
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_every_page_of_the_list_is_read_with_its_cursor(self):
        pages = [{"results": [form("a")], "paging": {"next": {"after": "n1", "link": "ignored"}}},
                 {"results": [form("b")], "paging": {"next": {"after": "n2"}}}, {"results": [form("c")]}]
        _, output, router = self.run_forms([], form_pages=pages)
        self.assertEqual([c[1].get("after") for c in router.calls], [None, "n1", "n2"])
        self.assertEqual([r["id"] for r in output.of("forms")], ["a", "b", "c"])

    def test_the_bookmark_is_not_written_when_a_later_page_fails(self):
        pages = [{"results": [form("a", "2024-03-01")], "paging": {"next": {"after": "n1"}}}, {"unexpected": []}]
        entry = forms_entry()
        router = FormsRouter([], form_pages=pages)
        with frozen_now(), fake_schemas(entry), capture_singer() as output, fake_api(request=router):
            with self.assertRaises(RuntimeError):
                run_stream("forms", {}, entry, config=make_config(start_date="2023-01-01T00:00:00Z"))
        self.assertEqual(output.count("forms"), 1)
        self.assertEqual([s for s in output.states if bookmark(s, "forms", "updatedAt")], [])
    def test_bookmark_is_capped_by_the_sync_start_time(self):
        new_state, _, _ = self.run_forms([form("a", "2030-01-01")])
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), FRESH)

    def test_no_forms_keeps_the_start_date_as_bookmark(self):
        new_state, output, _ = self.run_forms([])
        self.assertEqual(output.count("forms"), 0)
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), "2023-01-01T00:00:00.000000Z")

    def test_a_form_without_updated_at_is_written_and_does_not_move_the_bookmark(self):
        bare = {"id": "z", "name": "no date"}
        new_state, output, _ = self.run_forms([bare, form("a", "2024-03-01")])
        self.assertEqual([r["id"] for r in output.of("forms")], ["z", "a"])
        self.assertEqual(bookmark(new_state, "forms", "updatedAt"), "2024-03-01T00:00:00.000000Z")

    def test_the_v3_definition_is_emitted_as_the_api_returns_it(self):
        properties = utils.load_json(get_abs_path("schemas/forms.json"))["properties"]
        entry = catalog_entry("forms", properties, key_properties=("id",), replication_key="updatedAt")
        definition = {**form("f1"), "archivedAt": "2024-04-01T00:00:00.000Z", "configuration": {"language": "en"},
                      "displayOptions": {"style": {"labelTextColor": "#000"}},
                      "fieldGroups": [{"groupType": "default_group", "fields": [{"name": "email", "fieldType": "email"}]}],
                      "legalConsentOptions": {"type": "none"}}
        _, output, _ = self.run_forms([definition], entry=entry)
        record = output.of("forms")[0]
        self.assertEqual({key: record[key] for key in ("id", "name", "formType", "archived")},
                         {"id": "f1", "name": "form f1", "formType": "hubspot", "archived": False})
        self.assertEqual((record["createdAt"], record["archivedAt"]), ("2024-03-01T00:00:00.000000Z", "2024-04-01T00:00:00.000000Z"))
        for nested in ("configuration", "displayOptions", "fieldGroups", "legalConsentOptions"):
            self.assertEqual(record[nested], definition[nested])
        for legacy in ("guid", "portalId", "formFieldGroups"):
            self.assertNotIn(legacy, record)

    def test_unexpected_response_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.run_forms([], form_pages=[{"unexpected": []}])
        self.assertIn("Unexpected API response: results not in", str(ctx.exception))

    def test_schema_message_and_alias(self):
        _, output, _ = self.run_forms([form("a")], entry=forms_entry(alias="hubspot_forms"))
        self.assertEqual(output.schemas, [("forms", ["id"], ["updatedAt"], "hubspot_forms")])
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
        self.assertEqual(output.schemas, [("forms", ["id"], ["updatedAt"], None),
                                          ("form_submissions", ["conversionId"], ["submittedAt"], None)])

    def test_unexpected_submissions_response_raises(self):
        with self.assertRaises(RuntimeError):
            self.run_forms([form("a")], {"a": [{"unexpected": []}]}, children=True)


class TestSharedChildBookmarkAcrossForms(FormsCase):
    """
    The submissions bookmark is shared by every form. Moving it after the first form would let an interrupted
    sync skip the older submissions of the forms that were not read yet.
    """

    SINCE = {"bookmarks": {"form_submissions": {"submittedAt": "2024-03-01T00:00:00.000000Z"}}}

    def interrupted(self, submissions, forms=None, children_state=None):
        """Run the sync until it fails; returns (output, error)."""
        entries = [forms_entry(), submissions_entry()]
        router = FormsRouter(forms or [form("a"), form("b")], submissions)
        error = None
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=router):
            try:
                run_stream("forms", copy.deepcopy(children_state or self.SINCE), *entries, config=make_config(start_date="2023-01-01T00:00:00Z"))
            except RuntimeError as exc:
                error = exc
        return output, error

    def test_an_interruption_before_the_second_form_does_not_skip_its_older_submissions(self):
        """Form A has a newer submission than the one form B still has to deliver."""
        submissions = {"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [RuntimeError("interrupted")]}
        output, error = self.interrupted(submissions)
        self.assertIsNotNone(error)
        self.assertEqual([r["conversionId"] for r in output.of("form_submissions")], ["a-new"])

        # what a target would have saved: the last STATE message, or the state the sync started from
        saved = copy.deepcopy(output.states[-1]) if output.states else copy.deepcopy(self.SINCE)
        resumed_submissions = {"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [{"results": [submission("b-old", "2024-03-15")]}]}
        new_state, resumed, _ = self.run_forms([form("a"), form("b")], resumed_submissions, state=saved, children=True)
        delivered = {r["conversionId"] for r in output.of("form_submissions") + resumed.of("form_submissions")}
        self.assertEqual(delivered, {"a-new", "b-old"})                  # b-old (older than a-new, newer than the bookmark) is not lost
        self.assertEqual(bookmark(new_state, "form_submissions", "submittedAt"), "2024-04-01T00:00:00.000000Z")

    def test_the_bookmark_has_not_moved_when_the_sync_is_interrupted(self):
        output, _ = self.interrupted({"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [RuntimeError("interrupted")]})
        saved = output.states[-1] if output.states else {}
        self.assertEqual(bookmark(saved, "form_submissions", "submittedAt") or "2024-03-01T00:00:00.000000Z",
                         "2024-03-01T00:00:00.000000Z")
        self.assertIsNone(bookmark(saved, "forms", "updatedAt"))

    def test_no_state_message_moves_the_bookmark_before_every_form_has_been_read(self):
        submissions = {"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [{"results": [submission("b-old", "2024-03-15")]}]}
        _, output, _ = self.run_forms([form("a"), form("b")], submissions, state=copy.deepcopy(self.SINCE), children=True)
        moved = [i for i, s in enumerate(output.states) if bookmark(s, "form_submissions", "submittedAt") != "2024-03-01T00:00:00.000000Z"]
        self.assertEqual(moved, [len(output.states) - 1])                # only the final state
        self.assertEqual(output.events[-1], "state")

    def test_an_interruption_on_a_later_page_of_the_forms_list_does_not_move_the_bookmark(self):
        entries = [forms_entry(), submissions_entry()]
        pages = [{"results": [form("a")], "paging": {"next": {"after": "n1"}}}, {"unexpected": []}]
        router = FormsRouter([], {"a": [{"results": [submission("a-new", "2024-04-01")]}]}, form_pages=pages)
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=router):
            with self.assertRaises(RuntimeError):
                run_stream("forms", copy.deepcopy(self.SINCE), *entries, config=make_config(start_date="2023-01-01T00:00:00Z"))
        self.assertEqual([r["conversionId"] for r in output.of("form_submissions")], ["a-new"])
        self.assertEqual([s for s in output.states if bookmark(s, "form_submissions", "submittedAt") != "2024-03-01T00:00:00.000000Z"], [])

    def test_a_resumed_sync_repeats_submissions_but_a_target_keyed_on_conversion_id_deduplicates_them(self):
        submissions = {"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [RuntimeError("interrupted")]}
        output, _ = self.interrupted(submissions)
        _, resumed, _ = self.run_forms([form("a"), form("b")], {"a": [{"results": [submission("a-new", "2024-04-01")]}], "b": [{"results": []}]},
                                       state=copy.deepcopy(self.SINCE), children=True)
        self.assertEqual(output.of("form_submissions")[0], resumed.of("form_submissions")[0])


if __name__ == "__main__":
    unittest.main()
