"""contacts_by_company: associations batch read (paging per company, partial errors, unfinished batches) and
its integration with the parent `companies` stream (batching, resume offsets, metadata)."""
import unittest
from unittest.mock import MagicMock, patch

import singer
from singer import metadata

from tap_hubspot.client import Client, get_url
from tap_hubspot.streams.contacts_by_company import ContactsByCompany
from helpers import (DATETIME, INTEGER, Script, capture_singer, catalog_entry, fake_api, fake_schemas, frozen_now,
                     make_config, run_stream, STRING)

URL = 'https://api.hubapi.com/crm/associations/2026-09/company/contact/batch/read'
STREAM = 'contacts_by_company'
FRESH = "2024-06-01T12:00:00.000000Z"       # the frozen sync start


def labels(*type_ids):
    return [{'category': 'HUBSPOT_DEFINED', 'typeId': type_id, 'label': None} for type_id in type_ids]

def row(company_id, contact_ids, after=None, types=(279,)):
    """One result row in the date-versioned shape; ids are strings, as in HubSpot's documentation."""
    result = {'from': {'id': company_id},
              'to': [{'toObjectId': contact_id, 'associationTypes': labels(*types)} for contact_id in contact_ids]}
    if after:
        result['paging'] = {'next': {'after': after}}
    return result

def response(rows=None, **extra):
    mock = MagicMock()
    mock.json.return_value = {'status': 'COMPLETE', 'results': rows if rows is not None else [], **extra}
    return mock


class ContactsByCompanyBatchReadTests(unittest.TestCase):

    def setUp(self):
        self.events = []
        self.written = []

        def write_record(stream, record, **kwargs):
            self.events.append('record')
            self.written.append((stream, record))

        def write_state(state):
            self.events.append('state')

        patches = [patch('singer.write_record', side_effect=write_record),
                   patch('singer.write_state', side_effect=write_state)]
        self.mock_write_record, self.mock_write_state = [p.start() for p in patches]
        for p in patches:
            self.addCleanup(p.stop)

        self.stream = ContactsByCompany(Client(make_config()), catalog_entry(STREAM, {}, key_properties=("company-id", "contact-id"),
                                                                             replication_method="FULL_TABLE", parent="companies"))
        self.mdata = metadata.to_map([{'breadcrumb': [], 'metadata': {'selected': True}}])

    def sync(self, company_ids, post_side_effect):
        self.state = {'currently_syncing': STREAM}
        with patch.object(Client, 'post_search_endpoint', side_effect=post_side_effect) as mock_post:
            self.mock_post = mock_post
            return self.stream.sync_batch(self.state, company_ids, self.mdata)

    def bodies(self):
        return [call[0][1] for call in self.mock_post.call_args_list]

    def pairs(self):
        return [(record['company-id'], record['contact-id']) for _, record in self.written]

    def offset(self):
        return singer.get_offset(self.state, STREAM, {})

    def test_single_company_single_page(self):
        self.sync([10], [response([row('10', ['101', '102'])])])

        self.assertEqual(self.mock_post.call_count, 1)
        self.assertEqual(self.mock_post.call_args[0][0], URL)
        self.assertEqual(self.bodies(), [{'inputs': [{'id': 10}]}])
        self.assertEqual(self.pairs(), [(10, 101), (10, 102)])
        self.assertEqual(self.offset(), {'offset': 10})

    def test_single_company_multiple_pages(self):
        self.sync([10], [response([row('10', ['101', '102'], after='a1')]),
                         response([row('10', ['103'])])])

        self.assertEqual(self.bodies(), [{'inputs': [{'id': 10}]},
                                         {'inputs': [{'id': '10', 'after': 'a1'}]}])
        self.assertEqual(self.pairs(), [(10, 101), (10, 102), (10, 103)])

    def test_multiple_companies_keep_independent_cursors(self):
        self.sync([10, 20], [
            response([row('10', ['101'], after='cursor-for-10'), row('20', ['201'], after='cursor-for-20')]),
            response([row('10', ['102']), row('20', ['202'])]),
        ])

        self.assertEqual(self.bodies()[1], {'inputs': [{'id': '10', 'after': 'cursor-for-10'},
                                                       {'id': '20', 'after': 'cursor-for-20'}]})
        self.assertCountEqual(self.pairs(), [(10, 101), (10, 102), (20, 201), (20, 202)])

    def test_only_companies_with_more_pages_are_requested_again(self):
        self.sync([10, 20, 30], [
            response([row('10', ['101']), row('20', ['201'], after='a20'), row('30', ['301'])]),
            response([row('20', ['202'])]),
        ])

        self.assertEqual(self.bodies(), [{'inputs': [{'id': 10}, {'id': 20}, {'id': 30}]},
                                         {'inputs': [{'id': '20', 'after': 'a20'}]}])
        self.assertCountEqual(self.pairs(), [(10, 101), (20, 201), (20, 202), (30, 301)])

    def test_multiple_pagination_rounds(self):
        self.sync([10], [response([row('10', ['101'], after='a1')]),
                         response([row('10', ['102'], after='a2')]),
                         response([row('10', ['103'], after='a3')]),
                         response([row('10', ['104'])])])

        self.assertEqual(self.mock_post.call_count, 4)
        self.assertEqual([body['inputs'][0].get('after') for body in self.bodies()], [None, 'a1', 'a2', 'a3'])
        self.assertEqual(self.pairs(), [(10, 101), (10, 102), (10, 103), (10, 104)])
        self.assertEqual(self.offset(), {'offset': 10})

    def test_failure_on_a_later_page_propagates_and_does_not_advance_state(self):
        with self.assertRaises(Exception) as ctx:
            self.sync([10], [response([row('10', ['101'], after='a1')]),
                             Exception('Giving up on request after 5 tries')])

        self.assertIn('Giving up', str(ctx.exception))
        self.assertEqual(self.pairs(), [(10, 101)])   # the first page was already written
        self.mock_write_state.assert_not_called()
        self.assertEqual(self.offset(), {})

    def test_state_written_once_after_all_pages(self):
        self.sync([10, 20], [response([row('10', ['101'], after='a1'), row('20', ['201'])]),
                             response([row('10', ['102'])])])

        self.assertEqual(self.events, ['record', 'record', 'record', 'state'])
        self.assertEqual(self.offset(), {'offset': 20})

    def test_partial_errors_raise_without_leaking_context_or_advancing_state(self):
        partial = response([row('10', ['101'])], numErrors=2, errors=[
            {'category': 'OBJECT_NOT_FOUND', 'context': {'ids': ['999888777']}, 'message': 'secret 999888777'},
            {'category': 'MISSING_SCOPES', 'context': {'ids': ['555']}}])

        with self.assertRaises(RuntimeError) as ctx:
            self.sync([10, 999888777], [partial])

        message = str(ctx.exception)
        self.assertIn('2 error(s)', message)
        self.assertIn('MISSING_SCOPES', message)
        self.assertNotIn('OBJECT_NOT_FOUND', message)         # tolerated category is not reported
        for sensitive in ('999888777', '555', 'secret'):
            self.assertNotIn(sensitive, message)
        self.assertEqual(self.pairs(), [])            # validated before any result is processed
        self.mock_write_state.assert_not_called()

    def test_num_errors_alone_or_unexpected_errors_alone_are_detected(self):
        for extra in ({'numErrors': 1}, {'errors': [{'category': 'X'}]},
                      {'errors': ['not-a-dict']}, {'errors': [{'message': 'no category'}]}):
            with self.subTest(extra=extra), self.assertRaises(RuntimeError):
                self.sync([10], [response([row('10', ['101'])], **extra)])
        self.mock_write_state.assert_not_called()

    def test_zero_errors_is_not_a_failure(self):
        self.sync([10], [response([row('10', ['101'])], numErrors=0, errors=[])])
        self.assertEqual(self.pairs(), [(10, 101)])

    def test_object_not_found_errors_are_tolerated(self):
        """Companies without associations come back as OBJECT_NOT_FOUND in a 207; the rest still sync."""
        not_found = [{'category': 'OBJECT_NOT_FOUND', 'context': {'ids': ['20', '30']}}]
        self.sync([10, 20, 30], [response([row('10', ['101', '102'])], numErrors=2, errors=not_found)])

        self.assertEqual(self.pairs(), [(10, 101), (10, 102)])
        self.assertEqual(self.offset(), {'offset': 30})        # state still advances
        self.assertEqual(self.events[-1], 'state')

    def test_response_made_only_of_object_not_found_errors_emits_nothing_and_advances_state(self):
        """The failing CI scenario: no company in the batch has contacts, and results may be absent."""
        not_found = {'numErrors': 3, 'status': 'COMPLETE',
                     'errors': [{'category': 'OBJECT_NOT_FOUND'}]}
        for body in ({**not_found, 'results': []}, not_found):
            with self.subTest(has_results='results' in body):
                bad = MagicMock()
                bad.json.return_value = body
                self.written.clear()
                self.sync([10, 20, 30], [bad])
                self.assertEqual(self.pairs(), [])
                self.assertEqual(self.offset(), {'offset': 30})

    def test_object_not_found_does_not_hide_a_page_cursor(self):
        not_found = [{'category': 'OBJECT_NOT_FOUND'}]
        self.sync([10, 20], [response([row('10', ['101'], after='a1')], numErrors=1, errors=not_found),
                             response([row('10', ['102'])])])

        self.assertEqual(self.bodies()[1], {'inputs': [{'id': '10', 'after': 'a1'}]})
        self.assertEqual(self.pairs(), [(10, 101), (10, 102)])

    def test_unexpected_error_after_tolerated_ones_still_fails(self):
        mixed = [{'category': 'OBJECT_NOT_FOUND'}, {'category': 'RATE_LIMITS'}]
        with self.assertRaises(RuntimeError) as ctx:
            self.sync([10], [response([row('10', ['101'])], numErrors=2, errors=mixed)])
        self.assertIn("['RATE_LIMITS']", str(ctx.exception))
        self.mock_write_state.assert_not_called()

    def test_null_or_empty_paging_means_no_more_pages(self):
        for paging in (None, {}, {'next': None}, {'next': {}}, {'prev': {'before': 'b'}}):
            with self.subTest(paging=paging):
                self.written.clear()
                result = row('10', ['101'])
                result['paging'] = paging
                self.sync([10], [response([result])])
                self.assertEqual(self.mock_post.call_count, 1)
                self.assertEqual(self.pairs(), [(10, 101)])

    def test_multiple_association_labels_emit_a_single_record(self):
        self.sync([10], [response([row('10', ['101'], types=(1, 279, 7))])])
        self.assertEqual(self.pairs(), [(10, 101)])

    def test_repeated_contact_for_the_same_company_is_written_once(self):
        self.sync([10], [response([row('10', ['101', '101', '102'])])])
        self.assertEqual(self.pairs(), [(10, 101), (10, 102)])

    def test_deduplication_is_scoped_to_a_single_page(self):
        """Pages of a company never overlap, so the set is not kept across pages (bounded memory)."""
        self.sync([10], [response([row('10', ['101', '102'], after='a1')]),
                         response([row('10', ['101'])])])

        self.assertEqual(self.pairs(), [(10, 101), (10, 102), (10, 101)])

    # unfinished batches
    def test_unfinished_batch_status_raises_without_writing_or_advancing_state(self):
        for status in ('PENDING', 'PROCESSING', 'CANCELED'):
            with self.subTest(status=status):
                self.written.clear()
                with self.assertRaises(RuntimeError) as ctx:
                    self.sync([10, 20], [response([], status=status)])
                self.assertIn(f'did not complete: {status}', str(ctx.exception))
                self.assertEqual(self.pairs(), [])
                self.assertEqual(self.offset(), {})
        self.mock_write_state.assert_not_called()

    def test_unfinished_status_on_a_later_page_raises_without_advancing_state(self):
        with self.assertRaises(RuntimeError):
            self.sync([10], [response([row('10', ['101'], after='a1')]),
                             response([], status='PROCESSING')])

        self.assertEqual(self.pairs(), [(10, 101)])           # first page was already written
        self.mock_write_state.assert_not_called()
        self.assertEqual(self.offset(), {})

    def test_complete_and_missing_status_are_accepted(self):
        for body in ({'status': 'COMPLETE', 'results': [row('10', ['101'])]},
                     {'results': [row('10', ['101'])]}):
            with self.subTest(status=body.get('status')):
                self.written.clear()
                ok = MagicMock()
                ok.json.return_value = body
                self.sync([10], [ok])
                self.assertEqual(self.pairs(), [(10, 101)])
                self.assertEqual(self.offset(), {'offset': 10})

    def test_repeated_cursor_for_a_company_raises(self):
        with self.assertRaises(RuntimeError) as ctx:
            self.sync([10], [response([row('10', ['101'], after='same')]),
                             response([row('10', ['102'], after='same')])])

        self.assertIn('same page cursor twice', str(ctx.exception))
        self.assertEqual(self.mock_post.call_count, 2)        # no endless loop
        self.mock_write_state.assert_not_called()

    def test_identical_cursors_for_different_companies_are_allowed(self):
        self.sync([10, 20], [response([row('10', ['101'], after='shared'), row('20', ['201'], after='shared')]),
                             response([row('10', ['102']), row('20', ['202'])])])

        self.assertCountEqual(self.pairs(), [(10, 101), (10, 102), (20, 201), (20, 202)])

    def test_missing_results_raises_runtime_error(self):
        for body in ({}, {'results': None}, {'status': 'COMPLETE'}):
            with self.subTest(body=body):
                bad = MagicMock()
                bad.json.return_value = body
                with self.assertRaises(RuntimeError) as ctx:
                    self.sync([10], [bad])
                self.assertIn('Unexpected API response', str(ctx.exception))
        self.mock_write_state.assert_not_called()

    def test_empty_company_list_makes_no_request(self):
        state = {'currently_syncing': STREAM}
        with patch.object(Client, 'post_search_endpoint') as mock_post:
            self.assertIs(self.stream.sync_batch(state, [], self.mdata), state)
        mock_post.assert_not_called()

    def test_the_stream_is_only_synced_in_batches_by_its_parent(self):
        with self.assertRaises(NotImplementedError):
            self.stream.sync({})


# ------------------------------------------------------------------------------------------------ with the parent
def companies_entry(**kwargs):
    properties = {"id": STRING, "updatedAt": DATETIME, "properties": {"type": ["null", "object"]}}
    return catalog_entry("companies", properties, key_properties=("id",), replication_key="updatedAt", **kwargs)


def cbc_entry(selected=True):
    return catalog_entry(STREAM, {"company-id": INTEGER, "contact-id": INTEGER}, key_properties=("company-id", "contact-id"),
                         replication_method="FULL_TABLE", parent="companies", selected=selected)


def modified(company_id):
    return {"id": str(company_id), "updatedAt": "2024-03-01T00:00:00.000Z"}


def company_list(ids, after=None):
    body = {"results": [modified(i) for i in ids]}
    if after is not None:
        body["paging"] = {"next": {"after": str(after)}}
    return body


def listing(body):
    mock = MagicMock()
    mock.json.return_value = body
    return mock


class ParentRouter:
    """GET side effect: the company listing pages."""

    def __init__(self, *listings):
        self.listings, self.calls = list(listings), []

    def __call__(self, url, params=None):
        self.calls.append((url, dict(params) if params else None))
        page = self.listings.pop(0)
        if isinstance(page, Exception):
            raise page
        return listing(page)


class ParentPost:
    """
    POST side effect: the batch read of the companies themselves (answered here), and the scripted association
    batch reads. `calls` / `bodies` only cover the association requests.
    """

    def __init__(self, *associations):
        self.associations = Script(*associations)
        self.company_reads = []

    def __call__(self, url, body=None, *args, **kwargs):
        if url == get_url("companies_batch_read"):
            self.company_reads.append(body)
            return listing({"status": "COMPLETE", "results": [
                {"id": item["id"], "properties": {}, "propertiesWithHistory": {}}
                for item in body["inputs"]]})
        return self.associations(url, body, *args, **kwargs)

    @property
    def calls(self):
        return self.associations.calls

    @property
    def bodies(self):
        return self.associations.bodies


class TestWithTheParentStream(unittest.TestCase):

    def run_companies(self, listings, posts, state=None, child=True):
        entries = [companies_entry()] + ([cbc_entry()] if child else [])
        get, post = ParentRouter(*listings), ParentPost(*posts)
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=get, post=post):
            new_state = run_stream("companies", {} if state is None else state, *entries)
        return new_state, output, get, post

    def not_found(self):
        return response([], numErrors=1, errors=[{'category': 'OBJECT_NOT_FOUND'}])

    def test_company_ids_are_handed_over_in_batches_of_250_and_a_remainder(self):
        ids = list(range(1, 301))
        _, output, _, post = self.run_companies([company_list(ids)], [self.not_found(), self.not_found()])
        self.assertEqual([len(b['inputs']) for b in post.bodies], [250, 50])
        self.assertEqual(post.bodies[0]['inputs'][0], {'id': 1})
        self.assertEqual(post.bodies[1]['inputs'][0], {'id': 251})
        self.assertEqual(output.count("companies"), 300)
        self.assertEqual([len(b['inputs']) for b in post.company_reads], [50] * 6)    # read with history, 50 at a time

    def test_associations_are_written_for_the_companies_of_the_batch_and_the_offset_is_cleared_at_the_end(self):
        state, output, _, _ = self.run_companies([company_list([21, 22])], [response([row('21', ['901', '902'])])])
        self.assertEqual([(r['company-id'], r['contact-id']) for r in output.of(STREAM)], [(21, 901), (21, 902)])
        self.assertNotIn('offset', state['bookmarks'].get(STREAM, {}))

    def test_the_child_schema_has_no_bookmark_properties_and_no_alias(self):
        _, output, _, _ = self.run_companies([company_list([21])], [self.not_found()])
        self.assertIn((STREAM, ['company-id', 'contact-id'], None, None), output.schemas)

    def test_child_records_have_no_alias(self):
        entries = [companies_entry(alias="hubspot_companies"), cbc_entry()]
        get, post = ParentRouter(company_list([21])), ParentPost(response([row('21', ['901'])]))
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=get, post=post):
            run_stream("companies", {}, *entries)
        self.assertEqual(output.count("hubspot_companies"), 1)
        self.assertEqual(output.count(STREAM), 1)

    def test_only_recently_modified_companies_are_handed_over(self):
        state = {"bookmarks": {"companies": {"updatedAt": "2024-04-01T00:00:00.000000Z"}}}
        _, output, _, post = self.run_companies([company_list([21, 22])], [], state=state)
        self.assertEqual(post.calls, [])                  # 2024-03-01 is older than the bookmark: nothing to read
        self.assertEqual(output.count("companies"), 0)

    def test_no_association_calls_when_the_child_is_not_selected(self):
        _, output, _, post = self.run_companies([company_list([21])], [], child=False)
        self.assertEqual(post.calls, [])
        self.assertEqual(output.count(STREAM), 0)

    def test_the_offset_of_the_child_never_replaces_the_listing_cursor_of_the_parent(self):
        """A company id is not a proven listing cursor, so only the stored `after` of `companies` is used to resume."""
        for companies_cursor, child_offset in [(30, 25), (5, 12), (None, 10)]:
            with self.subTest(companies=companies_cursor, child=child_offset):
                bookmarks = {STREAM: {"offset": {"offset": child_offset}}}
                if companies_cursor is not None:
                    bookmarks["companies"] = {"offset": {"after": str(companies_cursor)}}
                _, _, get, _ = self.run_companies([company_list([])], [], state={"bookmarks": bookmarks})
                self.assertEqual(get.calls[0][1].get("after"), None if companies_cursor is None else str(companies_cursor))

    def test_an_offset_left_by_the_child_does_not_become_the_cursor_next_to_a_legacy_company_offset(self):
        bookmarks = {STREAM: {"offset": {"offset": 12}}, "companies": {"offset": {"offset": 5}}}
        _, _, get, _ = self.run_companies([company_list([])], [], state={"bookmarks": bookmarks})
        self.assertNotIn("after", get.calls[0][1])

    def test_without_an_interrupted_batch_the_parent_cursor_is_left_alone(self):
        state = {"bookmarks": {"companies": {"offset": {"after": "30"}}}}
        _, _, get, _ = self.run_companies([company_list([])], [], state=state)
        self.assertEqual(get.calls[0][1]["after"], "30")

    def test_a_failing_batch_stops_the_parent_and_keeps_the_offset_for_the_next_run(self):
        with self.assertRaises(RuntimeError):
            self.run_companies([company_list([21, 22])], [response([], status='PROCESSING')])

    def sync_until_failure(self, listings, posts, state=None):
        """Run `companies` with its child until it fails; return what was written and the last state persisted."""
        entries = [companies_entry(), cbc_entry()]
        get, post = ParentRouter(*listings), ParentPost(*posts)
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=get, post=post):
            with self.assertRaises(RuntimeError):
                run_stream("companies", {} if state is None else state, *entries)
        return output, output.states[-1], get

    def pairs(self, output):
        return [(r['company-id'], r['contact-id']) for r in output.of(STREAM)]

    def test_the_associations_of_a_page_are_written_before_the_cursor_of_the_next_page_is_stored(self):
        """
        Regression: the pager stored the cursor of page 2 while the ids of page 1 were still buffered (fewer than
        a batch of 250), so a failure on page 2 lost the associations of page 1 for good. The state of a resumed
        sync then started at page 2.
        """
        page_one = company_list([1, 2, 3], after=4)
        associations = response([row('1', ['101']), row('2', ['102']), row('3', ['103'])])
        output, persisted, _ = self.sync_until_failure([page_one, RuntimeError("page 2 unavailable")], [associations])

        self.assertEqual(self.pairs(output), [(1, 101), (2, 102), (3, 103)])
        self.assertEqual(persisted["bookmarks"]["companies"]["offset"], {"after": "4"})

        # the cursor is only persisted after the three companies and their three associations were written
        stored_at = next(i for i, state in enumerate(output.states)
                         if state["bookmarks"]["companies"].get("offset") == {"after": "4"})
        records_before, states_seen = 0, 0
        for event in output.events:
            if event == "state":
                if states_seen == stored_at:
                    break
                states_seen += 1
            elif event == "record":
                records_before += 1
        self.assertEqual(records_before, 3 + 3)

    def test_a_sync_resumed_after_a_failure_between_parent_pages_extracts_every_association_once(self):
        page_one = company_list([1, 2, 3], after=4)
        first, persisted, _ = self.sync_until_failure(
            [page_one, RuntimeError("page 2 unavailable")],
            [response([row('1', ['101']), row('2', ['102']), row('3', ['103'])])])

        # resume from the state that was persisted when the first run died
        _, second, get, _ = self.run_companies(
            [company_list([4, 5])], [response([row('4', ['104']), row('5', ['105'])])], state=persisted)

        self.assertEqual(get.calls[0][1]["after"], "4")                       # resumed at page 2, not at page 1
        self.assertEqual(self.pairs(second), [(4, 104), (5, 105)])
        extracted = self.pairs(first) + self.pairs(second)
        self.assertEqual(sorted(extracted), [(1, 101), (2, 102), (3, 103), (4, 104), (5, 105)])   # none lost, none twice

    def test_a_failure_while_the_associations_of_a_page_are_written_reads_that_page_again(self):
        page_one = company_list([1, 2, 3], after=4)
        # the association batch read of page 1 fails: the cursor of page 2 must not have been stored
        output, persisted, _ = self.sync_until_failure([page_one], [response([], status='PROCESSING')])
        self.assertNotIn("after", persisted["bookmarks"]["companies"].get("offset", {}))
        self.assertEqual(self.pairs(output), [])

        _, second, get, _ = self.run_companies(
            [page_one, company_list([4])],
            [response([row('1', ['101']), row('2', ['102']), row('3', ['103'])]), response([row('4', ['104'])])],
            state=persisted)
        self.assertNotIn("after", get.calls[0][1])                             # page 1 again: nothing is skipped
        self.assertEqual(self.pairs(second), [(1, 101), (2, 102), (3, 103), (4, 104)])

    def test_the_child_progress_marker_is_cleared_when_the_sync_completes(self):
        state, _, _, _ = self.run_companies([company_list([1, 2], after=3), company_list([3])],
                                            [response([row('1', ['101'])]), response([row('3', ['103'])])])
        self.assertNotIn("offset", state["bookmarks"].get(STREAM, {}))
        self.assertNotIn("offset", state["bookmarks"]["companies"])

    # ---------------------------------------------------------------- failures while associations are written
    def sync_with_a_failing_association_write(self, listings, posts, fail_at):
        """
        Like `sync_until_failure`, but the run dies while the `fail_at`-th association record is being written
        (the record is not emitted). Returns what was written, the last persisted state and the listing calls.
        """
        entries = [companies_entry(), cbc_entry()]
        get, post = ParentRouter(*listings), ParentPost(*posts)
        written = {"associations": 0}
        with frozen_now(), fake_schemas(*entries), capture_singer() as output, fake_api(request=get, post=post):
            recorder = singer.write_record

            def failing_write(stream, record, *args, **kwargs):
                if stream == STREAM:
                    written["associations"] += 1
                    if written["associations"] == fail_at:
                        raise RuntimeError("the target went away")
                return recorder(stream, record, *args, **kwargs)

            with patch("singer.write_record", side_effect=failing_write), self.assertRaises(RuntimeError):
                run_stream("companies", {}, *entries)
        return output, output.states[-1], get

    @staticmethod
    def by_primary_key(*outputs):
        """Every record written, by primary key; a key written twice must carry the very same record."""
        keys = {"companies": lambda r: r["id"], STREAM: lambda r: (r["company-id"], r["contact-id"])}
        seen, repeated = {}, []
        for output in outputs:
            for stream, key in keys.items():
                for record in output.of(stream):
                    identity = (stream, key(record))
                    if identity in seen:
                        repeated.append(identity)
                        assert seen[identity] == record, f"{identity} was written twice with different content"
                    seen[identity] = record
        return seen, repeated

    def test_a_failure_partway_through_the_associations_of_the_first_page_reads_the_page_again(self):
        page_one = company_list([1, 2, 3])
        associations = response([row('1', ['101', '102']), row('2', ['103']), row('3', ['104'])])
        first, persisted, _ = self.sync_with_a_failing_association_write([page_one], [associations], fail_at=2)

        self.assertEqual(self.pairs(first), [(1, 101)])                          # died while writing (1, 102)
        self.assertNotIn("after", persisted["bookmarks"]["companies"].get("offset", {}))
        self.assertNotIn("offset", persisted["bookmarks"].get(STREAM, {}))     # the batch did not complete

        _, second, get, _ = self.run_companies(
            [company_list([1, 2, 3], after=4), company_list([4])],
            [associations, response([row('4', ['105'])])], state=persisted)

        self.assertNotIn("after", get.calls[0][1])                              # the first page again, from the start
        expected = [(1, 101), (1, 102), (2, 103), (3, 104), (4, 105)]
        self.assertEqual(sorted(self.pairs(second)), expected)                  # nothing skipped
        seen, repeated = self.by_primary_key(first, second)
        self.assertEqual(sorted(k for s, k in seen if s == STREAM), expected)
        # at-least-once: only what was already written (and was re-read) is written again, keyed identically
        self.assertEqual(sorted(repeated), [("companies", "1"), ("companies", "2"), ("companies", "3"), (STREAM, (1, 101))])

    def test_a_failure_partway_through_the_associations_of_a_later_page_only_reads_that_page_again(self):
        page_one = company_list([1, 2, 3], after=4)
        page_two = company_list([4, 5])
        posts = [response([row('1', ['101']), row('2', ['102']), row('3', ['103'])]),
                 response([row('4', ['104']), row('5', ['105'])])]
        first, persisted, _ = self.sync_with_a_failing_association_write([page_one, page_two], posts, fail_at=5)

        self.assertEqual(self.pairs(first), [(1, 101), (2, 102), (3, 103), (4, 104)])
        self.assertEqual(persisted["bookmarks"]["companies"]["offset"], {"after": "4"})   # page 2 not completed

        _, second, get, _ = self.run_companies([page_two], [posts[1]], state=persisted)

        self.assertEqual(get.calls[0][1]["after"], "4")                         # page 1 is not read again
        self.assertEqual(self.pairs(second), [(4, 104), (5, 105)])
        seen, repeated = self.by_primary_key(first, second)
        self.assertEqual(sorted(k for s, k in seen if s == STREAM),
                         [(1, 101), (2, 102), (3, 103), (4, 104), (5, 105)])    # nothing skipped
        # only page 2 repeats: its companies were all written before the failure, one association was
        self.assertEqual(sorted(repeated), [("companies", "4"), ("companies", "5"), (STREAM, (4, 104))])

    # ---------------------------------------------------------------- state propagation
    def test_parent_cursor_writes_and_child_progress_never_discard_each_other_or_the_bookmarks(self):
        listings = [company_list([1, 2], after=3), company_list([3, 4], after=5), company_list([5])]
        posts = [response([row('1', ['101'])]), response([row('3', ['103'])]), response([row('5', ['105'])])]
        final, output, _, _ = self.run_companies(listings, posts)

        def snapshot(state):
            companies = state["bookmarks"].get("companies", {})
            return companies.get("offset"), state["bookmarks"].get(STREAM, {}).get("offset"), companies.get("current_sync_start")

        stored = [snapshot(state) for state in output.states]
        # when the cursor of page N + 1 is stored, the child progress of page N is still there ...
        self.assertIn(({"after": "3"}, {"offset": 2}, FRESH), stored)
        self.assertIn(({"after": "5"}, {"offset": 4}, FRESH), stored)
        # ... and the stamp of the sync start survives every cursor and child write until the end
        self.assertTrue(all(current_sync_start == FRESH for _, _, current_sync_start in stored[:-1]))
        # at the end both markers are gone and the bookmark was written
        self.assertEqual(snapshot(final), (None, None, None))
        self.assertEqual(final["bookmarks"]["companies"]["updatedAt"], "2024-03-01T00:00:00.000000Z")

    def test_the_pager_and_the_child_work_on_the_same_state_object(self):
        state = {"currently_syncing": "companies", "bookmarks": {"other": {"x": 1}}}
        final, _, _, _ = self.run_companies([company_list([1], after=2), company_list([2])],
                                            [response([row('1', ['101'])]), response([row('2', ['102'])])], state=state)
        self.assertIs(final, state)
        self.assertEqual(final["bookmarks"]["other"], {"x": 1})
        self.assertEqual(final["currently_syncing"], "companies")

    # ---------------------------------------------------------------- state written by the previous implementation
    def test_state_of_the_previous_build_with_a_cursor_ahead_of_a_stale_child_offset(self):
        """
        6.0.0 before the fix could store the cursor of the next page while company ids were still unflushed.
        Such a state resumes at the stored cursor: what was lost cannot be recovered from the state (see the
        changelog), but the stale child offset is ignored, overwritten by the first batch and cleared at the end.
        """
        stale = {"bookmarks": {"companies": {"offset": {"after": "40"}, "current_sync_start": FRESH},
                               STREAM: {"offset": {"offset": 25}}}}
        final, output, get, _ = self.run_companies([company_list([41, 42])], [response([row('41', ['901'])])], state=stale)

        self.assertEqual(get.calls[0][1]["after"], "40")                        # the cursor wins, not the child's 25
        self.assertEqual(self.pairs(output), [(41, 901)])
        self.assertIn({"offset": 42}, [s["bookmarks"].get(STREAM, {}).get("offset") for s in output.states])
        self.assertNotIn("offset", final["bookmarks"].get(STREAM, {}))
        self.assertNotIn("offset", final["bookmarks"]["companies"])

    def test_state_of_the_previous_build_with_a_child_offset_and_no_parent_cursor_restarts_the_listing(self):
        stale = {"bookmarks": {STREAM: {"offset": {"offset": 25}}}}
        final, _, get, _ = self.run_companies([company_list([1])], [response([row('1', ['101'])])], state=stale)
        self.assertNotIn("after", get.calls[0][1])
        self.assertNotIn("offset", final["bookmarks"].get(STREAM, {}))


if __name__ == "__main__":
    unittest.main()
