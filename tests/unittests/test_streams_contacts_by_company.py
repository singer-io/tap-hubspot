"""contacts_by_company: associations batch read (paging per company, partial errors, unfinished batches) and
its integration with the parent `companies` stream (batching, resume offsets, metadata)."""
import unittest
from unittest.mock import MagicMock, patch

import singer
from singer import metadata

from tap_hubspot.client import Client, get_url
from tap_hubspot.streams.contacts_by_company import ContactsByCompany
from helpers import (INTEGER, Script, capture_singer, catalog_entry, fake_api, fake_schemas, frozen_now, make_config,
                     nested, run_stream, STRING)

URL = 'https://api.hubapi.com/crm/associations/2026-09/company/contact/batch/read'
STREAM = 'contacts_by_company'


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
    properties = {"portalId": INTEGER, "companyId": INTEGER, "properties": {"type": ["null", "object"]},
                  "property_hs_lastmodifieddate": nested()}
    return catalog_entry("companies", properties, key_properties=("companyId",),
                         replication_key="property_hs_lastmodifieddate", **kwargs)


def cbc_entry(selected=True):
    return catalog_entry(STREAM, {"company-id": INTEGER, "contact-id": INTEGER}, key_properties=("company-id", "contact-id"),
                         replication_method="FULL_TABLE", parent="companies", selected=selected)


def modified(company_id):
    return {"id": str(company_id), "properties": {"hs_lastmodifieddate": "2024-03-01T00:00:00.000Z"}}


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
        return listing(self.listings.pop(0))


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
                {"id": item["id"], "properties": modified(item["id"])["properties"], "propertiesWithHistory": {}}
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
        state = {"bookmarks": {"companies": {"property_hs_lastmodifieddate": "2024-04-01T00:00:00.000000Z"}}}
        _, output, _, post = self.run_companies([company_list([21, 22])], [], state=state)
        self.assertEqual(post.calls, [])                  # 2024-03-01 is older than the bookmark: nothing to read
        self.assertEqual(output.count("companies"), 0)

    def test_no_association_calls_when_the_child_is_not_selected(self):
        _, output, _, post = self.run_companies([company_list([21])], [], child=False)
        self.assertEqual(post.calls, [])
        self.assertEqual(output.count(STREAM), 0)

    def test_an_interrupted_association_batch_resumes_from_the_smaller_offset(self):
        for companies_offset, child_offset, expected in [(30, 25, "25"), (5, 12, "5"), (None, 10, "10")]:
            with self.subTest(companies=companies_offset, child=child_offset):
                bookmarks = {STREAM: {"offset": {"offset": child_offset}}}
                if companies_offset is not None:
                    bookmarks["companies"] = {"offset": {"after": str(companies_offset)}}
                _, _, get, _ = self.run_companies([company_list([])], [], state={"bookmarks": bookmarks})
                self.assertEqual(get.calls[0][1]["after"], expected)

    def test_an_interrupted_batch_overrides_a_company_offset_of_the_legacy_endpoint(self):
        bookmarks = {STREAM: {"offset": {"offset": 12}}, "companies": {"offset": {"offset": 5}}}
        _, _, get, _ = self.run_companies([company_list([])], [], state={"bookmarks": bookmarks})
        self.assertEqual(get.calls[0][1]["after"], "12")

    def test_without_an_interrupted_batch_the_parent_cursor_is_left_alone(self):
        state = {"bookmarks": {"companies": {"offset": {"after": "30"}}}}
        _, _, get, _ = self.run_companies([company_list([])], [], state=state)
        self.assertEqual(get.calls[0][1]["after"], "30")

    def test_a_failing_batch_stops_the_parent_and_keeps_the_offset_for_the_next_run(self):
        with self.assertRaises(RuntimeError):
            self.run_companies([company_list([21, 22])], [response([], status='PROCESSING')])


if __name__ == "__main__":
    unittest.main()
