import unittest
from unittest.mock import MagicMock, patch

from tap_hubspot import _sync_contacts_by_company_batch_read


class TestContactsByCompanyBatchRead(unittest.TestCase):

    @patch('tap_hubspot.singer.write_state')
    @patch('tap_hubspot.singer.write_record')
    @patch('tap_hubspot.post_search_endpoint')
    def test_contact_id_read_from_to_object_id(self, mock_post, mock_write_record, mock_write_state):
        """The date-versioned associations response exposes the contact id as `toObjectId`."""
        response = MagicMock()
        response.json.return_value = {
            'results': [
                {'from': {'id': '10'},
                 'to': [{'toObjectId': 101, 'associationTypes': []},
                        {'toObjectId': 102, 'associationTypes': []}]},
            ]
        }
        mock_post.return_value = response

        ctx = MagicMock()
        ctx.get_catalog_from_id.return_value = {'metadata': [
            {'breadcrumb': [], 'metadata': {'selected': True}}]}

        _sync_contacts_by_company_batch_read({'currently_syncing': 'contacts_by_company'}, ctx, [10])

        self.assertEqual(
            mock_post.call_args[0][0],
            'https://api.hubapi.com/crm/associations/2026-03/company/contact/batch/read')
        records = [call[0][1] for call in mock_write_record.call_args_list]
        self.assertEqual(records, [{'company-id': 10, 'contact-id': 101},
                                   {'company-id': 10, 'contact-id': 102}])
