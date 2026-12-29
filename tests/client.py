import datetime
import random
import uuid
import string

import backoff
import requests
from base import HubspotBaseTest
from tap_tester import LOGGER
import time
from copy import deepcopy

DEBUG = False
BASE_URL = "https://api.hubapi.com"


class TestClient():
    START_DATE_FORMAT = "%Y-%m-%dT00:00:00Z"
    V3_DEALS_PROPERTY_PREFIXES = {'hs_v2_date_entered', 'hs_v2_date_exited', 'hs_v2_latest_time_in'}
    BOOKMARK_DATE_FORMAT = '%Y-%m-%dT%H:%M:%S.%fZ'
    record_create_times = {}

    ##########################################################################
    ### CORE METHODS
    ##########################################################################

    def giveup(exc):
        """Checks a response status code, returns True if unsuccessful unless rate limited."""
        if exc.response.status_code == 429:
            return False

        return exc.response is not None \
               and 400 <= exc.response.status_code < 500

    @backoff.on_exception(backoff.constant,
                          (requests.exceptions.RequestException,
                           requests.exceptions.HTTPError),
                          max_tries=5,
                          jitter=None,
                          giveup=giveup,
                          interval=3)

    def get(self, url, params=dict()):
        """Perform a GET using the standard requests method and logs the action"""
        response = requests.get(url, params=params, headers=self.HEADERS)
        LOGGER.info(f"TEST CLIENT | GET {url} STATUS: {response.status_code}")
        response.raise_for_status()
        json_response = response.json()

        return json_response

    @backoff.on_exception(backoff.constant,
                          (requests.exceptions.RequestException,
                           requests.exceptions.HTTPError),
                          max_tries=5,
                          jitter=None,
                          giveup=giveup,
                          interval=3)
    def post(self, url, data=dict(), params=dict(), debug=DEBUG):
        """Perfroma a POST using the standard requests method and log the action"""

        headers = dict(self.HEADERS)
        headers['content-type'] = "application/json"
        response = requests.post(url, json=data, params=params, headers=headers)
        LOGGER.info(
            f"TEST CLIENT | POST {url} data={data} params={params}  STATUS: {response.status_code}")
        if debug:
            LOGGER.debug(response.text)

        response.raise_for_status()

        if response.status_code == 204:
            LOGGER.warn(f"TEST CLIENT Response is empty")
            # NB: There is a simplejson.scanner.JSONDecodeError thrown when we attempt
            #     to do a response.json() on a 204 response. To get around this we just return an empty list
            #     as we assume that a 204 will not have body. A better implementation would be to catch the
            #     decode error, however were not able to get approach working.
            return []

        json_response = response.json()
        return json_response

    @backoff.on_exception(backoff.constant,
                          (requests.exceptions.RequestException,
                           requests.exceptions.HTTPError),
                          max_tries=5,
                          jitter=None,
                          giveup=giveup,
                          interval=3)
    def put(self, url, data, params=dict(), debug=DEBUG):
        """Perfroma a PUT using the standard requests method and log the action"""
        headers = dict(self.HEADERS)
        headers['content-type'] = "application/json"
        response = requests.put(url, json=data, params=params, headers=headers)
        LOGGER.info(
            f"TEST CLIENT | PUT {url} data={data} params={params}  STATUS: {response.text}")
        if debug:
            LOGGER.debug(response.text)

        response.raise_for_status()

    @backoff.on_exception(backoff.constant,
                          (requests.exceptions.RequestException,
                           requests.exceptions.HTTPError),
                          max_tries=5,
                          jitter=None,
                          giveup=giveup,
                          interval=3)
    def patch(self, url, data, params=dict(), debug=DEBUG):
        """Perfroma a PATCH using the standard requests method and log the action"""
        headers = dict(self.HEADERS)
        headers['content-type'] = "application/json"
        response = requests.patch(url, json=data, params=params, headers=headers)
        LOGGER.info(
            f"TEST CLIENT | PATCH {url} data={data} params={params}  STATUS: {response.status_code}")
        if debug:
            LOGGER.debug(response.text)

        response.raise_for_status()

    @backoff.on_exception(backoff.constant,
                          (requests.exceptions.RequestException,
                           requests.exceptions.HTTPError),
                          max_tries=5,
                          jitter=None,
                          giveup=giveup,
                          interval=3)
    def delete(self, url, params=dict(), debug=DEBUG):
        """Perfroma a POST using the standard requests method and log the action"""

        headers = dict(self.HEADERS)
        headers['content-type'] = "application/json"
        response = requests.delete(url, params=params, headers=headers)
        LOGGER.info(f"TEST CLIENT | DELETE {url} params={params}  STATUS: {response.status_code}")
        if debug:
            LOGGER.debug(response.text)
        response.raise_for_status()

    def denest_properties(self, stream, records):
        """
        Takes a list of records and checks each for a 'properties' key to denest.
        Returns the list of denested records.
        """
        for record in records:
            if record.get('properties'):
                for property_key, property_value in record['properties'].items():

                    if isinstance(property_value, dict):
                        # if any property has a versions object track it by the top level key 'properties_versions'
                        if property_value.get('versions'):
                            if not record.get('properties_versions'):
                                record['properties_versions'] = []
                            record['properties_versions'] += property_value['versions']

                    # denest each property to be a top level key
                    record[f'property_{property_key}'] = property_value

        LOGGER.info(f"TEST CLIENT | Transforming (denesting) {len(records)} {stream} records")
        return records

    def datatype_transformations(self, stream, records):
        """
        Takes a list of records and checks each for a 'properties' key to denest.
        Returns the list of denested records.
        """
        datetime_columns = {
            'owners': {'createdAt', 'updatedAt'},
        }
        if stream in datetime_columns.keys():
            for record in records:
                for column in record.keys():
                    if column in datetime_columns[stream] and isinstance(datetime_columns[stream], int):
                            record[column] = self.BaseTest.datetime_from_timestamp(
                                record[column] / 1000, self.BOOKMARK_DATE_FORMAT
                            )

        LOGGER.info(
            f"TEST CLIENT | Transforming (datatype conversions) {len(records)} {stream} records")
        return records

    ##########################################################################
    ### GET
    ##########################################################################
    ### Take pagination parameter to limit the pagination to first 2 pages tdl-16124 ###
    def read(self, stream, parent_ids=[], since='', pagination=False):

        # Resets the access_token if the expiry time is less than or equal to the current time
        if self.CONFIG["token_expires"] <= datetime.datetime.utcnow():
            self.acquire_access_token_from_refresh_token()

        if stream == 'forms':
            return self.get_forms()
        elif stream == 'form_submissions':
            return self.get_form_submissions(parent_ids, pagination=pagination)
        elif stream == 'owners':
            return self.get_owners()
        elif stream == 'companies':
            return self.get_companies(since, pagination)
        elif stream == 'contact_lists':
            return self.get_contact_lists(since, pagination=pagination)
        elif stream == 'list_memberships':
            return self.get_list_memberships(parent_ids, pagination=pagination)
        elif stream == 'contacts_by_company':
            return self.get_contacts_by_company(parent_ids, pagination)
        elif stream == 'engagements':
            return self.get_engagements(pagination)
        elif stream == 'campaigns':
            return self.get_campaigns()
        elif stream == 'deals':
            return self.get_deals()
        elif stream == 'workflows':
            return self.get_workflows()
        elif stream == 'contacts':
            return self.get_contacts(pagination)
        elif stream == 'deal_pipelines':
            return self.get_deal_pipelines()
        elif stream == 'email_events':
            return self.get_email_events(pagination)
        elif stream == 'subscription_changes':
            return self.get_subscription_changes(since, pagination)
        elif stream == "tickets":
            return self.get_tickets(pagination)
        elif stream in ["cars", "co_firsts", "custom_object_contacts"]:
            return self.get_custom_objects(stream)
        elif stream == "custom_object_campaigns":
            # Custom object endpoints must be accessed using the names specified in the source.
            return self.get_custom_objects("custom_object_campaigns", source_name="campaigns")
        else:
            raise NotImplementedError

    def get_campaigns(self):
        """
        Get all campaigns by id, then grab the details of each campaign.
        """
        campaign_by_id_url = f"{BASE_URL}/email/public/v1/campaigns/by-id"
        campaign_url = f"{BASE_URL}/email/public/v1/campaigns/"

        # get all campaigns by-id
        response = self.get(campaign_by_id_url)
        campaign_ids = [campaign['id'] for campaign in response['campaigns']]

        # get the detailed record corresponding to each campagin-id
        records = []
        for campaign_id in campaign_ids:
            url = f"{campaign_url}{campaign_id}"
            response = self.get(url)
            records.append(response)

        return records

    def _get_company_by_id(self, company_id):
        url = f"{BASE_URL}/companies/v2/companies/{company_id}"
        response = self.get(url)
        return response

    def get_companies(self, since='', pagination=False):
        """
        Get all companies by paginating using 'hasMore' and 'offset'.
        """
        page_size = self.BaseTest.expected_metadata().get('companies', {}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/companies/v2/companies/paged"
        if not since:
            since = self.start_date_strf

        if not isinstance(since, datetime.datetime):
            since = datetime.datetime.strptime(since, self.START_DATE_FORMAT)
        params = {'properties': ["createdate", "hs_lastmodifieddate"]}
        records = []

        # paginating through all the companies
        companies = []
        has_more = True
        while has_more:

            response = self.get(url, params=params)

            for company in response['companies']:
                if company['properties']['hs_lastmodifieddate']:
                    company_timestamp = datetime.datetime.fromtimestamp(
                        company['properties']['hs_lastmodifieddate']['timestamp'] / 1000
                    )
                else:
                    company_timestamp = datetime.datetime.fromtimestamp(
                        company['properties']['createdate']['timestamp'] / 1000
                    )

                if company_timestamp >= since:
                    companies.append(company)

            has_more = response['has-more']
            params['offset'] = response['offset']
            if pagination and len(companies) > page_size+10:
                break

        # get the details of each company
        for company in companies:
            response = self._get_company_by_id(company['companyId'])
            records.append(response)

        records = self.denest_properties('companies', records)

        return records

    def get_contact_lists(self, since='', list_id='', pagination=False):
        """
        Get all contact_lists by paginating using 'has-more' and 'offset'.
        """
        url = f"{BASE_URL}/crm/lists/2026-09/search"

        if list_id:
            url = f"{BASE_URL}/crm/lists/2026-09/{list_id}"
            response = self.get(url)

            return response['list']

        body = {'count': 250}
        return self.post(url, data=body)['lists']

    def _get_contacts_by_pks(self, contact_id):
        """
        Get a specific contact_id by pk value
        HubSpot API https://developers.hubspot.com/docs/api/crm/contact_id
        """
        url = f"{BASE_URL}/crm/objects/2026-09/contacts/{contact_id}?associations=ticket,company,deals"
        response = self.get(url)
        return response

    def get_contacts_properties(self):
        """
        Get contacts properties.
        HubSpot API https://developers.hubspot.com/docs/api/crm/contacts
        """
        url = f"{BASE_URL}/crm/properties/2026-09/contacts"
        # records = []
        records = self.get(url)

        return ",".join([record["name"] for record in records["results"]])

    def get_contacts(self, pagination=False, archived=False):
        """
        Get all contacts.
        HubSpot API https://developers.hubspot.com/docs/api/crm/contacts
        """
        page_size = self.BaseTest.expected_metadata().get('contacts',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/crm/objects/2026-09/contacts"
        replication_key = list(self.replication_keys["contacts"])[0]
        records = []

        params = {"limit": page_size, "associations": "tickets,company,deals", 'properties': self.get_contacts_properties(), "archived": archived}
        while True:
            response = self.get(url, params=params)

            records.extend([record
                    for record in response["results"]
                    if record[replication_key] >= self.start_date_strf.replace('.Z', '.000Z')])

            if not response.get("paging"):
                break
            if page_size and len(records) > page_size+10:
                break
            params["after"] = response.get("paging").get("next").get("after")

        records = self.denest_properties('contacts', records)
        return records

    def get_contacts_by_company(self, parent_ids, pagination=False):
        """
        Get all contacts_by_company iterating over compnayId's and
        paginating using 'hasMore' and 'vidOffset'. This stream is essentially
        a join on contacts and companies.
        NB: This stream is a CHILD of 'companies'. If any test needs to pull expected
            data from this endpoint, it requires getting all 'companies' data and then
            pulling the 'companyId' from each record to perform the corresponding get here.
        """

        page_size = self.BaseTest.expected_metadata().get('contacts_by_company', {}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/companies/v2/companies/{{}}/vids"
        params = {'count': page_size}
        records = []

        for parent_id in parent_ids:
            child_url = url.format(parent_id)
            has_more = True
            while has_more:

                response = self.get(child_url, params=params)
                for vid in response.get('vids', {}):
                    records.extend([{'company-id': parent_id,
                                     'contact-id': vid}])

                has_more = response['hasMore']
                params['vidOffset'] = response['vidOffset']
                if pagination and len(records) > page_size+10:
                    break

            params = {'count': page_size}

        return records

    def get_list_memberships(self, parent_ids, pagination=False):
        page_size = self.BaseTest.expected_metadata().get('list_memberships', {}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/crm/lists/2026-09/{{}}/memberships"
        records = []

        for parent_id in parent_ids:
            params = {'count': page_size}
            while True:
                child_url = url.format(parent_id)
                response = self.get(child_url, params=params)

                for record in response.get("results", []):
                    record['listId'] = parent_id
                    records.append(record)

                if not response.get("paging"):
                    break
                if pagination and len(records) > page_size+10:
                    break
                params["after"] = response.get("paging").get("next").get("after")

        return records

    def get_form_submissions(self, parent_ids, pagination=False):
        page_size = self.BaseTest.expected_metadata().get('form_submissions', {}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/form-integrations/v1/submissions/forms/{{}}"
        records = []

        for parent_id in parent_ids:
            params = {'count': page_size}
            while True:
                child_url = url.format(parent_id)
                response = self.get(child_url, params=params)

                for record in response.get("results", []):
                    record['formId'] = parent_id
                    records.append(record)

                if not response.get("paging"):
                    break
                if pagination and len(records) > page_size+10:
                    break
                params["after"] = response.get("paging").get("next").get("after")

        return records

    def get_deal_pipelines(self):
        """
        Get all deal_pipelines.
        """
        url = f"{BASE_URL}/crm/pipelines/2026-09/deals"
        records = []

        response = self.get(url)
        response = response.get('results', [])
        records.extend(response)

        records = self.denest_properties('deal_pipelines', records)
        return records

    def _get_deals_by_pk(self, deal_id):
        url = f"{BASE_URL}/deals/v1/deal/{deal_id}"
        params = {'includeAllProperties': True}
        response = self.get(url, params=params)

        return response

    def get_deals(self):
        """
        Get all deals from the v1 endpoiint by paginating using 'hasMore' and 'offset'.
        For each deals record denest 'properties' so that they are prefxed with 'property_'
        and located at the top level.
        """
        v1_url = f"{BASE_URL}/deals/v1/deal/paged"

        v1_params = {'includeAllProperties': True,
                     'allPropertiesFetchMode': 'latest_version',
                     'properties': []}
        replication_key = list(self.replication_keys['deals'])[0]
        records = []

        # hit the v1 endpoint to get the record
        has_more = True
        while has_more:
            response = self.get(v1_url, params=v1_params)
            records.extend([record for record in response['deals']
                            # Here replication key of the deals stream is derived from "hs_lastmodifieddate" field.
                            if record['properties']["hs_lastmodifieddate"][
                                'timestamp'] >= self.start_date])
            has_more = response['hasMore']
            v1_params['offset'] = response['offset']

        # batch the v1 response ids into groups of 100
        v1_ids = [{'id': str(record['dealId'])} for record in records]
        batches = []
        batch_size = 100
        for i in range(0, len(v1_ids), batch_size):
            batches.append(v1_ids[i:i + batch_size])

        # hit the date-based CRM endpoint to get the special hs_<whatever> fields from 'properties'
        crm_batch_url = f"{BASE_URL}/crm/objects/2026-09/deals/batch/read"
        crm_property = ['hs_v2_date_entered_appointmentscheduled']
        crm_records = []
        for batch in batches:
            data = {'inputs': batch,
                    'properties': crm_property}
            crm_response = self.post(crm_batch_url, data)
            crm_records += crm_response['results']

        # pull the desired properties from the CRM records and add them to correspond v1 records
        for crm_record in crm_records:
            for record in records:
                if crm_record['id'] == str(record['dealId']):
                    # don't include the CRM property if the value is None
                    non_null_crm_properties = {crm_property_key: crm_property_value
                                               for crm_property_key, crm_property_value in
                                               crm_record['properties'].items()
                                               if crm_property_value is not None}

                    # only grab CRM properties with a specific prefix
                    trimmed_crm_properties = {crm_property_key: crm_property_value
                                              for crm_property_key, crm_property_value in
                                              non_null_crm_properties.items()
                                              if any([crm_property_key.startswith(prefix)
                                                      for prefix in
                                                      self.V3_DEALS_PROPERTY_PREFIXES])}

                    # the CRM properties must be restructured into objects to match v1
                    crm_properties = {crm_property_key: {'value': crm_property_value}
                                      for crm_property_key, crm_property_value in
                                      trimmed_crm_properties.items()}

                    # add the CRM record properties to the v1 record
                    record['properties'].update(crm_properties)

        records = self.denest_properties('deals', records)
        return records

    def get_email_events(self, recipient='', pagination=False):
        """
        Get all email_events by paginating using 'hasMore' and 'offset'.
        """
        page_size = self.BaseTest.expected_metadata().get('email_events',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/email/public/v1/events"
        replication_key = list(self.replication_keys['email_events'])[0]
        params = {'count': page_size}
        if recipient:
            params['recipient'] = recipient
        records = []

        has_more = True
        while has_more:
            response = self.get(url, params=params)

            records.extend([record for record in response['events']
                            if record['created'] >= self.start_date])

            has_more = response['hasMore']
            params['offset'] = response['offset']
            if pagination and len(records) > page_size+10:
                break

        return records

    def _get_engagements_by_pk(self, engagement_id):
        """
        Get a specific engagement reocrd using it's id
        """
        url = f"{BASE_URL}/engagements/v1/engagements/{engagement_id}"

        response = self.get(url)

        # added by tap
        response['engagement_id'] = response['engagement']['id']
        response['lastUpdated'] = response['engagement']['lastUpdated']

        return response

    def get_engagements(self, pagination=False):
        """
        Get all engagements by paginating using 'hasMore' and 'offset'.
        """
        page_size = self.BaseTest.expected_metadata().get('engagements',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/engagements/v1/engagements/paged"
        replication_key = list(self.replication_keys['engagements'])[0]
        params = {'limit': page_size}
        records = []

        has_more = True
        while has_more:

            response = self.get(url, params=params)
            for result in response['results']:
                if result['engagement'][replication_key] >= self.start_date:
                    result['engagement_id'] = result['engagement']['id']
                    result['lastUpdated'] = result['engagement']['lastUpdated']
                    records.append(result)

            has_more = response['hasMore']
            params['offset'] = response['offset']
            if pagination and len(records) > page_size+10:
                break

        return records

    def _get_forms_by_pk(self, form_id):
        """
        Get a specific forms record using the form 'id' (v3 Forms API, GET /marketing/v3/forms/{formId}).
        :params form_id: the 'id' value
        """
        url = f"{BASE_URL}/marketing/v3/forms/{form_id}"
        response = self.get(url)

        return response

    def get_forms(self):
        """
        Get all forms (v3 Forms API, cursor-paged with paging.next.after) updated since the start date.
        """
        url = f"{BASE_URL}/marketing/v3/forms"
        params = {'formTypes': 'hubspot'}
        replication_key = list(self.replication_keys['forms'])[0]
        since = datetime.datetime.strptime(self.start_date_strf, self.START_DATE_FORMAT)
        records = []

        while True:
            response = self.get(url, params=params)
            records.extend([record for record in response['results']
                            if datetime.datetime.strptime(record[replication_key][:19], "%Y-%m-%dT%H:%M:%S") >= since])
            after = ((response.get('paging') or {}).get('next') or {}).get('after')
            if not after:
                break
            params['after'] = after

        return records

    def get_owners(self):
        """
        Get all owners.
        """
        url = f"{BASE_URL}/crm/owners/2026-09"
        records = self.get(url)
        transformed_records = self.datatype_transformations('owners', records['results'])
        return transformed_records

    def get_subscription_changes(self, since='', pagination=False):
        """
        Get all subscription_changes (events API, one request chain per event type, cursor-paged with
        paging.next.after) that occurred since 'since'. Default since date is the start date.
        """
        page_size = self.BaseTest.expected_metadata().get('subscription_changes',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/events/event-occurrences/2026-09"
        records = []
        if not since:
            since = self.start_date_strf

        if not isinstance(since, datetime.datetime):
            since = datetime.datetime.strptime(since, self.START_DATE_FORMAT)
        occurred_after = since.strftime("%Y-%m-%dT%H:%M:%S.000Z")
        for event_type in ('e_communication_subscription_status_updated', 'e_communication_channel_consent_updated'):
            params = {'eventType': event_type, 'occurredAfter': occurred_after, 'limit': page_size or 100}
            while True:
                response = self.get(url, params=params)
                records.extend(response['results'])
                after = ((response.get('paging') or {}).get('next') or {}).get('after')
                if not after or (pagination and len(records) > (page_size or 100) + 10):
                    break
                params['after'] = after

        return records

    def _get_workflows_by_pk(self, workflow_id=''):
        """Get a specific workflow by pk value"""
        url = f"{BASE_URL}/automation/v3/workflows/{workflow_id}"  # no date-versioned automation API yet

        response = self.get(url)

        return response

    def get_workflows(self):
        """
        Get all workflows.
        """
        url = f"{BASE_URL}/automation/v3/workflows/"
        replication_key = list(self.replication_keys['workflows'])[0]
        records = []

        response = self.get(url)

        records.extend([record for record in response['workflows']
                        if record[replication_key] >= self.start_date])
        return records

    def _get_tickets_by_pk(self, ticket_id):
        """
        Get a specific ticket by pk value
        HubSpot API https://developers.hubspot.com/docs/api/crm/tickets
        """
        url = f"{BASE_URL}/crm/objects/2026-09/tickets/{ticket_id}?associations=contact,company,deals"
        response = self.get(url)
        return response

    def get_tickets_properties(self):
        """
        Get tickets properties.
        HubSpot API https://developers.hubspot.com/docs/api/crm/tickets
        """
        url = f"{BASE_URL}/crm/properties/2026-09/tickets"
        # records = []
        records = self.get(url)

        return ",".join([record["name"] for record in records["results"]])

    def get_tickets(self, pagination=False):
        """
        Get all tickets.
        HubSpot API https://developers.hubspot.com/docs/api/crm/tickets
        """
        page_size = self.BaseTest.expected_metadata().get('tickets',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/crm/objects/2026-09/tickets"
        replication_key = list(self.replication_keys["tickets"])[0]
        records = []

        # response = self.get(url)

        params = {"limit": page_size, "associations": "contact,company,deals", 'properties': self.get_tickets_properties()}
        while True:
            response = self.get(url, params=params)

            records.extend([record
                    for record in response["results"]
                    if record[replication_key] >= self.start_date_strf.replace('.Z', '.000Z')])

            if not response.get("paging"):
                break
            if page_size and len(records) > page_size+10:
                break
            params["after"] = response.get("paging").get("next").get("after")

        records = self.denest_properties('tickets', records)
        return records

    def _get_custom_object_record_by_pk(self, object_name, id):
        """
        Get a specific custom object record by pk value
        HubSpot API https://developers.hubspot.com/docs/api/crm/crm-custom-objects
        """
        associations = 'emails,meetings,notes,tasks,calls,conversations,contacts,companies,deals,tickets'
        url = f"{BASE_URL}/crm/objects/2026-09/p_{object_name}/{id}?associations={associations}"
        response = self.get(url)
        return response

    def get_custom_objects_properties(self, object_name, source_name):
        """
        Get custom object properties.
        HubSpot API https://developers.hubspot.com/docs/api/crm/crm-custom-objects
        """
        url = f"{BASE_URL}/crm/properties/2026-09/p_{source_name or object_name}"
        records = self.get(url)

        return ",".join([record["name"] for record in records["results"]])

    def get_custom_objects(self, stream, source_name=None):
        """
        Get all custom_object records.
        HubSpot API https://developers.hubspot.com/docs/api/crm/crm-custom-objects
        """
        page_size = self.BaseTest.expected_metadata().get(stream,{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        url = f"{BASE_URL}/crm/objects/2026-09/p_{source_name or stream}"
        replication_key = list(self.replication_keys[stream])[0]
        records = []

        # response = self.get(url)
        associations = 'emails,meetings,notes,tasks,calls,conversations,contacts,companies,deals,tickets'
        params = {"limit": page_size, "associations": associations, 'properties': self.get_custom_objects_properties(stream, source_name)}
        while True:
            response = self.get(url, params=params)

            records.extend([record
                    for record in response["results"]
                    if record[replication_key] >= self.start_date_strf.replace('.Z', '.000Z')])

            if not response.get("paging"):
                break
            if page_size and len(records) > page_size+10:
                break
            params['after'] = response.get("paging", {}).get('next', {}).get('after', None)
            if params['after'] is None:
                break

        records = self.denest_properties(stream, records)
        return records

    ##########################################################################
    ### CREATE
    ##########################################################################

    def create(self, stream, company_ids=[], subscriptions=[], times=1, list_ids = []):
        """Dispatch create to make tests clean."""

        # Resets the access_token if the expiry time is less than or equal to the current time
        if self.CONFIG["token_expires"] <= datetime.datetime.utcnow():
            self.acquire_access_token_from_refresh_token()

        if stream == 'forms':
            return self.create_forms()
        elif stream == 'owners':
            return self.create_owners()
        elif stream == 'companies':
            return self.create_companies()
        elif stream == 'contact_lists':
            return self.create_contact_lists()
        elif stream == 'list_memberships':
            return self.create_list_memberships(list_ids)
        elif stream == 'static_contact_lists':
            staticlist = self.create_contact_lists(dynamic=False)
            return staticlist
        elif stream == 'contacts_by_company':
            return self.create_contacts_by_company(company_ids, times=times)
        elif stream == 'engagements':
            return self.create_engagements()
        elif stream == 'campaigns':
            return self.create_campaigns()
        elif stream == 'deals':
            return self.create_deals()
        elif stream == 'workflows':
            return self.create_workflows()
        elif stream == 'contacts':
            LOGGER.info("self.record_create_times is %s", self.record_create_times)
            if stream not in self.record_create_times.keys():
                self.record_create_times['contacts']=[]
            records =  self.create_contacts()
            return records
        elif stream == 'deal_pipelines':
            return self.create_deal_pipelines()
        elif stream == 'email_events':
            LOGGER.warn(
                f"TEST CLIENT | Calling the create_subscription_changes method to generate {stream} records"
            )
            return self.create_subscription_changes()
        elif stream == 'subscription_changes':
            return self.create_subscription_changes(subscriptions, times)
        elif stream == 'tickets':
            return self.create_tickets()
        elif stream in ["cars", "co_firsts", "custom_object_contacts"]:
            return self.create_custom_object_record(stream)
        elif stream == "custom_object_campaigns":
            # Custom object endpoints must be accessed using the names specified in the source.
            return self.create_custom_object_record("campaigns")
        else:
            raise NotImplementedError(f"There is no create_{stream} method in this dipatch!")

    def create_custom_contact_properties(self):
        """Create custom contact properties of all the types"""

        url = f"{BASE_URL}/crm/properties/2026-09/contacts"
        data = []
        property = {
            "name": "custom_string",
            "label": "A New String Custom Property",
            "description": "A new string property for you",
            "groupName": "contactinformation",
            "type": "string",
            "fieldType": "text",
            "formField": True,
            "displayOrder": 6,
            "options": [
            ]
        }
        data.append(deepcopy(property))

        property = {
            "name": "custom_number",
            "label": "A New Number Custom Property",
            "description": "A new number property for you",
            "groupName": "contactinformation",
            "type": "number",
            "fieldType": "number",
            "formField": True,
            "displayOrder": 7,
            "options": [
            ]
        }
        data.append(deepcopy(property))

        property = {
            "name": "custom_date",
            "label": "A New Date Custom Property",
            "description": "A new date property for you",
            "groupName": "contactinformation",
            "type": "date",
            "fieldType": "date",
            "formField": True,
            "displayOrder": 9,
            "options": [
            ]
        }
        data.append(deepcopy(property))

        property = {
            "name": "custom_datetime",
            "label": "A New Datetime Custom Property",
            "description": "A new datetime property for you",
            "groupName": "contactinformation",
            "type": "datetime",
            "fieldType": "date",
            "formField": True,
            "displayOrder": 10,
            "options": [
            ]
        }
        data.append(deepcopy(property))

        property = {
            "name": "multi_pick",
            "label": "multi pick",
            "description": "multi select picklist test",
            "groupName": "contactinformation",
            "type": "enumeration",
            "fieldType": "checkbox",
            "hidden": False,
            "options": [
              {
                "label": "Option A",
                "value": "option_a"
              },
              {
                "label": "Option B",
                "value": "option_b"
              },
              {
                "label": "Option C",
                "value": "option_c"
              }
            ],
            "formField": True
        }
        data.append(deepcopy(property))
        # generate a contacts record

        for current_data in data:
            try:
                response = self.post(url, current_data)
                LOGGER.info("response is %s", response)
            # Setting up the property is a one time task, If exception occurs because, it already exists, ignore
            except requests.exceptions.HTTPError as err:
                LOGGER.info("Data already exists for %s", current_data)
                if '409' in str(err):
                    pass
                else:
                    response.raise_for_status()


    def create_contacts(self):
        """
        Generate a single contacts record.
        Hubspot API https://legacydocs.hubspot.com/docs/methods/contacts/create_contact
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/crm/objects/2026-09/contacts"
        data = {
            "properties": {
                "custom_string": "custom_string_value",
                "custom_number": 1567,
                "firstname": "Yusaku",
                "email": f"{record_uuid}@stitchdata.com",
                "lastname": "Kasahara",
                "website": "http://app.stitchdata.com"
            }

        }

        # generate a record
        response = self.post(url, data)
        return [response]


    def create_campaigns(self):
        """
        Couldn't find endpoint...
        """
        # record_uuid = str(uuid.uuid4()).replace('-', '')

        # url = f"{BASE_URL}"
        # data = {}
        # generate a record
        # response = self.post(url, data)
        # records = [response]
        # return records
        raise NotImplementedError("No endpoint available in hubspot api.")

    def create_companies(self):
        """
        It takes about 6 seconds after the POST for the created record to be caught by the next GET.
        This is intended for generating one record for companies.
        HubSpot API https://legacydocs.hubspot.com/docs/methods/companies/create_company
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/companies/v2/companies/"
        data = {"properties": [{"name": "name", "value": f"Company Name {record_uuid}"},
                               {"name": "description", "value": "company description"}]}

        # generate a record
        response = self.post(url, data)
        records = [response]
        return records

    def create_list_memberships(self, list_ids):
        records = []
        for list_id in list_ids:
            url = f"{BASE_URL}/crm/lists/2026-09/{list_id}/memberships/add"
            data = ["462631815886", "462622843639"]
            LOGGER.info("Post URL is %s", url)
            try:
                # generate a record
                self.put(url, data)
            except requests.exceptions.HTTPError as err:
                LOGGER.debug("Update failed for %s", list_id)
                continue
            records.extend([{'listId': list_id, 'recordId': '462631815886'}, {'listId': list_id, 'recordId': '462622843639'}])
        return records

    def create_contact_lists(self, dynamic=True):
        """
        HubSpot API https://developers.hubspot.com/docs/api-reference/crm-lists-v3/lists/post-crm-v3-lists-

        NB: This generates a list based on a 'twitterhandle' filter. There are many
            different filters, but at the time of implementation it did not seem that
            using different filters would result in any new fields.
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/crm/lists/2026-09"
        if dynamic:
            data = {
                "name": f"tweeters{record_uuid}",
                "objectTypeId": "0-1",
                "processingType": "DYNAMIC",
                "filterBranch": {
                "filterBranchType": "OR",
                "filterBranches": [
                    {
                        "filterBranchType": "AND",
                        "filters": [
                        {
                            "filterType": "PROPERTY",
                            "operation": {
                            "operationType": "NUMBER",
                            "operator": "IS_GREATER_THAN_OR_EQUAL_TO",
                            "value": 12
                            },
                            "property": "hs_predictivecontactscore_v2"
                        }
                        ]
                    }
                ]
            }

            }
        else:
            data = {
                "name": f"tweeters{record_uuid}",
                "objectTypeId": "0-1",
                "processingType": "MANUAL"
            }

        # generate a record
        response = self.post(url, data)
        records = response["list"]
        LOGGER.info("dynamic contact list is %s", records)
        return [records]

    def add_contact_to_contact_list(self, list_id, contact_email):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/lists/create_list

        NB: This generates a list based on a 'twitterhandle' filter. There are many
            different filters, but at the time of implementation it did not seem that
            using different filters would result in any new fields.
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')
        value = f"@hubspot{record_uuid}"

        url = f"{BASE_URL}/contacts/v1/lists/{list_id}/add"
        data = {
            "emails": [
               contact_email
            ]
        }
        # generate a record
        LOGGER.info("Post URL is %s", url)
        response = self.post(url, data)
        records = [response]
        LOGGER.info("updated contact_list is %s", records)
        return records

    def create_contacts_by_company(self, company_ids=[], contact_records=[], times=1):
        """
        https://legacydocs.hubspot.com/docs/methods/crm-associations/associate-objects
        """
        url = f"{BASE_URL}/crm-associations/v1/associations"
        if not company_ids:
            company_ids = [company['companyId'] for company in self.get_companies()]
        if not contact_records:
            page_size = self.BaseTest.expected_metadata().get('contacts_by_company',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
            contact_records = self.get_contacts(page_size)

        records = []
        for _ in range(times):
            for company_id in set(company_ids):
                for contact in contact_records:
                    # look for a contact that is not already in the contacts_by_company list
                    if contact['id'] not in [record['contact-id'] for record in records]:
                        contact_id = contact['id']
                        data = {
                            "fromObjectId": company_id,
                            "toObjectId": contact_id,
                            "category": "HUBSPOT_DEFINED",
                            "definitionId": 2
                        }
                        # generate a record
                        self.put(url, data)
                        record = {'company-id': company_id, 'contact-id': int(contact_id)}
                        records.append(record)
                        break

                if records:
                    break

        return records

    def generate_random_string(self, length):
        characters = string.ascii_letters + string.digits
        random_string = ''.join(random.choice(characters) for _ in range(length))
        return random_string

    def create_custom_object_record(self, stream):
        url = f"{BASE_URL}/crm/objects/2026-09/p_{stream}"

        if stream == "cars":
            data = {
                "properties": {
                    "condition": random.choice(["used", "new"]),
                    "date_received": random.choice([1197590400000, 1554854400000, 1337990400000, 1543708800000]),
                    "year": random.choice([2000, 2001, 2002, 2003, 2020, 2021, 2022, 2023]),
                    "make": random.choice([ "bmw", "hyundai", "kia", "tata", "toyota", "mercedes", "porsche"]),
                    "model": random.choice(["sporty", "normal"]),
                    "vin": str(uuid.uuid4()).replace('-', ''),
                    "color": random.choice(["white", "red", "black", "orange", "green"]),
                    "mileage": random.choice([10, 20, 30, 40, 15, 25, 35, 12, 22, 28]),
                    "price": random.choice([10000, 20000, 30000, 40000, 50000, 60000, 70000]),
                    "notes": random.choice(["Excellent condition.", "Bad Condition"])
                }
            }
        elif stream == "co_firsts":
            data = {
                "properties": {
                    "id": random.randint(1, 10000000),
                    "name": "test name",
                    "country": random.choice(["USA", "India", "France", "UK"])
                }
            }
        elif stream == "campaigns":
            url = f"{BASE_URL}/crm/objects/2026-09/p_campaigns"
            data = {
                "properties": {
                    "co_campaign_id": random.randint(1, 100000),
                    "name": "test name",
                    "country": random.choice(["USA", "India", "France", "UK"])
                }
            }
        elif stream == "custom_object_contacts":
            data = {
                "properties": {
                    "co_contact_id": random.randint(1, 100000),
                    "name": "test name",
                    "country": random.choice(["USA", "India", "France", "UK"])
                }
            }

        # generate a record
        response = self.post(url, data)
        if "status" in response and response["status"] == "error":
            LOGGER.debug("Error creating record: %s", response.get('message', ''))
            return self.create_custom_object_record(stream)

        return [response]

    def create_deal_pipelines(self):
        """
        HubSpot API
        https://legacydocs.hubspot.com/docs/methods/pipelines/create_new_pipeline
        """
        timestamp1 = str(datetime.datetime.now().timestamp()).replace(".", "")
        timestamp2 = str(datetime.datetime.now().timestamp()).replace(".", "")
        url = f"{BASE_URL}/crm/pipelines/2026-09/deals"
        data = {
            "pipelineId": timestamp1,
            "label": f"API test ticket pipeline {timestamp1}",
            "displayOrder": 2,
            "active": True,
            "stages": [
                {
                    "stageId": f"example_stage {timestamp1}",
                    "label": f"Example stage{timestamp1}",
                    "displayOrder": 1,
                    "metadata": {
                        "probability": 0.5
                    }
                },
                {
                    "stageId": f"another_example_stage{timestamp2}",
                    "label": f"Another example stage{timestamp2}",
                    "displayOrder": 2,
                    "metadata": {
                        "probability": 1.0
                    }
                }
            ]
        }

        # generate a record
        try:
            response = self.post(url, data)
            records = [response]
        except requests.exceptions.HTTPError as err:
            if 'pipelines limit' in err.response.text:
                LOGGER.debug("Pipelines limit reached, skipping creation of new pipeline.")
                records = []
            else:
                raise
        return records

    def create_deals(self):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/deals/create_deal

        NB: We are currently using the 'default' pipeline and a single stage. This
            is intentional so that we do not accidentally use a pipeline that may be deleted.
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/deals/v1/deal/"
        data = {
            "associations": {
                "associatedCompanyIds": [
                    130787345085
                ],
                "associatedVids": [
                    123338799847
                ]
            },
            "properties": [
                {
                    "value": "Tim's Newer Deal",
                    "name": "dealname"
                },
                {
                    "value": "appointmentscheduled",
                    "name": "dealstage"
                },
                {
                    "value": "default",
                    "name": "pipeline"
                },
                {
                    "value": "79930367",
                    "name": "hubspot_owner_id"
                },
                {
                    "value": 1409443200000,
                    "name": "closedate"
                },
                {
                    "value": "60000",
                    "name": "amount"
                },
                {
                    "value": "newbusiness",
                    "name": "dealtype"
                }
            ]
        }

        # generate a record
        response = self.post(url, data)
        records = [response]
        return records

    def create_tickets(self):
        """
        HubSpot API https://developers.hubspot.com/docs/api/crm/tickets
        """
        url = f"{BASE_URL}/crm/objects/2026-09/tickets"
        record_uuid = str(uuid.uuid4()).replace('-', '')
        data = {
            "properties": {
                "content": f"Created for testing purpose - {record_uuid}",
                "hs_pipeline": "0",
                "hs_pipeline_stage": "1",
                "hs_ticket_priority": "MEDIUM",
                "subject": f"Sample ticket name - {record_uuid}"
            }
        }

        # generate a record
        response = self.post(url, data)
        return [response]

    def create_email_events(self):
        """
        HubSpot API  https://legacydocs.hubspot.com/docs/methods/email/email_events_overview

        We are able to create email_events by updating email subscription status with a PUT (create_subscription_changes()).
        If trying to expand data for other email_events, manually creating data and pinning start_date for a connection is
        the preferred approach. We do not currently rely on this approach.
        """

        raise NotImplementedError(
            "Use create_subscription_changes instead to create records for email_events stream")

    def create_engagements(self):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/engagements/create_engagement
        NB: Dependent on valid (currently hardcoded) companyId, and ownerId.
            THIS IS A POTENTIAL POINT OF INSTABILITY FOR THE TESTS
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        # gather all contacts and randomly choose one that has not hit the limit
        page_size = self.BaseTest.expected_metadata().get('engagements',{}).get(self.BaseTest.EXPECTED_PAGE_SIZE)
        contact_records = self.get_contacts(page_size)
        contact_ids = [contact['id']
                       for contact in contact_records
                       if contact['id'] != 2304]  # contact 2304 has hit the 10,000 assoc limit
        contact_id = random.choice(contact_ids)

        url = f"{BASE_URL}/engagements/v1/engagements"
        data = {
            "engagement": {
                "active": True,
                "ownerId": 79930367,
                "type": "NOTE",
                "timestamp": 1409172644778
            },
            "associations": {
                "contactIds": [contact_id],
                "companyIds": [130787345085],
                "dealIds": [],
                "ownerIds": [],
                "ticketIds": []
            },
            "metadata": {
                "body": "note body"
            }
        }

        # generate a record
        response = self.post(url, data)
        response['engagement_id'] = response['engagement']['id']

        records = [response]
        return records

    def create_forms(self):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/forms/v2/create_form
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/forms/v2/forms"
        data = {
            "name": f"DemoForm{record_uuid}",
            "action": "",
            "method": "",
            "cssClass": "",
            "redirect": "",
            "submitText": "Submit",
            "followUpId": "",
            "notifyRecipients": "",
            "leadNurturingCampaignId": "",
            "formFieldGroups": [
                {
                    "fields": [
                        {
                            "name": "firstname",
                            "label": "First Name",
                            "type": "string",
                            "fieldType": "text",
                            "description": "",
                            "groupName": "",
                            "displayOrder": 0,
                            "required": False,
                            "selectedOptions": [],
                            "options": [],
                            "validation": {
                                "name": "",
                                "message": "",
                                "data": "",
                                "useDefaultBlockList": False
                            },
                            "enabled": True,
                            "hidden": False,
                            "defaultValue": "",
                            "isSmartField": False,
                            "unselectedLabel": "",
                            "placeholder": ""
                        }
                    ],
                    "default": True,
                    "isSmartGroup": False
                },
                {
                    "fields": [
                        {
                            "name": "lastname",
                            "label": "Last Name",
                            "type": "string",
                            "fieldType": "text",
                            "description": "",
                            "groupName": "",
                            "displayOrder": 1,
                            "required": False,
                            "selectedOptions": [],
                            "options": [],
                            "validation": {
                                "name": "",
                                "message": "",
                                "data": "",
                                "useDefaultBlockList": False
                            },
                            "enabled": True,
                            "hidden": False,
                            "defaultValue": "",
                            "isSmartField": False,
                            "unselectedLabel": "",
                            "placeholder": ""
                        }
                    ],
                    "default": True,
                    "isSmartGroup": False
                },
                # KDS: Removed due to INVALID_FORM_FIELDS error.
                # {
                #     "fields": [
                #         {
                #             "name": "adress_1",
                #             "label": "Adress 1",
                #             "type": "string",
                #             "fieldType": "text",
                #             "description": "",
                #             "groupName": "",
                #             "displayOrder": 2,
                #             "required": False,
                #             "selectedOptions": [],
                #             "options": [],
                #             "validation": {
                #                 "name": "",
                #                 "message": "",
                #                 "data": "",
                #                 "useDefaultBlockList": False
                #             },
                #             "enabled": True,
                #             "hidden": False,
                #             "defaultValue": "",
                #             "isSmartField": False,
                #             "unselectedLabel": "",
                #             "placeholder": ""
                #         }
                #     ],
                #     "default": True,
                #     "isSmartGroup": False
                # }
            ],
            "performableHtml": "",
            "migratedFrom": "ld",
            "ignoreCurrentValues": False,
            "metaData": [],
            "deletable": True
        }

        # generate a record
        response = self.post(url, data)
        records = [response]
        return records

    def create_owners(self):
        """
        HubSpot API The Owners API is read-only. Owners can only be created in HubSpot.
        """
        raise NotImplementedError(
            "Only able to create owners from web app manually. No api endpoint exists.")

    def create_subscription_changes(self, subscriptions=[], times=1):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/email/update_status

        NB: This will update email_events as well.
        """
        # by default, a new subscription change will be created from a previous subscription change from one week ago as defined in the get
        if subscriptions == []:
            subscriptions = self.get_subscription_changes()
        subscription_id_list = [[subscription['properties'].get('hs_subscription')]
                                for subscription in subscriptions
                                if subscription['properties'].get('hs_subscription')]
        count = 0
        email_records = []
        subscription_records = []
        LOGGER.info(f"creating {times} records")

        for item in subscription_id_list:
            if count < times:
                # if item[0]
                record_uuid = str(uuid.uuid4()).replace('-', '')
                recipient = record_uuid + "@stitchdata.com"
                url = f"{BASE_URL}/email/public/v1/subscriptions/{recipient}"
                data = {
                    "subscriptionStatuses": [
                        {
                            "id": int(item[0]),  # a_sub_id,
                            "subscribed": True,
                            "optState": "OPT_IN",
                            "legalBasis": "PERFORMANCE_OF_CONTRACT",
                            "legalBasisExplanation": "We need to send them these emails as part of our agreement with them."
                        }
                    ]
                }
                # generate a record
                response = self.put(url, data)

                # Cleanup this method once BUG_TDL-14938 is addressed
                # The intention is for this method to return both of the objects that it creates with this put

                email_event = self.get_email_events(recipient=recipient)
                # subscriptions = self.get_subscription_changes()
                # if len(email_event) > 1 or len(subscription_change) > 1:
                #     raise RuntimeError(
                #         "Expected this change to generate 1 email_event and 1 subscription_change only. "
                #         "Generate {len(email_event)} email_events and {len(subscription_changes)} subscription_changes."
                #     )
                email_records.extend(email_event)
                # subscription_records.append(subscription_change)
                count += 1

        return email_records  # , subscription_records

    def create_workflows(self):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/workflows/v3/create_workflow
        """
        record_uuid = str(uuid.uuid4()).replace('-', '')

        url = f"{BASE_URL}/automation/v3/workflows"  # no date-versioned automation API yet
        data = {
            "name": "Test Workflow",
            "type": "DRIP_DELAY",
            "onlyEnrollsManually": True,
            "enabled": True,
            "actions": [
                {
                    "type": "DELAY",
                    "delayMillis": 3600000
                },
                {
                    "newValue": "HubSpot",
                    "propertyName": "company",
                    "type": "SET_CONTACT_PROPERTY"
                },
                {
                    "type": "WEBHOOK",
                    "url": "https://www.myintegration.com/webhook.php",
                    "method": "POST",
                    "authCreds": {
                        "user": "user",
                        "password": "password"
                    }
                }
            ]
        }

        # generate a record
        response = self.post(url, data)
        records = [response]
        return records

    ##########################################################################
    ### Updates
    ##########################################################################

    def update(self, stream, record_id):

        # Resets the access_token if the expiry time is less than or equal to the current time
        if self.CONFIG["token_expires"] <= datetime.datetime.utcnow():
            self.acquire_access_token_from_refresh_token()

        if stream == 'companies':
            return self.update_companies(record_id)
        elif stream == 'contacts':
            return self.update_contacts(record_id)
        elif stream == 'contact_lists':
            return self.update_contact_lists(record_id)
        elif stream == 'deal_pipelines':
            return self.update_deal_pipelines(record_id)
        elif stream == 'deals':
            return self.update_deals(record_id)
        elif stream == 'forms':
            return self.update_forms(record_id)
        elif stream == 'engagements':
            return self.update_engagements(record_id)
        elif stream == 'tickets':
            return self.update_tickets(record_id)
        elif stream in ["cars", "co_firsts", "custom_object_contacts"]:
            return self.update_custom_object_record(stream, record_id)
        elif stream == "custom_object_campaigns":
            # Custom object endpoints must be accessed using the names specified in the source.
            return self.update_custom_object_record("campaigns", record_id)
        else:
            raise NotImplementedError(f"Test client does not have an update method for {stream}")

    def update_workflows(self, workflow_id, contact_email):
        """
        Update a workflow by enrolling a contact in the workflow.
        Hubspot API https://legacydocs.hubspot.com/docs/methods/workflows/add_contact

        NB: Attemtped to enroll a contact but this did not change anything on the record. Enrollment is handled by
            settings which are fields on a workflows record. The actual contacts' enrollment is not part of this record.
        """

        raise NotImplementedError("No endpoint in hubspot api for  updating workflows.")

    def updated_subscription_changes(self, subscription_id):
        return self.create_subscription_changes(subscription_id)

    def update_campaigns(self):
        """
        Couldn't find endpoint...
        """
        raise NotImplementedError("No endpoint for updating campaigns in hubspot api.")

    def update_companies(self, company_id):
        """
        Update a company by changing it's description
        :param company_id: the primary key value of the company to update
        :return: the updated record using the _get_company_by_id

        Hubspot API https://legacydocs.hubspot.com/docs/methods/companies/update_company
        """
        url = f"{BASE_URL}/companies/v2/companies/{company_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')
        data = {
            "properties": [
                {
                    "name": "description",
                    "value": f"An updated description {record_uuid}"
                }
            ]
        }
        self.put(url, data)

        record = self._get_company_by_id(company_id)

        return record

    def update_contacts(self, contact_id):
        """
        Hubspot API https://developers.hubspot.com/docs/api/crm/contacts
        :params contact_id: the pk value of the ticket record to update
        :return:
        """
        url = f"{BASE_URL}/crm/objects/2026-09/contacts/{contact_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "properties": {
                "address": f"update record for testing - {record_uuid}"
            }
        }

        self.patch(url, data)

        return self._get_contacts_by_pks(contact_id)


    def update_contact_lists(self, list_id):
        """
        Update a single contact list.
        Hubspot API https://legacydocs.hubspot.com/docs/methods/lists/update_list

        :param list_id: the primary key value of the record to update
        :return: the updated record using the get_contracts_by_pks method
        """
        url = f"{BASE_URL}/crm/lists/2026-09/{list_id}/update-list-filters"

        data = {
            "filterBranch": {
                "filterBranchType": "OR",
                "filterBranches": [
                {
                    "filterBranchType": "AND",
                    "filters": [
                    {
                        "filterType": "PROPERTY",
                        "operation": {
                        "operationType": "NUMBER",
                        "operator": "IS_GREATER_THAN_OR_EQUAL_TO",
                        "value": random.randint(1, 100)
                        },
                        "property": "hs_predictivecontactscore_v2"
                    }
                    ]
                }
                ]
            }

        }

        _ = self.put(url, data=data)

        record = self.get_contact_lists(since='', list_id=list_id)

        return record

    def update_deal_pipelines(self, pipeline_id):
        """
        Update a deal_pipeline record by changing it's label.
        :param:
        :return:
        """
        url = f"{BASE_URL}/crm/pipelines/2026-09/deals/{pipeline_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "label": f"Updated {record_uuid}",
            "displayOrder": 4,
            "active": True,
            "stages": [
                {
                    "stageId": record_uuid,
                    "label": record_uuid,
                    "displayOrder": 1,
                    "metadata": {
                        "probability": 0.5
                    }
                },
            ]
        }

        _ = self.put(url, data=data)

        deal_pipelines = self.get_deal_pipelines()
        record = [pipeline for pipeline in deal_pipelines
                  if pipeline['id'] == pipeline_id][0]

        return record

    def update_deals(self, deal_id):
        """
        HubSpot API https://legacydocs.hubspot.com/docs/methods/deals/update_deal

        :param deal_id: the pk value of the deal record to update
        :return: the updated deal record using a PUT and the results from a GET
        """
        url = f"{BASE_URL}/deals/v1/deal/{deal_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "properties": [
                {
                    "value": f"Updated {record_uuid}",
                    "name": "dealname"
                },
            ]
        }

        # generate a record
        _ = self.put(url, data)

        response = self._get_deals_by_pk(deal_id)

        return response

    def update_forms(self, form_id):
        """
        Hubspot API https://legacydocs.hubspot.com/docs/methods/forms/v2/update_form

        :params form_id: the pk value of the form record to update
        :return: the updated form record using the GET endpoint
        """
        url = f"{BASE_URL}/forms/v2/forms/{form_id}"
        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]

        data = {
            "name": f"Updated {record_uuid}"
        }
        _ = self.put(url, data=data)

        response = self._get_forms_by_pk(form_id)

        return response

    def update_owners(self):
        """
        HubSpot API The Owners API is read-only. Owners can only be updated in HubSpot.
        """
        raise NotImplementedError(
            "Only able to update owners from web app manuanlly. No API endpoint in hubspot.")

    def update_campaigns(self):
        """
        HubSpot API The Campaigns API is read-only. Campaigns can only be updated in HubSpot.
        """
        raise NotImplementedError(
            "Only able to update campaigns from web app manuanlly. No API endpoint in hubspot.")

    def update_engagements(self, engagement_id):
        """
        Hubspot API https://legacydocs.hubspot.com/docs/methods/engagements/update_engagement-patch
        :params engagement_id: the pk value of the engagment record to update
        :return:
        """
        url = f"{BASE_URL}/engagements/v1/engagements/{engagement_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "metadata": {
                "body": f"Updated {record_uuid}"
            }
        }

        self.patch(url, data)

        record = self._get_engagements_by_pk(engagement_id)

        return record

    def update_tickets(self, ticket_id):
        """
        Hubspot API https://developers.hubspot.com/docs/api/crm/tickets
        :params ticket_id: the pk value of the ticket record to update
        :return:
        """
        url = f"{BASE_URL}/crm/objects/2026-09/tickets/{ticket_id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "properties": {
                "subject": f"update record for testing - {record_uuid}"
            }
        }

        self.patch(url, data)

        return self._get_tickets_by_pk(ticket_id)

    def update_custom_object_record(self, stream, id):
        """
        Updates a custom object record using the HubSpot CRM API.
        https://developers.hubspot.com/docs/api/crm/crm-custom-objects

        :param stream: The custom object stream identifier, e.g., 'custom_objects'.
        :param id: The primary key value of the custom object record to update.
        :return: The updated custom object record.
        """
        url = f"{BASE_URL}/crm/objects/2026-09/p_{stream}/{id}"

        record_uuid = str(uuid.uuid4()).replace('-', '')[:20]
        data = {
            "properties": {
                "notes": f"update record for testing - {record_uuid}"
            }
        }

        self.patch(url, data)

        return self._get_custom_object_record_by_pk(stream, id)

    ##########################################################################
    ### Deletes
    ##########################################################################
    def cleanup(self, stream, records, count=10):

        # Resets the access_token if the expiry time is less than or equal to the current time
        if self.CONFIG["token_expires"] <= datetime.datetime.utcnow():
            self.acquire_access_token_from_refresh_token()

        if stream == 'deal_pipelines':
            self.delete_deal_pipelines(records, count)
        elif stream == 'contact_lists':
            self.delete_contact_lists(records, count)
        else:
            raise NotImplementedError(f"No delete method implemented for {stream}.")

    def delete_contacts(self, record_ids=[]):
        """
        Delete a list of contact ids
        """
        for contactId in record_ids:
            url = f"{BASE_URL}/crm/objects/2026-09/contacts/{contactId}"
            self.delete(url)

    def delete_contact_lists(self, records=[], count=10):
        """
        https://legacydocs.hubspot.com/docs/methods/lists/delete_list
        """
        if not records:
            records = self.get_contact_lists()

        record_ids_to_delete = [record['listId'] for record in records]
        if len(record_ids_to_delete) == 1 or \
                len(record_ids_to_delete) <= count:
            raise RuntimeError(
                "delete count is greater or equal to the number of existing records for contact_lists, "
                "need to have at least one record remaining"
            )
        for record_id in record_ids_to_delete[:count]:
            url = f"{BASE_URL}/crm/lists/2026-09/{record_id}"

            self.delete(url)

    def delete_deal_pipelines(self, records=[], count=10):
        """
        Delete older records based on timestamp primary key
        https://legacydocs.hubspot.com/docs/methods/pipelines/delete_pipeline
        """
        if not records:
            records = self.get_deal_pipelines()

        record_ids_to_delete = [record['id'] for record in records]
        if len(record_ids_to_delete) == 1 or \
                len(record_ids_to_delete) <= count:
            raise RuntimeError(
                "delete count is greater or equal to the number of existing records for deal_pipelines, "
                "need to have at least one record remaining"
            )
        for record_id in record_ids_to_delete:
            if record_id == 'default' or len(
                    record_id) > 16:  # not a timestamp, not made by this client
                continue  # skip

            url = f"{BASE_URL}/crm/pipelines/2026-09/deals/{record_id}"
            self.delete(url)

            count -= 1
            if count == 0:
                return

    ##########################################################################
    ### OAUTH
    ##########################################################################

    def acquire_access_token_from_refresh_token(self):
        """
        NB: This will need to be updated if authorization is ever updated in the tap. We
            attempted to import this from the tap to lessen the maintenance burden, but we
            hit issues with the relative import.
        """
        payload = {
            "grant_type": "refresh_token",
            "refresh_token": self.CONFIG['refresh_token'],
            "client_id": self.CONFIG['client_id'],
            "client_secret": self.CONFIG['client_secret'],
        }

        response = requests.post(BASE_URL + "/oauth/2026-03/token", data=payload)
        response.raise_for_status()
        auth = response.json()
        self.CONFIG['access_token'] = auth['access_token']
        self.CONFIG['refresh_token'] = auth['refresh_token']
        self.CONFIG['token_expires'] = (
                datetime.datetime.utcnow() +
                datetime.timedelta(seconds=auth['expires_in'] - 600))
        self.HEADERS = {'Authorization': f"Bearer {self.CONFIG['access_token']}"}
        LOGGER.info(f"TEST CLIENT | Token refreshed. Expires at {self.CONFIG['token_expires']}")

    def __init__(self, start_date=''):
        self.BaseTest = HubspotBaseTest()
        self.replication_keys = self.BaseTest.expected_replication_keys()
        self.CONFIG = self.BaseTest.get_credentials()
        self.CONFIG.update(self.BaseTest.get_properties())

        self.start_date_strf = start_date if start_date else self.CONFIG['start_date']
        self.start_date = datetime.datetime.strptime(
            self.start_date_strf, self.BaseTest.START_DATE_FORMAT
        ).timestamp() * 1000

        self.acquire_access_token_from_refresh_token()

        contact_lists_records = self.get_contact_lists(since='all')
        deal_pipelines_records = self.get_deal_pipelines()
        stream_limitations = {'deal_pipelines': [100, deal_pipelines_records],
                              'contact_lists': [1500, contact_lists_records]}

        for stream, limits in stream_limitations.items():
            max_record_count, records = limits
            pipeline_count = len(records)
            if (max_record_count - pipeline_count) / max_record_count <= 0.1: # at/above 90% of record limit
                delete_count = int(max_record_count / 2)
                self.cleanup(stream, records, delete_count)
                LOGGER.info(f"TEST CLIENT | {delete_count} records deleted from {stream}")

        # Create custom properties for contacts
        self.create_custom_contact_properties()

    def print_histogram_data(self):
        for stream, recorded_times in self.record_create_times.items():
            LOGGER.info("Time taken for stream {} is total: {}".format(stream, sum(recorded_times)))
            # LOGGER.info("Time taken for stream {} is total: {}, minimum: {}, maximum: {}".
            #         format(stream, sum(recorded_times), sum(recorded_times)/len(recorded_times), min(recorded_times), max(recorded_times) ))
