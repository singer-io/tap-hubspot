# tap-hubspot

This is a [Singer](https://singer.io) tap that produces JSON-formatted data following the [Singer spec](https://github.com/singer-io/getting-started/blob/master/SPEC.md).

This tap:
- Pulls raw data from HubSpot's [REST API](http://developers.hubspot.com/docs/overview)
- Extracts the following resources from HubSpot
  - [Campaigns](http://developers.hubspot.com/docs/methods/email/get_campaign_data)
  - [Companies](http://developers.hubspot.com/docs/methods/companies/get_company)
  - [Contacts](https://developers.hubspot.com/docs/api-reference/crm-contacts-v3/basic/get-crm-v3-objects-contacts)
  - [Contact Lists](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/lists/post-crm-v3-lists-search)
  - [List Memberships](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/memberships/get-crm-v3-lists-listId-memberships)
    - **Limitation**: HubSpot's `/crm/lists/2026-09/search` [endpoint](https://developers.hubspot.com/docs/api-reference/latest/crm/lists/search/search-lists) enforces a hard [10,000 record offset ceiling](https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm#:~:text=The%20search%20endpoints%20are%20limited%20to%2010%2C000%20total%20results%20for%20any%20given%20query.%20Attempting%20to%20page%20beyond%2010%2C000%20will%20result%20in%20a%20400%20error.). It does not return records beyond that. There is no other endpoint available that can replace it.
    - To maximize coverage:
      - Historic sync (no bookmark): Fetch in BOTH ascending and descending order of `HS_UPDATED_AT`. This gives up to ~20K unique records. After the ascending pass, `start` is updated to `max_bk_value` so the descending pass only emits records newer than what was already seen, effectively deduplicating (with at most 1 record overlap at the boundary).
      - From next sync onwards: Fetch only in descending order (`-HS_UPDATED_AT`). This retrieves the latest 10K updated records.

  - [Deals](http://developers.hubspot.com/docs/methods/deals/get_deals_modified)
  - [Deal Pipelines](https://developers.hubspot.com/docs/methods/deal-pipelines/get-all-deal-pipelines)
  - [Email Events](http://developers.hubspot.com/docs/methods/email/get_events)
  - [Engagements](https://developers.hubspot.com/docs/methods/engagements/get-all-engagements)
  - [Forms](https://developers.hubspot.com/docs/api-reference/legacy/marketing/forms/get-forms)
  - [Form Submissions](https://developers.hubspot.com/docs/api-reference/legacy/forms-v1/submissions/get-form-integrations-v1-submissions-forms-form_guid)
  - [Keywords](http://developers.hubspot.com/docs/methods/keywords/get_keywords)
  - [Owners](https://developers.hubspot.com/docs/api/crm/owners)
  - [Subscription Changes](https://developers.hubspot.com/docs/api-reference/latest/events/retrieve-events/get-events)
  - [Workflows](http://developers.hubspot.com/docs/methods/workflows/v3/get_workflows)
  - [Tickets](https://developers.hubspot.com/docs/api/crm/tickets)
- Outputs the schema for each resource
- Incrementally pulls data based on the input state

## Configuration

This tap requires a `config.json` which specifies details regarding [OAuth 2.0](https://developers.hubspot.com/docs/methods/oauth2/oauth2-overview) authentication, a cutoff date for syncing historical data, an optional parameter request_timeout for which request should wait to get the response and an optional flag which controls collection of anonymous usage metrics. See [config.sample.json](config.sample.json) for an example. You may specify an API key instead of OAuth parameters for development purposes, as detailed below.

To run `tap-hubspot` with the configuration file, use this command:

```bash
› tap-hubspot -c my-config.json
```


## API Key Authentication (for development)

As an alternative to OAuth 2.0 authentication during development, you may specify an API key (`HAPIKEY`) to authenticate with the HubSpot API. This should be used only for low-volume development work, as the [HubSpot API Usage Guidelines](https://developers.hubspot.com/apps/api_guidelines) specify that integrations should use OAuth for authentication.

To use an API key, include a `hapikey` configuration variable in your `config.json` and set it to the value of your HubSpot API key. Any OAuth authentication parameters in your `config.json` **will be ignored** if this key is present!

## Development

### Code layout

The tap follows the class-based Singer layout:

| Module | Responsibility |
|---|---|
| `tap_hubspot/client.py` | `Client` (authentication, requests, retries, access probing) and the endpoint registry |
| `tap_hubspot/discover.py`, `schema.py` | Catalog generation, dynamic property schemas, catalog metadata |
| `tap_hubspot/sync.py` | Sync orchestration: stream selection, resume order, parent/child wiring, error handling |
| `tap_hubspot/streams/abstracts.py` | `BaseStream` and the shared pagination styles (`V3ObjectStream`, `WindowedStream`, `LegacyOffsetStream`) |
| `tap_hubspot/streams/crm_history.py` | Companies and deals: cursor-paged listing plus batch read with property history on the date-versioned objects API |
| `tap_hubspot/streams/*.py` | One class per stream; `streams/__init__.py` holds the `STREAMS` registry |

## Quick Start

1. Install

    Clone this repository, and then install using setup.py. We recommend using a virtualenv:

    ```bash
    > virtualenv -p python3 venv
    > source venv/bin/activate
    > python setup.py install
    OR
    > cd .../tap-hubspot
    > pip install -e .
    ```
2. Dependent libraries. The following dependent libraries were installed.
    ```bash
    > pip install singer-python
    > pip install target-stitch
    > pip install target-json

    ```
    - [singer-tools](https://github.com/singer-io/singer-tools)
    - [target-stitch](https://github.com/singer-io/target-stitch)

3. Run the Tap in Discovery Mode
    This creates a catalog.json for selecting objects/fields to integrate:
    ```bash
    tap-hubspot --config config.json --discover > catalog.json
    ```
   See the Singer docs on discovery mode
   [here](https://github.com/singer-io/getting-started/blob/master/docs/DISCOVERY_MODE.md#discovery-mode).

4. Run the Tap in Sync Mode (with catalog) and [write out to state file](https://github.com/singer-io/getting-started/blob/master/docs/RUNNING_AND_DEVELOPING.md#running-a-singer-tap-with-a-singer-target)

    For Sync mode:
    ```bash
    > tap-hubspot --config tap_config.json --catalog catalog.json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To load to json files to verify outputs:
    ```bash
    > tap-hubspot --config tap_config.json --catalog catalog.json | target-json > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```
    To pseudo-load to [Stitch Import API](https://github.com/singer-io/target-stitch) with dry run:
    ```bash
    > tap-hubspot --config tap_config.json --catalog catalog.json | target-stitch --config target_config.json --dry-run > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```

5. Test the Tap
    While developing the Hubspot tap, the following utilities were run in accordance with Singer.io best practices:
    Pylint to improve [code quality](https://github.com/singer-io/getting-started/blob/master/docs/BEST_PRACTICES.md#code-quality):
    ```bash
    > pylint tap_hubspot -d missing-docstring -d logging-format-interpolation -d too-many-locals -d too-many-arguments
    ```
    Pylint test resulted in the following score:
    ```bash
    Your code has been rated at 9.67/10
    ```

    To [check the tap](https://github.com/singer-io/singer-tools#singer-check-tap) and verify working:
    ```bash
    > tap_hubspot --config tap_config.json --catalog catalog.json | singer-check-tap > state.json
    > tail -1 state.json > state.json.tmp && mv state.json.tmp state.json
    ```

    #### Unit Tests

    Unit tests may be run with the following.

    ```
    python -m pytest --verbose
    ```

    Note, you may need to install test dependencies.

    ```
    pip install -e .'[dev]'
    ```
---

Copyright &copy; 2019 Stitch
