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
    - **Limitation**: HubSpot's `/crm/v3/lists/search` [endpoint](https://developers.hubspot.com/docs/api-reference/latest/crm/lists/search/search-lists) enforces a hard [10,000 record offset ceiling](https://developers.hubspot.com/docs/api-reference/latest/crm/search-the-crm#:~:text=The%20search%20endpoints%20are%20limited%20to%2010%2C000%20total%20results%20for%20any%20given%20query.%20Attempting%20to%20page%20beyond%2010%2C000%20will%20result%20in%20a%20400%20error.). It does not return records beyond that. There is no other endpoint available that can replace it.
    - To maximize coverage:
      - Historic sync (no bookmark): Fetch in BOTH ascending and descending order of `HS_UPDATED_AT`. This gives up to ~20K unique records. After the ascending pass, `start` is updated to `max_bk_value` so the descending pass only emits records newer than what was already seen, effectively deduplicating (with at most 1 record overlap at the boundary).
      - From next sync onwards: Fetch only in descending order (`-HS_UPDATED_AT`). This retrieves the latest 10K updated records.

  - [Deals](http://developers.hubspot.com/docs/methods/deals/get_deals_modified)
  - [Deal Pipelines](https://developers.hubspot.com/docs/methods/deal-pipelines/get-all-deal-pipelines)
  - [Email Events](http://developers.hubspot.com/docs/methods/email/get_events)
  - [Engagements](https://developers.hubspot.com/docs/methods/engagements/get-all-engagements)
  - [Forms](http://developers.hubspot.com/docs/methods/forms/v2/get_forms)
  - [Form Submissions](https://developers.hubspot.com/docs/api-reference/legacy/forms-v1/submissions/get-form-integrations-v1-submissions-forms-form_guid)
  - [Keywords](http://developers.hubspot.com/docs/methods/keywords/get_keywords)
  - [Owners](https://developers.hubspot.com/docs/api/crm/owners)
  - [Subscription Changes](http://developers.hubspot.com/docs/methods/email/get_subscriptions_timeline)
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


## Webhooks Journal mode (optional)

The `contacts`, `companies`, `deals`, `tickets` and custom object streams can learn which records changed from HubSpot's [Webhooks Journal](https://developers.hubspot.com/docs/api-reference/latest/webhooks-journal/guide) instead of paging through every record on each sync. The changed records are read from the same endpoints polling uses, so emitted records, schemas and key properties are unchanged. Each stream's bookmark keeps advancing, at least five minutes behind the newest change read from the journal, so you can turn journal mode off at any time and each stream resumes polling incrementally.

Journal mode saves the most API calls when a small share of a stream's records change between syncs. Changed contacts, tickets and custom objects are read in batches of 100. Their associations are read with them, except for records whose associations of a type the batch read can't return as the list endpoint does: those are read one record at a time when the app can't read the type's association types, when an association type id has no single name, or when a record has more associations of the type than the batch read returns at once. Changed companies are read one request per record, as polling already does for each company it lists, so journal mode only saves the listing pages. Changed deals are also read one request per record, while polling lists them in pages, so a sync where most deals changed can cost more than polling. Journal mode also picks up changes polling can miss: association-only changes (adding or removing an association doesn't always change a record's last modified time) and archived tickets (archiving a ticket doesn't change its last modified time, so polling, which lists archived tickets by that time from the bookmark, doesn't pick it up).

Turn it on with `webhooks_journal`, as `true` or the string `"true"`. Every selected `contacts`, `companies`, `deals`, `tickets` and custom object stream then uses it, and every other stream polls as before. Leave it out, leave it empty or set it to `false` to poll every stream; any other value fails the run.

```json
{
  "webhooks_journal": true
}
```

Requirements:

- OAuth only. With an `api_key` or `hapikey`, streams are polled.
- `client_id` and `client_secret` in the config. The tap uses them to request a [client credentials token](https://developers.hubspot.com/docs/api-reference/latest/authentication/manage-oauth-tokens#generate-a-client-credentials-access-token) with the scopes `developer.webhooks_journal.read`, `developer.webhooks_journal.subscriptions.read` and `developer.webhooks_journal.subscriptions.write`, so the OAuth app must be allowed to use them.
- That token belongs to the app, not to one portal: the app's client secret can read the journal and manage subscriptions for every portal that installed the app. Protect it accordingly.

How it behaves:

- The first sync of a stream in journal mode does a "baseline poll" once, waiting first for its subscriptions to become active, so changes made before then aren't missed. After that, syncs read only the journal.
- HubSpot keeps journal changes for three days. If the journal streams haven't synced for longer, the tap polls each of them once and continues from the journal.
- Deletes are not emitted, as with polling, except deleted tickets, which are emitted with `archived: true`.
- Journal mode keeps its own state, the journal offset and subscription ids, in the state's `bookmarks` under `_webhooks_journal`, which no stream id can be. Whether a stream has had its baseline poll is kept in that stream's own bookmark, so resetting a table makes that stream do its baseline poll again.
- Subscriptions are shared by every connection that uses the same app on the same portal. Deselecting a stream or turning journal mode off deletes its subscriptions for the other connections too, at the next sync that still uses OAuth with `client_id` and `client_secret` in the config; without them the subscriptions are left in place. The other connections recreate them on their next sync and poll the stream once; association-only changes made in between are not recovered.
- The tap polls a stream for that sync, with a warning, when `client_id` or `client_secret` is missing, API key auth is used, the token request fails, it can't read or write the stream's subscription, or the subscription doesn't become active within three minutes.
- Each sync that reads the journal ends with one `Webhooks Journal: run summary` log line saying, for each journal stream, how many changed and deleted ids it read from the journal, or why it was polled or skipped instead.

Journal reads use the generally available `2026-09` Webhooks Journal API; subscription calls use `2027-03-beta`, which is needed for subscription status and the sensitive property opt-in.

To check that journal mode emits the same records as polling, run each over the same data and compare the two Singer outputs with `scripts/compare_singer_outputs.py`.

## API Key Authentication (for development)

As an alternative to OAuth 2.0 authentication during development, you may specify an API key (`HAPIKEY`) to authenticate with the HubSpot API. This should be used only for low-volume development work, as the [HubSpot API Usage Guidelines](https://developers.hubspot.com/apps/api_guidelines) specify that integrations should use OAuth for authentication.

To use an API key, include a `hapikey` configuration variable in your `config.json` and set it to the value of your HubSpot API key. Any OAuth authentication parameters in your `config.json` **will be ignored** if this key is present!

---

Copyright &copy; 2017 Stitch
