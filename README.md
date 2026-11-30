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

The `contacts`, `companies`, `deals`, `tickets` and custom object streams can learn which records changed from HubSpot's [Webhooks Journal](https://developers.hubspot.com/docs/api-reference/latest/webhooks-journal/guide) instead of paging through every record on each sync. The changed records are still read from the endpoints the tap uses today, so the emitted records, schemas, key properties and state stay compatible.

Opt in per stream with `webhooks_journal_streams`, as a JSON list or a comma-separated string. Custom object streams are listed by their stream name:

```json
{
  "webhooks_journal_streams": ["contacts", "companies", "deals", "tickets"]
}
```

- The tap requests a [client credentials token](https://developers.hubspot.com/docs/api-reference/latest/authentication/manage-oauth-tokens#generate-a-client-credentials-access-token) with the configured `client_id` and `client_secret` and these scopes, so the OAuth app must be able to use the Webhooks Journal API:
  - `developer.webhooks_journal.read`
  - `developer.webhooks_journal.subscriptions.read`
  - `developer.webhooks_journal.subscriptions.write`
- That token belongs to the app, not to one portal: it can read the journal and manage subscriptions for every portal that installed the app. Protect the `client_secret` like a credential to all of those portals' change data.
- The tap only reads the journal for the portal the OAuth refresh token belongs to, as given by the token response. If the response does not say, the tap polls for that sync.
- Journal reads use the generally available `2026-09` version of the Webhooks Journal API. Subscription calls use `2027-03-beta`, the only version that reports whether a subscription is active and accepts the sensitive property opt-in. If reading or writing a stream's subscription fails, the tap logs a warning and polls that stream for the sync.
- Each stream in journal mode has an object subscription for the portal and its object type. A stream whose records include associations also has an association subscription for the associated object types it emits: contacts for their tickets and deals, tickets for their contacts, companies and deals, deals for their contacts, companies and deals, custom objects for their engagements, contacts, companies, deals and tickets, and companies for their contacts when `contacts_by_company` is selected. If HubSpot refuses that list because the app can't read one of the types (for example emails), whose associations polling can't read either, the subscription matches every associated type instead, and changes to types the stream doesn't emit are skipped. The tap saves each subscription's id in the state. Every sync reads them, and writes one again only when it is missing, deleted or no longer matches what the tap needs. A subscription found changed or deleted may have missed changes, so the stream's bookmark is moved back to five minutes before the subscription was last seen unchanged (or to the start date if that is not known) and the stream is polled once from there.
- Adding or removing an association changes a record's emitted `associations` (or its `contacts_by_company` rows), but doesn't always change its last modified time: for example, associating a custom object or ticket with a contact leaves the contact's, and the custom object's, unchanged. Polling misses those changes until something else changes the record. In journal mode, a record whose associations changed is read again and emitted, like a record whose properties changed. A state saved before association subscriptions existed gets them on the next sync, and each stream that gets one is polled once, as for a new object subscription.
- When a stream leaves journal mode, because it is removed from `webhooks_journal_streams`, deselected, or journal mode is turned off while `client_id` and `client_secret` are still configured, the tap deletes its subscriptions. A stream that stops emitting associations has its association subscription deleted. A subscription that can't be deleted is kept in the state and tried again on the next sync, without failing the sync.
- Connections that use the same app on the same portal share one subscription of each kind per object type. If one of them removes a stream from journal mode, or stops emitting its associations, the subscription is deleted for the others too: they create it again on their next sync and poll that stream once.
- Subscriptions include changes to sensitive properties. The journal only names the sensitive properties that changed, never their values; the tap reads the records through the normal CRM endpoints, as polling does.
- A new or changed subscription takes a short while to start matching, and changes made before then never reach the journal. The tap waits until HubSpot reports every such subscription as active, for up to three minutes and then 10 more seconds, before it saves the journal's latest position and runs the stream's normal incremental sync once. A stream whose subscription is still not active is polled for that sync and checked again on the next one.
- After that, syncs read only the journal. The stream's existing bookmark keeps advancing, so removing a stream from the list goes back to incremental polling.
- The journal keeps changes for three days. If the saved position has aged out, the tap logs a warning, saves the latest position again and runs each journal stream's normal incremental sync once.
- Deleted records are not emitted, as with polling, except deleted tickets, which are emitted with `archived: true` as polling does.
- Changed contacts, tickets and custom objects are read 100 per batch request, plus one CRM v4 associations batch request per associated object type the stream emits when `associations` is selected, and one read of each object type pair's association type names per sync. Associations are emitted as polling emits them: every association type, including unlabeled and user-defined labels, in the same order and cut at the same first 100 per associated object type. A record whose associations of a type can't be rebuilt that way (a type HubSpot doesn't name, or more associations than one v4 batch response returns) has that type read on its own, one request per record. Changed companies and deals are read one request per record, like the companies sync does today. A record already read during the sync after its change occurred is not read again.
- Journal files are downloaded from the HubSpot-provided Amazon S3 links without the app's token. A link to any other host, a redirect, or a file larger than 64 MiB fails the sync, as does a journal event for a different portal.
- If `client_id` or `client_secret` is missing, an `api_key` or `hapikey` is used, or the token request fails, the tap logs a warning and polls those streams for that sync.

## API Key Authentication (for development)

As an alternative to OAuth 2.0 authentication during development, you may specify an API key (`HAPIKEY`) to authenticate with the HubSpot API. This should be used only for low-volume development work, as the [HubSpot API Usage Guidelines](https://developers.hubspot.com/apps/api_guidelines) specify that integrations should use OAuth for authentication.

To use an API key, include a `hapikey` configuration variable in your `config.json` and set it to the value of your HubSpot API key. Any OAuth authentication parameters in your `config.json` **will be ignored** if this key is present!

---

Copyright &copy; 2017 Stitch
