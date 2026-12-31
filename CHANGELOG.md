# Changelog

## 6.0.0
  * Reimplemented the tap using a class-based stream architecture with a shared API client and reusable stream base classes.
  * Upgraded `singer-python` to 6.9.0 and `backoff` to 2.2.1
  * Fixed the `companies` stream modifying shared default request parameters when updating its paging offset.
  * Migrated supported CRM endpoints (contacts, contact lists, list memberships, owners, tickets, companies, deals, associations, custom objects and their schemas) to HubSpot's date-versioned `2026-09` APIs. The `workflows` stream remains on `/automation/v3` because no date-versioned equivalent is available.
  * **Breaking:** `companies` and `deals` now emit the HubSpot Objects API response structure instead of reconstructed legacy records. The primary key is now `id` (previously `companyId`/`dealId`), and the replication key is `updatedAt` (previously `property_hs_lastmodifieddate`). Legacy fields including `portalId`, `isDeleted`, top-level `property_*` fields and legacy association ID fields are removed. Property history is now represented by `propertiesWithHistory`, keyed by property name. Deals retain the Objects API association structure, with additional association pages retrieved before records are written. Archived objects are excluded. Re-discover the catalog and perform a full resync of both streams.
  * **Breaking:** `contacts_by_company` now includes contacts associated through non-primary company associations, which can increase record counts. Downstream consumers should account for the expanded association coverage.
  * **Breaking:** `subscription_changes` now uses HubSpot's date-based Events API (`/events/event-occurrences/2026-09`) for communication subscription and channel consent events. The primary key is now event `id` (previously `timestamp`/`portalId`/`recipient`) and the replication key is `occurredAt` (previously `startTimestamp`). Records use the Events API structure, with `objectId` replacing the recipient email address. The `subscription_chunk_size` setting is no longer used. The OAuth connection requires the `business-intelligence` scope and must be reauthorized if this scope was not previously granted. Events may arrive late or be backfilled, so incremental syncs use the configurable `subscription_changes_lookback_hours` window (default: 24; `0` disables the lookback). Events arriving outside this window require a full resync to recover.
  * **Breaking:** `forms` now uses the stable HubSpot Forms v3 API (`/marketing/v3/forms`). The primary key is now `id` (previously `guid`) and records follow the v3 form definition structure; legacy v2 fields are removed. `form_submissions` retains its existing endpoint and uses the form `id`. Its shared bookmark now advances only after submissions for all forms have been read, preventing older submissions from being skipped when a sync is interrupted. [#305](https://github.com/singer-io/tap-hubspot/pull/305)

## 5.0.0
  * Migrated the deal_pipelines stream to the new HubSpot CRM Pipelines API to replace the deprecated v1 endpoint ahead of its sunset. [#312](https://github.com/singer-io/tap-hubspot/pull/312)
  * Updated the response schema to align with the new API structure.

## 4.7.2
  * Added a deprecation warning for the legacy endpoint used by `deal_pipelines` in discovery and sync. [SAC-32684] [#313](https://github.com/singer-io/tap-hubspot/pull/313)

## 4.7.1
  * Exclude `contact_lists` and `list_memberships` from discovery when the `contact_lists` access probe gets HTTP 403, without retrying, instead of failing discovery for every stream. A POST 403 during sync still fails the sync [SAC-32532] [#311](https://github.com/singer-io/tap-hubspot/pull/311)

## 4.7.0
  * Include archived (deactivated) owners and archived (deleted) tickets in sync by querying HubSpot's `archived=true` records in addition to active ones [SUPPORT-12339] [#309](https://github.com/singer-io/tap-hubspot/pull/309)
  * Fix `--catalog` CLI flag being silently ignored (main_impl only checked the deprecated `--properties` flag, causing syncs run with `--catalog` to do nothing) [#309](https://github.com/singer-io/tap-hubspot/pull/309)

## 4.6.0
  * Exclude 403-forbidden streams from discovery instead of failing [#302](https://github.com/singer-io/tap-hubspot/pull/302)
  * Raise HubspotForbiddenError when no streams are accessible

## 4.5.0
  * Migrate engagements sync from `/paged` to `/engagements/v1/engagements/modified/after` with opaque cursor-based pagination for incremental, crash-safe resume.

## 4.4.0
  * Upgrade OAuth v1 API to the latest date-based versioned API  [#306](https://github.com/singer-io/tap-hubspot/pull/306)

## 4.3.2
  * Sync contact_lists in sorted order. [#304](https://github.com/singer-io/tap-hubspot/pull/304)

## 4.3.1
  * Bump requests to 2.33.0 for security updates [#303](https://github.com/singer-io/tap-hubspot/pull/303)

## 4.3.0
  * Always write bookmarks for form_submissions and list_memberships streams, even when there are no records. [#292](https://github.com/singer-io/tap-hubspot/pull/292)

## 4.2.0
  * Refactor parent-stream metadata for contacts_by_company, form_submissions, and list_memberships [#290](https://github.com/singer-io/tap-hubspot/pull/290) 

## 4.1.0
  * Add new streams [#284](https://github.com/singer-io/tap-hubspot/pull/284)
    * [form_submissions](https://developers.hubspot.com/docs/api-reference/legacy/forms-v1/submissions/get-form-integrations-v1-submissions-forms-form_guid)
    * [list_memberships](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/memberships/get-crm-v3-lists-listId-memberships)

## 4.0.2
  * Retry the API requests for all the errors [#282](https://github.com/singer-io/tap-hubspot/pull/282)

## 4.0.1
  * Updates all non-primary key fields to be nullable [#281](https://github.com/singer-io/tap-hubspot/pull/281)

## 4.0.0
  * Upgrade API version v1 to v3 for [contacts](https://developers.hubspot.com/docs/api-reference/crm-contacts-v3/basic/get-crm-v3-objects-contacts) and [contact_lists](https://developers.hubspot.com/docs/api-reference/crm-lists-v3/lists/post-crm-v3-lists-search) stream.
  * Update primary_key to `id` and replication_key to `updatedAt` for `contacts` [#277](https://github.com/singer-io/tap-hubspot/pull/277)

## 3.3.0
  * Add support for personal access tokens (api_key) instead of passing oauth creds [#276](https://github.com/singer-io/tap-hubspot/pull/276)

## 3.2.1
  * Bump dependency versions for twistlock compliance [#268](https://github.com/singer-io/tap-hubspot/pull/268)

## 3.2.0
  * Add support for `select_fields_by_default` config property [#266](https://github.com/singer-io/tap-hubspot/pull/266)
  * Fix dependabot issue

## 3.1.1
  * Replace legacy properties for Contacts and Deals [#265](https://github.com/singer-io/tap-hubspot/pull/265)

## 3.1.0
  * Renames custom object that shares name with standard objects [#263](https://github.com/singer-io/tap-hubspot/pull/263)

## 3.0.0
  * Upgrade Owners API endpoint [#256](https://github.com/singer-io/tap-hubspot/pull/256)

## 2.13.2
  * Fix out-of-index error [#253](https://github.com/singer-io/tap-hubspot/pull/253)

## 2.13.1
  * Optimise contacts_by_company implementation [#250](https://github.com/singer-io/tap-hubspot/pull/250)

## 2.13.0
  * HubSpot Custom CRM Objects Support [#242](https://github.com/singer-io/tap-hubspot/pull/242)

## 2.12.2
  * Use engagements_page_size advanced option [#234](https://github.com/singer-io/tap-hubspot/pull/234)

## 2.12.1
  * Use sync start time for writing bookmarks [#226](https://github.com/singer-io/tap-hubspot/pull/226)

## 2.12.0
  * Include properties(default + custom) in tickets stream [#220](https://github.com/singer-io/tap-hubspot/pull/220)

## 2.11.0
  * Implement new stream - `tickets` [#218](https://github.com/singer-io/tap-hubspot/pull/218)
  * Update integration tests for the tickets stream implementation [#219](https://github.com/singer-io/tap-hubspot/pull/219)

## 2.10.0
  * Updated replication method as INCREMENTAL and replication key as property_hs_lastmodifieddate for deals and companies streams [#195](https://github.com/singer-io/tap-hubspot/pull/195)
  * Fixed Pylint errors [#204](https://github.com/singer-io/tap-hubspot/pull/204)

## 2.9.6
  * Implement Request Timeout [#177](https://github.com/singer-io/tap-hubspot/pull/177)
  * Add version timestamp in contacts [#191](https://github.com/singer-io/tap-hubspot/pull/191

## 2.9.5
  * Fixes a bug in sending the fields to the v3 Deals endpoint [#145](https://github.com/singer-io/tap-hubspot/pull/145)

## 2.9.4
  * Reverts 142 [#144](https://github.com/singer-io/tap-hubspot/pull/144)

## 2.9.3
  * Add support for property_versions [#142](https://github.com/singer-io/tap-hubspot/pull/142)

## 2.9.2
  * Change `POST` to V3 Deals to use one non-standard field instead of all fields we want [#139](https://github.com/singer-io/tap-hubspot/pull/139)
    * See the pull request for a more detailed explaination

## 2.9.1
  * Add retry logic to V3 calls [#136](https://github.com/singer-io/tap-hubspot/pull/136)

## 2.9.0
  * Add fields to Deals stream - `hs_date_entered_*` and `hs_date_exited_*` [#133](https://github.com/singer-io/tap-hubspot/pull/133)

## 2.8.1
  * Reverts `v2.8.0` back to `v.2.7.0`

## 2.8.0
  * Add fields to Deals stream - `hs_date_entered_*` and `hs_date_exited_*` [#124](https://github.com/singer-io/tap-hubspot/pull/124)

## 2.7.0
  * Fields nested under `properties` are copied to top level and prepended with `property_` [#107](https://github.com/singer-io/tap-hubspot/pull/107)

## 2.6.5
  * For `deals` stream, use `includeAllProperties` flag instead of appending all properties to request url [#112](https://github.com/singer-io/tap-hubspot/pull/112)

## 2.6.4
  * When making `deals` requests, only attach `properties` if selected [#102](https://github.com/singer-io/tap-hubspot/pull/102)

## 2.6.3
  * Use the metadata library better

## 2.6.2
  * Revert the revert. Go back to v2.6.0.

## 2.6.1
  * Revert v2.6.0 to v.2.5.2

## 2.6.0
  * Replaced `annotated_schema` with Singer `metadata`
  * Added integration tests to CircleCI

## 2.5.2
  * Companies and Engagements have a new pattern to catch records that are updated during a long-running sync. Rather than using a lookback window, the bookmark value will be limited to the `min(current_sync_start, max_bk_seen)` [#98](https://github.com/singer-io/tap-hubspot/pull/98)

## 2.4.0
  * The owners stream can optionally fetch "inactive owners" [#92](https://github.com/singer-io/tap-hubspot/pull/92)

## 2.3.0
  * Engagements will now track how long the stream takes to sync, and look back on the next run by that amount to cover potentially missed updates due to asynchronous updates during the previous sync [#91](https://github.com/singer-io/tap-hubspot/pull/91)

## 2.2.8
  * When resuming an interrupted sync, will now attempt all streams before exiting [#90](https://github.com/singer-io/tap-hubspot/pull/90)

## 2.2.7
  * Add `delivered`, `forward`, `print`, `reply`, `spamreport` to `campaigns.counters`

## 2.2.6
  * Change a loop over `dict.items()` to `dict.values()` because the keys returned were not being used [#82](https://github.com/singer-io/tap-hubspot/pull/82)

## 2.2.5
  * Update version of `requests` to `2.20.0` in response to CVE 2018-18074

## 2.2.4
  * Ensure that deal associations are being retrieved if `associations` are selected in the catalog [#79](https://github.com/singer-io/tap-hubspot/pull/79)

## 2.2.3
  * Scrub the access token from error messages Hubspot returns when there are insufficient permissions [#75](https://github.com/singer-io/tap-hubspot/pull/75)

## 2.2.2
  * Fix a bug with the 'engagements' stream which requires the 'engagement' field to have automatic inclusion [#74](https://github.com/singer-io/tap-hubspot/pull/74)

## 2.2.1
  * Fix a bug with the 'inclusion' metadata for replication_key fields [#72](https://github.com/singer-io/tap-hubspot/pull/72)

## 2.2.0
  * Adds property selection to the tap [#67](https://github.com/singer-io/tap-hubspot/pull/67)
  * Removed the keywords stream as it is deprecated [#68](https://github.com/singer-io/tap-hubspot/pull/68)
  * Schema updates [#69](https://github.com/singer-io/tap-hubspot/pull/69) [#70](https://github.com/singer-io/tap-hubspot/pull/70)
