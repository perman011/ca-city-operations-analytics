# Which source column feeds each shared column

The shared columns are described in [CONTEXT.md](../../CONTEXT.md). Column names for the four California cities were read from each city's API on December 27, 2026. Chicago's and New York's are the ones their loaders ask for (`COLUMNS`).

| Shared column | Los Angeles | San Francisco | Sacramento | Long Beach | Chicago | New York |
|---|---|---|---|---|---|---|
| `service_request_id` | `casenumber` | `service_request_id` | `ReferenceNumber` | `casenumber` | `sr_number` | `unique_key` |
| `created_at` | `createddate` | `requested_datetime` | `DateCreated` | `createddate` | `created_date` | `created_date` |
| `closed_at` | `closeddate` | `closed_date` | `DateClosed` | `closeddate` | `closed_date` | `closed_date` |
| `source_updated_at` | `systemmodstamp` | `updated_datetime` | `DateUpdated` | none | `last_modified_date` | `:updated_at`, saved as `system_updated_at` |
| `status` | `status` | `status_description` | `PublicStatus` | `status` | `status`, and `duplicate` | `status` |
| `agency` | `department_name__c` | `agency_responsible` | none | none | `owner_department` | `agency_name` |
| `complaint_type` | `type` | `service_name` | `CategoryName` | `type` | `sr_type` | `complaint_type` |
| `district` | `locator_council_district` | `supervisor_district` | `CouncilDistrictNumber` | `citydistrict_c` | `ward` | `council_district` |
| `neighborhood` | `locator_sr_neigborhood_council_1` | `analysis_neighborhood` | `Neighborhood` | none | `community_area` | `community_board` |
| `latitude`, `longitude` | `geolocation__latitude__s`, `geolocation__longitude__s` | `lat`, `long` | the point, see below | `geolocation` | `latitude`, `longitude` | `latitude`, `longitude` |

- **Los Angeles departments** go through `transform/seeds/la_departments.csv`, which gives each spelling one name. It is keyed by the text before ` - ` or a tab, as what follows can name a person. The loader saves only that text when the list has it, and `Unlisted` when it doesn't.
- **Los Angeles neighborhoods** go through `transform/seeds/la_neighborhoods.csv`, which gives each neighborhood council one name. A spelling that isn't listed stays as the city sent it.
- **Sacramento points:** ask for `outSR=4326`. Without it they arrive in metres, not lat/long.
- **San Francisco points** are left empty when half of one is missing or it falls outside the city (2 requests in two years).
- **Districts** become a whole number, or empty:
  - Los Angeles sends `1` to `15`, and also `0`, which isn't one of its districts.
  - San Francisco sends text like `7.0`, and `0.0` when it doesn't know, which is left empty.
  - Sacramento sends `District 1` to `District 8`, or `Non City`.
  - Long Beach sends `CD 1` to `CD 9`.
  - Chicago sends a ward, `1` to `50`.
  - New York sends `01` to `51`.
- **Chicago and New York times** stay the city's own, not Pacific (proposed). New York's `:updated_at` arrives in UTC and is turned into New York time.
- **Chicago duplicates:** a request flagged `duplicate` gets the status `Duplicate` (proposed).
- **Chicago places:** information calls and aircraft noise complaints get no point, ward or community area (proposed). `transform/seeds/chicago_community_areas.csv` turns a `community_area` number into a name.
- **New York neighborhoods** are community boards (proposed): `12 MANHATTAN` becomes `Manhattan 12`.
- **New York categories:** 15 are written two ways, such as `PLUMBING` and `Plumbing`. Each pair gets one spelling: the mixed-case one, or the one with its apostrophe (`Building Marshal's Office`).
- **ZIP code and request channel** (`zip_code` and `origin` in Chicago, `incident_zip` and `open_data_channel_type` in New York) stay in the raw files only (proposed).
- **San Francisco's `agency_responsible`** is a work queue (102 of them in three days), such as `MTA - Parking Enforcement Dispatch`. The department is the text before ` - ` (proposed), after removing the `{DEPRECATED - DO NOT USE}` marker on retired queues. Bronze keeps the whole queue.
- **`complaint_type`:** which column feeds it is a choice made here, to revisit when matching categories across cities.
- **Sacramento categories:** `CategoryName` joins the two category levels. `CategoryLevel2` alone is ambiguous, because "General" appears under many groups.
- **LA's old system** uses other names: `srnumber`, `createddate`, `closeddate`, `updateddate`, `status`, `requesttype`, `owner`, `cd`, `ncname`, `latitude`, `longitude`.
