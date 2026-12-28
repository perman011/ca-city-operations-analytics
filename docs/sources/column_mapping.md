# Which source column feeds each shared column

The shared columns are described in [CONTEXT.md](../../CONTEXT.md). Column names were read from each city's API on December 27, 2026.

| Shared column | Los Angeles | San Francisco | Sacramento | Long Beach |
|---|---|---|---|---|
| `service_request_id` | `casenumber` | `service_request_id` | `ReferenceNumber` | `casenumber` |
| `created_at` | `createddate` | `requested_datetime` | `DateCreated` | `createddate` |
| `closed_at` | `closeddate` | `closed_date` | `DateClosed` | `closeddate` |
| `source_updated_at` | `systemmodstamp` | `updated_datetime` | `DateUpdated` | none |
| `status` | `status` | `status_description` | `PublicStatus` | `status` |
| `agency` | `department_name__c` | `agency_responsible` | none | none |
| `complaint_type` | `type` | `service_name` | `CategoryName` | `type` |
| `district` | `locator_council_district` | `supervisor_district` | `CouncilDistrictNumber` | `citydistrict_c` |
| `neighborhood` | `locator_sr_neigborhood_council_1` | `analysis_neighborhood` | `Neighborhood` | none |
| `latitude`, `longitude` | `geolocation__latitude__s`, `geolocation__longitude__s` | `lat`, `long` | the point, see below | `geolocation` |

- **Sacramento points:** ask for `outSR=4326`. Without it they arrive in metres, not lat/long.
- **Districts** become a whole number, or empty:
  - Los Angeles sends `1` to `15`, and also `0`, which isn't one of its districts.
  - San Francisco sends text like `7.0`.
  - Sacramento sends `District 1` to `District 8`, or `Non City`.
  - Long Beach sends `CD 1` to `CD 9`.
- **San Francisco's `agency_responsible`** is a work queue (102 of them in three days), such as `MTA - Parking Enforcement Dispatch`. Many start with the department. Decide how to group them when building San Francisco.
- **`complaint_type`:** which column feeds it is a choice made here, to revisit when matching categories across cities.
- **Sacramento categories:** `CategoryName` joins the two category levels. `CategoryLevel2` alone is ambiguous, because "General" appears under many groups.
- **LA's old system** uses other names: `srnumber`, `createddate`, `closeddate`, `updateddate`, `status`, `requesttype`, `owner`, `cd`, `ncname`, `latitude`, `longitude`.
