# RentWise Chicago

Chicago housing and mobility planners need a tract-level view of rents, building activity and bike access to choose neighborhoods for closer review. The demonstrated analytical slice compares Census median gross rent with Chicago permit activity. The first pass matched 155,357 of 207,052 permits across 771 GEOIDs.

## Architecture and current evidence

```mermaid
flowchart LR
    A[Public source extracts] --> B[Cloud Storage Bronze]
    B --> C[Cloud SQL staging]
    C --> D[Snowflake tract star]
    D --> E[Streamlit and read-only MCP]
```

The Google Cloud Storage Transfer console confirmed about 2 TB of NOAA radar files landed on Dec 7, 2026. The housing / permit SQL and six-file KLOT metadata EDA ran locally. The Cloud SQL staging run and the Snowflake warehouse load both reconciled with the source on all seven controls, including a repeat run. Warehouse-backed Streamlit, MCP and continuous Divvy processing require a verified deployment. See `evidence/` for observed results only.

The housing batch parses the pinned CSV and ACS files in Python, stages normalized release, permit, permit type and rental tables in PostgreSQL, and loads Snowflake facts and dimensions. Snowflake serves a tract profile view. The optional Spark job processes incoming Divvy station snapshots with a watermark and checkpoint. Spark station windows still need a validated tract mapping and warehouse load. Radar inventory counts objects and stored bytes by radar and UTC day. It does not decode precipitation.

## Sources

| Source | Size or rate and acquisition | Use and challenge |
|---|---|---|
| [City building permits](https://data.cityofchicago.org/Buildings/Building-Permits/ydr8-5enu) | 207,052 rows, Jan 2021 to Dec 6, 2026. City Open Data CSV/API. | Public City records. Distinguish all permit records from new construction. Reconstruct GEOID provisionally under a Cook County assumption. |
| [Census ACS 2024 summary files](https://www.census.gov/programs-surveys/acs/data/summary-file.2024.html) | B25064 file was about 17 MB and had 1,287 positive Cook County tract estimates. | Public Census estimates. Retain margins of error and review missing and extreme values. |
| [TIGER/Line](https://www.census.gov/geographies/mapping-files/time-series/geo/tiger-line-file.html) | Illinois 2024 tract ZIP about 10 MB. | Public Census boundaries. Use them to validate the City tract codes before production use. |
| [Zillow](https://www.zillow.com/research/data/) and [HUD](https://www.huduser.gov/portal/datasets/fmr/smallarea/index.html) | Week 8 snapshots contained 8,340 ZORI ZIPs nationally and 51,871 HUD rows nationally. | Context at native ZIP grain. Follow Zillow's terms and cite both sources. The tract findings use Census. |
| [Divvy GBFS](https://divvybikes.com/system-data) | Three prototype captures, 6,237 station observations. Public feed fetched through discovery. | Follow the Divvy data license, use its published TTL and retain freshness flags. |
| [NOAA NEXRAD](https://registry.opendata.aws/noaa-nexrad/) | 347,073 Level II files transferred through Google Cloud Storage Transfer, about 2 TB. | NOAA open archive. Separate nationwide object inventory from the Chicago KLOT weather analysis. |

To recreate the input extracts, export City fields `id,permit_,permit_type,issue_date,census_tract,community_area,latitude,longitude,reported_cost,residential_unit_change` with issue dates from 2021-01-01 to 2025-12-31 and from 2026-01-01 to 2026-12-06, inclusive. Save the two exports as `permits_2021_2025.csv` and `permits_2026.csv`. Get the 2024 5-year B25064 table-based ACS summary file and extract `acsdt5y2024-b25064.dat`. City edits after the original export can change counts. Reuse the pinned team extracts for exact reproduction.

## Reproduce the local checks

```sh
python3 sql/run_queries.py /path/to/tract_sources
python3 cloud/profile_local.py /path/to/tract_sources
python3 cloud/radar_inventory.py --local /path/to/klot_samples
```

`notebooks/eda.ipynb` displays the verified EDA outputs included under `evidence/`. Rent totals are arithmetic controls, not market totals.

## Run the cloud batch

Use an existing approved Google Cloud trial project, a Cloud SQL PostgreSQL instance reachable through the Cloud SQL Auth Proxy, and a Snowflake trial warehouse and database. Run from a cloud host with GCS application credentials and authorized access. Use trial credits only and do not upgrade GCP to a paid billing account. Keep connection settings in the local credential stores or environment, outside this repo. The Snowflake write profile needs the ability to create the RENTWISE schema and its tables and use the warehouse. The separate read profile needs only usage and SELECT on RENTWISE.TRACT_PROFILE.

1. Put the three pinned input files and the Illinois 2024 TIGER/Line tract ZIP (named `illinois_tracts_tiger2024.zip`) under `gs://BUCKET/rentwise/tract-inputs/`.
2. Install dependencies with `python -m pip install -r requirements.txt`.
3. Set `CLOUD_SQL_DSN` through the shell or approved secret store. Start the Cloud SQL Auth Proxy separately and set `SNOWFLAKE_CONNECTION_NAME` to the existing connector profile name.
4. Run `python cloud/run_pipeline.py --bucket BUCKET`. Capture the output and Snowflake query ID. Run twice serially against the same inputs and compare all reconciliation counts and the release hash. Run only one warehouse writer at a time.
5. Set `RENTWISE_RELEASE` to the output release hash and `SNOWFLAKE_READ_CONNECTION_NAME` to the read-only profile. Run `streamlit run cloud/app.py` and show the tract profile.
6. Configure Claude Desktop to launch the Python environment and absolute path to `cloud/mcp_server.py` as a local stdio MCP server. Pass the release and read-only profile name through its runtime environment. Ask for the five tracts with the most permits, then compare with Streamlit.

The warehouse declares dimension/fact keys and checks duplicates and row reconciliation in the load. Permit fact grain is one City record per pinned release. Rent fact grain is one tract per pinned release. The cloud loader assigns permit tracts from coordinates using 2024 TIGER/Line boundaries. Coordinates without a unique match remain null. The original City code is used separately in the sensitivity audit. A release with a structural geography change needs explicit remapping. Station SCD2 history belongs to the future station dimension and is not part of the housing load.

## Run the separate radar and streaming checks

```sh
python cloud/radar_inventory.py --bucket BUCKET --prefix nexrad/managed/
python cloud/divvy_collector.py --bucket BUCKET --duration-seconds 900 --output outputs/divvy
spark-submit cloud/station_spark.py gs://BUCKET/rentwise
```

Use Spark 3.5+ with a configured Google Cloud Storage connector and credentials. Keep a stable checkpoint. Spark runs available-now micro-batches over new observations, and completed windows depend on the watermark advancing. Demonstrate two scheduled runs and inspect fresh events, processing progress and checkpoint reuse. The City permit poller is separate and records changes rather than treating each poll as a new permit.

## Team and demo

Jifei Chen owns sources and landing, Zheyu Huang owns staging and warehouse, and Yifeng Luo owns analysis and serving. Confirm actual ownership before recording. See `Recording_Guide.md` for the approximately 15-minute walkthrough and handoffs.

## Spatial validation and rate sensitivity

Run the following from the extracted project root. Use the same City and B25064 files as above, the ACS 2024 B25003 table-based extract, and the Illinois 2024 TIGER/Line census tract ZIP saved as `illinois_tracts_tiger2024.zip`. The scripts use only Python's standard library.

```sh
python3 analysis/tract_sensitivity.py /path/to/tract_sources > evidence/tract_sensitivity.json
python3 analysis/build_dashboard.py
```

Open `analysis/dashboard.html` for the interactive, offline analysis demo. The coordinate match uses a point-in-polygon join against Cook County tracts. Permits with missing, non-finite, outside, or ambiguous coordinates remain in the audit totals. The 2021–2025 findings require a spatially matched tract with positive ACS rent and occupied units. Tiers are assigned by rent order with GEOID as a deterministic tie breaker. The pooled rate divides the sum of permits by the sum of ACS estimated occupied units. The denominator includes both owner- and renter-occupied units and uses the same ACS vintage for all five permit years.

The original City-code join yielded 155,357 permits with positive ACS rent. The spatial audit yielded 198,884, or 96.1% of the 207,052 permits. Among coordinate-mapped permits with a City code, 44,328 assigned GEOIDs differed across the two methods. Differences can reflect geography or source coding and should not be treated automatically as errors in either source.

The spatial high-rent tier had 175.1 permits per 1,000 occupied units compared with 135.1 in the low-rent tier. The ratio of these pooled rates is about 1.30. The sensitivity screen requires published rent and occupied-unit margins of error no larger than half the corresponding estimates and reassigns the rent tiers. Under that screen the analogous rates were 177.2 and 133.3. These are descriptive comparisons of all building permit types.


### Warehouse verification for the spatial release

With the original snapshots and tract ZIP, the preflight should produce 207,052 unique permits, 198,884 matches to positive ACS rent, and 3,638 missing spatial tract keys. Cloud SQL and Snowflake must reproduce the same named controls before the release is shown as deployed. The offline dashboard adds occupied-unit denominators and uncertainty scenarios. The Snowflake tract profile serves permit counts and rent. The Snowflake load for this release is verified below.

### Verified cloud radar inventory

Cloud Shell read the complete GCS transfer manifest and aggregated 347,275 source entries totaling 2,000,002,614,118 bytes across 203 station codes and seven UTC dates. The transfer service separately reports 347,073 transferred objects and 202 duplicate names skipped, with zero errors. For the KLOT subset, querying actual stored object metadata under each of its seven date prefixes returned 1,944 objects and 11,495,946,039 bytes, exactly matching its manifest subset. See `evidence/cloud_radar_reconciliation.json`. This is cloud object reconciliation. The Snowflake tract load is verified separately below.

### Verified Cloud SQL staging

The pinned release was staged through the Cloud SQL Auth Proxy into `rentwise-postgres`. Source counts matched Cloud SQL on all seven controls. See `evidence/cloud_sql_reconciliation.json` for the release ID, source hashes and verified counts, including 207,052 unique permit records and 198,884 matched permits. Cloud SQL verification covers the staging database. It does not validate a Snowflake load.

### Verified Snowflake warehouse load

On Dec 9, 2026, `cloud/run_pipeline.py --bucket rentwise-chicago-raw` ran end to end from Cloud Shell: it read the four pinned inputs from `gs://rentwise-chicago-raw/rentwise/tract-inputs/`, staged them in Cloud SQL (`rentwise-postgres`) and loaded the RENTWISE star schema in Snowflake. Snowflake matched the source on all seven controls: 207,052 permit rows and distinct permits, 1,287 rent rows and distinct rent tracts, a rent control sum of 1,936,423, 198,884 matched permits and 3,638 permits missing a tract. A second serial run against the same inputs produced the same release (`a512429d…`) and identical counts, so reloading does not duplicate facts. Snowflake query IDs: `01c8f354-010a-6467-0000-0013e82ec0f9` (run 1) and `01c8f359-010a-6467-0000-0013e82ec125` (run 2). See `evidence/cloud_snowflake_reconciliation.json` and the Snowflake Query History screenshots in `evidence/screenshots/`, which show both reconciliation queries and the preceding MERGE, DELETE and INSERT steps completing successfully. The Cloud SQL instance was stopped after the runs.

