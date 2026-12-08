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

The Google Cloud Storage Transfer console confirmed about 2 TB of NOAA radar files landed on Dec 7, 2026. The housing / permit SQL and six-file KLOT metadata EDA ran locally. Cloud SQL, Snowflake, Streamlit, MCP and continuous Divvy processing require a verified deployment. See `evidence/` for observed results only.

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

1. Put the three pinned input files under `gs://BUCKET/rentwise/tract-inputs/`.
2. Install dependencies with `python -m pip install -r requirements.txt`.
3. Set `CLOUD_SQL_DSN` through the shell or approved secret store. Start the Cloud SQL Auth Proxy separately and set `SNOWFLAKE_CONNECTION_NAME` to the existing connector profile name.
4. Run `python cloud/run_pipeline.py --bucket BUCKET`. Capture the output and Snowflake query ID. Run twice serially against the same inputs and compare all reconciliation counts and the release hash. Run only one warehouse writer at a time.
5. Set `RENTWISE_RELEASE` to the output release hash and `SNOWFLAKE_READ_CONNECTION_NAME` to the read-only profile. Run `streamlit run cloud/app.py` and show the tract profile.
6. Configure Claude Desktop to launch the Python environment and absolute path to `cloud/mcp_server.py` as a local stdio MCP server. Pass the release and read-only profile name through its runtime environment. Ask for the five tracts with the most permits, then compare with Streamlit.

The warehouse declares dimension/fact keys and checks duplicates and row reconciliation in the load. Permit fact grain is one City record per pinned release. Rent fact grain is one tract per pinned release. The permit tract ID is provisional. A release with a structural geography change needs explicit remapping. Station SCD2 history belongs to the future station dimension and is not part of the housing load.

## Run the separate radar and streaming checks

```sh
python cloud/radar_inventory.py --bucket BUCKET --prefix nexrad/managed/
python cloud/divvy_collector.py --bucket BUCKET --duration-seconds 900 --output outputs/divvy
spark-submit cloud/station_spark.py gs://BUCKET/rentwise
```

Use Spark 3.5+ with a configured Google Cloud Storage connector and credentials. Keep a stable checkpoint. Spark runs available-now micro-batches over new observations, and completed windows depend on the watermark advancing. Demonstrate two scheduled runs and inspect fresh events, processing progress and checkpoint reuse. The City permit poller is separate and records changes rather than treating each poll as a new permit.

## Team and demo

Jifei Chen owns sources and landing, Zheyu Huang owns staging and warehouse, and Yifeng Luo owns analysis and serving. Confirm actual ownership before recording. See `Recording_Guide.md` for the approximately 15-minute walkthrough and handoffs.
