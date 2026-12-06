<div align="center">

# Azure Data Factory End-to-End Medallion Aviation Pipeline

**Airline spend analytics for a corporate travel agency: three source systems, three medallion layers, four business views that reconcile to the last booking.**

Azure Data Factory · ADLS Gen2 · Delta Lake · Azure SQL · Logic Apps

</div>

<p align="center">
  <img src="docs/architecture.png" width="100%" alt="Architecture: on-prem files through a self-hosted integration runtime, Azure SQL and a REST API land in Bronze on ADLS Gen2; a mapping data flow upserts them into Silver as Delta; joins, aggregates and window ranks build four Gold business views for Power BI; parent_pipeline orchestrates the Bronze ingestion and calls a Logic App email alert on success">
</p>
<p align="center"><sub>parent_pipeline orchestrates the Bronze ingestion only; SilverLayer and GoldLayer run as their own pipelines. Power BI is the intended consumer, and the report is the next build.</sub></p>

## The problem

**Scenario.** A corporate travel agency books long-haul trips for its clients across ten hub airports and ten airlines. Once a year its account team negotiates airline deals, and it needs answers it can defend:

1. Which airlines carry our clients' spend, and at what price?
2. Which routes are contestable, and which does one airline own?
3. Which hubs matter, and who controls them?
4. Which travellers drive the volume, and which airline gets their loyalty?

The data sits in three systems: booking records in Azure SQL, reference files on the agency's own network, and an airports feed served over a REST API. None of it arrives clean.

## What the pipeline delivers

- **{{bookings}} bookings** from {{first_month}} to {{last_month}} for {{passengers}} travellers, landed from all three systems into ADLS Gen2
- **Incremental loads:** the second run moved only the {{batch2_bookings}} bookings added since the first
- **A Silver contract** that fixes text keys, mixed country casing, padded values and duplicate columns before anything reaches Gold
- **Four Gold views**, one per question, rebuilt from Silver on every run
- **Reconciled after every run:** a validation data flow fails the run if any view drifts from Silver <!-- VERIFY: build ValidateGold first -->
- **Alerting:** a Logic App emails the outcome of every Bronze ingestion

## What the Gold views answer

| Question | View | One row per | Rows | Built with |
|---|---|---|---:|---|
| Which airlines carry the spend, and at what price? | `BusinessViewAirlines` | airline | 10 | revenue rank, market share, fare index, routes served and led |
| Which routes are contestable, and which are owned? | `BusinessViewFlights` | service (route and airline) | {{services}} | route rank and share, route HHI, network Pareto (ABC), top-5 flag |
| Which hubs matter, and who controls them? | `BusinessViewAirports` | airport | 10 | traffic rank, net flow, airline concentration (HHI) |
| Which travellers drive the volume, and who gets their loyalty? | `BusinessViewPassengers` | traveller | {{passengers}} | RFM scores and value tier, top airline, share of wallet |

**What the data says**

<!-- Fill every slot from the Gold views of the published run. Keep a finding only if its numbers support it. -->

- **Spend concentrates.** {{a_services}} of {{services}} services ({{a_pct}}) carry 80% of revenue, so deals on a short list of routes cover most of the spend.
- **Size and leadership diverge.** {{top_revenue_airline}} earns the most revenue with a {{top_share}} market share, while {{most_routes_airline}} leads the most routes: {{most_routes}} of {{routes}}.
- **Some routes are contestable, some are owned.** Route HHI runs from {{hhi_min}} on {{hhi_min_route}} to {{hhi_max}} on {{hhi_max_route}}.
- **Hubs belong to their home airline.** {{hub_airline}} holds {{hub_share}} of departures at {{hub_city}}.
- **A minority drives the volume.** Platinum travellers are {{platinum_pct}} of travellers and bring {{platinum_rev_pct}} of revenue.

<details>
<summary>Sample output: the five highest-revenue services</summary>

<!-- Paste the five is_top5 rows from BusinessViewFlights, ordered by network_rank -->

| Service | Route | Airline | Bookings | Revenue | Route share | Route HHI |
|---|---|---|---:|---:|---:|---:|

A `service_id` combines the origin airport, destination airport and airline IDs.

</details>

## Architecture

| Entity | Source | Bronze | Silver (Delta) | Rows | Role in Gold |
|---|---|---|---|---:|---|
| Bookings | Azure SQL, incremental | `sql/` | `sqlsource/` | {{bookings}} | fact, one row per booking |
| Airports | REST API, JSON | `github/` | `APIsource/` | 10 | role-playing dimension: origin and destination |
| Airlines | on-prem files | `onprem/` | `DimAirline/` | 10 | dimension |
| Flights | on-prem files | `onprem/` | `DimFlight/` | {{flights}} | dimension |
| Travellers | on-prem files | `onprem/` | `DimPassenger/` | {{traveller_profiles}} | dimension |

<details>
<summary>Factory inventory</summary>

| Item | Type | Role |
|---|---|---|
| `parent_pipeline` | Pipeline | Runs the three ingestion pipelines in order, then the Bronze alert |
| `onprem_ingestion` | Pipeline | Copies the on-prem files through the self-hosted integration runtime |
| `API_ingestion` | Pipeline | Pulls the airports JSON from the REST API |
| `SQLtoDatalakeIncremental` | Pipeline | Copies bookings added since the last load from Azure SQL <!-- VERIFY: exact pipeline name after the rename --> |
| `helper_pipeline_for_dynamic_mapping` | Pipeline | <!-- VERIFY: what it does and which pipeline calls it, or delete it from the factory --> |
| `SilverLayer` | Pipeline | Runs the `DataTransformation` data flow |
| `GoldLayer` | Pipeline | Runs the `DataServing` data flow, then `ValidateGold` |
| `DataTransformation` | Mapping data flow | Bronze to Silver: one stream per entity |
| `DataServing` | Mapping data flow | Silver to Gold: one conformed stream, four views |
| `ValidateGold` | Mapping data flow | Totals each Gold view against the Silver fact and fails the run on a mismatch <!-- VERIFY: build it first --> |
| `adfprojectlogicapp` | Logic App | HTTP trigger, then Send an email (V2) |

</details>

## How each layer works

### Bronze: three systems, one landing zone

Azure can't reach into a private network, so a self-hosted integration runtime runs inside it, reads the files and calls out to Azure over port 443. Opening inbound access to the network was the alternative, and the reason not to.

<p align="center">
  <img src="docs/bronze-on-prem-shir.png" width="80%" alt="Private network: the self-hosted integration runtime reads the on-prem files and calls out to Azure Data Factory over port 443, then lands the files in Bronze on ADLS Gen2; Azure Data Factory cannot reach into the network">
</p>

`parent_pipeline` orchestrates the Bronze layer only. It runs the on-prem, API and SQL ingestions as Execute Pipeline activities with *Wait on completion* on. Without it, a step counts as done when its child pipeline starts, not when it finishes.

<!-- REDRAW after the new run: the bar labels show the durations of the 2 December run -->
<p align="center">
  <img src="docs/bronze-run-order.png" width="80%" alt="Wait on completion on: on-prem, API and SQL ingestion run one after another and the alert follows once all three have landed. Wait on completion off: all four start together and the alert goes out before the data lands">
</p>

In the real run, each step starts when the previous one ends:

<!-- REPLACE with a screenshot of the new parent_pipeline run -->
<p align="center">
  <img src="docs/bronze-parent-run.png" width="75%" alt="parent_pipeline run: the on-prem, API and SQL Execute Pipeline activities and the Pipeline Alert Web activity all succeeded, each starting after the previous one finished">
</p>

ADF has no email activity, so after the last ingestion a Web activity posts the run details to a Logic App, which sends the email:

<p align="center">
  <img src="docs/bronze-alert.png" width="90%" alt="Logic App with an HTTP trigger and Send an email (V2), and the email it sends: pipeline parent_pipeline, status Succeeded, a blurred run ID and no error message">
</p>

The SQL ingestion is incremental: a Lookup reads the last load watermark, and the Copy activity pulls only bookings past it. The first run moved {{batch1_bookings}} bookings; the second moved only the {{batch2_bookings}} added since. <!-- VERIFY: watermark column and where the watermark is stored (bronze/monitor?) -->

### Silver: a typed contract, upserted into Delta

`SilverLayer` runs the `DataTransformation` mapping data flow, one stream per entity.

<p align="center">
  <img src="docs/silver-dataflow.png" width="100%" alt="DataTransformation data flow canvas with five streams: DimAirline, DimFlight, DimPassenger, sqlsource for the bookings fact from Azure SQL, and APIsource for airports from the REST API, each ending in a Delta sink">
</p>

| Rule | Found in Bronze | Enforced in Silver |
|---|---|---|
| Integer keys | `passenger_id`, `flight_id` and `airline_id` arrive as text, `airport_id` as a 16-bit integer | every key is an integer, so each Gold join compares integer to integer |
| One country casing | airlines use upper case (`USA`, `HONG KONG`); airports and travellers use title case | one casing across all dimensions |
| Trimmed text | {{padded_values}} values with leading or trailing spaces | every text column trimmed, so a padded name can't split a group |
| No duplicate columns | `DimPassenger` carries `first_name2` and `last_name2` | both dropped |

A sink only inserts by default, so every rerun would duplicate rows. Alter Row marks each row for upsert, and the Delta sink matches it on the entity key, so a rerun updates rows in place.

<!-- REDRAW after the new run: the boxes show 1,000 and 2,000 rows from the old data -->
<p align="center">
  <img src="docs/silver-upsert.png" width="85%" alt="Insert only: a rerun doubles the bookings table. Alter Row upsert on the key: the rerun keeps the same row count, updated in place">
</p>
<p align="center"><sub>The same rerun of the bookings table under both settings.</sub></p>

<!-- REPLACE with a screenshot of the new SilverLayer run -->
<p align="center">
  <img src="docs/silver-run.png" width="75%" alt="SilverLayer debug run: the SilverDataFlow activity succeeded">
</p>

### Gold: one conformed stream, four views

`GoldLayer` runs the `DataServing` mapping data flow. The bookings fact joins all five dimensions with left outer joins into one conformed stream, which branches into the four views.

<p align="center">
  <img src="docs/gold-dataflow.png" width="100%" alt="DataServing data flow canvas: dimension sources and the fact join into a conformed stream that branches into BusinessViewPassengers, BusinessViewFlights, BusinessViewAirports and BusinessViewAirlines, each ending in a Delta sink; a second airport source is aliased for the destination join">
</p>

The views are recomputed in full from Silver on every run, so each sink overwrites its table. <!-- VERIFY: true only once the four Gold sinks use Table action Overwrite --> If service E loses its only booking, for example when that booking moves to another airline and creates service F, an upsert keeps E with revenue that no longer exists in Silver, and the totals stop reconciling. Overwrite drops it.

<p align="center">
  <img src="docs/gold-overwrite.png" width="80%" alt="Upsert on the service key: run 2 keeps stale service E next to new service F, six rows. Insert with overwrite: run 2 holds A, B, C, D and F, five rows rebuilt from Silver">
</p>

## Design decisions

| Decision | Chosen | Rejected | Why |
|---|---|---|---|
| Joins to dimensions | Left outer | Inner | {{orphan_bookings}} bookings ({{orphan_rev_pct}} of revenue) have no traveller profile; inner joins would drop them without a trace |
| Bookings without a profile | Keep and label | Drop | {{no_profile_travellers}} travellers get `has_profile = false` and the name `Passenger <id>`, so their spend still counts |
| Network totals | One-row aggregate with a synthetic key, broadcast into a custom join | Cross join on a constant `true()` | A custom join needs a column from each side; broadcasting the one-row side avoids a shuffle |
| Ties in rankings | Ties share a rank: dense for routes and the network, standard for RFM | Row numbers, which break ties arbitrarily | Two services with the same revenue get the same rank. Row numbers appear only where one row must win: the top airline per traveller, tie-broken by revenue, bookings, then name |
| Proving correctness | Totals checked on the written Gold tables after each run | Step-by-step debug previews | Previews read a capped sample and timed out on the ranking steps; the validation data flow reads every row |

## Validation

A green run proves the pipeline finished, not that the numbers are right.

**While building:** every transformation was checked in data flow debug: Inspect for column count and types, and data preview against expected values, such as the route ranks on Beijing to Dubai.

**After every run:** the `ValidateGold` data flow reads the four written views and the Silver fact, totals each one and runs an Assert: if any view stops matching Silver, the data flow fails. <!-- VERIFY: build it first -->

| Table | Rows | Bookings | Revenue |
|---|---:|---:|---:|
| Silver `sqlsource` (fact) | {{bookings}} | {{bookings}} | {{revenue}} |
| `BusinessViewFlights` | {{services}} | {{bookings}} | {{revenue}} |
| `BusinessViewAirlines` | 10 | {{bookings}} | {{revenue}} |
| `BusinessViewAirports` (departures) | 10 | {{bookings}} | {{revenue}} |
| `BusinessViewPassengers` | {{passengers}} | {{bookings}} | {{revenue}} |

<!-- ADD the framed ValidateGold screenshot here as docs/validation-run.png -->

## Lessons from the build

**Columns that looked right failed the Delta sink.** The sink rejected `airport_id`, `frequency` and `frequency_score` with DF-SINK-005. The names carried trailing spaces that the designer doesn't show; the data flow script does, as `{airport_id }`. Renaming them in the Select's *Name as* field fixed it, and columns are now picked from the expression builder's schema list instead of typed.

**Data previews timed out on chained full-dataset ranks.** Each preview recomputes the whole upstream lineage, and a 16-core debug cluster still took 7 to 8 minutes. Each change is now tested with a full pipeline debug run instead of step previews.

**The first SQL read after an idle period timed out.** The serverless Azure SQL database auto-pauses, and the first connection fails while it resumes. A retry policy on the SQL activities, 2 retries 60 seconds apart, absorbs the wake-up. <!-- VERIFY: keep this line only once the retries are set -->

## Azure resources and run order

- ADLS Gen2 storage account with the `bronze`, `silver` and `gold` containers
- Azure SQL Database (serverless) holding the bookings table
- Self-hosted integration runtime on the machine that holds the on-prem files
- Logic App `adfprojectlogicapp`: HTTP trigger, then Send an email (V2)
- Data factory runs: `parent_pipeline` (Bronze), then `SilverLayer`, then `GoldLayer`, which ends with `ValidateGold` <!-- VERIFY: build ValidateGold first -->

This repository holds the README and the figures in `docs/`; the source files, the Delta tables and the factory itself stay in Azure.

## About the data

The bookings, travellers and flights are synthetic, generated for this project to behave like a real agency extract: home airlines dominate their hub routes, fares and flight times follow distance, demand follows the season, and a minority of frequent travellers carries most of the spend. The extract keeps the problems a real one has, text keys, mixed casing, padded values, duplicate columns and bookings without a traveller profile, so Silver has real work to do. Airline and airport names are real; every figure about them here comes from the synthetic data. The source files are not published.

## Security

- No credentials, connection strings or data in this repository.
- Screenshots blur run IDs, the storage account and server names.

## Limitations and next steps

- Orchestration and alerting cover Bronze only. Next: one master pipeline that chains Bronze, Silver and Gold, with a failure alert on every layer.
- The alert fires on success only, so a failed ingestion stays silent until someone checks ADF Monitor.
- Source deletes don't propagate: the watermark load sees new and changed bookings, and Silver upserts never delete.
- The Pareto running total uses a window over the whole network, which runs on one partition: fine at {{services}} services, the first step to rework at production scale.
- Next builds, in order: Assert-based data quality rules in Silver with a quarantine sink, then a star schema in Gold with the Power BI report.

## Author

**Roxani Kyritsi** · Analytics & BI · [LinkedIn](https://www.linkedin.com/in/VERIFY) · [GitHub](https://github.com/roxannekyr)
