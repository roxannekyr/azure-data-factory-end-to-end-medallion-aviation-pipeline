<div align="center">

# Aviation Data Lake with Azure Data Factory and Medallion Architecture

**Three sources, three medallion layers, four business views.**

Azure Data Factory · ADLS Gen2 · Delta Lake · Azure SQL · Logic Apps

</div>

Airline bookings arrive from three places: files on a private network, an Azure SQL database and a REST API. Azure Data Factory lands them raw in ADLS Gen2, Silver enforces a typed contract in Delta tables, and Gold publishes four business views: who leads each route, which airlines and airports carry the network, and which passengers are worth the most. All four views branch from one conformed stream, so they start from the same 1,000 bookings.

<p align="center">
  <img src="docs/architecture.png" width="100%" alt="Architecture: on-prem files through a self-hosted integration runtime, Azure SQL and a REST API land in Bronze on ADLS Gen2; a mapping data flow upserts them into Silver as Delta; joins, aggregates and window ranks build four Gold business views for Power BI; parent_pipeline orchestrates the Bronze ingestion and calls a Logic App email alert on success">
</p>
<p align="center"><sub>parent_pipeline orchestrates the Bronze ingestion only; SilverLayer and GoldLayer run as their own pipelines. Power BI is the intended consumer; the report is under next steps.</sub></p>

## At a glance

- **Hybrid ingestion for the Bronze layer:** on-prem files through a self-hosted integration runtime, bookings copied incrementally from Azure SQL, airports from a REST API
- **Alert for the Bronze layer:** when all three ingestions succeed, a Logic App emails the run details
- **Silver layer contract:** one fact and four dimensions with integer keys, trimmed text and one country casing, upserted into Delta so a rerun updates rows instead of duplicating them
- **Gold layer:** four views at four grains (609 services, 10 airlines, 10 airports, 100 passengers), rebuilt from Silver on every run


## What the Gold views answer

| Business question | View | One row per | Rows | Built with |
|---|---|---|---:|---|
| Which airline leads each route, and how concentrated is the route? | `BusinessViewFlights` | service (route and airline) | 609 | route rank and share, route HHI, network Pareto (ABC), top-5 flag |
| Which airlines win share, and at what price? | `BusinessViewAirlines` | airline | 10 | revenue rank, market share, fare index, routes served and led |
| Which airports are hubs, and does one airline dominate them? | `BusinessViewAirports` | airport | 10 | traffic rank, net flow, airline concentration (HHI) |
| Which passengers are worth the most, and who owns their wallet? | `BusinessViewPassengers` | passenger | 100 | RFM scores and value tier, top airline, share of wallet |

**What the data says**

- Revenue is spread thin: the top 353 of 609 services (58%) make up the first 80% of revenue, and no airline holds more than 12.2% of the market.
- Route concentration varies more than threefold: HHI runs from 1,132 on Sydney to London (10 carriers) to 3,934 on Tokyo to Paris (3 carriers).
- No airline dominates an airport: the highest airline share at any airport is 18.2%, Emirates at New York.
- Platinum passengers are 21% of passengers and bring 32.0% of revenue, and loyalty is weak: no passenger gives a single airline more than 70% of their spend.

> [!NOTE]
> The bookings are a synthetic, AI-generated sample with evenly spread demand, so low concentration is the expected result here. The questions behind the views are real ones. US antitrust authorities assess airline competition route by route: in 2023 the Justice Department [challenged JetBlue's purchase of Spirit](https://www.justice.gov/opa/pr/justice-department-sues-block-jetblue-s-proposed-acquisition-spirit) over dozens of highly concentrated routes. Corporate travel buyers negotiate airline discounts on the same basis, against the share of their travel each airline wins on each city pair. On production data, these views would show where that concentration sits.

**Sample output: the five highest-revenue services**

| Service | Route | Airline | Bookings | Revenue | Route share | Route HHI |
|---|---|---|---:|---:|---:|---:|
| 9-5-8 | Frankfurt to Toronto | British Airways | 5 | 3,081 | 46.8% | 2,875 |
| 1-8-7 | New York to Dubai | Emirates | 6 | 2,949 | 53.0% | 3,556 |
| 10-6-1 | Sydney to Paris | United Airlines | 4 | 2,904 | 41.0% | 2,857 |
| 3-1-3 | Mumbai to New York | Delta Airlines | 5 | 2,892 | 31.4% | 1,972 |
| 7-2-6 | Tokyo to London | Air France | 5 | 2,872 | 39.3% | 2,730 |

A `service_id` combines the origin airport, destination airport and airline IDs.

## Architecture

### Data lineage

| Entity | Source | Bronze | Silver (Delta) | Rows | Role in Gold |
|---|---|---|---|---:|---|
| Bookings | Azure SQL, incremental | `sql/` | `sqlsource/` | 1,000 | fact, one row per booking, January to July 2025 |
| Airports | REST API, JSON | `github/` | `APIsource/` | 10 | role-playing dimension: origin and destination |
| Airlines | on-prem files | `onprem/` | `DimAirline/` | 10 | dimension |
| Flights | on-prem files | `onprem/` | `DimFlight/` | 10 | dimension |
| Passengers | on-prem files | `onprem/` | `DimPassenger/` | 9 | dimension |

### Factory inventory

Six pipelines do the work, and one helper pseudo-pipeline supports the dynamic mapping in the Bronze ingestion that `parent_pipeline` runs. Around them sit two mapping data flows (one each for Silver and Gold) and 14 datasets. One Logic App, created for the Bronze layer, sends the ingestion alert.

| Item | Type | Role |
|---|---|---|
| `parent_pipeline` | Pipeline | Runs the three ingestion pipelines in order, then the Bronze alert |
| `onprem_ingestion` | Pipeline | Copies the on-prem files through the self-hosted integration runtime |
| `API_ingestion` | Pipeline | Pulls the airports JSON from the REST API |
| `SQLtoDatalakeIncremental` | Pipeline | Copies bookings added since the last load from Azure SQL |
| `SilverLayer` | Pipeline | Runs the `DataTransformation` data flow |
| `GoldLayer` | Pipeline | Runs the `DataServing` data flow |
| `helper_pipeline_for_dynamic_mapping` | Helper pseudo-pipeline | Supports the dynamic mapping in the Bronze ingestion run by `parent_pipeline` |
| `DataTransformation` | Mapping data flow | Bronze to Silver: one stream per entity |
| `DataServing` | Mapping data flow | Silver to Gold: one conformed stream, four views |
| `adfprojectlogicapp` | Logic App | HTTP trigger, then Send an email (V2) |

## How each layer works

### Bronze: three sources, one landing zone

Azure can't reach into a private network, so a self-hosted integration runtime runs inside it, reads the files and calls out to Azure over port 443. Nothing in Azure has to reach in, so no inbound port is opened on the private network.

<p align="center">
  <img src="docs/bronze-on-prem-shir.png" width="80%" alt="Private network: the self-hosted integration runtime reads the on-prem files and calls out to Azure Data Factory over port 443, then lands the files in Bronze on ADLS Gen2; Azure Data Factory cannot reach into the network">
</p>

`parent_pipeline` orchestrates the Bronze layer only. It runs the on-prem, API and SQL ingestions as Execute Pipeline activities with *Wait on completion* on. Without it, a step counts as done when its child pipeline starts, not when it finishes.

<p align="center">
  <img src="docs/bronze-run-order.png" width="80%" alt="Wait on completion on: on-prem (1m 22s), API (26s) and SQL (55s) run one after another and the alert follows once all three have landed. Wait on completion off: all four start together and the alert goes out before the data lands">
</p>

In the real run, each step starts when the previous one ends:

<p align="center">
  <img src="docs/bronze-parent-run.png" width="75%" alt="parent_pipeline run: Execute_onprem_ingestion, Execute_API, Execute_SQLtoDatalake and the Pipeline Alert Web activity all succeeded, each starting after the previous one finished">
</p>

Documentation picture was taken before SQLtoDatalake was renamed SQLtoDatalakeIncremental.

ADF has no email activity, so after the last ingestion a Web activity posts the run details to a Logic App, which sends the email:

<p align="center">
  <img src="docs/bronze-alert.png" width="90%" alt="Logic App with an HTTP trigger and Send an email (V2), and the email it sends: pipeline parent_pipeline, status Succeeded, a blurred run ID and no error message">
</p>

The SQL ingestion is incremental. The watermark lives in `bronze/monitor/lastload/lastload.json`: a Lookup reads it, the Copy activity pulls only the bookings past it, and the run then writes the newest value back. `empty.json` is the empty source that write-back copies from, since a Copy activity always needs a source.

<p align="center">
  <img src="docs/bronze-watermark.png" width="60%" alt="Two files in bronze/monitor: lastload.json in the lastload folder, last modified 6/12/2026, and empty.json in the emptyjson folder, last modified 1/12/2026">
</p>
<p align="center"><sub>The watermark file changes with every run (last written 6 December 2026); the empty source file hasn't changed since it was created on 1 December.</sub></p>

### Silver: a typed contract, upserted into Delta

`SilverLayer` runs the `DataTransformation` mapping data flow, one stream per entity.

<p align="center">
  <img src="docs/silver-dataflow.png" width="100%" alt="DataTransformation data flow canvas with five streams: DimAirline, DimFlight, DimPassenger, sqlsource for the bookings fact from Azure SQL, and APIsource for airports from the REST API, each ending in a Delta sink">
</p>

| Rule | Found in Bronze | Enforced in Silver |
|---|---|---|
| Integer keys | `passenger_id`, `flight_id` and `airline_id` arrived as strings, `airport_id` as a 16-bit integer | every key is an integer, so each Gold join compares integer to integer |
| One country casing | airlines used upper case (`USA`, `HONG KONG`); airports and passengers used title case | one casing across all dimensions |
| Trimmed text | no padded values in this load | every string column trimmed, so a padded key can't split a group later |

A sink only inserts by default, so every rerun would duplicate rows. Alter Row marks each row for upsert, and the Delta sink matches it on the entity key, so a rerun updates rows in place.

<p align="center">
  <img src="docs/silver-upsert.png" width="85%" alt="Insert only: run 1 writes 1,000 rows and a rerun 2,000, every booking twice. Alter Row upsert on the key: run 1 and the rerun both hold 1,000 rows, updated in place">
</p>
<p align="center"><sub>The same rerun of the 1,000-row bookings table under both settings.</sub></p>

<p align="center">
  <img src="docs/silver-run.png" width="75%" alt="SilverLayer debug run: the SilverDataFlow activity succeeded">
</p>

### Gold: one conformed stream, four aggregate data marts: a subject-specific table built for one business question and already summarised to one grain (service, airline, airport or passenger).

`GoldLayer` runs the `DataServing` mapping data flow. The bookings fact joins all four dimensions (airports twice, for origin and destination) with left outer joins into one conformed stream, which branches into the four views. Each Gold view is an aggregate data mart: a subject-specific table built for one business question and already summarised to one grain (service, airline, airport or passenger).

<p align="center">
  <img src="docs/gold-dataflow.png" width="100%" alt="DataServing data flow canvas: dimension sources and the fact join into a conformed stream that branches into BusinessViewPassengers, BusinessViewFlights, BusinessViewAirports and BusinessViewAirlines, each ending in a Delta sink; the airport source is aliased with a Select for the destination join">
</p>

The views are recomputed in full from Silver on every run, so each sink overwrites its table. If service E loses its only booking, for example when that booking moves to another airline and creates service F, an upsert would keep E with revenue that no longer exists in Silver, and the totals would stop reconciling. Overwrite drops it.

<p align="center">
  <img src="docs/gold-overwrite.png" width="80%" alt="Upsert on the service key: run 2 keeps stale service E next to new service F, six rows. Insert with overwrite: run 2 holds A, B, C, D and F, five rows rebuilt from Silver">
</p>

## Other decisions and their trade-offs

| Decision | Chosen | Rejected | Why |
|---|---|---|---|
| Joins to dimensions | Left outer | Inner | The passenger and flight dimensions cover 8% and 10% of bookings; inner joins would keep 13 of 1,000 bookings (1.3% of revenue) |
| Bookings without a profile | Keep and label | Drop | 91 of 100 passengers have no profile: they get `has_profile = false` and the name `Passenger <id>` |
| Network totals | One-row aggregate joined back on a synthetic key, with the one-row side broadcast | Custom cross join on `true()` | Microsoft recommends a column from each side of a custom join, because a literal condition runs as a full cartesian product. The broadcast stops the constant key from sending every row to one partition. The Airlines view still joins its 10 rows on `true()`: same result, and aligning it is under next steps |
| Ties in rankings | Ties share a rank: dense for routes and the network, standard for RFM | Row numbers, which break ties arbitrarily | Two services with the same revenue get the same rank. Row numbers appear only where one row must win: the top airline per passenger, tie-broken by revenue, bookings, then name |

## Validation

Every transformation was checked in data flow debug while it was built: Inspect for column count and types, and data preview spot checks of the values.
+At the end of every Gold branch, the Select just before the sink was checked against the Silver fact for row count, total bookings and total revenue:
+
+| Table | Rows | Bookings | Revenue |
+|---|---:|---:|---:|
+| Silver `sqlsource` (fact) | 1,000 | 1,000 | 551,888 |
+| `BusinessViewFlights` | 609 | 1,000 | 551,888 |
+| `BusinessViewAirlines` | 10 | 1,000 | 551,888 |
+| `BusinessViewAirports` (departures) | 10 | 1,000 | 551,888 |
+| `BusinessViewPassengers` | 100 | 1,000 | 551,888 |
+
## Lessons from the build

**Columns that looked right failed the Delta sink.** The sink rejected `airport_id`, `frequency` and `frequency_score` with DF-SINK-005. The names carried trailing spaces that the designer doesn't show; the data flow script does, as `{airport_id }`. Renaming them in the Select's *Name as* field fixed it, and columns are now picked from the expression builder's schema list instead of typed.

**Data previews timed out on chained full-dataset ranks.** Each preview recomputes the whole upstream lineage, and a 16-core debug cluster still took 7 to 8 minutes. Each change is now tested with a full pipeline debug run instead of step previews.

**Bronze | A failure alert:** Upon Failure and Upon Skip paths from the last ingestion step to a second Web activity that calls the same Logic App. A failure upstream skips every later step, so one alert on the last step catches any failed ingestion.
  
## Azure resources and run order

- ADLS Gen2 storage account with the `bronze`, `silver` and `gold` containers
- Azure SQL Database (serverless) holding the bookings table
- Self-hosted integration runtime on the machine that holds the on-prem files
- Logic App `adfprojectlogicapp`: HTTP trigger, then Send an email (V2)
- Data factory runs: `parent_pipeline` (Bronze), then `SilverLayer`, then `GoldLayer`

This repository holds the README and the figures in `docs/`; the source files, the Delta tables and the factory itself stay in Azure.

## Limitations and next steps

- Orchestration and alerting cover Bronze only. Next: one master pipeline that chains Bronze, Silver and Gold, with a failure alert on every layer.
- The Bronze alert sits on the success path only. If an ingestion fails, the later steps and the alert are skipped, so the failure shows only in ADF Monitor.
- Source deletes don't propagate: the watermark load sees new and changed bookings, and Silver upserts never delete.
- The Pareto running total uses a window over the whole network, which runs on one partition which is working for a small dataset but needs rework for at scale data.
- Next builds, in order: an automated GoldValidation data flow that reconciles every Gold view to Silver after each run, Assert-based data quality rules in Silver with a quarantine sink, then a star schema in Gold with the Power BI report.

| Layer | Next step | Why |
|---|---|---|
| Bronze | A failure alert: Upon Failure and Upon Skip paths from the last ingestion step to a second Web activity that calls the same Logic App | A failure upstream skips every later step, so one alert on the last step catches any failed ingestion |
| Orchestration | One master pipeline that chains Bronze, Silver and Gold, with a failure alert on every layer | One trigger and one alert path for the whole run |
| Validation | A `GoldValidation` data flow that reconciles every Gold view to Silver after each run | Makes the manual pre-sink checks automatic |
| Silver | Assert-based data quality rules with a quarantine sink | Bad rows are set aside with a reason instead of flowing into Gold |
| Silver | Dedup on the entity key before the upsert, plus audit columns `load_ts`, `source_file` and `pipeline_run_id` | A Delta merge fails if two source rows match the same key; the audit columns give lineage |
| Silver | Change data capture in the data flow sources | Each run reads only new or changed Bronze files, so the load is incremental end to end |
| Silver | SCD Type 2 on `DimAirline`: surrogate key plus `valid_from`, `valid_to` and `is_current`, shown with a second file that changes one airline's country | Keeps history instead of overwriting it |
| Gold | Switch the Airlines totals join from `true()` to the synthetic key with the one-row side broadcast, as in Flights and Passengers | One pattern for every totals join, as the trade-off table states |
| Gold | A star schema: `fact_bookings` at booking grain with surrogate keys, plus `dim_airline`, `dim_airport` (used twice, for origin and destination), `dim_passenger` and a generated `dim_date`, each with a -1 "Unknown" row so the fact keeps every booking | Power BI can then answer new questions, by date too, without a new data flow |
| Gold | The Power BI report: DAX measures on the star schema, with the four views as executive summaries | The intended consumer in the architecture |

