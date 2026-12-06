<div align="center">
 
# Azure Data Factory End-to-End Medallion Aviation Pipeline
 
**Three sources, three medallion layers, four business views that reconcile to the last booking.**
 
Azure Data Factory · ADLS Gen2 · Delta Lake · Azure SQL · Logic Apps · Python
 
</div>
 
Airline bookings arrive from three places: files on a private network, an Azure SQL database and a REST API. Azure Data Factory lands them raw in ADLS Gen2, Silver enforces a typed contract in Delta tables, and Gold publishes four business views: who leads each route, which airlines and airports carry the network, and which passengers are worth the most. Every view reconciles to the 1,000 bookings and 551,888 in revenue held in Silver.
 
<p align="center">
  <img src="docs/architecture.png" width="100%" alt="Architecture: on-prem files through a self-hosted integration runtime, Azure SQL and a REST API land in Bronze on ADLS Gen2; a mapping data flow upserts them into Silver as Delta; joins, aggregates and window ranks build four Gold business views for Power BI; parent_pipeline orchestrates the Bronze ingestion and calls a Logic App email alert on success">
</p>
<p align="center"><sub>parent_pipeline orchestrates the Bronze ingestion only; SilverLayer and GoldLayer run as their own pipelines. Power BI is the intended consumer, and the report is the next build.</sub></p>
 
## At a glance
 
- **Hybrid ingestion:** on-prem files through a self-hosted integration runtime, bookings copied incrementally from Azure SQL, airports from a REST API
- **Silver contract:** one fact and four dimensions with integer keys, trimmed text and one country casing, upserted into Delta so a rerun updates rows instead of duplicating them
- **Gold:** four views at four grains (609 services, 10 airlines, 10 airports, 100 passengers), rebuilt from Silver on every run
- **Proof, not screenshots:** 14 cross-view checks pass, and an independent pandas rebuild matches all 67 Gold columns
- **Alerting:** after the last Bronze ingestion, a Logic App emails the run status
 
## What the Gold views answer
 
| Business question | View | One row per | Rows | Built with |
|---|---|---|---:|---|
| Which airline leads each route, and how concentrated is the route? | `BusinessViewFlights` | service (route and airline) | 609 | route rank and share, route HHI, network Pareto (ABC), top-5 flag |
| Which airlines win share, and at what price? | `BusinessViewAirlines` | airline | 10 | revenue rank, market share, fare index, routes served and led |
| Which airports are hubs, and does one airline dominate them? | `BusinessViewAirports` | airport | 10 | traffic rank, net flow, airline concentration (HHI) |
| Which passengers are worth the most, and who owns their wallet? | `BusinessViewPassengers` | passenger | 100 | RFM scores and value tier, top airline, share of wallet |
 
**What the data says**
 
- Revenue is spread thin: it takes 353 of 609 services (58%) to reach 80% of revenue, and no airline holds more than 12.2% of the market.
- Revenue and route leadership diverge: Delta Airlines leads 14 of 90 routes, more than any other airline, while Air France earns the most revenue and leads 9.
- Route concentration varies more than threefold: HHI runs from 1,132 on Sydney to London (10 carriers) to 3,934 on Tokyo to Paris (3 carriers).
- No airline dominates an airport: the highest airline share at any airport is 18.2%, Emirates at New York.
- Platinum passengers are 21% of passengers and bring 32.0% of revenue, and loyalty is weak: a passenger's top airline takes a median 31% of their spend.
 
> [!NOTE]
> The bookings are sample data with evenly spread demand, so low concentration is the expected result. On production data the same views would show where concentration sits.
 
<details>
<summary>Sample output: the five highest-revenue services</summary>
 
| Service | Route | Airline | Bookings | Revenue | Route share | Route HHI |
|---|---|---|---:|---:|---:|---:|
| 9-5-8 | Frankfurt to Toronto | British Airways | 5 | 3,081 | 46.8% | 2,875 |
| 1-8-7 | New York to Dubai | Emirates | 6 | 2,949 | 53.0% | 3,556 |
| 10-6-1 | Sydney to Paris | United Airlines | 4 | 2,904 | 41.0% | 2,857 |
| 3-1-3 | Mumbai to New York | Delta Airlines | 5 | 2,892 | 31.4% | 1,972 |
| 7-2-6 | Tokyo to London | Air France | 5 | 2,872 | 39.3% | 2,730 |
 
A `service_id` combines the origin airport, destination airport and airline IDs.
 
</details>
 
## Architecture
 
| Entity | Source | Bronze | Silver (Delta) | Rows | Role in Gold |
|---|---|---|---|---:|---|
| Bookings | Azure SQL, incremental | `sql/` | `sqlsource/` | 1,000 | fact, one row per booking, January to July 2025 |
| Airports | REST API, JSON | `github/` | `APIsource/` | 10 | role-playing dimension: origin and destination |
| Airlines | on-prem files | `onprem/` | `DimAirline/` | 10 | dimension |
| Flights | on-prem files | `onprem/` | `DimFlight/` | 10 | dimension |
| Passengers | on-prem files | `onprem/` | `DimPassenger/` | 9 | dimension |
 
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
| `GoldLayer` | Pipeline | Runs the `DataServing` data flow |
| `DataTransformation` | Mapping data flow | Bronze to Silver: one stream per entity |
| `DataServing` | Mapping data flow | Silver to Gold: one conformed stream, four views |
| `adfprojectlogicapp` | Logic App | HTTP trigger, then Send an email (V2) |
 
</details>
 
## How each layer works
 
### Bronze: three sources, one landing zone
 
Azure can't reach into a private network, so a self-hosted integration runtime runs inside it, reads the files and calls out to Azure over port 443. Opening inbound access to the network was the alternative, and the reason not to.
 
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
 
ADF has no email activity, so after the last ingestion a Web activity posts the run details to a Logic App, which sends the email:
 
<p align="center">
  <img src="docs/bronze-alert.png" width="90%" alt="Logic App with an HTTP trigger and Send an email (V2), and the email it sends: pipeline parent_pipeline, status Succeeded, a blurred run ID and no error message">
</p>
 
The SQL ingestion is incremental: a Lookup reads the last load watermark, and the Copy activity pulls only bookings past it. <!-- VERIFY: watermark column and where the watermark is stored (bronze/monitor?) -->
 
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
| No duplicate columns | `DimPassenger` carried `first_name2` and `last_name2` | both dropped |
 
A sink only inserts by default, so every rerun would duplicate rows. Alter Row marks each row for upsert, and the Delta sink matches it on the entity key, so a rerun updates rows in place.
 
<p align="center">
  <img src="docs/silver-upsert.png" width="85%" alt="Insert only: run 1 writes 1,000 rows and a rerun 2,000, every booking twice. Alter Row upsert on the key: run 1 and the rerun both hold 1,000 rows, updated in place">
</p>
<p align="center"><sub>The same rerun of the 1,000-row bookings table under both settings.</sub></p>
 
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
 
## Other decisions and their trade-offs
 
| Decision | Chosen | Rejected | Why |
|---|---|---|---|
| Joins to dimensions | Left outer | Inner | The passenger and flight dimensions cover 8% and 10% of bookings; inner joins would keep 13 of 1,000 bookings (1.3% of revenue) |
| Bookings without a profile | Keep and label | Drop | 91 of 100 passengers have no profile: they get `has_profile = false` and the name `Passenger <id>` |
| Network totals | One-row aggregate with a synthetic key, broadcast into a custom join | Cross join on a constant `true()` | A custom join needs a column from each side; broadcasting the one-row side avoids a shuffle |
| Ties in rankings | Ties share a rank: dense for routes and the network, standard for RFM | Row numbers, which break ties arbitrarily | Two services with the same revenue get the same rank. Row numbers appear only where one row must win: the top airline per passenger, tie-broken by revenue, bookings, then name |
| Proving correctness | Checks on the written Delta tables | Debug previews | Previews read a capped sample and timed out on the ranking steps; the checks read every row |
 
## Validation
 
A green run proves the pipeline finished, not that the numbers are right.
 
<p align="center">
  <img src="docs/validation.png" width="100%" alt="Reconciliation: Silver sqlsource holds 1,000 bookings and 551,888 revenue; BusinessViewFlights (609 rows), BusinessViewAirlines (10), BusinessViewAirports (10, departures) and BusinessViewPassengers (100) each total 1,000 bookings and 551,888. 14 of 14 cross-view checks pass; 67 of 67 Gold columns match an independent pandas rebuild; 0 of 85 tie groups straddle an ABC boundary">
</p>
 
- `tests/check_cross_view.py` runs the 14 cross-view checks on the downloaded Gold tables.
- `tests/validate_flights.py` and `tests/validate_passengers.py` assert row counts, unique keys, totals, rank ranges and score bounds.
- `tests/delta_table.py` reads only the files the Delta log marks as active. Reading every parquet file in a table folder counts 1,218 Flights rows after a second run instead of 609, because Delta keeps superseded files until `VACUUM`.
- During development I rebuilt all four views in pandas from Silver and compared every column. Five values differed at the last decimal until the rebuild used Spark's half-up rounding: 712 / 6,400 = 0.11125 rounds to 0.1113 in Spark and to 0.1112 in pandas.
 
<details>
<summary>Output of <code>python tests/check_cross_view.py</code></summary>
 
```text
PASS keys unique in every view
PASS revenue 551,888 in every view
PASS 1,000 bookings in every view
PASS airline revenue matches Flights
PASS routes_served matches Flights services
PASS routes_led matches route leaders (90 routes)
PASS airport departures and arrivals match Flights
PASS total_movements and net_flow are consistent
PASS market_share sums to 1
PASS route_revenue sums revenue per route
PASS carriers_on_route counts services per route
PASS top airline revenue within spend
PASS airlines_used between 1 and 10
PASS 9 profiles, 91 fallback names
14 of 14 checks pass
```
 
</details>
 
## Lessons from the build
 
**Columns that looked right failed the Delta sink.** The sink rejected `airport_id`, `frequency` and `frequency_score` with DF-SINK-005. The names carried trailing spaces that the designer doesn't show; the data flow script does, as `{airport_id }`. Renaming them in the Select's *Name as* field fixed it, and columns are now picked from the expression builder's schema list instead of typed.
 
**Data previews timed out on chained full-dataset ranks.** Each preview recomputes the whole upstream lineage, and a 16-core debug cluster still took 7 to 8 minutes. Validation moved from previews to pipeline runs plus the checks in `tests/`.
 
**The first SQL read after an idle period timed out.** The serverless Azure SQL database auto-pauses, and the first connection fails while it resumes. A retry policy on the SQL activities, 2 retries 60 seconds apart, absorbs the wake-up. <!-- VERIFY: keep this line only once the retries are set -->
 
## Repository layout
 
```text
.
├── README.md
├── .gitignore
├── adf/ (factory resources from ADF Git integration)
│   ├── pipeline/
│   ├── dataflow/
│   ├── dataset/
│   ├── linkedService/
│   ├── integrationRuntime/
│   └── factory/
├── docs/ (README figures)
└── tests/ (checks on the downloaded Gold tables)
    ├── delta_table.py
    ├── check_cross_view.py
    ├── validate_flights.py
    ├── validate_passengers.py
    └── data/ (git-ignored: downloaded Delta tables)
```
 
<!-- VERIFY: adf/ exists only after Manage > Git configuration points the factory at this repo with root folder /adf -->
 
## Run it yourself
 
1. Create a storage account with hierarchical namespace and the containers `bronze`, `silver` and `gold`, an Azure SQL database with the bookings table, a Logic App with an HTTP trigger and Send an email (V2), and a self-hosted integration runtime on a machine that can read the on-prem files.
2. Create a data factory, connect it to this repository under Manage, Git configuration with `/adf` as the root folder, and point the linked services at your resources.
3. Run `parent_pipeline`, then `SilverLayer`, then `GoldLayer`.
4. Download the four Gold table folders, `_delta_log` included, into `tests/data/` and run the checks:
 
```bash
pip install pandas pyarrow
python tests/check_cross_view.py
python tests/validate_flights.py
python tests/validate_passengers.py
```
 
Turn data flow debug off when you finish: a debug cluster bills while it's on.
 
## Security
 
- No secrets are committed: credentials sit in Key Vault, and the Logic App callback URL, which carries a signature key, is read from Key Vault at run time. <!-- VERIFY: move both to Key Vault before connecting Git -->
- Screenshots blur run IDs, the storage account and server names.
- Data files stay out of Git: `.gitignore` covers `*.parquet`, `*.csv` and `data/`.
 
## Limitations and next steps
 
- Orchestration and alerting cover Bronze only. Next: one master pipeline that chains Bronze, Silver and Gold, with a failure alert on every layer.
- The alert fires on success only, so a failed ingestion stays silent until someone checks ADF Monitor.
- Source deletes don't propagate: the watermark load sees new and changed bookings, and Silver upserts never delete.
- The Pareto running total uses a window over the whole network, which runs on one partition: fine at 609 rows, the first step to rework at scale.
- Next builds, in order: Assert-based data quality rules in Silver with a quarantine sink, a star schema in Gold with the Power BI report, and these checks running in GitHub Actions on every push.
 
## Author
 
**Roxani Kyritsi** · Analytics & BI · [LinkedIn](https://www.linkedin.com/in/VERIFY) · [GitHub](https://github.com/roxannekyr)
 
<!-- If the dataset or the base design came from a course or tutorial, credit it here in one line. -->
 
