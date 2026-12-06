<div align="center">

# Azure Data Factory End-to-End Aviation Medallion Pipeline

Three sources, three medallion layers, four Gold business views.

</div>

Flight bookings arrive from on-prem files, an Azure SQL database and a REST API. Azure Data Factory lands them raw in ADLS Gen2, upserts cleaned copies into Delta tables in Silver, and builds four aggregated business views in Gold for Power BI. A parent pipeline runs the three source ingestions and, after the last one, emails the outcome through a Logic App; Silver and Gold run as their own pipelines.


![Architecture: on-prem files, Azure SQL and a REST API land in Bronze; a mapping data flow upserts Delta tables into Silver; Gold builds four business views for Power BI; parent_pipeline orchestrates ingestion into Bronze and triggers a Logic App email after the last source](docs/architecture.png)

## At a glance

- **Hybrid ingestion:** on-prem files through a self-hosted integration runtime, Azure SQL and a REST API, all landed in one `bronze` container
- **Five entities, three layers:** one fact table (1,000 bookings, January to July 2025) and four dimensions move from Bronze to Silver on ADLS Gen2, then feed four Gold views
- **Silver:** one mapping data flow with five streams; Alter Row upserts into Delta, so a rerun updates rows instead of duplicating them
- **Gold:** four business views (airlines, airports, flights, passengers) built with joins, aggregates and window ranks
- **Orchestration and alerting:** `parent_pipeline` runs the three ingestion pipelines in sequence; after the last one, a Web activity calls a Logic App that emails the pipeline name, status, run ID and error message; `SilverLayer` and `GoldLayer` run as separate pipelines
- **Data quality audit:** two of the four dimensions cover only 8% and 10% of bookings, and ADF's default inner joins would have kept 13 of 1,000 bookings (1.3% of revenue)
- **Runtime profile:** Bronze ingestion finishes in under 3 minutes; about 5 minutes of the 5m 38s Gold run pass before the first write

## Architecture

The diagram above shows two paths.

**Data path.** Three ingestion pipelines copy raw data into the `bronze` container. The `DataTransformation` mapping data flow cleans five entities and upserts them into Delta tables in `silver`. The `DataServing` mapping data flow joins the bookings fact to every dimension, derives, aggregates and ranks, then writes four business views to `gold`.

**Control path.** `parent_pipeline` covers ingestion only. It runs the three ingestion pipelines in order, and after the last one a Web activity calls a Logic App, which emails the pipeline name, status, run ID and error message. `SilverLayer` and `GoldLayer` run as separate pipelines after ingestion.

### Data lineage

| Entity | Source | Bronze folder | Silver folder | Silver rows | Role in Gold |
|---|---|---|---|---:|---|
| Bookings | Azure SQL | `sql/` | `sqlsource/` | 1,000 | Fact table, one row per booking |
| Airports | REST API | `github/` | `APIsource/` | 10 | Role-playing dimension: origin and destination |
| Airlines | On-prem files | `onprem/` | `DimAirline/` | 10 | Dimension |
| Flights | On-prem files | `onprem/` | `DimFlight/` | 10 | Dimension |
| Passengers | On-prem files | `onprem/` | `DimPassenger/` | 9 | Dimension |

<!-- TODO(verify): confirm the source of each entity. If bronze/monitor holds a watermark for incremental SQL loads, add a line about it here: it is worth showing. -->

### Factory inventory

| Item | Type | What it does |
|---|---|---|
| `parent_pipeline` | Pipeline | Runs the three ingestion pipelines in order, then calls the Logic App alert |
| `onprem_ingestion` | Pipeline | Copies the on-prem files through the self-hosted integration runtime |
| `API_ingestion` | Pipeline | Pulls airport data from the REST API |
| `SQLtoDatalake` | Pipeline | Copies the bookings table from Azure SQL |
| `helper_pipeline_for_dynamic_mapping` | Pipeline | Helper for parameterised column mapping during ingestion |
| `SilverLayer` | Pipeline | Runs the `DataTransformation` data flow |
| `GoldLayer` | Pipeline | Runs the `DataServing` data flow |
| `DataTransformation` | Mapping data flow | Bronze to Silver: cleans five entities and upserts them into Delta |
| `DataServing` | Mapping data flow | Silver to Gold: joins, derives, aggregates and ranks into four views |
| `adfprojectlogicapp` | Logic App | HTTP trigger, then Send an email (V2) |

<!-- TODO(verify): confirm what helper_pipeline_for_dynamic_mapping does and which pipeline calls it. -->

## Gold business views

Each view answers one business question at its own grain and is written to its own folder in the `gold` container.

| View | Business question | Grain | Main transforms |
|---|---|---|---|
| `BusinessViewAirlines` | Which airlines bring in the most bookings and revenue? | One row per airline | Aggregate, Window rank |
| `BusinessViewAirports` | Which airports carry the most traffic? | One row per airport | Aggregate |
| `BusinessViewFlights` | Which five flights perform best? | Top 5 flights | Aggregate, Window dense rank, Filter |
| `BusinessViewPassengers` | Which passengers are worth the most? | One row per passenger | Aggregate |

<!-- TODO(verify): confirm the grain of each view and add a "Key measures" column from each sink's output columns (for example bookings, revenue, average fare). -->

## Layer walkthrough

### Bronze: raw ingestion

`parent_pipeline` calls one Execute Pipeline activity per source, with *Wait on completion* on, so each step starts only after the previous one finishes.

| Step | Runs | Output | Last run |
|---|---|---|---:|
| 1 | `onprem_ingestion` | `bronze/onprem` | 1m 22s |
| 2 | `API_ingestion` | `bronze/github` | 26s |
| 3 | `SQLtoDatalake` | `bronze/sql` | 55s |
| 4 | `Pipeline Alert` (Web activity) | Logic App email | 15s |

<p align="center">
  <img src="docs/bronze-parent-pipeline-run.png" width="70%" alt="parent_pipeline run: three Execute Pipeline activities and the alert, all succeeded">
</p>
<p align="center">
  <img src="docs/storage-containers.png" width="45%" alt="Storage account with bronze, silver and gold containers">
  <img src="docs/storage-bronze.png" width="52%" alt="Bronze container folders: github, monitor, onprem, sql">
</p>
<p align="center"><sub>parent_pipeline debug run · storage account containers · bronze folders</sub></p>

### Silver: cleaning and Delta upserts

`SilverLayer` runs the `DataTransformation` mapping data flow: five streams, one per entity. Each stream reads its Bronze folder, cleans it with Select, Derived Column and, where needed, Filter transforms, then passes through Alter Row so the Delta sink can upsert on the entity key. The output is five Delta tables, from 9 rows (passengers) to 1,000 rows (bookings).

<p align="center">
  <img src="docs/silver-pipeline-run.png" width="55%" alt="SilverLayer pipeline run succeeded">
  <img src="docs/storage-silver.png" width="42%" alt="Silver container folders: APIsource, DimAirline, DimFlight, DimPassenger, sqlsource">
</p>
<p align="center"><sub>SilverLayer debug run · silver folders</sub></p>

### Gold: business views

`GoldLayer` runs the `DataServing` mapping data flow:

1. Join the bookings fact to flights, passengers, the origin airport, the destination airport and airlines, all as Left outer joins.
2. Rename the origin airport columns with an `origin_` prefix, and prefix the destination copy with the rule-based mapping `concat('destination_', $$)` before its join.
3. Drop the duplicate key columns the joins bring in, keeping the fact's columns.
4. Derive business columns such as `route`: `concat(origin_city, ' to ', destination_city)`.
5. Branch the joined stream into one Aggregate each for the airlines, airports and passengers views.
6. Build the flights view in its own stream: the fact joined to flights, aggregated per `flight_id`, ranked with `denseRank()` in a Window and filtered to the top 5.
7. Write each view to its own folder in `gold`.

<p align="center">
  <img src="docs/gold-pipeline-run.png" width="48%" alt="GoldLayer pipeline run succeeded in 5m 38s">
  <img src="docs/storage-gold.png" width="49%" alt="Gold container folders: BusinessViewAirlines, BusinessViewAirports, BusinessViewFlights, BusinessViewPassengers">
</p>
<p align="center"><sub>GoldLayer debug run · gold folders, one per business view</sub></p>

<!-- TODO(add): screenshot of the full DataServing data flow canvas, then uncomment:
<p align="center"><img src="docs/gold-data-flow.png" width="85%" alt="DataServing mapping data flow"></p>
-->

### Orchestration and alerting

`parent_pipeline` covers ingestion only:

```text
onprem_ingestion → API_ingestion → SQLtoDatalake → Pipeline Alert (Web activity) → Logic App email
```

Each step depends on the previous one succeeding, so the alert runs only when all three sources have landed in Bronze. `SilverLayer` and `GoldLayer` are separate pipelines, run after ingestion.

`Pipeline Alert` posts the pipeline name, status, run ID and error message to `adfprojectlogicapp`. The HTTP trigger receives the payload and Send an email (V2) formats it.

**Next step: a failure alert.** Today the email only arrives on success. A second Web activity on `SQLtoDatalake`, wired to Upon failure and Upon skip, would cover a failure in any of the three ingestions. ADF combines conditions from the same activity with OR, and dependencies on different activities with AND. If any ingestion fails, the later steps are skipped, so `SQLtoDatalake` ends as either Failed or Skipped and one alert catches both. Keeping the success path and the failure path on the same step means the run reports Failed in ADF Monitor whenever an ingestion fails, even though the alert itself succeeds. The failure email would report the first error in the chain:

```text
@coalesce(
    activity('Execute_onprem_ingestion')?.error?.message,
    activity('Execute_API')?.error?.message,
    activity('Execute_SQLtoDatalake')?.error?.message,
    'Unknown failure, check ADF Monitor'
)
```

<!-- TODO(verify): activity names above must match the Execute Pipeline activities in parent_pipeline. Once the failure alert exists, rewrite the paragraph above as built. -->

<p align="center">
  <img src="docs/logic-app-designer.png" width="53%" alt="Logic App: When an HTTP request is received, then Send an email (V2)">
  <img src="docs/alert-email.png" width="44%" alt="Alert email with pipeline name, status, run ID and error message">
</p>
<p align="center">
  <img src="docs/logic-app-run-history.png" width="85%" alt="Logic App run history: run succeeded in 1.02 seconds">
</p>
<p align="center"><sub>Logic App workflow · alert email · Logic App run history</sub></p>
