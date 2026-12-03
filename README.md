<div align="center">

# Azure Data Factory End-to-End Medallion Pipeline

One parent pipeline, three medallion layers, four Gold business views.

</div>

Flight bookings arrive from on-prem files, an Azure SQL database and a REST API. Azure Data Factory lands them raw in ADLS Gen2, upserts cleaned copies into Delta tables in Silver, and builds four aggregated business views in Gold for Power BI. A single parent pipeline runs the whole flow and emails the outcome through a Logic App.


![Architecture: on-prem files, Azure SQL and a REST API land in Bronze; a mapping data flow upserts Delta tables into Silver; Gold builds four business views for Power BI; parent_pipeline orchestrates the run and triggers a Logic App email](docs/images/architecture.png)

## At a glance

- **Hybrid ingestion:** on-prem files through a self-hosted integration runtime, Azure SQL and a REST API, all landed in one `bronze` container
- **Five entities, three layers:** one fact table (1,000 bookings, January to July 2025) and four dimensions move from Bronze to Silver on ADLS Gen2, then feed four Gold views
- **Silver:** one mapping data flow with five streams; Alter Row upserts into Delta, so a rerun updates rows instead of duplicating them
- **Gold:** four business views (airlines, airports, flights, passengers) built with joins, aggregates and window ranks
- **Orchestration and alerting:** `parent_pipeline` runs every layer in order; a Logic App emails the pipeline name, status, run ID and error message on success and on failure
- **Data quality audit:** two of the four dimensions cover only 8% and 10% of bookings, and ADF's default inner joins would have kept 13 of 1,000 bookings (1.3% of revenue)
- **Runtime profile:** Bronze ingestion finishes in under 3 minutes; about 5 minutes of the 5m 38s Gold run pass before the first write

<!-- TODO(verify): "runs every layer" and "on failure" are true once SilverLayer and GoldLayer are chained into parent_pipeline and the failure alert exists. -->

## Architecture

The diagram above shows two paths.

**Data path.** Three ingestion pipelines copy raw data into the `bronze` container. The `DataTransformation` mapping data flow cleans five entities and upserts them into Delta tables in `silver`. The `DataServing` mapping data flow joins the bookings fact to every dimension, derives, aggregates and ranks, then writes four business views to `gold`.

**Control path.** `parent_pipeline` runs ingestion, Silver and Gold in order. When the run ends, a Web activity calls a Logic App, which emails the pipeline name, status, run ID and error message.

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
| `parent_pipeline` | Pipeline | Runs ingestion, Silver and Gold in order, then sends the alert |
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

Each view answers one business question at its own grain and is written to its own folder in the `gold` container. All four are built from the bookings fact, so they can be checked against the same Silver figures (see [Validation](#validation)).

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

| Step | Pipeline | Lands in | Last run |
|---|---|---|---:|
| 1 | `onprem_ingestion` | `bronze/onprem` | 1m 22s |
| 2 | `API_ingestion` | `bronze/github` | 26s |
| 3 | `SQLtoDatalake` | `bronze/sql` | 55s |

<details>
<summary>Screenshots: Bronze run and storage</summary>

![parent_pipeline run: three Execute Pipeline activities and the alert, all succeeded](docs/images/bronze-parent-pipeline-run.png)

![Storage account adfprojectrkstorage with bronze, silver and gold containers](docs/images/storage-containers.png)

![Bronze container folders: github, monitor, onprem, sql](docs/images/storage-bronze.png)

</details>

### Silver: cleaning and Delta upserts

`SilverLayer` runs the `DataTransformation` mapping data flow: five streams, one per entity. Each stream reads its Bronze folder, cleans it with Select, Derived Column and, where needed, Filter transforms, then passes through Alter Row so the Delta sink can upsert on the entity key. The output is five Delta tables, from 9 rows (passengers) to 1,000 rows (bookings).

<details>
<summary>Screenshots: Silver data flow, run and storage</summary>

![DataTransformation mapping data flow with five streams ending in Alter Row and Delta sinks](docs/images/silver-data-flow.png)

![SilverLayer pipeline run succeeded](docs/images/silver-pipeline-run.png)

![Silver container folders: APIsource, DimAirline, DimFlight, DimPassenger, sqlsource](docs/images/storage-silver.png)

</details>

### Gold: business views

`GoldLayer` runs the `DataServing` mapping data flow:

1. Join the bookings fact to flights, passengers, the origin airport, the destination airport and airlines, all as Left outer joins.
2. Rename the origin airport columns with an `origin_` prefix, and prefix the destination copy with the rule-based mapping `concat('destination_', $$)` before its join.
3. Drop the duplicate key columns the joins bring in, keeping the fact's columns.
4. Derive business columns such as `route`: `concat(origin_city, ' to ', destination_city)`.
5. Branch the joined stream into one Aggregate each for the airlines, airports and passengers views.
6. Build the flights view in its own stream: the fact joined to flights, aggregated per `flight_id`, ranked with `denseRank()` in a Window and filtered to the top 5.
7. Write each view to its own folder in `gold`.

<details>
<summary>Screenshots: Gold run and storage</summary>

![GoldLayer pipeline run succeeded in 5m 38s](docs/images/gold-pipeline-run.png)

![Gold container folders: BusinessViewAirlines, BusinessViewAirports, BusinessViewFlights, BusinessViewPassengers](docs/images/storage-gold.png)

<!-- TODO(add): screenshot of the full DataServing data flow canvas, then uncomment:
![DataServing mapping data flow](docs/images/gold-data-flow.png)
-->

</details>

### Orchestration and alerting

Order inside `parent_pipeline`:

```text
onprem_ingestion → API_ingestion → SQLtoDatalake → SilverLayer → GoldLayer
                                                                    ├─ Upon success → Success alert
                                                                    └─ Upon failure or Upon skip → Failure alert
```

Both alerts call `adfprojectlogicapp` through a Web activity. The HTTP trigger receives the payload and Send an email (V2) formats it.

The failure alert hangs off the last step because ADF combines conditions from the same activity with OR, and dependencies on different activities with AND. If any step fails, every later step is skipped, so the last step ends as either Failed or Skipped, and one alert catches both. Since the last step has both a success path and a failure path, the run still reports Failed in ADF Monitor when a step fails.

The failure email reports the first error in the chain:

```text
@coalesce(
    activity('Execute_onprem_ingestion')?.error?.message,
    activity('Execute_API')?.error?.message,
    activity('Execute_SQLtoDatalake')?.error?.message,
    activity('Execute_SilverLayer')?.error?.message,
    activity('Execute_GoldLayer')?.error?.message,
    'Unknown failure, check ADF Monitor'
)
```

<!-- TODO(verify): activity names above must match the Execute Pipeline activities in parent_pipeline. -->

<details>
<summary>Screenshots: Logic App and alert email</summary>

![Logic App: When an HTTP request is received, then Send an email (V2)](docs/images/logic-app-designer.png)

![Logic App run history: run succeeded in 1.02 seconds](docs/images/logic-app-run-history.png)

![Alert email with pipeline name, status, run ID and error message](docs/images/alert-email.png)

</details>
