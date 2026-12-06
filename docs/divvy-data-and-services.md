# Data Sources and Service Configuration

## 1. Data sources

### Historical trips

- Provider page: https://divvybikes.com/system-data
- Download index: https://divvy-tripdata.s3.amazonaws.com/index.html
- Selected archive: `202512-divvy-tripdata.zip`
- License: https://divvybikes.com/data-license-agreement

Download the selected archive from the provider's index and place it at:

```text
artifacts/divvy/history/downloads/202512-divvy-tripdata.zip
```

Run:

```bash
.venv-pipeline/bin/python pipelines/divvy/inspect_history.py
```

Compare the reported SHA-256 with the value in
`divvy-local-runbook.md`.

The recorded CSV contains 140,534 rows and occupies 28,300,500 bytes.
This historical sample fits on a laptop; it is not presented as a
dataset exceeding single-machine capacity.

### Live station feeds

The collector uses this GBFS discovery endpoint:

https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json

It discovers station-information and station-status feeds and saves
the source URL, collection timestamp, and original payload.

The recorded experiment contains 60 station-status snapshots and
125,100 station observations. Repeated observations of the same
station are not unique stations.

The project demonstrates streaming through incremental processing
of arriving snapshots. Live data changes, so a new run will produce
different values.

### Usage and attribution

Data is provided under the Divvy Data License Agreement.
This is an independent educational analysis, not an endorsed
Divvy product.

The submission includes code, aggregate findings, and instructions
for obtaining data. Raw provider data is not published as a
stand-alone dataset.

## 2. MongoDB snapshot verification

Prerequisites:

- A reachable MongoDB Atlas cluster.
- A database user with read/write access to the selected database.
- Network access configured for the machine running the script.

Create a local `.env.pipeline` file with these variable names,
replacing the placeholders privately:

```dotenv
MONGODB_HOST=<cluster-hostname>
MONGODB_USERNAME=<database-user>
MONGODB_PASSWORD=<database-password>
MONGODB_DATABASE=divvy
```

`MONGODB_HOST` is the hostname only, without a URI scheme or path.

Check connectivity:

```bash
.venv-pipeline/bin/python pipelines/divvy/mongo_connection.py
```

Generate a SQL/Python comparison report:

```bash
.venv-pipeline/bin/python pipelines/divvy/analyze_snapshot.py
```

Use the exact report path printed by that command:

```bash
.venv-pipeline/bin/python pipelines/divvy/verify_mongo.py \
  --report artifacts/divvy/evidence/sql_check_<snapshot-stem>.json
```

Replace `<snapshot-stem>` with the actual filename component.
Do not run the placeholder literally.

The MongoDB verification uses the selected report and corresponding
raw snapshot so that SQL and MQL compare the same observations.

## 3. Application environment

Install application dependencies in a fresh checkout:

```bash
mise run inst
```

The application uses `.venv`, separately from `.venv-pipeline`.

Configure the following variables in the local `.env` file:

```dotenv
DB_HOST=<postgres-hostname>
DB_PORT=5432
DB_USER=<postgres-user>
DB_PASS=<postgres-password>
DB_NAME=<database-name>
SCHEMA_NAME=divvy

PGSSLMODE=require

LLM_PROVIDER=openai
LLM_MODEL_ID=gpt-4.1-mini
OPENAI_API_KEY=<private-api-key>
```

The model ID above records the configuration used during this
project. Access requires valid credentials and model availability
for the reproducing account.

Do not commit `.env`, `.env.pipeline`, passwords, API keys, or
connection strings.

## 4. Publish historical summaries

Complete the historical build and station aggregation described
in `divvy-local-runbook.md` first.

Check the PostgreSQL connection:

```bash
mise run cli-test-db-conn
```

Publish using the application environment:

```bash
.venv/bin/python pipelines/divvy/publish_history.py
```

The publisher reads Parquet through `.venv-pipeline` and writes:

- `divvy.daily_trips`
- `divvy.station_activity`

It verifies inserted rows against the source before committing.

The script refuses to replace existing target tables.
For reproduction, use a separate database where those tables do
not already exist. Do not delete a working database just to rerun
the publisher.

The recorded publication contains 31 daily rows and 1,231
station-activity rows.

## 5. Start the application

```bash
mise run dev
```

Open:

```text
http://localhost:3000
```

Example demo questions:

1. How many positive-duration trips started in December 2025?
2. Which five stations had the most departures?
3. What is the average trip duration, and how does it change when
   restricting trips to at most 24 hours?
4. Can you tell me which stations have bikes available right now?

For question 4, the assistant should explain that its historical
tables cannot answer current availability.

Compare numerical answers with the saved verification reports.
Inspect the generated SQL rather than treating model prose alone
as evidence.

## 6. Limits of the current application

The web assistant serves historical PostgreSQL summaries.
The streaming and MongoDB analyses are separate pipeline outputs.

The project does not currently provide a live inventory dashboard,
a deployed forecasting model, or evidence of distributed speedup.

Fresh-checkout reproduction remains to be tested.