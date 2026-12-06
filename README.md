# healthcare-event-stream

Streams synthetic patient-visit events ([Synthea](https://github.com/synthetichealth/synthea)) through **Kafka** into **Snowflake** and models them with **dbt**. The pipeline removes duplicate events, applies a written-down rule for late events, and masks patient fields (PHI) so analysts can't see them. Kafka and Kafka Connect run locally with **Docker Compose**.

## The problem

Real event streams are messy. Kafka delivers messages *at least once*, so the same event can arrive twice. Events can also arrive hours late, for example from a clinic system that was offline. If a pipeline counts every message, daily visit reports are wrong. Healthcare data adds one more rule: analysts need the numbers, but they must not see names, SSNs or birth dates.

This project breaks the stream on purpose, with known duplicates and known late events, and then shows that the pipeline finds **exactly** those problems.

## Results

One run: 1,000 Synthea patients, replaying the visits from the last 365 days (Dec 2025 – Dec 2026).

| What | Producer put in | Pipeline found |
|---|---:|---:|
| Kafka messages | 4,912 sent, 0 failed | 4,912 loaded into Snowflake |
| Unique visit events | 4,765 | 4,765 after dedup |
| Duplicate messages | 147 | **147 removed** |
| Late events, up to 24 h | 43 | **43 counted** (late but accepted) |
| Late events, over 24 h | 38 | **38 left out** of reports, kept in an audit table |
| Latest arrival | up to 48 h late | **47.4 h** late (the latest event in this run) |
| Visits in reports | – | 4,727 (4,765 − 38) |
| PHI columns masked | – | **6** (name ×2, SSN, birth date, address, ZIP) |

- The producer sent all 4,912 messages in **2.2 s**.
- `dbt build` runs **11 models and 42 tests in 11.4 s** on an X-Small warehouse. All tests pass.
- The producer writes what it injected to `data/producer_summary.json`. The dbt model `rpt_stream_quality` shows what the pipeline found. The two must match.

## Architecture

```mermaid
flowchart LR
    S[Synthea CSVs<br/>1,000 patients] --> P[Python producer<br/>adds duplicates<br/>and late events]
    P -->|key = patient_id| K[(Kafka topic<br/>patient-visits<br/>3 partitions)]
    K --> C[Kafka Connect<br/>Snowflake connector v4<br/>Snowpipe Streaming]
    C --> R[(Snowflake RAW<br/>PATIENT_VISITS)]
    S -->|batch load| RR[(Snowflake RAW<br/>patients, providers,<br/>organizations)]
    R --> D[dbt]
    RR --> D
    D --> M[(ANALYTICS<br/>facts + dimensions)]
    M --> A[Analyst role<br/>PHI masked]

    subgraph Docker Compose on your laptop
        K
        C
    end
```

**dbt layers**

```
stg_patient_visits ─► int_patient_visits ─► fct_visits ─► fct_daily_visits
  (1 row per message)   (dedup + lateness)    (counted visits)  (day × org × visit type)
                               ├─► rpt_too_late_events   (audit list)
                               └─► rpt_stream_quality    (the numbers above)
stg_patients ─► dim_patient   (PHI masked)
stg_providers + stg_organizations ─► dim_provider
```

## How it handles each problem

**Duplicates.** Each event has an `event_id`. `int_patient_visits` keeps the first copy that arrived (`qualify row_number() over (partition by event_id order by arrived_at, kafka_partition, kafka_offset) = 1`). A `unique` test on `event_id` proves it worked. The first copy is right here because duplicates are retries with the same data. If later messages were *corrections*, the rule would be "highest source version wins".

**Late events.** The producer sets the Kafka message timestamp to a simulated *arrival time*. The connector stores it in `RECORD_METADATA:CreateTime`. Lateness is `arrived_at − event_time`:
- `on_time`: within 15 minutes
- `late_accepted`: within the **24-hour late window**, still counted in daily reports
- `too_late`: after the window. Left out of the facts, but kept in `rpt_too_late_events` instead of being dropped without a trace.

Both limits are dbt vars in `dbt/dbt_project.yml`, so the business rule is written down in one place.

**Patient privacy.** Snowflake masking policies on `dim_patient`:

| Column | `ANALYST` sees | `PHI_VIEWER` sees |
|---|---|---|
| first_name, last_name, address | `*****` | real value |
| ssn | `***-**-5544` | real value |
| birth_date | year only (`1925-01-01`) | real value |
| zip | first 3 digits (`021**`) | real value |

Year of birth and 3-digit ZIP follow the idea of HIPAA Safe Harbor, so analysts can still group by age and area. Other design choices:
- The security admin *writes* the policies (`snowflake/03_masking.sql`). dbt can only *attach* them, through a post-hook that runs after every rebuild (a rebuilt table starts with no policies).
- Analysts get `SELECT` on the marts only (dbt `+grants`). They can't read staging views, which would show PHI without masking.

## Tech stack

Kafka 4.1 (KRaft, no ZooKeeper) · Kafka Connect (Confluent 8.2 image) · Snowflake Kafka Connector 4.5 (Snowpipe Streaming) · Snowflake (Enterprise trial) · dbt-core 1.12 + dbt-snowflake · Python 3.12 · Docker Compose · Synthea 4.0

## How to run it

**You need:** Docker Desktop (at least 4 GB memory), Python 3.11+, `openssl`, and a Snowflake **Enterprise** trial (masking policies need Enterprise).

```bash
# 1. Python environment
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r producer/requirements.txt -r requirements.txt

# 2. Make the synthetic data (Synthea runs in a Java container)
./scripts/generate_data.sh

# 3. Start Kafka and send the events
docker compose up -d
python producer/producer.py          # writes data/producer_summary.json

# 4. Snowflake: make two key pairs (one for the connector, one for dbt)
mkdir -p keys
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/rsa_key.p8 -nocrypt
openssl rsa -in keys/rsa_key.p8 -pubout -out keys/rsa_key.pub
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out keys/dbt_key.p8 -nocrypt
openssl rsa -in keys/dbt_key.p8 -pubout -out keys/dbt_key.pub
#    Then run snowflake/01_setup.sql and 02_transform_setup.sql in Snowsight
#    (paste each public key where the file says), then:
cp .env.example .env                 # fill in your account URL and account name

# 5. Kafka -> Snowflake
./scripts/download_connector.sh
docker compose up -d                 # starts kafka-connect, if it isn't running yet
python scripts/register_connector.py # expect: connector RUNNING, task 0 RUNNING

# 6. Reference data + masking policies
python scripts/load_reference_data.py
#    Run snowflake/03_masking.sql in Snowsight

# 7. dbt
./scripts/dbt.sh build
#    See the results: select * from HEALTHCARE.ANALYTICS.RPT_STREAM_QUALITY;
#    See the masking: snowflake/04_masking_demo.sql
```

Kafka UI: http://localhost:8080 · Kafka Connect REST API: http://localhost:8083

## Cost and cleanup

- Kafka runs on your laptop, so it costs nothing.
- In Snowflake, the warehouse is X-Small, turns off after 60 s of no use, and has a resource monitor that stops it at 10 credits. The Kafka connector is priced by data volume, and this project loads about 3 MB.
- To clean up when you're done:

```bash
docker compose down -v                           # stop Kafka and delete its data
```
Then run `snowflake/99_teardown.sql` in Snowsight. It removes the database, users, roles, warehouse and resource monitor.

## Problems I hit (and fixed)

- **Connector crashed with `UnsatisfiedLinkError: libgcc_s.so.1`.** The v4 connector loads a native Rust library. The `apache/kafka` image is Alpine Linux (musl), which doesn't have that library. I moved Kafka Connect to Confluent's Red Hat-based image. Lesson: small Alpine images are fine for pure Java, but not when a dependency ships native code.
- **Kafka would have deleted the events.** Retention is checked against the message timestamp, and the replayed events have timestamps up to a year old. The topic uses `retention.ms=-1`.
- **`GRANT ... TO USER IDENTIFIER($my_user)` failed with "does not exist".** The trial user name is lowercase. `IDENTIFIER()` changes unquoted names to uppercase, so the name needs double quotes around it.

## What I'd do next

- **Make `fct_visits` incremental** with a 24-hour lookback. Right now dbt rebuilds every table, so the late window is a rule I apply. With incremental loads, it becomes the real cutoff for when reports are final.
- **Protect PHI in RAW too.** Today only `dim_patient` is masked. Roles that read RAW (`TRANSFORMER`, `KAFKA_LOADER`) can still see raw patient fields. I would mask or tokenize at load time, or use tag-based masking across schemas.
- **Dead-letter queue** in Kafka Connect (`errors.tolerance=all` + a DLQ topic), so one bad message can't stop the connector.
- **Schema contract**: Avro or JSON Schema with a schema registry, so a producer can't change the event shape without anyone noticing.
- **Orchestration and CI**: run `dbt build` on a schedule (Airflow), and on every pull request.

## Repo layout

```
docker-compose.yml        Kafka, topic setup, Kafka UI, Kafka Connect
producer/producer.py      Sends visit events; adds duplicates and late events
scripts/                  Data generation, connector download/registration, reference load, dbt wrapper
connect/                  Kafka Connect worker settings
snowflake/                Setup, masking, demo and teardown SQL
dbt/                      Models (staging → intermediate → marts), tests, masking macro
```

All data is synthetic (Synthea). No real patient data is used. Secrets (`.env`, `keys/`) and generated data (`data/`) are git-ignored.
