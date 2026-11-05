# Real-Time Streaming Lakehouse on AWS

An event-driven lakehouse for e-commerce data. Clickstream and order events flow through Kafka, get processed by Spark Structured Streaming into a bronze / silver / gold Delta Lake layout on S3, and are queried with Athena through the Glue Data Catalog. An hourly Airflow DAG runs a Great Expectations quality gate, builds gold aggregates and maintains an SCD Type 2 customer dimension.

The whole stack runs on a laptop with Docker Compose (MinIO stands in for S3), and the same code deploys to AWS with Terraform and EMR Serverless.

![CI](https://github.com/vishnureddy1922/real-time-streaming-lakehouse-on-aws/actions/workflows/ci.yml/badge.svg)

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        P[Event producer<br/>sessions, orders,<br/>customer updates]
    end

    subgraph Streaming["Kafka / Amazon MSK"]
        T1[(ecommerce.events)]
        T2[(ecommerce.customers)]
    end

    subgraph Lakehouse["Delta Lake on S3"]
        B[Bronze<br/>raw payload +<br/>Kafka metadata]
        S[Silver<br/>typed, validated,<br/>deduplicated]
        Q[Quarantine<br/>bad records +<br/>rule broken]
        G[Gold<br/>daily_sales<br/>daily_funnel<br/>dim_customer SCD2]
    end

    subgraph Batch["Airflow (hourly)"]
        GE{Great Expectations<br/>quality gate}
        GB[Gold aggregates<br/>incremental MERGE]
        SCD[SCD2 customer<br/>dimension MERGE]
    end

    subgraph Serving
        GC[Glue Data Catalog]
        A[Athena / BI tools]
    end

    P --> T1 & T2
    T1 -- "Spark Structured Streaming" --> B
    T2 -- "Spark Structured Streaming" --> B
    B -- "parse, watermark,<br/>dedup" --> S
    B --> Q
    S --> GE --> GB --> G
    B --> SCD --> G
    G --> GC --> A
```

More detail on design choices is in [docs/architecture.md](docs/architecture.md).

## What it demonstrates

| Area | Implementation |
| --- | --- |
| Streaming ingestion | Spark Structured Streaming from Kafka with checkpointing and bounded `maxOffsetsPerTrigger` |
| Exactly-once writes | Delta idempotent writes (`txnAppId` / `txnVersion`) inside `foreachBatch` |
| Late and duplicate data | Event-time watermark plus `dropDuplicatesWithinWatermark` on `event_id` |
| Data quality | Rule-based quarantine in silver and a Great Expectations gate before gold |
| Incremental batch | Gold recomputes a lookback window and MERGEs, so reruns never double count |
| Slowly changing dimensions | SCD Type 2 `dim_customer` with a single-MERGE staged update |
| Infrastructure as code | Terraform for S3 (KMS, lifecycle, versioning), Glue, Athena, EMR Serverless, IAM, optional MSK |
| CI/CD | GitHub Actions: ruff, pytest with local Spark, Terraform fmt/validate, Docker build |

## Project layout

```
.
├── airflow/dags/lakehouse_pipeline.py   # hourly batch layer (local or EMR Serverless)
├── docker/                              # Spark job and Airflow images
├── docs/architecture.md
├── scripts/                             # EMR entrypoint and packaging
├── sql/athena_tables.sql                # Glue/Athena DDL and example queries
├── src/
│   ├── lakehouse/
│   │   ├── config.py                    # env driven settings, table paths
│   │   ├── spark_session.py             # Delta + Kafka + S3A session
│   │   ├── schemas.py
│   │   ├── transforms.py                # pure, unit tested transformations
│   │   ├── jobs/                        # bronze, silver, gold, SCD2 entrypoints
│   │   └── quality/checks.py            # Great Expectations suite
│   └── producer/event_producer.py       # synthetic sessions, bad and duplicate events
├── terraform/                           # AWS infrastructure
├── tests/
└── docker-compose.yml
```

## Run it locally

Requirements: Docker with about 6 GB of memory, and `make`.

```bash
git clone https://github.com/vishnureddy1922/real-time-streaming-lakehouse-on-aws.git
cd streaming-lakehouse-aws
make up          # Kafka, MinIO, producer, bronze and silver streaming jobs
make logs        # watch events flow
```

The first start downloads the Delta, Kafka and S3A jars, so give it a couple of minutes. Then:

```bash
make quality     # Great Expectations gate on silver
make gold        # build gold.daily_sales and gold.daily_funnel
make scd2        # build gold.dim_customer
make airflow     # optional: Airflow UI at http://localhost:8080 (login printed in the container logs)
```

Browse the Delta tables in the MinIO console at http://localhost:9001 (credentials in `.env`).

### Unit tests

```bash
python -m venv .venv && source .venv/bin/activate
make setup
make test
```

Tests run against a local SparkSession and need Java 17.

## Deploy to AWS

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
terraform init && terraform apply

# Upload the job code to S3
cd ..
./scripts/package_for_emr.sh s3://$(terraform -chdir=terraform output -raw lakehouse_bucket)/code/
```

Then point Airflow (MWAA or self-hosted) at the DAG with:

```
RUN_MODE=aws
EMR_SERVERLESS_APP_ID=<terraform output emr_serverless_app_id>
EMR_JOB_ROLE_ARN=<terraform output emr_job_role_arn>
CODE_S3_URI=s3://<lakehouse bucket>/code/
LAKEHOUSE_ROOT=<terraform output lakehouse_root>
```

Register the gold tables for Athena with `sql/athena_tables.sql`.

Cost note: S3, Glue and Athena cost cents at this scale. EMR Serverless auto-stops after 15 idle minutes. MSK Serverless is billed hourly, so it is off by default (`enable_msk = false`).

## Data model

**silver.events**: one row per valid event, partitioned by `event_date`.

**gold.daily_sales**: `event_date, country, orders, revenue, units, customers, avg_order_value`

**gold.daily_funnel**: `event_date, sessions_viewed, sessions_added_to_cart, sessions_ordered, cart_rate, conversion_rate`

**gold.dim_customer**: `customer_sk, customer_id, email, full_name, city, country, tier, valid_from, valid_to, is_current`

## License

MIT
