# LDSCI7229 Advanced Data Engineering - AE1 Coursework

A serverless data engineering pipeline on AWS that ingests, cleans, warehouses,
and visualises two dissimilar datasets: **Los Angeles Traffic Collision Data**
(batch CSV) and the **Crossref REST API** (streaming JSON).

**Environment:** AWS Academy Learner Lab, region us-east-1, LabRole only.

---

## Pipeline architecture

```
        SOURCES                 STORAGE (Amazon S3 data lake)            PROCESSING & SERVING
  ┌──────────────────┐        ┌───────────────────────────┐        ┌─────────────────────────┐
  │  Batch CSV        │───────▶│  raw/                     │        │  Glue crawler + ETL     │
  │  (LA collisions)  │        │    raw/batch/             │───────▶│  (clean, catalog)       │
  └──────────────────┘        │    raw/streaming/         │        └───────────┬─────────────┘
                              │                           │                    │
  ┌──────────────────┐        │  cleaned/  (Parquet)      │◀───────────────────┘
  │  Crossref API     │        │  warehouse/ (star schema) │        ┌─────────────────────────┐
  │  (JSON)           │──┐     │  processed/ (summaries)   │───────▶│  Athena (schema-on-read)│
  └──────────────────┘  │     └───────────────────────────┘        └───────────┬─────────────┘
                        │                  ▲                                     │
                ┌───────▼────────┐         │                         ┌───────────▼─────────────┐
                │ Lambda +       │─────────┘                         │  OpenSearch dashboards  │
                │ Firehose       │                                   │  (EC2 host)             │
                └────────────────┘                                   └─────────────────────────┘

  ORCHESTRATION:  Step Functions + EventBridge drive the flow.
  TRACEABILITY:   DynamoDB stores run metadata for every execution.
```

See `report/ae1_architecture.svg` for the diagram version.

---

## Repository structure

```
ade-ae1-pipeline/
│
├── README.md                            This file
│
├── task1_ingestion/                     Task 1: serverless ingestion pipeline
│   ├── crossref_streaming_producer.py     Lambda: cursor-pages Crossref -> Firehose
│   ├── glue_batch_clean.py                Glue ETL: clean LA collision CSV -> cleaned/
│   ├── glue_crossref_clean.py             Glue ETL: flatten Crossref JSON -> cleaned/
│   ├── quality_validator.py               Lambda: quality gate (row counts, null-rates)
│   └── state_machine.json                 Step Functions: ingest, clean, validate, log
│
├── task2_warehouse/                     Task 2: analytical data warehouse
│   ├── star_schema_build.sql              CTAS: constellation star schema (facts + dims)
│   └── olap_queries.sql                   Roll-up, drill-down, slice, dice, pivot, corr
│
├── task3_dashboards/                    Task 3: dashboards and full pipeline
│   ├── all_exports.sql                    Athena: aggregate facts -> processed/ summaries
│   ├── opensearch_loader.py               Load S3 summaries -> OpenSearch (run on EC2)
│   ├── bootstrap-userdata-ae1.sh          EC2 first-boot: Docker + OpenSearch + templates
│   └── state_machine_full.json            Step Functions: Glue -> Athena -> S3 export
│
└── report/                              Report and supporting figures
    ├── AE1_report.pdf                     Combined 3,000-word report (all three tasks)
    ├── AE1_report.docx                    Editable version
    └── ae1_architecture.svg               Architecture diagram
```

---

## Task 1 - Serverless ingestion pipeline

The lake on S3 is split into zones by folder (`raw/`, `cleaned/`), keeping source
data separate from derived data so any stage can be re-run safely. The streaming
source uses a Lambda that cursor-pages the Crossref API and hands records to
Kinesis Data Firehose, which buffers and delivers them to `raw/streaming/`. Two
Glue PySpark jobs clean and validate each source into `cleaned/` as partitioned
Parquet. A quality-gate Lambda checks the cleaned data, Step Functions orchestrates
the whole flow, EventBridge triggers it on a schedule, and DynamoDB records the
metadata for every run.

## Task 2 - Data warehouse

The cleaned data is modelled as a constellation star schema (two fact tables sharing
one conformed date dimension) in a dedicated Glue database, built with Athena CTAS.
Storing the warehouse as partitioned, Snappy-compressed Parquet and querying it under
a schema-on-read model keeps scans small and cost low. `olap_queries.sql` demonstrates
the five OLAP operations plus a partition-pruning comparison.

## Task 3 - Dashboards and full pipeline

Athena queries aggregate the warehouse facts into small summaries in `processed/`,
which are loaded into OpenSearch running on an EC2 host and presented through two
dashboards (collisions and Crossref). Loading OpenSearch on the EC2 host directly is
an accepted approach under the Learner Lab permission limits, so the Step Functions
workflow automates the Glue to Athena to S3 portion.

---

## Notes

- All resource names are project-specific (`ade-ae1-*`); adjust to your account.
- No AWS credentials, account IDs, or secrets are committed.
- CTAS is not idempotent: clear the target S3 prefix before re-running an export.
