# Orders Intelligence Platform

[Run the operations agent in Google Colab](https://colab.research.google.com/github/Siddharth-data/orders-intelligence-platform/blob/main/demo.ipynb) · [Architecture](#system-architecture)

Choose **Runtime → Run all** in a fresh CPU runtime. The demo downloads Ollama and Qwen3 and uses synthetic order records. No cloud credentials are needed. For local use with the dependencies and Ollama installed, run `python demo.py` from `orders-ai-agent`.

### End-to-End Data Engineering | Change Data Capture | Agentic AI

An end-to-end data engineering platform that transforms transactional order data into actionable business insights through incremental ingestion, distributed data processing, cloud warehousing and AI-powered operational monitoring.

The platform integrates modern data engineering technologies with a locally hosted LLM agent capable of monitoring pipeline execution, identifying failed tasks and validating data completeness using natural language.

---

## Project Overview

Modern businesses generate transactional data across multiple operational systems. Transforming this data into reliable analytical insights requires more than simply moving data between databases.

This project addresses several practical engineering challenges:

- Incremental data ingestion without repeatedly processing the entire source database.
- Capturing inserts, updates and deletes through Change Data Capture (CDC).
- Designing replay-safe transformations using event identifiers and version-aware MERGE operations.
- Validating data quality and source-to-target completeness.
- Automating multi-stage data processing workflows.
- Delivering business insights through interactive dashboards.
- Simplifying pipeline monitoring through an Agentic AI interface.

---

## System Architecture

```mermaid
flowchart TD
    A["Neon PostgreSQL<br/>Transactional Database"]
    B["CDC Event Table<br/>INSERT · UPDATE · DELETE"]
    C["FastAPI<br/>REST API Layer"]
    D["Apache Airflow<br/>Docker · Orchestration"]
    E["Google Cloud Storage<br/>Raw JSON"]
    F["Databricks · Apache Spark"]
    G["Bronze Layer<br/>Delta Lake · Raw Events"]
    H["Silver Layer<br/>Validation · Deduplication · MERGE"]
    I["Google Cloud Storage<br/>Processed Parquet"]
    J["Google BigQuery<br/>Analytical Warehouse"]
    K["Looker Studio<br/>Business Intelligence"]
    L["Operations AI Agent<br/>LangGraph · Qwen3 · Ollama"]
    M["Terminal Interface<br/>Natural Language"]

    A --> B
    A --> C
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
    I --> J
    J --> K

    M <--> L
    L -.->|Pipeline Monitoring| D
    L -.->|Expected Records| C
    L -.->|Actual Records| J
```

The architecture separates transactional systems, ingestion, processing, analytical storage and operational intelligence into independent layers.

---

## Technology Stack

| Layer | Technology |
|---|---|
| Transactional database | Neon PostgreSQL |
| API development | FastAPI, Python, SQLAlchemy |
| Workflow orchestration | Apache Airflow |
| Containerization | Docker, Docker Compose |
| Cloud object storage | Google Cloud Storage |
| Distributed processing | Apache Spark, PySpark |
| Lakehouse storage | Databricks, Delta Lake |
| Data warehouse | Google BigQuery |
| Business intelligence | Looker Studio |
| Agentic AI orchestration | LangGraph, LangChain |
| Large language model | Qwen3 1.7B |
| Local inference | Ollama |
| Version control | Git, GitHub |

---

## Core Engineering Features

### 1. Transactional Database and REST API

A cloud-hosted PostgreSQL database acts as the operational source system, containing customers, orders, products and stores.

FastAPI provides the data access layer with endpoints for retrieving transactional records, date-based order extraction and CDC events.

The API separates database access from downstream analytical workloads.

### 2. Batch and Incremental Data Ingestion

Apache Airflow orchestrates two ingestion workflows:

- **T-1 Batch Pipeline:** Extracts completed and shipped orders for the previous processing date.
- **CDC Pipeline:** Retrieves pending change events and processes affected orders incrementally.

Airflow manages task dependencies, execution status, retry configuration and integration between cloud services.

### 3. Change Data Capture

CDC is implemented using PostgreSQL database triggers.

Each transactional change generates an event containing:

- Unique event ID
- Order ID
- Operation type
- Previous record state
- Updated record state
- Change timestamp
- Processing acknowledgement timestamp

The change event is captured within the same database transaction as the underlying order modification.

This enables incremental processing without repeatedly extracting the entire orders table.

### 4. Lakehouse Architecture

The platform uses a two-layer medallion architecture implemented with Apache Spark and Delta Lake.

#### Bronze Layer

- Preserves raw CDC events.
- Retains event-level lineage.
- Validates incoming event structure.
- Uses event identifiers to prevent duplicate event insertion.

#### Silver Layer

- Parses and standardizes transactional records.
- Performs schema and business-rule validation.
- Resolves multiple changes affecting the same order.
- Applies incremental Delta Lake MERGE operations.
- Uses event versions to prevent older records from overwriting newer records.
- Represents deleted records through soft-delete indicators.

The analytical serving layer is implemented directly in BigQuery rather than introducing a separate Gold layer.

### 5. Idempotency and Incremental Processing Design

The pipeline incorporates several mechanisms designed to support safe reprocessing:

| Component | Mechanism |
|---|---|
| Raw ingestion | Deterministic CDC batch identifiers |
| Bronze layer | Event-level deduplication |
| Silver layer | Order-level MERGE |
| Version management | Latest event ID comparison |
| BigQuery | Conditional incremental MERGE |
| Delete handling | Soft-delete indicators |
| Orchestration | Configurable task retries |

These mechanisms are designed to reduce duplicate processing and protect newer data from stale updates.

### 6. Cloud Data Warehouse

Processed data is exported in Parquet format and transferred through Google Cloud Storage into BigQuery.

The warehouse uses a staging table and incremental MERGE operations to maintain the analytical orders table.

An active-orders view excludes logically deleted records, providing a consistent consumption layer for reporting and reconciliation.

### 7. Business Intelligence Dashboard

Looker Studio connects to BigQuery to provide analytical visibility into order activity.

The dashboard includes:

- Total orders within the available analytical dataset
- Total order value
- Completed orders
- Shipped orders
- Order activity over time
- Top customers by order value

The reporting layer demonstrates how transactional data can be transformed into stakeholder-facing business insights.

---

## Agentic AI Operations Assistant

The platform includes a locally hosted AI agent built using LangGraph, LangChain, Ollama and Qwen3.

Unlike a conventional chatbot, the agent interacts with operational systems through predefined Python tools to retrieve real information.

### Agent Architecture

```mermaid
flowchart TD
    A["User · Terminal"] --> B["LangGraph Agent"]
    B --> C["Qwen3 · Local LLM"]
    C --> D{"Tool Required?"}
    D -->|Yes| E["Tool Execution"]
    E --> F["Airflow Status API"]
    E --> G["Failed Task Detection"]
    E --> H["Data Completeness Validation"]
    F --> I["Tool Results"]
    G --> I
    H --> I
    I --> B
    D -->|No| J["Final Response"]
```

### Agent Capabilities

| Capability | Description |
|---|---|
| Pipeline monitoring | Retrieves the execution status of Airflow DAG runs |
| Failure detection | Identifies failed and upstream-failed tasks |
| Data reconciliation | Compares source and warehouse order identifiers |
| Completeness analysis | Calculates matched, missing and unexpected records |
| Natural language interaction | Allows users to query operational information through a terminal |
| Local inference | Runs without paid external LLM API calls |

The agent uses a bounded LangGraph execution loop and predefined tools rather than unrestricted SQL generation.

Pipeline triggering is also implemented as a separate Python utility. Mutating operations are not exposed to the LLM in the current agent implementation.

### Example Interaction

**User**

> Check data completeness for 2026-11-28.

**Agent**

> Completed orders: 168 out of 168 records matched.
>
> Shipped orders: 87 out of 87 records matched.
>
> No missing or unexpected order identifiers were detected.

The response is generated from actual FastAPI and BigQuery query results rather than relying on the LLM's internal knowledge.

---

## Data Quality and Validation

The reconciliation mechanism compares unique order identifiers instead of relying exclusively on aggregate record counts.

This enables the platform to detect situations where two systems contain the same number of records but different underlying records.

### Validation Results

The following results were obtained during an actual source-to-target reconciliation test.

**Processing date: November 28, 2026**

| Metric | Completed Orders | Shipped Orders |
|---|---:|---:|
| Expected records | 168 | 87 |
| Actual records | 168 | 87 |
| Matched records | 168 | 87 |
| Missing records | 0 | 0 |
| Unexpected records | 0 | 0 |
| ID completeness | 100% | 100% |

The validation distinguishes between complete data, incomplete data and dates containing no source records.

These results demonstrate order ID completeness for the tested date, rather than full historical coverage or field-level data accuracy.

---

## Security and Cost-Conscious Design

The project incorporates practical security and cost-management considerations:

- Environment-based credential configuration.
- Google Cloud service account authentication.
- Parameterized SQL queries.
- Allowlisted query parameters and predefined agent tools.
- Git exclusions for credentials and environment files.
- BigQuery maximum-bytes-billed configuration.
- Read-only tools exposed to the LLM.
- Local LLM inference without external AI API charges.
- Incremental processing to reduce unnecessary data movement.

---

## Repository Structure

```text
orders-intelligence-platform/
│
├── fastapi-order-service/
│   ├── main.py
│   ├── database.py
│   ├── requirements.txt
│   └── .env.example
│
├── airflow-project/
│   ├── dags/
│   │   ├── first_dag.py
│   │   └── orders_cdc_dag.py
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   └── .env.example
│
├── databricks/
│   ├── 01_orders_medallion_pipeline.py
│   └── 02_orders_cdc_pipeline.py
│
├── orders-ai-agent/
│   ├── agent.py
│   ├── main.py
│   ├── config.py
│   ├── tools/
│   ├── requirements.txt
│   └── .env.example
│
├── sql/
│   ├── 01_source_schema.sql
│   ├── 02_cdc_setup.sql
│   └── 03_bigquery_setup.sql
│
├── docs/
├── .gitignore
└── README.md
```

---

## Running the Project

### Prerequisites

- Python
- Docker and Docker Compose
- PostgreSQL or Neon account
- Google Cloud project
- Databricks workspace
- Ollama
- Looker Studio

Each service includes an environment configuration template. Cloud resources, permissions, Databricks jobs and Airflow connections must be configured before executing the pipelines.

### Start FastAPI

```bash
cd fastapi-order-service

python -m venv .venv
source .venv/bin/activate

pip install -r requirements.txt

cp .env.example .env
```

Configure the database connection and start the service:

```bash
python -m uvicorn main:app --port 8000
```

### Start Airflow

Configure the environment variables, cloud credentials and Airflow connections before starting the Docker environment.

```bash
cd airflow-project

docker compose up -d
```

Airflow interface:

```text
http://localhost:8080
```

### Start the AI Agent

Ensure Ollama is running and download the local model:

```bash
ollama pull qwen3:1.7b
```

Configure the agent environment:

```bash
cd orders-ai-agent

python -m venv .venv
source .venv/bin/activate

pip install -r requirements.txt

cp .env.example .env
```

After configuring Airflow and Google Cloud access:

```bash
python main.py
```

The terminal interface accepts natural language queries for pipeline monitoring and data completeness analysis.

---

## Business Applications

The architecture can be adapted to multiple business domains:

| Industry | Potential Application |
|---|---|
| E-commerce | Order tracking and fulfillment analytics |
| Retail | Sales and customer intelligence |
| Logistics | Shipment monitoring and operational reporting |
| SaaS | Transactional event processing |
| Finance | Transaction reconciliation and analytical reporting |
| Enterprise operations | AI-assisted data pipeline monitoring |

The modular design allows individual components to be adapted to different business requirements and infrastructure environments.

---

## Project Status and Future Enhancements

The current implementation is a functional end-to-end engineering prototype demonstrating batch ingestion, CDC processing, cloud analytics and Agentic AI monitoring.

Potential production-hardening enhancements include:

- Automated CI/CD with GitHub Actions.
- Persistent pipeline job-control tables.
- Automated end-to-end CDC acknowledgement.
- Comprehensive idempotency and failure-recovery testing.
- Safe historical backfill orchestration.
- Dead-letter queues and automated schema evolution.
- Centralized logging, alerting and observability.
- Automated recovery with human approval.
- Complete historical source synchronization.

---

## Author

**Siddharth Seshadri**

Data Engineering · AI Engineering · Software Development

Interested in building reliable data platforms, intelligent automation systems and practical software solutions for real-world business problems.

GitHub: [Siddharth-data](https://github.com/Siddharth-data)