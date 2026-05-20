# 📄 Intelligent Document Ingestion & Extraction Pipeline

> A production-oriented data pipeline that ingests business documents, publishes events via Apache Kafka, orchestrates processing through Apache Airflow, and persists structured data into PostgreSQL.

---

## 📌 Project Status

> **Stage 1 — Foundation & Scaffolding (Complete)**
> The infrastructure is fully wired: Kafka, Zookeeper, Airflow, and PostgreSQL all run together via Docker. A basic end-to-end event flow has been proven — from a Kafka producer, through an Airflow DAG, into a PostgreSQL table.
>
> Extraction logic, advanced DAG patterns, full schema design, and validation are in active development.

---

## 🧠 What This Project Does

Businesses receive thousands of documents daily — invoices, bank statements, KYC forms, contracts — in different formats (PDF, CSV, JSON). Manually processing these is slow and error-prone.

This pipeline automates the entire flow:

1. **Ingests** documents from a watched directory (simulating a real upload channel)
2. **Publishes events** to Apache Kafka when a new document arrives
3. **Orchestrates processing** using Apache Airflow DAGs
4. **Extracts key fields** from documents (invoice number, amounts, transaction rows, etc.)
5. **Validates** the extracted data (required fields, formats, business rules)
6. **Persists** everything into a normalized PostgreSQL schema
7. **Tracks** processing status and errors per document

---

## 🏗️ Architecture Overview

```
 ┌─────────────────┐
 │  Watched Folder  │  ← Drop a document here (PDF / CSV / JSON)
 └────────┬────────┘
          │ file detected
          ▼
 ┌─────────────────┐
 │  Kafka Producer  │  ← Publishes event to `documents.raw` topic
 └────────┬────────┘
          │ Kafka message
          ▼
 ┌──────────────────────┐
 │  Apache Kafka Broker  │  ← Event backbone (topics: documents.raw,
 └────────┬─────────────┘       extraction.completed, validation.failed)
          │
          ▼
 ┌─────────────────────────────────────────────┐
 │              Apache Airflow                  │
 │                                             │
 │  DAG: end_to_end_pipeline                   │
 │  ┌──────────────────┐                       │
 │  │ fetch_document   │  ← Reads from Kafka   │
 │  └────────┬─────────┘                       │
 │           │ XCom                            │
 │           ▼                                 │
 │  ┌──────────────────┐                       │
 │  │ save_to_database │  ← Writes to Postgres │
 │  └──────────────────┘                       │
 └─────────────────────────────────────────────┘
          │
          ▼
 ┌─────────────────┐
 │   PostgreSQL     │  ← Stores document metadata + extracted data
 └─────────────────┘
```

---

## 🐳 Infrastructure (Docker)

All services are defined in [`docker-compose.yaml`](./docker-compose.yaml) and run as containers:

| Service | Image | Port | Purpose |
|---|---|---|---|
| `postgres` | `postgres:15` | `5432` | Primary data store |
| `zookeeper` | `confluentinc/cp-zookeeper:7.5.0` | `2181` | Manages Kafka broker metadata |
| `kafka` | `confluentinc/cp-kafka:7.5.0` | `9092` | Message broker / event bus |
| `airflow` | `apache/airflow:2.7.0` | `8080` | DAG orchestrator |

**Airflow** is connected to Postgres for its own metadata storage and has the `confluent-kafka` Python library pre-installed.

The `./dags` folder is volume-mounted into Airflow, so any DAG file you add locally is instantly picked up.

---

## 📁 Project Structure

```
kafka/
├── docker-compose.yaml        # Spins up all 4 services
├── test_producer.py           # Standalone script: publishes a mock document event to Kafka
├── test_consumer.py           # Standalone script: listens to Kafka and prints events (for debugging)
├── README.md                  # This file
└── dags/
    ├── hello_airflow_dag.py   # A simple "hello world" DAG to verify Airflow works
    └── kafka_consumer_dag.py  # The main pipeline DAG: Kafka → Postgres
```

---

## 🔍 File-by-File Explanation

### `docker-compose.yaml`
Defines all 4 services. Key points:
- Kafka uses **Zookeeper** for coordination (Kafka needs it to track brokers and topics)
- Kafka exposes two listeners: one for **internal** container-to-container traffic (`kafka:29092`) and one for **external** traffic from your laptop (`localhost:9092`)
- Airflow runs in `standalone` mode (scheduler + webserver in one process) and connects to Postgres for its own database

---

### `test_producer.py`
A standalone Python script that **simulates a document arriving** in the system.

What it does:
- Connects to Kafka at `localhost:9092`
- Creates a mock document event (a Python dict with document ID, type, file path, timestamp)
- Serialises it to JSON and publishes it to the Kafka topic `document_received`
- Waits for a delivery confirmation (`producer.flush()`)

Run it with:
```bash
python test_producer.py
```

---

### `test_consumer.py`
A standalone Python script that **listens to Kafka** and prints every event it receives. Used purely for debugging and verifying that the producer is working.

What it does:
- Connects to Kafka at `localhost:9092`
- Subscribes to the `document_received` topic
- Polls in a loop and pretty-prints any document event it sees

Run it with:
```bash
python test_consumer.py
```
Press `Ctrl+C` to stop.

---

### `dags/hello_airflow_dag.py` — DAG: `my_first_pipeline`
A "hello world" Airflow DAG with two tasks in sequence:
1. `say_hello_task` — prints a hello message
2. `say_goodbye_task` — prints a goodbye message

**Purpose:** Only used to verify that Airflow is running and can execute Python tasks. Not part of the real pipeline.

---

### `dags/kafka_consumer_dag.py` — DAG: `end_to_end_pipeline`
The core pipeline DAG. Has two tasks:

1. **`fetch_document_metadata`**
   - Connects to Kafka (using the internal address `kafka:29092`)
   - Polls for a message from the `document_received` topic
   - Parses the JSON payload
   - Returns the document data via Airflow **XCom** (a mechanism to pass data between tasks)

2. **`save_to_database`**
   - Pulls the document data from XCom
   - Connects to PostgreSQL
   - Creates the `processed_documents` table if it doesn't exist
   - Inserts the document record

**XCom** = Cross-Communication. Airflow's built-in way to pass small data (like a JSON object) between tasks in the same DAG run.

---

## 🚀 How to Run

### Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) installed and running
- Python 3.8+ with `confluent-kafka` installed (for the standalone test scripts)

### Step 1 — Start all services
```bash
docker-compose up -d
```

### Step 2 — Verify services are running
```bash
docker ps
```
You should see 4 containers: `pipeline_postgres`, `pipeline_zookeeper`, `pipeline_kafka`, `pipeline_airflow`

### Step 3 — Access Airflow UI
Open your browser at [http://localhost:8080](http://localhost:8080)

Default credentials: `admin` / `admin`

### Step 4 — Fire a test event
In a separate terminal, run:
```bash
python test_producer.py
```

### Step 5 — Trigger the pipeline DAG
In the Airflow UI, find the `end_to_end_pipeline` DAG and trigger it manually.

### Step 6 — (Optional) Watch events in real time
```bash
python test_consumer.py
```

### Step 7 — Stop all services
```bash
docker-compose down
```

---

## 🗃️ Database Schema (Current)

```sql
-- Stores basic metadata for each processed document
CREATE TABLE processed_documents (
    id            SERIAL PRIMARY KEY,
    document_id   VARCHAR(100),
    document_type VARCHAR(100),
    file_path     TEXT,
    processed_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
```

> **Note:** This schema is intentionally minimal at this stage. Future iterations will add tables for extracted invoice data, bank transactions, processing status tracking, and error logs.

---

## 🛣️ Roadmap

- [ ] **Ingestion Layer** — Directory watcher with UUID generation and document packaging
- [ ] **Kafka Topics** — Proper topic naming (`documents.raw`, `extraction.completed`, `validation.failed`), dead-letter topic
- [ ] **Full PostgreSQL Schema** — Normalised tables for documents, invoices, transactions, status, error logs
- [ ] **Extraction Logic** — Invoice parser (vendor, amount, tax, date) and Bank Statement parser (transaction rows)
- [ ] **Advanced Airflow DAGs** — Fan-out pattern, join/aggregation step, sensor task, nightly batch DAG
- [ ] **Validation** — Required fields, data type checks, business rules (total = sum of line items)
- [ ] **Error Handling** — Retries, failure logging, dead-letter queue
- [ ] **Documentation** — Scalability design, security & PII discussion

---

## 🧰 Tech Stack

| Technology | Role |
|---|---|
| **Apache Kafka** | Event backbone — decouples document arrival from processing |
| **Apache Airflow** | Orchestrator — schedules and manages the processing pipeline |
| **PostgreSQL** | Primary data store — holds all document metadata and extracted data |
| **Docker Compose** | Runs all services locally in isolated containers |
| **Python** | Language for DAGs, producers, consumers, and extraction logic |
| **confluent-kafka** | Python client library for Kafka |
| **psycopg2** | Python client library for PostgreSQL |

---

## 👤 Author

**Aditya Malladi**
Assignment: *Building an Intelligent Document Ingestion and Extraction Pipeline with Apache Airflow, Kafka, and PostgreSQL*
