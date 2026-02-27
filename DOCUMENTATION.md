# IMDB Data Pipeline — Project Documentation

**Author:** Obeid Allah Nouicer  
**Repository:** `imdb_pipeline`  
**Branch:** `main`  
**Date:** February 27, 2026

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Technology Stack](#3-technology-stack)
4. [Project Structure](#4-project-structure)
5. [Infrastructure & Docker Compose](#5-infrastructure--docker-compose)
6. [Docker Images](#6-docker-images)
7. [Data Flow](#7-data-flow)
8. [Pipeline Components](#8-pipeline-components)
   - 8.1 [Web Scraper — `scripts/scraper.py`](#81-web-scraper--scriptsscraperpy)
   - 8.2 [Kafka Producer — `scripts/kafka_producer.py`](#82-kafka-producer--scriptskafka_producerpy)
   - 8.3 [PostgreSQL Writer — `scripts/db_writer.py`](#83-postgresql-writer--scriptsdb_writerpy)
   - 8.4 [Metrics Pusher — `scripts/metrics.py`](#84-metrics-pusher--scriptsmetricspy)
9. [Apache Airflow DAGs](#9-apache-airflow-dags)
   - 9.1 [Scraping DAG — `dags/scrape_imdb_data_dag.py`](#91-scraping-dag--dagsscrape_imdb_data_dagpy)
   - 9.2 [Batch Processing DAG — `dags/spark_batch_process_dag.py`](#92-batch-processing-dag--dagsspark_batch_process_dagpy)
10. [Spark Streaming Job — `spark_streaming_job.py`](#10-spark-streaming-job--spark_streaming_jobpy)
11. [Monitoring & Observability](#11-monitoring--observability)
    - 11.1 [Prometheus](#111-prometheus)
    - 11.2 [Grafana](#112-grafana)
    - 11.3 [Prometheus Metrics Reference](#113-prometheus-metrics-reference)
12. [Data Schema](#12-data-schema)
13. [Data Quality Checks](#13-data-quality-checks)
14. [JAR Dependencies](#14-jar-dependencies)
15. [Python Dependencies](#15-python-dependencies)
16. [Environment Variables](#16-environment-variables)
17. [Port Reference](#17-port-reference)
18. [Running the Project](#18-running-the-project)
19. [Known Limitations & Notes](#19-known-limitations--notes)

---

## 1. Project Overview

The **IMDB Data Pipeline** is a fully containerised, end-to-end data engineering project that:

- **Scrapes** the IMDB Top 250 movies list every 30 minutes using a Python web scraper.
- **Persists** raw movie data into a **PostgreSQL** database.
- **Streams** each movie record through an **Apache Kafka** topic in real time.
- **Processes the stream** using **Apache Spark Structured Streaming**, validates each record, and writes clean data to **Elasticsearch**.
- **Batch-processes** the PostgreSQL data daily via a second Spark job — transforming, quality-checking, and indexing it into a separate Elasticsearch index.
- **Monitors** all pipeline metrics through **Prometheus**, **Pushgateway**, and **Grafana** dashboards.
- **Visualises** data using **Kibana**.

All services are orchestrated through **Apache Airflow** and run inside Docker containers defined in a single `docker-compose.yml`.

---

## 2. Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                           Docker Network (app_net)                       │
│                                                                          │
│  ┌─────────────┐    ┌──────────────┐    ┌──────────────────────────┐   │
│  │  IMDb.com   │───▶│   Scraper    │───▶│      PostgreSQL           │   │
│  │  (External) │    │ (Airflow DAG)│    │  (imdb_movies table)      │   │
│  └─────────────┘    └──────┬───────┘    └──────────┬───────────────┘   │
│                             │                        │                   │
│                             ▼                        ▼                   │
│                    ┌──────────────┐       ┌─────────────────────────┐   │
│                    │    Kafka     │       │  Spark Batch Process DAG│   │
│                    │(imdb_movies_ │       │  (daily @midnight)      │   │
│                    │  stream)     │       │  Read → Transform →     │   │
│                    └──────┬───────┘       │  Quality Check →        │   │
│                            │              │  Write to Elasticsearch │   │
│                            ▼              └──────────┬──────────────┘   │
│                   ┌─────────────────┐               │                   │
│                   │  Spark Streaming│               ▼                   │
│                   │  Job (always-on)│    ┌──────────────────────┐       │
│                   │  Validate +     │───▶│   Elasticsearch      │       │
│                   │  Write to ES    │    │  imdb_stream (index) │       │
│                   └─────────────────┘    │  imdb_batch  (index) │       │
│                                          └──────────┬───────────┘       │
│                                                      │                   │
│                                                      ▼                   │
│                                           ┌──────────────────┐          │
│                                           │     Kibana       │          │
│                                           │  (port 5601)     │          │
│                                           └──────────────────┘          │
│                                                                          │
│  ┌────────────┐   ┌─────────────┐   ┌──────────┐   ┌────────────────┐  │
│  │ Pushgateway│◀──│ All Jobs    │   │Prometheus│──▶│    Grafana     │  │
│  │ (port 9091)│   │ (metrics)   │   │(port9090)│   │  (port 3000)   │  │
│  └────────────┘   └─────────────┘   └──────────┘   └────────────────┘  │
│                                                                          │
│  ┌─────────────────────────────────────────┐                           │
│  │         Apache Airflow                  │                           │
│  │  Webserver (8080) + Scheduler           │                           │
│  │  - scrape_imdb_data_dag  (*/30 * * * *) │                           │
│  │  - spark_batch_process_dag (@daily)     │                           │
│  └─────────────────────────────────────────┘                           │
└──────────────────────────────────────────────────────────────────────────┘
```

---

## 3. Technology Stack

| Layer | Technology | Version |
|---|---|---|
| Workflow Orchestration | Apache Airflow | 2.6.3 |
| Stream Processing | Apache Spark Structured Streaming | 3.5.0 |
| Batch Processing | Apache Spark (PySpark) | 3.5.0 |
| Message Broker | Apache Kafka | (wurstmeister/kafka) |
| Coordination | Apache Zookeeper | (wurstmeister/zookeeper) |
| Relational Database | PostgreSQL | 13 |
| Search & Analytics | Elasticsearch | 7.17.3 |
| Data Visualisation | Kibana | 7.17.3 |
| Metrics Collection | Prometheus | latest |
| Metrics Push | Prometheus Pushgateway | latest |
| Dashboarding | Grafana | latest |
| Web Scraping | Python `requests` + `lxml` | — |
| Containerisation | Docker / Docker Compose | 3.7 |
| Language | Python | 3.9 |

---

## 4. Project Structure

```
imdb_pipeline/
│
├── docker-compose.yml          # Entire service stack definition
├── Dockerfile                  # Airflow image with Java + Python deps
├── Dockerfile.streaming        # Spark Structured Streaming image
├── requirements.txt            # Python package dependencies
├── spark_streaming_job.py      # Spark Structured Streaming application
├── init_admin.sh               # Creates the Airflow admin user on boot
├── .env                        # Environment variables (secrets/config)
│
├── dags/
│   ├── scrape_imdb_data_dag.py       # Airflow DAG: Scrape + Kafka + Postgres
│   └── spark_batch_process_dag.py    # Airflow DAG: Daily batch Spark job
│
├── scripts/
│   ├── scraper.py              # IMDb Top 250 web scraper
│   ├── kafka_producer.py       # Kafka message publisher
│   ├── db_writer.py            # PostgreSQL write helper
│   └── metrics.py              # Prometheus metric pusher
│
├── jars/
│   ├── commons-pool2-2.11.1.jar
│   ├── elasticsearch-spark-30_2.12-7.15.2.jar
│   ├── kafka-clients-3.5.1.jar
│   ├── postgresql-42.7.1.jar
│   ├── spark-sql-kafka-0-10_2.12-3.5.0.jar
│   └── spark-token-provider-kafka-0-10_2.12-3.5.0.jar
│
├── prometheus/
│   └── prometheus.yml          # Prometheus scrape configuration
│
└── exporters/
    └── kafka-jmx/
        └── kafka-2_0_0.yml     # Kafka JMX exporter configuration
```

---

## 5. Infrastructure & Docker Compose

All services are defined in `docker-compose.yml` and share a single Docker bridge network: `app_net`.

### Services Summary

| Service | Image | Container Name | Port(s) |
|---|---|---|---|
| PostgreSQL | `postgres:13` | `imdb_postgres` | 5432 |
| Zookeeper | `wurstmeister/zookeeper` | `imdb_zookeeper` | 2181 |
| Kafka | `wurstmeister/kafka` | `imdb_kafka` | 9092 |
| Kafka UI | `provectuslabs/kafka-ui` | `kafka_ui` | 8081 → 8080 |
| Elasticsearch | `elasticsearch:7.17.3` | `imdb_elasticsearch` | 9200 |
| Kibana | `kibana:7.17.3` | `imdb_kibana` | 5601 |
| Prometheus | `prom/prometheus` | `imdb_prometheus` | 9090 |
| Pushgateway | `prom/pushgateway` | — | 9091 |
| Grafana | `grafana/grafana` | `imdb_grafana` | 3000 |
| Elasticsearch Exporter | `elasticsearch-exporter` | `elasticsearch_exporter` | 9114 |
| Airflow Init | Custom (`Dockerfile`) | `airflow_init` | — |
| Airflow Webserver | Custom (`Dockerfile`) | `airflow_web` | 8080 |
| Airflow Scheduler | Custom (`Dockerfile`) | `airflow_scheduler` | — |
| Spark Streaming Job | Custom (`Dockerfile.streaming`) | — | — |

### Named Volumes

| Volume | Purpose |
|---|---|
| `pgdata` | PostgreSQL persistent data |
| `airflow_logs` | Airflow task and scheduler logs |
| `esdata` | Elasticsearch persistent data |
| `grafana_data` | Grafana dashboards and config |

### Service Dependencies

```
zookeeper
    └── kafka
            └── kafka-ui
            └── streaming_job

postgres
    └── airflow-init
            └── airflow-webserver
                    └── airflow-scheduler

elasticsearch
    └── kibana
    └── elasticsearch-exporter
    └── streaming_job

pushgateway
    └── prometheus
            └── grafana
```

---

## 6. Docker Images

### `Dockerfile` — Airflow Image

Built on top of `apache/airflow:2.6.3-python3.9`. This image:

1. Installs system dependencies: `default-jdk`, `wget`, `curl`, `unzip`.
2. Sets `JAVA_HOME` to `/usr/lib/jvm/java-11-openjdk-amd64` (required for PySpark inside Airflow tasks).
3. Installs all Python packages from `requirements.txt`.
4. Mounts `dags/`, `scripts/`, `jars/`, and `init_admin.sh` at runtime via volumes.

Used by: `airflow-init`, `airflow-webserver`, `airflow-scheduler`.

### `Dockerfile.streaming` — Spark Streaming Image

Built on top of `apache/spark:3.5.0`. This image:

1. Sets `SPARK_HOME=/opt/spark` and adds it to `PATH`.
2. Copies all JAR connectors from `jars/` into `$SPARK_HOME/jars/`.
3. Copies `spark_streaming_job.py` into `/app/`.
4. Installs `prometheus_client` via `pip`.
5. Launches the job automatically via `spark-submit`, passing the Kafka and SQL-Kafka JARs explicitly.

**Default CMD:**
```bash
/opt/spark/bin/spark-submit \
  --jars /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.0.jar,\
         /opt/spark/jars/kafka-clients-3.5.1.jar \
  /app/spark_streaming_job.py
```

---

## 7. Data Flow

### Ingestion Flow (every 30 minutes)

```
IMDb Top 250 page (HTTPS)
        │
        ▼
scraper.py  →  List[dict] (250 movies)
        │
        ├──▶  db_writer.py  →  PostgreSQL (imdb_movies table)
        │
        ├──▶  kafka_producer.py  →  Kafka topic: imdb_movies_stream
        │
        └──▶  metrics.py  →  Pushgateway (imdb_scraped_records_total)
```

### Streaming Flow (always-on)

```
Kafka topic: imdb_movies_stream
        │
        ▼
Spark Structured Streaming (spark_streaming_job.py)
        │  Parse JSON → add decade column → sort by rating
        │
        ├──▶  Valid records  →  Elasticsearch index: imdb_stream
        └──▶  Invalid records  →  logged to stdout
        │
        └──▶  Prometheus Pushgateway
                 (valid_rows_processed, invalid_rows_processed)
```

### Batch Flow (daily at midnight)

```
PostgreSQL (imdb_movies)
        │
        ▼
Spark Batch Job (spark_batch_process_dag)
        │  Read JDBC → add decade column
        │
        ├──▶  Data Quality Checks (6 rules)
        │
        ├──▶  Elasticsearch index: imdb_batch
        │
        └──▶  Prometheus Pushgateway
                 (spark_batch_success, stream_valid_rows_total)
```

---

## 8. Pipeline Components

### 8.1 Web Scraper — `scripts/scraper.py`

**Function:** `scrape_imdb_top_250() -> List[dict]`

Fetches the IMDB Top 250 chart by making an HTTPS GET request to `https://www.imdb.com/chart/top/` with browser-mimicking headers to avoid bot detection. It parses the embedded `__NEXT_DATA__` JSON blob inside the page's `<script>` tag using `lxml` XPath.

**Extracted fields per movie:**

| Field | Type | Source path |
|---|---|---|
| `title` | `str` | `titleText.text` |
| `image` | `str` | `primaryImage.url` |
| `year` | `int` | `releaseYear.year` |
| `rating` | `float` | `ratingsSummary.aggregateRating` |
| `vote_count` | `int` | `ratingsSummary.voteCount` |
| `plot` | `str` | `plot.plotText.plainText` |

**Returns:** A Python list of 250 dictionaries (one per movie).

---

### 8.2 Kafka Producer — `scripts/kafka_producer.py`

**Function:** `publish_to_kafka(data: List[dict], topic: str = 'imdb_movies_stream')`

Connects to the Kafka broker at `kafka:9092` and serialises each movie dictionary to a UTF-8 JSON byte string before sending it as a Kafka message. Calls `producer.flush()` after all records are sent to guarantee delivery.

**Key parameters:**

| Parameter | Value |
|---|---|
| Bootstrap servers | `kafka:9092` |
| Topic | `imdb_movies_stream` |
| Serialiser | `json.dumps(...).encode('utf-8')` |

---

### 8.3 PostgreSQL Writer — `scripts/db_writer.py`

**Function:** `write_to_postgres(data: List[dict])`

Connects to PostgreSQL using `psycopg2` and performs a **full refresh** on each invocation:

1. Creates the `imdb_movies` table if it does not exist.
2. Deletes all existing rows (`DELETE FROM imdb_movies`).
3. Inserts all 250 new records in a loop.

**Database connection:**

| Parameter | Value |
|---|---|
| Host | `postgres` |
| Database | `imdb` |
| User | `postgres` |
| Password | `postgres` |

**Table schema:**

```sql
CREATE TABLE IF NOT EXISTS imdb_movies (
    title      TEXT,
    image      TEXT,
    year       INT,
    rating     FLOAT,
    vote_count INT,
    plot       TEXT
);
```

---

### 8.4 Metrics Pusher — `scripts/metrics.py`

**Function:** `push_scrape_metrics(record_count: int)`

Creates an isolated `CollectorRegistry`, defines a single Prometheus `Gauge` named `imdb_scraped_records_total`, sets its value to the number of scraped records, and pushes it to the Pushgateway at `pushgateway:9091` under the job label `imdb_scraper`.

---

## 9. Apache Airflow DAGs

Airflow uses a **LocalExecutor** backed by the PostgreSQL database. The admin user is created automatically at startup by `init_admin.sh`:

```
Username: admin
Password: admin
Role:     Admin
```

### 9.1 Scraping DAG — `dags/scrape_imdb_data_dag.py`

**DAG ID:** `scrape_imdb_data_dag`  
**Schedule:** `*/30 * * * *` (every 30 minutes)  
**Start Date:** 2024-01-01  
**Catchup:** Disabled  
**Retries:** 1

#### Task Graph

```
scrape_movies_task
       │
       ├──▶  save_to_postgres_task
       │
       └──▶  publish_to_kafka_task
                      │
                      ▼
             push_scrape_metrics_task
```

#### Task Details

| Task ID | Callable | Description |
|---|---|---|
| `scrape_movies_task` | `scrape_task()` | Calls `scrape_imdb_top_250()`, saves result to `/opt/airflow/data/top_250.json` and pushes via XCom. |
| `save_to_postgres_task` | `save_to_postgres_task()` | Pulls XCom from scrape task, calls `write_to_postgres()`. |
| `publish_to_kafka_task` | `send_to_kafka_task()` | Pulls XCom from scrape task, calls `publish_to_kafka()`. |
| `push_scrape_metrics_task` | `push_metrics_task()` | Pulls XCom from scrape task, calls `push_scrape_metrics(len(data))`. |

> **Note:** `save_to_postgres_task` and `publish_to_kafka_task` run **in parallel** (both depend on `scrape_movies_task`). `push_scrape_metrics_task` runs after both complete.

---

### 9.2 Batch Processing DAG — `dags/spark_batch_process_dag.py`

**DAG ID:** `spark_batch_process_dag`  
**Schedule:** `@daily` (midnight UTC)  
**Start Date:** 2024-01-01  
**Catchup:** Disabled

#### Task Graph

```
consume_from_source_task
         │
         ▼
transform_with_pyspark_task
         │
         ▼
run_data_quality_checks_task
         │
         ▼
write_to_elasticsearch_task
         │
         ▼
push_metrics_to_prometheus
```

#### Task Details

| Task ID | Callable | Description |
|---|---|---|
| `consume_from_source_task` | `read_from_postgres()` | Reads `imdb_movies` from PostgreSQL via JDBC, writes Parquet to `/tmp/imdb_batch_data.parquet`. |
| `transform_with_pyspark_task` | `transform_data()` | Reads Parquet, adds a `decade` column (year rounded down to nearest 10), writes to `/tmp/imdb_transformed.parquet`. |
| `run_data_quality_checks_task` | `run_quality_checks()` | Runs 6 validation rules (see [§13 Data Quality](#13-data-quality-checks)). Raises `ValueError` on failure, halting the DAG. |
| `write_to_elasticsearch_task` | `write_to_elasticsearch()` | Reads Parquet, converts rows to JSON, and indexes into `imdb_batch` in Elasticsearch. |
| `push_metrics_to_prometheus` | `push_metrics()` | Pushes `spark_batch_success=1` and `stream_valid_rows_total` (count from `imdb_stream` ES index) to Pushgateway. |

**Intermediate storage:** `/tmp/` on the Airflow container (ephemeral, cleared between runs).

---

## 10. Spark Streaming Job — `spark_streaming_job.py`

This is a long-running **Spark Structured Streaming** application launched by the `streaming_job` Docker service. It is always running as long as the container is up.

### Session Configuration

| Config Key | Value |
|---|---|
| App Name | `SparkStructuredStreaming` |
| `spark.es.nodes` | `elasticsearch:9200` |
| `spark.es.resource` | `imdb_stream/_doc` |

### Input

Reads from Kafka topic `imdb_movies_stream` at `kafka:9092`. Each message value is a UTF-8 JSON string.

### Schema

```
root
 |-- title:      string
 |-- image:      string
 |-- year:       integer
 |-- rating:     float
 |-- vote_count: integer
 |-- plot:       string
```

### Per-Batch Processing (`process_batch`)

For every micro-batch received:

1. **Null handling:** Fills missing `rating` with `0.0` and missing `title` with `"Unknown"`.
2. **Enrichment:** Adds a `decade` column: `(year / 10) * 10`.
3. **Sorting:** Orders rows by `rating` descending.
4. **Validation split:**
   - **Valid rows:** `title` not null/empty, `year` in [1900–2025], `rating` in [1–10], `vote_count` ≥ 0, `plot` not null/empty, `image` not null/empty.
   - **Invalid rows:** everything else (using `exceptAll`).
5. **Metrics:** Increments `valid_rows_processed` and `invalid_rows_processed` Prometheus counters, then pushes to Pushgateway.
6. **Write valid rows:** Appends to Elasticsearch index `imdb_stream/_doc` using the `elasticsearch-spark` connector.
7. **Logs invalid rows** to stdout if any exist.

### Output Mode

`append` — each micro-batch is written independently.

---

## 11. Monitoring & Observability

### 11.1 Prometheus

Configuration file: `prometheus/prometheus.yml`

```yaml
global:
  scrape_interval: 15s

scrape_configs:
  - job_name: 'elasticsearch'
    static_configs:
      - targets: ['elasticsearch-exporter:9114']

  - job_name: 'pushgateway'
    static_configs:
      - targets: ['pushgateway:9091']
```

Prometheus scrapes:
- **`elasticsearch-exporter:9114`** — standard Elasticsearch cluster metrics (heap, docs, indices, etc.).
- **`pushgateway:9091`** — custom application metrics pushed by Airflow DAG tasks and the Spark Streaming job.

### 11.2 Grafana

- Accessible at [http://localhost:3000](http://localhost:3000)
- Default credentials: `admin / admin` (Grafana default)
- Data source: Prometheus at `http://prometheus:9090`
- Persistent dashboards stored in the `grafana_data` Docker volume.

### 11.3 Prometheus Metrics Reference

| Metric Name | Type | Job Label | Description |
|---|---|---|---|
| `imdb_scraped_records_total` | Gauge | `imdb_scraper` | Number of IMDb records scraped per run. |
| `valid_rows_processed` | Counter | `spark_stream_job` | Cumulative valid rows processed by the streaming job. |
| `invalid_rows_processed` | Counter | `spark_stream_job` | Cumulative invalid rows rejected by the streaming job. |
| `spark_batch_success` | Gauge | `batch_and_stream_metrics_collector` | Set to `1` on successful batch DAG completion. |
| `stream_valid_rows_total` | Gauge | `batch_and_stream_metrics_collector` | Total document count in `imdb_stream` ES index. |

---

## 12. Data Schema

The canonical movie record used throughout the entire pipeline:

| Field | Type | Description | Validation Range |
|---|---|---|---|
| `title` | `string` | Movie title | Not null, not empty |
| `image` | `string` | Poster image URL | Not null, must start with `http` |
| `year` | `integer` | Release year | 1900 – 2025 |
| `rating` | `float` | IMDb aggregate rating | 1.0 – 10.0 |
| `vote_count` | `integer` | Number of user votes | ≥ 0 |
| `plot` | `string` | Short plot summary | Not null, not empty, ≥ 10 characters |
| `decade` | `integer` | Derived field: decade of release | Added by Spark transforms |

---

## 13. Data Quality Checks

The batch DAG (`run_data_quality_checks_task`) enforces 6 rules. If any rule fails, the task raises a `ValueError` and the rest of the DAG is halted.

| # | Field | Rule | Error Message |
|---|---|---|---|
| 1 | `title` | Must not be null or empty string | `"N rows have null or empty titles."` |
| 2 | `rating` | Must not be null; must be in range [0, 10] | `"N rows have invalid ratings."` |
| 3 | `year` | Must not be null; must be in range [1900, 2025] | `"N rows have invalid years."` |
| 4 | `vote_count` | Must not be null; must be ≥ 0 | `"N rows have invalid vote counts."` |
| 5 | `image` | If not null, must begin with `http` | `"N rows have invalid image URLs."` |
| 6 | `plot` | If not null, must be ≥ 10 characters long | `"N rows have very short plot descriptions."` |

The streaming job applies a subset of these same rules inline during micro-batch processing.

---

## 14. JAR Dependencies

All JARs are stored in the `jars/` directory and mounted into both the Airflow containers and the Spark Streaming container.

| JAR File | Purpose |
|---|---|
| `spark-sql-kafka-0-10_2.12-3.5.0.jar` | Spark ↔ Kafka integration (Structured Streaming source) |
| `kafka-clients-3.5.1.jar` | Low-level Kafka client library (required by the above) |
| `spark-token-provider-kafka-0-10_2.12-3.5.0.jar` | Kafka token provider for Spark |
| `commons-pool2-2.11.1.jar` | Apache Commons Pool (Kafka dependency) |
| `elasticsearch-spark-30_2.12-7.15.2.jar` | Elasticsearch connector for Spark (ES-Hadoop) |
| `postgresql-42.7.1.jar` | PostgreSQL JDBC driver (used by Spark JDBC reads) |

---

## 15. Python Dependencies

Defined in `requirements.txt` and installed inside the Airflow image:

| Package | Purpose |
|---|---|
| `requests` | HTTP requests for web scraping |
| `lxml` | HTML/XML parsing for IMDb page |
| `boto3` | AWS SDK (available for future S3 integration) |
| `psycopg2-binary` | PostgreSQL adapter for Python |
| `pyspark` | PySpark for Spark jobs run inside Airflow |
| `python-dotenv` | Load environment variables from `.env` file |
| `kafka-python` | Kafka producer/consumer client |
| `great_expectations` | Data quality framework (available for future use) |
| `prometheus-client` | Prometheus metrics library for push to gateway |

Additionally, `prometheus_client` is installed inside the Spark Streaming image (`Dockerfile.streaming`).

---

## 16. Environment Variables

Stored in `.env` (not committed to source control). The file is loaded by the `airflow-webserver` service via `env_file: - .env`.

The Airflow services also use the following environment variables set directly in `docker-compose.yml`:

| Variable | Value | Description |
|---|---|---|
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` | Use local process executor |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | `postgresql+psycopg2://postgres:postgres@postgres:5432/imdb` | Airflow metadata database |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | `super_secret_key_123` | Flask session secret key |
| `AIRFLOW__CORE__FERNET_KEY` | *(empty)* | Encryption key for stored connections |
| `KAFKA_ZOOKEEPER_CONNECT` | `zookeeper:2181` | Kafka ↔ Zookeeper connection |
| `KAFKA_ADVERTISED_LISTENERS` | `PLAINTEXT://kafka:9092` | Kafka listener advertisement |
| `ES_JAVA_OPTS` | `-Xms512m -Xmx512m` | Elasticsearch JVM heap size |
| `ELASTICSEARCH_HOSTS` | `http://elasticsearch:9200` | Kibana ↔ Elasticsearch URL |

---

## 17. Port Reference

| Port | Service | Description |
|---|---|---|
| `5432` | PostgreSQL | Relational database |
| `2181` | Zookeeper | Kafka coordination |
| `9092` | Kafka | Message broker |
| `8081` | Kafka UI | Web UI for Kafka inspection |
| `9200` | Elasticsearch | Search engine REST API |
| `5601` | Kibana | Elasticsearch visualisation UI |
| `9090` | Prometheus | Metrics scraping & query |
| `9091` | Pushgateway | Metrics push endpoint |
| `9114` | ES Exporter | Elasticsearch Prometheus exporter |
| `3000` | Grafana | Metrics dashboarding UI |
| `8080` | Airflow Webserver | Pipeline orchestration UI |

---

## 18. Running the Project

### Prerequisites

- Docker Engine ≥ 20.x
- Docker Compose ≥ 1.29 (or `docker compose` v2)
- At least **8 GB RAM** allocated to Docker (Elasticsearch + Spark are memory-intensive)

### Start All Services

```bash
docker-compose up --build -d
```

This will:
1. Build the custom Airflow image (`Dockerfile`).
2. Build the custom Spark Streaming image (`Dockerfile.streaming`).
3. Start all infrastructure services (PostgreSQL, Kafka, Zookeeper, Elasticsearch, Kibana).
4. Initialise the Airflow metadata database (`airflow db init`).
5. Create the Airflow admin user via `init_admin.sh`.
6. Start the Airflow webserver and scheduler.
7. Launch the always-on Spark Streaming job.

### Access the UIs

| UI | URL | Default Credentials |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` |
| Kafka UI | http://localhost:8081 | — |
| Kibana | http://localhost:5601 | — |
| Grafana | http://localhost:3000 | `admin` / `admin` |
| Prometheus | http://localhost:9090 | — |

### Stop All Services

```bash
docker-compose down
```

To also remove all persistent volumes (full reset):

```bash
docker-compose down -v
```

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f airflow-scheduler
docker-compose logs -f streaming_job
```

### Trigger a DAG Manually

Via the Airflow UI at http://localhost:8080, or via CLI:

```bash
docker exec airflow_web airflow dags trigger scrape_imdb_data_dag
docker exec airflow_web airflow dags trigger spark_batch_process_dag
```

---

## 19. Known Limitations & Notes

1. **IMDb scraping:** The scraper relies on the `__NEXT_DATA__` JSON blob embedded in the IMDb page. If IMDb changes its front-end structure, the XPath selector or JSON path will need to be updated.

2. **No deduplication in Kafka:** Each 30-minute scrape pushes all 250 records to Kafka unconditionally. The streaming job may process duplicate records across runs. Deduplication logic (e.g., by `title` + `year`) is not currently implemented.

3. **PostgreSQL full refresh:** `db_writer.py` deletes all rows before every insert. This avoids duplicates but means there is a brief window during each scrape cycle where the table is empty.

4. **Spark inside Airflow:** The batch DAG creates Spark sessions directly inside Airflow Python operators. This requires Spark/Java to be installed in the Airflow image (handled by `Dockerfile`) and may be resource-intensive on the host machine.

5. **Elasticsearch connector version mismatch:** The `elasticsearch-spark-30_2.12-7.15.2.jar` connector was built for Spark 3.0.x but is used with Spark 3.5.0. This is generally backward-compatible but may produce warnings.

6. **Security:** Database credentials (`postgres/postgres`), the Airflow secret key (`super_secret_key_123`), and the admin password (`admin`) are hardcoded for development convenience. These must be rotated and stored in secrets management (e.g., Vault, AWS Secrets Manager) before any production deployment.

7. **Intermediate Parquet files in `/tmp/`:** The batch DAG writes Parquet files to `/tmp/` inside the Airflow container. These are ephemeral and will be lost if the container restarts between DAG tasks.

8. **`great_expectations` installed but not used:** The package is listed in `requirements.txt` but not currently integrated into any pipeline step. It is available for future data contract enforcement.

9. **`boto3` installed but not used:** Listed in `requirements.txt` for potential future S3 archival or data lake integration.

---

*End of documentation.*
