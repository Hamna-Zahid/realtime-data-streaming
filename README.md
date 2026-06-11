# Realtime Data Streaming — End-to-End Data Engineering Pipeline

An end-to-end, fully containerized data engineering pipeline that ingests synthetic user data, streams it in real time, processes it with distributed compute, and persists it to a durable NoSQL store. The project demonstrates how the modern data stack — **Airflow, Kafka, Spark, Cassandra, and Docker** — fits together to move data from source to storage reliably and at scale.

---

## Overview

The pipeline continuously generates random user profiles from the [`randomuser.me`](https://randomuser.me/) API and carries each record through the full journey:

1. **Apache Airflow** orchestrates the ingestion DAG and pulls fresh records from the API.
2. The records are published to **Apache Kafka**, coordinated by **Apache Zookeeper**, for real-time streaming.
3. **Schema Registry** and **Confluent Control Center** manage message schemas and provide live monitoring of the Kafka topics.
4. **Apache Spark** (master + worker) consumes the Kafka stream, parses and structures the data, and writes it out.
5. **Apache Cassandra** stores the processed records for durable, query-ready persistence.
6. **PostgreSQL** backs Airflow's metadata.

Every component runs in its own **Docker** container, so the entire stack spins up with a single command.

## System Architecture

![System Architecture](Data%20engineering%20architecture.png)

## Tech Stack

| Layer | Technology | Role |
|-------|-----------|------|
| Data Source | `randomuser.me` API | Generates synthetic user profiles |
| Orchestration | Apache Airflow | Schedules and runs the ingestion DAG |
| Metadata DB | PostgreSQL | Stores Airflow metadata |
| Streaming | Apache Kafka + Zookeeper | Real-time message transport |
| Stream Tooling | Schema Registry + Control Center | Schema management & monitoring |
| Processing | Apache Spark | Distributed stream processing |
| Storage | Apache Cassandra | Durable storage of processed data |
| Infrastructure | Docker + Docker Compose | Containerization & deployment |

## Data Flow

```
randomuser.me API
        │
        ▼
  Airflow DAG  ──────►  Kafka topic: users_created
 (kafka-stream.py)            │
                             ▼
                    Spark Structured Streaming
                       (spark_stream.py)
                             │
                             ▼
                   Cassandra: spark_streams.created_users
```

## Project Structure

```
.
├── dags/
│   └── kafka-stream.py        # Airflow DAG: fetches API data and produces to Kafka
├── script/
│   └── entrypoint.sh          # Airflow container bootstrap (init DB, create admin user)
├── spark_stream.py            # Spark consumer: reads Kafka, writes to Cassandra
├── docker-compose.yml         # Defines all services
├── requirements.txt           # Python dependencies
└── Data engineering architecture.png
```

## Getting Started

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and Docker Compose
- Python 3.9+ (to run the Spark job locally)
- At least ~8 GB of memory available to Docker (the stack runs many services)

### 1. Clone the repository

```bash
git clone https://github.com/Hamna-Zahid/realtime-data-streaming.git
cd realtime-data-streaming
```

### 2. Start the stack

```bash
docker-compose up -d
```

Once the containers are healthy, the following UIs are available:

| Service | URL |
|---------|-----|
| Airflow Webserver | http://localhost:8080 (user: `admin`, pass: `admin`) |
| Confluent Control Center | http://localhost:9021 |
| Spark Master | http://localhost:9090 |

### 3. Trigger ingestion

In the Airflow UI, enable and trigger the **`user_automation`** DAG. It will fetch records from the API and produce them to the `users_created` Kafka topic for ~1 minute per run.

### 4. Run the Spark streaming job

```bash
pip install -r requirements.txt

spark-submit \
  --packages com.datastax.spark:spark-cassandra-connector_2.13:3.4.1,org.apache.spark:spark-sql-kafka-0-10_2.13:3.4.1 \
  spark_stream.py
```

The job creates the `spark_streams` keyspace and `created_users` table in Cassandra, then streams Kafka messages into it.

### 5. Verify the data

```bash
docker exec -it cassandra cqlsh -u cassandra -p cassandra
```

```sql
SELECT * FROM spark_streams.created_users;
```

### Tear down

```bash
docker-compose down
```

## What This Project Demonstrates

- Orchestrating a data workflow with **Airflow** and persisting metadata in **PostgreSQL**.
- Building a **real-time streaming** layer with **Kafka** and **Zookeeper**.
- Managing message schemas and monitoring streams with **Schema Registry** and **Control Center**.
- Performing **distributed stream processing** with **Spark** Structured Streaming.
- Storing structured and semi-structured data in **Cassandra**.
- Containerizing an entire multi-service data platform with **Docker** for portable, reproducible deployments.

## Acknowledgements

This project is based on the excellent tutorial by [Yusuf Ganiyu](https://www.linkedin.com/in/yusuf-ganiyu-b90140107/).
Follow along with the [YouTube walkthrough](https://www.youtube.com/watch?v=GqAcTrqKcrY) to build it yourself.
