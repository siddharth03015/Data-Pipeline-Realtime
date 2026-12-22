# Beginner Real-Time Data Pipeline With Docker

This project is a small, beginner-friendly real-time analytics pipeline.

It shows how data can move through a common streaming architecture:

```text
Python Producer
    -> Kafka Topic
    -> Spark Structured Streaming
    -> PostgreSQL
    -> Airflow orchestration
```

The goal is learning, not enterprise complexity. There is no Kubernetes, Terraform, cloud deployment, Redis, MinIO, Prometheus, Grafana, dbt, Hadoop cluster, or Flink.

## Tech Stack

- Python 3.11
- Apache Kafka
- Apache Spark Structured Streaming
- PostgreSQL
- Apache Airflow
- Docker Compose

## Project Structure

```text
realtime-pipeline/
├── docker-compose.yml
├── .env.example
├── .env
├── requirements.txt
├── README.md
├── producer/
│   ├── Dockerfile
│   └── producer.py
├── spark/
│   ├── Dockerfile
│   └── spark_consumer.py
├── airflow/
│   └── dags/
│       └── pipeline_dag.py
└── postgres/
    └── init.sql
```

## Architecture

```text
Airflow
  checks service readiness
  creates/verifies the Kafka topic
  starts producer and Spark containers
  verifies PostgreSQL rows are increasing

Python Producer
    fetches fake API data every 5 seconds
    sends JSON events to Kafka

Kafka
    stores events in transaction-events topic

Spark Structured Streaming
    reads events from Kafka
    parses JSON
    validates required fields
    adds processed_timestamp
    writes clean rows to PostgreSQL

PostgreSQL
    stores final analytics data in analytics_events
```

## Docker Networking In Simple Words

All containers run in the same Docker Compose network.

Containers talk to each other using service names, not `localhost`.

Examples:

```text
producer -> kafka:9092
spark -> kafka:9092
spark -> postgres:5432
kafka -> zookeeper:2181
```

From your host machine, you can use exposed localhost ports:

```text
Kafka: localhost:9092
PostgreSQL: localhost:5432
Airflow UI: http://localhost:8080
```

## Kafka Concepts Used Here

### Topic

A Kafka topic is a named stream of messages.

This project uses one topic:

```text
transaction-events
```

The producer writes messages to this topic. Spark reads messages from this topic.

### Partition

A partition is like a lane inside a topic.

This project uses one partition:

```text
--partitions 1
```

One partition keeps the project simple and makes message order easier to understand.

### Consumer Group

A consumer group is a named group of consumers reading from Kafka.

Spark acts as a Kafka consumer. Kafka uses consumer group information to track what has already been read.

## Files Explained

### `docker-compose.yml`

Defines all containers:

- `zookeeper`
- `kafka`
- `kafka-topic-init`
- `postgres`
- `producer`
- `spark`
- `airflow`

It also defines persistent Docker volumes for PostgreSQL data, Spark Ivy cache, and Spark checkpoints.

### `.env.example` and `.env`

Copy `.env.example` to `.env` if `.env` does not exist yet:

```bash
cp .env.example .env
```

Stores simple configuration values:

```text
POSTGRES_DB=analytics
POSTGRES_USER=analytics_user
POSTGRES_PASSWORD=analytics_password
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
KAFKA_BOOTSTRAP_SERVERS=kafka:9092
KAFKA_TOPIC=transaction-events
API_URL=https://dummyjson.com/carts/1
FETCH_INTERVAL_SECONDS=5
AIRFLOW_UID=50000
AIRFLOW_PORT=8080
AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=admin
AIRFLOW_SECRET_KEY=local-dev-airflow-secret-key
```

### `requirements.txt`

Python dependencies for the producer:

- `kafka-python`
- `requests`

### `producer/producer.py`

Fetches API data from:

```text
https://dummyjson.com/carts/1
```

Every 5 seconds, it creates a simple event like:

```json
{
  "source_event_id": 1,
  "user_id": 1,
  "total": 13037.88,
  "discounted_total": 11510.81,
  "total_products": 4,
  "total_quantity": 12,
  "source_url": "https://dummyjson.com/carts/1",
  "fetched_at": "2026-05-13T13:00:00+00:00"
}
```

Then it sends the event to Kafka topic `transaction-events`.

It also includes:

- simple logging
- API error handling
- Kafka retry logic

### `producer/Dockerfile`

Builds the producer container with Python 3.11.

### `spark/spark_consumer.py`

Reads the Kafka stream using Spark Structured Streaming.

It validates:

- `source_event_id` is not null
- `total` is not null
- `total` is positive or zero
- `discounted_total` is positive or zero when present
- `total_products` is positive or zero when present
- `total_quantity` is positive or zero when present

It transforms the data by adding:

```text
processed_timestamp
```

Then it writes cleaned rows to PostgreSQL table `analytics_events`.

### `spark/Dockerfile`

Builds the Spark container from the official Spark image.

It installs:

```text
psycopg2-binary
```

Spark uses this package to write rows into PostgreSQL from each streaming batch.

### `postgres/init.sql`

Creates the final analytics table:

```text
analytics_events
```

This table stores cleaned data written by Spark.

### `airflow/dags/pipeline_dag.py`

Defines one Airflow DAG:

```text
realtime_pipeline_dag
```

The DAG has these tasks:

```text
check_postgres_ready
check_kafka_ready
create_kafka_topic
start_producer
start_spark_stream
verify_rows_are_increasing
```

Task order:

```text
[check_postgres_ready, check_kafka_ready]
  -> create_kafka_topic
  -> start_producer
  -> start_spark_stream
  -> verify_rows_are_increasing
```

The final verification task queries PostgreSQL and confirms that `analytics_events` has more rows after the producer and Spark stream start.

Airflow starts existing Docker containers using the Docker socket mounted at:

```text
/var/run/docker.sock
```

This is simple for local learning. It is not the same as a hardened production Airflow deployment.

## Step-By-Step Setup

Run all commands from the project folder (the directory containing `docker-compose.yml`):

```bash
cd <path-to-project>/DE_realtime-pipeline-main
```

If `.env` does not exist yet, create it from `.env.example`:

```bash
cp .env.example .env
```

### 1. Build Images

```bash
docker compose build
```

Why: builds the custom producer and Spark images.

What it solves: Docker knows how to run your Python producer and Spark consumer.

How components communicate: no runtime communication yet; this only prepares images.

How to verify:

```bash
docker compose images
```

### 2. Start Infrastructure

```bash
docker compose up -d zookeeper kafka kafka-topic-init postgres
```

Why: Kafka and PostgreSQL must be running before producer and Spark.

What it solves: creates the streaming topic and database table.

How components communicate:

```text
kafka -> zookeeper:2181
kafka-topic-init -> kafka:9092
postgres initializes from postgres/init.sql
```

How to verify:

```bash
docker compose ps
```

### 3. Verify Kafka Topic

```bash
docker exec realtime-kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic transaction-events
```

Expected result includes:

```text
PartitionCount: 1
ReplicationFactor: 1
```

### 4. Verify PostgreSQL Table

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c '\dt'
```

Expected table:

```text
analytics_events
```

### 5. Start Producer

```bash
docker compose up -d producer
```

Why: starts fetching fake API data and publishing it to Kafka.

What it solves: gives the pipeline a live stream of events.

How components communicate:

```text
producer -> kafka:9092 -> transaction-events
```

How to verify:

```bash
docker compose logs -f producer
```

You should see logs saying events were sent to Kafka.

### 6. Read One Kafka Message

```bash
docker exec realtime-kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic transaction-events \
  --group readme-check-$(date +%s) \
  --max-messages 1 \
  --timeout-ms 15000
```

Expected result: one JSON event from the producer.

### 7. Start Spark

```bash
docker compose up -d spark
```

Why: Spark reads Kafka events and writes clean rows to PostgreSQL.

What it solves: turns raw streaming messages into queryable analytics data.

How components communicate:

```text
spark -> kafka:9092
spark -> postgres:5432
```

How to verify:

```bash
docker compose logs -f spark
```

Look for logs like:

```text
Batch 1 wrote 1 rows to PostgreSQL
```

### 8. Verify PostgreSQL Data

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c "SELECT COUNT(*) AS stored_events FROM analytics_events;"
```

Important: `COUNT(*)` returns one result row. The actual number is the value under `stored_events`.

View latest records:

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c "SELECT id, source_event_id, user_id, total, processed_timestamp FROM analytics_events ORDER BY id DESC LIMIT 10;"
```

### 9. Start Airflow

```bash
docker compose up -d airflow
```

For an Airflow-driven demo, producer and Spark should exist but be stopped before you trigger the DAG:

```bash
docker compose create producer spark
docker compose stop producer spark
```

Why: the DAG starts existing Docker containers named `realtime-producer` and `realtime-spark`. If those containers were removed with `docker compose down`, recreate them first with `docker compose create producer spark`.

Open:

```text
http://localhost:8080
```

Login:

```text
Username: admin
Password: admin
```

Find this DAG:

```text
realtime_pipeline_dag
```

Trigger it manually.

The DAG checks:

```text
PostgreSQL is reachable
Kafka is ready
Kafka topic exists
```

Then it starts:

```text
realtime-producer
realtime-spark
```

Finally, it verifies that PostgreSQL row counts are increasing.

## Setup In One Go

### 1. Build And Start In One Go

```bash
docker compose up -d --build
```

### 2. If Kafka/Zookeeper races again, use the staged start:

```bash 
docker compose up -d zookeeper postgres airflow 
docker compose up -d kafka
docker compose up -d kafka-topic-init producer spark
```

### 3. Show Containers Running

```bash
docker compose ps
```

### 4. Show Producer Sending Events

```bash
docker logs realtime-producer --tail 20
```

### 5. Show Spark Writing Rows

```bash 
docker logs realtime-spark --tail 20
```

### 6. Show Row Count Increasing Live

```bash
docker exec realtime-postgres psql -U analytics_user -d analytics -c "select count(*) as total_rows, max(processed_timestamp) as latest_processed from analytics_events;"
```

### 7. For a nicer live watch in your terminal

```bash

while true; do
  docker exec realtime-postgres psql -U analytics_user -d analytics -c "select count(*) as total_rows, max(processed_timestamp) as latest_processed from analytics_events;"
  sleep 5
done
```

### 8. Show Recent Inserted Rows

```bash
docker exec realtime-postgres psql -U analytics_user -d analytics -c "select processed_timestamp, source_event_id, total, discounted_total from analytics_events order by processed_timestamp desc limit 10;"
```


## Common Commands

### Start Everything

```bash
docker compose up -d
```

### Stop Everything

```bash
docker compose down
```

### Stop Producer And Spark Only

```bash
docker compose stop producer spark
```

Use this before an Airflow demo when you want the DAG to start the stream.

### Start Producer And Spark Only

```bash
docker compose up -d producer spark
```

### Create Producer And Spark Without Starting Them

```bash
docker compose create producer spark
```

Use this if Airflow fails with `Could not start realtime-producer` or `404 Not Found` after the containers were removed. Airflow can start existing stopped containers, but it cannot start containers that do not exist.

### Check Running Containers

```bash
docker compose ps
```

### Check Producer Logs

```bash
docker compose logs -f producer
```

### Check Spark Logs

```bash
docker compose logs -f spark
```

### Check Airflow Logs

```bash
docker compose logs -f airflow
```

### Check Kafka Topic

```bash
docker exec realtime-kafka kafka-topics \
  --bootstrap-server kafka:9092 \
  --describe \
  --topic transaction-events
```

### Manually Send A Kafka Test Message

```bash
docker exec realtime-kafka bash -c "printf '%s\n' '{\"source_event_id\":99,\"user_id\":1,\"total\":25.50,\"discounted_total\":20.00,\"total_products\":2,\"total_quantity\":3}' | kafka-console-producer --bootstrap-server kafka:9092 --topic transaction-events"
```

### Read Kafka Messages

```bash
docker exec realtime-kafka kafka-console-consumer \
  --bootstrap-server kafka:9092 \
  --topic transaction-events \
  --from-beginning \
  --max-messages 5 \
  --timeout-ms 15000
```

### Query PostgreSQL

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c "SELECT COUNT(*) FROM analytics_events;"
```

### Clear PostgreSQL Table For A Fresh Demo

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c "TRUNCATE TABLE analytics_events RESTART IDENTITY;"
```

## Troubleshooting

### Docker Command Not Found

Install Docker Desktop for Apple Silicon:

```bash
brew install --cask docker
open -a Docker
```

Then verify:

```bash
docker --version
docker compose version
```

### Airflow Invalid Login

Reset the admin password:

```bash
docker exec realtime-airflow airflow users reset-password --username admin --password admin
```

Then log in again with:

```text
admin / admin
```

If the browser still rejects it, use a private window or clear the old Airflow session cookie.

### `COUNT(*)` Shows `(1 row)`

That is normal.

Example:

```text
 count
-------
    13
(1 row)
```

This means the table has 13 records. `(1 row)` only means the count query returned one summary row.

### PostgreSQL Has Too Many Rows

The producer sends data every 5 seconds, so the table grows while Spark is running.

For a fresh demo:

```bash
docker exec realtime-postgres psql \
  -U analytics_user \
  -d analytics \
  -c "TRUNCATE TABLE analytics_events RESTART IDENTITY;"
```

### Stop The Stream Temporarily

```bash
docker compose stop producer spark
```

### Airflow DAG Cannot Start Producer Or Spark

If Airflow shows an error like:

```text
Could not start realtime-producer. Docker response: HTTP/1.1 404 Not Found
```

the producer or Spark container does not exist. Recreate them without starting them:

```bash
docker compose create producer spark
```

Then trigger `realtime_pipeline_dag` again.

If Docker says:

```text
no configuration file provided: not found
```

run Docker Compose commands from the folder containing `docker-compose.yml`:

```bash
cd <path-to-project>/DE_realtime-pipeline-main
```

## Learning Summary

This project teaches the core idea of real-time data engineering:

```text
Event source -> message broker -> stream processor -> analytics database -> orchestrator
```

In this project:

```text
Event source: Python producer calling dummyjson.com
Message broker: Kafka
Stream processor: Spark Structured Streaming
Analytics database: PostgreSQL
Orchestrator: Airflow
```

The implementation is intentionally simple so you can understand each component before adding more advanced tools later.
