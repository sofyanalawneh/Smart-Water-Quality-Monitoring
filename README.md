# Smart Water Quality Monitoring System

A Big Data Engineering project that simulates real-time water quality monitoring using Apache Kafka, Apache Spark, MongoDB, and data analytics.

The system uses a synthetic dataset of 10,000 water quality readings from five sensors. The Kafka Producer replays these readings at a configurable rate to simulate a continuous sensor data stream.

## Technologies

- Python 3.12
- Apache Kafka 3.9.1
- MongoDB 8.0
- Docker Desktop and Docker Compose
- Apache Spark Structured Streaming *(integration in progress)*
- Spark SQL and Count-Min Sketch *(integration in progress)*

## Project Structure

```text
Smart-Water-Quality-Monitoring/
├── data/
│   └── water_quality_10000.csv
├── producer/
│   └── kafka_producer.py
├── streaming/
│   └── spark_streaming.py
├── analytics/
│   ├── spark_sql.py
│   └── count_min_sketch.py
├── database/
│   └── mongodb_storage.py
├── dashboard/
│   └── app.py
├── docker-compose.yml
├── requirements.txt
└── README.md
```

## Prerequisites

Before running the project, install:

- [Git](https://git-scm.com/downloads)
- [Python 3.12](https://www.python.org/downloads/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)
- [Visual Studio Code](https://code.visualstudio.com/)

On Windows, Docker Desktop should use the WSL 2 backend and Linux containers.

Make sure Docker Desktop is running before starting the services.

## Getting Started

### 1. Clone the Repository

Open PowerShell or the VS Code terminal:

```powershell
git clone https://github.com/sofyanalawneh/Smart-Water-Quality-Monitoring.git
```

Navigate to the project directory:

```powershell
cd Smart-Water-Quality-Monitoring
```

Open the project in VS Code:

```powershell
code .
```

### 2. Install Python Dependencies

From the project root, create a virtual environment:

```powershell
python -m venv .venv
```

Activate it in PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

If PowerShell blocks the activation script, you can skip activation and use `.venv\Scripts\python.exe` in place of `python` for subsequent Python commands.

Install dependencies:

```powershell
python -m pip install -r requirements.txt
```

### 3. Start Docker Services

Start Kafka and MongoDB:

```powershell
docker compose up -d
```

Verify the containers:

```powershell
docker compose ps
```

Both `water-kafka` and `water-mongodb` should show an `Up` status.

Default local connections:

| Service | Host Address |
|---|---|
| Kafka | `127.0.0.1:19092` |
| MongoDB | `127.0.0.1:27018` |

These connections are intended for local development.

### 4. Create the Kafka Topic

Create the `water-quality` topic with three partitions:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic water-quality --bootstrap-server kafka:29092 --partitions 3 --replication-factor 1
```

Verify the topic:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-topics.sh --describe --topic water-quality --bootstrap-server kafka:29092
```

Expected configuration:

```text
Topic: water-quality
PartitionCount: 3
ReplicationFactor: 1
```

If the topic already exists with fewer than three partitions, use:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-topics.sh --alter --topic water-quality --partitions 3 --bootstrap-server kafka:29092
```

Kafka partition counts can be increased but not decreased.

### 5. Run the Kafka Producer

The producer reads:

```text
data/water_quality_10000.csv
```

Each row is validated, converted to JSON, and sent to the Kafka topic `water-quality`.

Open `producer/kafka_producer.py` and configure:

```python
KAFKA_BROKER = "127.0.0.1:19092"
KAFKA_TOPIC = "water-quality"

MAX_RECORDS = 100
SEND_INTERVAL = 0.01
```

`MAX_RECORDS` controls the number of records sent.

`SEND_INTERVAL` controls the delay between consecutive messages in seconds.

For an initial test, use `MAX_RECORDS = 10` or `100`. To replay the complete dataset, use `MAX_RECORDS = 10000`.

Start the producer from the project root:

```powershell
python producer/kafka_producer.py
```

A successful run should end with:

```text
Kafka Producer Summary
----------------------
Queued: 100
Delivered: 100
Failed: 0
Remaining: 0

All test messages delivered successfully!
```

The counts depend on the configured `MAX_RECORDS`.

### 6. Verify Kafka Messages

Read the first ten available messages from Kafka:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic water-quality --from-beginning --max-messages 10
```

Each message should contain fields such as:

```json
{
  "timestamp": "2026-11-01T00:00:00Z",
  "sensor_id": "S01",
  "ph": 7.78,
  "turbidity": 0.22,
  "tds": 210.01,
  "temperature": 18.35,
  "alert_category": "Normal",
  "is_abnormal": false
}
```

The topic uses three partitions, so message order across partitions is not guaranteed.

### 7. Inspect Kafka Offsets

Check the latest offsets:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic water-quality
```

Check the earliest available offsets:

```powershell
docker exec water-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic water-quality --time -2
```

The difference between the earliest and latest offsets of each partition can help verify the retained message ranges.

**Important:** Re-running the producer appends messages. Kafka does not automatically replace previous test records. Avoid unnecessary full-dataset replays when validating downstream counts.

### 8. Stop Docker Services

To stop the containers:

```powershell
docker compose down
```

This stops and removes the project containers while retaining their named data volumes.

To start the services again:

```powershell
docker compose up -d
```

Do not use `docker compose down -v` unless you intentionally want to delete the stored Docker volume data.

## Verified Producer Tests

The Kafka Producer has been tested using the supplied dataset.

| Records Sent | Successfully Delivered | Failed |
|---:|---:|---:|
| 10 | 10 | 0 |
| 100 | 100 | 0 |
| 10,000 | 10,000 | 0 |

The full-dataset test completed with all 10,000 delivery acknowledgments received.

After the test, the Kafka topic was inspected with three partitions. At that time, partition 0 contained the 10,000 retained records, while partitions 1 and 2 were empty.

## Development Status

The Kafka Producer and local Docker setup are implemented and tested.

Spark streaming, analytics, MongoDB integration, and dashboard functionality are being developed and will be documented as they become available.