
"""
Smart Water Quality Monitoring System
Module: Kafka Producer
Author: Sofyan Alawneh
"""

import csv
import json
import time
from pathlib import Path

from confluent_kafka import Producer


# Project configuration
PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_FILE = PROJECT_DIR / "data" / "water_quality_10000.csv"

KAFKA_BROKER = "127.0.0.1:19092"
KAFKA_TOPIC = "water-quality"

# Change this number to select how many records to send
MAX_RECORDS = 10000

# Delay between records (seconds)
SEND_INTERVAL = 0.01

# Print every record when MAX_RECORDS <= 100
DETAILED_PRINT_LIMIT = 100

# For larger datasets, print progress every 100 records
PROGRESS_INTERVAL = 100

REQUIRED_COLUMNS = {
    "timestamp",
    "sensor_id",
    "ph",
    "turbidity",
    "tds",
    "temperature",
    "alert_category",
    "is_abnormal",
}


def read_water_data(file_path):
    """Read and validate CSV records."""

    if not file_path.is_file():
        raise FileNotFoundError(f"Dataset not found: {file_path}")

    records = []

    with file_path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        if not reader.fieldnames:
            raise ValueError("The CSV file is empty.")

        missing_columns = REQUIRED_COLUMNS - set(reader.fieldnames)

        if missing_columns:
            raise ValueError(
                f"Missing columns: {sorted(missing_columns)}"
            )

        for row_number, row in enumerate(reader, start=2):
            try:
                abnormal_value = row["is_abnormal"].strip().lower()

                if abnormal_value not in {"true", "false"}:
                    raise ValueError(
                        f"Invalid is_abnormal value: {row['is_abnormal']}"
                    )

                record = {
                    "timestamp": row["timestamp"],
                    "sensor_id": row["sensor_id"],
                    "ph": float(row["ph"]),
                    "turbidity": float(row["turbidity"]),
                    "tds": float(row["tds"]),
                    "temperature": float(row["temperature"]),
                    "alert_category": row["alert_category"],
                    "is_abnormal": abnormal_value == "true",
                }

            except (ValueError, TypeError, AttributeError) as error:
                raise ValueError(
                    f"Invalid data at CSV line {row_number}: {error}"
                ) from error

            records.append(record)

    return records


def print_progress(record, sent_count, total_records):
    """
    Print individual records for small tests.
    Print cumulative progress for larger tests.
    """

    if total_records <= DETAILED_PRINT_LIMIT:
        print(
            f"Queued {sent_count}: "
            f"Sensor={record['sensor_id']} | "
            f"pH={record['ph']} | "
            f"Alert={record['alert_category']}"
        )

    elif (
        sent_count % PROGRESS_INTERVAL == 0
        or sent_count == total_records
    ):
        print(
            f"Progress: 1 - {sent_count} "
            f"of {total_records} records queued"
        )


def main():
    print("Smart Water Quality Monitoring System")
    print("-------------------------------------")

    # Step 1: Load dataset
    records = read_water_data(DATA_FILE)

    print(f"Dataset loaded successfully: {len(records)} records")

    sensors = sorted({record["sensor_id"] for record in records})
    print(f"Sensors found: {', '.join(sensors)}")

    if MAX_RECORDS <= 0:
        raise ValueError("MAX_RECORDS must be greater than zero.")

    selected_records = records[:MAX_RECORDS]

    # Step 2: Configure Kafka
    producer = Producer({
        "bootstrap.servers": KAFKA_BROKER,
        "acks": "all",
        "enable.idempotence": True,
    })

    sent_count = 0
    delivered_count = 0
    failed_count = 0

    # Kafka delivery callback
    def delivery_report(error, message):
        nonlocal delivered_count, failed_count

        if error is not None:
            failed_count += 1
            print(f"Delivery failed: {error}")
        else:
            delivered_count += 1

    print(f"\nSending {len(selected_records)} records to Kafka...")
    print(f"Broker: {KAFKA_BROKER}")
    print(f"Topic: {KAFKA_TOPIC}\n")

    # Step 3: Send records
    for record in selected_records:
        json_message = json.dumps(record, ensure_ascii=False)

        # Retry if the local producer queue is full
        while True:
            try:
                producer.produce(
                    topic=KAFKA_TOPIC,
                    key=record["sensor_id"].encode("utf-8"),
                    value=json_message.encode("utf-8"),
                    callback=delivery_report,
                )
                break
            except BufferError:
                producer.poll(1)

        producer.poll(0)

        sent_count += 1

        # Smart printing based on total record count
        print_progress(
            record,
            sent_count,
            len(selected_records)
        )

        # Simulate real-time streaming
        time.sleep(SEND_INTERVAL)

    # Step 4: Wait for Kafka delivery confirmations
    remaining = producer.flush(30)

    print("\nKafka Producer Summary")
    print("----------------------")
    print(f"Queued: {sent_count}")
    print(f"Delivered: {delivered_count}")
    print(f"Failed: {failed_count}")
    print(f"Remaining: {remaining}")

    if (
        remaining != 0
        or failed_count != 0
        or delivered_count != sent_count
    ):
        raise RuntimeError(
            "Not all messages were delivered successfully."
        )

    print("\nAll test messages delivered successfully!")


if __name__ == "__main__":
    main()
