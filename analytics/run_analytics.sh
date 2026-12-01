
#!/bin/bash

cd /app || exit 1

# MongoDB Spark Connector Configuration
JAR_DIR="/root/.ivy2/jars"

CONNECTOR="org.mongodb.spark:mongo-spark-connector_2.13:10.7.0"

APP_JAR="target/scala-2.13/smart-water-quality-monitoring_2.13-0.1.0.jar"

# Required local dependencies
REQUIRED_JARS=(
    "$JAR_DIR/org.mongodb.spark_mongo-spark-connector_2.13-10.7.0.jar"
    "$JAR_DIR/org.mongodb_mongodb-driver-sync-5.1.4.jar"
    "$JAR_DIR/org.mongodb_mongodb-driver-core-5.1.4.jar"
    "$JAR_DIR/org.mongodb_bson-5.1.4.jar"
    "$JAR_DIR/org.mongodb_bson-record-codec-5.1.4.jar"
)

# Check application JAR
if [ ! -f "$APP_JAR" ]; then
    echo "ERROR: Application JAR not found."
    echo "Please run sbt package before starting analytics."
    exit 1
fi

# Check local dependencies
check_dependencies() {

    for jar in "${REQUIRED_JARS[@]}"
    do
        if [ ! -r "$jar" ] || [ ! -s "$jar" ]; then
            return 1
        fi
    done

    return 0
}

# Build comma-separated JAR list
JARS=$(IFS=,; echo "${REQUIRED_JARS[*]}")

# Automatic analytics loop
while true
do
    echo "================================"
    echo "Starting Spark SQL analytics"
    date
    echo "================================"

    if check_dependencies
    then
        echo "Using local MongoDB connector dependencies."

        DEPENDENCY_ARGS=(--jars "$JARS")

    else
        echo "Local dependencies missing."
        echo "Resolving MongoDB connector dependencies..."

        DEPENDENCY_ARGS=(--packages "$CONNECTOR")
    fi

    if spark-submit \
        "${DEPENDENCY_ARGS[@]}" \
        --class WaterQualityAnalytics \
        --master "local[*]" \
        "$APP_JAR"
    then
        echo "Analytics updated successfully"
    else
        echo "Analytics update failed"
    fi

    echo "Waiting 30 seconds..."
    sleep 30

done
