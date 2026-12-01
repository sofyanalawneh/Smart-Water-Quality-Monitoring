
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object KafkaWaterQualityStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Smart Water Quality - Kafka Streaming")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // Schema matching the water quality dataset
    val schema = StructType(Seq(
      StructField("timestamp", StringType, true),
      StructField("sensor_id", StringType, true),
      StructField("ph", DoubleType, true),
      StructField("turbidity", DoubleType, true),
      StructField("tds", DoubleType, true),
      StructField("temperature", DoubleType, true),
      StructField("alert_category", StringType, true),
      StructField("is_abnormal", BooleanType, true)
    ))

    // Read streaming data from Kafka
    val kafkaData = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:19092")
      .option("subscribe", "water-quality")
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .load()

    // Convert Kafka JSON messages into structured columns
    val parsedData = kafkaData
      .selectExpr("CAST(value AS STRING) AS json")
      .select(from_json(col("json"), schema).as("data"))
      .select("data.*")
      .withColumn("event_time", to_timestamp(col("timestamp")))
      .filter(
        col("sensor_id").isNotNull &&
          col("event_time").isNotNull
      )

    // Detect abnormal water quality readings
    val alerts = parsedData
      .filter(col("is_abnormal") === true)
      .select(
        "event_time",
        "sensor_id",
        "ph",
        "turbidity",
        "tds",
        "temperature",
        "alert_category"
      )

    // Display alerts in the console
    val alertQuery = alerts.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/alerts")
      .start()

    // Window-based analytics with watermark
    val windowStats = parsedData
      .withWatermark("event_time", "2 minutes")
      .groupBy(
        window(col("event_time"), "1 minute"),
        col("sensor_id")
      )
      .agg(
        count("*").as("total_readings"),
        sum(
          when(col("is_abnormal") === true, 1)
            .otherwise(0)
        ).as("abnormal_readings"),
        avg("ph").as("avg_ph"),
        avg("temperature").as("avg_temperature")
      )

    // Display updated window statistics
    val statsQuery = windowStats.writeStream
      .format("console")
      .outputMode("update")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/window_stats")
      .start()

    println("Kafka Spark Structured Streaming started")
    println("Listening to topic: water-quality")

    spark.streams.awaitAnyTermination()
  }
}
