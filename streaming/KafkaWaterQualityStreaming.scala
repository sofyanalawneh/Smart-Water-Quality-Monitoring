
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

import scala.jdk.CollectionConverters._

object KafkaWaterQualityStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Smart Water Quality - Kafka Streaming")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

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

    // Read sensor messages from Kafka
    val kafkaData = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "127.0.0.1:19092")
      .option("subscribe", "water-quality")
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .load()

    val parsedData = kafkaData
      .selectExpr("CAST(value AS STRING) AS json")
      .select(from_json(col("json"), schema).as("data"))
      .select("data.*")
      .withColumn("event_time", to_timestamp(col("timestamp")))
      .filter(
        col("sensor_id").isNotNull &&
          col("event_time").isNotNull
      )

    // Existing alert detection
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

    val alertQuery = alerts.writeStream
      .format("console")
      .outputMode("append")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/alerts")
      .start()

    // Existing window-based analytics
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

    val statsQuery = windowStats.writeStream
      .format("console")
      .outputMode("update")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/window_stats")
      .start()

    // Save Kafka sensor readings into MongoDB
    // Use a separate checkpoint for the MongoDB streaming sink
    val mongoQuery = parsedData.writeStream
      .foreachBatch { (batch: DataFrame, batchId: Long) =>

        val validBatch = batch.filter(
          col("ph").isNotNull &&
            col("turbidity").isNotNull &&
            col("tds").isNotNull &&
            col("temperature").isNotNull &&
            col("is_abnormal").isNotNull
        )

        val rows = validBatch.toLocalIterator().asScala

        // Save in bounded chunks rather than collecting
        // the entire micro-batch into driver memory
        rows.grouped(500).foreach { chunk =>

          val readings = chunk.map { row =>

            val timestamp = row
              .getAs[java.sql.Timestamp]("event_time")
              .toInstant
              .toString

            MongoDBStorage.WaterReading(
              timestamp = timestamp,
              sensor_id = row.getAs[String]("sensor_id"),
              ph = row.getAs[Double]("ph"),
              turbidity = row.getAs[Double]("turbidity"),
              tds = row.getAs[Double]("tds"),
              temperature = row.getAs[Double]("temperature"),
              alert_category =
                Option(row.getAs[String]("alert_category"))
                  .getOrElse("Normal"),
              is_abnormal = row.getAs[Boolean]("is_abnormal")
            )
          }.toSeq

          MongoDBStorage.saveBatch(readings)
        }

        println(s"MongoDB streaming batch $batchId completed")
      }
      .option(
        "checkpointLocation",
        "checkpoints/mongodb_sensor_readings"
      )
      .start()

    println("Kafka Spark Structured Streaming started")
    println("Listening to topic: water-quality")
    println("MongoDB streaming storage enabled")

    spark.streams.awaitAnyTermination()
  }
}
