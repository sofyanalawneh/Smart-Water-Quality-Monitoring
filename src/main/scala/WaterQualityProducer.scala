
import java.nio.file.{Files, Paths}
import java.util.Properties
import java.util.concurrent.atomic.AtomicInteger

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{
  Callback,
  KafkaProducer,
  ProducerRecord,
  RecordMetadata
}
import org.apache.kafka.common.serialization.StringSerializer

import scala.io.Source

/**
 * Smart Water Quality Monitoring System
 * Scala Kafka Producer
 * Author: Sofyan Alawneh
 */
object WaterQualityProducer {

  // Project configuration
  val DataFile = Paths.get("data", "water_quality_10000.csv")
  val KafkaBroker = "127.0.0.1:19092"
  val KafkaTopic = "water-quality"

  // Change these values for testing
  val MaxRecords = 10000
  val SendIntervalMs = 10L

  val DetailedPrintLimit = 100
  val ProgressInterval = 1000

  val RequiredColumns = Set(
    "timestamp",
    "sensor_id",
    "ph",
    "turbidity",
    "tds",
    "temperature",
    "alert_category",
    "is_abnormal"
  )

  val mapper = new ObjectMapper()

  // Read and validate the CSV dataset
  def readWaterData(): List[Map[String, String]] = {

    if (!Files.isRegularFile(DataFile)) {
      throw new RuntimeException(
        s"Dataset not found: ${DataFile.toAbsolutePath}"
      )
    }

    val source = Source.fromFile(DataFile.toFile, "UTF-8")

    try {
      val lines = source.getLines().toList

      if (lines.isEmpty) {
        throw new RuntimeException("CSV file is empty.")
      }

      val headers = lines.head
        .stripPrefix("\uFEFF")
        .split(",", -1)
        .map(_.trim)
        .toList

      val missing = RequiredColumns -- headers.toSet

      if (missing.nonEmpty) {
        throw new RuntimeException(
          s"Missing columns: ${missing.mkString(", ")}"
        )
      }

      lines.tail.zipWithIndex.map { case (line, index) =>

        // Suitable for the current synthetic CSV schema.
        val values = line.split(",", -1).map(_.trim).toList

        if (values.size != headers.size) {
          throw new RuntimeException(
            s"Invalid column count at line ${index + 2}"
          )
        }

        val record = headers.zip(values).toMap

        try {
          record("ph").toDouble
          record("turbidity").toDouble
          record("tds").toDouble
          record("temperature").toDouble

          val abnormal = record("is_abnormal").toLowerCase

          require(
            abnormal == "true" || abnormal == "false",
            "Invalid is_abnormal value"
          )

          require(
            record("timestamp").nonEmpty &&
              record("sensor_id").nonEmpty,
            "Missing timestamp or sensor_id"
          )
        } catch {
          case error: IllegalArgumentException =>
            throw new RuntimeException(
              s"Invalid data at CSV line ${index + 2}",
              error
            )
        }

        record
      }

    } finally {
      source.close()
    }
  }

  // Convert a sensor reading to JSON
  def toJson(record: Map[String, String]): String = {

    val json = mapper.createObjectNode()

    json.put("timestamp", record("timestamp"))
    json.put("sensor_id", record("sensor_id"))
    json.put("ph", record("ph").toDouble)
    json.put("turbidity", record("turbidity").toDouble)
    json.put("tds", record("tds").toDouble)
    json.put("temperature", record("temperature").toDouble)
    json.put("alert_category", record("alert_category"))
    json.put(
      "is_abnormal",
      record("is_abnormal").toBoolean
    )

    mapper.writeValueAsString(json)
  }

  // Show detailed output for small tests
  // and cumulative progress for larger tests
  def printProgress(
                     record: Map[String, String],
                     count: Int,
                     total: Int
                   ): Unit = {

    if (total <= DetailedPrintLimit) {
      println(
        s"Queued $count: " +
          s"Sensor=${record("sensor_id")} | " +
          s"pH=${record("ph")} | " +
          s"Alert=${record("alert_category")}"
      )
    } else if (
      count % ProgressInterval == 0 || count == total
    ) {
      println(
        s"Progress: 1 - $count of $total records queued"
      )
    }
  }

  def main(args: Array[String]): Unit = {

    println("Smart Water Quality Monitoring System")
    println("-------------------------------------")

    if (MaxRecords <= 0) {
      throw new IllegalArgumentException(
        "MaxRecords must be greater than zero."
      )
    }

    // Step 1: Load CSV
    val records = readWaterData()

    println(
      s"Dataset loaded successfully: ${records.size} records"
    )

    val sensors = records
      .map(_("sensor_id"))
      .distinct
      .sorted

    println(s"Sensors found: ${sensors.mkString(", ")}")

    val selectedRecords = records.take(MaxRecords)

    // Step 2: Configure Kafka Producer
    val properties = new Properties()

    properties.put(
      "bootstrap.servers",
      KafkaBroker
    )

    properties.put(
      "key.serializer",
      classOf[StringSerializer].getName
    )

    properties.put(
      "value.serializer",
      classOf[StringSerializer].getName
    )

    properties.put("acks", "all")
    properties.put("enable.idempotence", "true")
    properties.put("retries", "5")

    val producer =
      new KafkaProducer[String, String](properties)

    val deliveredCount = new AtomicInteger(0)
    val failedCount = new AtomicInteger(0)

    var queuedCount = 0

    println(
      s"\nSending ${selectedRecords.size} records to Kafka..."
    )
    println(s"Broker: $KafkaBroker")
    println(s"Topic: $KafkaTopic\n")

    try {

      // Step 3: Send JSON messages to Kafka
      selectedRecords.foreach { record =>

        val jsonMessage = toJson(record)

        val message = new ProducerRecord[String, String](
          KafkaTopic,
          record("sensor_id"),
          jsonMessage
        )

        producer.send(
          message,
          new Callback {
            override def onCompletion(
                                       metadata: RecordMetadata,
                                       exception: Exception
                                     ): Unit = {

              if (exception == null) {
                deliveredCount.incrementAndGet()
              } else {
                failedCount.incrementAndGet()
                System.err.println(
                  s"Delivery failed: ${exception.getMessage}"
                )
              }
            }
          }
        )

        queuedCount += 1

        printProgress(
          record,
          queuedCount,
          selectedRecords.size
        )

        // Simulate real-time streaming
        Thread.sleep(SendIntervalMs)
      }

      // Step 4: Wait for all Kafka acknowledgments
      producer.flush()

      println("\nKafka Producer Summary")
      println("----------------------")
      println(s"Queued: $queuedCount")
      println(s"Delivered: ${deliveredCount.get()}")
      println(s"Failed: ${failedCount.get()}")

      if (
        deliveredCount.get() != queuedCount ||
          failedCount.get() != 0
      ) {
        throw new RuntimeException(
          "Not all messages were delivered successfully."
        )
      }

      println(
        "\nAll test messages delivered successfully!"
      )

    } finally {
      producer.close()
    }
  }
}
