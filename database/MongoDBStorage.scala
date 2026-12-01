import org.mongodb.scala._
import org.mongodb.scala.model._
import org.mongodb.scala.model.Filters._
import org.mongodb.scala.bson.BsonDateTime

import scala.concurrent.Await
import scala.concurrent.duration._
import java.time.Instant

object MongoDBStorage {

  // MongoDB configuration
  private val mongoUri = sys.env.getOrElse(
  "MONGO_URI",
  "mongodb://localhost:27018"
)
  private val mongoClient = MongoClient(mongoUri)

  private val database =
    mongoClient.getDatabase("water_quality")

  private val collection =
    database.getCollection("sensor_readings")

  // Water quality record structure
  case class WaterReading(
    timestamp: String,
    sensor_id: String,
    ph: Double,
    turbidity: Double,
    tds: Double,
    temperature: Double,
    alert_category: String,
    is_abnormal: Boolean
  )

  // Create unique index to prevent duplicates
  def initialize(): Unit = {
    Await.result(
      collection.createIndex(
        Indexes.ascending("sensor_id", "timestamp"),
        IndexOptions().unique(true)
      ).toFuture(),
      30.seconds
    )

    println("MongoDB initialized successfully!")
  }

  // Convert reading to MongoDB document
  def toDocument(reading: WaterReading): Document = {
    Document(
      "timestamp" -> BsonDateTime(
        Instant.parse(reading.timestamp).toEpochMilli
      ),
      "sensor_id" -> reading.sensor_id,
      "ph" -> reading.ph,
      "turbidity" -> reading.turbidity,
      "tds" -> reading.tds,
      "temperature" -> reading.temperature,
      "alert_category" -> reading.alert_category,
      "is_abnormal" -> reading.is_abnormal
    )
  }

  // Store one reading
  def saveReading(reading: WaterReading): Unit = {
    saveBatch(Seq(reading))
  }

  // Store multiple readings
  def saveBatch(readings: Seq[WaterReading]): Unit = {

    if (readings.nonEmpty) {

      val operations = readings.map { reading =>

        val filter = and(
          equal("sensor_id", reading.sensor_id),
          equal(
            "timestamp",
            BsonDateTime(
              Instant.parse(reading.timestamp).toEpochMilli
            )
          )
        )

        ReplaceOneModel(
          filter,
          toDocument(reading),
          ReplaceOptions().upsert(true)
        )
      }

      val result = Await.result(
        collection.bulkWrite(operations).toFuture(),
        60.seconds
      )

      println(s"Processed ${readings.size} records")
      println(s"Inserted: ${result.getUpserts.size}")
      println(s"Updated: ${result.getModifiedCount}")
    }
  }

  // Count stored readings
  def countReadings(): Long = {
    Await.result(
      collection.countDocuments().toFuture(),
      10.seconds
    )
  }

  // Close connection
  def close(): Unit = {
    mongoClient.close()
  }

  // Test MongoDB storage
  def main(args: Array[String]): Unit = {

    try {

      initialize()

      val reading = WaterReading(
        "2026-11-01T00:00:00Z",
        "S01",
        7.78,
        0.22,
        210.01,
        18.35,
        "Normal",
        false
      )

      saveReading(reading)

      // Save again to test duplicate prevention
      saveReading(reading)

      println(s"Total records: ${countReadings()}")

    } finally {
      close()
    }
  }
}