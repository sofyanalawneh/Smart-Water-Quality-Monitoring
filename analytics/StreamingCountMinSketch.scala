
import org.mongodb.scala._
import org.mongodb.scala.model.Filters._

import scala.concurrent.Await
import scala.concurrent.duration._

object StreamingCountMinSketch {

  def main(args: Array[String]): Unit = {

    // MongoDB connection
    val mongoUri = sys.env.getOrElse(
      "MONGO_URI",
      "mongodb://127.0.0.1:27018"
    )

    val client = MongoClient(mongoUri)

    try {

      val collection = client
        .getDatabase("water_quality")
        .getCollection("sensor_readings")

      // Read abnormal readings from MongoDB
      val documents = Await.result(
        collection
          .find(equal("is_abnormal", true))
          .toFuture(),
        60.seconds
      )

      // Extract individual alerts using Karim's logic
      val alerts: Seq[String] = documents
        .flatMap { document =>

          document
            .get("alert_category")
            .map(_.asString().getValue)
            .getOrElse("")
            .split(";")
            .map(_.trim)
            .filter(_.nonEmpty)
            .filterNot(_ == "Normal")
        }

      // Create Count-Min Sketch
      val sketch = new CountMinSketch(
        width = 2048,
        depth = 5
      )

      // Add each alert event
      alerts.foreach(sketch.add)

      // Calculate exact frequencies for comparison
      val exact: Map[String, Long] =
        alerts.groupMapReduce(identity)(_ => 1L)(_ + _)

      println("===================================")
      println("Streaming Count-Min Sketch Results")
      println("===================================")

      println(s"Abnormal records: ${documents.size}")
      println(s"Individual alert events: ${alerts.size}")
      println(s"CMS memory: ${sketch.memoryBytes} bytes")

      println("\nAlert Frequency Comparison")
      println("-----------------------------------")

      exact.toSeq.sortBy(_._1).foreach {
        case (category, count) =>

          println(
            s"$category | Exact: $count | CMS: ${sketch.estimate(category)}"
          )
      }

      println("\nCount-Min Sketch integration completed!")

    } finally {

      // Close MongoDB connection
      client.close()
    }
  }
}
