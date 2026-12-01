
import scala.io.Source
import MongoDBStorage._

object LoadDatasetToMongoDB {

  def main(args: Array[String]): Unit = {

    val filePath = "data/water_quality_10000.csv"

    try {

      initialize()

      val source = Source.fromFile(filePath, "UTF-8")

      try {

        val readings = source.getLines()
          .drop(1)
          .filter(_.trim.nonEmpty)
          .map { line =>

            val columns = line.split(",", -1)

            WaterReading(
              timestamp = columns(0).trim,
              sensor_id = columns(1).trim,
              ph = columns(2).toDouble,
              turbidity = columns(3).toDouble,
              tds = columns(4).toDouble,
              temperature = columns(5).toDouble,
              alert_category = columns(6).trim,
              is_abnormal = columns(7).trim.toBoolean
            )
          }

        readings.grouped(500).foreach { batch =>
          saveBatch(batch.toSeq)
        }

      } finally {
        source.close()
      }

      println("==============================")
      println("Dataset loaded successfully!")
      println(s"Total records: ${countReadings()}")
      println("==============================")

    } finally {
      close()
    }
  }
}
