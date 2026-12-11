
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

import java.nio.file.{Files, Paths, StandardCopyOption}
import java.nio.charset.StandardCharsets
import java.time.Instant

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

object WaterQualityAnalytics {

  // Safely publish a complete analytics snapshot
  def saveSnapshot(
                    generalStats: DataFrame,
                    qualityStatus: DataFrame,
                    sensorStats: DataFrame,
                    alertFrequency: DataFrame
                  ): Unit = {

    val directory = Paths.get("analytics/results")

    Files.createDirectories(directory)

    val snapshot =
      s"""{
         |"generated_at": "${Instant.now()}",
         |"general_statistics": ${generalStats.toJSON.collect().mkString("[", ",", "]")},
         |"quality_status": ${qualityStatus.toJSON.collect().mkString("[", ",", "]")},
         |"sensor_statistics": ${sensorStats.toJSON.collect().mkString("[", ",", "]")},
         |"alert_frequency": ${alertFrequency.toJSON.collect().mkString("[", ",", "]")}
         |}""".stripMargin

    val temporaryFile = Files.createTempFile(
      directory,
      "snapshot-",
      ".tmp"
    )

    try {

      Files.write(
        temporaryFile,
        snapshot.getBytes(StandardCharsets.UTF_8)
      )

      Files.move(
        temporaryFile,
        directory.resolve("snapshot.json"),
        StandardCopyOption.REPLACE_EXISTING,
        StandardCopyOption.ATOMIC_MOVE
      )

    } finally {
      Files.deleteIfExists(temporaryFile)
    }
  }

  // Automatically calculate Count-Min Sketch from
  // the same MongoDB readings used by Spark SQL
  def runCountMinSketch(data: DataFrame): Unit = {

    println("===== Count-Min Sketch Analytics =====")

    val sketch = new CountMinSketch(
      width = 2048,
      depth = 5
    )

    val alerts = data
      .filter(col("is_abnormal") === true)
      .select(
        explode(
          split(
            coalesce(col("alert_category"), lit("")),
            ";"
          )
        ).as("alert")
      )
      .select(trim(col("alert")).as("alert"))
      .filter(
        col("alert").isNotNull &&
          col("alert") =!= "" &&
          col("alert") =!= "Normal"
      )

    // Process alerts incrementally on the driver
    // without collecting all events into an array
    val iterator = alerts.toLocalIterator().asScala

    val exact = scala.collection.mutable
      .Map.empty[String, Long]

    iterator.foreach { row =>

      val category = row.getAs[String]("alert")

      sketch.add(category)

      exact.update(
        category,
        exact.getOrElse(category, 0L) + 1L
      )
    }

    println(s"Individual alert events: ${sketch.total}")
    println(s"CMS memory: ${sketch.memoryBytes} bytes")

    println("Alert Frequency Comparison")
    println("--------------------------------")

    exact.toSeq.sortBy(_._1).foreach {
      case (category, count) =>

        val estimated = sketch.estimate(category)

        println(
          s"$category | Exact: $count | CMS: $estimated"
        )
    }

    println("Count-Min Sketch updated successfully!")
    println("================================")
  }

  def analyze(data: DataFrame): Unit = {

    // Cache readings for consistent analytics
    val cachedData = data.cache()

    try {

      val readingCount = cachedData.count()

      println(s"Analyzing $readingCount sensor readings")

      cachedData.createOrReplaceTempView("water_readings")

      val spark = cachedData.sparkSession

      // 1. General statistics
      println("===== General Statistics =====")

      val generalStats = spark.sql("""
        SELECT
          COUNT(*) AS total_readings,
          ROUND(AVG(ph), 2) AS avg_ph,
          ROUND(AVG(turbidity), 2) AS avg_turbidity,
          ROUND(AVG(tds), 2) AS avg_tds,
          ROUND(AVG(temperature), 2) AS avg_temperature
        FROM water_readings
      """)

      generalStats.show(false)

      // 2. Normal and abnormal readings
      println("===== Water Quality Status =====")

      val qualityStatus = spark.sql("""
        SELECT
          CASE
            WHEN is_abnormal = true THEN 'Abnormal'
            ELSE 'Normal'
          END AS status,
          COUNT(*) AS total
        FROM water_readings
        GROUP BY is_abnormal
      """)

      qualityStatus.show(false)

      // 3. Statistics for each sensor
      println("===== Sensor Statistics =====")

      val sensorStats = spark.sql("""
        SELECT
          sensor_id,
          COUNT(*) AS total_readings,
          ROUND(AVG(ph), 2) AS avg_ph,
          ROUND(AVG(turbidity), 2) AS avg_turbidity,
          ROUND(AVG(tds), 2) AS avg_tds,
          ROUND(AVG(temperature), 2) AS avg_temperature,
          SUM(
            CASE WHEN is_abnormal = true
            THEN 1 ELSE 0 END
          ) AS abnormal_readings
        FROM water_readings
        GROUP BY sensor_id
        ORDER BY sensor_id
      """)

      sensorStats.show(false)

      // 4. Alert frequency
      println("===== Alert Frequency =====")

      val alertFrequency = spark.sql("""
        SELECT
          TRIM(alert) AS alert,
          COUNT(*) AS frequency
        FROM (
          SELECT
            EXPLODE(SPLIT(alert_category, ';')) AS alert
          FROM water_readings
          WHERE is_abnormal = true
        ) AS alerts
        GROUP BY TRIM(alert)
        ORDER BY frequency DESC
      """)

      alertFrequency.show(false)

      // Publish original Spark SQL analytics
      saveSnapshot(
        generalStats,
        qualityStatus,
        sensorStats,
        alertFrequency
      )

      println("================================")
      println("Analytics snapshot exported successfully!")
      println("================================")

      // Run CMS automatically after publishing
      // Do not interrupt dashboard updates if CMS fails
      try {

        runCountMinSketch(cachedData)

      } catch {
        case NonFatal(error) =>
          System.err.println(
            s"Count-Min Sketch update failed: ${error.getMessage}"
          )
          error.printStackTrace()
      }

    } finally {
      cachedData.unpersist()
    }
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Water Quality Analytics")
      .master("local[*]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      // MongoDB connection configuration
      val mongoUri = sys.env.getOrElse(
        "MONGO_URI",
        "mongodb://mongodb:27017"
      )

      // Read sensor readings directly from MongoDB
      val data = spark.read
        .format("mongodb")
        .option("connection.uri", mongoUri)
        .option("database", "water_quality")
        .option("collection", "sensor_readings")
        .load()

      println("Reading sensor data from MongoDB")

      data.printSchema()

      analyze(data)

    } finally {
      spark.stop()
    }
  }
}
