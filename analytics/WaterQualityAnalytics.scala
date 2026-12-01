import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object WaterQualityAnalytics {

  def analyze(data: DataFrame): Unit = {

    data.createOrReplaceTempView("water_readings")

    val spark = data.sparkSession

    // 1. General statistics
    println("===== General Statistics =====")

    spark.sql("""
      SELECT
        COUNT(*) AS total_readings,
        ROUND(AVG(ph), 2) AS avg_ph,
        ROUND(AVG(turbidity), 2) AS avg_turbidity,
        ROUND(AVG(tds), 2) AS avg_tds,
        ROUND(AVG(temperature), 2) AS avg_temperature
      FROM water_readings
    """).show(false)

    // 2. Normal and abnormal readings
    println("===== Water Quality Status =====")

    spark.sql("""
      SELECT
        CASE
          WHEN is_abnormal = true THEN 'Abnormal'
          ELSE 'Normal'
        END AS status,
        COUNT(*) AS total
      FROM water_readings
      GROUP BY is_abnormal
    """).show(false)

    // 3. Statistics for each sensor
    println("===== Sensor Statistics =====")

    spark.sql("""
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
    """).show(false)

    // 4. Alert frequency
    println("===== Alert Frequency =====")

    spark.sql("""
      SELECT
        alert,
        COUNT(*) AS frequency
      FROM (
        SELECT
          EXPLODE(SPLIT(alert_category, ';')) AS alert
        FROM water_readings
        WHERE is_abnormal = true
      ) AS alerts
      GROUP BY alert
      ORDER BY frequency DESC
    """).show(false)
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Water Quality Analytics")
      .master("local[*]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    try {

      val data = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv("data/water_quality_10000.csv")

      data.printSchema()

      analyze(data)

    } finally {
      spark.stop()
    }
  }
}