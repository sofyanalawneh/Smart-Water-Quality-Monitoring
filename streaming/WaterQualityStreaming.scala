
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object WaterQualityStreaming {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Smart Water Quality Monitoring - Anas")
      .master("local[*]")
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

    val data = spark.read
      .option("header", "true")
      .schema(schema)
      .csv("data/water_quality_10000.csv")

    println("Water Quality Dataset")

    data.show(10, truncate = false)

    println("Total Records: " + data.count())

    println("Records Per Sensor")

    data.groupBy("sensor_id")
      .count()
      .orderBy("sensor_id")
      .show()

    println("Abnormal Water Readings")

    val abnormalData = data.filter(col("is_abnormal") === true)

    abnormalData.show(10, truncate = false)

    println("Total Abnormal Readings: " + abnormalData.count())

    println("Alert Categories")

    data.groupBy("alert_category")
      .count()
      .orderBy(desc("count"))
      .show(truncate = false)

    spark.stop()
  }
}
