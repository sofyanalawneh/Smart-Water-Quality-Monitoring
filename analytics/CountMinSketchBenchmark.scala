
import scala.io.Source
import scala.collection.mutable

object CountMinSketchBenchmark {

  val DataFile = "data/water_quality_10000.csv"

  val Configurations = Seq(
    (4, 2),
    (8, 3),
    (16, 3),
    (32, 5),
    (64, 5),
    (128, 7)
  )

  val WarmupRuns = 5
  val BenchmarkRuns = 20

  def exactCount(
                  alerts: Vector[String]
                ): mutable.HashMap[String, Long] = {

    val counts = mutable.HashMap.empty[String, Long]

    alerts.foreach { alert =>
      counts.update(
        alert,
        counts.getOrElse(alert, 0L) + 1L
      )
    }

    counts
  }

  def buildSketch(
                   alerts: Vector[String],
                   width: Int,
                   depth: Int
                 ): CountMinSketch = {

    val sketch = new CountMinSketch(width, depth)

    alerts.foreach(sketch.add)

    sketch
  }

  def measureTime[A](operation: => A): Double = {

    for (_ <- 1 to WarmupRuns) {
      operation
    }

    val times = (1 to BenchmarkRuns).map { _ =>
      val start = System.nanoTime()

      operation

      (System.nanoTime() - start) / 1000000.0
    }.sorted

    val middle = times.size / 2

    if (times.size % 2 == 0) {
      (times(middle - 1) + times(middle)) / 2.0
    } else {
      times(middle)
    }
  }

  def main(args: Array[String]): Unit = {

    println("Smart Water Quality Monitoring System")
    println("Advanced Count-Min Sketch Benchmark")
    println("========================================")

    val source = Source.fromFile(DataFile, "UTF-8")

    val lines = try {
      source.getLines().toVector
    } finally {
      source.close()
    }

    require(lines.nonEmpty, "Dataset is empty")

    val headers = lines.head
      .stripPrefix("\uFEFF")
      .split(",", -1)
      .map(_.trim)

    val alertIndex = headers.indexOf("alert_category")
    val abnormalIndex = headers.indexOf("is_abnormal")

    require(alertIndex >= 0, "Missing alert_category")
    require(abnormalIndex >= 0, "Missing is_abnormal")

    val records = lines.tail.map(
      _.split(",", -1).map(_.trim)
    )

    require(
      records.forall(_.length == headers.length),
      "Invalid CSV record"
    )

    val abnormalRecords = records.filter(
      row => row(abnormalIndex).toBoolean
    )

    // Separate combined alerts into individual events
    val alerts = abnormalRecords
      .flatMap(row => row(alertIndex).split(";"))
      .map(_.trim)
      .filter(_.nonEmpty)
      .filterNot(_ == "Normal")

    println(s"Total records: ${records.size}")
    println(s"Normal records: ${records.size - abnormalRecords.size}")
    println(s"Abnormal records: ${abnormalRecords.size}")
    println(s"Individual alert events: ${alerts.size}")

    val exact = exactCount(alerts)

    val exactTime = measureTime {
      exactCount(alerts)
    }

    val exactMemory =
      exact.size.toLong * java.lang.Long.BYTES

    val categories = exact.keys.toVector.sorted

    println("\nExact Alert Frequencies")
    println("----------------------------------------")

    exact.toSeq
      .sortBy { case (_, count) => -count }
      .foreach { case (alert, count) =>
        println(s"$alert: $count")
      }

    println("\nExact Count Benchmark")
    println("----------------------------------------")
    println(s"Distinct categories: ${exact.size}")
    println(s"Counter memory: $exactMemory bytes")
    println(f"Median execution time: $exactTime%.6f ms")

    println("\nCMS Configuration Comparison")
    println("========================================")

    println(
      f"${"Width"}%7s " +
        f"${"Depth"}%7s " +
        f"${"Memory(B)"}%12s " +
        f"${"Error(%)"}%12s " +
        f"${"Max Error"}%12s " +
        f"${"Time(ms)"}%12s"
    )

    Configurations.foreach { case (width, depth) =>

      val sketch = buildSketch(alerts, width, depth)

      val cmsTime = measureTime {
        buildSketch(alerts, width, depth)
      }

      val errors = categories.map { category =>

        val actual = exact(category)
        val estimated = sketch.estimate(category)

        require(
          estimated >= actual,
          "Unexpected CMS underestimation"
        )

        math.abs(estimated - actual)
      }

      val relativeErrors = categories.map { category =>

        val actual = exact(category)
        val estimated = sketch.estimate(category)

        math.abs(estimated - actual)
          .toDouble / actual * 100
      }

      val meanError =
        if (relativeErrors.isEmpty) 0.0
        else relativeErrors.sum / relativeErrors.size

      val maxError =
        if (errors.isEmpty) 0L
        else errors.max

      println(
        f"$width%7d " +
          f"$depth%7d " +
          f"${sketch.memoryBytes}%12d " +
          f"$meanError%11.4f%% " +
          f"$maxError%12d " +
          f"$cmsTime%12.6f"
      )
    }

    // Reference configuration
    val referenceSketch = buildSketch(alerts, 32, 5)

    println("\nDetailed Frequency Comparison")
    println("Width = 32, Depth = 5")
    println("========================================")

    categories.foreach { category =>

      val actual = exact(category)
      val estimated = referenceSketch.estimate(category)
      val error = estimated - actual

      println(
        f"$category%-25s " +
          s"Exact: $actual | " +
          s"CMS: $estimated | " +
          s"Error: $error"
      )
    }

    println("\nBenchmark Information")
    println("----------------------------------------")
    println(s"Warmup runs: $WarmupRuns")
    println(s"Measured runs: $BenchmarkRuns")
    println("Execution time: median")
    println("Memory: counter payload only")

    println("\nAdvanced benchmark completed successfully!")
  }
}
