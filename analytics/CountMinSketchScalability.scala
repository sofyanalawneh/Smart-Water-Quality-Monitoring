
import scala.collection.mutable
import scala.util.Random

/**
 * Smart Water Quality Monitoring System
 * Count-Min Sketch Scalability Test
 * Author: Karim Tbaileh
 */
object CountMinSketchScalability {

  val Width = 2048
  val Depth = 5

  val DataSizes = Seq(
    100,
    1000,
    10000,
    100000
  )

  val AlertTypes = Vector(
    "Abnormal pH",
    "High Turbidity",
    "High TDS",
    "High Temperature"
  )

  @volatile private var benchmarkResult: AnyRef = null

  // Generate synthetic alerts for larger sensor networks
  def generateAlerts(
                      distinctKeys: Int
                    ): Vector[String] = {

    val random = new Random(42)

    val keys = Vector.tabulate(distinctKeys) { i =>
      val sensor = s"SENSOR-$i"
      val alert = AlertTypes(i % AlertTypes.size)

      s"$sensor|$alert"
    }

    val repeatedAlerts = Vector.fill(distinctKeys * 9) {
      keys(random.nextInt(keys.size))
    }

    random.shuffle(keys ++ repeatedAlerts)
  }

  // Exact frequency counting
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

  // Approximate frequency counting
  def buildSketch(
                   alerts: Vector[String]
                 ): CountMinSketch = {

    val sketch = new CountMinSketch(Width, Depth)

    alerts.foreach(sketch.add)

    sketch
  }

  // Median execution time
  def measureTime(operation: => AnyRef): Double = {

    for (_ <- 1 to 3) {
      benchmarkResult = operation
    }

    val times = (1 to 7).map { _ =>
      val start = System.nanoTime()

      benchmarkResult = operation

      (System.nanoTime() - start) / 1000000.0
    }.sorted

    times(times.size / 2)
  }

  def runExperiment(distinctKeys: Int): Unit = {

    val alerts = generateAlerts(distinctKeys)

    val exact = exactCount(alerts)
    val sketch = buildSketch(alerts)

    val exactTime = measureTime {
      exactCount(alerts)
    }

    val cmsTime = measureTime {
      buildSketch(alerts)
    }

    val exactMemory =
      exact.size.toLong * java.lang.Long.BYTES

    val cmsMemory = sketch.memoryBytes

    val memoryReduction =
      (1.0 - cmsMemory.toDouble / exactMemory) * 100

    val errors = exact.iterator.map {
      case (key, actual) =>

        val estimated = sketch.estimate(key)

        require(
          estimated >= actual,
          "Unexpected CMS underestimation"
        )

        estimated - actual

    }.toVector

    val relativeErrors = exact.iterator.map {
      case (key, actual) =>
        val estimated = sketch.estimate(key)

        (estimated - actual).toDouble / actual * 100
    }.toVector

    val meanRelativeError =
      relativeErrors.sum / relativeErrors.size

    val meanAbsoluteError =
      errors.map(_.toDouble).sum / errors.size

    val maxError = errors.max

    println("\n========================================")
    println(s"Distinct keys: $distinctKeys")
    println(s"Total alert events: ${alerts.size}")
    println("========================================")

    println("\nMemory Comparison")

    println(s"Exact counters: $exactMemory bytes")
    println(s"CMS counters: $cmsMemory bytes")

    println(
      f"Memory reduction: $memoryReduction%.2f%%"
    )

    println("\nExecution Time")

    println(f"Exact Count: $exactTime%.4f ms")
    println(f"Count-Min Sketch: $cmsTime%.4f ms")

    println("\nAccuracy")

    println(
      f"Mean relative error: $meanRelativeError%.4f%%"
    )

    println(
      f"Mean absolute error: $meanAbsoluteError%.4f"
    )

    println(s"Maximum absolute error: $maxError")

    println("\nTop 5 Actual Frequent Keys")

    exact.toVector
      .sortBy { case (key, count) => (-count, key) }
      .take(5)
      .foreach { case (key, count) =>

        println(
          s"$key | Exact: $count | " +
            s"CMS: ${sketch.estimate(key)}"
        )
      }
  }

  def main(args: Array[String]): Unit = {

    println("Smart Water Quality Monitoring System")
    println("Count-Min Sketch Scalability Benchmark")
    println("========================================")

    println("Dataset: Synthetic scalability workload")
    println(s"Width: $Width")
    println(s"Depth: $Depth")

    println(
      s"Fixed CMS counter memory: " +
        s"${Width.toLong * Depth * 8} bytes"
    )

    DataSizes.foreach(runExperiment)

    println("\nBenchmark Information")
    println("----------------------------------------")
    println("Random seed: 42")
    println("Warmup runs: 3")
    println("Measured runs: 7")
    println("Execution time: median")
    println("Memory: counter payload only")

    println("\nScalability test completed successfully!")
  }
}
