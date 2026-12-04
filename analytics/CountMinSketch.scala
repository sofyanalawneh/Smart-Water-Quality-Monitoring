
import scala.util.hashing.MurmurHash3

class CountMinSketch(val width: Int, val depth: Int) {

  require(width > 0, "Width must be positive")
  require(depth > 0, "Depth must be positive")

  private val table = Array.ofDim[Long](depth, width)

  private var totalCount = 0L

  // Generate a hash index for each row
  private def hash(item: String, row: Int): Int = {
    Math.floorMod(
      MurmurHash3.stringHash(item, row + 1),
      width
    )
  }

  // Add an item to the sketch
  def add(item: String): Unit = {

    for (row <- 0 until depth) {
      val column = hash(item, row)
      table(row)(column) += 1
    }

    totalCount += 1
  }

  // Estimate the frequency of an item
  def estimate(item: String): Long = {

    (0 until depth).map { row =>
      val column = hash(item, row)
      table(row)(column)
    }.min
  }

  // Total number of inserted items
  def total: Long = totalCount

  // Raw counter memory in bytes
  def memoryBytes: Long = {
    width.toLong * depth * java.lang.Long.BYTES
  }
}
