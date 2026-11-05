package jobtally

import org.apache.spark.TaskContext
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

/**
 * What the `exact` / `at_least_once` labels really promise, checked against forced failures and recomputation.
 * Uses `local[2, 4]` so a failed task is retried (up to 4 attempts) instead of failing the job.
 */
class ExactnessSpec extends AnyFunSuite with SparkTestBase {

  override protected lazy val spark: SparkSession = SparkSession.builder()
    .master("local[2, 4]")
    .appName(getClass.getSimpleName)
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.warehouse.dir", warehouse)
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()

  import spark.implicits._

  private val N = 10000L

  test("a task that fails midway and is retried does not inflate observed or accumulator counts") {
    val tally = Tally(spark)
    val seen = tally.atLeastOnce.counter("seen")
    val tapped = tally.tap("src")(spark.range(0, N, 1, 4).toDF("id"))
    val out = tapped.as[Long].mapPartitions { it =>
      val ctx = TaskContext.get()
      val failFirstAttempt = ctx.partitionId() == 0 && ctx.attemptNumber() == 0
      var i = 0L
      it.map { x =>
        i += 1
        seen.inc()
        // Fail after part of the partition was consumed, so the failed attempt did real counting work.
        if (failFirstAttempt && i == 1000) throw new RuntimeException("injected failure")
        x
      }
    }
    // Success despite the injected failure proves the task was retried (attempt 0 of partition 0 always throws).
    assert(out.count() == N)
    val rows = tally.close()
    assert(countOf(rows, "src.rows") == N, "observed count must ignore the failed attempt")
    // Spark drops accumulator updates from failed attempts, so this is also N; the label stays at_least_once
    // because duplicate *successful* executions (recomputation, speculation, stage resubmission) are not dropped.
    assert(countOf(rows, "seen") == N)
  }

  test("recomputing uncached data double counts accumulator metrics but not observed metrics") {
    val tally = Tally(spark)
    val seen = tally.atLeastOnce.counter("seen")
    val mapped = spark.range(0, N, 1, 4).as[Long].mapPartitions(it => it.map { x => seen.inc(); x })
    val tapped = tally.tap("src")(mapped.toDF("id"))
    assert(tapped.count() == N)
    assert(tapped.count() == N) // second action recomputes `mapped`: nothing is cached
    val rows = tally.close()
    assert(countOf(rows, "seen") == 2 * N, "accumulator counts every execution")
    assert(countOf(rows, "src.rows") == N, "an observation counts only the first action")
    assert(rows.find(_.name == "seen").get.exactness == MetricRow.AtLeastOnce)
    assert(rows.find(_.name == "src.rows").get.exactness == MetricRow.Exact)
  }

  test("caching before the second action removes the recomputation double count") {
    val tally = Tally(spark)
    val seen = tally.atLeastOnce.counter("seen")
    val mapped = spark.range(0, N, 1, 4).as[Long].mapPartitions(it => it.map { x => seen.inc(); x }).cache()
    try {
      assert(mapped.count() == N)
      assert(mapped.count() == N)
      assert(countOf(tally.close(), "seen") == N)
    } finally mapped.unpersist()
  }
}
