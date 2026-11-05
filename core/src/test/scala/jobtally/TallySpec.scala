package jobtally

import org.apache.spark.SparkException
import org.apache.spark.sql.SaveMode
import org.scalatest.funsuite.AnyFunSuite

class TallySpec extends AnyFunSuite with SparkTestBase {

  private def rdd(n: Int, parts: Int = 8) = spark.sparkContext.parallelize(0 until n, parts)

  test("counters updated inside an action are exact across partitions") {
    val sink = new InMemorySink
    val tally = Tally(spark, Seq(sink))
    rdd(100000).foreach { i => if (i % 2 == 0) tally.atLeastOnce.inc("parity", "kind" -> "even") else tally.atLeastOnce.inc("parity", "kind" -> "odd") }
    val rows = tally.close()
    assert(rows.find(_.tags == Map("kind" -> "even")).get.count.contains(50000L))
    assert(rows.find(_.tags == Map("kind" -> "odd")).get.count.contains(50000L))
    assert(sink.rows == rows)
  }

  test("pre-resolved handles work inside mapPartitions, and the Tally can be captured by closures") {
    val tally = Tally(spark)
    val rows = rdd(10000).mapPartitions { it =>
      val c = tally.atLeastOnce.counter("seen", "stage" -> "parse")
      val s = tally.atLeastOnce.summary("value")
      it.map { i => c.inc(); s.record(i.toDouble); i }
    }
    assert(rows.count() == 10000)
    val out = tally.close()
    assert(countOf(out, "seen") == 10000)
    val s = out.find(_.name == "value").get
    assert(s.kind == MetricRow.SummaryKind && s.count.contains(10000L) && s.min.contains(0.0) && s.max.contains(9999.0))
    assert(s.sum.contains((0 until 10000).sum.toDouble))
  }

  test("flush emits deltas: a second flush with no new activity is empty") {
    val tally = Tally(spark)
    rdd(100).foreach(_ => tally.atLeastOnce.inc("a"))
    assert(countOf(tally.flush(), "a") == 100)
    assert(tally.flush().isEmpty)
    rdd(10).foreach(_ => tally.atLeastOnce.inc("a"))
    assert(countOf(tally.flush(), "a") == 10)
  }

  test("rows carry run identity and attributes") {
    val tally = Tally(spark, runId = "run-1", attributes = Map("job" -> "x", "dt" -> "2026-10-31"))
    tally.atLeastOnce.inc("a")
    val r = tally.close().head
    assert(r.runId == "run-1" && r.applicationId == spark.sparkContext.applicationId)
    assert(r.runAttributes == Map("job" -> "x", "dt" -> "2026-10-31"))
  }

  test("accumulator rows are labelled at_least_once, observed rows exact") {
    val tally = Tally(spark)
    tally.atLeastOnce.inc("a"); tally.atLeastOnce.record("b", 1.0)
    tally.tap("s")(spark.range(10).toDF("id")).collect()
    val rows = tally.close()
    assert(rows.filter(r => r.name == "a" || r.name == "b").forall(_.exactness == MetricRow.AtLeastOnce))
    assert(rows.filter(_.name == "s.rows").forall(_.exactness == MetricRow.Exact))
    assert(MetricRow.toDataFrame(spark, rows).select("exactness").distinct().count() == 2)
  }

  test("driver-side use works too") {
    val tally = Tally(spark)
    tally.atLeastOnce.inc("a"); tally.atLeastOnce.add("a", 4); tally.atLeastOnce.record("b", 2.5, "t" -> "1")
    val rows = tally.close()
    assert(countOf(rows, "a") == 5)
    assert(rows.find(_.name == "b").get.sum.contains(2.5))
  }

  test("driver-only methods fail clearly on executors") {
    val tally = Tally(spark)
    val ex = intercept[SparkException](rdd(2, 1).foreach(_ => tally.flush()))
    assert(ex.getMessage.contains("driver"))
  }

  test("TableSink appends to a table that is queryable with SQL") {
    val tally = Tally(spark, Seq(new TableSink("tally_test_metrics")), runId = "r1", attributes = Map("job" -> "j"))
    rdd(1000).foreach(i => tally.atLeastOnce.inc("path", "which" -> (if (i % 10 == 0) "fallback" else "primary")))
    tally.close()
    val t2 = Tally(spark, Seq(new TableSink("tally_test_metrics")), runId = "r2")
    t2.atLeastOnce.add("path", 7, "which" -> "primary")
    t2.close()
    val got = spark.sql(
      "select run_id, tags['which'] w, `count` c, run_attributes['job'] j from tally_test_metrics order by run_id, w")
      .collect().map(r => (r.getString(0), r.getString(1), r.getLong(2), r.getString(3))).toSeq
    assert(got == Seq(("r1", "fallback", 100L, "j"), ("r1", "primary", 900L, "j"), ("r2", "primary", 7L, null)))
  }

  test("PathSink writes files") {
    val dir = java.nio.file.Files.createTempDirectory("jt-path").resolve("out").toString
    val tally = Tally(spark, Seq(new PathSink(dir)))
    tally.atLeastOnce.add("x", 3)
    tally.close()
    assert(spark.read.parquet(dir).where("name = 'x'").select("count").head().getLong(0) == 3)
  }

  test("a failing sink does not lose data: flush can be retried") {
    var fail = true
    val sink = new MetricsSink {
      def write(s: org.apache.spark.sql.SparkSession, rows: Seq[MetricRow]): Unit = if (fail) throw new RuntimeException("boom") else ()
    }
    val mem = new InMemorySink
    val tally = Tally(spark, Seq(sink, mem))
    tally.atLeastOnce.add("a", 5)
    intercept[RuntimeException](tally.flush())
    fail = false
    mem.clear()
    assert(countOf(tally.flush(), "a") == 5)
  }

  test("scoped closes on success and on failure") {
    val sink = new InMemorySink
    val t1 = Tally(spark, Seq(sink))
    assert(t1.scoped { t1.atLeastOnce.inc("a"); 42 } == 42)
    assert(countOf(sink.rows, "a") == 1)
    sink.clear()
    val t2 = Tally(spark, Seq(sink))
    intercept[IllegalStateException](t2.scoped { t2.atLeastOnce.inc("b"); throw new IllegalStateException("x") })
    assert(countOf(sink.rows, "b") == 1)
  }

  test("the cardinality cap bounds memory in a real job and preserves the total") {
    val tally = Tally(spark, maxKeys = 50)
    rdd(20000).foreach(i => tally.atLeastOnce.inc("hot", "id" -> i.toString))
    val rows = tally.close()
    assert(rows.size <= 52)
    assert(rows.map(_.count.get).sum == 20000)
    assert(rows.exists(_.tags.contains(MetricKey.OverflowTag)))
  }

  test("a disabled Tally is a no-op everywhere") {
    val t = Tally.disabled
    t.atLeastOnce.inc("a"); t.atLeastOnce.add("a", 3); t.atLeastOnce.record("b", 1.0); t.atLeastOnce.counter("c").inc(); t.atLeastOnce.summary("s").record(1.0)
    val df = spark.range(10).toDF()
    assert(t.observe(df, "scope")("rows" -> org.apache.spark.sql.functions.count(org.apache.spark.sql.functions.lit(1))) eq df)
    assert(t.close().isEmpty)
    rdd(100).foreach(_ => Tally.disabled.atLeastOnce.inc("a")) // also fine (and serializable) inside tasks
    assert(!t.enabled)
  }

  test("tag order does not split a series") {
    val tally = Tally(spark)
    tally.atLeastOnce.inc("m", "a" -> "1", "b" -> "2"); tally.atLeastOnce.inc("m", "b" -> "2", "a" -> "1")
    val rows = tally.close()
    assert(rows.size == 1 && rows.head.count.contains(2L))
  }
}
