package jobtally

import org.apache.spark.sql.functions.{col, count, lit}
import org.scalatest.funsuite.AnyFunSuite

import jobtally.syntax._

class LevelSpec extends AnyFunSuite with SparkTestBase {

  private def rdd(n: Int) = spark.sparkContext.parallelize(0 until n, 4)

  test("levels are ordered and parse") {
    assert(Level.Debug < Level.Info && Level.Info < Level.Warn && Level.Warn < Level.Error)
    assert(Level.parse("WARN") == Level.Warn)
    intercept[IllegalArgumentException](Level.parse("fatal"))
  }

  test("plain calls are info; level views tag rows, and the same name at two levels is two series") {
    val tally = Tally(spark)
    rdd(10).foreach { _ =>
      tally.atLeastOnce.inc("m")
      tally.warn.atLeastOnce.inc("m")
      tally.error.atLeastOnce.inc("only_error")
    }
    val rows = tally.close()
    assert(rows.find(r => r.name == "m" && r.level == "info").get.count.contains(10L))
    assert(rows.find(r => r.name == "m" && r.level == "warn").get.count.contains(10L))
    assert(rows.find(_.name == "only_error").get.level == "error")
  }

  test("metrics below minLevel are no-ops; debug is off by default") {
    val tally = Tally(spark)
    rdd(10).foreach(_ => tally.debug.atLeastOnce.inc("dbg"))
    assert(tally.close().isEmpty)

    val warnOnly = Tally(spark, minLevel = Level.Warn)
    rdd(10).foreach { _ => warnOnly.atLeastOnce.inc("info_metric"); warnOnly.warn.atLeastOnce.inc("warn_metric") }
    val c = warnOnly.atLeastOnce.counter("handle") // info handle is inert too
    rdd(10).foreach(_ => c.inc())
    val rows = warnOnly.close()
    assert(rows.map(_.name) == Seq("warn_metric"))

    val debugOn = Tally(spark, minLevel = Level.Debug)
    rdd(10).foreach(_ => debugOn.debug.atLeastOnce.inc("dbg"))
    assert(countOf(debugOn.close(), "dbg") == 10)
  }

  test("observed metrics carry the view's level, and are not attached below minLevel") {
    val df = spark.range(10).toDF("id")
    val tally = Tally(spark, minLevel = Level.Info)
    val out = df.tap(tally, "kept").tallyWhere(tally.error, "bad", "big", col("id") > 6)
    val skipped = df.tap(tally.debug, "dropped")
    assert(skipped eq df)
    out.collect()
    val rows = tally.close()
    assert(rows.find(_.name == "kept.rows").get.level == "info")
    assert(rows.find(_.name == "bad.big").get.level == "error")
    assert(!rows.exists(_.name.startsWith("dropped")))
  }

  test("joins honour the view's level and minLevel") {
    val l = spark.range(5).toDF("id"); val r = spark.range(3).toDF("rid")
    val tally = Tally(spark)
    tally.warn.join(l, r, Seq("id" -> "rid"), "left", "j").collect()
    val rows = tally.close()
    assert(rows.nonEmpty && rows.forall(_.level == "warn"))

    val quiet = Tally(spark, minLevel = Level.Error)
    val plain = quiet.join(l, r, Seq("id" -> "rid"), "left", "j")
    plain.collect()
    assert(quiet.close().isEmpty)
  }

  test("a view shares state: any view flushes everything, and a missing observation is reported at warn") {
    val tally = Tally(spark)
    rdd(5).foreach(_ => tally.atLeastOnce.inc("a"))
    rdd(5).foreach(_ => tally.warn.atLeastOnce.inc("b"))
    val never = tally.warn.tap("never_run")(spark.range(3).toDF())
    assert(never.columns.nonEmpty)
    val rows = tally.error.close()
    assert(countOf(rows, "a") == 5 && countOf(rows, "b") == 5)
    assert(rows.find(_.name == "jobtally.observation_missing").get.level == "warn")
  }

  test("level is written to sinks") {
    val tally = Tally(spark, Seq(new TableSink("tally_level_metrics")))
    rdd(3).foreach(_ => tally.warn.atLeastOnce.inc("w"))
    tally.close()
    assert(spark.table("tally_level_metrics").select("level").collect().map(_.getString(0)).toSeq == Seq("warn"))
  }
}
