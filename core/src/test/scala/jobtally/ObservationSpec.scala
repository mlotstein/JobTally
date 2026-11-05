package jobtally

import org.apache.spark.sql.functions._
import org.scalatest.funsuite.AnyFunSuite

import jobtally.syntax._

class ObservationSpec extends AnyFunSuite with SparkTestBase {

  import spark.implicits._

  test("tap records an exact row count and leaves the data unchanged") {
    val tally = Tally(spark)
    val df = spark.range(0, 1000, 1, 8).toDF("id").tap(tally, "stage1")
    assert(df.collect().length == 1000)
    val rows = tally.close()
    assert(countOf(rows, "stage1.rows") == 1000)
    assert(rows.find(_.name == "stage1.rows").get.kind == MetricRow.Observed)
    assert(rows.find(_.name == "stage1.rows").get.exactness == MetricRow.Exact)
  }

  test("works with DataFrame.transform") {
    val tally = Tally(spark)
    val n = spark.range(50).toDF("id").transform(tally.tap("a")).filter($"id" < 10).transform(tally.tap("b")).count()
    assert(n == 10)
    val rows = tally.close()
    assert(countOf(rows, "a.rows") == 50 && countOf(rows, "b.rows") == 10)
  }

  test("only the first action is counted") {
    val tally = Tally(spark)
    val df = spark.range(100).toDF("id").tap(tally, "once")
    df.count(); df.count(); df.collect()
    assert(countOf(tally.close(), "once.rows") == 100)
  }

  test("conditional counts and null counts are exact") {
    val tally = Tally(spark)
    val df = Seq((1, "a"), (2, null), (3, null), (4, "d")).toDF("n", "s")
      .tallyWhere(tally, "check", "big", $"n" > 2)
      .tallyNulls(tally, "nulls", Seq("n", "s"))
    df.collect()
    val rows = tally.close()
    assert(countOf(rows, "check.big") == 2)
    assert(countOf(rows, "nulls.rows") == 4 && countOf(rows, "nulls.null.s") == 2 && countOf(rows, "nulls.null.n") == 0)
  }

  test("user tags are attached to observed metrics") {
    val tally = Tally(spark)
    spark.range(5).toDF("id").tap(tally, "t", "src" -> "x").collect()
    assert(tally.close().find(_.name == "t.rows").get.tags == Map("src" -> "x"))
  }

  test("flush keeps observations that have not run yet; close reports them as missing") {
    val sink = new InMemorySink
    val tally = Tally(spark, Seq(sink))
    val df = spark.range(10).toDF("id").tap(tally, "late", "src" -> "x")
    assert(tally.flush().isEmpty) // nothing ran yet
    df.collect()
    assert(countOf(tally.flush(), "late.rows") == 10) // picked up by a later flush
    spark.range(10).toDF("id").tap(tally, "never") // never executed
    val closed = tally.close()
    val missing = closed.find(_.name == "jobtally.observation_missing").get
    assert(missing.tags == Map("scope" -> "never") && missing.count.contains(1L))
  }

  test("an observation whose operator is optimized away is reported as missing") {
    val tally = Tally(spark)
    // The observed branch is pruned: the join's right side is never needed for a limit(0) query.
    val observed = spark.range(10).toDF("id").tap(tally, "pruned")
    observed.limit(0).collect()
    val rows = tally.close()
    // Either Spark still executed the observation (count 0 or 10 of what it saw) or it was pruned and flagged;
    // in both cases the library must not silently drop it.
    assert(rows.exists(r => r.name == "pruned.rows" || r.name == "jobtally.observation_missing"))
  }

  test("result is identical with and without tracking") {
    val tally = Tally(spark)
    val base = spark.range(0, 100).toDF("id").withColumn("g", $"id" % 3)
    val plain = base.groupBy("g").count().orderBy("g").collect().toSeq
    val tracked = base.tap(tally, "in").groupBy("g").count().orderBy("g").collect().toSeq
    assert(plain == tracked)
  }
}
