package jobtally

import org.scalatest.funsuite.AnyFunSuite

import jobtally.syntax._

class JoinSpec extends AnyFunSuite with SparkTestBase {

  import spark.implicits._

  private def left = Seq[(Option[Int], String)]((Some(1), "a"), (Some(2), "b"), (Some(3), "c"), (None, "d")).toDF("id", "v")
  private def right = Seq[(Option[Int], String)]((Some(1), "x"), (Some(1), "y"), (Some(3), "z"), (None, "q"), (Some(5), "r")).toDF("rid", "w")

  private def run(joinType: String, scope: String = "j") = {
    val tally = Tally(spark)
    val out = left.trackedJoin(tally, right, Seq("id" -> "rid"), joinType, scope)
    val data = out.collect().map(_.toString).sorted.toSeq
    (data, out.columns.toSeq, tally.close())
  }

  private def plain(joinType: String) = {
    val l = left; val r = right
    val out = l.join(r, l("id") === r("rid"), joinType)
    (out.collect().map(_.toString).sorted.toSeq, out.columns.toSeq)
  }

  for ((jt, plainName) <- Seq("inner" -> "inner", "left" -> "left", "right" -> "right", "full" -> "full", "left_semi" -> "left_semi", "left_anti" -> "left_anti")) {
    test(s"$jt join returns exactly the plain join's rows and columns (no marker columns leak)") {
      val (data, cols, _) = run(jt)
      val (pData, pCols) = plain(plainName)
      assert(data == pData && cols == pCols)
    }
  }

  test("left join metrics") {
    val (_, _, m) = run("left")
    assert(countOf(m, "j.left.rows") == 4 && countOf(m, "j.left.null_keys") == 1)
    assert(countOf(m, "j.right.rows") == 5 && countOf(m, "j.right.null_keys") == 1)
    assert(countOf(m, "j.out.rows") == 5)
    assert(countOf(m, "j.out.unmatched_left") == 2) // id 2 and the null key
    assert(countOf(m, "j.out.unmatched_right") == -1) // not defined for a left join
    assert(m.filter(_.name.startsWith("j.")).forall(_.tags == Map("join_type" -> "left")))
  }

  test("inner join metrics: fan-out is derivable from rows in/out") {
    val (_, _, m) = run("inner")
    assert(countOf(m, "j.out.rows") == 3 && countOf(m, "j.left.rows") == 4)
    assert(countOf(m, "j.out.unmatched_left") == -1 && countOf(m, "j.out.unmatched_right") == -1)
  }

  test("right join metrics") {
    val (_, _, m) = run("right")
    assert(countOf(m, "j.out.rows") == 5 && countOf(m, "j.out.unmatched_right") == 2) // null key and id 5
    assert(countOf(m, "j.out.unmatched_left") == -1)
  }

  test("full outer join metrics") {
    val (_, _, m) = run("full")
    assert(countOf(m, "j.out.rows") == 7)
    assert(countOf(m, "j.out.unmatched_left") == 2 && countOf(m, "j.out.unmatched_right") == 2)
  }

  test("semi and anti join metrics") {
    assert(countOf(run("left_semi")._3, "j.out.rows") == 2)
    assert(countOf(run("left_anti")._3, "j.out.rows") == 2)
    assert(countOf(run("semi")._3, "j.left.rows") == 4)
  }

  test("composite keys: a null in any key column counts as a null key") {
    val l = Seq[(Option[Int], Option[Int])]((Some(1), Some(1)), (Some(1), None), (None, Some(2))).toDF("a", "b")
    val r = Seq((1, 1), (2, 2)).toDF("c", "d")
    val tally = Tally(spark)
    val out = l.trackedJoin(tally, r, Seq("a" -> "c", "b" -> "d"), "left", "k")
    assert(out.count() == 3)
    val m = tally.close()
    assert(countOf(m, "k.left.null_keys") == 2 && countOf(m, "k.out.unmatched_left") == 2)
  }

  test("same-named key columns on both sides") {
    val l = Seq((1, "a"), (2, "b")).toDF("id", "v")
    val r = Seq((1, "x")).toDF("id", "w")
    val tally = Tally(spark)
    val out = l.trackedJoin(tally, r, Seq("id" -> "id"), "left", "same")
    val plainOut = l.join(r, l("id") === r("id"), "left")
    assert(out.columns.toSeq == plainOut.columns.toSeq)
    assert(out.collect().map(_.toString).sorted.toSeq == plainOut.collect().map(_.toString).sorted.toSeq)
    assert(countOf(tally.close(), "same.out.unmatched_left") == 1)
  }

  test("column names with dots are handled") {
    val l = Seq((1, "a")).toDF("a.b", "v")
    val r = Seq((1, "x")).toDF("c.d", "w")
    val tally = Tally(spark)
    assert(l.trackedJoin(tally, r, Seq("a.b" -> "c.d"), "inner", "dots").count() == 1)
    assert(countOf(tally.close(), "dots.out.rows") == 1)
  }

  test("user tags are added alongside join_type") {
    val tally = Tally(spark)
    left.trackedJoin(tally, right, Seq("id" -> "rid"), "inner", "t", Map("src" -> "orders")).collect()
    assert(tally.close().filter(_.name.startsWith("t.")).forall(_.tags == Map("src" -> "orders", "join_type" -> "inner")))
  }

  test("disabled tally gives the plain join") {
    val out = left.trackedJoin(Tally.disabled, right, Seq("id" -> "rid"), "left", "off")
    assert(out.collect().map(_.toString).sorted.toSeq == plain("left")._1)
  }

  test("unsupported join types and empty keys are rejected") {
    intercept[IllegalArgumentException](left.trackedJoin(Tally.disabled, right, Seq("id" -> "rid"), "cross", "x"))
    intercept[IllegalArgumentException](left.trackedJoin(Tally.disabled, right, Nil, "inner", "x"))
  }

  test("joins feed a downstream table queryable with SQL") {
    val tally = Tally(spark, Seq(new TableSink("tally_join_metrics")), runId = "jr")
    left.trackedJoin(tally, right, Seq("id" -> "rid"), "left", "orders_customers").collect()
    tally.close()
    val rate = spark.sql(
      """select 1.0 - max(case when name = 'orders_customers.out.unmatched_left' then `count` end)
        |            / max(case when name = 'orders_customers.left.rows' then `count` end) as match_rate
        |from tally_join_metrics where run_id = 'jr'""".stripMargin).head().getDouble(0)
    assert(rate == 0.5)
  }
}
