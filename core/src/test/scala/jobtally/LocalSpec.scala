package jobtally

import org.scalatest.funsuite.AnyFunSuite

/** No SparkSession anywhere in this file. */
class LocalSpec extends AnyFunSuite {

  private def parseLine(s: String)(implicit tally: Tally): Option[Int] =
    try Some(s.toInt) catch { case _: NumberFormatException => tally.atLeastOnce.inc("bad_int", "src" -> "test"); None }

  test("a local Tally records counters and summaries; snapshot reads without resetting") {
    implicit val tally: Tally = Tally.local(attributes = Map("job" -> "t"))
    assert(parseLine("1").contains(1) && parseLine("x").isEmpty && parseLine("y").isEmpty)
    tally.atLeastOnce.record("len", 4.0); tally.atLeastOnce.record("len", 6.0)
    val first = tally.snapshot()
    val bad = first.find(_.name == "bad_int").get
    assert(bad.count.contains(2L) && bad.tags == Map("src" -> "test") && bad.exactness == "at_least_once" && bad.level == "info")
    assert(bad.runAttributes == Map("job" -> "t"))
    val len = first.find(_.name == "len").get
    assert(len.count.contains(2L) && len.sum.contains(10.0) && len.min.contains(4.0) && len.max.contains(6.0))
    parseLine("z")
    assert(tally.snapshot().find(_.name == "bad_int").get.count.contains(3L)) // not reset
    assert(tally.close().find(_.name == "bad_int").get.count.contains(3L))    // close works too, and resets
    assert(tally.snapshot().isEmpty)
  }

  test("with no implicit Tally in scope the code runs and records nothing") {
    assert(parseLine("x").isEmpty) // resolves to Tally.noTally
    assert(Tally.noTally.snapshot().isEmpty)
  }

  test("a local Tally honours levels, and a local implicit wins over the default") {
    val t = Tally.local(minLevel = Level.Warn)
    t.atLeastOnce.inc("info_m"); t.debug.atLeastOnce.inc("dbg"); t.warn.atLeastOnce.inc("warn_m")
    assert(t.snapshot().map(_.name) == Seq("warn_m"))
    implicit val local: Tally = Tally.local()
    parseLine("x")
    assert(local.snapshot().size == 1)
  }

  test("DataFrame helpers on a local Tally fail loudly") {
    intercept[UnsupportedOperationException](Tally.local().observe(null, "s")("m" -> null))
  }
}
