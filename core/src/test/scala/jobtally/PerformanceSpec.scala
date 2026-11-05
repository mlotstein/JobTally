package jobtally

import org.scalatest.funsuite.AnyFunSuite

/** Complexity guards: fit time ~ size^k; linear code gives k near 1, quadratic near 2. */
class PerformanceSpec extends AnyFunSuite with SparkTestBase {

  private val MaxExponent = 1.5
  private val sizes = Seq(50000, 100000, 200000, 400000, 800000)

  test("the detector flags quadratic work") {
    // All-pairs work with a loop-carried multiply-add dependency: inherently quadratic, and the JIT can neither
    // vectorize it nor hoist anything out of it.
    val k = Scaling.exponent(Seq(1000, 2000, 4000, 8000, 16000)) { n =>
      val a = Array.tabulate(n)(i => i * 7 + 1)
      () => {
        var t = 1L; var i = 0
        while (i < n) { var j = 0; while (j < n) { t = t * 31 + (a(i) ^ a(j)); j += 1 }; i += 1 }
        t
      }
    }
    info(f"control exponent: $k%.2f")
    assert(k > 1.7)
  }

  test("updates to one key scale linearly with the number of updates") {
    val key = MetricKey("m", Seq("a" -> "b"))
    val k = Scaling.exponent(Seq(500000, 1000000, 2000000, 4000000, 8000000)) { n =>
      val acc = new TallyAccumulator(100); () => { var i = 0; while (i < n) { acc.incr(key, 1); i += 1 } }
    }
    info(f"single-key update exponent: $k%.2f")
    assert(k < MaxExponent)
  }

  test("updates over many distinct keys scale linearly") {
    val k = Scaling.exponent(sizes) { n =>
      val keys = Array.tabulate(n)(i => MetricKey("m", Seq("id" -> i.toString)))
      () => { val acc = new TallyAccumulator(Int.MaxValue); var i = 0; while (i < n) { acc.incr(keys(i), 1); i += 1 } }
    }
    info(f"many-key update exponent: $k%.2f")
    assert(k < MaxExponent)
  }

  test("merging accumulators scales linearly with the number of keys") {
    val k = Scaling.exponent(sizes) { n =>
      val src = new TallyAccumulator(Int.MaxValue)
      (0 until n).foreach(i => src.incr(MetricKey("m", Seq("id" -> i.toString)), 1))
      () => new TallyAccumulator(Int.MaxValue).merge(src)
    }
    info(f"merge exponent: $k%.2f")
    assert(k < MaxExponent)
  }

  test("capped accumulators stay bounded however many distinct keys arrive, at linear cost") {
    val k = Scaling.exponent(sizes) { n =>
      val keys = Array.tabulate(n)(i => MetricKey("m", Seq("id" -> i.toString)))
      () => { val acc = new TallyAccumulator(1000); var i = 0; while (i < n) { acc.incr(keys(i), 1); i += 1 }; assert(acc.size <= 1001) }
    }
    info(f"capped update exponent: $k%.2f")
    assert(k < MaxExponent)
  }

  test("flushing scales linearly with the number of keys") {
    val k = Scaling.exponent(Seq(20000, 40000, 80000, 160000, 320000)) { n =>
      val t = Tally(spark, Seq(new InMemorySink), maxKeys = Int.MaxValue)
      (0 until n).foreach(i => t.atLeastOnce.inc("m", "id" -> i.toString))
      () => { t.flush(); (0 until n).foreach(i => t.atLeastOnce.inc("m", "id" -> i.toString)) } // refill so every rep flushes n keys
    }
    info(f"flush exponent: $k%.2f")
    assert(k < MaxExponent)
  }
}
