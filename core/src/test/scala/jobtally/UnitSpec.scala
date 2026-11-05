package jobtally

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}

import org.scalatest.funsuite.AnyFunSuite

class UnitSpec extends AnyFunSuite {

  private def roundTrip[A](a: A): A = {
    val bos = new ByteArrayOutputStream
    val out = new ObjectOutputStream(bos); out.writeObject(a); out.close()
    new ObjectInputStream(new ByteArrayInputStream(bos.toByteArray)).readObject().asInstanceOf[A]
  }

  test("MetricKey ignores tag order and compares by value") {
    val a = MetricKey("m", Seq("x" -> "1", "y" -> "2"))
    val b = MetricKey("m", Seq("y" -> "2", "x" -> "1"))
    assert(a == b && a.hashCode == b.hashCode)
    assert(a != MetricKey("m", Seq("x" -> "1", "y" -> "3")))
    assert(a != MetricKey("n", Seq("x" -> "1", "y" -> "2")))
    assert(a.tags == Map("x" -> "1", "y" -> "2"))
  }

  test("MetricKey validates its input") {
    intercept[IllegalArgumentException](MetricKey("", Nil))
    intercept[IllegalArgumentException](MetricKey("m", Seq("" -> "v")))
    intercept[IllegalArgumentException](MetricKey("m", Seq("k" -> null)))
    intercept[IllegalArgumentException](MetricKey("m", Seq("k" -> "1", "k" -> "2")))
  }

  test("MetricKey survives serialization") {
    val k = MetricKey("m", Seq("x" -> "1"))
    val k2 = roundTrip(k)
    assert(k2 == k && k2.hashCode == k.hashCode)
  }

  test("accumulator counts, records, and merges") {
    val k1 = MetricKey("c", Nil); val k2 = MetricKey("s", Seq("t" -> "a"))
    val a = new TallyAccumulator(100); val b = new TallyAccumulator(100)
    a.incr(k1, 2); a.record(k2, 1.5); b.incr(k1, 3); b.record(k2, 4.5); b.record(k2, -1.0)
    a.merge(b)
    assert(a.value.get(k1).count == 5 && !a.value.get(k1).recorded)
    val s = a.value.get(k2)
    assert(s.count == 3 && s.sum == 5.0 && s.min == -1.0 && s.max == 4.5 && s.recorded)
  }

  test("copy is independent, reset clears, isZero tracks emptiness") {
    val k = MetricKey("c", Nil)
    val a = new TallyAccumulator(10)
    assert(a.isZero)
    a.incr(k, 1)
    val c = a.copy()
    a.incr(k, 1)
    assert(!a.isZero && c.value.get(k).count == 1 && a.value.get(k).count == 2)
    a.reset()
    assert(a.isZero && c.value.get(k).count == 1)
  }

  test("cardinality cap folds new tag combinations into one overflow key per metric, preserving totals") {
    val a = new TallyAccumulator(5)
    (0 until 1000).foreach(i => a.incr(MetricKey("m", Seq("id" -> i.toString)), 1))
    a.incr(MetricKey("other", Nil), 1) // a different metric also overflows rather than growing the map unboundedly
    assert(a.size <= 5 + 2)
    assert(a.value.get(MetricKey("m", Seq("__overflow__" -> "true"))).count == 995)
    var total = 0L
    a.value.forEach((k, s) => if (k.name == "m") total += s.count)
    assert(total == 1000)
  }

  test("cap is also enforced when merging copies from many tasks") {
    val driver = new TallyAccumulator(5)
    (0 until 50).foreach { t =>
      val task = new TallyAccumulator(5)
      (0 until 5).foreach(i => task.incr(MetricKey("m", Seq("id" -> s"$t-$i")), 1))
      driver.merge(task)
    }
    assert(driver.size <= 6)
    var total = 0L
    driver.value.forEach((_, s) => total += s.count)
    assert(total == 250)
  }

  test("existing keys keep updating after the cap is reached") {
    val a = new TallyAccumulator(2)
    val k = MetricKey("m", Seq("id" -> "0"))
    a.incr(k, 1); a.incr(MetricKey("m", Seq("id" -> "1")), 1)
    a.incr(MetricKey("m", Seq("id" -> "2")), 1)
    a.incr(k, 4)
    assert(a.value.get(k).count == 5)
  }

  test("generic add API matches the hot-path methods") {
    val a = new TallyAccumulator(10); val k = MetricKey("m", Nil)
    a.add(TallyAccumulator.Update(k, 3))
    a.add(TallyAccumulator.Update(k, 0, Some(2.0)))
    assert(a.value.get(k).count == 4 && a.value.get(k).sum == 2.0)
  }
}
