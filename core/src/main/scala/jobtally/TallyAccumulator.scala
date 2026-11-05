package jobtally

import java.util.Collections

import org.apache.spark.util.AccumulatorV2

/**
 * Spark accumulator holding the running aggregate of every metric key.
 *
 * Each task works on its own copy, so updates need no synchronization (one task thread per copy). Copies are
 * merged on the driver as tasks finish. The number of distinct keys is capped on every copy and on every merge;
 * new keys beyond the cap are folded into a per-metric overflow key.
 *
 * Intended to be registered *unnamed*: for a named accumulator Spark calls `value` on every task completion.
 */
final class TallyAccumulator(val maxKeys: Int) extends AccumulatorV2[TallyAccumulator.Update, java.util.Map[MetricKey, Stat]] {
  require(maxKeys > 0, "maxKeys must be positive")

  private val map = new java.util.HashMap[MetricKey, Stat]()

  private def statFor(key: MetricKey): Stat = {
    var s = map.get(key)
    if (s eq null) {
      val k = if (!key.isOverflow && map.size >= maxKeys) key.overflow else key
      s = if (k eq key) null else map.get(k)
      if (s eq null) { s = new Stat; map.put(k, s) }
    }
    s
  }

  /** Hot path: add `n` to the key's count. */
  def incr(key: MetricKey, n: Long): Unit = statFor(key).addCount(n)

  /** Hot path: record one value (count + sum + min + max). */
  def record(key: MetricKey, v: Double): Unit = statFor(key).record(v)

  override def isZero: Boolean = map.isEmpty

  override def copy(): TallyAccumulator = {
    val c = new TallyAccumulator(maxKeys)
    map.forEach((k, s) => c.map.put(k, s.copy()))
    c
  }

  override def reset(): Unit = map.clear()

  override def add(u: TallyAccumulator.Update): Unit =
    if (u.recordedValue.isDefined) record(u.key, u.recordedValue.get) else incr(u.key, u.count)

  override def merge(other: AccumulatorV2[TallyAccumulator.Update, java.util.Map[MetricKey, Stat]]): Unit = other match {
    case o: TallyAccumulator => o.map.forEach((k, s) => statFor(k).mergeFrom(s))
    case _ => throw new UnsupportedOperationException(s"cannot merge ${other.getClass.getName}")
  }

  /** Read-only view; O(1). */
  override def value: java.util.Map[MetricKey, Stat] = Collections.unmodifiableMap(map)

  private[jobtally] def size: Int = map.size
}

object TallyAccumulator {
  /** Update message for the generic `add` API; the handles bypass this and call `incr`/`record` directly. */
  final case class Update(key: MetricKey, count: Long, recordedValue: Option[Double] = None)
}
