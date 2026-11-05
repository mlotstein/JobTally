package jobtally

/**
 * Identity of one time series: a metric name plus tags. Tags are sorted by key so that tag order never
 * matters, and the hash is computed once, so lookups in the accumulator are cheap.
 */
final class MetricKey private (val name: String, val level: Level, private val flat: Array[String], private val hash: Int)
    extends Serializable {

  /** Tags as a map (allocates; used at flush time, not on the hot path). */
  def tags: Map[String, String] = {
    val b = Map.newBuilder[String, String]
    var i = 0
    while (i < flat.length) { b += (flat(i) -> flat(i + 1)); i += 2 }
    b.result()
  }

  def isOverflow: Boolean = flat.length == 2 && flat(0) == MetricKey.OverflowTag

  /** The shared bucket that absorbs new tag combinations of this metric once the cap is reached. */
  def overflow: MetricKey = if (isOverflow) this else MetricKey.overflowOf(name, level)

  override def hashCode(): Int = hash
  override def equals(o: Any): Boolean = o match {
    case k: MetricKey => (k eq this) || (k.hash == hash && k.name == name && k.level == level && java.util.Arrays.equals(k.flat.asInstanceOf[Array[AnyRef]], flat.asInstanceOf[Array[AnyRef]]))
    case _ => false
  }
  override def toString: String = s"$name@$level${tags.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString("{", ",", "}")}"
}

object MetricKey {
  val OverflowTag = "__overflow__"

  def apply(name: String, tags: Seq[(String, String)], level: Level = Level.Info): MetricKey = {
    require(name != null && name.nonEmpty, "metric name must not be empty")
    val sorted = if (tags.size <= 1) tags else tags.sortBy(_._1)
    val flat = new Array[String](sorted.size * 2)
    var i = 0
    sorted.foreach { case (k, v) =>
      require(k != null && k.nonEmpty, s"empty tag key on metric '$name'")
      require(v != null, s"null value for tag '$k' on metric '$name'")
      if (i > 0) require(flat(i - 2) != k, s"duplicate tag '$k' on metric '$name'")
      flat(i) = k; flat(i + 1) = v
      i += 2
    }
    new MetricKey(name, level, flat, 31 * (31 * name.hashCode + level.ordinal) + java.util.Arrays.hashCode(flat.asInstanceOf[Array[AnyRef]]))
  }

  private[jobtally] def overflowOf(name: String, level: Level): MetricKey = apply(name, Seq(OverflowTag -> "true"), level)
}

/** Mutable running aggregate for one key. `recorded` is true once a value was recorded (vs only counted). */
final class Stat extends Serializable {
  var count: Long = 0L
  var sum: Double = 0.0
  var min: Double = Double.PositiveInfinity
  var max: Double = Double.NegativeInfinity
  var recorded: Boolean = false

  def addCount(n: Long): Unit = count += n

  def record(v: Double): Unit = {
    count += 1
    sum += v
    if (v < min) min = v
    if (v > max) max = v
    recorded = true
  }

  def mergeFrom(o: Stat): Unit = {
    count += o.count
    if (o.recorded) {
      sum += o.sum
      if (o.min < min) min = o.min
      if (o.max > max) max = o.max
      recorded = true
    }
  }

  def copy(): Stat = { val s = new Stat; s.mergeFrom(this); s.count = count; s }
}
