package jobtally

/**
 * Severity of a metric. Ordered `Debug < Info < Warn < Error`. A [[Tally]] built with `minLevel = Warn` turns every
 * metric below `Warn` into a no-op (no accumulator update, no `observe` attached). The level is part of the metric's
 * identity and is written to the `level` column of each row.
 */
sealed abstract class Level(val ordinal: Int, val name: String) extends Ordered[Level] with Serializable {
  def compare(that: Level): Int = Integer.compare(ordinal, that.ordinal)
  override def toString: String = name
}

object Level {
  case object Debug extends Level(0, "debug")
  case object Info extends Level(1, "info")
  case object Warn extends Level(2, "warn")
  case object Error extends Level(3, "error")

  val all: Seq[Level] = Seq(Debug, Info, Warn, Error)

  def parse(s: String): Level =
    all.find(_.name == s.toLowerCase).getOrElse(throw new IllegalArgumentException(s"Unknown level '$s'; expected one of ${all.map(_.name).mkString(", ")}"))
}
