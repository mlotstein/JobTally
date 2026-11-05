package jobtally

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._

/**
 * Join-quality metrics for equi-joins, all exact (built on `observe`). For a join with `scope = s`:
 *
 *  - `s.left.rows`, `s.left.null_keys`: rows entering from the left, and how many have a null in any join key
 *    (null keys never match).
 *  - `s.right.rows`, `s.right.null_keys`: same for the right side.
 *  - `s.out.rows`: rows leaving the join (output / left.rows is the fan-out).
 *  - `s.out.unmatched_left` (left and full outer joins): left rows with no match on the right.
 *  - `s.out.unmatched_right` (right and full outer joins): right rows with no match on the left.
 *
 * Each row also has the tag `join_type`. The join's result has exactly the schema of the plain join: the marker
 * columns used to detect unmatched rows are dropped.
 */
private[jobtally] object JoinMetrics {

  private sealed trait Kind
  private case object Inner extends Kind
  private case object LeftOuter extends Kind
  private case object RightOuter extends Kind
  private case object FullOuter extends Kind
  private case object Semi extends Kind
  private case object Anti extends Kind

  private def kindOf(joinType: String): (Kind, String) = joinType.toLowerCase.replace("_", "") match {
    case "inner"                  => (Inner, "inner")
    case "left" | "leftouter"     => (LeftOuter, "left")
    case "right" | "rightouter"   => (RightOuter, "right")
    case "full" | "outer" | "fullouter" => (FullOuter, "full")
    case "semi" | "leftsemi"      => (Semi, "left_semi")
    case "anti" | "leftanti"      => (Anti, "left_anti")
    case other => throw new IllegalArgumentException(s"Unsupported join type for tracking: '$joinType' (got '$other')")
  }

  /** Backtick-quotes a top-level column name so dots in names are not parsed as nested access. */
  def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  def join(tally: Tally, left: DataFrame, right: DataFrame, on: Seq[(String, String)], joinType: String,
           scope: String, tags: Map[String, String]): DataFrame = {
    require(on.nonEmpty, "at least one join key pair is required")
    val (kind, typeName) = kindOf(joinType)
    val allTags = (tags + ("join_type" -> typeName)).toSeq

    if (!tally.enabled) {
      left.join(right, on.map { case (l, r) => left.col(quote(l)) === right.col(quote(r)) }.reduce(_ && _), typeName)
    } else {
      def nullKey(side: Seq[String]): Column = side.map(c => col(quote(c)).isNull).reduce(_ || _)

      val lo = tally.observe(left, s"$scope.left", allTags: _*)(
        "rows" -> count(lit(1)), "null_keys" -> count(when(nullKey(on.map(_._1)), lit(1))))
      val ro = tally.observe(right, s"$scope.right", allTags: _*)(
        "rows" -> count(lit(1)), "null_keys" -> count(when(nullKey(on.map(_._2)), lit(1))))

      val cond = on.map { case (l, r) => lo.col(quote(l)) === ro.col(quote(r)) }.reduce(_ && _)

      val id = java.lang.Long.toHexString(System.nanoTime())
      val markL = s"__jobtally_l_$id"
      val markR = s"__jobtally_r_$id"
      val needL = kind == RightOuter || kind == FullOuter // detects right rows with no left match
      val needR = kind == LeftOuter || kind == FullOuter  // detects left rows with no right match

      val l = if (needL) lo.withColumn(markL, lit(true)) else lo
      val r = if (needR) ro.withColumn(markR, lit(true)) else ro
      val joined = l.join(r, cond, typeName)

      val outMetrics = Seq("rows" -> count(lit(1))) ++
        (if (needR) Seq("unmatched_left" -> count(when(col(markR).isNull, lit(1)))) else Nil) ++
        (if (needL) Seq("unmatched_right" -> count(when(col(markL).isNull, lit(1)))) else Nil)

      val observed = tally.observe(joined, s"$scope.out", allTags: _*)(outMetrics: _*)
      val markers = Seq(markL, markR).filter(m => observed.columns.contains(m))
      if (markers.isEmpty) observed else observed.drop(markers: _*)
    }
  }
}
