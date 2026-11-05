package jobtally

import org.apache.spark.sql.{Observation, Row}

private[jobtally] object ObservationCompat {

  /**
   * The observed values if the observation has completed with a non-empty result; None if it has not run yet,
   * failed, or was optimized away (an empty result). Never blocks.
   *
   * `Observation.future` has a different element type across Spark releases (a `Row` in 3.5 and 4.3, a `Map` in
   * 4.0), so the value is inspected at runtime instead of binding to one type.
   */
  def result(o: Observation): Option[Map[String, Any]] =
    o.future.value match {
      case Some(scala.util.Success(v)) =>
        (v: Any) match {
          case r: Row if r.length > 0 => Some(r.schema.fieldNames.toSeq.map(n => n -> r.getAs[Any](n)).toMap)
          case m: scala.collection.Map[_, _] if m.nonEmpty => Some(m.iterator.map { case (k, x) => k.toString -> x }.toMap)
          case _ => None
        }
      case _ => None
    }
}
