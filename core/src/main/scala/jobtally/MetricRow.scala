package jobtally

import java.time.Instant

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._

/** Identity of one execution of a job, attached to every emitted row. */
final case class RunInfo(runId: String, applicationId: String, attributes: Map[String, String])

/** One aggregated metric as written to a sink. */
final case class MetricRow(
    runId: String,
    applicationId: String,
    ts: Instant,
    name: String,
    tags: Map[String, String],
    kind: String,
    exactness: String,
    level: String,
    count: Option[Long],
    sum: Option[Double],
    min: Option[Double],
    max: Option[Double],
    runAttributes: Map[String, String]
) {
  def toRow: Row = Row(
    runId, applicationId, ts, name, tags, kind, exactness, level,
    count.map(Long.box).orNull, sum.map(Double.box).orNull, min.map(Double.box).orNull, max.map(Double.box).orNull,
    runAttributes
  )
}

object MetricRow {
  val Counter = "counter"
  val SummaryKind = "summary"
  val Observed = "observed"

  /** Numbers are exact (observed metrics, library bookkeeping). */
  val Exact = "exact"
  /** Accumulator metrics: exact only if every update ran inside an action; may double count inside transformations. */
  val AtLeastOnce = "at_least_once"

  val schema: StructType = StructType(Seq(
    StructField("run_id", StringType),
    StructField("application_id", StringType),
    StructField("ts", TimestampType),
    StructField("name", StringType),
    StructField("tags", MapType(StringType, StringType)),
    StructField("kind", StringType),
    StructField("exactness", StringType),
    StructField("level", StringType),
    StructField("count", LongType),
    StructField("sum", DoubleType),
    StructField("min", DoubleType),
    StructField("max", DoubleType),
    StructField("run_attributes", MapType(StringType, StringType))
  ))

  def toDataFrame(spark: SparkSession, rows: Seq[MetricRow]): DataFrame =
    spark.createDataFrame(java.util.Arrays.asList(rows.map(_.toRow): _*), schema)
}
