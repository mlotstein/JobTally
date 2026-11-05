package jobtally

import scala.collection.mutable

import org.apache.spark.sql.{SaveMode, SparkSession}
import org.slf4j.LoggerFactory

/** Destination for flushed metrics. Called on the driver with the rows of one flush (never empty). */
trait MetricsSink {
  def write(spark: SparkSession, rows: Seq[MetricRow]): Unit
}

/** Keeps rows in memory; for tests. */
final class InMemorySink extends MetricsSink {
  private val buf = mutable.ArrayBuffer.empty[MetricRow]
  def write(spark: SparkSession, rows: Seq[MetricRow]): Unit = buf.synchronized { buf ++= rows }
  def rows: Seq[MetricRow] = buf.synchronized(buf.toVector)
  def clear(): Unit = buf.synchronized(buf.clear())
}

/** Logs one line per row. */
final class LogSink(loggerName: String = "jobtally.metrics") extends MetricsSink {
  @transient private lazy val log = LoggerFactory.getLogger(loggerName)
  def write(spark: SparkSession, rows: Seq[MetricRow]): Unit = rows.foreach { r =>
    log.info(s"${r.name}${r.tags.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString("{", ",", "}")} " +
      s"level=${r.level} kind=${r.kind} exactness=${r.exactness} count=${r.count.getOrElse("-")} sum=${r.sum.getOrElse("-")}")
  }
}

/** Appends the rows to a table (`saveAsTable`), creating it on first use. Prefer one table per team or job family. */
final class TableSink(table: String, mode: SaveMode = SaveMode.Append) extends MetricsSink {
  def write(spark: SparkSession, rows: Seq[MetricRow]): Unit =
    MetricRow.toDataFrame(spark, rows).write.mode(mode).saveAsTable(table)
}

/** Appends the rows as files at `path`. */
final class PathSink(path: String, format: String = "parquet", mode: SaveMode = SaveMode.Append) extends MetricsSink {
  def write(spark: SparkSession, rows: Seq[MetricRow]): Unit =
    MetricRow.toDataFrame(spark, rows).coalesce(1).write.mode(mode).format(format).save(path)
}
