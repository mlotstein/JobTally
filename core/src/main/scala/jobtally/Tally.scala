package jobtally

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.control.NonFatal

import org.apache.spark.sql.{Column, DataFrame, Observation, SparkSession}
import org.apache.spark.sql.functions._
import org.slf4j.LoggerFactory

/** Pre-resolved handle for a counter: the tag lookup is done once, so each `inc` is a single map update. */
final class Counter private[jobtally] (acc: TallyAccumulator, key: MetricKey) extends Serializable {
  def inc(): Unit = if (acc ne null) acc.incr(key, 1L)
  def inc(n: Long): Unit = if (acc ne null) acc.incr(key, n)
}

/** Pre-resolved handle for a summary (count, sum, min, max of recorded values). */
final class Summary private[jobtally] (acc: TallyAccumulator, key: MetricKey) extends Serializable {
  def record(v: Double): Unit = if (acc ne null) acc.record(key, v)
}

/**
 * Accumulator-backed metrics, usable on executors. Reached through [[Tally.atLeastOnce]] so the guarantee is visible
 * at every call site: these counts are exact when updated inside actions (e.g. `foreach`) but may double count
 * inside transformations (recomputation of uncached data, and potentially speculation or stage resubmission). Rows are emitted with
 * `exactness = at_least_once`.
 */
final class AtLeastOnce private[jobtally] (acc: TallyAccumulator, level: Level, minLevel: Level) extends Serializable {
  // below minLevel (or disabled) every call is a no-op
  private val enabled: Boolean = (acc ne null) && level >= minLevel

  def counter(name: String, tags: (String, String)*): Counter =
    if (enabled) new Counter(acc, MetricKey(name, tags, level)) else new Counter(null, null)

  def summary(name: String, tags: (String, String)*): Summary =
    if (enabled) new Summary(acc, MetricKey(name, tags, level)) else new Summary(null, null)

  /** Adds 1 to the counter. For hot loops prefer a [[counter]] handle, which avoids building the key per call. */
  def inc(name: String, tags: (String, String)*): Unit = if (enabled) acc.incr(MetricKey(name, tags, level), 1L)

  def add(name: String, n: Long, tags: (String, String)*): Unit = if (enabled) acc.incr(MetricKey(name, tags, level), n)

  def record(name: String, value: Double, tags: (String, String)*): Unit =
    if (enabled) acc.record(MetricKey(name, tags, level), value)
}

private[jobtally] final case class PendingObservation(scope: String, tags: Seq[(String, String)], level: Level, observation: Observation)

/** Driver-side state shared by a [[Tally]] and its level views (`tally.warn` etc.). */
private[jobtally] final class TallyState {
  val pending = mutable.ArrayBuffer.empty[PendingObservation]
  val seq = new AtomicInteger(0)
}

/**
 * Entry point. Create one per job run on the driver; use it anywhere (it is `Serializable`, so closures may
 * capture it), and call [[close]] when all actions are done.
 *
 * The accumulator metrics live under [[atLeastOnce]] and work on executors.
 * Everything else (`observe`, `flush`, `close`, joins) is driver-only and fails clearly if called elsewhere.
 *
 * Exactness: metrics from `observe` and the helpers built on it are exact. Accumulator metrics (`atLeastOnce`)
 * are exact when updated inside actions (e.g. `foreach`) and at-least-once inside transformations (recomputing
 * uncached data counts twice; speculative execution and stage resubmission can too); they are always labelled `at_least_once`.
 */
final class Tally private (
    @transient private val spark: SparkSession,
    val runInfo: RunInfo,
    private val acc: TallyAccumulator, // null when disabled
    @transient private val sinks: Seq[MetricsSink],
    @transient private val observationTimeout: FiniteDuration,
    val minLevel: Level,
    val level: Level,
    @transient private val state: TallyState,
    private val local: Boolean
) extends Serializable {

  @transient private lazy val log = LoggerFactory.getLogger(classOf[Tally])
  private def pending = state.pending
  private def seq = state.seq

  /** False for [[Tally.disabled]]. */
  private def live: Boolean = acc ne null

  /** True if metrics recorded through this Tally are kept: it is not disabled and its level reaches `minLevel`. */
  val enabled: Boolean = (acc ne null) && level >= minLevel

  /**
   * A view of this Tally whose metrics carry `level`. It shares the accumulator, observations and sinks, so metrics
   * from all views are flushed together by any of them. Typical use: `tally.warn.atLeastOnce.inc("bad_row")`,
   * `df.tallyWhere(tally.error, ...)`. Plain `tally` is the `info` view.
   */
  def at(l: Level): Tally =
    if (l == level) this else new Tally(spark, runInfo, acc, sinks, observationTimeout, minLevel, l, state, local)
  def debug: Tally = at(Level.Debug)
  def info: Tally = at(Level.Info)
  def warn: Tally = at(Level.Warn)
  def error: Tally = at(Level.Error)

  private def requireDriver(): Unit =
    if (live && !local && spark == null) throw new IllegalStateException("This Tally method can only be called on the driver")

  // ---- accumulator metrics (usable on executors) -------------------------------------------------------

  /** Counters and summaries that may double count inside transformations; see [[AtLeastOnce]]. */
  val atLeastOnce: AtLeastOnce = new AtLeastOnce(acc, level, minLevel)

  // ---- exact metrics over DataFrames (driver-only) -----------------------------------------------------

  /**
   * Attaches exact aggregate metrics to `df` through `Dataset.observe`; the returned DataFrame has the same
   * rows and schema. Each `(metric, aggregate)` is emitted as `<scope>.<metric>`. Like all observations, only the
   * first action on the returned DataFrame is counted.
   */
  def observe(df: DataFrame, scope: String, tags: (String, String)*)(metrics: (String, Column)*): DataFrame = {
    require(metrics.nonEmpty, "at least one metric is required")
    require(scope.nonEmpty, "scope must not be empty")
    if (!enabled) df
    else {
      if (local) throw new UnsupportedOperationException(
        "observe/tap/join need Spark; a Tally.local() supports only atLeastOnce metrics")
      requireDriver()
      val obs = new Observation(s"jobtally.${runInfo.runId}.${seq.incrementAndGet()}.$scope")
      val cols = metrics.map { case (n, c) => c.as(n) }
      val out = df.observe(obs, cols.head, cols.tail: _*)
      pending.synchronized { pending += PendingObservation(scope, tags.toVector, level, obs) }
      out
    }
  }

  /** Exact row count checkpoint, emitted as `<scope>.rows`. */
  def tap(scope: String, tags: (String, String)*): DataFrame => DataFrame =
    df => observe(df, scope, tags: _*)("rows" -> count(lit(1)))

  /** Exact count of rows where `cond` is true, emitted as `<scope>.<metric>`. */
  def countWhere(df: DataFrame, scope: String, metric: String, cond: Column, tags: (String, String)*): DataFrame =
    observe(df, scope, tags: _*)(metric -> count(when(cond, lit(1))))

  /** Row count plus the number of nulls in each column: `<scope>.rows`, `<scope>.null.<column>`. */
  def nullCounts(scope: String, columns: Seq[String], tags: (String, String)*): DataFrame => DataFrame =
    df => observe(df, scope, tags: _*)(
      ("rows" -> count(lit(1))) +: columns.map(c => s"null.$c" -> count(when(col(JoinMetrics.quote(c)).isNull, lit(1)))): _*)

  /** Equi-join that records join-quality metrics (see [[JoinMetrics]]). The result equals the plain join. */
  def join(left: DataFrame, right: DataFrame, on: Seq[(String, String)], joinType: String, scope: String,
           tags: Map[String, String] = Map.empty): DataFrame =
    JoinMetrics.join(this, left, right, on, joinType, scope, tags)

  // ---- flushing (driver-only) --------------------------------------------------------------------------

  /** Emits everything recorded since the last flush to the sinks, then resets. Call after actions have finished. */
  def flush(): Seq[MetricRow] = flushInternal(finalFlush = false)

  /**
   * Current accumulator metrics as rows, without resetting or writing to sinks; call it repeatedly. Observed (exact)
   * metrics are not included, since they only exist after a flush. Meant for tests, mostly with [[Tally.local]].
   */
  def snapshot(): Seq[MetricRow] = {
    if (!live) Seq.empty
    else {
      requireDriver()
      val now = Instant.now()
      val rows = mutable.ArrayBuffer.empty[MetricRow]
      acc.value.forEach { (k, st) => rows += accumulatorRow(k, st, now) }
      rows.toVector.sortBy(r => (r.name, r.level, r.tags.toSeq.sorted.toString))
    }
  }

  private def accumulatorRow(k: MetricKey, st: Stat, now: Instant): MetricRow =
    if (st.recorded) MetricRow(runInfo.runId, runInfo.applicationId, now, k.name, k.tags, MetricRow.SummaryKind, MetricRow.AtLeastOnce,
      k.level.name, Some(st.count), Some(st.sum), Some(st.min), Some(st.max), runInfo.attributes)
    else MetricRow(runInfo.runId, runInfo.applicationId, now, k.name, k.tags, MetricRow.Counter, MetricRow.AtLeastOnce,
      k.level.name, Some(st.count), None, None, None, runInfo.attributes)

  /** Final flush: like [[flush]], and also reports observations that never completed. */
  def close(): Seq[MetricRow] = flushInternal(finalFlush = true)

  /** Runs `body`, then closes. Exceptions from `body` take priority over exceptions from closing. */
  def scoped[A](body: => A): A = {
    val result = try body catch {
      case NonFatal(e) =>
        try close() catch { case NonFatal(c) => e.addSuppressed(c) }
        throw e
    }
    close()
    result
  }

  /**
   * Observation results are delivered asynchronously through Spark's listener bus, so right after an action an
   * observation can still look incomplete. A trivial observed query goes through the same path; once it has been
   * delivered, everything queued before it has been too. Observations still incomplete afterwards really have
   * not run. Never waits when nothing is pending.
   */
  private def awaitDelivery(): Unit = {
    val anyIncomplete = pending.synchronized(pending.exists(p => ObservationCompat.result(p.observation).isEmpty))
    if (anyIncomplete) {
      val sentinel = new Observation(s"jobtally.sentinel.${runInfo.runId}.${seq.incrementAndGet()}")
      spark.sql("select 1 as x").observe(sentinel, count(lit(1)).as("n")).collect()
      try Await.ready(sentinel.future, observationTimeout)
      catch { case _: java.util.concurrent.TimeoutException =>
        log.warn(s"Timed out after $observationTimeout waiting for observed metrics to be delivered") }
    }
  }

  private def flushInternal(finalFlush: Boolean): Seq[MetricRow] = {
    if (!live) Seq.empty
    else {
      requireDriver()
      awaitDelivery()
      val now = Instant.now()
      val rows = mutable.ArrayBuffer.empty[MetricRow]
      def row(name: String, tags: Map[String, String], kind: String, exactness: String, lvl: Level, c: Option[Long], s: Option[Double],
              mn: Option[Double], mx: Option[Double]): MetricRow =
        MetricRow(runInfo.runId, runInfo.applicationId, now, name, tags, kind, exactness, lvl.name, c, s, mn, mx, runInfo.attributes)

      var overflowed = Set.empty[String]
      acc.value.forEach { (k, st) =>
        if (k.isOverflow) overflowed += k.name
        rows += accumulatorRow(k, st, now)
      }
      overflowed.foreach(n => log.warn(s"Metric '$n' exceeded ${acc.maxKeys} distinct tag combinations; extras were folded into {${MetricKey.OverflowTag}=true}"))

      val consumed = mutable.ArrayBuffer.empty[PendingObservation]
      pending.synchronized {
        pending.foreach { p =>
          ObservationCompat.result(p.observation) match {
            case Some(values) =>
              values.toSeq.sortBy(_._1).foreach { case (metric, v) =>
                val name = s"${p.scope}.$metric"
                v match {
                  case n @ (_: Long | _: Int | _: Short | _: Byte) => rows += row(name, p.tags.toMap, MetricRow.Observed, MetricRow.Exact, p.level, Some(n.asInstanceOf[Number].longValue()), None, None, None)
                  case n: Number => rows += row(name, p.tags.toMap, MetricRow.Observed, MetricRow.Exact, p.level, None, Some(n.doubleValue()), None, None)
                  case _ => () // null (e.g. max over no rows) carries no information
                }
              }
              consumed += p
            case None if finalFlush =>
              rows += row("jobtally.observation_missing", p.tags.toMap + ("scope" -> p.scope), MetricRow.Counter, MetricRow.Exact, Level.Warn, Some(1L), None, None, None)
              consumed += p
            case None => ()
          }
        }
      }

      val ordered = rows.toVector.sortBy(r => (r.name, r.tags.toSeq.sorted.toString))
      if (ordered.nonEmpty && sinks.nonEmpty) {
        val failures = sinks.flatMap(s => try { s.write(spark, ordered); None } catch { case NonFatal(e) => Some(e) })
        if (failures.nonEmpty) {
          val first = failures.head
          failures.tail.foreach(first.addSuppressed)
          throw first // nothing is reset, so flush() can be retried
        }
      }
      acc.reset()
      pending.synchronized { pending --= consumed }
      ordered
    }
  }
}

object Tally {
  val DefaultMaxKeys = 10000

  /**
   * @param maxKeys cap on distinct (name, tags) per accumulator copy; beyond it, new combinations of a metric
   *                are folded into an overflow bucket.
   * @param minLevel metrics below this level are no-ops. Default `Info`, so `debug` metrics cost nothing unless asked for.
   * @param observationTimeout upper bound on waiting for Spark to deliver observed metrics at flush.
   */
  def apply(
      spark: SparkSession,
      sinks: Seq[MetricsSink] = Seq.empty,
      runId: String = UUID.randomUUID().toString,
      attributes: Map[String, String] = Map.empty,
      maxKeys: Int = DefaultMaxKeys,
      observationTimeout: FiniteDuration = 10.seconds,
      minLevel: Level = Level.Info
  ): Tally = {
    val acc = new TallyAccumulator(maxKeys)
    spark.sparkContext.register(acc) // unnamed on purpose, see TallyAccumulator
    new Tally(spark, RunInfo(runId, spark.sparkContext.applicationId, attributes), acc, sinks, observationTimeout, minLevel, Level.Info, new TallyState, local = false)
  }

  /**
   * A Tally with no Spark: accumulator metrics (`atLeastOnce`) are kept in memory and read back with `snapshot()`.
   * For unit-testing code that records metrics without starting a `SparkSession`. `observe`, `tap` and `join` throw.
   */
  def local(
      runId: String = "local",
      attributes: Map[String, String] = Map.empty,
      maxKeys: Int = DefaultMaxKeys,
      minLevel: Level = Level.Info
  ): Tally = new Tally(null, RunInfo(runId, "local", attributes), new TallyAccumulator(maxKeys), Seq.empty, 1.second,
    minLevel, Level.Info, new TallyState, local = true)

  /**
   * What an `(implicit tally: Tally)` parameter resolves to when the caller has no implicit Tally in scope: the
   * disabled Tally, so code that records metrics runs unchanged (and free) where nobody is collecting them. Any
   * implicit Tally in scope takes precedence over this one.
   */
  implicit def noTally: Tally = disabled

  /** Does nothing and costs nothing: every method is a no-op and `observe` returns its input untouched. */
  val disabled: Tally = new Tally(null, RunInfo("disabled", "disabled", Map.empty), null, Seq.empty, 1.second, Level.Info, Level.Info, new TallyState, local = false)
}
