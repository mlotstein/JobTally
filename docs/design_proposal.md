# Design proposal: consolidating Spark Tap Metrics onto JobTally

> Status: **proposal**. This document is the plan for merging the "Spark Tap Metrics" design (a
> long-format, `run_id`-partitioned metrics table with plan-attached `df.tap*` and accumulator-backed
> counters/samplers) **onto the existing `jobtally` codebase**. It is not a description of shipped
> behaviour; the gap analysis and work items below are the actionable part.
>
> Working name "Spark Tap Metrics" is a placeholder for the public API facade. The Scala package stays
> `jobtally` unless we decide to rename it before publishing.

## 1. Problem

Batch Spark pipelines fail silently. A job can succeed while it:

- drops rows at a filter or a join without anyone noticing;
- loses most of its enrichment because a dimension table went stale (left-join misses go up);
- sees a new null rate, value distribution or category mix in its input;
- sends a growing share of records through a fallback branch inside a UDF.

The usual fixes are expensive or intrusive:

| Approach | Cost |
|---|---|
| `df.count()` / `df.filter(...).count()` at checkpoints | Each call is another Spark job that re-reads or recomputes the data. |
| Post-hoc data-quality jobs on the output table | Only sees the final output, not the row loss between steps. Adds another job to schedule. |
| Ad-hoc accumulators | Each team writes its own boilerplate, values double-count on task retries, and there is no common storage format. |
| Log lines | Hard to query, hard to compare across runs, and lost when retention ends. |

Teams running many Spark applications in one repository need **one** way to put cheap measurements
anywhere in a pipeline and land them in a queryable table, without changing business output or risking
the job.

## 2. What already exists

The repository already contains a working, tested library (`jobtally.*`) that uses the same two core
Spark mechanisms this proposal leans on:

- **`Dataset.observe` / `Observation`** (`CollectMetrics`), for exact plan-attached aggregates
  computed in the same pass as the pipeline's own action — see `Tally.observe`, `Tally.tap`,
  `Tally.countWhere`, `Tally.nullCounts`, and `JoinMetrics` (`trackedJoin`).
- **A named-accumulator `AccumulatorV2`** (`TallyAccumulator`), for logic inside UDFs, reached
  through `tally.atLeastOnce` (`Counter`, `Summary`).

It already ships the guarantees we want and proves them in tests:

- **Never fail the parent job / no effect on business output.** `Tally.disabled` and level gating
  (`minLevel`) turn every call into a no-op; `observe` returns its input unchanged when disabled, so
  no `CollectMetrics` node is added.
- **Bounded waits.** `awaitDelivery()` uses a sentinel observation and an `observationTimeout`
  (default 10 s) so a tap whose DataFrame never ran does not hang the flush; a missing observation is
  reported as `jobtally.observation_missing` at `close()`, not silently dropped.
- **Backpressure on cardinality.** Distinct `(name, tags)` are capped per accumulator
  (`maxKeys`, default 10 000); extras fold into an overflow key and the driver logs a warning.
- **Cost discipline.** Per-call cost is one hash lookup; a `Counter`/`Summary` handle skips building
  the key. `PerformanceSpec` fits scaling exponents and fails the build if update, merge or flush
  stop being linear.
- **Testability without Spark.** `Tally.local()` captures accumulator metrics in memory and reads
  them with `snapshot()`, so code that records metrics can be unit-tested without a `SparkSession`.

What it does **not** yet have is the consolidation this proposal targets:

- a single `Metrics`-style facade with an explicit lifecycle (`init` / `flushAll`) and sink declared
  at init time;
- a **long-format, data-partitioned** storage schema (`run_id`, `utc_date`, `utc_hour`, `name`,
  `value`) instead of the current wide row;
- bucketed/histogram and approximate taps (`tapBuckets`, `tapApproxDistinct`, `tapApproxPercentile`),
  a bounded `sampler`, and driver-side `emit`;
- automatic call-site attribution (`tags['caller']`) and data-partition tagging (`category`);
- an idempotent, never-throw flush that is safe to retry and that runs **after** the business write.

## 3. Solution

One facade object (`Metrics`) over the two collection mechanisms JobTally already implements.

1. **Plan-attached observations (`df.tap*`).** Built on `Dataset.observe` / `Observation`
   (`CollectMetrics`). Aggregates are computed in the same pass as the pipeline's own action, so there
   is no extra job, no recompute and no extra scan. JobTally already does this; the proposal adds
   method names and shapes, not a new mechanism.
2. **Accumulator-backed counters and samplers.** For logic that runs inside UDFs (rule/branch counts,
   bounded record samples), where nothing can be attached to a plan. Register on the driver and call a
   captured, serializable closure on executors via the existing `TallyAccumulator`.

Every metric from a run lands in one long-format table in **a single commit at the end of the app**:

```
run_id        STRING              -- job/workflow identifier; separates prod and dev runs
utc_date      INT                 -- partition of the data being measured (not wall clock)
utc_hour      INT
emitted_at_ms BIGINT              -- one timestamp shared by every row of a flush
tags          MAP<STRING,STRING>  -- base tags + reserved keys (caller, category)
name          STRING
value         BIGINT
PARTITIONED BY (run_id, utc_date, utc_hour)
```

Metrics are keyed by the **data** partition, so a backfill of `2026-05-01 14:00` writes its metrics to
that same partition and joins cleanly to the data it describes.

### 3.1 Design principles (and how JobTally already honours them)

- **Never fail the parent job.** Registration, collection and flush errors are caught, logged with
  greppable markers (`FLUSH_FAILED`, `COUNTER_REGISTER_FAILED`, …) and swallowed. The worst case is a
  missing metric, never a failed pipeline.
  *Current state:* `observe`/tap errors are not caught today and `flush()`/`close()` **throw** on sink
  failure so the caller can retry. This principle changes flush to never throw — see §5.
- **No effect on business output.** With metrics off (`enabled = false`, or no `init`), every `tap`
  returns the DataFrame unchanged; no `CollectMetrics` node is added.
  *Current state:* already satisfied by `Tally.disabled` and `enabled`.
- **Flush after the business write.** If the write fails, no metrics are written either; if the flush
  fails, there is a gap in observability, not a false claim. Metrics never describe a partition that
  does not exist.
- **One commit per app run.** All observation and accumulator rows go out in one table append, keeping
  commit contention low when many apps share the sink.
  *Current state:* `close()` already emits one append per flush; the proposal makes "one per run" the
  documented contract.
- **Idempotent flush.** A second `flushAll` is a no-op, so retries cannot duplicate rows.
- **Bounded waits.** Each observation is read with a timeout; a tap whose DataFrame never ran (dead
  code) drops its own rows and does not hang the flush.
  *Current state:* `awaitDelivery()` already provides this.
- **Automatic call-site attribution.** Each tap records the calling class in `tags['caller']`, using a
  driver-side stack walk when the plan is built. Call sites need no extra code.

### 3.2 API

```scala
import jobtally.Metrics            // facade to be added
import jobtally.Metrics._          // brings df.tap* into scope
```

Lifecycle:

```scala
Metrics.init(
  spark,
  runId     = "daily_sessions.main",   // scheduler job id; dev runs get their own id
  utcDate   = 20260501,
  utcHour   = 14,
  baseTags  = Map("source" -> "web"),  // added to every row
  enabled   = true,                    // kill-switch
  sinkTable = "obs.metrics_f"          // any table with the schema above
)

// ... build the pipeline, attach taps, run the business write ...

Metrics.flushAll(spark)   // call AFTER the final write. One commit, idempotent, never throws.
```

| Method | Purpose |
|---|---|
| `init(spark, runId, utcDate, utcHour, baseTags, enabled, sinkTable)` | Creates the per-application context (keyed by Spark app id). Re-init without a flush logs a warning. |
| `flushAll(spark)` | Collects every observation and accumulator value and appends them in one write. |
| `values(spark): Map[String, Long]` | Reads observation values on the driver. Useful for tests and in-job assertions. |
| `reset(spark)` / `resetAll()` | Clears the context, for tests. |

Plan-attached taps (`DataFrame` extensions). Each returns a DataFrame, so taps chain into the pipeline;
values fill in when an action runs on a DataFrame derived from the tapped one.

| Method | Emits | Maps onto today's code |
|---|---|---|
| `tap(name[, category])` | Row count at this point in the plan. | `df.tap` (`<scope>.rows`) |
| `tapWhere(name, predicate[, category])` | Count of rows matching `predicate`. | `df.tallyWhere` |
| `tapSum(name, expr[, category])` | Sum of a numeric expression, as a long. | new (one `observe` metric) |
| `tapBuckets(name, Seq(category -> predicate, …))` | Counts for N **mutually exclusive** buckets in one plan node. Histograms, `{absent, invalid, valid}` splits. | new (one multi-metric `observe`) |
| `tapLeftJoinMisses(name, rightMarker)` | `matched` / `left_unmatched` after a left join. | `trackedJoin` (left) |
| `tapJoinMisses(name, leftKey, rightKey)` | `matched` / `left_unmatched` / `right_unmatched` after a full outer join. | `trackedJoin` (full) |
| `tapApproxDistinct(name, col, rsd = 0.05[, category])` | HyperLogLog distinct count. | new |
| `tapApproxPercentile(name, col, pct, accuracy = 10000[, category])` | t-digest percentile. | new |

```scala
val enriched =
  events
    .tap("rows_in")
    .tapBuckets("device_id_state", Seq(
      "absent"  -> $"device_id".isNull,
      "invalid" -> ($"device_id".isNotNull && !$"device_id".rlike("^[0-9a-f]{16}$")),
      "valid"   -> $"device_id".rlike("^[0-9a-f]{16}$")))
    .filter($"device_id".isNotNull)
    .tap("rows_after_filter")
    .join(devices.withColumn("_hit", lit(true)), Seq("device_id"), "left")
    .tapLeftJoinMisses("device_enrichment", $"_hit")

enriched.writeTo("analytics.events_enriched").overwritePartitions()
Metrics.flushAll(spark)
```

`category` goes into `tags['category']`, so one metric name can carry sub-dimensions without a schema
change; consumers group by `(name, tags['category'])`.

**Approximate taps and driver memory.** Spark sends one partial sketch per task to the driver. On an
input scan with tens of thousands of tasks, several high-accuracy percentile taps can push gigabytes of
t-digest partials through the driver and run it out of memory. Put sketch taps after a
`coalesce`/`repartition`, or lower `accuracy` (relative error is about `1/accuracy`). Count and sum
taps send scalar partials and do not have this risk.

Accumulator API (for UDFs):

```scala
implicit val s: SparkSession = spark

// Per-category counter: returns an executor-safe String => Unit
val countRule: String => Unit = Metrics.counter("attribution_rule")

// Bounded random sample: returns Map[String,String] => Unit
val sampleOdd: Map[String, String] => Unit =
  Metrics.sampler("unparsed_ids", sampleRate = 0.001, maxSamples = 100)

val attribute = udf { (raw: String) =>
  parse(raw) match {
    case Some(v) => countRule("parsed"); v
    case None    => countRule("fallback"); sampleOdd(Map("raw" -> raw.take(64))); null
  }
}

// Driver-side value already known on the driver (no Spark job)
Metrics.emit("input_files", inputFiles.size.toLong)
```

| Method | Emits | Maps onto today's code |
|---|---|---|
| `counter(name, tags = Map.empty)` | One row per category seen, count as `value`. | `tally.atLeastOnce.counter` |
| `sampler(name, sampleRate, maxSamples, tags = Map.empty)` | Up to `maxSamples` rows; each sampled record's fields become tags, `value = 1`. Cap applies per task and again at merge. | new |
| `emit(name, value, tags = Map.empty)` | One row with a driver-side scalar. | new |

Capture the returned function in the UDF, not the `Metrics` object. Accumulator values are final only
after the enclosing action completes, and `flushAll` runs after the write.

**Reserved tags.** The library writes `caller` and `category` itself. Passing either in `baseTags` or
`tags` fails fast with `require`.

### 3.3 Example queries

```sql
-- Row loss per step for one run
SELECT name, tags['category'] AS category, SUM(value) AS value
FROM obs.metrics_f
WHERE run_id = 'daily_sessions.main' AND utc_date = 20260501 AND utc_hour = 14
GROUP BY 1, 2 ORDER BY 1, 2;

-- Join miss rate over time
SELECT utc_date, utc_hour,
       SUM(IF(tags['category'] = 'left_unmatched', value, 0)) * 1.0 / SUM(value) AS miss_rate
FROM obs.metrics_f
WHERE run_id = 'daily_sessions.main' AND name = 'device_enrichment'
GROUP BY 1, 2 ORDER BY 1, 2;
```

## 4. Migration from the current schema

The current wide row (`count`/`sum`/`min`/`max`, `kind`, `exactness`, `level`) and the proposed long
row (`name`/`value` + `tags`) are different storage contracts. The proposal is to make the long format
the public one and keep the richer columns as additive detail, not throw them away:

| Current column (`MetricRow`) | Proposed handling |
|---|---|
| `runId` | `run_id` (partition key) |
| `ts` | `emitted_at_ms` (one value per flush) |
| `name` | `name`, composed as `<scope>.<metric>` (unchanged) |
| `tags` | `tags`; add reserved `caller` and `category` |
| `count` | `value` for counters and observed counts |
| `sum` / `min` / `max` | keep as extra columns, populated for `summary`-style rows |
| `kind` / `exactness` / `level` | keep as extra columns; they are orthogonal to the long format |
| `applicationId`, `runAttributes` | keep as extra columns (already per-row constants) |
| `utc_date`, `utc_hour` | **new** partition columns, taken from `init(...)` |

This keeps existing queries working while the new `(run_id, utc_date, utc_hour)` partitioning and
`value`-based queries land. A follow-up can deprecate the wide columns if we ever want a strictly
long-only table.

## 5. Work items

Ordered so each step is independently releasable and test-backed.

1. **`Metrics` facade over `Tally`.** Thin object holding a per-app context keyed by Spark app id:
   `init` constructs a `Tally` with a `TableSink(sinkTable)`; `flushAll` calls `close()`. `values`,
   `reset`, `resetAll` delegate to a driver-side snapshot. Add a test that `init` without
   `enabled` leaves the plan unchanged.
2. **Long-format row + partitioned sink.** Extend `MetricRow` with `utcDate`, `utcHour`,
   `emittedAtMs` and emit a `value` column; add a sink that partitions by
   `(run_id, utc_date, utc_hour)` and writes with `DataFrameWriterV2.append()`. Document that a second
   flush is a no-op (idempotent) and that flush errors are logged (`FLUSH_FAILED`) and swallowed
   rather than thrown — invert today's retry-by-throw behaviour behind a `strict` flag for tests.
3. **`tapSum` and `tapBuckets`.** Both are one `observe` call with several aggregate columns; mostly
   naming and mutual-exclusion validation.
4. **`tapLeftJoinMisses` / `tapJoinMisses` shims** over `trackedJoin`, emitting the
   `matched` / `left_unmatched` / `right_unmatched` categories.
5. **`emit`.** Driver-side scalar appended to the accumulator map or directly to the pending rows.
6. **`sampler`.** Bounded reservoir/Bernoulli sample in the accumulator, capped per task and again at
   merge so driver memory stays bounded. Reuse the `maxKeys` overflow machinery for the merge cap.
7. **Approximate taps.** `tapApproxDistinct` (`approx_count_distinct`) and `tapApproxPercentile`
   (`percentile_approx`) as `observe` aggregates; add the driver-memory warning to the docs.
8. **Call-site attribution.**Driver-side stack walk at plan-build time to fill `tags['caller']`;
   `require` against user-supplied `caller`/`category`.
9. **Open-source cleanup.** Make the sink table a required `init` parameter (internally it is a fixed
   constant today); replace the package namespace and remove internal build plugins and dependency
   locks; provide sink DDL for Iceberg, Delta and plain Parquet.
10. **Optional ergonomics.** An `onApplicationEnd` listener that flushes automatically, and a scoped
    context for pipelines that loop over partitions inside one app.

## 6. Requirements and status

- Built and tested on Spark 3.3 (Scala 2.12) and Spark 4.1 (Scala 2.13). Needs the `Observation` API
  (Spark 3.3+). This repository currently cross-builds Spark 3.5/4.0/4.3 via `sbt-projectmatrix`.
- Any sink that Spark's `DataFrameWriterV2.append()` supports. Apache Iceberg is recommended
  (atomic commits, partition pruning by `run_id`).
- In production it has run across many daily and hourly pipelines in one large monorepo. Turning it on
  vs off showed no measurable runtime overhead (within cluster noise).

### Open-source work items

- Make the sink table a required `init` parameter. Internally it is a fixed constant.
- Replace the package namespace and remove internal build plugins and dependency locks.
- Provide the sink DDL for Iceberg, Delta and plain Parquet.
- Optional: an `onApplicationEnd` listener that flushes automatically, and a scoped context for
  pipelines that loop over partitions inside one app.

## 7. Non-goals

- Changing what the two collection mechanisms guarantee: observation-based metrics stay exact;
  accumulator metrics stay at-least-once and are labelled as such.
- Spark Connect, structured streaming, and non-Scala clients (unchanged limitations).
- A metrics service. The sink is still a table queried in the same engine.
