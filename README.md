# JobTally

Aggregated metrics for **batch Spark jobs**, written to a SQL table (or any sink) and queried with the same
engine: no telemetry service. Counters and summaries with arbitrary tags from anywhere in your code, plus exact
join-quality and row-count metrics for DataFrame pipelines.

```scala
import jobtally._
import jobtally.syntax._

// `runId` labels every row of this run so you can query it later. Optional: it defaults to a random UUID.
implicit val tally: Tally = Tally(spark, sinks = Seq(new TableSink("ops.job_tally")), runId = "orders-2026-11-04")

// Input lines look like "42,alice". Lines that do not parse are dropped, and we want to know how many and why.
case class Rec(id: Long, name: String)

// Count inside the function that makes the decision. It takes the Tally implicitly, so call sites do not change.
// `atLeastOnce` in the name is deliberate: see Exactness below. `tally.warn` sets the level (default is info).
// `inc` counts occurrences; `record` also keeps the sum, min and max of a value (a `summary`).
object Parser {
  private val Line = """(\d+),(.+)""".r
  def parse(line: String)(implicit tally: Tally): Option[Rec] = line match {
    case Line(id, name) => tally.atLeastOnce.record("name_length", name.length); Some(Rec(id.toLong, name))
    case ""             => tally.warn.atLeastOnce.inc("parse_failed", "reason" -> "empty"); None
    case _              => tally.warn.atLeastOnce.inc("parse_failed", "reason" -> "malformed"); None
  }
}

// The Tally is serializable, so this runs on the executors. Counting typically happens inside a transformation of a
// pipeline whose action is the write.
val raw = spark.sparkContext.textFile(inputPath)
val parsed = raw.flatMap(line => Parser.parse(line))
// handle for hot loops (one map update per call), resolved once per partition:
val counted = parsed.mapPartitions { it => val c = tally.atLeastOnce.counter("rows", "stage" -> "parse"); it.map { r => c.inc(); r } }

// Exact metrics on DataFrame pipelines
val out = orders
  .tap(tally, "after_filter")                                  // after_filter.rows
  .tallyWhere(tally, "checks", "missing_status", $"status".isNull)
  .trackedJoin(tally, customers, on = Seq("cust_id" -> "id"), joinType = "left", scope = "orders_customers")

out.write.parquet(path)
tally.close()    // flush deltas to the sinks; also reports observations that never ran
```

`tally.close()` appends one row per metric (and per distinct tag combination) to `ops.job_tally`. For the example above
the table would contain rows like these (illustrative numbers; `select run_id, name, tags, kind, exactness, level, count, sum, min, max`; `-` is null):

| run_id | name | tags | kind | exactness | level | count | sum | min | max |
|---|---|---|---|---|---|---|---|---|---|
| `orders-2026-11-04` | `after_filter.rows` | `{}` | observed | exact | info | 10000 | - | - | - |
| `orders-2026-11-04` | `checks.missing_status` | `{}` | observed | exact | info | 12 | - | - | - |
| `orders-2026-11-04` | `name_length` | `{}` | summary | at_least_once | info | 950 | 5700 | 1 | 24 |
| `orders-2026-11-04` | `orders_customers.left.null_keys` | `{join_type -> left}` | observed | exact | info | 0 | - | - | - |
| `orders-2026-11-04` | `orders_customers.left.rows` | `{join_type -> left}` | observed | exact | info | 10000 | - | - | - |
| `orders-2026-11-04` | `orders_customers.out.rows` | `{join_type -> left}` | observed | exact | info | 10000 | - | - | - |
| `orders-2026-11-04` | `orders_customers.out.unmatched_left` | `{join_type -> left}` | observed | exact | info | 150 | - | - | - |
| `orders-2026-11-04` | `orders_customers.right.null_keys` | `{join_type -> left}` | observed | exact | info | 0 | - | - | - |
| `orders-2026-11-04` | `orders_customers.right.rows` | `{join_type -> left}` | observed | exact | info | 2500 | - | - | - |
| `orders-2026-11-04` | `parse_failed` | `{reason -> empty}` | counter | at_least_once | warn | 30 | - | - | - |
| `orders-2026-11-04` | `parse_failed` | `{reason -> malformed}` | counter | at_least_once | warn | 20 | - | - | - |
| `orders-2026-11-04` | `rows` | `{stage -> parse}` | counter | at_least_once | info | 950 | - | - | - |

`run_id` is the value passed as `runId` (or the generated UUID). Every row also carries `application_id` (Spark's),
`ts` (flush time) and `run_attributes` (the optional `attributes` map given to `Tally(...)`, empty by default); all of
these are the same for every row of a run. `min` and `max` are null except for `summary` rows, like `name_length` above (created by `record`); `sum` is also filled there. A floating-point `observed` value (say an average) lands in `sum`, an integral one in `count`.
Rows are deltas: a second `flush()` or `close()` emits only what happened since the previous one.

```sql
select 1 - max(case when name = 'orders_customers.out.unmatched_left' then count end)
         / max(case when name = 'orders_customers.left.rows' then count end) as match_rate
from ops.job_tally where run_id = 'orders-2026-11-04'
```

## Exactness

| | Exact? |
|---|---|
| `tap`, `tallyWhere`, `tallyNulls`, `trackedJoin` (built on `Dataset.observe`) | Yes. Only the **first action** on the returned DataFrame is counted. |
| `tally.atLeastOnce.*` inside a transformation (`map`, `mapPartitions`, UDF, ...), the usual case | **At-least-once**: recomputation of uncached data double counts (tested); speculation and stage resubmission can too (not tested). Plain task failure and retry does not: Spark drops updates from failed attempts (tested). Cache before a second action to avoid it |
| `tally.atLeastOnce.*` inside an action such as `foreach` (uncommon; not worth an extra pass just to count) | Yes, but still labelled `at_least_once` |

Every output row has an `exactness` column (`exact` or `at_least_once`). The library cannot see whether an accumulator
update ran inside an action, so every accumulator row is labelled `at_least_once`; only `observe`-based rows are `exact`.

Every row also has a `level` column (`debug`, `info`, `warn`, `error`). Plain calls are `info`; pick another level by
calling through a view: `tally.warn.atLeastOnce.inc("bad_row")`, `df.tallyWhere(tally.error, ...)`. Metrics below
`Tally(..., minLevel = Level.Info)` are no-ops, so `tally.debug` metrics cost nothing unless you lower `minLevel`.

Pure code can take the Tally implicitly and needs nothing when nobody is collecting:

```scala
def parseLine(s: String)(implicit tally: Tally): Option[Rec] = ...   // no implicit Tally in scope => disabled, free
```

To test code that records metrics without starting Spark: `implicit val tally = Tally.local()`, run the code, then
`tally.snapshot()` (does not reset). `observe`/`tap`/`join` need Spark and throw on a local Tally.

Observed metrics reach the driver asynchronously; `flush`/`close` wait (up to `observationTimeout`, default 10 s,
and only if something is outstanding) for delivery. An observation that never ran, or was optimized away, is
reported as `jobtally.observation_missing` by `close()` rather than silently dropped.

## Join metrics

For `scope = s`: `s.left.rows`, `s.left.null_keys`, `s.right.rows`, `s.right.null_keys`, `s.out.rows`, and for
outer joins `s.out.unmatched_left` / `s.out.unmatched_right`; each tagged with `join_type`. Fan-out and match rate
are derived in SQL. Equi-joins only (pairs of top-level column names). The result has the plain join's schema.

## Cost

No extra Spark jobs and no shuffles. Per-call cost is one hash lookup (a `Counter` handle skips building the key).
Distinct (name, tags) are capped per accumulator (default 10,000); extras fold into `{__overflow__=true}` and the
driver logs a warning. `Tally.disabled` turns every call into a no-op. `PerformanceSpec` fits scaling exponents
and fails the build if update, merge or flush stop being linear.

## Building

sbt + sbt-projectmatrix, cross-built like DataMocker: `core_spark352_12` (Spark 3.5.9 / Scala 2.12),
`core_spark35` (3.5.9 / 2.13), `core_spark40` (4.0.5 / 2.13), `core_spark43` (4.3.0 / 2.13). Use JDK 17 or 21 to
build and test. Spark is a `provided` dependency.

## Limitations

Classic Spark only (no Spark Connect, no streaming), Scala only. Not yet done: `Column => Column` helper (needs a UDF),
automatic flush at application end, non-equi joins, histograms. Spark 4.1/4.2 are untested.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
