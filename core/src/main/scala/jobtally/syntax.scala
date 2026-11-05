package jobtally

import org.apache.spark.sql.{Column, DataFrame}

/** Opt-in extension methods: `import jobtally.syntax._`. */
object syntax {
  implicit class DataFrameTallyOps(private val df: DataFrame) extends AnyVal {

    /** Exact row-count checkpoint: `<scope>.rows`. */
    def tap(tally: Tally, scope: String, tags: (String, String)*): DataFrame = tally.tap(scope, tags: _*)(df)

    /** Exact count of rows where `cond` holds: `<scope>.<metric>`. */
    def tallyWhere(tally: Tally, scope: String, metric: String, cond: Column, tags: (String, String)*): DataFrame =
      tally.countWhere(df, scope, metric, cond, tags: _*)

    /** Row count plus null count per column. */
    def tallyNulls(tally: Tally, scope: String, columns: Seq[String], tags: (String, String)*): DataFrame =
      tally.nullCounts(scope, columns, tags: _*)(df)

    /** Equi-join that records join-quality metrics; `on` pairs a left column name with a right column name. */
    def trackedJoin(tally: Tally, right: DataFrame, on: Seq[(String, String)], joinType: String, scope: String,
                    tags: Map[String, String] = Map.empty): DataFrame =
      tally.join(df, right, on, joinType, scope, tags)
  }
}
