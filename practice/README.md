# Practice - Part A: PySpark fundamentals (1 hour)

Short notes and exercises on this project's own data (users, tracks, listening and subscription
events). For each topic: read the note, solve the exercise in `exercises.py`, run its tests.

```bash
uv run pytest practice -k Schemas          # one topic (class name in test_exercises.py)
uv run pytest practice                     # everything
PRACTICE_MODULE=solutions uv run pytest practice   # the reference answers pass
```

`solutions.py` has reference answers. Only open it after your own attempt.
CI does not run `practice/` (only `tests/`), so failing exercises never break a PR.

| # | Topic | Test class | Time |
|---|-------|------------|------|
| 1 | Explicit schemas | `TestSchemas` | 6 min |
| 2 | Transformations, actions, lazy evaluation | `TestLazyEvaluation` | 6 min |
| 3 | `select`, `filter`, `withColumn` | `TestSelectFilterWithColumn` | 6 min |
| 4 | `groupBy`, `agg`, `countDistinct` | `TestAggregations` | 7 min |
| 5 | Joins | `TestJoins` | 9 min |
| 6 | Window functions | `TestWindows` | 12 min |
| 7 | `dropDuplicates`, nulls, casting | `TestCleaning` | 8 min |
| 8 | Parquet | `TestParquet` | 6 min |

---

## 1. Explicit schemas

A `StructType` is a list of `StructField(name, type, nullable)`.

- **Why not infer?** Inference reads the data an extra time, which is slow. It also guesses
  differently from one file to the next: in CSV every column is a string unless you infer, and
  inference can turn `"007"` into `7`. Explicit schemas are a contract and fail loudly.
- **`nullable=False` is not enforced by file readers.** JSON and CSV readers mark every column
  as nullable, so validate required columns yourself (see `split_valid_rejected`).
- **Pick types deliberately.** Use `LongType` for counters and sums of milliseconds
  (an `int` overflows at about 2.1 billion), `DecimalType` for money (never floats), and
  `DateType` or `TimestampType` for time, never strings.
- **DDL shortcut:** `"user_id string, plays long"` works wherever a schema is accepted.

> Interview: *"What happens if a JSON field doesn't match the schema?"* In `PERMISSIVE` mode
> the field becomes null and the raw row goes to `_corrupt_record`. `DROPMALFORMED` drops the
> row silently. `FAILFAST` raises an error.

## 2. Transformations, actions, lazy evaluation

- **Transformations** return a new DataFrame and run nothing: `select`, `filter`,
  `withColumn`, `join`, `groupBy().agg()`, `orderBy`, `dropDuplicates`, ...
- **Actions** start a job: `count`, `collect`, `show`, `first`, `take`, `write...`,
  `toPandas`.
- Spark records transformations as a **logical plan**. On an action, the **Catalyst**
  optimizer rewrites the plan (pushes filters down, prunes columns, reorders joins) and then
  executes it.
- DataFrames are **immutable**. `df.withColumn(...)` alone does nothing; you must use the
  DataFrame it returns.
- **Every action recomputes from the source.** Use `.cache()` when a DataFrame is reused by
  several actions.
- **Narrow vs wide transformations:** `filter` and `select` are narrow (each partition is
  processed on its own). `groupBy`, `join` and `distinct` are wide: they need a **shuffle**
  (`Exchange` in the plan), which marks a stage boundary.

> Interview: *"Why is lazy evaluation useful?"* Spark sees the whole pipeline before running
> anything, so it can optimise across steps: read fewer columns, filter early, pick join
> strategies, and fuse operators into one stage.

## 3. `select`, `filter`, `withColumn`

```python
events.select("user_id", F.col("ms_played").alias("ms"))
events.filter((F.col("device_type") == "mobile") & (F.col("ms_played") >= 60_000))
events.withColumn("minutes", F.round(F.col("ms_played") / 60_000, 1))
```

- Use `&`, `|` and `~` rather than `and`/`or`/`not`, and put **parentheses** around each
  condition (`&` binds tighter than `==`).
- **Null comparisons are null, which `filter` treats as false.** `device_type == "mobile"`
  does not match rows where `device_type` is null. To keep or find them, use `isNull()` or the
  null-safe `eqNullSafe`.
- Each `withColumn` adds a step to the plan. To add many columns, use one `select` or
  `withColumns({...})`.

## 4. `groupBy`, `agg`, `countDistinct`

```python
events.groupBy("user_id").agg(
    F.count("*").alias("plays"),
    F.countDistinct("track_id").alias("distinct_tracks"),
)
```

- `count("*")` counts rows; `count("col")` skips nulls; `countDistinct` counts unique non-null
  values.
- Aggregation runs in two phases: a **partial** aggregate per partition, a shuffle by the
  group key, then the **final** aggregate. That's why `sum` and `count` are cheap: only one
  partial result per key and partition is shuffled.
- An exact `countDistinct` on huge data is expensive. `F.approx_count_distinct` (HyperLogLog,
  default about 5% error) is far cheaper.
- `groupBy` on a null key gives one group for all the nulls. Decide explicitly how to handle it
  (for example with `coalesce`).

## 5. Joins

`df.join(other, on="key", how=...)`, where `how` is one of:

| how | Returns |
|-----|---------|
| `inner` | matching rows only |
| `left` | all left rows; right columns are null when there is no match |
| `full` | all rows from both sides |
| `left_semi` | left rows **with** a match, left columns only (like `WHERE EXISTS`) |
| `left_anti` | left rows **without** a match, left columns only (like `WHERE NOT EXISTS`) |

- **Strategies (visible in `explain()`):**
  - `BroadcastHashJoin`: the small side is copied to every executor, so the big side is not
    shuffled. Used automatically for tables under `spark.sql.autoBroadcastJoinThreshold`
    (10 MB); force it with `F.broadcast(df)`.
  - `SortMergeJoin`: both sides are shuffled and sorted. This is the default for two large
    tables.
- **Skew:** if one key (one huge artist, say) holds most of the rows, a single task does most
  of the work. Fixes: AQE skew-join handling (`spark.sql.adaptive.skewJoin.enabled`), or
  salting the key.
- Joining on a column name (`on="track_id"`) keeps one copy of the key. Joining on an
  expression (`a.id == b.id`) keeps both copies and leaves ambiguous columns.
- **Null keys never match** in a join.

## 6. Window functions

A window computes a value per row from a group of related rows, **without collapsing them**
(unlike `groupBy`).

```python
w = Window.partitionBy("country").orderBy(F.desc("plays"), "track_id")
df.withColumn("rank", F.row_number().over(w))
F.lag("event_ts").over(Window.partitionBy("user_id").orderBy("event_ts"))
```

- **Ranking functions on the values `[10, 10, 8]`:**
  - `row_number`: 1, 2, 3 (always unique)
  - `rank`: 1, 1, 3 (leaves gaps after ties)
  - `dense_rank`: 1, 1, 2 (no gaps)
- **Moving between rows:** `lag` and `lead` read the previous or next row. Use them for
  sessions, time between plays, and churn.
- **Aggregates over a window:** `sum`, `avg` and others work with `.over(w)`. Add
  `.rowsBetween(Window.unboundedPreceding, Window.currentRow)` for running totals.
- **Top-N per group** is `row_number` + `filter(rank <= n)`. **Latest record per key** is
  `row_number` ordered by timestamp descending + `filter(rn == 1)`. Both are very common
  interview questions.
- Each `partitionBy` triggers a shuffle. A window **without** `partitionBy` moves every row
  into one partition (Spark logs a warning about it). Avoid that on big data.

## 7. `dropDuplicates`, nulls, casting

- `distinct()` removes rows identical in every column. `dropDuplicates(["event_id"])` keeps one
  row per key, but **which** row is not guaranteed. To keep a specific one (the latest, for
  example), use `row_number` over a window instead.
- **Nulls:**
  - `isNull` / `isNotNull` to test for them
  - `dropna(subset=[...])` to drop rows with nulls
  - `fillna({"col": value})` to replace nulls
  - `coalesce(a, b, ...)` returns the first non-null value
  - `nvl` is SQL's version of `coalesce`
- **Casting:** `F.col("x").cast("int")`. Spark 4 runs in **ANSI mode** by default, so an
  invalid cast (`"unknown"` to `int`) **raises an error** instead of returning null. Use
  `try_cast` (or `try_to_timestamp`, `try_divide`) when bad input is expected.
- Clean strings before casting or grouping: `trim`, `upper`, `lower`, `regexp_replace`.

## 8. Parquet

```python
df.write.mode("overwrite").partitionBy("play_date").parquet(path)
spark.read.parquet(path).filter(F.col("play_date") == date(2026, 11, 1))
```

- **Columnar:** a query reads only the columns it needs (*column pruning*). Compressed with
  Snappy by default.
- **Self-describing:** the schema is stored in the files, so types survive a round trip (a
  `long` stays `long`). That's why pipelines go from raw JSON/CSV to Parquet.
- **Min/max statistics per row group** let Spark skip blocks of data (*predicate pushdown*).
  Look for `PushedFilters` in `explain()`.
- **`partitionBy`** writes one folder per value (`play_date=2026-11-01/`). Filtering on that
  column reads only the matching folders (*partition pruning*, shown as `PartitionFilters`).
  Partition by low-cardinality columns you filter on often, such as a date. Never partition by
  `user_id`: you'd get millions of tiny files.
- **Save modes:** `error` (the default), `overwrite`, `append` and `ignore`. Add
  `spark.sql.sources.partitionOverwriteMode=dynamic` to replace only the partitions being
  written.
- **Small-files problem:** many tiny files slow down reads. Use `coalesce(n)` or
  `repartition(...)` before writing.

---

## After the hour: quick self-check

1. Name three transformations and three actions. Which of them cause a shuffle?
2. Why is `dropDuplicates(["event_id"])` not enough to keep the *latest* version of an event?
3. `rank` vs `dense_rank` vs `row_number`: which one would you use for "top 3 tracks per
   country", and why?
4. A join between 1 billion events and a 5,000-row genres table is slow. What do you check in
   `explain()`, and what do you change?
5. Why store curated data as Parquet partitioned by date, not as JSON?
