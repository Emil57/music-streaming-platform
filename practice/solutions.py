"""Reference solutions. Try exercises.py first; open this only to check your work."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, IntegerType, LongType, StringType, StructField, StructType

from music_streaming.schemas import USERS

# --- 1. Explicit schemas ---------------------------------------------------------------------

DAILY_PLAYS_SCHEMA = StructType(
    [
        StructField("user_id", StringType(), nullable=False),
        StructField("play_date", DateType(), nullable=False),
        StructField("plays", LongType(), nullable=False),
    ]
)


def read_users_csv(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.option("header", True).schema(USERS.schema).csv(path)


# --- 2. Lazy evaluation ----------------------------------------------------------------------


def add_minutes_played(events: DataFrame) -> DataFrame:
    return events.withColumn("minutes_played", F.round(F.col("ms_played") / 60_000, 2))


# --- 3. select, filter, withColumn -----------------------------------------------------------


def mobile_long_plays(events: DataFrame, min_ms: int = 60_000) -> DataFrame:
    return (
        events.filter((F.col("device_type") == "mobile") & (F.col("ms_played") >= min_ms))
        .withColumn("minutes", F.round(F.col("ms_played") / 60_000, 1))
        .select("event_id", "user_id", "track_id", "minutes")
    )


# --- 4. groupBy, agg, countDistinct ----------------------------------------------------------


def user_listening_summary(events: DataFrame) -> DataFrame:
    return (
        events.groupBy("user_id")
        .agg(
            F.count("*").alias("plays"),
            F.countDistinct("track_id").alias("distinct_tracks"),
            F.round(F.sum("ms_played") / 60_000, 2).alias("total_minutes"),
            F.min("event_ts").alias("first_play"),
        )
        .orderBy("user_id")
    )


# --- 5. Joins --------------------------------------------------------------------------------


def plays_per_genre(events: DataFrame, tracks: DataFrame) -> DataFrame:
    return (
        events.join(tracks.select("track_id", "genre"), "track_id", "inner")
        .withColumn("genre", F.coalesce("genre", F.lit("unknown")))
        .groupBy("genre")
        .agg(F.count("*").alias("plays"))
        .orderBy(F.desc("plays"), "genre")
    )


def inactive_users(users: DataFrame, events: DataFrame) -> DataFrame:
    return users.join(events.select("user_id"), "user_id", "left_anti")


def orphan_events(events: DataFrame, tracks: DataFrame) -> DataFrame:
    return events.join(tracks.select("track_id"), "track_id", "left_anti")


# --- 6. Window functions ---------------------------------------------------------------------


def top_tracks_per_country(events: DataFrame, n: int = 1) -> DataFrame:
    counts = (
        events.withColumn("country", F.coalesce("country", F.lit("UNKNOWN")))
        .groupBy("country", "track_id")
        .agg(F.count("*").alias("plays"))
    )
    w = Window.partitionBy("country").orderBy(F.desc("plays"), "track_id")
    return (
        counts.withColumn("rank", F.row_number().over(w))
        .filter(F.col("rank") <= n)
        .orderBy("country", "rank")
    )


def seconds_since_previous_play(events: DataFrame) -> DataFrame:
    w = Window.partitionBy("user_id").orderBy("event_ts")
    previous = F.lag("event_ts").over(w)
    return events.select(
        "event_id",
        "user_id",
        (F.col("event_ts").cast("long") - previous.cast("long")).alias("seconds_since_previous"),
    ).orderBy("user_id", "event_id")


def latest_subscription(subscriptions: DataFrame) -> DataFrame:
    w = Window.partitionBy("user_id").orderBy(F.desc("event_ts"))
    return (
        subscriptions.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .select("user_id", "plan", "event_type")
        .orderBy("user_id")
    )


# --- 7. dropDuplicates, nulls, casting -------------------------------------------------------


def dedupe_events(events: DataFrame) -> DataFrame:
    return events.dropDuplicates(["event_id"])


def clean_raw_users(raw: DataFrame) -> DataFrame:
    return (
        raw.withColumn("user_id", F.trim("user_id"))
        .dropna(subset=["user_id"])
        .withColumn("country", F.upper(F.trim("country")))
        .fillna({"country": "UNKNOWN"})
        .withColumn("signup_date", F.col("signup_date").try_cast(DateType()))
        .withColumn("birth_year", F.col("birth_year").try_cast(IntegerType()))
        .orderBy("user_id")
    )


# --- 8. Parquet ------------------------------------------------------------------------------


def write_plays_parquet(events: DataFrame, path: str) -> None:
    (
        events.withColumn("play_date", F.to_date("event_ts"))
        .write.mode("overwrite")
        .partitionBy("play_date")
        .parquet(path)
    )


def read_plays_for_date(spark: SparkSession, path: str, day: date) -> DataFrame:
    return spark.read.parquet(path).filter(F.col("play_date") == F.lit(day))
