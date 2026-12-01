"""Part A - PySpark fundamentals. Replace each ``raise NotImplementedError`` with your code.

Run the tests for one topic at a time:

    uv run pytest practice -k Schemas

Sample data lives at the top of ``practice/test_exercises.py``; read it before each exercise.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: F401  (Window: exercise 6)
from pyspark.sql import functions as F  # noqa: F401
from pyspark.sql.types import (  # noqa: F401
    DateType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from music_streaming.schemas import USERS  # noqa: F401

# --- 1. Explicit schemas ---------------------------------------------------------------------

# TODO: one row per user per day. Columns, all required (nullable=False):
#   user_id: string, play_date: date, plays: long
DAILY_PLAYS_SCHEMA = StructType([])


def read_users_csv(spark: SparkSession, path: str) -> DataFrame:
    """Read a users CSV (with a header row) using ``USERS.schema``, never inference.

    Hint: spark.read.option(...).schema(...).csv(...)
    """
    raise NotImplementedError


# --- 2. Lazy evaluation ----------------------------------------------------------------------


def add_minutes_played(events: DataFrame) -> DataFrame:
    """Add ``minutes_played`` = ms_played / 60 000, rounded to 2 decimals.

    The test checks that calling this function starts NO Spark job. So: transformations only,
    no count(), collect(), show() or first() in here.
    """
    raise NotImplementedError


# --- 3. select, filter, withColumn -----------------------------------------------------------


def mobile_long_plays(events: DataFrame, min_ms: int = 60_000) -> DataFrame:
    """Plays on ``mobile`` lasting at least ``min_ms``.

    Output columns, in this order: event_id, user_id, track_id, minutes
    (minutes = ms_played / 60 000 rounded to 1 decimal).
    Hint: combine conditions with ``&`` and wrap each one in parentheses.
    """
    raise NotImplementedError


# --- 4. groupBy, agg, countDistinct ----------------------------------------------------------


def user_listening_summary(events: DataFrame) -> DataFrame:
    """One row per user, ordered by user_id, with columns:

    user_id, plays (count), distinct_tracks (countDistinct track_id),
    total_minutes (sum of ms_played / 60 000, rounded to 2), first_play (earliest event_ts)
    Hint: one .agg() call can take several aggregations; name each one with .alias().
    """
    raise NotImplementedError


# --- 5. Joins --------------------------------------------------------------------------------


def plays_per_genre(events: DataFrame, tracks: DataFrame) -> DataFrame:
    """Plays per genre: columns genre, plays; most plays first, then genre A-Z.

    Use an inner join (plays of unknown tracks are dropped). A null genre becomes "unknown".
    """
    raise NotImplementedError


def inactive_users(users: DataFrame, events: DataFrame) -> DataFrame:
    """Users with no plays at all, keeping exactly the users' columns.

    Hint: which join type returns left rows that have NO match, and only left columns?
    """
    raise NotImplementedError


def orphan_events(events: DataFrame, tracks: DataFrame) -> DataFrame:
    """Events whose track_id does not exist in tracks (a data-quality check)."""
    raise NotImplementedError


# --- 6. Window functions ---------------------------------------------------------------------


def top_tracks_per_country(events: DataFrame, n: int = 1) -> DataFrame:
    """The ``n`` most played tracks in each country.

    Columns: country, track_id, plays, rank. Null country -> "UNKNOWN".
    Ties broken by track_id. Ordered by country, then rank.
    Hint: groupBy first, then Window.partitionBy(...).orderBy(...) + F.row_number().
    """
    raise NotImplementedError


def seconds_since_previous_play(events: DataFrame) -> DataFrame:
    """For each play, seconds since the same user's previous play (null for their first).

    Columns: event_id, user_id, seconds_since_previous. Ordered by user_id, event_id.
    Hint: F.lag(...).over(window); a timestamp cast to "long" is epoch seconds.
    """
    raise NotImplementedError


def latest_subscription(subscriptions: DataFrame) -> DataFrame:
    """Each user's most recent subscription event: columns user_id, plan, event_type.

    Ordered by user_id. This is the classic "latest record per key" pattern.
    """
    raise NotImplementedError


# --- 7. dropDuplicates, nulls, casting -------------------------------------------------------


def dedupe_events(events: DataFrame) -> DataFrame:
    """Keep one row per event_id."""
    raise NotImplementedError


def clean_raw_users(raw: DataFrame) -> DataFrame:
    """Clean a raw users DataFrame where every column is a string.

    - trim user_id; drop rows where it is null
    - country: trim + upper case; null -> "UNKNOWN"
    - signup_date -> date, birth_year -> int; invalid values become null instead of failing
    - order by user_id
    Hint: Spark 4 runs in ANSI mode, so a plain .cast() raises on "unknown". Look at try_cast.
    """
    raise NotImplementedError


# --- 8. Parquet ------------------------------------------------------------------------------


def write_plays_parquet(events: DataFrame, path: str) -> None:
    """Write events as Parquet partitioned by ``play_date`` (the date of event_ts).

    Writing twice to the same path must replace the data, not append to it.
    """
    raise NotImplementedError


def read_plays_for_date(spark: SparkSession, path: str, day: date) -> DataFrame:
    """Read the Parquet written above, keeping only rows where play_date == ``day``."""
    raise NotImplementedError
