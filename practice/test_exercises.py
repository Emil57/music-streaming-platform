"""Tests for the practice exercises, one class per topic.

uv run pytest practice                      # everything
uv run pytest practice -k Joins             # one topic
PRACTICE_MODULE=solutions uv run pytest practice   # check the reference solutions
"""

import importlib
import os
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql.types import DateType, IntegerType, LongType, StringType, StructField, StructType

from music_streaming.schemas import LISTENING_EVENTS, SUBSCRIPTION_EVENTS, TRACKS, USERS

ex = importlib.import_module(os.environ.get("PRACTICE_MODULE", "exercises"))

# (event_id, user_id, track_id, event_ts, ms_played, country, device_type)
EVENTS = [
    ("e1", "u1", "t1", datetime(2026, 11, 1, 8, 0), 200_000, "MX", "mobile"),
    ("e2", "u1", "t2", datetime(2026, 11, 1, 8, 5), 30_000, "MX", "mobile"),
    ("e3", "u1", "t1", datetime(2026, 11, 2, 21, 0), 180_000, "MX", "desktop"),
    ("e4", "u2", "t2", datetime(2026, 11, 1, 12, 0), 240_000, "US", "mobile"),
    ("e5", "u2", "t3", datetime(2026, 11, 1, 12, 10), 90_000, "US", None),
    ("e6", "u3", "t1", datetime(2026, 11, 2, 9, 0), 120_000, None, "mobile"),
    ("e7", "u3", "t9", datetime(2026, 11, 2, 9, 30), 60_000, "MX", "smart_speaker"),  # t9 unknown
]
TRACK_ROWS = [
    ("t1", "Song One", "a1", "pop", 210_000, None, False),
    ("t2", "Song Two", "a2", "rock", 240_000, None, True),
    ("t3", "Song Three", "a1", None, 190_000, None, False),
]
USER_ROWS = [
    ("u1", "MX", date(2026, 1, 15), 1990),
    ("u2", "US", date(2026, 2, 1), None),
    ("u3", "MX", date(2026, 3, 1), 2001),
    ("u4", "BR", date(2026, 4, 1), 1985),  # never played anything
]
SUB_ROWS = [
    ("s1", "u1", datetime(2026, 10, 1), "started", "free", None, None),
    ("s2", "u1", datetime(2026, 10, 15), "upgraded", "premium", Decimal("129.00"), "MXN"),
    ("s3", "u2", datetime(2026, 10, 3), "started", "premium", Decimal("10.99"), "USD"),
    ("s4", "u2", datetime(2026, 11, 3), "cancelled", "premium", None, "USD"),
    ("s5", "u3", datetime(2026, 10, 20), "started", "student", Decimal("59.00"), "MXN"),
]


@pytest.fixture(scope="module")
def events(spark):
    return spark.createDataFrame(EVENTS, LISTENING_EVENTS.schema)


@pytest.fixture(scope="module")
def tracks(spark):
    return spark.createDataFrame(TRACK_ROWS, TRACKS.schema)


@pytest.fixture(scope="module")
def users(spark):
    return spark.createDataFrame(USER_ROWS, USERS.schema)


@pytest.fixture(scope="module")
def subscriptions(spark):
    return spark.createDataFrame(SUB_ROWS, SUBSCRIPTION_EVENTS.schema)


def rows(df):
    return [tuple(r) for r in df.collect()]


class TestSchemas:
    def test_daily_plays_schema(self):
        expected = StructType(
            [
                StructField("user_id", StringType(), nullable=False),
                StructField("play_date", DateType(), nullable=False),
                StructField("plays", LongType(), nullable=False),
            ]
        )
        schema = ex.DAILY_PLAYS_SCHEMA
        assert schema == expected

    def test_read_users_csv_uses_explicit_types(self, spark, tmp_path: Path):
        path = tmp_path / "users.csv"
        path.write_text("user_id,country,signup_date,birth_year\nu1,MX,2026-01-15,1990\n")
        df = ex.read_users_csv(spark, str(path))
        assert df.schema["signup_date"].dataType == DateType()
        assert df.schema["birth_year"].dataType == IntegerType()
        assert rows(df) == [("u1", "MX", date(2026, 1, 15), 1990)]


class TestLazyEvaluation:
    def test_transformation_runs_no_job_until_an_action(self, spark, events):
        tracker = spark.sparkContext.statusTracker()
        jobs_before = len(tracker.getJobIdsForGroup())

        result = ex.add_minutes_played(events)  # transformation: only builds a plan
        assert len(tracker.getJobIdsForGroup()) == jobs_before

        result.collect()  # action: now Spark runs a job
        assert len(tracker.getJobIdsForGroup()) > jobs_before

    def test_add_minutes_played_values(self, events):
        result = ex.add_minutes_played(events).filter("event_id = 'e1'").first()
        assert result.minutes_played == 3.33


class TestSelectFilterWithColumn:
    def test_mobile_long_plays(self, events):
        result = ex.mobile_long_plays(events, min_ms=60_000)
        assert result.columns == ["event_id", "user_id", "track_id", "minutes"]
        assert sorted(rows(result)) == [
            ("e1", "u1", "t1", 3.3),
            ("e4", "u2", "t2", 4.0),
            ("e6", "u3", "t1", 2.0),
        ]

    def test_null_device_is_not_mobile(self, events):
        ids = {r.event_id for r in ex.mobile_long_plays(events, min_ms=0).collect()}
        assert "e5" not in ids  # device_type is null


class TestAggregations:
    def test_user_listening_summary(self, events):
        assert rows(ex.user_listening_summary(events)) == [
            ("u1", 3, 2, 6.83, datetime(2026, 11, 1, 8, 0)),
            ("u2", 2, 2, 5.5, datetime(2026, 11, 1, 12, 0)),
            ("u3", 2, 2, 3.0, datetime(2026, 11, 2, 9, 0)),
        ]


class TestJoins:
    def test_plays_per_genre(self, events, tracks):
        # inner join drops e7 (unknown track); t3 has no genre -> "unknown"
        assert rows(ex.plays_per_genre(events, tracks)) == [
            ("pop", 3),
            ("rock", 2),
            ("unknown", 1),
        ]

    def test_inactive_users(self, users, events):
        result = ex.inactive_users(users, events)
        assert result.columns == USERS.schema.fieldNames()
        assert [r.user_id for r in result.collect()] == ["u4"]

    def test_orphan_events(self, events, tracks):
        assert [r.event_id for r in ex.orphan_events(events, tracks).collect()] == ["e7"]


class TestWindows:
    def test_top_track_per_country(self, events):
        assert rows(ex.top_tracks_per_country(events, n=1)) == [
            ("MX", "t1", 2, 1),
            ("UNKNOWN", "t1", 1, 1),
            ("US", "t2", 1, 1),  # tie with t3, broken by track_id
        ]

    def test_top_two_tracks_per_country(self, events):
        result = ex.top_tracks_per_country(events, n=2)
        assert [(r.country, r.track_id) for r in result.collect() if r.country == "MX"] == [
            ("MX", "t1"),
            ("MX", "t2"),
        ]

    def test_seconds_since_previous_play(self, events):
        assert rows(ex.seconds_since_previous_play(events)) == [
            ("e1", "u1", None),
            ("e2", "u1", 300),
            ("e3", "u1", 132_900),
            ("e4", "u2", None),
            ("e5", "u2", 600),
            ("e6", "u3", None),
            ("e7", "u3", 1_800),
        ]

    def test_latest_subscription(self, subscriptions):
        assert rows(ex.latest_subscription(subscriptions)) == [
            ("u1", "premium", "upgraded"),
            ("u2", "premium", "cancelled"),
            ("u3", "student", "started"),
        ]


class TestCleaning:
    def test_dedupe_events(self, spark):
        duplicated = spark.createDataFrame(EVENTS + EVENTS[:2], LISTENING_EVENTS.schema)
        result = ex.dedupe_events(duplicated)
        assert result.count() == len(EVENTS)
        assert result.select("event_id").distinct().count() == len(EVENTS)

    def test_clean_raw_users(self, spark):
        raw = spark.createDataFrame(
            [
                (" u1 ", "mx", "2026-01-15", "1990"),
                ("u2", None, "2026-02-01", ""),
                ("u3", " us", "not-a-date", "unknown"),
                (None, "BR", "2026-03-01", "1985"),
            ],
            "user_id string, country string, signup_date string, birth_year string",
        )
        result = ex.clean_raw_users(raw)
        assert result.schema["signup_date"].dataType == DateType()
        assert result.schema["birth_year"].dataType == IntegerType()
        assert rows(result) == [
            ("u1", "MX", date(2026, 1, 15), 1990),
            ("u2", "UNKNOWN", date(2026, 2, 1), None),
            ("u3", "US", None, None),
        ]


class TestParquet:
    def test_write_is_partitioned_by_date(self, events, tmp_path: Path):
        ex.write_plays_parquet(events, str(tmp_path / "plays"))
        folders = sorted(p.name for p in (tmp_path / "plays").iterdir() if p.is_dir())
        assert folders == ["play_date=2026-11-01", "play_date=2026-11-02"]

    def test_round_trip_keeps_types_and_overwrites(self, spark, events, tmp_path: Path):
        path = str(tmp_path / "plays")
        ex.write_plays_parquet(events, path)
        ex.write_plays_parquet(events, path)  # second write must replace, not append
        nov_1 = ex.read_plays_for_date(spark, path, date(2026, 11, 1))
        assert sorted(r.event_id for r in nov_1.collect()) == ["e1", "e2", "e4", "e5"]
        assert nov_1.schema["ms_played"].dataType == LongType()
        assert nov_1.schema["event_ts"].dataType == LISTENING_EVENTS.schema["event_ts"].dataType
