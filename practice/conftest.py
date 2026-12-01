import pytest

from music_streaming.spark import SparkConfig, spark_session


@pytest.fixture(scope="session")
def spark():
    config = SparkConfig(
        app_name="msp-practice",
        master="local[1]",
        shuffle_partitions=1,
        extra_conf={"spark.ui.enabled": "false"},
    )
    with spark_session(config) as session:
        yield session
