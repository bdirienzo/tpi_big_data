import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / "src")
)


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("tests")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    yield spark

    spark.stop()