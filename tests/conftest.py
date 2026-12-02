"""Fixtures compartidas por todos los tests."""
import pytest

from ecobici import rules as R


@pytest.fixture(scope="session")
def spark():
    """Una sola SparkSession local para toda la corrida de tests (arrancarla cuesta ~5 s)."""
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("ecobici-tests")
        .config("spark.sql.session.timeZone", R.TIMEZONE)
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()