"""Database mixin tests without an external database."""

from types import SimpleNamespace

import pytest
import sqlalchemy as sa

from agent_app.one.one_00_main import one
from agent_app.one.one_02_db import DbMixin


@pytest.fixture
def local_db():
    engine = sa.create_engine("sqlite:///:memory:")
    with engine.begin() as connection:
        connection.exec_driver_sql(
            "CREATE TABLE daily_trips "
            "(start_date TEXT PRIMARY KEY, trip_count INTEGER NOT NULL)"
        )
        connection.exec_driver_sql(
            "INSERT INTO daily_trips VALUES ('2025-12-01', 7)"
        )

    db = DbMixin()
    db.config = SimpleNamespace(schema_name="main")
    db.__dict__["engine"] = engine
    try:
        yield db
    finally:
        engine.dispose()


class TestDbMixin:
    def test_database_schema_str(self, local_db):
        result = local_db.database_schema_str
        assert "daily_trips" in result
        assert "start_date" in result
        assert "trip_count" in result

    def test_execute_sql_query(self, local_db):
        result = local_db.execute_sql_query(
            "SELECT SUM(trip_count) AS total_trips FROM daily_trips"
        )
        assert "total_trips" in result
        assert "|" in result
        assert "7" in result
        assert "Error" not in result


class TestEngines:
    def test_remote_postgres_engine_is_unscoped(self):
        assert one.remote_postgres_engine is not one.engine
        assert one.remote_postgres_engine.url.drivername.startswith(
            "postgresql"
        )
