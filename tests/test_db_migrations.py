"""
tests/test_db_migrations.py — DB migration idempotency + safety guard tests
"""

import pytest
import sqlite3
import tempfile
import os
from pathlib import Path
from db import init_db, migrate_db, get_connection


@pytest.fixture
def tmp_db(tmp_path):
    db_path = tmp_path / "test.db"
    return db_path


class TestInitDb:
    def test_creates_all_tables(self, tmp_db):
        init_db(tmp_db)
        conn = get_connection(tmp_db)
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        conn.close()
        expected = {
            "properties", "raw_services", "raw_payments", "raw_reservations",
            "daily_snapshot", "bookings_on_books", "budgets", "monthly_costs",
            "rehat_expenses", "calendar_events", "ingest_log", "channel_mappings",
        }
        assert expected.issubset(tables)

    def test_idempotent_double_call(self, tmp_db):
        init_db(tmp_db)
        init_db(tmp_db)   # must not raise


class TestMigrateDb:
    def test_idempotent_on_fresh_db(self, tmp_db):
        init_db(tmp_db)
        migrate_db(tmp_db)
        migrate_db(tmp_db)   # second call must be safe

    def test_safety_guard_blocks_destructive_migration_when_data_exists(self, tmp_db):
        """
        If raw_services has rows but the PK is already correct, the destructive migration
        must NOT run (the PK check will find the correct PK and skip it entirely).
        If raw_services has rows with the OLD PK, the safety guard must abort without
        deleting data and print a warning.
        """
        init_db(tmp_db)
        conn = get_connection(tmp_db)
        # Insert a row with the correct PK format to simulate existing data
        conn.execute("""
            INSERT INTO raw_services (
                service_id, property_id, date, kind, fetched_at
            ) VALUES ('svc1', 'p1', '2024-03-15', 0, '2024-03-15T00:00:00')
        """)
        conn.commit()
        conn.close()

        # migrate_db should complete without destroying the row
        migrate_db(tmp_db)

        conn = get_connection(tmp_db)
        count = conn.execute("SELECT COUNT(*) FROM raw_services").fetchone()[0]
        conn.close()
        assert count == 1, "Data was deleted by migration despite correct PK!"


class TestNoBobSnapshotsTable:
    def test_bob_snapshots_table_not_created(self, tmp_db):
        """bob_snapshots was removed — it must not exist after init."""
        init_db(tmp_db)
        conn = get_connection(tmp_db)
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        conn.close()
        assert "bob_snapshots" not in tables


class TestSchemaMigrations:
    def test_schema_migrations_table_created(self, tmp_db):
        """After migrate_db(), schema_migrations table must exist."""
        init_db(tmp_db)
        migrate_db(tmp_db)
        conn = get_connection(tmp_db)
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        conn.close()
        assert "schema_migrations" in tables

    def test_versioned_migrations_recorded(self, tmp_db):
        """At least one version row must exist in schema_migrations after migrate_db()."""
        init_db(tmp_db)
        migrate_db(tmp_db)
        conn = get_connection(tmp_db)
        count = conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0]
        conn.close()
        assert count >= 1

    def test_migration_idempotency(self, tmp_db):
        """Running migrate_db() twice must not raise and must produce the same rows."""
        init_db(tmp_db)
        migrate_db(tmp_db)
        conn = get_connection(tmp_db)
        count_first = conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0]
        conn.close()

        migrate_db(tmp_db)  # second call — must not raise
        conn = get_connection(tmp_db)
        count_second = conn.execute("SELECT COUNT(*) FROM schema_migrations").fetchone()[0]
        conn.close()
        assert count_first == count_second

    def test_endpoint_rename_migration(self, tmp_db):
        """If ingest_log has a row with endpoint='telegram_digest', after migrate_db() it becomes 'owner_digest'."""
        init_db(tmp_db)
        conn = get_connection(tmp_db)
        conn.execute("""
            INSERT INTO ingest_log (property_id, endpoint, status, rows_upserted, ran_at)
            VALUES ('p1', 'telegram_digest', 'ok', 1, '2024-01-01T00:00:00')
        """)
        conn.commit()
        conn.close()

        migrate_db(tmp_db)

        conn = get_connection(tmp_db)
        row = conn.execute(
            "SELECT endpoint FROM ingest_log WHERE property_id='p1'"
        ).fetchone()
        conn.close()
        assert row["endpoint"] == "owner_digest"

    def test_anomaly_alerts_table_created(self, tmp_db):
        """After migrate_db(), anomaly_alerts table exists with correct columns."""
        init_db(tmp_db)
        migrate_db(tmp_db)
        conn = get_connection(tmp_db)
        tables = {r[0] for r in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()}
        assert "anomaly_alerts" in tables
        cols = {r[1] for r in conn.execute("PRAGMA table_info(anomaly_alerts)").fetchall()}
        conn.close()
        expected_cols = {"id", "property_id", "alert_type", "alert_date", "value", "threshold", "sent_at"}
        assert expected_cols.issubset(cols)
