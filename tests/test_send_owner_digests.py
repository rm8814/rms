"""
tests/test_send_owner_digests.py — 4-path coverage for send_owner_digests()

Paths:
1. happy_path — digest sent OK, log_ingest called with endpoint='owner_digest'
2. auto_disable_on_bad_id — send_message returns BAD_ID/BLOCKED → enabled=0 updated
3. missing_token_early_return — no TELEGRAM_BOT_TOKEN → returns early, send_message never called
4. per_row_exception_isolation — first row raises, second row still processed
"""

import os
import pytest
from unittest.mock import patch, MagicMock, call
from notifications.telegram_client import SendResult


# ── helpers ───────────────────────────────────────────────────────────────────

def _make_row(id=1, property_id="p1", chat_id="-100123", label="Owner Group"):
    row = MagicMock()
    row.__getitem__ = lambda self, k: {
        "id": id, "property_id": property_id, "chat_id": chat_id, "label": label,
    }[k]
    return row


def _make_conn(rows):
    """Return a mock connection whose execute().fetchall() returns rows."""
    conn = MagicMock()
    conn.execute.return_value.fetchall.return_value = rows
    return conn


# ── tests ─────────────────────────────────────────────────────────────────────

class TestSendOwnerDigests:
    def test_happy_path(self):
        """Digest sent OK → log_ingest called with endpoint='owner_digest'."""
        row = _make_row()
        conn = _make_conn([row])

        fake_data = {
            "data_partial": False,
            "data_missing": False,
            "week_start": "2024-03-04",
            "week_end": "2024-03-10",
        }

        with patch("scheduler.os.environ.get", return_value="fake_token"), \
             patch("scheduler.get_connection", return_value=conn), \
             patch("scheduler.query_owner_digest", return_value=fake_data) as mock_query, \
             patch("scheduler.format_owner_message", return_value="digest text") as mock_fmt, \
             patch("scheduler.send_message", return_value=SendResult.OK) as mock_send, \
             patch("scheduler.log_ingest") as mock_log:

            from scheduler import send_owner_digests
            send_owner_digests()

        mock_send.assert_called_once()
        mock_log.assert_called_once()
        log_call_args = mock_log.call_args[0]
        assert log_call_args[1] == "owner_digest"
        assert log_call_args[4] == "ok"

    def test_auto_disable_on_bad_id(self):
        """send_message returns BAD_ID → UPDATE notifications SET enabled=0 for that chat_id."""
        row = _make_row(id=5, property_id="p1", chat_id="-99999")
        conn = _make_conn([row])

        fake_data = {
            "data_partial": False,
            "data_missing": False,
            "week_start": "2024-03-04",
            "week_end": "2024-03-10",
        }

        with patch("scheduler.os.environ.get", return_value="fake_token"), \
             patch("scheduler.get_connection", return_value=conn), \
             patch("scheduler.query_owner_digest", return_value=fake_data), \
             patch("scheduler.format_owner_message", return_value="text"), \
             patch("scheduler.send_message", return_value=SendResult.BAD_ID), \
             patch("scheduler.log_ingest") as mock_log:

            from scheduler import send_owner_digests
            send_owner_digests()

        # Must have called UPDATE ... SET enabled=0
        update_calls = [
            str(c) for c in conn.execute.call_args_list
            if "enabled=0" in str(c)
        ]
        assert len(update_calls) >= 1

    def test_missing_token_early_return(self):
        """TELEGRAM_BOT_TOKEN not set → returns early, send_message never called."""
        with patch("scheduler.os.environ.get", return_value=None), \
             patch("scheduler.get_connection") as mock_conn, \
             patch("scheduler.send_message") as mock_send:

            from scheduler import send_owner_digests
            send_owner_digests()

        mock_conn.assert_not_called()
        mock_send.assert_not_called()

    def test_per_row_exception_isolation(self):
        """First row raises an exception; second row is still processed."""
        row1 = _make_row(id=1, property_id="p1", chat_id="-111")
        row2 = _make_row(id=2, property_id="p2", chat_id="-222")
        conn = _make_conn([row1, row2])

        call_count = {"n": 0}

        def flaky_query(c, prop_id, week_start):
            call_count["n"] += 1
            if call_count["n"] == 1:
                raise RuntimeError("simulated failure")
            return {
                "data_partial": False,
                "data_missing": False,
                "week_start": "2024-03-04",
                "week_end": "2024-03-10",
            }

        with patch("scheduler.os.environ.get", return_value="fake_token"), \
             patch("scheduler.get_connection", return_value=conn), \
             patch("scheduler.query_owner_digest", side_effect=flaky_query), \
             patch("scheduler.format_owner_message", return_value="text"), \
             patch("scheduler.send_message", return_value=SendResult.OK) as mock_send, \
             patch("scheduler.log_ingest") as mock_log:

            from scheduler import send_owner_digests
            send_owner_digests()   # must not raise

        # Second row was sent despite first row failing
        assert mock_send.call_count == 1
