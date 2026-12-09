"""Military-grade regression tests for Distributed Inbox/Storage Channel + PostgreSQL Queue Engine."""

import pathlib
import sys
import types
import unittest

try:
    import psycopg2  # noqa: F401
except ModuleNotFoundError:
    _pg_stub = types.ModuleType("psycopg2")
    _pg_stub.Error = Exception
    _pg_extras = types.ModuleType("psycopg2.extras")
    sys.modules["psycopg2"] = _pg_stub
    sys.modules["psycopg2.extras"] = _pg_extras

import db_migrations
from services.channel_ingest import (
    ChannelIngestRepository,
    compute_ingest_group_identity,
    compute_ingest_retry_delay,
    format_ingest_dashboard_html,
    is_ingest_junk_file,
    is_permanent_ingest_error,
    normalize_channel_id,
    parse_channel_id_set,
    parse_worker_modes,
    resolve_inbox_mode,
    seed_zero_hop_storage_map,
)


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"


class _ScriptedCursor:
    def __init__(self, responses=None, rowcount=1):
        self.queries = []
        self._responses = list(responses or [])
        self.rowcount = rowcount

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.queries.append((sql, params))

    def fetchone(self):
        if self._responses:
            return self._responses.pop(0)
        return None

    def fetchall(self):
        if self._responses:
            val = self._responses.pop(0)
            return val if isinstance(val, list) else [val]
        return []


class _ScriptedConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        return self._cursor

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class TestChannelIngestCoreLogic(unittest.TestCase):
    def test_channel_id_normalization_and_mode_routing(self):
        self.assertEqual(normalize_channel_id("-1003823464401"), -1003823464401)
        self.assertEqual(normalize_channel_id("3823464401"), -1003823464401)
        self.assertIsNone(normalize_channel_id("@username"))

        normal = parse_channel_id_set("-1001111111111, -1002222222222")
        adult = parse_channel_id_set("-1009999999999")
        self.assertEqual(resolve_inbox_mode(-1001111111111, normal, adult), "normal")
        self.assertEqual(resolve_inbox_mode(-1009999999999, normal, adult), "adult")
        self.assertIsNone(resolve_inbox_mode(-1007777777777, normal, adult))
        self.assertEqual(parse_worker_modes("adult"), ("adult",))
        self.assertEqual(parse_worker_modes(""), ("normal", "adult"))

    def test_zero_hop_storage_optimization_and_crash_resume(self):
        storage = [-1003823464401, -1003823464402, -1003823464403]

        # Inbox IS Primary Storage Channel (-1003823464401) -> skips primary copy (Zero-Hop!)
        seeded, missing, zero_hop = seed_zero_hop_storage_map(-1003823464401, 777, storage)
        self.assertTrue(zero_hop)
        self.assertEqual(seeded, {"-1003823464401": 777})
        self.assertEqual(missing, [-1003823464402, -1003823464403])

        # Resume after crash when channel #2 already completed -> only channel #3 left!
        seeded2, missing2, zero_hop2 = seed_zero_hop_storage_map(
            -1003823464401, 777, storage, existing_map={"-1003823464401": 777, "-1003823464402": 888}
        )
        self.assertFalse(zero_hop2)
        self.assertEqual(seeded2, {"-1003823464401": 777, "-1003823464402": 888})
        self.assertEqual(missing2, [-1003823464403])

        # Separate non-storage Inbox -> copies to all 3 storage channels
        seeded3, missing3, zero_hop3 = seed_zero_hop_storage_map(-1005555555555, 42, storage)
        self.assertFalse(zero_hop3)
        self.assertEqual(seeded3, {})
        self.assertEqual(missing3, storage)

    def test_deterministic_grouping_coalesces_multi_quality_files(self):
        g1 = compute_ingest_group_identity(
            "normal",
            "Pushpa.2.The.Rule.2024.1080p.WEB-DL.Hindi.x265.mkv",
            "@SomeChannel Pushpa 2 The Rule (2024) 1080p",
        )
        g2 = compute_ingest_group_identity(
            "normal",
            "Pushpa_2_The_Rule_(2024)_720p_HDRip_Dual_Audio.mp4",
            "",
        )
        self.assertEqual(g1["group_key"], g2["group_key"])
        self.assertEqual(g1["year"], "2024")

        a1 = compute_ingest_group_identity(
            "adult",
            "Nashili.(2025).S01E01.1080p.RioPlus.Hindi.mkv",
            "",
        )
        a2 = compute_ingest_group_identity(
            "adult",
            "Nashili.(2025).S01E02.720p.RioPlus.Hindi.mp4",
            "",
        )
        self.assertEqual(a1["group_key"], a2["group_key"])
        self.assertEqual(a1["year"], "2025")

    def test_junk_filter_and_retry_backoff_and_permanent_errors(self):
        self.assertTrue(is_ingest_junk_file("normal", "Track01.mp3", "", "audio/mpeg"))
        self.assertTrue(is_ingest_junk_file("adult", "Movie_Official_Trailer_2025.mp4", ""))
        self.assertFalse(is_ingest_junk_file("normal", "Stree.2.2024.1080p.WEB-DL.mkv", "", "video/x-matroska"))

        self.assertEqual(compute_ingest_retry_delay(1), 30.0)
        self.assertEqual(compute_ingest_retry_delay(2), 120.0)
        self.assertEqual(compute_ingest_retry_delay(5), 1800.0)
        self.assertEqual(compute_ingest_retry_delay(1, retry_after=45), 47.0)

        self.assertTrue(is_permanent_ingest_error(RuntimeError("Bad Request: message to copy not found")))
        self.assertFalse(is_permanent_ingest_error(TimeoutError("network hiccup")))


class TestChannelIngestRepositoryAndRecovery(unittest.TestCase):
    def test_enqueue_is_idempotent_and_detects_in_queue_duplicates(self):
        # Case 1: New file inserted cleanly
        cur1 = _ScriptedCursor(responses=[None, (42,)])
        conn1 = _ScriptedConn(cur1)
        repo1 = ChannelIngestRepository(lambda: conn1, lambda c: None)
        new_id = repo1.enqueue_channel_file(
            mode="normal",
            inbox_chat_id=-1003823464401,
            inbox_message_id=101,
            media_type="document",
            file_unique_id="uid_abc",
            file_id="fid_1",
            file_name="Pushpa.2.2024.1080p.mkv",
            file_size=123456,
            caption="",
            forward_title="",
            group_key="pushpa2::2024",
            detected_title="Pushpa 2",
            detected_year="2024",
        )
        self.assertEqual(new_id, 42)
        self.assertIn("ON CONFLICT (inbox_chat_id, inbox_message_id) DO NOTHING", cur1.queries[1][0])

        # Case 2: Second bot receives the same channel_post -> ON CONFLICT returns None
        cur2 = _ScriptedCursor(responses=[None, None])
        conn2 = _ScriptedConn(cur2)
        repo2 = ChannelIngestRepository(lambda: conn2, lambda c: None)
        dup_msg = repo2.enqueue_channel_file(
            mode="normal",
            inbox_chat_id=-1003823464401,
            inbox_message_id=101,
            media_type="document",
            file_unique_id="uid_abc",
            file_id="fid_2",
            file_name="Pushpa.2.2024.1080p.mkv",
            file_size=123456,
            caption="",
            forward_title="",
            group_key="pushpa2::2024",
            detected_title="Pushpa 2",
            detected_year="2024",
        )
        self.assertIsNone(dup_msg)

        # Case 3: Duplicate file_unique_id in a different message -> auto-marked 'duplicate'
        cur3 = _ScriptedCursor(responses=[(42,), (43,)])
        conn3 = _ScriptedConn(cur3)
        repo3 = ChannelIngestRepository(lambda: conn3, lambda c: None)
        repo3.enqueue_channel_file(
            mode="normal",
            inbox_chat_id=-1003823464401,
            inbox_message_id=102,
            media_type="document",
            file_unique_id="uid_abc",
            file_id="fid_3",
            file_name="Pushpa.2.2024.1080p.mkv",
            file_size=123456,
            caption="",
            forward_title="",
            group_key="pushpa2::2024",
            detected_title="Pushpa 2",
            detected_year="2024",
        )
        insert_params = cur3.queries[1][1]
        self.assertIn("duplicate", insert_params)

    def test_fenced_checkpoint_rejects_stale_zombie_worker_token(self):
        cur = _ScriptedCursor(rowcount=0)
        conn = _ScriptedConn(cur)
        repo = ChannelIngestRepository(lambda: conn, lambda c: None)
        ok = repo.checkpoint_item(55, "stale_token", stage="storage_copying", storage_map={"-1001": 99})
        self.assertFalse(ok)
        self.assertIn("WHERE id = %s AND lease_token = %s", cur.queries[0][0])

    def test_reclaim_expired_leases_preserves_checkpoints_and_escalates_exhausted(self):
        cur = _ScriptedCursor(responses=[[(10,), (11,)]])
        conn = _ScriptedConn(cur)
        repo = ChannelIngestRepository(lambda: conn, lambda c: None)
        count = repo.reclaim_expired_leases()
        self.assertEqual(count, 2)
        update_sql = cur.queries[1][0]
        self.assertIn("WHEN attempts >= max_attempts THEN 'dead_letter'", update_sql)
        # Must NOT wipe movie_id or storage_map on reclaim
        self.assertNotIn("movie_id = NULL", update_sql)
        self.assertNotIn("storage_map = '{}'", update_sql)

    def test_retry_or_dlq_escalates_on_max_attempts_and_respects_floodwait(self):
        cur1 = _ScriptedCursor()
        conn1 = _ScriptedConn(cur1)
        repo1 = ChannelIngestRepository(lambda: conn1, lambda c: None)
        st1 = repo1.mark_item_retry_or_dlq(
            1, "tok", attempts=2, max_attempts=6, error_class="RetryAfter", error_detail="flood", retry_after=40
        )
        self.assertEqual(st1, "retry_wait")
        self.assertEqual(cur1.queries[0][1][2], 42.0)

        cur2 = _ScriptedCursor()
        conn2 = _ScriptedConn(cur2)
        repo2 = ChannelIngestRepository(lambda: conn2, lambda c: None)
        st2 = repo2.mark_item_retry_or_dlq(
            1, "tok", attempts=6, max_attempts=6, error_class="TimeoutError", error_detail="timed out"
        )
        self.assertEqual(st2, "dead_letter")

    def test_migration_24_and_dashboard_html_and_main_wiring(self):
        versions = [v for v, _ in db_migrations.MIGRATIONS]
        self.assertIn(24, versions)

        cur = _ScriptedCursor()
        conn = _ScriptedConn(cur)
        db_migrations._migration_24(conn)
        sql_blob = "\n".join(sql for sql, _ in cur.queries)
        self.assertIn("CREATE TABLE IF NOT EXISTS channel_ingest_queue", sql_blob)
        self.assertIn("CREATE TABLE IF NOT EXISTS channel_ingest_locks", sql_blob)
        self.assertIn("CREATE TABLE IF NOT EXISTS channel_ingest_workers", sql_blob)
        self.assertIn("UNIQUE (inbox_chat_id, inbox_message_id)", sql_blob)
        self.assertIn("ENABLE ROW LEVEL SECURITY", sql_blob)

        html = format_ingest_dashboard_html(
            {
                "paused": False,
                "state_counts": {"pending": 4, "completed": 120, "dead_letter": 1},
                "workers": [{"bot_username": "FlimfyBoxBot", "status": "processing", "current_group": "normal:pushpa2::2024", "processed_count": 60, "failed_count": 0}],
                "recent_dead_letters": [{"id": 9, "mode": "adult", "detected_title": "Test", "error_class": "TimeoutError", "error_detail": "timeout"}],
            },
            normal_channels=[-1003823464401],
            adult_channels=[-1009999999999],
            storage_channels=[-1003823464401],
        )
        self.assertIn("⚡Zero-Hop", html)
        self.assertIn("@FlimfyBoxBot", html)
        self.assertIn("/ingestretry", html)

        source = MAIN_PY.read_text(encoding="utf-8")
        self.assertIn("filters.UpdateType.CHANNEL_POST", source)
        self.assertIn("channel_inbox_listener", source)
        self.assertIn("asyncio.create_task(channel_ingest_worker(app))", source)
        for cmd in ("ingeststatus", "ingestretry", "ingestflush", "ingestpause", "ingestresume"):
            self.assertIn(f'CommandHandler("{cmd}"', source)


if __name__ == "__main__":
    unittest.main()
