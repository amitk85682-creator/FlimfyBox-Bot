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
        self.assertEqual(parse_worker_modes(""), ("normal", "adult", "explicit"))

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

        # Multi-line caption with promo on line 1 + movie Part 2 must be preserved
        g_promo = compute_ingest_group_identity(
            "normal",
            "Pushpa.Part.2.2024.720p.mkv",
            "🔥 Join @MyMovieChannel 🔥\n🎬 Pushpa Part 2 (2024) 720p\nHindi Dubbed",
        )
        self.assertEqual(g_promo["group_key"], "pushpapart2::2024")
        self.assertEqual(g_promo["year"], "2024")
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

    def test_is_paused_fails_closed_on_db_unavailable_or_error(self):
        # Case 1: DB connection unavailable -> fail-closed (True)
        repo_none = ChannelIngestRepository(lambda: None, lambda c: None)
        self.assertTrue(repo_none.is_paused())

        # Case 2: SQL execution raises -> fail-closed (True) and connection closed
        closed = {"count": 0}

        class _BrokenCursor(_ScriptedCursor):
            def execute(self, sql, params=None):
                raise RuntimeError("SSL connection closed unexpectedly")

        conn_err = _ScriptedConn(_BrokenCursor())
        repo_err = ChannelIngestRepository(lambda: conn_err, lambda c: closed.__setitem__("count", closed["count"] + 1))
        self.assertTrue(repo_err.is_paused())
        self.assertEqual(closed["count"], 1)

        # Case 3: Healthy DB with no pause lock row -> False
        cur_ok = _ScriptedCursor(responses=[None])
        repo_ok = ChannelIngestRepository(lambda: _ScriptedConn(cur_ok), lambda c: None)
        self.assertFalse(repo_ok.is_paused())

    def test_enqueue_channel_file_result_distinguishes_all_four_outcomes(self):
        payload = dict(
            mode="normal",
            inbox_chat_id=-1003823464401,
            inbox_message_id=501,
            media_type="document",
            file_unique_id="uid_501",
            file_id="fid_501",
            file_name="Pushpa.2.2024.1080p.mkv",
            file_size=1024,
            caption="",
            forward_title="",
            group_key="pushpa2::2024",
            detected_title="Pushpa 2",
            detected_year="2024",
        )

        # inserted
        repo_ins = ChannelIngestRepository(lambda: _ScriptedConn(_ScriptedCursor(responses=[None, (77,)])), lambda c: None)
        self.assertEqual(repo_ins.enqueue_channel_file_result(**payload), ("inserted", 77))

        # duplicate
        repo_dup = ChannelIngestRepository(lambda: _ScriptedConn(_ScriptedCursor(responses=[(77,), (78,)])), lambda c: None)
        self.assertEqual(repo_dup.enqueue_channel_file_result(**payload), ("duplicate", 78))

        # conflict (another bot already inserted the same channel_post)
        repo_conf = ChannelIngestRepository(lambda: _ScriptedConn(_ScriptedCursor(responses=[None, None])), lambda c: None)
        self.assertEqual(repo_conf.enqueue_channel_file_result(**payload), ("conflict", None))

        # error (DB unavailable)
        repo_err = ChannelIngestRepository(lambda: None, lambda c: None)
        self.assertEqual(repo_err.enqueue_channel_file_result(**payload), ("error", None))


class TestChannelIngestRuntimeFencing(unittest.TestCase):
    def _load_main_ingest_runtime(self, extra_ns=None):
        import ast
        import asyncio
        import json
        import logging
        import threading
        from datetime import timedelta
        from html import escape as html_escape

        source = MAIN_PY.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(MAIN_PY))
        target_names = {
            "_ingest_publish_normal_post",
            "_ChannelIngestLeaseLostError",
            "_process_channel_ingest_group",
            "channel_inbox_listener",
        }
        nodes = [
            node for node in tree.body
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name in target_names
        ]
        self.assertEqual({n.name for n in nodes}, target_names)

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        class _FakeRetryAfter(Exception):
            def __init__(self, retry_after=10):
                super().__init__(f"FloodWait {retry_after}")
                self.retry_after = retry_after

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logging": logging,
            "logger": logging.getLogger("test_channel_ingest_runtime"),
            "threading": threading,
            "timedelta": timedelta,
            "types": types,
            "html_escape": html_escape,
            "Update": object,
            "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
            "RetryAfter": _FakeRetryAfter,
            "run_async": _run_async,
            "_shutdown_requested": threading.Event(),
            "_sanitize_db_error": lambda e: str(e),
            "get_storage_channels": lambda: [-1003823464401],
            "get_readable_file_size": lambda sz: "1.2 GB",
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "_merge_quality_labels": lambda a, b: a or b or "1080p",
            "_merge_csv_values": lambda a, b: a or b or "Hindi",
            "_merge_extra_info": lambda a, b: a or b or "",
            "fallback_extraction": None,
            "_precheck_batch_file": lambda *a, **kw: (None, False, None),
            "_commit_batch_file": lambda *a, **kw: (555, 0),
            "_ingest_fetch_movie_record": lambda mid: {
                "movie_id": mid,
                "title": "Pushpa 2",
                "year": "2024",
                "genre": "Action",
                "rating": "8.0",
                "category": "Movies",
                "movie_lang": "Hindi",
                "poster_url": "https://img.example/poster.jpg",
            },
            "_ingest_publish_normal_post": None,
            "ADMIN_USER_ID": 999001,
            "_get_normal_inbox_channels": lambda: [-1003823464401],
            "_get_adult_inbox_channels": lambda: [],
        }

        async def _fake_fallback_extract(_text):
            return {"language": "Hindi", "extra_info": ""}

        async def _fake_publish_normal(bot, movie_info, saved_labels, committed_items):
            return True, [-1007777777777], None, None

        ns["fallback_extraction"] = _fake_fallback_extract
        ns["_resolve_post_target_channels"] = lambda **kw: (["-1007777777777"], False)
        ns["is_movie_posted_recently"] = lambda *a, **kw: False
        ns["re"] = __import__("re")
        if extra_ns:
            ns.update(extra_ns)

        mod = ast.Module(body=nodes, type_ignores=[])
        exec(compile(mod, str(MAIN_PY), "exec"), ns)
        if not extra_ns or "_ingest_publish_normal_post" not in extra_ns:
            ns["_real_ingest_publish_normal_post"] = ns["_ingest_publish_normal_post"]
            ns["_ingest_publish_normal_post"] = _fake_publish_normal
        return ns

    def test_post_lock_unavailable_defers_to_retry_wait_and_never_marks_completed(self):
        import asyncio

        calls = {"checkpoint": [], "retry": [], "terminal": [], "release_group": 0}

        class _FakeRepo:
            def renew_lease(self, *a, **kw):
                return True

            def checkpoint_item(self, item_id, token, **fields):
                calls["checkpoint"].append((item_id, fields))
                return True

            def acquire_post_lock(self, mode, movie_id, worker_id, ttl):
                return None  # Another bot holds the post lock!

            def release_post_lock(self, *a, **kw):
                pass

            def mark_item_retry_or_dlq(self, item_id, token, **kw):
                calls["retry"].append((item_id, kw))
                return "retry_wait"

            def mark_item_terminal(self, item_id, token, state, **kw):
                calls["terminal"].append((item_id, state))
                return True

            def release_group_lease(self, *a, **kw):
                calls["release_group"] += 1

        ns = self._load_main_ingest_runtime()
        app = types.SimpleNamespace(bot=types.SimpleNamespace())
        claimed = {
            "mode": "normal",
            "group_key": "pushpa2::2024",
            "lock_key": "group:normal:pushpa2::2024",
            "lease_token": "tok_1",
            "items": [{
                "id": 10,
                "mode": "normal",
                "inbox_chat_id": -1003823464401,
                "inbox_message_id": 77,
                "media_type": "document",
                "file_unique_id": "uid_10",
                "file_id": "fid_10",
                "file_name": "Pushpa.2.2024.1080p.mkv",
                "file_size": 1000000,
                "caption": "",
                "forward_title": "",
                "detected_title": "Pushpa 2",
                "detected_year": "2024",
                "stage": "metadata_resolved",
                "attempts": 1,
                "max_attempts": 6,
                "movie_id": 88,
                "movie_file_id": None,
                "storage_map": {},
            }],
        }

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](app, _FakeRepo(), "worker_a", claimed, lease_seconds=180)
        )
        self.assertEqual(processed, 0)
        self.assertEqual(failed, 1)
        self.assertEqual(calls["terminal"], [])
        self.assertEqual(len(calls["retry"]), 1)
        self.assertEqual(calls["retry"][0][1]["error_class"], "PostLockUnavailable")
        self.assertEqual(calls["retry"][0][1]["stage"], "file_db_committed")
        self.assertEqual(calls["release_group"], 1)

    def test_fenced_checkpoint_false_aborts_immediately_without_side_effects(self):
        import asyncio

        side_effects = {"copy": 0, "commit": 0, "post_lock": 0, "terminal": 0, "release_group": 0}

        class _StolenLeaseRepo:
            def renew_lease(self, *a, **kw):
                return False

            def checkpoint_item(self, item_id, token, **fields):
                return False  # Lease was stolen by another worker!

            def acquire_post_lock(self, *a, **kw):
                side_effects["post_lock"] += 1
                return "post_tok"

            def mark_item_terminal(self, *a, **kw):
                side_effects["terminal"] += 1
                return True

            def release_group_lease(self, *a, **kw):
                side_effects["release_group"] += 1

        def _commit_spy(*a, **kw):
            side_effects["commit"] += 1
            return (999, 0)

        class _BotSpy:
            async def copy_message(self, **kw):
                side_effects["copy"] += 1
                return types.SimpleNamespace(message_id=1234)

        ns = self._load_main_ingest_runtime({
            "_commit_batch_file": _commit_spy,
            "get_storage_channels": lambda: [-1009998887777],
        })
        app = types.SimpleNamespace(bot=_BotSpy())
        claimed = {
            "mode": "normal",
            "group_key": "pushpa2::2024",
            "lock_key": "group:normal:pushpa2::2024",
            "lease_token": "stale_tok",
            "items": [{
                "id": 11,
                "mode": "normal",
                "inbox_chat_id": -1003823464401,
                "inbox_message_id": 78,
                "media_type": "document",
                "file_unique_id": "uid_11",
                "file_id": "fid_11",
                "file_name": "Pushpa.2.2024.1080p.mkv",
                "file_size": 1000000,
                "caption": "",
                "forward_title": "",
                "detected_title": "Pushpa 2",
                "detected_year": "2024",
                "stage": "queued",
                "attempts": 1,
                "max_attempts": 6,
                "movie_id": 88,
                "movie_file_id": None,
                "storage_map": {},
            }],
        }

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](app, _StolenLeaseRepo(), "zombie_worker", claimed, lease_seconds=180)
        )
        self.assertEqual((processed, failed), (0, 0))
        self.assertEqual(side_effects["copy"], 0)
        self.assertEqual(side_effects["commit"], 0)
        self.assertEqual(side_effects["post_lock"], 0)
        self.assertEqual(side_effects["terminal"], 0)
        # Must NOT release the lock now owned by another worker
        self.assertEqual(side_effects["release_group"], 0)

    def test_listener_retries_uses_direct_fallback_and_alerts_admin_on_failure(self):
        import asyncio

        alerts = []
        pool_attempts = {"count": 0}

        class _AlwaysErrorRepo:
            def enqueue_channel_file_result(self, **kw):
                pool_attempts["count"] += 1
                return ("error", None)

        class _Bot:
            username = "FlimfyBoxBot"

            async def send_message(self, **kw):
                alerts.append(kw)

        msg = types.SimpleNamespace(
            chat=types.SimpleNamespace(id=-1003823464401),
            message_id=909,
            document=types.SimpleNamespace(
                file_name="Pushpa.2.2024.1080p.mkv",
                file_size=123456,
                file_unique_id="uid_909",
                file_id="fid_909",
                mime_type="video/x-matroska",
            ),
            video=None,
            caption="",
            forward_origin=None,
            forward_from_chat=None,
        )
        update = types.SimpleNamespace(channel_post=msg)
        context = types.SimpleNamespace(bot=_Bot())

        # Case A: Pool fails twice, direct fallback succeeds on 3rd attempt -> no admin alert
        direct_cur = _ScriptedCursor(responses=[None, (321,)])
        direct_conn = _ScriptedConn(direct_cur)
        direct_closed = {"count": 0}
        direct_conn.close = lambda: direct_closed.__setitem__("count", direct_closed["count"] + 1)

        ns_ok = self._load_main_ingest_runtime({
            "_get_ingest_repo": lambda background=False: _AlwaysErrorRepo(),
            "_open_batch18_direct_connection": lambda: direct_conn,
        })
        asyncio.run(ns_ok["channel_inbox_listener"](update, context))
        self.assertEqual(pool_attempts["count"], 2)
        self.assertEqual(direct_closed["count"], 1)
        self.assertEqual(len(alerts), 0)

        # Case B: Pool fails twice AND direct fallback also fails -> admin alerted!
        pool_attempts["count"] = 0
        ns_fail = self._load_main_ingest_runtime({
            "_get_ingest_repo": lambda background=False: _AlwaysErrorRepo(),
            "_open_batch18_direct_connection": lambda: None,
        })
        asyncio.run(ns_fail["channel_inbox_listener"](update, context))
        self.assertEqual(pool_attempts["count"], 2)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0]["chat_id"], 999001)
        self.assertIn("ChannelIngest Enqueue Failed", alerts[0]["text"])

    def test_normal_post_missing_poster_and_unconfigured_channel_defer_but_already_posted_completes(self):
        import asyncio

        def _make_claimed(item_id, movie_id):
            return {
                "mode": "normal",
                "group_key": f"movie::{movie_id}",
                "lock_key": f"group:normal:movie::{movie_id}",
                "lease_token": f"tok_{item_id}",
                "items": [{
                    "id": item_id,
                    "mode": "normal",
                    "inbox_chat_id": -1003823464401,
                    "inbox_message_id": 800 + item_id,
                    "media_type": "document",
                    "file_unique_id": f"uid_{item_id}",
                    "file_id": f"fid_{item_id}",
                    "file_name": "Pushpa.2.2024.1080p.mkv",
                    "file_size": 1000000,
                    "caption": "",
                    "forward_title": "",
                    "detected_title": "Pushpa 2",
                    "detected_year": "2024",
                    "stage": "file_db_committed",
                    "attempts": 1,
                    "max_attempts": 6,
                    "movie_id": movie_id,
                    "movie_file_id": 555,
                    "storage_map": {"-1003823464401": 800 + item_id},
                }],
            }

        def _run_case(*, poster_url, target_channels, already_posted):
            calls = {"retry": [], "terminal": [], "release_post": 0}

            class _Repo:
                def renew_lease(self, *a, **kw):
                    return True

                def checkpoint_item(self, *a, **kw):
                    return True

                def acquire_post_lock(self, *a, **kw):
                    return "post_tok_1"

                def release_post_lock(self, *a, **kw):
                    calls["release_post"] += 1

                def mark_item_retry_or_dlq(self, item_id, token, **kw):
                    calls["retry"].append((item_id, kw))
                    return "retry_wait"

                def mark_item_terminal(self, item_id, token, state, **kw):
                    calls["terminal"].append((item_id, state))
                    return True

                def release_group_lease(self, *a, **kw):
                    pass

            ns = self._load_main_ingest_runtime({
                "_resolve_post_target_channels": lambda **kw: (target_channels, False),
                "is_movie_posted_recently": lambda *a, **kw: already_posted,
                "_ingest_fetch_movie_record": lambda mid: {
                    "movie_id": mid,
                    "title": "Pushpa 2",
                    "year": "2024",
                    "genre": "Action",
                    "rating": "8.0",
                    "category": "Movies",
                    "movie_lang": "Hindi",
                    "poster_url": poster_url,
                },
            })
            # Use the real _ingest_publish_normal_post extracted from main.py
            ns["_ingest_publish_normal_post"] = ns["_real_ingest_publish_normal_post"]
            app = types.SimpleNamespace(bot=types.SimpleNamespace())
            processed, failed = asyncio.run(
                ns["_process_channel_ingest_group"](app, _Repo(), "worker_1", _make_claimed(21, 901), lease_seconds=180)
            )
            return processed, failed, calls

        # Case 1: Missing poster -> must defer to retry_wait with MissingPoster, NEVER completed
        p1, f1, c1 = _run_case(poster_url="N/A", target_channels=["-1007777777777"], already_posted=False)
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(c1["terminal"], [])
        self.assertEqual(c1["retry"][0][1]["error_class"], "MissingPoster")
        self.assertEqual(c1["retry"][0][1]["stage"], "file_db_committed")
        self.assertEqual(c1["release_post"], 1)

        # Case 2: No target channel configured -> must defer to retry_wait with NormalChannelNotConfigured
        p2, f2, c2 = _run_case(poster_url="https://img.example/p.jpg", target_channels=[], already_posted=False)
        self.assertEqual((p2, f2), (0, 1))
        self.assertEqual(c2["terminal"], [])
        self.assertEqual(c2["retry"][0][1]["error_class"], "NormalChannelNotConfigured")
        self.assertEqual(c2["release_post"], 1)

        # Case 3: Already posted within 7 days -> valid no-op, marks completed cleanly!
        p3, f3, c3 = _run_case(poster_url="N/A", target_channels=["-1007777777777"], already_posted=True)
        self.assertEqual((p3, f3), (1, 0))
        self.assertEqual(c3["retry"], [])
        self.assertEqual(c3["terminal"], [(21, "completed")])
        self.assertEqual(c3["release_post"], 1)

    def test_main_db_unavailable_falls_back_to_backup_db_and_checkpoints_copy(self):
        import asyncio
        import json

        main_db = -1001111111111
        backup_db = -1002222222222
        copy_attempts = []
        checkpoints = []
        committed_args = []
        terminals = []

        class _BotFallback:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                copy_attempts.append(chat_id)
                if chat_id == main_db:
                    raise RuntimeError("Bad Request: chat not found")
                return types.SimpleNamespace(message_id=707)

        class _Repo:
            def renew_lease(self, *a, **kw):
                return True

            def checkpoint_item(self, item_id, token, **fields):
                checkpoints.append((item_id, dict(fields)))
                return True

            def acquire_post_lock(self, *a, **kw):
                return "post_tok"

            def release_post_lock(self, *a, **kw):
                pass

            def mark_item_retry_or_dlq(self, *a, **kw):
                raise AssertionError(f"Should fallback to Backup DB instead of retrying: {kw}")

            def mark_item_terminal(self, item_id, token, state, **kw):
                terminals.append((item_id, state, kw.get("storage_map")))
                return True

            def release_group_lease(self, *a, **kw):
                pass

        def _commit_spy(*args):
            committed_args.append(args)
            return (9001, 0)

        ns = self._load_main_ingest_runtime({
            "get_storage_channels": lambda: [main_db, backup_db],
            "_commit_batch_file": _commit_spy,
        })
        app = types.SimpleNamespace(bot=_BotFallback())
        claimed = {
            "mode": "normal",
            "group_key": "pushpa2::2024",
            "lock_key": "group:normal:pushpa2::2024",
            "lease_token": "tok_fb",
            "items": [{
                "id": 31,
                "mode": "normal",
                "inbox_chat_id": -1009999999999,
                "inbox_message_id": 44,
                "media_type": "document",
                "file_unique_id": "uid_31",
                "file_id": "fid_31",
                "file_name": "Pushpa.2.2024.1080p.mkv",
                "file_size": 1000000,
                "caption": "",
                "forward_title": "",
                "detected_title": "Pushpa 2",
                "detected_year": "2024",
                "stage": "metadata_resolved",
                "attempts": 1,
                "max_attempts": 6,
                "movie_id": 88,
                "movie_file_id": None,
                "storage_map": {},
            }],
        }

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](app, _Repo(), "worker_fb", claimed, lease_seconds=180)
        )
        self.assertEqual((processed, failed), (1, 0))
        self.assertEqual(copy_attempts, [main_db, backup_db])
        # Successful Backup DB copy must be checkpointed immediately
        storage_cps = [f["storage_map"] for _, f in checkpoints if "storage_map" in f]
        self.assertIn({str(backup_db): 707}, storage_cps)
        # Committed main_url must point to the healthy Backup DB channel, NOT the failed Main DB
        self.assertEqual(len(committed_args), 1)
        self.assertEqual(committed_args[0][3], "https://t.me/c/2222222222/707")
        self.assertEqual(json.loads(committed_args[0][4]), {str(backup_db): 707})
        self.assertEqual(terminals[0][1], "completed")

    def test_backup_temporarily_unavailable_checkpoints_main_and_never_repeats_main_copy(self):
        import asyncio
        import json

        main_db = -1001111111111
        backup_db = -1002222222222
        persisted_storage_map = {}
        committed_args = []
        retries = []
        terminals = []

        ns = self._load_main_ingest_runtime({
            "get_storage_channels": lambda: [main_db, backup_db],
            "_commit_batch_file": lambda *args: (committed_args.append(args), (9002, 0))[1],
        })
        RetryAfterCls = ns["RetryAfter"]

        class _StatefulRepo:
            def renew_lease(self, *a, **kw):
                return True

            def checkpoint_item(self, item_id, token, **fields):
                if "storage_map" in fields and fields["storage_map"] is not None:
                    persisted_storage_map.clear()
                    persisted_storage_map.update(fields["storage_map"])
                return True

            def acquire_post_lock(self, *a, **kw):
                return "post_tok"

            def release_post_lock(self, *a, **kw):
                pass

            def mark_item_retry_or_dlq(self, item_id, token, **kw):
                retries.append(kw)
                return "retry_wait"

            def mark_item_terminal(self, item_id, token, state, **kw):
                terminals.append((item_id, state))
                return True

            def release_group_lease(self, *a, **kw):
                pass

        # Attempt 1: Main DB succeeds (505), Backup DB temporarily fails (RetryAfter)
        pass1_copies = []

        class _BotPass1:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                pass1_copies.append(chat_id)
                if chat_id == main_db:
                    return types.SimpleNamespace(message_id=505)
                raise RetryAfterCls(25)

        def _make_claimed(attempts):
            return {
                "mode": "normal",
                "group_key": "pushpa2::2024",
                "lock_key": "group:normal:pushpa2::2024",
                "lease_token": f"tok_{attempts}",
                "items": [{
                    "id": 32,
                    "mode": "normal",
                    "inbox_chat_id": -1009999999999,
                    "inbox_message_id": 45,
                    "media_type": "document",
                    "file_unique_id": "uid_32",
                    "file_id": "fid_32",
                    "file_name": "Pushpa.2.2024.1080p.mkv",
                    "file_size": 1000000,
                    "caption": "",
                    "forward_title": "",
                    "detected_title": "Pushpa 2",
                    "detected_year": "2024",
                    "stage": "storage_copying",
                    "attempts": attempts,
                    "max_attempts": 6,
                    "movie_id": 88,
                    "movie_file_id": None,
                    "storage_map": dict(persisted_storage_map),
                }],
            }

        p1, f1 = asyncio.run(
            ns["_process_channel_ingest_group"](
                types.SimpleNamespace(bot=_BotPass1()), _StatefulRepo(), "w1", _make_claimed(1), lease_seconds=180
            )
        )
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(pass1_copies, [main_db, backup_db])
        self.assertEqual(persisted_storage_map, {str(main_db): 505})
        self.assertEqual(len(retries), 1)
        self.assertEqual(retries[0]["stage"], "storage_copying")
        self.assertEqual(committed_args, [])

        # Attempt 2: Backup DB recovers -> ONLY Backup DB is copied; Main DB copy is NEVER repeated!
        pass2_copies = []

        class _BotPass2:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                pass2_copies.append(chat_id)
                if chat_id == main_db:
                    raise AssertionError("Main DB copy MUST NOT be repeated after checkpoint!")
                return types.SimpleNamespace(message_id=606)

        p2, f2 = asyncio.run(
            ns["_process_channel_ingest_group"](
                types.SimpleNamespace(bot=_BotPass2()), _StatefulRepo(), "w2", _make_claimed(2), lease_seconds=180
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(pass2_copies, [backup_db])
        self.assertEqual(persisted_storage_map, {str(main_db): 505, str(backup_db): 606})
        self.assertEqual(committed_args[0][3], "https://t.me/c/1111111111/505")
        self.assertEqual(json.loads(committed_args[0][4]), {str(main_db): 505, str(backup_db): 606})
        self.assertEqual(terminals, [(32, "completed")])

    def test_migration_25_adds_storage_map_to_batch18_job_items(self):
        versions = [v for v, _ in db_migrations.MIGRATIONS]
        self.assertIn(25, versions)
        cur = _ScriptedCursor(responses=[("batch18_job_items",)])
        conn = _ScriptedConn(cur)
        db_migrations._migration_25(conn)
        sql_blob = "\n".join(sql for sql, _ in cur.queries)
        self.assertIn("ADD COLUMN IF NOT EXISTS storage_map JSONB", sql_blob)

    def test_permanent_ingest_errors_route_ambiguous_identity_and_file_conflict_to_dlq(self):
        from catalog_identity import AmbiguousMovieIdentity

        self.assertTrue(
            is_permanent_ingest_error(
                AmbiguousMovieIdentity("No unique provider match. File retained for identity review.")
            )
        )
        self.assertTrue(
            is_permanent_ingest_error(
                ValueError("Telegram file is already attached to a different movie")
            )
        )
        self.assertTrue(
            is_permanent_ingest_error(
                ValueError("Telegram identifiers resolve to multiple stored file rows")
            )
        )
        self.assertFalse(is_permanent_ingest_error(TimeoutError("network hiccup")))
        self.assertFalse(is_permanent_ingest_error(RuntimeError("Database unavailable for file precheck")))

    def test_fetch_movie_metadata_falls_back_to_typed_year_filtered_tmdb_search(self):
        import ast
        import logging
        import re
        from urllib.parse import quote
        from catalog_identity import pick_tmdb_identity

        src = MAIN_PY.read_text(encoding="utf-8")
        tree = ast.parse(src)
        func_node = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "fetch_movie_metadata"
        )
        func_src = ast.get_source_segment(src, func_node)
        requested_urls = []

        class _Resp:
            def __init__(self, payload, status_code=200):
                self._payload = payload
                self.status_code = status_code

            def json(self):
                return self._payload

        class _FakeRequests:
            @staticmethod
            def get(url, params=None, timeout=None):
                requested_urls.append(url)
                if "omdbapi.com" in url:
                    return _Resp({"Response": "False", "Error": "Movie not found!"})
                if "/search/multi" in url:
                    # TMDb /search/multi ignores &year= and returns older hits on page 1
                    return _Resp({
                        "results": [
                            {
                                "id": 999,
                                "media_type": "movie",
                                "title": "Justice",
                                "release_date": "2017-01-01",
                            }
                        ]
                    })
                if "/search/movie" in url and "year=2024" in url:
                    return _Resp({
                        "results": [
                            {
                                "id": 123456,
                                "title": "Justice",
                                "release_date": "2024-10-16",
                                "overview": "A 2024 thriller.",
                                "vote_average": 6.8,
                                "genre_ids": [53, 80],
                                "poster_path": "/justice2024.jpg",
                            }
                        ]
                    })
                if "/movie/123456/external_ids" in url:
                    return _Resp({"imdb_id": "tt33123456"})
                return _Resp({})

        ns = {
            "os": types.SimpleNamespace(environ={"TMDB_API_KEY": "tmdb-key", "OMDB_API_KEY": ""}),
            "re": re,
            "quote": quote,
            "requests": _FakeRequests,
            "logger": logging.getLogger("test_tmdb_typed_fallback"),
            "TMDB_API_KEY": "tmdb-key",
            "OMDB_API_KEY": "",
            "_TMDB_GENRE_ID_MAP": {53: "Thriller", 80: "Crime"},
            "_find_best_tmdb_match": lambda res, q, y="", hc="": pick_tmdb_identity(res, q, y, hc),
            "normalize_artwork_url": lambda u: u,
            "clean_search_query": lambda q: q,
        }
        exec(compile(func_src, str(MAIN_PY), "exec"), ns)

        result = ns["fetch_movie_metadata"]("Justice", "2024", "", False, "Movies", False)
        self.assertIsNotNone(result)
        title, year, poster_url, genre, imdb_id, rating, plot, category, seasons_data = result
        self.assertEqual(title, "Justice")
        self.assertEqual(year, 2024)
        self.assertEqual(imdb_id, "tt33123456")
        self.assertEqual(category, "Movies")
        self.assertTrue(any("/search/movie" in u and "year=2024" in u for u in requested_urls))

    def test_metadata_matching_handles_season_year_default_movies_tv_and_plus_minus_one_year(self):
        import ast
        import logging
        import re
        from urllib.parse import quote
        from catalog_identity import pick_tmdb_identity

        src = MAIN_PY.read_text(encoding="utf-8")
        tree = ast.parse(src)
        func_node = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == "fetch_movie_metadata"
        )
        func_src = ast.get_source_segment(src, func_node)

        class _Resp:
            def __init__(self, payload, status_code=200):
                self._payload = payload
                self.status_code = status_code

            def json(self):
                return self._payload

        class _FakeRequests:
            @staticmethod
            def get(url, params=None, timeout=None):
                if "omdbapi.com" in url:
                    return _Resp({"Response": "False"})
                if "/tv/85552/external_ids" in url:
                    return _Resp({"imdb_id": "tt8772296"})
                if "/tv/85552?" in url:
                    return _Resp({"seasons": [{"season_number": 1, "air_date": "2019-06-16"}, {"season_number": 2, "air_date": "2022-01-09"}]})
                if "/tv/155123/external_ids" in url:
                    return _Resp({"imdb_id": "tt16758034"})
                if "/movie/585216/external_ids" in url:
                    return _Resp({"imdb_id": "tt9844522"})
                # 1) Euphoria (2022) S02 -> premiere 2019, Season 2 aired 2022
                if "Euphoria" in url:
                    if "/search/multi" in url:
                        return _Resp({"results": [{"id": 85552, "media_type": "tv", "name": "Euphoria", "first_air_date": "2019-06-16"}]})
                    if "/search/tv" in url and "first_air_date_year=2022" in url:
                        return _Resp({"results": []})
                    if "/search/tv" in url:
                        return _Resp({"results": [{"id": 85552, "name": "Euphoria", "first_air_date": "2019-06-16", "genre_ids": [18], "poster_path": "/euph.jpg"}]})
                # 2) Campus Diaries (2022) with default category_hint='Movies' -> unique TV series
                if "Campus" in url:
                    if "/search/multi" in url or ("/search/movie" in url):
                        return _Resp({"results": [{"id": 155123, "media_type": "tv", "name": "Campus Diaries", "first_air_date": "2022-01-07", "genre_ids": [18], "poster_path": "/cd.jpg"}] if "/search/multi" in url else []})
                    if "/search/tv" in url and "first_air_date_year=2022" in url:
                        return _Resp({"results": [{"id": 155123, "name": "Campus Diaries", "first_air_date": "2022-01-07", "genre_ids": [18], "poster_path": "/cd.jpg"}]})
                # 3) Escape Room: Tournament of Champions (2022) -> 2021 unique movie (±1 year)
                if "Escape" in url:
                    if "/search/multi" in url or ("year=2022" in url):
                        return _Resp({"results": []})
                    if "/search/movie" in url:
                        return _Resp({"results": [{"id": 585216, "title": "Escape Room: Tournament of Champions", "release_date": "2021-07-01", "genre_ids": [27, 53], "poster_path": "/er.jpg"}]})
                # 4) Ambiguous ±1 year (two different films with exact same name in 2023 & 2025) -> MUST return None!
                if "DupTitle" in url:
                    if "/search/movie" in url and "year=" not in url:
                        return _Resp({"results": [
                            {"id": 1, "title": "DupTitle", "release_date": "2023-05-01"},
                            {"id": 2, "title": "DupTitle", "release_date": "2025-05-01"},
                        ]})
                    return _Resp({"results": []})
                return _Resp({})

        ns = {
            "os": types.SimpleNamespace(environ={"TMDB_API_KEY": "tmdb-key", "OMDB_API_KEY": ""}),
            "re": re,
            "quote": quote,
            "requests": _FakeRequests,
            "logger": logging.getLogger("test_metadata_fixes"),
            "TMDB_API_KEY": "tmdb-key",
            "OMDB_API_KEY": "",
            "_TMDB_GENRE_ID_MAP": {18: "Drama", 27: "Horror", 53: "Thriller"},
            "_find_best_tmdb_match": lambda res, q, y="", hc="": pick_tmdb_identity(res, q, y, hc),
            "normalize_artwork_url": lambda u: u,
            "clean_search_query": lambda q: q,
        }
        exec(compile(func_src, str(MAIN_PY), "exec"), ns)

        # Case 1: Euphoria (2022) S02
        euph = ns["fetch_movie_metadata"]("Euphoria", "2022", "", False, "Web Series", False, "S02 E01-04 COMBINED")
        self.assertIsNotNone(euph)
        self.assertEqual(euph[0], "Euphoria")
        self.assertEqual(euph[1], 2019)
        self.assertEqual(euph[4], "tt8772296")

        # Case 2: Campus Diaries (2022) tagged default Movies -> resolves as Web Series
        cd = ns["fetch_movie_metadata"]("Campus Diaries", "2022", "Hindi", False, "Movies", False, "")
        self.assertIsNotNone(cd)
        self.assertEqual(cd[0], "Campus Diaries")
        self.assertEqual(cd[1], 2022)
        self.assertEqual(cd[4], "tt16758034")
        self.assertEqual(cd[7], "Web Series")

        # Case 3: Escape Room: Tournament of Champions (2022) -> 2021 unique ±1 yr
        er = ns["fetch_movie_metadata"]("Escape Room: Tournament of Champions", "2022", "Hindi", False, "Movies", False, "")
        self.assertIsNotNone(er)
        self.assertEqual(er[0], "Escape Room: Tournament of Champions")
        self.assertEqual(er[1], 2021)
        self.assertEqual(er[4], "tt9844522")

        # Case 4: Ambiguous ±1 yr namesakes must still return None (no guessing!)
        dup = ns["fetch_movie_metadata"]("DupTitle", "2024", "", False, "Movies", False, "")
        self.assertIsNone(dup)

    def test_broadcast_channel_normalization_and_chat_not_found_resilience(self):
        import ast
        import asyncio
        import logging
        import os
        import re
        from unittest import mock

        src = MAIN_PY.read_text(encoding="utf-8")
        tree = ast.parse(src)
        target_names = {
            "_normalize_broadcast_channel_token",
            "_broadcast_chat_candidates",
            "_send_photo_to_broadcast_channel",
            "_get_broadcast_channel_ids",
            "_ingest_publish_normal_post",
        }
        nodes = [
            node for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in target_names
        ]
        mod = ast.Module(body=nodes, type_ignores=[])
        ast.fix_missing_locations(mod)

        class _Btn:
            def __init__(self, text, url=None):
                self.text = text
                self.url = url

        class _Markup:
            def __init__(self, rows):
                self.rows = rows

            def to_dict(self):
                return {"inline_keyboard": []}

        saved_posts = []

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _make_landscape(url):
            return url

        ns = {
            "os": os,
            "re": re,
            "asyncio": asyncio,
            "logger": logging.getLogger("test_broadcast_fix"),
            "InlineKeyboardButton": _Btn,
            "InlineKeyboardMarkup": _Markup,
            "FILMFYBOX_CHANNEL_URL": "https://t.me/test",
            "_resolve_post_target_channels": lambda **kw: (ns["_get_broadcast_channel_ids"](), False),
            "run_async": _run_async,
            "is_movie_posted_recently": lambda *a, **kw: False,
            "make_landscape_poster": _make_landscape,
            "build_cinema_channel_caption": lambda **kw: "Caption",
            "save_post_to_db": lambda *a, **kw: saved_posts.append((a[0], a[1], a[2])),
            "_sanitize_db_error": lambda e: str(e),
        }
        exec(compile(mod, str(MAIN_PY), "exec"), ns)

        # 1) Normalization handles missing -100, quotes, @username, t.me/c links
        with mock.patch.dict(
            os.environ,
            {"BROADCAST_CHANNELS": ' "3823464401", https://t.me/c/1234567890/5, @MyPublicChan '},
        ):
            self.assertEqual(
                ns["_get_broadcast_channel_ids"](),
                ["-1003823464401", "-1001234567890", "@MyPublicChan"],
            )

        # 2) _send_photo_to_broadcast_channel retries -100 candidate when raw negative ID hits Chat not found
        calls = []

        class _BotRecover:
            username = "TestBot"

            async def send_photo(self, chat_id, **kwargs):
                calls.append(chat_id)
                if chat_id == -3823464401:
                    raise RuntimeError("Bad Request: Chat not found")
                return types.SimpleNamespace(
                    message_id=77,
                    photo=[types.SimpleNamespace(file_id="pfid")],
                    chat=types.SimpleNamespace(id=chat_id, title="Main Broadcast"),
                )

        sent_msg, resolved_id = asyncio.run(
            ns["_send_photo_to_broadcast_channel"](
                _BotRecover(), "-3823464401", photo="https://img/p.jpg", caption="Hi"
            )
        )
        self.assertEqual(calls, [-3823464401, -1003823464401])
        self.assertEqual(resolved_id, -1003823464401)
        self.assertEqual(sent_msg.message_id, 77)

        # 3) _ingest_publish_normal_post isolates broken channel #1 and still posts to healthy channel #2
        class _BotPartial:
            username = "TestBot"

            async def send_photo(self, chat_id, **kwargs):
                if chat_id == -1001111111111:
                    raise RuntimeError("Bad Request: Chat not found")
                return types.SimpleNamespace(
                    message_id=91,
                    photo=[types.SimpleNamespace(file_id="pfid2")],
                    chat=types.SimpleNamespace(id=chat_id, title="Good Broadcast"),
                )

        with mock.patch.dict(os.environ, {"BROADCAST_CHANNELS": "-1001111111111,-1002222222222"}):
            ok, posted, err_cls, err_msg = asyncio.run(
                ns["_ingest_publish_normal_post"](
                    _BotPartial(),
                    {"movie_id": 50, "title": "Relay", "year": "2024", "poster_url": "https://img/r.jpg"},
                    ["1080p"],
                    [{"file_name": "Relay.2024.1080p.mkv"}],
                )
            )
        self.assertTrue(ok)
        self.assertEqual(posted, [-1002222222222])
        self.assertIsNone(err_cls)
        self.assertEqual(saved_posts, [(50, -1002222222222, 91)])

    def test_reconciliation_report_detects_gaps_and_formats_channel_health(self):
        from services.channel_ingest import format_ingest_reconcile_html

        # Captured msg 486, 487, 489 (gap at 488)
        cur = _ScriptedCursor(
            responses=[
                [(-1006007836184, "normal", 3, 486, 489, [486, 487, 489])],
                [("duplicate", 2), ("dead_letter", 1)],
                [("normal", "euphoria::2022", "AmbiguousMovieIdentity", 1, 4, "No unique provider match")],
            ]
        )
        conn = _ScriptedConn(cur)
        repo = ChannelIngestRepository(lambda: conn, lambda c: None)
        report = repo.get_reconciliation_report()
        self.assertEqual(len(report["chats"]), 1)
        self.assertEqual(report["chats"][0]["missing_in_span"], [488])
        self.assertEqual(report["state_counts"]["duplicate"], 2)
        self.assertEqual(report["grouped_errors"][0]["group_key"], "euphoria::2022")

        html = format_ingest_reconcile_html(
            report,
            channel_health=[
                {"role": "Broadcast", "target": "-100999", "ok": False, "detail": "BadRequest: Chat not found"},
                {"role": "Normal Inbox", "target": "-1006007836184", "ok": True, "detail": "OK (Inbox)"},
            ],
        )
        self.assertIn("Chat not found", html)
        self.assertIn("488", html)
        self.assertIn("/ingestreconcile backfill", html)

        cur2 = _ScriptedCursor(responses=[[(486,), (487,), (489,)]])
        repo2 = ChannelIngestRepository(lambda: _ScriptedConn(cur2), lambda c: None)
        existing = repo2.get_existing_inbox_message_ids(-1006007836184, 486, 490)
        self.assertEqual(existing, {486, 487, 489})

    def test_autonomous_auto_heal_and_pruning(self):
        cur = _ScriptedCursor(responses=[[(101,), (102,)]])
        conn = _ScriptedConn(cur)
        repo = ChannelIngestRepository(lambda: conn, lambda c: None)
        healed = repo.requeue_transient_dead_letters(cooldown_minutes=20, max_items=25)
        self.assertEqual(healed, 2)
        sql_heal = cur.queries[0][0]
        self.assertIn("max_attempts < 18", sql_heal)
        self.assertIn("NOT LIKE 'storage_review_required:%%'", sql_heal)
        self.assertIn("AmbiguousMovieIdentity", sql_heal)

        cur_prune = _ScriptedCursor(responses=[], rowcount=5)
        conn_prune = _ScriptedConn(cur_prune)
        repo_prune = ChannelIngestRepository(lambda: conn_prune, lambda c: None)
        pruned = repo_prune.prune_old_terminal_noise(retention_days=30)
        self.assertEqual(pruned, 5)
        self.assertIn("('skipped_junk', 'duplicate', 'cancelled')", cur_prune.queries[0][0])


if __name__ == "__main__":
    unittest.main()
