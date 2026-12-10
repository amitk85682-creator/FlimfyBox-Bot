"""Regression tests for DB pool lazy self-healing and /batch18 checkpoint recovery."""

import ast
import asyncio
import logging
import pathlib
import re
import threading
import time
import types
import unittest
import uuid
from html import escape as html_escape

from services.bot_reliability import TieredConnectionGate


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"

TARGET_FUNCTIONS = {
    "_sanitize_db_error",
    "_ensure_db_pool",
    "_checkout_db_connection",
    "get_db_connection",
    "close_db_connection",
    "_is_batch18_undefined_table_error",
    "_open_batch18_direct_connection",
    "_batch18_ensure_tables_sync",
    "_batch18_db_create_job",
    "_batch18_db_add_item",
    "_batch18_internal_history",
    "_reset_batch18_session",
    "batch18_start",
}


class _FakeConn:
    def __init__(self, *, closed=0, fail_rollback=False, execute_fn=None, fetchall_rows=None):
        self.closed = closed
        self.fail_rollback = fail_rollback
        self.execute_fn = execute_fn
        self.fetchall_rows = list(fetchall_rows or [])
        self.committed = 0
        self.rolled_back = 0
        self.closed_calls = 0
        self.queries = []

    def rollback(self):
        if self.fail_rollback:
            raise RuntimeError("SSL SYSCALL error: EOF detected")
        self.rolled_back += 1

    def commit(self):
        self.committed += 1

    def close(self):
        self.closed_calls += 1
        self.closed = 1

    def cursor(self):
        conn = self

        class _Cur:
            def __enter__(self_cur):
                return self_cur

            def __exit__(self_cur, exc_type, exc, tb):
                return False

            def execute(self_cur, sql, params=None):
                conn.queries.append((sql, params))
                if conn.execute_fn:
                    conn.execute_fn(sql, params)

            def fetchone(self_cur):
                return (99,)

            def fetchall(self_cur):
                return list(conn.fetchall_rows)

        return _Cur()


class _FakePool:
    def __init__(self, conns):
        self._queue = list(conns)
        self.put_calls = []

    def getconn(self):
        if not self._queue:
            raise RuntimeError("connection pool exhausted")
        return self._queue.pop(0)

    def putconn(self, conn, close=False):
        self.put_calls.append((conn, close))
        if not close:
            self._queue.append(conn)


def _load_runtime():
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))
    nodes = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in TARGET_FUNCTIONS
    ]
    missing = TARGET_FUNCTIONS - {n.name for n in nodes}
    assert not missing, f"Missing expected functions in main.py: {missing}"

    fake_psycopg2 = types.SimpleNamespace(
        pool=types.SimpleNamespace(ThreadedConnectionPool=None),
        connect=None,
    )

    interactive_calls = []

    async def _run_interactive(fn, *args, **kwargs):
        interactive_calls.append(fn.__name__)
        return fn(*args, **kwargs)

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    ns = {
        "re": re,
        "time": time,
        "uuid": uuid,
        "threading": threading,
        "asyncio": asyncio,
        "html_escape": html_escape,
        "logger": logging.getLogger("test_batch18_checkpoint"),
        "psycopg2": fake_psycopg2,
        "DATABASE_URL": "postgresql://user:secretpass@db.example.com:5432/postgres",
        "DB_POOL_MAX_CONNECTIONS": 16,
        "DB_POOL_WEB_RESERVED_CONNECTIONS": 3,
        "DB_POOL_BG_MAX_CONNECTIONS": 2,
        "DB_POOL_ACQUIRE_TIMEOUT_SECONDS": 2.0,
        "DB_POOL_BG_ACQUIRE_TIMEOUT_SECONDS": 1.0,
        "BATCH18_MAX_FILES": 400,
        "_db_pool_gate": TieredConnectionGate(max_connections=16, web_reserved=3, background_max=2),
        "db_pool": None,
        "_db_pool_init_lock": threading.Lock(),
        "_db_pool_last_init_attempt": 0.0,
        "_db_pool_last_init_error": "",
        "_DB_POOL_RETRY_COOLDOWN_SECONDS": 0.0,
        "_db_checkout_tls": threading.local(),
        "_shutdown_requested": threading.Event(),
        "_BATCH18_TABLES_ENSURED": False,
        "_batch18_last_checkpoint_error": "",
        "current_request_id": lambda: "req-test",
        "ADMIN_IDS": {101},
        "BATCH_SESSION": {"active": False},
        "SUPER_BATCH_SESSION": {"active": False},
        "BATCH_18_SESSION": {"active": False, "status": "idle", "files": []},
        "BATCH18_SESSION_LOCK": asyncio.Lock(),
        "Update": object,
        "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
        "InlineKeyboardButton": lambda text, **kw: {"text": text, **kw},
        "InlineKeyboardMarkup": lambda rows: {"rows": rows},
        "run_interactive": _run_interactive,
        "run_async": _run_async,
        "_interactive_calls": interactive_calls,
    }

    mod = ast.Module(body=nodes, type_ignores=[])
    exec(compile(mod, str(MAIN_PY), "exec"), ns)
    return ns


class TestBatch18CheckpointRecovery(unittest.TestCase):
    def test_sanitize_db_error_redacts_credentials(self):
        ns = _load_runtime()
        err = RuntimeError("failed connecting to postgresql://postgres:SuperSecret123@db.host/app password=topsecret\nsecond line")
        cleaned = ns["_sanitize_db_error"](err)
        self.assertNotIn("SuperSecret123", cleaned)
        self.assertNotIn("topsecret", cleaned)
        self.assertIn("[redacted-dsn]", cleaned)
        self.assertIn("password=[redacted]", cleaned)
        self.assertNotIn("second line", cleaned)

    def test_lazy_pool_self_healing_recovers_after_failed_startup(self):
        ns = _load_runtime()
        healthy = _FakeConn()
        attempts = {"count": 0}

        def _pool_factory(minconn, maxconn, **kwargs):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("cold boot network unreachable")
            return _FakePool([healthy])

        ns["psycopg2"].pool.ThreadedConnectionPool = _pool_factory

        # First startup attempt fails -> pool stays None
        self.assertIsNone(ns["_ensure_db_pool"](force=True))
        self.assertIsNone(ns["db_pool"])
        self.assertIn("cold boot network unreachable", ns["_db_pool_last_init_error"])

        # Subsequent checkout self-heals the pool lazily instead of staying broken forever
        conn = ns["get_db_connection"]()
        self.assertIs(conn, healthy)
        self.assertIsNotNone(ns["db_pool"])
        ns["close_db_connection"](conn)

    def test_checkout_evicts_four_stale_idle_sockets_and_returns_healthy_fifth(self):
        ns = _load_runtime()
        dead_conns = [_FakeConn(fail_rollback=True) for _ in range(4)]
        healthy = _FakeConn()
        pool = _FakePool(dead_conns + [healthy])
        ns["db_pool"] = pool

        conn = ns["get_db_connection"]()
        self.assertIs(conn, healthy)
        closed_put_count = sum(1 for _, closed in pool.put_calls if closed)
        self.assertEqual(closed_put_count, 4)
        ns["close_db_connection"](conn)

    def test_create_job_inserts_without_ddl_and_recovers_on_undefined_table(self):
        ns = _load_runtime()

        # Case 1: Table exists -> single INSERT, no DDL executed
        good_conn = _FakeConn()
        ns["db_pool"] = _FakePool([good_conn])
        created = ns["_batch18_db_create_job"]("b18_ok001", 101, 400)
        self.assertEqual(created, "b18_ok001")
        self.assertEqual(len(good_conn.queries), 1)
        self.assertIn("INSERT INTO batch18_jobs", good_conn.queries[0][0])

        # Case 2: Table missing (42P01) -> runs CREATE TABLE IF NOT EXISTS, then retries INSERT
        table_created = {"ready": False}

        def _exec_missing_first(sql, params):
            if "CREATE TABLE IF NOT EXISTS batch18_jobs" in sql:
                table_created["ready"] = True
                return
            if "INSERT INTO batch18_jobs" in sql and not table_created["ready"]:
                err = RuntimeError('relation "batch18_jobs" does not exist')
                err.pgcode = "42P01"
                raise err

        c1 = _FakeConn(execute_fn=_exec_missing_first)
        c2 = _FakeConn(execute_fn=_exec_missing_first)
        c3 = _FakeConn(execute_fn=_exec_missing_first)
        ns["db_pool"] = _FakePool([c1, c2, c3])
        ns["_BATCH18_TABLES_ENSURED"] = False

        created2 = ns["_batch18_db_create_job"]("b18_auto002", 101, 400)
        self.assertEqual(created2, "b18_auto002")
        self.assertTrue(table_created["ready"])
        self.assertTrue(ns["_BATCH18_TABLES_ENSURED"])

    def test_create_job_falls_back_to_direct_connection_when_pool_unavailable(self):
        ns = _load_runtime()

        def _failing_pool(*args, **kwargs):
            raise RuntimeError("pool init blocked")

        direct_conn = _FakeConn()
        ns["psycopg2"].pool.ThreadedConnectionPool = _failing_pool
        ns["psycopg2"].connect = lambda dsn, connect_timeout=10: direct_conn

        created = ns["_batch18_db_create_job"]("b18_direct003", 101, 400)
        self.assertEqual(created, "b18_direct003")
        self.assertEqual(direct_conn.committed, 1)
        self.assertEqual(direct_conn.closed_calls, 1)

    def test_batch18_start_uses_run_interactive_and_surfaces_diagnostic_reason_on_failure(self):
        ns = _load_runtime()

        def _failing_pool(*args, **kwargs):
            raise RuntimeError("max client connections reached")

        def _failing_connect(*args, **kwargs):
            raise RuntimeError("max client connections reached")

        ns["psycopg2"].pool.ThreadedConnectionPool = _failing_pool
        ns["psycopg2"].connect = _failing_connect

        replies = []

        class _Msg:
            async def reply_text(self, text, **kwargs):
                replies.append((text, kwargs))

        update = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=101),
            message=_Msg(),
        )
        ctx = types.SimpleNamespace()

        asyncio.run(ns["batch18_start"](update, ctx))

        self.assertIn("_batch18_db_create_job", ns["_interactive_calls"])
        self.assertFalse(ns["BATCH_18_SESSION"]["active"])
        self.assertEqual(len(replies), 1)
        self.assertIn("database checkpoint was unavailable", replies[0][0])
        self.assertIn("max client connections reached", replies[0][0])

    def test_batch18_internal_history_returns_pooled_lease_preventing_active_13_leak(self):
        ns = _load_runtime()
        c1 = _FakeConn(fetchall_rows=[(1, "Nashili", "2025", "https://img/p.jpg", "RioPlus")])
        c2 = _FakeConn(fetchall_rows=[(1, "Nashili", "2025", "https://img/p.jpg", "RioPlus")])
        pool = _FakePool([c1, c2])
        ns["db_pool"] = pool

        # Exceed bot_max (16 - 3 = 13) consecutively; previously conn.close() leaked 1 lease per call
        for _ in range(20):
            hits = asyncio.run(ns["_batch18_internal_history"]("Nashili", "2025"))
            self.assertEqual(len(hits), 1)
            self.assertEqual(hits[0]["title"], "Nashili")

        self.assertEqual(c1.closed_calls, 0)
        self.assertEqual(c2.closed_calls, 0)
        self.assertEqual(ns["_db_pool_gate"].active_count(), 0)
        self.assertEqual(len(pool.put_calls), 20)
        self.assertTrue(all(closed is False for _, closed in pool.put_calls))

    def test_batch18_db_add_item_falls_back_to_direct_connection_when_pool_unavailable(self):
        ns = _load_runtime()

        def _failing_pool(*args, **kwargs):
            raise RuntimeError("pool exhausted")

        direct_conn = _FakeConn()
        ns["psycopg2"].pool.ThreadedConnectionPool = _failing_pool
        ns["psycopg2"].connect = lambda dsn, connect_timeout=10: direct_conn

        item_id = ns["_batch18_db_add_item"](
            "b18_direct004",
            {
                "index": 1,
                "file_id": "fid_1",
                "file_unique_id": "uid_1",
                "file_name": "Nashili.2025.1080p.mkv",
                "file_size": 1024000,
                "detected_title": "Nashili",
                "detected_year": "2025",
            },
        )
        self.assertEqual(item_id, 99)
        self.assertEqual(direct_conn.committed, 1)
        self.assertEqual(direct_conn.closed_calls, 1)
        self.assertTrue(any("INSERT INTO batch18_job_items" in q for q, _ in direct_conn.queries))

    def test_ensure_db_pool_keeps_warm_min_connections(self):
        ns = _load_runtime()
        seen = {}

        def _pool_factory(minconn, maxconn, **kwargs):
            seen["minconn"] = minconn
            seen["maxconn"] = maxconn
            return _FakePool([_FakeConn()])

        ns["DB_POOL_MIN_CONNECTIONS"] = 4
        ns["psycopg2"].pool.ThreadedConnectionPool = _pool_factory
        pool = ns["_ensure_db_pool"](force=True)
        self.assertIsNotNone(pool)
        self.assertEqual(seen["minconn"], 4)
        self.assertEqual(seen["maxconn"], 16)


if __name__ == "__main__":
    unittest.main()
