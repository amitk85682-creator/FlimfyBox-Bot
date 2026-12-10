"""
Independent Storage Failover & Checkpoint Reliability Regression Suite
======================================================================
Verifies Scenarios A–F across ALL THREE ingestion pipelines:
  1. Batch18 (`_batch18_db_update_item`, `_batch18_upload_and_save_file`, `_batch18_db_get_failed_items`)
  2. SuperBatch / Batch (`_pm_save_file`, `_pm_save_file_locked`)
  3. Distributed Channel Ingest (`_process_channel_ingest_group`)

Scenarios tested independently per pipeline:
  A. Main fails, Backup succeeds (saves Backup DB URL + explicit warning).
  B. Main succeeds, Backup temporarily fails (remains retryable; ambiguous outcomes keep duplicate protection).
  C. Retry succeeds and ONLY Backup gets copied (Main DB never duplicated).
  D. Checkpoint DB failure after successful storage copy (stops/defers safely).
  E. Process restart after successful Main DB copy (new runtime reloads storage_map & copies Backup only).
  F. Both channels fail (marked failed/retryable without committing DB).
"""

import ast
import asyncio
import json
import logging
import pathlib
import types
import unittest
from datetime import datetime, timedelta, timezone

from services.channel_ingest import (
    is_permanent_ingest_error,
    seed_zero_hop_storage_map,
)


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"
MAIN_SOURCE = MAIN_PY.read_text(encoding="utf-8")
MAIN_TREE = ast.parse(MAIN_SOURCE, filename=str(MAIN_PY))

MAIN_DB = -1001111111111
BACKUP_DB = -1002222222222
MAIN_URL_501 = "https://t.me/c/1111111111/501"
MAIN_URL_505 = "https://t.me/c/1111111111/505"
BACKUP_URL_808 = "https://t.me/c/2222222222/808"


class _RetryAfter(Exception):
    def __init__(self, retry_after=30):
        super().__init__(f"FloodWait {retry_after}s")
        self.retry_after = retry_after


_RetryAfter.__name__ = "RetryAfter"


class _TimedOut(Exception):
    pass


_TimedOut.__name__ = "TimedOut"


class _NetworkError(Exception):
    pass


_NetworkError.__name__ = "NetworkError"


class _Forbidden(Exception):
    pass


_Forbidden.__name__ = "Forbidden"


def _extract_main_defs(names):
    selected = [
        node
        for node in MAIN_TREE.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        and node.name in names
    ]
    found = {node.name for node in selected}
    missing = set(names) - found
    assert not missing, f"Missing definitions in main.py: {missing}"
    return selected


# =============================================================================
# 1. Batch18 Checkpoint Reliability Unit Tests
# =============================================================================
class TestBatch18CheckpointReliability(unittest.TestCase):
    def _load_update_fn(self, get_conn_fn):
        nodes = _extract_main_defs({"_batch18_db_update_item"})
        closed = []
        ns = {
            "json": json,
            "logger": logging.getLogger("test_b18_ckpt"),
            "get_db_connection": get_conn_fn,
            "close_db_connection": lambda c: closed.append(c),
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns["_batch18_db_update_item"], closed

    def test_update_item_returns_true_only_when_row_updated_and_committed(self):
        class _Cur:
            rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params):
                self.last = (sql, params)

        class _Conn:
            committed = False
            rolled_back = False

            def cursor(self):
                return _Cur()

            def commit(self):
                self.committed = True

            def rollback(self):
                self.rolled_back = True

        conn = _Conn()
        fn, closed = self._load_update_fn(lambda: conn)
        ok = fn(42, stage="storage_copying", storage_map={str(MAIN_DB): 501})
        self.assertTrue(ok)
        self.assertTrue(conn.committed)
        self.assertFalse(conn.rolled_back)
        self.assertEqual(closed, [conn])

    def test_update_item_returns_false_on_missing_connection(self):
        fn, _ = self._load_update_fn(lambda: None)
        self.assertFalse(fn(42, stage="storage_copying"))

    def test_update_item_returns_false_on_missing_row_rowcount_zero(self):
        class _Cur:
            rowcount = 0

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params):
                pass

        class _Conn:
            committed = False
            rolled_back = False

            def cursor(self):
                return _Cur()

            def commit(self):
                self.committed = True

            def rollback(self):
                self.rolled_back = True

        conn = _Conn()
        fn, _ = self._load_update_fn(lambda: conn)
        self.assertFalse(fn(999, stage="storage_copying"))
        self.assertFalse(conn.committed)
        self.assertTrue(conn.rolled_back)

    def test_update_item_returns_false_on_sql_and_rollback_failure(self):
        class _Cur:
            rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params):
                raise RuntimeError("SQL deadlock")

        class _Conn:
            def cursor(self):
                return _Cur()

            def commit(self):
                raise AssertionError("commit must not run on SQL error")

            def rollback(self):
                raise RuntimeError("rollback also failed")

        conn = _Conn()
        fn, closed = self._load_update_fn(lambda: conn)
        self.assertFalse(fn(42, stage="storage_copying"))
        self.assertEqual(closed, [conn])

    def test_update_item_returns_false_on_missing_item_id_or_empty_fields(self):
        called = []
        fn, _ = self._load_update_fn(lambda: called.append(1))
        self.assertFalse(fn(None, stage="storage_copying"))
        self.assertFalse(fn(0, stage="storage_copying"))
        self.assertFalse(fn(42, unknown_col="x"))
        self.assertEqual(called, [])


# =============================================================================
# 2. Pipeline 1: Batch18 Storage Failover Matrix (Scenarios A–F + Permanent Backup)
# =============================================================================
class TestBatch18StorageFailoverMatrix(unittest.TestCase):
    def _build_batch18_env(self, store=None, fail_checkpoint_on_storage_map=False):
        nodes = _extract_main_defs(
            {
                "_Batch18CheckpointError",
                "_is_permanent_storage_channel_error",
                "_batch18_upload_and_save_file",
                "_batch18_db_get_failed_items",
            }
        )
        db_store = store if store is not None else {
            "items": {
                101: {
                    "id": 101,
                    "batch_id": "b18-job-1",
                    "item_index": 0,
                    "update_id": 1001,
                    "source_chat_id": 555,
                    "source_message_id": 7001,
                    "media_type": "document",
                    "file_id": "fid-101",
                    "file_unique_id": "uid-101",
                    "file_name": "Sample.2026.1080p.mkv",
                    "file_size": 1024 * 1024 * 800,
                    "caption": "Sample 2026 1080p",
                    "forward_title": "",
                    "detected_title": "Sample",
                    "detected_year": "2026",
                    "state": "pending",
                    "stage": "accepted",
                    "storage_map": {},
                    "error_class": None,
                    "error_detail": None,
                }
            },
            "checkpoints": [],
            "movie_files": [],
        }

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _no_retry(coro_factory, label="", max_attempts=4, **_kwargs):
            return await coro_factory()

        def _update_item(item_id, **fields):
            db_store["checkpoints"].append((item_id, dict(fields)))
            if fail_checkpoint_on_storage_map and "storage_map" in fields and fields["storage_map"]:
                return False
            row = db_store["items"].get(item_id)
            if row is None:
                return False
            for k, v in fields.items():
                if k == "storage_map":
                    row[k] = dict(v or {})
                else:
                    row[k] = v
            return True

        class _FakeConn:
            def cursor(self):
                class _Cur:
                    def __enter__(self_c):
                        return self_c

                    def __exit__(self_c, *a):
                        return False

                    def execute(self_c, sql, params=None):
                        self_c._sql = sql
                        self_c._params = params

                    def fetchone(self_c):
                        if "FROM batch18_jobs" in self_c._sql:
                            return ("b18-job-1",)
                        return None

                    def fetchall(self_c):
                        if "FROM batch18_job_items" in self_c._sql:
                            out = []
                            for it in db_store["items"].values():
                                if it["state"] == "failed":
                                    out.append(
                                        (
                                            it["id"],
                                            it["item_index"],
                                            it["update_id"],
                                            it["source_chat_id"],
                                            it["source_message_id"],
                                            it["media_type"],
                                            it["file_id"],
                                            it["file_unique_id"],
                                            it["file_name"],
                                            it["file_size"],
                                            it["caption"],
                                            it["forward_title"],
                                            it["detected_title"],
                                            it["detected_year"],
                                            dict(it["storage_map"]),
                                            it.get("stage", "accepted"),
                                        )
                                    )
                            return out
                        return []

                return _Cur()

            def rollback(self):
                pass

            def commit(self):
                pass

        def _upsert_movie_file(
            conn, movie_id, label, size_str, main_url, backup_json, f_lang, f_extra, uid, file_id=None
        ):
            db_store["movie_files"].append(
                {
                    "movie_id": movie_id,
                    "label": label,
                    "main_url": main_url,
                    "backup_map": json.loads(backup_json),
                    "file_unique_id": uid,
                    "file_id": file_id,
                }
            )

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logger": logging.getLogger("test_b18_matrix"),
            "Optional": __import__("typing").Optional,
            "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
            "run_async": _run_async,
            "_batch18_db_update_item": _update_item,
            "_batch18_db_file_exists": lambda mid, uid: False,
            "_batch18_ensure_tables_sync": lambda: None,
            "_batch18_run_with_retry": _no_retry,
            "get_readable_file_size": lambda sz: "800 MB",
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "is_downgrade": lambda mid, label, extra, conn: (False, None),
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "get_db_connection": lambda: _FakeConn(),
            "close_db_connection": lambda conn: None,
            "upsert_movie_file": _upsert_movie_file,
            "auto_upgrade_delete": lambda *a, **kw: (0, []),
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, db_store

    def _make_record(self, copy_fn=None, storage_map=None):
        msg = None
        if copy_fn is not None:
            class _Msg:
                async def copy(self, chat_id):
                    return await copy_fn(chat_id)
            msg = _Msg()
        return {
            "batch_item_id": 101,
            "file_name": "Sample.2026.1080p.mkv",
            "file_size": 1024 * 1024 * 800,
            "caption": "Sample 2026 1080p",
            "file_unique_id": "uid-101",
            "file_id": "fid-101",
            "media_type": "document",
            "source_chat_id": 555,
            "source_message_id": 7001,
            "message": msg,
            "storage_map": dict(storage_map or {}),
        }

    def test_A_batch18_main_fails_backup_succeeds_saves_backup_url(self):
        ns, store = self._build_batch18_env()
        copy_calls = []

        async def _copy(chat_id):
            copy_calls.append(chat_id)
            if chat_id == MAIN_DB:
                raise _Forbidden("chat not found")
            return types.SimpleNamespace(message_id=808)

        res = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy), "sample|2026"
            )
        )
        self.assertEqual(res["status"], "saved")
        self.assertEqual(copy_calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(len(store["movie_files"]), 1)
        self.assertEqual(store["movie_files"][0]["main_url"], BACKUP_URL_808)
        self.assertEqual(store["movie_files"][0]["backup_map"], {str(BACKUP_DB): 808})
        self.assertEqual(store["items"][101]["storage_map"], {str(BACKUP_DB): 808})
        self.assertEqual(store["items"][101]["state"], "succeeded")
        self.assertEqual(store["items"][101]["error_class"], "PrimaryStorageUnavailable")
        self.assertTrue(res["partial_replication"])

    def test_B_and_C_batch18_main_succeeds_backup_temp_fails_then_retry_copies_backup_only(self):
        ns, store = self._build_batch18_env()
        calls_run1 = []

        async def _copy_run1(chat_id):
            calls_run1.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=501)
            raise _RetryAfter(25)

        rec = self._make_record(_copy_run1)
        res1 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", rec, "sample|2026"
            )
        )
        # Scenario B assertions
        self.assertEqual(calls_run1, [MAIN_DB, BACKUP_DB])
        self.assertEqual(res1["status"], "retry_backup")
        self.assertEqual(store["items"][101]["state"], "failed")
        self.assertEqual(store["items"][101]["stage"], "storage_copying")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501})
        self.assertEqual(store["movie_files"], [])

        # Scenario C assertions (retry copies ONLY Backup DB, never repeats Main DB)
        calls_run2 = []

        async def _copy_run2(chat_id):
            calls_run2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB MUST NOT be copied twice!")
            return types.SimpleNamespace(message_id=602)

        rec_retry = self._make_record(_copy_run2, storage_map=store["items"][101]["storage_map"])
        res2 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", rec_retry, "sample|2026"
            )
        )
        self.assertEqual(calls_run2, [BACKUP_DB])
        self.assertEqual(res2["status"], "saved")
        self.assertFalse(res2["partial_replication"])
        self.assertEqual(store["items"][101]["state"], "succeeded")
        self.assertEqual(store["items"][101]["stage"], "completed")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})
        self.assertIsNone(store["items"][101]["error_class"])
        self.assertEqual(len(store["movie_files"]), 1)
        self.assertEqual(store["movie_files"][0]["main_url"], MAIN_URL_501)
        self.assertEqual(store["movie_files"][0]["backup_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})

    def test_D_batch18_checkpoint_db_failure_after_main_copy_stops_safely(self):
        ns, store = self._build_batch18_env(fail_checkpoint_on_storage_map=True)
        copy_calls = []

        async def _copy(chat_id):
            copy_calls.append(chat_id)
            return types.SimpleNamespace(message_id=501 if chat_id == MAIN_DB else 602)

        with self.assertRaises(ns["_Batch18CheckpointError"]):
            asyncio.run(
                ns["_batch18_upload_and_save_file"](
                    types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy), "sample|2026"
                )
            )
        # Must stop right after Main DB checkpoint fails: Backup DB never copied, movie_files never saved
        self.assertEqual(copy_calls, [MAIN_DB])
        self.assertEqual(store["movie_files"], [])
        self.assertNotEqual(store["items"][101]["state"], "succeeded")

    def test_E_batch18_process_restart_reloads_storage_map_and_copies_backup_only(self):
        # Process 1: Main succeeds, Backup fails -> persisted in DB
        ns_proc1, shared_db = self._build_batch18_env()
        calls_proc1 = []

        async def _copy_proc1(chat_id):
            calls_proc1.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=501)
            raise _RetryAfter(25)

        res1 = asyncio.run(
            ns_proc1["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_proc1), "sample|2026"
            )
        )
        self.assertEqual(res1["status"], "retry_backup")
        self.assertEqual(calls_proc1, [MAIN_DB, BACKUP_DB])

        # Process 2: brand new runtime namespace reloads failed items from DB
        ns_proc2, _ = self._build_batch18_env(store=shared_db)
        batch_id, reloaded_records = ns_proc2["_batch18_db_get_failed_items"](admin_id=1001)
        self.assertEqual(batch_id, "b18-job-1")
        self.assertEqual(len(reloaded_records), 1)
        self.assertEqual(reloaded_records[0]["storage_map"], {str(MAIN_DB): 501})

        calls_proc2 = []

        class _BotProc2:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                calls_proc2.append(chat_id)
                if chat_id == MAIN_DB:
                    raise AssertionError("Process 2 MUST NOT repeat Main DB copy!")
                return types.SimpleNamespace(message_id=602)

        res2 = asyncio.run(
            ns_proc2["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=_BotProc2()),
                42,
                "Sample",
                "Hindi",
                reloaded_records[0],
                "sample|2026",
            )
        )
        self.assertEqual(res2["status"], "saved")
        self.assertEqual(calls_proc2, [BACKUP_DB])
        self.assertEqual(shared_db["items"][101]["state"], "succeeded")
        self.assertEqual(shared_db["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})
        self.assertEqual(shared_db["movie_files"][0]["main_url"], MAIN_URL_501)

    def test_F_batch18_both_channels_fail_marks_failed_without_db_save(self):
        ns, store = self._build_batch18_env()
        copy_calls = []

        async def _copy_fail_all(chat_id):
            copy_calls.append(chat_id)
            raise _RetryAfter(30)

        with self.assertRaises(RuntimeError):
            asyncio.run(
                ns["_batch18_upload_and_save_file"](
                    types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_fail_all), "sample|2026"
                )
            )
        self.assertEqual(copy_calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["items"][101]["state"], "failed")
        self.assertEqual(store["items"][101]["storage_map"], {})
        self.assertEqual(store["movie_files"], [])

    def test_batch18_permanent_backup_permission_failure_reported_explicitly(self):
        ns, store = self._build_batch18_env()
        copy_calls = []

        async def _copy_perm_backup(chat_id):
            copy_calls.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=501)
            raise _Forbidden("Forbidden: bot was kicked from the channel chat")

        res = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_perm_backup), "sample|2026"
            )
        )
        self.assertEqual(copy_calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(res["status"], "saved")
        self.assertTrue(res["partial_replication"])
        self.assertEqual(res["backup_permanent_error"]["chat_id"], BACKUP_DB)
        self.assertEqual(res["backup_permanent_error"]["error_class"], "Forbidden")
        self.assertEqual(store["items"][101]["error_class"], "BackupChannelPermanentError")
        self.assertIn("permanent Backup DB failure", store["items"][101]["error_detail"])
        self.assertEqual(store["movie_files"][0]["main_url"], MAIN_URL_501)

    def test_batch18_restart_after_confirmed_copy_and_failed_checkpoint_blocks_blind_retry(self):
        # Process 1: pre-copy intent succeeds, Main DB copy succeeds (501),
        # then post-copy storage_map checkpoint AND best-effort review write both fail (DB outage).
        ns_p1, shared_db = self._build_batch18_env()
        db_outage = {"down": False}
        orig_update = ns_p1["_batch18_db_update_item"]

        def _flaky_update(item_id, **fields):
            if db_outage["down"] or fields.get("storage_map"):
                db_outage["down"] = True
                return False
            return orig_update(item_id, **fields)

        ns_p1["_batch18_db_update_item"] = _flaky_update
        calls_p1 = []

        async def _copy_p1(chat_id):
            calls_p1.append(chat_id)
            return types.SimpleNamespace(message_id=501 if chat_id == MAIN_DB else 602)

        with self.assertRaises(ns_p1["_Batch18CheckpointError"]):
            asyncio.run(
                ns_p1["_batch18_upload_and_save_file"](
                    types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_p1), "sample|2026"
                )
            )
        self.assertEqual(calls_p1, [MAIN_DB])
        # Pre-copy write-ahead stage is durably persisted even though DB died after Telegram copy
        self.assertEqual(shared_db["items"][101]["stage"], f"storage_copy_pending:{MAIN_DB}")
        self.assertEqual(shared_db["movie_files"], [])

        # Process 2 (after restart, DB is back):
        # 1) Ordinary failed-item fetch MUST NOT return the uncertain item
        shared_db["items"][101]["state"] = "failed"
        ns_p2, _ = self._build_batch18_env(store=shared_db)
        _, retry_candidates = ns_p2["_batch18_db_get_failed_items"](admin_id=1001)
        self.assertEqual(retry_candidates, [])

        # 2) Even if directly invoked with persisted DB record, it MUST escalate to
        #    storage_review_required and NEVER blindly repeat the uncertain copy!
        calls_p2 = []

        async def _copy_p2(chat_id):
            calls_p2.append(chat_id)
            return types.SimpleNamespace(message_id=999)

        reloaded = self._make_record(_copy_p2, storage_map=shared_db["items"][101]["storage_map"])
        reloaded["stage"] = shared_db["items"][101]["stage"]
        res2 = asyncio.run(
            ns_p2["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", reloaded, "sample|2026"
            )
        )
        self.assertEqual(calls_p2, [])
        self.assertEqual(res2["status"], "review_required")
        self.assertEqual(res2["error_class"], "StorageCopyCheckpointFailed")
        self.assertEqual(shared_db["items"][101]["stage"], f"storage_review_required:{MAIN_DB}")
        self.assertEqual(shared_db["items"][101]["error_class"], "StorageCopyCheckpointFailed")
        self.assertEqual(shared_db["movie_files"], [])


# =============================================================================
# 3. Pipeline 2: SuperBatch / Batch Storage Failover Matrix (Scenarios A–F)
# =============================================================================
class TestSuperBatchStorageFailoverMatrix(unittest.TestCase):
    def _build_superbatch_env(self, store=None, fail_checkpoint_on_storage_map=False):
        nodes = _extract_main_defs({"_pm_save_file", "_pm_save_file_locked"})
        db_store = store if store is not None else {
            "row": {
                "state": "pending",
                "stage": "accepted",
                "storage_map": {},
                "storage_pending_chat": None,
                "retry_after_at": None,
                "error_class": None,
                "error_detail": None,
            },
            "checkpoints": [],
            "committed": [],
        }

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _fallback_extract(_text):
            return {"language": "Hindi", "extra_info": ""}

        def _update_item(item_id, **fields):
            db_store["checkpoints"].append((item_id, dict(fields)))
            if fail_checkpoint_on_storage_map and fields.get("storage_map"):
                raise RuntimeError("DB checkpoint write failed")
            for k in (
                "state",
                "stage",
                "storage_pending_chat",
                "retry_after_at",
                "error_class",
                "error_detail",
            ):
                if k in fields:
                    db_store["row"][k] = fields[k]
            if "storage_map" in fields and fields["storage_map"] is not None:
                db_store["row"]["storage_map"] = dict(fields["storage_map"])

        def _fetch_item(item_id):
            r = db_store["row"]
            return (
                item_id, "batch-1", 1001, 555, 2001, "document",
                "fid-1", "uid-1", "Movie.2026.1080p.mkv", 1024 * 1024 * 900,
                "Movie 2026 1080p", {"reviewed_movie_id": 42},
                r["state"], r["stage"], 0, 42, None,
                dict(r["storage_map"]), r["storage_pending_chat"],
                r["retry_after_at"], r["error_class"], r["error_detail"],
            )

        def _commit_spy(*args):
            db_store["committed"].append(args)
            return (777, 0)

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logger": logging.getLogger("test_sb_matrix"),
            "datetime": datetime,
            "timedelta": timedelta,
            "timezone": timezone,
            "RetryAfter": _RetryAfter,
            "_FILE_SAVE_LOCKS": {},
            "_FILE_SAVE_LOCKS_GUARD": asyncio.Lock(),
            "BATCH_SESSION": {"active": False, "movie_id": 42, "movie_title": "Movie", "language": "Hindi"},
            "get_db_connection": lambda: None,
            "close_db_connection": lambda c: None,
            "run_async": _run_async,
            "_batch_item_update": _update_item,
            "_batch_item_fetch": _fetch_item,
            "get_readable_file_size": lambda sz: "900 MB",
            "fallback_extraction": _fallback_extract,
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "_merge_quality_labels": lambda a, b: a or b or "1080p",
            "_merge_csv_values": lambda a, b: a or b or "Hindi",
            "_merge_extra_info": lambda a, b: a or b or "",
            "_precheck_batch_file": lambda *a, **kw: (None, False, None),
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "_commit_batch_file": _commit_spy,
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, db_store

    def _make_message(self, copy_fn):
        doc = types.SimpleNamespace(
            file_name="Movie.2026.1080p.mkv",
            file_size=1024 * 1024 * 900,
            file_id="fid-1",
            file_unique_id="uid-1",
            thumbnail=None,
            thumb=None,
        )

        class _Msg:
            document = doc
            video = None
            caption = ""
            text = None

            async def copy(self, chat_id):
                return await copy_fn(chat_id)

        return _Msg()

    def test_A_superbatch_main_fails_backup_succeeds_saves_backup_url(self):
        ns, store = self._build_superbatch_env()
        calls = []

        async def _copy(chat_id):
            calls.append(chat_id)
            if chat_id == MAIN_DB:
                raise ConnectionError("main refused")
            return types.SimpleNamespace(message_id=808)

        label = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy),
                types.SimpleNamespace(),
                batch_item_id=201,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertEqual(label, "1080p WEB-DL")
        self.assertEqual(calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["row"]["storage_map"], {str(BACKUP_DB): 808})
        self.assertEqual(store["row"]["state"], "succeeded")
        self.assertEqual(store["row"]["error_class"], "PrimaryStorageUnavailable")
        self.assertEqual(len(store["committed"]), 1)
        self.assertEqual(store["committed"][0][3], BACKUP_URL_808)

    def test_B_and_C_superbatch_backup_connection_error_and_retry_copies_backup_only(self):
        ns, store = self._build_superbatch_env()
        calls_1 = []

        async def _copy_1(chat_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise ConnectionError("backup connection dropped")

        res1 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_1),
                types.SimpleNamespace(),
                batch_item_id=202,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        # Scenario B assertions
        self.assertIsNone(res1)
        self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["row"]["state"], "failed")
        self.assertEqual(store["row"]["stage"], "storage_copying")
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505})
        self.assertIsNone(store["row"]["storage_pending_chat"])
        self.assertEqual(store["row"]["error_class"], "ConnectionError")
        self.assertEqual(store["committed"], [])

        # Scenario C assertions (retry copies ONLY missing Backup DB)
        calls_2 = []

        async def _copy_2(chat_id):
            calls_2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB copy MUST NOT repeat!")
            return types.SimpleNamespace(message_id=606)

        res2 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_2),
                types.SimpleNamespace(),
                batch_item_id=202,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertEqual(res2, "1080p WEB-DL")
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["row"]["state"], "succeeded")
        self.assertEqual(store["row"]["stage"], "completed")
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertIsNone(store["row"]["error_class"])
        self.assertEqual(len(store["committed"]), 1)
        self.assertEqual(store["committed"][0][3], MAIN_URL_505)

    def test_B_ambiguous_superbatch_backup_timeout_and_network_error_preserve_duplicate_protection(self):
        for exc_cls in (_TimedOut, _NetworkError):
            with self.subTest(exc_cls=exc_cls.__name__):
                ns, store = self._build_superbatch_env()
                calls = []

                async def _copy_ambig(chat_id, _e=exc_cls):
                    calls.append(chat_id)
                    if chat_id == MAIN_DB:
                        return types.SimpleNamespace(message_id=505)
                    raise _e("in-flight timeout/network drop")

                res = asyncio.run(
                    ns["_pm_save_file"](
                        self._make_message(_copy_ambig),
                        types.SimpleNamespace(),
                        batch_item_id=203,
                        batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
                    )
                )
                self.assertIsNone(res)
                self.assertEqual(calls, [MAIN_DB, BACKUP_DB])
                self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505})
                self.assertEqual(store["row"]["storage_pending_chat"], BACKUP_DB)
                self.assertEqual(store["row"]["state"], "unrecoverable")
                self.assertEqual(store["row"]["error_class"], "PartialStorageCopyOutcomeUnknown")
                self.assertEqual(store["committed"], [])

                # Blind retry while storage_pending_chat is set MUST NOT copy anything (duplicate safety)
                retry_calls = []

                async def _copy_must_not_run(chat_id):
                    retry_calls.append(chat_id)
                    return types.SimpleNamespace(message_id=999)

                res_retry = asyncio.run(
                    ns["_pm_save_file"](
                        self._make_message(_copy_must_not_run),
                        types.SimpleNamespace(),
                        batch_item_id=203,
                        batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
                    )
                )
                self.assertIsNone(res_retry)
                self.assertEqual(retry_calls, [])

    def test_D_superbatch_checkpoint_db_failure_after_main_copy_stops_safely(self):
        ns, store = self._build_superbatch_env(fail_checkpoint_on_storage_map=True)
        calls = []

        async def _copy(chat_id):
            calls.append(chat_id)
            return types.SimpleNamespace(message_id=505 if chat_id == MAIN_DB else 606)

        with self.assertRaises(RuntimeError):
            asyncio.run(
                ns["_pm_save_file"](
                    self._make_message(_copy),
                    types.SimpleNamespace(),
                    batch_item_id=204,
                    batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
                )
            )
        # Must stop immediately after Main DB checkpoint fails: Backup DB never copied, DB never committed
        self.assertEqual(calls, [MAIN_DB])
        self.assertEqual(store["committed"], [])

    def test_E_superbatch_process_restart_after_main_copy_copies_backup_only(self):
        ns_proc1, shared_db = self._build_superbatch_env()
        calls_1 = []

        async def _copy_1(chat_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _RetryAfter(30)

        res1 = asyncio.run(
            ns_proc1["_pm_save_file"](
                self._make_message(_copy_1),
                types.SimpleNamespace(),
                batch_item_id=205,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertIsNone(res1)
        self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
        self.assertEqual(shared_db["row"]["storage_map"], {str(MAIN_DB): 505})

        # Fresh process/runtime reloads persisted row from DB
        ns_proc2, _ = self._build_superbatch_env(store=shared_db)
        calls_2 = []

        async def _copy_2(chat_id):
            calls_2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Process 2 MUST NOT repeat Main DB copy!")
            return types.SimpleNamespace(message_id=606)

        res2 = asyncio.run(
            ns_proc2["_pm_save_file"](
                self._make_message(_copy_2),
                types.SimpleNamespace(),
                batch_item_id=205,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertEqual(res2, "1080p WEB-DL")
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(shared_db["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(shared_db["row"]["state"], "succeeded")
        self.assertEqual(shared_db["committed"][0][3], MAIN_URL_505)

    def test_F_superbatch_both_channels_fail_marks_failed_without_db_save(self):
        ns, store = self._build_superbatch_env()
        calls = []

        async def _copy_fail_all(chat_id):
            calls.append(chat_id)
            raise ConnectionError(f"down {chat_id}")

        res = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_fail_all),
                types.SimpleNamespace(),
                batch_item_id=206,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertIsNone(res)
        self.assertEqual(calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["row"]["state"], "failed")
        self.assertEqual(store["row"]["storage_map"], {})
        self.assertEqual(store["committed"], [])

    def test_superbatch_unclassified_backup_error_recorded_and_never_marked_succeeded(self):
        class _TelegramError(Exception):
            pass

        _TelegramError.__name__ = "TelegramError"

        class _BadRequest(Exception):
            pass

        _BadRequest.__name__ = "BadRequest"

        for exc_cls, err_msg in (
            (_TelegramError, "Internal server error 500"),
            (_BadRequest, "MESSAGE_TOO_LONG"),
        ):
            with self.subTest(exc_cls=exc_cls.__name__):
                ns, store = self._build_superbatch_env()
                calls_1 = []

                async def _copy_unclassified(chat_id, _cls=exc_cls, _msg=err_msg):
                    calls_1.append(chat_id)
                    if chat_id == MAIN_DB:
                        return types.SimpleNamespace(message_id=505)
                    raise _cls(_msg)

                res1 = asyncio.run(
                    ns["_pm_save_file"](
                        self._make_message(_copy_unclassified),
                        types.SimpleNamespace(),
                        batch_item_id=207,
                        batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
                    )
                )
                # Must NEVER silently mark two-channel replication succeeded!
                self.assertIsNone(res1)
                self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
                self.assertEqual(store["row"]["state"], "failed")
                self.assertEqual(store["row"]["stage"], "storage_copying")
                self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505})
                self.assertIsNone(store["row"]["storage_pending_chat"])
                self.assertEqual(store["row"]["error_class"], exc_cls.__name__)
                self.assertIn("unclassified Backup DB failure", store["row"]["error_detail"])
                self.assertEqual(store["committed"], [])

                # Once resolved, retry copies ONLY Backup DB and never repeats Main DB
                calls_2 = []

                async def _copy_retry_ok(chat_id):
                    calls_2.append(chat_id)
                    if chat_id == MAIN_DB:
                        raise AssertionError("Main DB MUST NOT repeat on retry!")
                    return types.SimpleNamespace(message_id=606)

                res2 = asyncio.run(
                    ns["_pm_save_file"](
                        self._make_message(_copy_retry_ok),
                        types.SimpleNamespace(),
                        batch_item_id=207,
                        batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
                    )
                )
                self.assertEqual(res2, "1080p WEB-DL")
                self.assertEqual(calls_2, [BACKUP_DB])
                self.assertEqual(store["row"]["state"], "succeeded")
                self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
                self.assertIsNone(store["row"]["error_class"])
                self.assertEqual(store["committed"][0][3], MAIN_URL_505)


# =============================================================================
# 4. Pipeline 3: Distributed Channel Ingest Failover Matrix (Scenarios A–F)
# =============================================================================
class TestChannelIngestStorageFailoverMatrix(unittest.TestCase):
    def _build_ingest_env(self, store=None, fail_checkpoint_on_storage_map=False):
        nodes = _extract_main_defs(
            {"_ChannelIngestLeaseLostError", "_process_channel_ingest_group"}
        )
        db_store = store if store is not None else {
            "item": {
                "id": 301,
                "mode": "normal",
                "inbox_chat_id": -1009999999999,
                "inbox_message_id": 77,
                "media_type": "document",
                "file_id": "fid-301",
                "file_unique_id": "uid-301",
                "file_name": "Sample.2026.1080p.mkv",
                "file_size": 1024 * 1024 * 900,
                "caption": "Sample 2026 1080p",
                "forward_title": "",
                "group_key": "sample|2026",
                "detected_title": "Sample",
                "detected_year": "2026",
                "stage": "queued",
                "state": "processing",
                "attempts": 1,
                "max_attempts": 6,
                "movie_id": None,
                "movie_file_id": None,
                "storage_map": {},
                "error_class": None,
                "error_detail": None,
            },
            "checkpoints": [],
            "retries": [],
            "terminals": [],
            "committed": [],
            "released": [],
        }

        class _FakeRepo:
            def renew_lease(self, item_ids, lock_key, lease_token, ttl):
                return True

            def checkpoint_item(self, item_id, lease_token, **fields):
                db_store["checkpoints"].append((item_id, lease_token, dict(fields)))
                if fail_checkpoint_on_storage_map and fields.get("storage_map"):
                    return False
                for k, v in fields.items():
                    if k == "storage_map" and v is not None:
                        db_store["item"]["storage_map"] = dict(v)
                    else:
                        db_store["item"][k] = v
                return True

            def mark_item_retry_or_dlq(self, item_id, lease_token, **kwargs):
                db_store["retries"].append((item_id, lease_token, dict(kwargs)))
                new_state = "dead_letter" if kwargs.get("force_dlq") else "retry_wait"
                db_store["item"]["state"] = new_state
                db_store["item"]["stage"] = kwargs.get("stage", db_store["item"]["stage"])
                db_store["item"]["error_class"] = kwargs.get("error_class")
                db_store["item"]["error_detail"] = kwargs.get("error_detail")
                return new_state

            def mark_item_terminal(self, item_id, lease_token, state, **kwargs):
                db_store["terminals"].append((item_id, lease_token, state, dict(kwargs)))
                db_store["item"]["state"] = state
                db_store["item"]["stage"] = kwargs.get("stage", "completed")
                if kwargs.get("storage_map") is not None:
                    db_store["item"]["storage_map"] = dict(kwargs["storage_map"])
                db_store["item"]["error_class"] = kwargs.get("error_class")
                db_store["item"]["error_detail"] = kwargs.get("error_detail")
                return True

            def acquire_post_lock(self, mode, movie_id, worker_id, ttl):
                return "post-lock-tok"

            def release_post_lock(self, mode, movie_id, token):
                pass

            def release_group_lease(self, item_ids, lock_key, lease_token, requeue_unfinished=True):
                db_store["released"].append((list(item_ids), lock_key, lease_token, requeue_unfinished))

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _prepare_superbatch_movie(_packet, _display_name):
            return {"movie_id": 42, "title": "Sample", "year": "2026", "language": "Hindi"}

        def _ingest_fetch_movie_record(mid):
            return {"movie_id": int(mid), "title": "Sample", "year": "2026", "language": "Hindi"}

        async def _fallback_extract(_text):
            return {"language": "Hindi", "extra_info": ""}

        async def _publish_normal(_bot, _info, _labels, _items):
            return (True, [-1008888888888], None, None)

        def _commit_spy(*args):
            db_store["committed"].append(args)
            return (777, 0)

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logging": logging,
            "logger": logging.getLogger("test_ingest_matrix"),
            "types": types,
            "timedelta": timedelta,
            "RetryAfter": _RetryAfter,
            "CHANNEL_INGEST_LEASE_TTL_SECONDS": 120,
            "_shutdown_requested": asyncio.Event(),
            "run_async": _run_async,
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "get_readable_file_size": lambda sz: "900 MB",
            "seed_zero_hop_storage_map": seed_zero_hop_storage_map,
            "is_permanent_ingest_error": is_permanent_ingest_error,
            "_sanitize_db_error": lambda e: str(e),
            "_prepare_superbatch_movie": _prepare_superbatch_movie,
            "_ingest_fetch_movie_record": _ingest_fetch_movie_record,
            "_ingest_publish_normal_post": _publish_normal,
            "fallback_extraction": _fallback_extract,
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "_merge_quality_labels": lambda a, b: a or b or "1080p",
            "_merge_csv_values": lambda a, b: a or b or "Hindi",
            "_merge_extra_info": lambda a, b: a or b or "",
            "_precheck_batch_file": lambda *a, **kw: (None, False, None),
            "_commit_batch_file": _commit_spy,
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, _FakeRepo(), db_store

    def _make_app(self, copy_fn):
        class _Bot:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                return await copy_fn(chat_id, from_chat_id, message_id)

        return types.SimpleNamespace(bot=_Bot())

    def _make_claimed(self, items, lock_key="lock-1", lease_token="lease-1"):
        return {
            "mode": "normal",
            "group_key": "sample|2026",
            "lock_key": lock_key,
            "lease_token": lease_token,
            "items": items,
        }

    def test_A_ingest_main_fails_backup_succeeds_saves_backup_url(self):
        ns, repo, store = self._build_ingest_env()
        calls = []

        async def _copy(chat_id, from_chat_id, message_id):
            calls.append(chat_id)
            if chat_id == MAIN_DB:
                raise _Forbidden("Bad Request: chat not found")
            return types.SimpleNamespace(message_id=808)

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy),
                repo,
                "worker-1",
                self._make_claimed([dict(store["item"])], "lock-1", "lease-1"),
            )
        )
        self.assertEqual((processed, failed), (1, 0))
        self.assertEqual(calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["committed"][0][3], BACKUP_URL_808)
        self.assertEqual(store["item"]["storage_map"], {str(BACKUP_DB): 808})
        self.assertEqual(store["item"]["state"], "completed")
        self.assertEqual(store["item"]["error_class"], "PrimaryStorageUnavailable")

    def test_B_and_C_ingest_main_succeeds_backup_temp_fails_then_retry_copies_backup_only(self):
        ns, repo, store = self._build_ingest_env()
        calls_1 = []

        async def _copy_1(chat_id, from_chat_id, message_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _RetryAfter(25)

        p1, f1 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_1),
                repo,
                "worker-1",
                self._make_claimed([dict(store["item"])], "lock-1", "lease-1"),
            )
        )
        # Scenario B assertions
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["item"]["state"], "retry_wait")
        self.assertEqual(store["item"]["stage"], "storage_copying")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505})
        self.assertEqual(store["committed"], [])
        self.assertEqual(store["terminals"], [])

        # Scenario C assertions (retry copies ONLY Backup DB)
        calls_2 = []

        async def _copy_2(chat_id, from_chat_id, message_id):
            calls_2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB copy MUST NOT repeat on retry!")
            return types.SimpleNamespace(message_id=606)

        retry_item = dict(store["item"])
        retry_item["attempts"] = 2
        p2, f2 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_2),
                repo,
                "worker-1",
                self._make_claimed([retry_item], "lock-1", "lease-2"),
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["item"]["state"], "completed")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertIsNone(store["item"]["error_class"])
        self.assertEqual(len(store["committed"]), 1)
        self.assertEqual(store["committed"][0][3], MAIN_URL_505)

    def test_D_ingest_checkpoint_db_failure_after_main_copy_stops_safely(self):
        ns, repo, store = self._build_ingest_env(fail_checkpoint_on_storage_map=True)
        calls = []

        async def _copy(chat_id, from_chat_id, message_id):
            calls.append(chat_id)
            return types.SimpleNamespace(message_id=505 if chat_id == MAIN_DB else 606)

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy),
                repo,
                "worker-1",
                self._make_claimed([dict(store["item"])], "lock-1", "lease-1"),
            )
        )
        self.assertEqual((processed, failed), (0, 0))
        # Must abort immediately after Main DB checkpoint fails: Backup DB never copied, DB never committed
        self.assertEqual(calls, [MAIN_DB])
        self.assertEqual(store["committed"], [])
        self.assertEqual(store["terminals"], [])

    def test_E_ingest_process_restart_new_worker_reloads_storage_map_and_copies_backup_only(self):
        # Worker A copies Main DB -> Backup hits ConnectionError -> deferred
        ns_a, repo_a, shared_db = self._build_ingest_env()
        calls_a = []

        async def _copy_a(chat_id, from_chat_id, message_id):
            calls_a.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _RetryAfter(20)

        p1, f1 = asyncio.run(
            ns_a["_process_channel_ingest_group"](
                self._make_app(_copy_a),
                repo_a,
                "worker-a",
                self._make_claimed([dict(shared_db["item"])], "lock-1", "lease-worker-a"),
            )
        )
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(calls_a, [MAIN_DB, BACKUP_DB])
        self.assertEqual(shared_db["item"]["storage_map"], {str(MAIN_DB): 505})

        # Worker B (simulated new process after restart) loads persisted item from DB
        ns_b, repo_b, _ = self._build_ingest_env(store=shared_db)
        calls_b = []

        async def _copy_b(chat_id, from_chat_id, message_id):
            calls_b.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("New worker after restart MUST NOT repeat Main DB copy!")
            return types.SimpleNamespace(message_id=606)

        reloaded_item = dict(shared_db["item"])
        reloaded_item["attempts"] = 2
        p2, f2 = asyncio.run(
            ns_b["_process_channel_ingest_group"](
                self._make_app(_copy_b),
                repo_b,
                "worker-b",
                self._make_claimed([reloaded_item], "lock-1", "lease-worker-b"),
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_b, [BACKUP_DB])
        self.assertEqual(shared_db["item"]["state"], "completed")
        self.assertEqual(shared_db["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(shared_db["committed"][0][3], MAIN_URL_505)

    def test_F_ingest_both_channels_fail_schedules_retry_without_db_save(self):
        ns, repo, store = self._build_ingest_env()
        calls = []

        async def _copy_fail_all(chat_id, from_chat_id, message_id):
            calls.append(chat_id)
            raise _RetryAfter(25)

        processed, failed = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_fail_all),
                repo,
                "worker-1",
                self._make_claimed([dict(store["item"])], "lock-1", "lease-1"),
            )
        )
        self.assertEqual((processed, failed), (0, 1))
        self.assertEqual(calls, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["item"]["state"], "retry_wait")
        self.assertEqual(store["item"]["storage_map"], {})
        self.assertEqual(store["committed"], [])
        self.assertEqual(store["terminals"], [])

    def test_ingest_restart_after_confirmed_copy_and_failed_checkpoint_escalates_to_review(self):
        from services.channel_ingest import ChannelIngestRepository

        # 1) Verify DB repository SQL guards (reclaim_expired_leases, release_group_lease, retry_dead_letters)
        class _SqlCur:
            def __init__(self):
                self.queries = []

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                self.queries.append((sql, params))

            def fetchall(self):
                return [(301,)]

        class _SqlConn:
            def __init__(self, cur):
                self._cur = cur

            def cursor(self):
                return self._cur

            def commit(self):
                pass

            def rollback(self):
                pass

        cur = _SqlCur()
        repo_sql = ChannelIngestRepository(lambda: _SqlConn(cur), lambda c: None)
        repo_sql.reclaim_expired_leases()
        reclaim_sql = cur.queries[1][0]
        self.assertIn("storage_copy_pending:%", reclaim_sql)
        self.assertIn("storage_review_required:", reclaim_sql)
        self.assertIn("StorageCopyCheckpointFailed", reclaim_sql)

        cur.queries.clear()
        repo_sql.release_group_lease([301], "lock-1", "lease-1", requeue_unfinished=True)
        self.assertIn("storage_review_required:", cur.queries[0][0])
        self.assertIn("NOT LIKE 'storage_copy_pending:%%'", cur.queries[1][0])

        cur.queries.clear()
        repo_sql.retry_dead_letters()
        self.assertIn("NOT LIKE 'storage_copy_pending:%%'", cur.queries[0][0])
        self.assertIn("NOT LIKE 'storage_review_required:%%'", cur.queries[0][0])

        # 2) Worker A: pre-copy checkpoint persists `storage_copy_pending:<MAIN_DB>`,
        #    Main DB copy succeeds (505), then post-copy storage_map checkpoint fails (DB outage).
        ns_a, repo_a, shared_db = self._build_ingest_env(fail_checkpoint_on_storage_map=True)
        # Simulate complete DB outage during post-copy cleanup so mark_item_retry_or_dlq doesn't mutate DB
        repo_a.mark_item_retry_or_dlq = lambda *a, **kw: "dead_letter"
        calls_a = []

        async def _copy_a(chat_id, from_chat_id, message_id):
            calls_a.append(chat_id)
            return types.SimpleNamespace(message_id=505 if chat_id == MAIN_DB else 606)

        p1, f1 = asyncio.run(
            ns_a["_process_channel_ingest_group"](
                self._make_app(_copy_a),
                repo_a,
                "worker-a",
                self._make_claimed([dict(shared_db["item"])], "lock-1", "lease-a"),
            )
        )
        self.assertEqual((p1, f1), (0, 0))
        self.assertEqual(calls_a, [MAIN_DB])
        # Pre-copy intent stage is durably recorded even after post-copy checkpoint failure
        self.assertEqual(shared_db["item"]["stage"], f"storage_copy_pending:{MAIN_DB}")
        self.assertEqual(shared_db["committed"], [])

        # 3) Worker B after process restart: receives row with `storage_copy_pending:<MAIN_DB>`,
        #    escalates immediately to dead_letter + `storage_review_required:<MAIN_DB>` with ZERO copy calls!
        ns_b, repo_b, _ = self._build_ingest_env(store=shared_db)
        calls_b = []

        async def _copy_b(chat_id, from_chat_id, message_id):
            calls_b.append(chat_id)
            return types.SimpleNamespace(message_id=999)

        reloaded = dict(shared_db["item"])
        reloaded["attempts"] = 2
        p2, f2 = asyncio.run(
            ns_b["_process_channel_ingest_group"](
                self._make_app(_copy_b),
                repo_b,
                "worker-b",
                self._make_claimed([reloaded], "lock-1", "lease-b"),
            )
        )
        self.assertEqual((p2, f2), (0, 1))
        self.assertEqual(calls_b, [])
        self.assertEqual(shared_db["item"]["state"], "dead_letter")
        self.assertEqual(shared_db["item"]["stage"], f"storage_review_required:{MAIN_DB}")
        self.assertEqual(shared_db["item"]["error_class"], "StorageCopyCheckpointFailed")
        self.assertEqual(shared_db["committed"], [])


# =============================================================================
# 5. SuperBatch Ambiguous Storage Operator Recovery Tests
# =============================================================================
class TestSuperBatchAmbiguousStorageRecovery(unittest.TestCase):
    def _build_recovery_env(self, initial_row=None):
        nodes = _extract_main_defs(
            {
                "_batch_pending_storage_reviews",
                "_batch_resolve_ambiguous_storage",
                "batch_storage_verify_command",
                "_pm_save_file",
                "_pm_save_file_locked",
            }
        )
        db_store = {
            "batch_status": "completed_with_errors",
            "admin_id": 101,
            "row": dict(
                initial_row
                or {
                    "id": 501,
                    "batch_id": "batch-ambig-1",
                    "state": "pending",
                    "stage": "accepted",
                    "storage_map": {},
                    "storage_pending_chat": None,
                    "retry_after_at": None,
                    "error_class": None,
                    "error_detail": None,
                }
            ),
            "committed": [],
            "replies": [],
        }

        class _Cur:
            rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                self._sql = sql
                self._params = params
                r = db_store["row"]
                if "UPDATE ingestion_batch_items" in sql and "storage_pending_chat = NULL" in sql:
                    next_stage, smap_json, item_id, pending_chat = params
                    if item_id == r["id"] and r["storage_pending_chat"] == pending_chat:
                        r["state"] = "pending"
                        r["stage"] = next_stage
                        r["storage_map"] = json.loads(smap_json)
                        r["storage_pending_chat"] = None
                        r["error_class"] = None
                        r["error_detail"] = None
                        r["retry_after_at"] = None
                        self.rowcount = 1
                    else:
                        self.rowcount = 0
                elif "UPDATE ingestion_batches" in sql:
                    db_store["batch_status"] = "processing"
                    self.rowcount = 1

            def fetchone(self):
                r = db_store["row"]
                if "FOR UPDATE OF i" in self._sql:
                    item_id, admin_id = self._params
                    if item_id == r["id"] and admin_id == db_store["admin_id"]:
                        return (
                            r["id"],
                            r["batch_id"],
                            r["state"],
                            r["stage"],
                            dict(r["storage_map"]),
                            r["storage_pending_chat"],
                        )
                    return None
                return None

            def fetchall(self):
                r = db_store["row"]
                if "storage_pending_chat IS NOT NULL" in self._sql:
                    batch_id, admin_id = self._params
                    if batch_id == r["batch_id"] and admin_id == db_store["admin_id"] and r["storage_pending_chat"] is not None:
                        return [
                            (
                                r["id"],
                                "Movie.2026.1080p.mkv",
                                r["state"],
                                r["stage"],
                                dict(r["storage_map"]),
                                r["storage_pending_chat"],
                                r["error_class"],
                                r["error_detail"],
                            )
                        ]
                return []

        class _Conn:
            def cursor(self):
                return _Cur()

            def commit(self):
                pass

            def rollback(self):
                pass

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _fallback_extract(_text):
            return {"language": "Hindi", "extra_info": ""}

        async def _safe_reply(msg, text, **kwargs):
            db_store["replies"].append(text)

        def _update_item(item_id, **fields):
            r = db_store["row"]
            for k in (
                "state",
                "stage",
                "storage_pending_chat",
                "retry_after_at",
                "error_class",
                "error_detail",
            ):
                if k in fields:
                    r[k] = fields[k]
            if "storage_map" in fields and fields["storage_map"] is not None:
                r["storage_map"] = dict(fields["storage_map"])

        def _fetch_item(item_id):
            r = db_store["row"]
            return (
                item_id, r["batch_id"], 1001, 555, 2001, "document",
                "fid-1", "uid-1", "Movie.2026.1080p.mkv", 1024 * 1024 * 900,
                "Movie 2026 1080p", {"reviewed_movie_id": 42},
                r["state"], r["stage"], 0, 42, None,
                dict(r["storage_map"]), r["storage_pending_chat"],
                r["retry_after_at"], r["error_class"], r["error_detail"],
            )

        def _commit_spy(*args):
            db_store["committed"].append(args)
            return (777, 0)

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logger": logging.getLogger("test_ambig_recovery"),
            "datetime": datetime,
            "timedelta": timedelta,
            "timezone": timezone,
            "Optional": __import__("typing").Optional,
            "Update": object,
            "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
            "RetryAfter": _RetryAfter,
            "is_admin": lambda uid: uid == 101,
            "_safe_batch_reply": _safe_reply,
            "_FILE_SAVE_LOCKS": {},
            "_FILE_SAVE_LOCKS_GUARD": asyncio.Lock(),
            "BATCH_SESSION": {"active": False, "movie_id": 42, "movie_title": "Movie", "language": "Hindi"},
            "get_db_connection": lambda: _Conn(),
            "close_db_connection": lambda c: None,
            "run_async": _run_async,
            "_batch_item_update": _update_item,
            "_batch_item_fetch": _fetch_item,
            "get_readable_file_size": lambda sz: "900 MB",
            "fallback_extraction": _fallback_extract,
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "_merge_quality_labels": lambda a, b: a or b or "1080p",
            "_merge_csv_values": lambda a, b: a or b or "Hindi",
            "_merge_extra_info": lambda a, b: a or b or "",
            "_precheck_batch_file": lambda *a, **kw: (None, False, None),
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "_commit_batch_file": _commit_spy,
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, db_store

    def _make_message(self, copy_fn):
        doc = types.SimpleNamespace(
            file_name="Movie.2026.1080p.mkv",
            file_size=1024 * 1024 * 900,
            file_id="fid-1",
            file_unique_id="uid-1",
            thumbnail=None,
            thumb=None,
        )

        class _Msg:
            document = doc
            video = None
            caption = ""
            text = None

            async def copy(self, chat_id):
                return await copy_fn(chat_id)

        return _Msg()

    def test_rejects_unverified_or_mismatched_ambiguous_storage_resolution(self):
        ns, store = self._build_recovery_env(
            initial_row={
                "id": 501,
                "batch_id": "batch-ambig-1",
                "state": "unrecoverable",
                "stage": "storage_copying",
                "storage_map": {str(MAIN_DB): 505},
                "storage_pending_chat": BACKUP_DB,
                "retry_after_at": None,
                "error_class": "PartialStorageCopyOutcomeUnknown",
                "error_detail": "ambiguous backup",
            }
        )
        resolve = ns["_batch_resolve_ambiguous_storage"]
        # Rejects blind/invalid verification keywords
        with self.assertRaises(ValueError):
            resolve(501, 101, verification="clear")
        # Rejects 'present' without positive message_id
        with self.assertRaises(ValueError):
            resolve(501, 101, verification="present", confirmed_message_id=None, expected_pending_chat=BACKUP_DB)
        with self.assertRaises(ValueError):
            resolve(501, 101, verification="present", confirmed_message_id=0, expected_pending_chat=BACKUP_DB)
        # Rejects 'absent' with unexpected message_id
        with self.assertRaises(ValueError):
            resolve(501, 101, verification="absent", confirmed_message_id=606, expected_pending_chat=BACKUP_DB)
        # Rejects mismatched pending chat
        with self.assertRaises(ValueError):
            resolve(501, 101, verification="absent", expected_pending_chat=MAIN_DB)
        # Rejects non-owner admin
        with self.assertRaises(ValueError):
            resolve(501, 999, verification="absent", expected_pending_chat=BACKUP_DB)
        # Uncertainty marker remains untouched after all rejected calls
        self.assertEqual(store["row"]["storage_pending_chat"], BACKUP_DB)
        self.assertEqual(store["row"]["state"], "unrecoverable")

    def test_operator_verified_present_completes_with_zero_duplicate_main_or_backup_copies(self):
        ns, store = self._build_recovery_env()

        # Step 1: Main DB succeeds (505), Backup DB hits ambiguous TimedOut
        calls_initial = []

        async def _copy_initial(chat_id):
            calls_initial.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _TimedOut("backup timeout")

        res1 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_initial),
                types.SimpleNamespace(),
                batch_item_id=501,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertIsNone(res1)
        self.assertEqual(calls_initial, [MAIN_DB, BACKUP_DB])
        self.assertEqual(store["row"]["state"], "unrecoverable")
        self.assertEqual(store["row"]["storage_pending_chat"], BACKUP_DB)
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505})

        # Step 2: Inspect via admin helper / command
        reviews = ns["_batch_pending_storage_reviews"]("batch-ambig-1", 101)
        self.assertEqual(len(reviews), 1)
        self.assertEqual(reviews[0]["storage_pending_chat"], BACKUP_DB)

        # Step 3: Operator checks Backup DB channel, confirms message 606 IS present -> verifies via command
        update = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=101),
            effective_message=types.SimpleNamespace(),
        )
        ctx = types.SimpleNamespace(args=["501", str(BACKUP_DB), "present", "606"])
        asyncio.run(ns["batch_storage_verify_command"](update, ctx))
        self.assertIn("Verified item 501", store["replies"][-1])
        self.assertEqual(store["row"]["state"], "pending")
        self.assertIsNone(store["row"]["storage_pending_chat"])
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(store["batch_status"], "processing")

        # Step 4: Resume item -> ZERO Telegram copies (neither Main DB nor Backup DB duplicated!)
        calls_resume = []

        async def _copy_must_not_duplicate(chat_id):
            calls_resume.append(chat_id)
            raise AssertionError(f"Channel {chat_id} MUST NOT be copied again after 'present' verification!")

        res2 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_must_not_duplicate),
                types.SimpleNamespace(),
                batch_item_id=501,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertEqual(res2, "1080p WEB-DL")
        self.assertEqual(calls_resume, [])
        self.assertEqual(store["row"]["state"], "succeeded")
        self.assertEqual(store["row"]["stage"], "completed")
        self.assertIsNone(store["row"]["error_class"])
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(len(store["committed"]), 1)
        self.assertEqual(store["committed"][0][3], MAIN_URL_505)

    def test_operator_verified_absent_clears_marker_and_copies_only_backup_once(self):
        ns, store = self._build_recovery_env()

        # Step 1: Main DB succeeds (505), Backup DB hits ambiguous NetworkError
        calls_initial = []

        async def _copy_initial(chat_id):
            calls_initial.append(chat_id)
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _NetworkError("connection dropped mid-upload")

        res1 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_initial),
                types.SimpleNamespace(),
                batch_item_id=501,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertIsNone(res1)
        self.assertEqual(store["row"]["state"], "unrecoverable")
        self.assertEqual(store["row"]["storage_pending_chat"], BACKUP_DB)

        # Step 2: Operator verifies Backup DB channel and confirms copy is ABSENT -> runs command
        update = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=101),
            effective_message=types.SimpleNamespace(),
        )
        ctx = types.SimpleNamespace(args=["501", str(BACKUP_DB), "absent"])
        asyncio.run(ns["batch_storage_verify_command"](update, ctx))
        self.assertIn("Verified item 501 (absent", store["replies"][-1])
        self.assertEqual(store["row"]["state"], "pending")
        self.assertIsNone(store["row"]["storage_pending_chat"])
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505})

        # Step 3: Resume item -> copies ONLY Backup DB once, NEVER repeats Main DB
        calls_resume = []

        async def _copy_backup_only(chat_id):
            calls_resume.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB MUST NOT be duplicated after 'absent' recovery!")
            return types.SimpleNamespace(message_id=606)

        res2 = asyncio.run(
            ns["_pm_save_file"](
                self._make_message(_copy_backup_only),
                types.SimpleNamespace(),
                batch_item_id=501,
                batch_state={"movie_id": 42, "movie_title": "Movie", "language": "Hindi", "file_count": 0},
            )
        )
        self.assertEqual(res2, "1080p WEB-DL")
        self.assertEqual(calls_resume, [BACKUP_DB])
        self.assertEqual(store["row"]["state"], "succeeded")
        self.assertEqual(store["row"]["stage"], "completed")
        self.assertIsNone(store["row"]["error_class"])
        self.assertEqual(store["row"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(len(store["committed"]), 1)
        self.assertEqual(store["committed"][0][3], MAIN_URL_505)


# =============================================================================
# 6. _batch18_run_with_retry Ambiguous Copy Safety Tests
# =============================================================================
class TestBatch18RunWithRetrySafety(unittest.TestCase):
    def _load_retry_fn(self):
        nodes = _extract_main_defs({"_batch18_run_with_retry"})
        sleeps = []

        async def _fake_sleep(delay):
            sleeps.append(delay)

        fake_asyncio = types.SimpleNamespace(sleep=_fake_sleep, TimeoutError=asyncio.TimeoutError)
        ns = {
            "asyncio": fake_asyncio,
            "Optional": __import__("typing").Optional,
            "RetryAfter": _RetryAfter,
            "logger": logging.getLogger("test_b18_retry_safety"),
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns["_batch18_run_with_retry"], sleeps

    def test_batch18_run_with_retry_never_repeats_ambiguous_copy_errors(self):
        run_with_retry, sleeps = self._load_retry_fn()

        for exc_factory in (
            lambda: _TimedOut("timed out after server received copy"),
            lambda: _NetworkError("connection reset mid-response"),
            lambda: ConnectionError("broken pipe"),
            lambda: asyncio.TimeoutError(),
        ):
            with self.subTest(exc=type(exc_factory()).__name__):
                attempts = []

                async def _copy_once(_f=exc_factory):
                    attempts.append(1)
                    raise _f()

                with self.assertRaises(Exception):
                    asyncio.run(run_with_retry(_copy_once, label="copy:Sample:-1001111111111", max_attempts=4))
                self.assertEqual(len(attempts), 1, "Ambiguous copy MUST NOT be retried!")

        # Proven safe FloodWait (RetryAfter) IS safely retried for copy operations
        flood_attempts = []

        async def _copy_flood_then_ok():
            flood_attempts.append(1)
            if len(flood_attempts) == 1:
                raise _RetryAfter(3)
            return types.SimpleNamespace(message_id=501)

        sent = asyncio.run(
            run_with_retry(
                _copy_flood_then_ok,
                label="copy:Sample:-1001111111111",
                max_attempts=3,
                retry_on_ambiguous=False,
            )
        )
        self.assertEqual(sent.message_id, 501)
        self.assertEqual(len(flood_attempts), 2)
        self.assertTrue(len(sleeps) >= 1)

        # Non-copy idempotent operations (e.g. metadata/DB) still retry transient errors normally
        meta_attempts = []

        async def _meta_flaky():
            meta_attempts.append(1)
            if len(meta_attempts) == 1:
                raise ConnectionError("transient metadata glitch")
            return {"title": "Sample"}

        meta = asyncio.run(run_with_retry(_meta_flaky, label="metadata:Sample", max_attempts=3))
        self.assertEqual(meta["title"], "Sample")
        self.assertEqual(len(meta_attempts), 2)


# =============================================================================
# 7. Batch18 Ambiguous Telegram Copy & Operator Admin Recovery Tests
# =============================================================================
class TestBatch18AmbiguousStorageAndAdminRecovery(unittest.TestCase):
    def _build_env(self, store=None, fail_checkpoint_on_storage_map=False):
        nodes = _extract_main_defs(
            {
                "_Batch18CheckpointError",
                "_is_permanent_storage_channel_error",
                "_batch18_run_with_retry",
                "_batch18_upload_and_save_file",
                "_batch18_db_get_failed_items",
                "_batch18_pending_storage_reviews",
                "_batch18_resolve_storage_review",
                "batch18_storage_verify_command",
            }
        )
        db_store = store if store is not None else {
            "admin_id": 1001,
            "items": {
                101: {
                    "id": 101,
                    "batch_id": "b18-job-1",
                    "item_index": 0,
                    "update_id": 1001,
                    "source_chat_id": 555,
                    "source_message_id": 7001,
                    "media_type": "document",
                    "file_id": "fid-101",
                    "file_unique_id": "uid-101",
                    "file_name": "Sample.2026.1080p.mkv",
                    "file_size": 1024 * 1024 * 800,
                    "caption": "Sample 2026 1080p",
                    "forward_title": "",
                    "detected_title": "Sample",
                    "detected_year": "2026",
                    "state": "pending",
                    "stage": "accepted",
                    "storage_map": {},
                    "error_class": None,
                    "error_detail": None,
                }
            },
            "checkpoints": [],
            "movie_files": [],
            "replies": [],
        }

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _safe_reply(msg, text, **kwargs):
            db_store["replies"].append(text)

        def _update_item(item_id, **fields):
            db_store["checkpoints"].append((item_id, dict(fields)))
            if fail_checkpoint_on_storage_map and "storage_map" in fields and fields["storage_map"]:
                return False
            row = db_store["items"].get(item_id)
            if row is None:
                return False
            for k, v in fields.items():
                if k == "storage_map":
                    row[k] = dict(v or {})
                else:
                    row[k] = v
            return True

        class _FakeConn:
            def cursor(self):
                class _Cur:
                    rowcount = 1

                    def __enter__(self_c):
                        return self_c

                    def __exit__(self_c, *a):
                        return False

                    def execute(self_c, sql, params=None):
                        self_c._sql = sql
                        self_c._params = params
                        if "UPDATE batch18_job_items" in sql and "SET state = 'failed'" in sql:
                            smap_json, item_id, expected_stage = params
                            row = db_store["items"].get(item_id)
                            if row and row["stage"] == expected_stage:
                                row["state"] = "failed"
                                row["stage"] = "storage_copying"
                                row["storage_map"] = json.loads(smap_json)
                                row["error_class"] = None
                                row["error_detail"] = None
                                self_c.rowcount = 1
                            else:
                                self_c.rowcount = 0

                    def fetchone(self_c):
                        if "FOR UPDATE OF i" in self_c._sql:
                            item_id, admin_id = self_c._params
                            if admin_id != db_store["admin_id"]:
                                return None
                            row = db_store["items"].get(item_id)
                            if not row:
                                return None
                            return (
                                row["id"],
                                row["batch_id"],
                                row["state"],
                                row["stage"],
                                dict(row["storage_map"]),
                            )
                        if "FROM batch18_jobs" in self_c._sql:
                            admin_id = self_c._params[0]
                            if admin_id != db_store["admin_id"]:
                                return None
                            for it in db_store["items"].values():
                                if it["state"] == "failed" and not str(it.get("stage") or "").startswith(
                                    ("storage_copy_pending:", "storage_review_required:")
                                ):
                                    return (it["batch_id"],)
                            return None
                        return None

                    def fetchall(self_c):
                        if "storage_review_required:" in self_c._sql and "JOIN batch18_jobs" in self_c._sql:
                            admin_id = self_c._params[0]
                            batch_filter = self_c._params[1] if len(self_c._params) > 1 else None
                            if admin_id != db_store["admin_id"]:
                                return []
                            out = []
                            for it in db_store["items"].values():
                                if batch_filter and it["batch_id"] != batch_filter:
                                    continue
                                if it["state"] in ("failed", "processing", "pending") and str(
                                    it.get("stage") or ""
                                ).startswith(("storage_review_required:", "storage_copy_pending:")):
                                    out.append(
                                        (
                                            it["id"],
                                            it["batch_id"],
                                            it["file_name"],
                                            it["state"],
                                            it["stage"],
                                            dict(it["storage_map"]),
                                            it["error_class"],
                                            it["error_detail"],
                                        )
                                    )
                            return out
                        if "FROM batch18_job_items" in self_c._sql:
                            out = []
                            for it in db_store["items"].values():
                                if it["state"] == "failed" and not str(it.get("stage") or "").startswith(
                                    ("storage_copy_pending:", "storage_review_required:")
                                ):
                                    out.append(
                                        (
                                            it["id"],
                                            it["item_index"],
                                            it["update_id"],
                                            it["source_chat_id"],
                                            it["source_message_id"],
                                            it["media_type"],
                                            it["file_id"],
                                            it["file_unique_id"],
                                            it["file_name"],
                                            it["file_size"],
                                            it["caption"],
                                            it["forward_title"],
                                            it["detected_title"],
                                            it["detected_year"],
                                            dict(it["storage_map"]),
                                            it.get("stage", "accepted"),
                                        )
                                    )
                            return out
                        return []

                return _Cur()

            def rollback(self):
                pass

            def commit(self):
                pass

        def _upsert_movie_file(
            conn, movie_id, label, size_str, main_url, backup_json, f_lang, f_extra, uid, file_id=None
        ):
            db_store["movie_files"].append(
                {
                    "movie_id": movie_id,
                    "label": label,
                    "main_url": main_url,
                    "backup_map": json.loads(backup_json),
                    "file_unique_id": uid,
                    "file_id": file_id,
                }
            )

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logger": logging.getLogger("test_b18_ambig"),
            "Optional": __import__("typing").Optional,
            "Update": object,
            "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
            "RetryAfter": _RetryAfter,
            "is_admin": lambda uid: uid == db_store["admin_id"],
            "LAST_BATCH18_STATE": {"admin_id": db_store["admin_id"], "failed_records": [{"stale": True}]},
            "_safe_batch_reply": _safe_reply,
            "run_async": _run_async,
            "_batch18_db_update_item": _update_item,
            "_batch18_db_file_exists": lambda mid, uid: False,
            "_batch18_ensure_tables_sync": lambda: None,
            "get_readable_file_size": lambda sz: "800 MB",
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "is_downgrade": lambda mid, label, extra, conn: (False, None),
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "get_db_connection": lambda: _FakeConn(),
            "close_db_connection": lambda conn: None,
            "upsert_movie_file": _upsert_movie_file,
            "auto_upgrade_delete": lambda *a, **kw: (0, []),
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, db_store

    def _make_record(self, copy_fn=None, storage_map=None, stage="accepted"):
        msg = None
        if copy_fn is not None:
            class _Msg:
                async def copy(self, chat_id):
                    return await copy_fn(chat_id)
            msg = _Msg()
        return {
            "batch_item_id": 101,
            "file_name": "Sample.2026.1080p.mkv",
            "file_size": 1024 * 1024 * 800,
            "caption": "Sample 2026 1080p",
            "file_unique_id": "uid-101",
            "file_id": "fid-101",
            "media_type": "document",
            "source_chat_id": 555,
            "source_message_id": 7001,
            "message": msg,
            "storage_map": dict(storage_map or {}),
            "stage": stage,
        }

    def test_batch18_remote_copy_succeeds_but_client_timed_out_blocks_fallback_and_recovers_via_present(self):
        ns, store = self._build_env()
        remote_delivered = {}
        calls_1 = []

        async def _copy_remote_ok_client_timeout(chat_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                # Telegram server actually delivered message 501, then client timed out!
                remote_delivered[chat_id] = 501
                raise _TimedOut("ReadTimeout after remote copy succeeded")
            raise AssertionError("Fallback to Backup DB MUST NOT run after ambiguous Main DB copy!")

        res1 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_remote_ok_client_timeout), "sample|2026"
            )
        )
        # Never retried by _batch18_run_with_retry AND never fell back to Backup DB
        self.assertEqual(calls_1, [MAIN_DB])
        self.assertEqual(res1["status"], "review_required")
        self.assertEqual(res1["error_class"], "StorageCopyOutcomeUnknown")
        self.assertEqual(store["items"][101]["state"], "failed")
        self.assertEqual(store["items"][101]["stage"], f"storage_review_required:{MAIN_DB}")
        # Never cleared storage_copy_pending back to storage_copying after the timeout
        stages_written = [f.get("stage") for _, f in store["checkpoints"] if "stage" in f]
        self.assertEqual(stages_written[-2:], [f"storage_copy_pending:{MAIN_DB}", f"storage_review_required:{MAIN_DB}"])
        self.assertEqual(store["movie_files"], [])
        # Excluded from blind /retry18
        self.assertEqual(ns["_batch18_db_get_failed_items"](1001), (None, []))

        # Non-admin command call is silently ignored and changes nothing
        non_admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=9999),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["batch18_storage_verify_command"](non_admin_upd, types.SimpleNamespace(args=["101", str(MAIN_DB), "absent"])))
        self.assertEqual(store["items"][101]["stage"], f"storage_review_required:{MAIN_DB}")

        # Admin lists review-required items
        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["list"])))
        self.assertIn("Item 101", store["replies"][-1])
        self.assertIn(str(MAIN_DB), store["replies"][-1])

        # Wrong channel ID is rejected
        asyncio.run(ns["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["101", str(BACKUP_DB), "present", "501"])))
        self.assertIn("Storage chat mismatch", store["replies"][-1])
        self.assertEqual(store["items"][101]["stage"], f"storage_review_required:{MAIN_DB}")

        # Operator confirms copy IS present on Main DB with msg 501
        asyncio.run(ns["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["101", str(MAIN_DB), "present", "501"])))
        self.assertIn("Verified Batch18 item 101 (present", store["replies"][-1])
        self.assertEqual(store["items"][101]["stage"], "storage_copying")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501})
        self.assertEqual(ns["LAST_BATCH18_STATE"]["failed_records"], [])

        # Resumed run reloads from DB -> skips Main DB (already confirmed!), copies ONLY Backup DB once!
        _, reloaded = ns["_batch18_db_get_failed_items"](1001)
        self.assertEqual(len(reloaded), 1)
        self.assertEqual(reloaded[0]["storage_map"], {str(MAIN_DB): 501})
        calls_2 = []

        class _BotResume:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                calls_2.append(chat_id)
                if chat_id == MAIN_DB:
                    raise AssertionError("Main DB MUST NOT be duplicated after present verification!")
                return types.SimpleNamespace(message_id=602)

        res2 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=_BotResume()), 42, "Sample", "Hindi", reloaded[0], "sample|2026"
            )
        )
        self.assertEqual(res2["status"], "saved")
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["items"][101]["state"], "succeeded")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})
        self.assertEqual(store["movie_files"][0]["main_url"], MAIN_URL_501)

    def test_batch18_backup_ambiguous_errors_preserve_main_and_present_avoids_all_copies(self):
        for exc_factory in (
            lambda: _NetworkError("connection dropped after backup copy"),
            lambda: ConnectionError("connection reset by peer"),
            lambda: asyncio.TimeoutError(),
        ):
            with self.subTest(exc=type(exc_factory()).__name__):
                ns, store = self._build_env()
                calls_1 = []

                async def _copy_main_ok_backup_ambig(chat_id, _f=exc_factory):
                    calls_1.append(chat_id)
                    if chat_id == MAIN_DB:
                        return types.SimpleNamespace(message_id=501)
                    raise _f()

                res1 = asyncio.run(
                    ns["_batch18_upload_and_save_file"](
                        types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_main_ok_backup_ambig), "sample|2026"
                    )
                )
                self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
                self.assertEqual(res1["status"], "review_required")
                self.assertEqual(store["items"][101]["stage"], f"storage_review_required:{BACKUP_DB}")
                # Confirmed Main DB entry preserved in storage_map!
                self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501})
                self.assertEqual(store["movie_files"], [])

                # Operator verifies Backup copy IS present with msg 602
                admin_upd = types.SimpleNamespace(
                    effective_user=types.SimpleNamespace(id=1001),
                    effective_message=types.SimpleNamespace(),
                )
                asyncio.run(ns["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["101", str(BACKUP_DB), "present", "602"])))
                self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})

                # Resumed run makes ZERO Telegram copy calls (no duplicate Main OR Backup!)
                _, reloaded = ns["_batch18_db_get_failed_items"](1001)
                calls_2 = []

                class _BotNoCopy:
                    async def copy_message(self, chat_id, from_chat_id, message_id):
                        calls_2.append(chat_id)
                        raise AssertionError(f"Channel {chat_id} MUST NOT be copied when both channels are confirmed!")

                res2 = asyncio.run(
                    ns["_batch18_upload_and_save_file"](
                        types.SimpleNamespace(bot=_BotNoCopy()), 42, "Sample", "Hindi", reloaded[0], "sample|2026"
                    )
                )
                self.assertEqual(res2["status"], "saved")
                self.assertEqual(calls_2, [])
                self.assertEqual(store["items"][101]["state"], "succeeded")
                self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})
                self.assertEqual(store["movie_files"][0]["main_url"], MAIN_URL_501)

    def test_batch18_backup_ambiguous_absent_copies_only_missing_backup_channel(self):
        ns, store = self._build_env()

        async def _copy_ambig(chat_id):
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=501)
            raise _TimedOut("backup timeout")

        res1 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_ambig), "sample|2026"
            )
        )
        self.assertEqual(res1["status"], "review_required")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501})

        # Operator verifies Backup copy is ABSENT
        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["101", str(BACKUP_DB), "absent"])))
        self.assertEqual(store["items"][101]["stage"], "storage_copying")
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501})

        # Resumed run copies ONLY Backup DB once; NEVER repeats Main DB
        _, reloaded = ns["_batch18_db_get_failed_items"](1001)
        calls_2 = []

        class _BotBackupOnly:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                calls_2.append(chat_id)
                if chat_id == MAIN_DB:
                    raise AssertionError("Main DB MUST NOT repeat after absent verification on Backup!")
                return types.SimpleNamespace(message_id=602)

        res2 = asyncio.run(
            ns["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=_BotBackupOnly()), 42, "Sample", "Hindi", reloaded[0], "sample|2026"
            )
        )
        self.assertEqual(res2["status"], "saved")
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})

    def test_batch18_db_outage_leaves_item_in_processing_recoverable_via_command_without_sql(self):
        # Process 1: Main copy succeeds (501), then DB dies before storage_map checkpoint AND best-effort review write
        ns_p1, shared_db = self._build_env()
        outage = {"down": False}
        orig_update = ns_p1["_batch18_db_update_item"]

        def _flaky_update(item_id, **fields):
            if outage["down"] or fields.get("storage_map"):
                outage["down"] = True
                return False
            return orig_update(item_id, **fields)

        ns_p1["_batch18_db_update_item"] = _flaky_update

        async def _copy_p1(chat_id):
            return types.SimpleNamespace(message_id=501 if chat_id == MAIN_DB else 602)

        with self.assertRaises(ns_p1["_Batch18CheckpointError"]):
            asyncio.run(
                ns_p1["_batch18_upload_and_save_file"](
                    types.SimpleNamespace(bot=None), 42, "Sample", "Hindi", self._make_record(_copy_p1), "sample|2026"
                )
            )
        # Item was left in `processing` + `storage_copy_pending:<MAIN_DB>` after DB outage!
        self.assertEqual(shared_db["items"][101]["state"], "processing")
        self.assertEqual(shared_db["items"][101]["stage"], f"storage_copy_pending:{MAIN_DB}")

        # Process 2 (DB back online): admin lists & resolves directly via /batch18storageverify without manual SQL!
        ns_p2, _ = self._build_env(store=shared_db)
        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns_p2["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["list"])))
        self.assertIn("Item 101", shared_db["replies"][-1])
        self.assertIn("state=processing", shared_db["replies"][-1])

        asyncio.run(ns_p2["batch18_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["101", str(MAIN_DB), "present", "501"])))
        self.assertEqual(shared_db["items"][101]["state"], "failed")
        self.assertEqual(shared_db["items"][101]["stage"], "storage_copying")
        self.assertEqual(shared_db["items"][101]["storage_map"], {str(MAIN_DB): 501})

        # /retry18 now picks up the item and copies ONLY Backup DB once!
        _, reloaded = ns_p2["_batch18_db_get_failed_items"](1001)
        self.assertEqual(len(reloaded), 1)
        calls_p2 = []

        class _BotP2:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                calls_p2.append(chat_id)
                if chat_id == MAIN_DB:
                    raise AssertionError("Main DB MUST NOT repeat after DB outage present recovery!")
                return types.SimpleNamespace(message_id=602)

        res2 = asyncio.run(
            ns_p2["_batch18_upload_and_save_file"](
                types.SimpleNamespace(bot=_BotP2()), 42, "Sample", "Hindi", reloaded[0], "sample|2026"
            )
        )
        self.assertEqual(res2["status"], "saved")
        self.assertEqual(calls_p2, [BACKUP_DB])
        self.assertEqual(shared_db["items"][101]["storage_map"], {str(MAIN_DB): 501, str(BACKUP_DB): 602})


# =============================================================================
# 8. Distributed Channel Ingest Ambiguous Copy & Operator Admin Recovery Tests
# =============================================================================
class TestChannelIngestAmbiguousStorageAndAdminRecovery(unittest.TestCase):
    def _build_env(self, store=None, fail_checkpoint_on_storage_map=False):
        from services.channel_ingest import ChannelIngestRepository

        nodes = _extract_main_defs(
            {
                "_ChannelIngestLeaseLostError",
                "_process_channel_ingest_group",
                "ingest_storage_verify_command",
            }
        )
        db_store = store if store is not None else {
            "admin_id": 1001,
            "item": {
                "id": 301,
                "mode": "normal",
                "inbox_chat_id": -1009999999999,
                "inbox_message_id": 77,
                "media_type": "document",
                "file_id": "fid-301",
                "file_unique_id": "uid-301",
                "file_name": "Sample.2026.1080p.mkv",
                "file_size": 1024 * 1024 * 900,
                "caption": "Sample 2026 1080p",
                "forward_title": "",
                "group_key": "sample|2026",
                "detected_title": "Sample",
                "detected_year": "2026",
                "stage": "queued",
                "state": "claimed",
                "lease_token": "lease-1",
                "attempts": 1,
                "max_attempts": 6,
                "movie_id": None,
                "movie_file_id": None,
                "storage_map": {},
                "error_class": None,
                "error_detail": None,
            },
            "locks_deleted": [],
            "checkpoints": [],
            "retries": [],
            "terminals": [],
            "committed": [],
            "replies": [],
        }

        class _SqlCur:
            rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                self._sql = sql
                self._params = params
                it = db_store["item"]
                if "UPDATE channel_ingest_queue" in sql and "SET state = 'pending'" in sql:
                    smap_json, item_id, cur_stage = params
                    if item_id == it["id"] and it["stage"] == cur_stage:
                        it["state"] = "pending"
                        it["stage"] = "storage_copying"
                        it["storage_map"] = json.loads(smap_json)
                        it["attempts"] = 0
                        it["lease_token"] = None
                        it["error_class"] = None
                        it["error_detail"] = None
                        self.rowcount = 1
                    else:
                        self.rowcount = 0
                elif "DELETE FROM channel_ingest_locks" in sql:
                    db_store["locks_deleted"].append(params)
                    self.rowcount = 1

            def fetchone(self):
                it = db_store["item"]
                if "FROM channel_ingest_queue" in self._sql and "FOR UPDATE" in self._sql:
                    item_id = self._params[0]
                    if item_id == it["id"]:
                        return (
                            it["id"],
                            it["mode"],
                            it["group_key"],
                            it["state"],
                            it["stage"],
                            dict(it["storage_map"]),
                            it.get("lease_token"),
                        )
                return None

            def fetchall(self):
                it = db_store["item"]
                if "FROM channel_ingest_queue" in self._sql and "storage_review_required:%" in self._sql:
                    mode_filter = self._params[0] if len(self._params) == 2 else None
                    if mode_filter and it["mode"] != mode_filter:
                        return []
                    if it["state"] not in ("completed", "duplicate", "downgrade_blocked", "skipped_junk", "cancelled") and str(
                        it.get("stage") or ""
                    ).startswith(("storage_review_required:", "storage_copy_pending:")):
                        return [
                            (
                                it["id"],
                                it["mode"],
                                it["group_key"],
                                it["detected_title"],
                                it["file_name"],
                                it["state"],
                                it["stage"],
                                dict(it["storage_map"]),
                                it["error_class"],
                                it["error_detail"],
                            )
                        ]
                return []

        class _SqlConn:
            def cursor(self):
                return _SqlCur()

            def commit(self):
                pass

            def rollback(self):
                pass

        real_repo = ChannelIngestRepository(lambda: _SqlConn(), lambda c: None)

        class _HybridRepo:
            def list_storage_review_items(self, **kw):
                return real_repo.list_storage_review_items(**kw)

            def resolve_storage_review(self, item_id, **kw):
                return real_repo.resolve_storage_review(item_id, **kw)

            def renew_lease(self, item_ids, lock_key, lease_token, ttl):
                return True

            def checkpoint_item(self, item_id, lease_token, **fields):
                db_store["checkpoints"].append((item_id, lease_token, dict(fields)))
                if fail_checkpoint_on_storage_map and fields.get("storage_map"):
                    return False
                for k, v in fields.items():
                    if k == "storage_map" and v is not None:
                        db_store["item"]["storage_map"] = dict(v)
                    else:
                        db_store["item"][k] = v
                return True

            def mark_item_retry_or_dlq(self, item_id, lease_token, **kwargs):
                db_store["retries"].append((item_id, lease_token, dict(kwargs)))
                new_state = "dead_letter" if kwargs.get("force_dlq") else "retry_wait"
                db_store["item"]["state"] = new_state
                db_store["item"]["stage"] = kwargs.get("stage", db_store["item"]["stage"])
                db_store["item"]["error_class"] = kwargs.get("error_class")
                db_store["item"]["error_detail"] = kwargs.get("error_detail")
                db_store["item"]["lease_token"] = None
                return new_state

            def mark_item_terminal(self, item_id, lease_token, state, **kwargs):
                db_store["terminals"].append((item_id, lease_token, state, dict(kwargs)))
                db_store["item"]["state"] = state
                db_store["item"]["stage"] = kwargs.get("stage", "completed")
                if kwargs.get("storage_map") is not None:
                    db_store["item"]["storage_map"] = dict(kwargs["storage_map"])
                db_store["item"]["error_class"] = kwargs.get("error_class")
                db_store["item"]["error_detail"] = kwargs.get("error_detail")
                db_store["item"]["lease_token"] = None
                return True

            def acquire_post_lock(self, mode, movie_id, worker_id, ttl):
                return "post-lock-tok"

            def release_post_lock(self, mode, movie_id, token):
                pass

            def release_group_lease(self, item_ids, lock_key, lease_token, requeue_unfinished=True):
                pass

        repo = _HybridRepo()

        async def _run_async(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        async def _safe_reply(msg, text, **kwargs):
            db_store["replies"].append(text)

        async def _prepare_superbatch_movie(_packet, _display_name):
            return {"movie_id": 42, "title": "Sample", "year": "2026", "language": "Hindi"}

        async def _fallback_extract(_text):
            return {"language": "Hindi", "extra_info": ""}

        async def _publish_normal(_bot, _info, _labels, _items):
            return (True, [-1008888888888], None, None)

        def _commit_spy(*args):
            db_store["committed"].append(args)
            return (777, 0)

        ns = {
            "asyncio": asyncio,
            "json": json,
            "logging": logging,
            "logger": logging.getLogger("test_ingest_ambig"),
            "types": types,
            "timedelta": timedelta,
            "Update": object,
            "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
            "RetryAfter": _RetryAfter,
            "CHANNEL_INGEST_LEASE_TTL_SECONDS": 120,
            "_shutdown_requested": asyncio.Event(),
            "is_admin": lambda uid: uid == db_store["admin_id"],
            "_safe_batch_reply": _safe_reply,
            "_get_ingest_repo": lambda background=False: repo,
            "run_async": _run_async,
            "run_interactive": _run_async,
            "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
            "get_readable_file_size": lambda sz: "900 MB",
            "_sanitize_db_error": lambda e: str(e),
            "_prepare_superbatch_movie": _prepare_superbatch_movie,
            "_ingest_fetch_movie_record": lambda mid: {"movie_id": int(mid), "title": "Sample", "year": "2026", "language": "Hindi"},
            "_ingest_publish_normal_post": _publish_normal,
            "fallback_extraction": _fallback_extract,
            "strip_caption_junk": lambda s: s,
            "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
            "_merge_quality_labels": lambda a, b: a or b or "1080p",
            "_merge_csv_values": lambda a, b: a or b or "Hindi",
            "_merge_extra_info": lambda a, b: a or b or "",
            "_precheck_batch_file": lambda *a, **kw: (None, False, None),
            "_commit_batch_file": _commit_spy,
        }
        exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
        return ns, repo, db_store

    def _make_app(self, copy_fn):
        class _Bot:
            async def copy_message(self, chat_id, from_chat_id, message_id):
                return await copy_fn(chat_id, from_chat_id, message_id)

        return types.SimpleNamespace(bot=_Bot())

    def _make_claimed(self, item, lock_key="group:normal:sample|2026", lease_token="lease-1"):
        return {
            "mode": "normal",
            "group_key": "sample|2026",
            "lock_key": lock_key,
            "lease_token": lease_token,
            "items": [dict(item)],
        }

    def test_ingest_remote_copy_succeeds_but_client_timed_out_blocks_fallback_and_recovers_via_present(self):
        ns, repo, store = self._build_env()
        calls_1 = []

        async def _copy_remote_ok_timeout(chat_id, from_chat_id, message_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                raise _TimedOut("ReadTimeout after remote copy succeeded")
            raise AssertionError("Backup fallback MUST NOT run after ambiguous Main DB copy!")

        p1, f1 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_remote_ok_timeout),
                repo,
                "worker-1",
                self._make_claimed(store["item"], lease_token="lease-1"),
            )
        )
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(calls_1, [MAIN_DB])
        self.assertEqual(store["item"]["state"], "dead_letter")
        self.assertEqual(store["item"]["stage"], f"storage_review_required:{MAIN_DB}")
        self.assertEqual(store["item"]["error_class"], "StorageCopyOutcomeUnknown")
        self.assertEqual(store["committed"], [])
        # storage_copy_pending was NEVER cleared back to storage_copying
        cp_stages = [f.get("stage") for _, _, f in store["checkpoints"] if "stage" in f]
        self.assertEqual(cp_stages[-1], f"storage_copy_pending:{MAIN_DB}")

        # Non-admin attempt ignored
        non_admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=9999),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["ingest_storage_verify_command"](non_admin_upd, types.SimpleNamespace(args=["301", str(MAIN_DB), "absent"])))
        self.assertEqual(store["item"]["stage"], f"storage_review_required:{MAIN_DB}")

        # Admin lists review items
        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["list"])))
        self.assertIn("Item #301", store["replies"][-1])
        self.assertIn(str(MAIN_DB), store["replies"][-1])

        # Wrong channel rejected
        asyncio.run(ns["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["301", str(BACKUP_DB), "present", "505"])))
        self.assertIn("Storage chat mismatch", store["replies"][-1])
        self.assertEqual(store["item"]["stage"], f"storage_review_required:{MAIN_DB}")

        # Operator confirms copy IS present on Main DB with msg 505
        asyncio.run(ns["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["301", str(MAIN_DB), "present", "505"])))
        self.assertIn("Verified ChannelIngest item #301 (present", store["replies"][-1])
        self.assertEqual(store["item"]["state"], "pending")
        self.assertEqual(store["item"]["stage"], "storage_copying")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505})

        # Worker resumes -> copies ONLY Backup DB once, NEVER repeats Main DB!
        calls_2 = []

        async def _copy_backup_only(chat_id, from_chat_id, message_id):
            calls_2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB MUST NOT be duplicated after present verification!")
            return types.SimpleNamespace(message_id=606)

        p2, f2 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_backup_only),
                repo,
                "worker-2",
                self._make_claimed(store["item"], lease_token="lease-2"),
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["item"]["state"], "completed")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
        self.assertEqual(store["committed"][0][3], MAIN_URL_505)

    def test_ingest_backup_ambiguous_errors_preserve_main_and_present_avoids_all_copies(self):
        for exc_factory in (
            lambda: _NetworkError("connection dropped mid-copy"),
            lambda: ConnectionError("connection reset"),
            lambda: asyncio.TimeoutError(),
        ):
            with self.subTest(exc=type(exc_factory()).__name__):
                ns, repo, store = self._build_env()
                calls_1 = []

                async def _copy_main_ok_backup_ambig(chat_id, from_chat_id, message_id, _f=exc_factory):
                    calls_1.append(chat_id)
                    if chat_id == MAIN_DB:
                        return types.SimpleNamespace(message_id=505)
                    raise _f()

                p1, f1 = asyncio.run(
                    ns["_process_channel_ingest_group"](
                        self._make_app(_copy_main_ok_backup_ambig),
                        repo,
                        "worker-1",
                        self._make_claimed(store["item"], lease_token="lease-1"),
                    )
                )
                self.assertEqual((p1, f1), (0, 1))
                self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
                self.assertEqual(store["item"]["state"], "dead_letter")
                self.assertEqual(store["item"]["stage"], f"storage_review_required:{BACKUP_DB}")
                self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505})
                self.assertEqual(store["committed"], [])

                # Operator verifies Backup copy IS present (606)
                admin_upd = types.SimpleNamespace(
                    effective_user=types.SimpleNamespace(id=1001),
                    effective_message=types.SimpleNamespace(),
                )
                asyncio.run(ns["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["301", str(BACKUP_DB), "present", "606"])))
                self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})

                # Worker resumes -> ZERO Telegram copy calls!
                calls_2 = []

                async def _copy_must_not_run(chat_id, from_chat_id, message_id):
                    calls_2.append(chat_id)
                    raise AssertionError(f"Channel {chat_id} MUST NOT be copied when both are confirmed!")

                p2, f2 = asyncio.run(
                    ns["_process_channel_ingest_group"](
                        self._make_app(_copy_must_not_run),
                        repo,
                        "worker-2",
                        self._make_claimed(store["item"], lease_token="lease-2"),
                    )
                )
                self.assertEqual((p2, f2), (1, 0))
                self.assertEqual(calls_2, [])
                self.assertEqual(store["item"]["state"], "completed")
                self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})
                self.assertEqual(store["committed"][0][3], MAIN_URL_505)

    def test_ingest_backup_ambiguous_absent_copies_only_missing_backup_channel(self):
        ns, repo, store = self._build_env()

        async def _copy_ambig(chat_id, from_chat_id, message_id):
            if chat_id == MAIN_DB:
                return types.SimpleNamespace(message_id=505)
            raise _NetworkError("backup drop")

        p1, f1 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_ambig),
                repo,
                "worker-1",
                self._make_claimed(store["item"], lease_token="lease-1"),
            )
        )
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505})

        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["301", str(BACKUP_DB), "absent"])))
        self.assertEqual(store["item"]["state"], "pending")
        self.assertEqual(store["item"]["stage"], "storage_copying")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505})

        calls_2 = []

        async def _copy_backup_only(chat_id, from_chat_id, message_id):
            calls_2.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB MUST NOT repeat after absent verification!")
            return types.SimpleNamespace(message_id=606)

        p2, f2 = asyncio.run(
            ns["_process_channel_ingest_group"](
                self._make_app(_copy_backup_only),
                repo,
                "worker-2",
                self._make_claimed(store["item"], lease_token="lease-2"),
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_2, [BACKUP_DB])
        self.assertEqual(store["item"]["state"], "completed")
        self.assertEqual(store["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})

    def test_ingest_db_outage_leaves_item_in_claimed_recoverable_via_command_without_sql(self):
        # Worker A: Main copy succeeds (505), then DB outage blocks post-copy checkpoint AND review DLQ write
        ns_a, repo_a, shared_db = self._build_env(fail_checkpoint_on_storage_map=True)
        repo_a.mark_item_retry_or_dlq = lambda *a, **kw: "dead_letter"

        async def _copy_a(chat_id, from_chat_id, message_id):
            return types.SimpleNamespace(message_id=505 if chat_id == MAIN_DB else 606)

        p1, f1 = asyncio.run(
            ns_a["_process_channel_ingest_group"](
                self._make_app(_copy_a),
                repo_a,
                "worker-a",
                self._make_claimed(shared_db["item"], lease_token="lease-1"),
            )
        )
        self.assertEqual((p1, f1), (0, 0))
        # Left stuck in `claimed` + `storage_copy_pending:<MAIN_DB>` after DB outage!
        self.assertEqual(shared_db["item"]["state"], "claimed")
        self.assertEqual(shared_db["item"]["stage"], f"storage_copy_pending:{MAIN_DB}")

        # DB back online: admin lists & resolves directly via /ingeststorageverify without manual SQL!
        ns_b, repo_b, _ = self._build_env(store=shared_db)
        admin_upd = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=1001),
            effective_message=types.SimpleNamespace(),
        )
        asyncio.run(ns_b["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["list"])))
        self.assertIn("Item #301", shared_db["replies"][-1])
        self.assertIn("state=claimed", shared_db["replies"][-1])

        asyncio.run(ns_b["ingest_storage_verify_command"](admin_upd, types.SimpleNamespace(args=["301", str(MAIN_DB), "present", "505"])))
        self.assertEqual(shared_db["item"]["state"], "pending")
        self.assertEqual(shared_db["item"]["stage"], "storage_copying")
        self.assertEqual(shared_db["item"]["storage_map"], {str(MAIN_DB): 505})
        # Stale group lock matching the crashed lease_token was cleanly released
        self.assertEqual(shared_db["locks_deleted"], [("group:normal:sample|2026", "lease-1")])

        # Worker B claims and copies ONLY Backup DB once!
        calls_b = []

        async def _copy_b(chat_id, from_chat_id, message_id):
            calls_b.append(chat_id)
            if chat_id == MAIN_DB:
                raise AssertionError("Main DB MUST NOT repeat after DB outage present recovery!")
            return types.SimpleNamespace(message_id=606)

        p2, f2 = asyncio.run(
            ns_b["_process_channel_ingest_group"](
                self._make_app(_copy_b),
                repo_b,
                "worker-b",
                self._make_claimed(shared_db["item"], lease_token="lease-2"),
            )
        )
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_b, [BACKUP_DB])
        self.assertEqual(shared_db["item"]["state"], "completed")
        self.assertEqual(shared_db["item"]["storage_map"], {str(MAIN_DB): 505, str(BACKUP_DB): 606})

    def test_channel_ingest_repository_psycopg2_percent_escaping(self):
        """
        Verify every parameterized ChannelIngestRepository SQL query passes exact
        psycopg2 %-formatting without raising `tuple index out of range` / TypeError,
        and that unparameterized queries keep single `%` for PostgreSQL LIKE.
        """
        from services.channel_ingest import ChannelIngestRepository

        rendered_queries = []

        class _Psycopg2StrictCur:
            def __init__(self, fetchone_seq=None, fetchall_seq=None):
                self._fetchone_seq = list(fetchone_seq or [])
                self._fetchall_seq = list(fetchall_seq or [])
                self.rowcount = 1

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                if params is not None:
                    # Mirrors psycopg2 _mogrify: fails on any unescaped % in parameterized SQL!
                    rendered = sql % tuple(repr(p) for p in params)
                else:
                    rendered = sql
                rendered_queries.append((rendered, params))

            def fetchone(self):
                return self._fetchone_seq.pop(0) if self._fetchone_seq else None

            def fetchall(self):
                return self._fetchall_seq.pop(0) if self._fetchall_seq else []

        class _StrictConn:
            def __init__(self, cur):
                self._cur = cur

            def cursor(self):
                return self._cur

            def commit(self):
                pass

            def rollback(self):
                pass

        # 1) claim_next_ready_group (both group-select query AND FOR UPDATE SKIP LOCKED query)
        cur_claim = _Psycopg2StrictCur(
            fetchone_seq=[
                None,                  # not paused
                ("normal", "alpha"),   # group selected
                ("group:normal:alpha",),  # lock acquired
            ],
            fetchall_seq=[
                [(101,)],              # item_ids selected
                [                      # UPDATE ... RETURNING rows
                    (
                        101, "normal", -1001, 55, "document", "u1", "f1",
                        "Alpha.mkv", 1024, "", "", "alpha", "Alpha", "2026",
                        "queued", 1, 6, None, None, {}, [],
                    )
                ],
            ],
        )
        repo_claim = ChannelIngestRepository(lambda: _StrictConn(cur_claim), lambda c: None)
        claimed = repo_claim.claim_next_ready_group(worker_id="w1")
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed["group_key"], "alpha")
        # Rendered SQL sent to PostgreSQL must have single % (not %%!)
        group_select_rendered = rendered_queries[1][0]
        self.assertIn("NOT LIKE 'storage_copy_pending:%'", group_select_rendered)
        self.assertIn("NOT LIKE 'storage_review_required:%'", group_select_rendered)
        self.assertNotIn("%%", group_select_rendered)
        item_select_rendered = rendered_queries[3][0]
        self.assertIn("NOT LIKE 'storage_copy_pending:%'", item_select_rendered)
        self.assertIn("NOT LIKE 'storage_review_required:%'", item_select_rendered)
        self.assertNotIn("%%", item_select_rendered)

        # 2) release_group_lease
        rendered_queries.clear()
        cur_rel = _Psycopg2StrictCur()
        ChannelIngestRepository(lambda: _StrictConn(cur_rel), lambda c: None).release_group_lease(
            [101], "group:normal:alpha", "tok-1", requeue_unfinished=True
        )
        self.assertIn("LIKE 'storage_copy_pending:%'", rendered_queries[0][0])
        self.assertNotIn("%%", rendered_queries[0][0])
        self.assertIn("NOT LIKE 'storage_copy_pending:%'", rendered_queries[1][0])
        self.assertNotIn("%%", rendered_queries[1][0])

        # 3) retry_dead_letters (both unfiltered empty-params AND filtered params)
        rendered_queries.clear()
        cur_dlq = _Psycopg2StrictCur(fetchall_seq=[[(101,)], [(101,)]])
        repo_dlq = ChannelIngestRepository(lambda: _StrictConn(cur_dlq), lambda c: None)
        self.assertEqual(repo_dlq.retry_dead_letters(), 1)
        self.assertEqual(repo_dlq.retry_dead_letters(item_id=101, mode="normal"), 1)
        for sql_out, _ in rendered_queries:
            self.assertIn("NOT LIKE 'storage_copy_pending:%'", sql_out)
            self.assertIn("NOT LIKE 'storage_review_required:%'", sql_out)
            self.assertNotIn("%%", sql_out)

        # 4) list_storage_review_items (both unfiltered and mode-filtered)
        rendered_queries.clear()
        cur_list = _Psycopg2StrictCur(fetchall_seq=[[], []])
        repo_list = ChannelIngestRepository(lambda: _StrictConn(cur_list), lambda c: None)
        self.assertEqual(repo_list.list_storage_review_items(), [])
        self.assertEqual(repo_list.list_storage_review_items(mode="adult"), [])
        for sql_out, _ in rendered_queries:
            self.assertIn("LIKE 'storage_review_required:%'", sql_out)
            self.assertIn("LIKE 'storage_copy_pending:%'", sql_out)
            self.assertNotIn("%%", sql_out)

        # 5) reclaim_expired_leases (unparameterized UPDATE keeps single %)
        rendered_queries.clear()
        cur_rec = _Psycopg2StrictCur(fetchall_seq=[[(101,)]])
        self.assertEqual(
            ChannelIngestRepository(lambda: _StrictConn(cur_rec), lambda c: None).reclaim_expired_leases(),
            1,
        )
        self.assertIsNone(rendered_queries[1][1])
        self.assertIn("LIKE 'storage_copy_pending:%'", rendered_queries[1][0])
        self.assertNotIn("%%", rendered_queries[1][0])


if __name__ == "__main__":
    unittest.main()
