import ast
import asyncio
import logging
import pathlib
import time
import types
import unittest


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"

TARGET_DEFINITIONS = {
    "_batch_item_retry_failed",
    "_batch_recovery_job_fetch_by_id",
    "_batch_recovery_jobs_fetch",
    "_resume_batch_item",
    "_recover_interrupted_batches",
    "_run_manual_batch_retry",
    "batch_retry_command",
}


class _FakeStatusMsg:
    def __init__(self, text=""):
        self.text = text
        self.edits = []

    async def edit_text(self, text, **kwargs):
        self.text = text
        self.edits.append((text, kwargs))
        return self


class _FakeMessage:
    def __init__(self, text=""):
        self.text = text
        self.replies = []
        self.reply_msgs = []

    async def reply_text(self, text, **kwargs):
        msg = _FakeStatusMsg(text)
        self.replies.append((text, kwargs))
        self.reply_msgs.append(msg)
        return msg


class _FakeBot:
    def __init__(self, bot_id=777):
        self.id = bot_id
        self.sent_messages = []

    async def send_message(self, chat_id, text, **kwargs):
        self.sent_messages.append((chat_id, text, kwargs))
        return _FakeStatusMsg(text)


class _RecordingCursor:
    def __init__(self, fetchone_results=None, fetchall_results=None):
        self.queries = []
        self._fetchone_results = list(fetchone_results or [])
        self._fetchall_results = list(fetchall_results or [])

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.queries.append((sql, params))

    def fetchone(self):
        if self._fetchone_results:
            return self._fetchone_results.pop(0)
        return None

    def fetchall(self):
        if self._fetchall_results:
            return self._fetchall_results.pop(0)
        return []


class _RecordingConn:
    def __init__(self, cursor):
        self._cursor = cursor
        self.committed = False
        self.rolled_back = False

    def cursor(self):
        return self._cursor

    def commit(self):
        self.committed = True

    def rollback(self):
        self.rolled_back = True


def _make_item_row(
    item_id,
    batch_id="batch-1",
    state="pending",
    stage="accepted",
    attempts=0,
    movie_id=10,
    error_class=None,
    error_detail=None,
):
    return (
        item_id,           # 0: id
        batch_id,          # 1: batch_id
        1000 + item_id,    # 2: update_id
        555,               # 3: source_chat_id
        2000 + item_id,    # 4: source_message_id
        "document",        # 5: media_type
        f"file-{item_id}", # 6: file_id
        f"uniq-{item_id}", # 7: file_unique_id
        f"movie_{item_id}.mkv",  # 8: file_name
        1024 * 1024,       # 9: file_size
        f"Movie {item_id}", # 10: caption
        {},                # 11: evidence
        state,             # 12: state
        stage,             # 13: stage
        attempts,          # 14: attempts
        movie_id,          # 15: movie_id
        None,              # 16: movie_file_id
        {},                # 17: storage_map
        None,              # 18: storage_pending_chat
        None,              # 19: retry_after_at
        error_class,       # 20: error_class
        error_detail,      # 21: error_detail
    )


def _load_retry_runtime(admin_ids=(101,)):
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))
    selected_nodes = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in TARGET_DEFINITIONS
    ]
    missing = TARGET_DEFINITIONS - {node.name for node in selected_nodes}
    assert not missing, f"Missing expected definitions in main.py: {missing}"

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def _safe_batch_reply(message, text, **kwargs):
        return await message.reply_text(text, **kwargs)

    async def _safe_batch_status_edit(status_message, text, **kwargs):
        if status_message is None:
            return False
        await status_message.edit_text(text, **kwargs)
        return True

    ns = {
        "asyncio": asyncio,
        "time": time,
        "logger": logging.getLogger("test_batch_retry"),
        "Update": object,
        "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
        "is_admin": lambda uid: uid in set(admin_ids),
        "run_async": _run_async,
        "_safe_batch_reply": _safe_batch_reply,
        "_safe_batch_status_edit": _safe_batch_status_edit,
        "BATCH_PROCESS_ID": "test-worker",
        "BATCH_RECOVERY_ITEM_TIMEOUT_SECONDS": 30,
        "AUTO_BATCH_MAX_ATTEMPTS": 3,
        "AUTO_BATCH_AMBIGUOUS_MAX_ATTEMPTS": 2,
        "_RECOVERED_BATCH_IDS": set(),
        "_ACTIVE_BATCH_RETRY_TASKS": {},
        "BATCH_SESSION": {"active": False, "batch_id": None, "movie_id": None},
        "SUPER_BATCH_SESSION": {"active": False, "batch_id": None},
        "batch_upload_coordinator": types.SimpleNamespace(_sessions={}),
        "get_db_connection": lambda: None,
        "close_db_connection": lambda conn: None,
        "_evidence_dict": lambda raw: raw if isinstance(raw, dict) else {},
        "_batch_retry_after": lambda attempts: None,
        "_batch_active_heartbeat": lambda: None,
    }

    mod = ast.Module(body=selected_nodes, type_ignores=[])
    exec(compile(mod, str(MAIN_PY), "exec"), ns)
    return ns


class TestBatchRetryExecution(unittest.TestCase):
    def test_retry_failed_sql_overrides_backoff_and_counts_stranded_pending_items(self):
        ns = _load_retry_runtime()
        cursor = _RecordingCursor(fetchone_results=[(41,)])
        conn = _RecordingConn(cursor)
        ns["get_db_connection"] = lambda: conn

        retried = ns["_batch_item_retry_failed"]("57617f50-c321-4bb0-9304-26fd3993b565", 101)
        self.assertEqual(retried, 41)
        self.assertTrue(conn.committed)
        self.assertEqual(len(cursor.queries), 3)

        requeue_sql = cursor.queries[0][0]
        self.assertIn("attempts = 0", requeue_sql)
        self.assertIn("retry_after_at = NULL", requeue_sql)
        self.assertIn("i.state = 'processing'", requeue_sql)
        self.assertNotIn("retry_after_at <= CURRENT_TIMESTAMP", requeue_sql)

        count_sql = cursor.queries[1][0]
        self.assertIn("SELECT COUNT(i.id)", count_sql)
        self.assertIn("i.state = 'pending'", count_sql)

        batch_update_sql = cursor.queries[2][0]
        self.assertIn("SET status = 'processing'", batch_update_sql)
        self.assertIn("lease_owner = NULL", batch_update_sql)

    def test_recovery_jobs_fetch_filters_bot_id_and_prioritizes_processing_desc(self):
        ns = _load_retry_runtime()
        cursor = _RecordingCursor(fetchall_results=[[]])
        conn = _RecordingConn(cursor)
        ns["get_db_connection"] = lambda: conn

        ns["_batch_recovery_jobs_fetch"](limit=20, bot_id=888)
        self.assertEqual(len(cursor.queries), 1)
        sql, params = cursor.queries[0]
        self.assertIn("b.bot_id IS NULL OR b.bot_id = %s", sql)
        self.assertEqual(params[0], 888)
        self.assertIn("CASE WHEN b.status = 'processing' THEN 0 ELSE 1 END", sql)
        self.assertIn("b.updated_at DESC", sql)

    def test_batch_retry_command_actually_resumes_items_and_reports_summary(self):
        async def _run():
            ns = _load_retry_runtime(admin_ids=(101,))
            batch_id = "57617f50-c321-4bb0-9304-26fd3993b565"
            bot = _FakeBot(bot_id=777)
            app = types.SimpleNamespace(bot=bot)

            items = {
                1: _make_item_row(1, batch_id=batch_id, state="pending"),
                2: _make_item_row(2, batch_id=batch_id, state="pending"),
                3: _make_item_row(3, batch_id=batch_id, state="pending"),
            }
            resumed_ids = []
            finished_calls = []

            ns["_batch_job_snapshot"] = lambda bid, aid: (
                bid, "super", "completed_with_errors", None, None, 3, 0, 0, 3, 0, 0, 0
            )
            ns["_batch_recovery_job_fetch_by_id"] = lambda bid: (
                bid, 101, 777, "super", "processing", 1, 10, None, {}
            )
            ns["_batch_item_retry_failed"] = lambda bid, aid: 3
            ns["_batch_job_claim"] = lambda bid: True
            ns["_batch_job_update"] = lambda bid, **fields: None
            ns["_batch_items_fetch"] = lambda bid, unfinished_only=False: [
                row for row in items.values()
                if (not unfinished_only or row[12] in ("pending", "processing"))
            ]
            ns["_batch_item_fetch"] = lambda iid: items[iid]

            async def _fake_resume(b, job, row):
                resumed_ids.append(row[0])
                if row[0] == 1:
                    items[1] = _make_item_row(1, batch_id=batch_id, state="succeeded")
                elif row[0] == 2:
                    items[2] = _make_item_row(2, batch_id=batch_id, state="skipped")
                else:
                    items[3] = _make_item_row(
                        3, batch_id=batch_id, state="failed",
                        error_class="BadRequest",
                        error_detail="Wrong file identifier",
                    )
                return True

            def _fake_finish(bid, aid):
                finished_calls.append((bid, aid))
                return (bid, "super", "completed_with_errors", None, None, 3, 1, 1, 1, 0, 0, 0)

            ns["_resume_batch_item"] = _fake_resume
            ns["_batch_job_finish"] = _fake_finish

            msg = _FakeMessage(f"/batchretry {batch_id}")
            update = types.SimpleNamespace(
                effective_user=types.SimpleNamespace(id=101),
                effective_message=msg,
            )
            context = types.SimpleNamespace(
                args=[batch_id],
                bot=bot,
                application=app,
            )

            await ns["batch_retry_command"](update, context)
            self.assertIn(batch_id, ns["_ACTIVE_BATCH_RETRY_TASKS"])
            task = ns["_ACTIVE_BATCH_RETRY_TASKS"][batch_id]
            await task

            self.assertEqual(resumed_ids, [1, 2, 3])
            self.assertEqual(finished_calls, [(batch_id, 101)])
            self.assertNotIn(batch_id, ns["_ACTIVE_BATCH_RETRY_TASKS"])
            self.assertEqual(len(msg.reply_msgs), 1)
            final_text = msg.reply_msgs[0].text
            self.assertIn("Batch retry finished with 1 failed file(s)", final_text)
            self.assertIn("Retried Now: 3 (Saved: 1 | Skipped: 1 | Failed: 1)", final_text)
            self.assertIn("BadRequest: Wrong file identifier", final_text)

        asyncio.run(_run())

    def test_batch_retry_command_warns_on_bot_mismatch_instead_of_silent_skip(self):
        async def _run():
            ns = _load_retry_runtime(admin_ids=(101,))
            batch_id = "batch-other-bot"
            bot = _FakeBot(bot_id=777)
            retry_called = []

            ns["_batch_job_snapshot"] = lambda bid, aid: (
                bid, "super", "failed", None, None, 5, 0, 0, 5, 0, 0, 0
            )
            ns["_batch_recovery_job_fetch_by_id"] = lambda bid: (
                bid, 101, 999, "super", "failed", 1, 10, None, {}
            )
            ns["_batch_item_retry_failed"] = lambda bid, aid: retry_called.append(bid) or 5

            msg = _FakeMessage(f"/batchretry {batch_id}")
            update = types.SimpleNamespace(
                effective_user=types.SimpleNamespace(id=101),
                effective_message=msg,
            )
            context = types.SimpleNamespace(
                args=[batch_id],
                bot=bot,
                application=types.SimpleNamespace(bot=bot),
            )

            await ns["batch_retry_command"](update, context)
            self.assertEqual(retry_called, [])
            self.assertEqual(ns["_ACTIVE_BATCH_RETRY_TASKS"], {})
            self.assertTrue(
                any("doosre bot" in text and "999" in text for text, _ in msg.replies),
                f"Expected bot mismatch warning, got {msg.replies}",
            )

        asyncio.run(_run())

    def test_batch_retry_command_blocks_conflicting_session_and_duplicate_run(self):
        async def _run():
            ns = _load_retry_runtime(admin_ids=(101,))
            batch_id = "batch-123"
            bot = _FakeBot(bot_id=777)

            ns["_batch_job_snapshot"] = lambda bid, aid: (
                bid, "super", "failed", None, None, 2, 0, 0, 2, 0, 0, 0
            )
            ns["_batch_recovery_job_fetch_by_id"] = lambda bid: (
                bid, 101, 777, "super", "failed", 1, 10, None, {}
            )
            ns["BATCH_SESSION"].update({"active": True, "batch_id": "other-active-batch"})

            msg = _FakeMessage(f"/batchretry {batch_id}")
            update = types.SimpleNamespace(
                effective_user=types.SimpleNamespace(id=101),
                effective_message=msg,
            )
            context = types.SimpleNamespace(
                args=[batch_id],
                bot=bot,
                application=types.SimpleNamespace(bot=bot),
            )

            await ns["batch_retry_command"](update, context)
            self.assertTrue(
                any("aur batch session active hai" in text for text, _ in msg.replies),
                f"Expected active session warning, got {msg.replies}",
            )

            # Duplicate active retry task guard
            ns["BATCH_SESSION"].update({"active": False, "batch_id": None})
            gate = asyncio.Event()
            running_task = asyncio.create_task(gate.wait())
            ns["_ACTIVE_BATCH_RETRY_TASKS"][batch_id] = running_task
            try:
                msg2 = _FakeMessage(f"/batchretry {batch_id}")
                update2 = types.SimpleNamespace(
                    effective_user=types.SimpleNamespace(id=101),
                    effective_message=msg2,
                )
                await ns["batch_retry_command"](update2, context)
                self.assertTrue(
                    any("pehle se chal raha hai" in text for text, _ in msg2.replies),
                    f"Expected duplicate retry warning, got {msg2.replies}",
                )
            finally:
                gate.set()
                await running_task

        asyncio.run(_run())

    def test_resume_batch_item_uses_isolated_batch_state_without_mutating_global(self):
        async def _run():
            ns = _load_retry_runtime(admin_ids=(101,))
            ns["BATCH_SESSION"] = {
                "active": False, "movie_id": 999, "movie_title": "Unrelated",
            }
            captured = {}

            ns["_batch_item_claim"] = lambda item_id: True
            ns["_movie_batch_metadata_fetch"] = lambda mid: ("Maatrubhumi", 2026, "Action", "Hindi")
            ns["_recovered_batch_record"] = lambda bot, row: {
                "message_obj": types.SimpleNamespace(document=None, video=None),
                "thumb_id": "thumb-1",
            }
            ns["_batch_item_update"] = lambda *args, **kwargs: None

            async def _fake_save(message, ctx, item_id, *, batch_state=None):
                captured["batch_state"] = batch_state
                return "1080p"

            ns["_pm_save_file"] = _fake_save

            job = ("batch-iso", 101, 777, "movie", "processing", 1, 2, 42, {})
            row = _make_item_row(7, batch_id="batch-iso", movie_id=42)
            ok = await ns["_resume_batch_item"](_FakeBot(777), job, row)

            self.assertTrue(ok)
            self.assertEqual(captured["batch_state"]["movie_id"], 42)
            self.assertEqual(captured["batch_state"]["movie_title"], "Maatrubhumi")
            self.assertEqual(ns["BATCH_SESSION"]["movie_id"], 999)
            self.assertFalse(ns["BATCH_SESSION"]["active"])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main()
