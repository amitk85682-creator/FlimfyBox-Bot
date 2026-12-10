import ast
import asyncio
import logging
import pathlib
import re
import types
import unittest
import uuid
from html import escape as html_escape


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"

TARGET_DEFINITIONS = {
    "_reset_movie_batch_session",
    "_reset_superbatch_session",
    "_has_valid_active_movie_batch",
    "BatchUploadCoordinator",
    "superbatch_start",
    "_cancel_active_batches",
    "cancel_batch_command",
    "batch_done_command",
    "build_cinema_channel_caption",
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
    def __init__(self, text="", chat_type="private", document=None, video=None):
        self.text = text
        self.chat = types.SimpleNamespace(type=chat_type)
        self.document = document
        self.video = video
        self.replies = []

    async def reply_text(self, text, **kwargs):
        msg = _FakeStatusMsg(text)
        self.replies.append((text, kwargs))
        return msg


def _make_update(user_id, text="", update_id=100, chat_type="private", document=None, video=None):
    msg = _FakeMessage(text=text, chat_type=chat_type, document=document, video=video)
    user = types.SimpleNamespace(id=user_id)
    return types.SimpleNamespace(
        effective_user=user,
        effective_message=msg,
        message=msg,
        update_id=update_id,
    )


def _load_batch_runtime(admin_ids=(101, 202)):
    """Load the real batch state machine and handlers from main.py into a clean test namespace."""
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))

    selected_nodes = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        and node.name in TARGET_DEFINITIONS
    ]
    missing = TARGET_DEFINITIONS - {node.name for node in selected_nodes}
    assert not missing, f"Missing expected definitions in main.py: {missing}"

    db_updates = []
    db_finished = []
    cleaned_movies = []

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def _run_interactive(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def _safe_batch_status_edit(status_message, text, **kwargs):
        if status_message is not None:
            await status_message.edit_text(text, **kwargs)
        return True

    def _batch_job_create(batch_id, admin_id, kind, start_update_id, bot_id):
        db_updates.append(("create", batch_id, admin_id, kind))

    def _batch_job_update(batch_id, **fields):
        db_updates.append(("update", batch_id, fields))

    def _batch_job_finish(batch_id, admin_id):
        db_finished.append((batch_id, admin_id))
        return (batch_id, admin_id, None, "movie", "completed", None, 2, 0, 0, 0, 0, 0)

    def _batch_job_snapshot(batch_id, admin_id):
        return (batch_id, admin_id, None, "movie", "processing", None, 2, 0, 0, 0, 0, 0)

    def _cleanup_empty_movie_sync(movie_id):
        cleaned_movies.append(movie_id)

    class _FakeCursor:
        def __init__(self):
            self._last = None

        def execute(self, sql, params=None):
            self._last = sql

        def fetchone(self):
            return ("Action", "Hindi", "Cast", "https://example.com/poster.jpg", "8.1")

        def fetchall(self):
            return [("1080p",), ("720p",)]

        def close(self):
            pass

    class _FakeConn:
        def cursor(self):
            return _FakeCursor()

    ns = {
        "asyncio": asyncio,
        "re": re,
        "uuid": uuid,
        "html_escape": html_escape,
        "UPDATE_CHANNEL_URL": "https://t.me/FlimfyBoxBackUp",
        "logger": logging.getLogger("test_batch_deadlock"),
        "ADMIN_IDS": set(admin_ids),
        "BATCH_PROCESS_ID": "test-proc",
        "DEFAULT_POSTER": "https://example.com/default.jpg",
        "FILMFYBOX_CHANNEL_URL": "https://t.me/FlimfyBoxBackUp",
        "Update": object,
        "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
        "InlineKeyboardButton": lambda text, **kw: {"text": text, **kw},
        "InlineKeyboardMarkup": lambda rows: {"rows": rows},
        "BATCH_SESSION": {
            "active": False, "movie_id": None, "movie_title": None,
            "file_count": 0, "admin_id": None, "batch_id": None,
            "year": "", "category": "", "language": "",
            "extracted_thumb": None, "identity_reviewed_movie_id": None,
        },
        "SUPER_BATCH_SESSION": {
            "active": False, "admin_id": None, "files": [],
            "batch_id": None, "status": "idle", "closing_update_id": None,
        },
        "_RECOVERED_BATCH_IDS": set(),
        "auto_batch_lock": asyncio.Lock(),
        "run_async": _run_async,
        "run_interactive": _run_interactive,
        "_safe_batch_status_edit": _safe_batch_status_edit,
        "_batch_job_create": _batch_job_create,
        "_batch_job_update": _batch_job_update,
        "_batch_job_finish": _batch_job_finish,
        "_batch_job_snapshot": _batch_job_snapshot,
        "_cleanup_empty_movie_sync": _cleanup_empty_movie_sync,
        "get_db_connection": lambda: _FakeConn(),
        "close_db_connection": lambda conn: None,
        "_db_updates": db_updates,
        "_db_finished": db_finished,
        "_cleaned_movies": cleaned_movies,
    }

    mod = ast.Module(body=selected_nodes, type_ignores=[])
    exec(compile(mod, str(MAIN_PY), "exec"), ns)
    ns["batch_upload_coordinator"] = ns["BatchUploadCoordinator"]()
    return ns


class TestBatchSessionDeadlockFix(unittest.TestCase):
    def test_begin_does_not_inherit_stale_start_failed_flag(self):
        """Regression for exact deadlock: failed start -> new batch -> /done -> /superbatch."""
        async def _run():
            ns = _load_batch_runtime(admin_ids=(101,))
            coord = ns["batch_upload_coordinator"]
            ctx = types.SimpleNamespace(bot=types.SimpleNamespace(id=999), bot_data={})

            # Simulate a prior failed batch that left start_failed=True in _sessions
            failed = coord.begin(101, None, 10, kind="movie", batch_id="old-batch", starting=True)
            failed["start_failed"] = True
            coord.mark_ready(101, failed)

            # New /batch starts for the same admin
            coord.admit_update(_make_update(101, "/batch Pushpa 2, 2024", update_id=20))
            ns["BATCH_SESSION"].update({
                "active": True, "movie_id": 55, "movie_title": "Pushpa 2",
                "file_count": 2, "admin_id": 101, "batch_id": "new-batch",
            })
            session = coord.begin(101, 55, 20, kind="movie", batch_id="new-batch")
            self.assertFalse(session.get("start_failed"))

            # /done must succeed (NOT say "Koi batch active nahi hai!")
            done_update = _make_update(101, "/done", update_id=30)
            coord.admit_update(done_update)
            await ns["batch_done_command"](done_update, ctx)
            self.assertFalse(ns["BATCH_SESSION"]["active"])
            self.assertTrue(
                any("Batch complete" in text for text, _ in done_update.message.replies),
                f"Expected /done completion reply, got {done_update.message.replies}",
            )

            # /superbatch must now start cleanly
            sb_update = _make_update(101, "/superbatch", update_id=40)
            coord.admit_update(sb_update)
            await ns["superbatch_start"](sb_update, ctx)
            self.assertTrue(ns["SUPER_BATCH_SESSION"]["active"])
            self.assertTrue(
                any("SUPER BATCH MODE ON" in text for text, _ in sb_update.message.replies),
                f"Expected SuperBatch started reply, got {sb_update.message.replies}",
            )

        asyncio.run(_run())

    def test_done_reconciles_orphan_active_batch_session(self):
        """If BATCH_SESSION is active for admin but coordinator drifted/empty, /done still works."""
        async def _run():
            ns = _load_batch_runtime(admin_ids=(101,))
            coord = ns["batch_upload_coordinator"]
            ctx = types.SimpleNamespace(bot=types.SimpleNamespace(id=999), bot_data={})

            # Active BATCH_SESSION with missing coordinator session (classic desync)
            ns["BATCH_SESSION"].update({
                "active": True, "movie_id": 77, "movie_title": "Kalki",
                "file_count": 1, "admin_id": 101, "batch_id": "orphan-77",
            })
            self.assertIsNone(coord._sessions.get(101))

            done_update = _make_update(101, "/done", update_id=50)
            coord.admit_update(done_update)
            await ns["batch_done_command"](done_update, ctx)

            self.assertFalse(ns["BATCH_SESSION"]["active"])
            self.assertIsNone(coord._sessions.get(101))
            self.assertEqual(ns["_db_finished"], [("orphan-77", 101)])

        asyncio.run(_run())

    def test_multi_admin_collision_shows_owner_and_cancelbatch_unlocks_superbatch(self):
        """Admin B hitting Admin A's active batch gets actionable guidance and can /cancelbatch."""
        async def _run():
            ns = _load_batch_runtime(admin_ids=(101, 202))
            coord = ns["batch_upload_coordinator"]
            ctx = types.SimpleNamespace(bot=types.SimpleNamespace(id=999), bot_data={})

            # Admin 101 owns an active movie batch
            ns["BATCH_SESSION"].update({
                "active": True, "movie_id": 88, "movie_title": "Stree 2",
                "file_count": 0, "admin_id": 101, "batch_id": "batch-88",
            })
            coord.begin(101, 88, 10, kind="movie", batch_id="batch-88")

            # Admin 202 tries /done -> clear message naming movie/admin + /cancelbatch (NOT "Koi batch active nahi hai!")
            done_b = _make_update(202, "/done", update_id=20)
            await ns["batch_done_command"](done_b, ctx)
            self.assertTrue(
                any("Stree 2" in text and "/cancelbatch" in text for text, _ in done_b.message.replies),
                f"Expected multi-admin guidance, got {done_b.message.replies}",
            )

            # Admin 202 tries /superbatch -> clear message with /cancelbatch
            sb_blocked = _make_update(202, "/superbatch", update_id=21)
            coord.admit_update(sb_blocked)
            await ns["superbatch_start"](sb_blocked, ctx)
            self.assertTrue(
                any("Stree 2" in text and "/cancelbatch" in text for text, _ in sb_blocked.message.replies),
                f"Expected /cancelbatch hint on /superbatch, got {sb_blocked.message.replies}",
            )

            # Admin 202 runs /cancelbatch -> clears BATCH_SESSION, owner's coordinator, and marks DB checkpoint completed
            cancel_b = _make_update(202, "/cancelbatch", update_id=22)
            await ns["cancel_batch_command"](cancel_b, ctx)
            self.assertFalse(ns["BATCH_SESSION"]["active"])
            self.assertIsNone(coord._sessions.get(101))
            self.assertIn(88, ns["_cleaned_movies"])
            self.assertTrue(
                any(
                    action == "update" and bid == "batch-88" and fields.get("status") == "completed"
                    for action, bid, fields in ns["_db_updates"]
                ),
                f"Expected DB checkpoint marked completed, got {ns['_db_updates']}",
            )

            # Admin 202 can now immediately start /superbatch
            sb_ok = _make_update(202, "/superbatch", update_id=23)
            coord.admit_update(sb_ok)
            await ns["superbatch_start"](sb_ok, ctx)
            self.assertTrue(ns["SUPER_BATCH_SESSION"]["active"])
            self.assertEqual(ns["SUPER_BATCH_SESSION"]["admin_id"], 202)

        asyncio.run(_run())

    def test_corrupt_zombie_batch_session_auto_heals_before_superbatch(self):
        """A corrupt active BATCH_SESSION with no movie_id or batch_id self-heals instead of deadlocking."""
        async def _run():
            ns = _load_batch_runtime(admin_ids=(101,))
            coord = ns["batch_upload_coordinator"]
            ctx = types.SimpleNamespace(bot=types.SimpleNamespace(id=999), bot_data={})

            ns["BATCH_SESSION"].update({
                "active": True, "movie_id": None, "movie_title": None,
                "batch_id": None, "admin_id": None,
            })

            sb_update = _make_update(101, "/superbatch", update_id=60)
            coord.admit_update(sb_update)
            await ns["superbatch_start"](sb_update, ctx)
            self.assertFalse(ns["BATCH_SESSION"]["active"])
            self.assertTrue(ns["SUPER_BATCH_SESSION"]["active"])

        asyncio.run(_run())

    def test_failed_superbatch_start_does_not_deadlock_next_superbatch(self):
        """If /superbatch fails to create DB checkpoint, the next /superbatch must NOT be treated as duplicate."""
        async def _run():
            ns = _load_batch_runtime(admin_ids=(101,))
            coord = ns["batch_upload_coordinator"]
            ctx = types.SimpleNamespace(bot=types.SimpleNamespace(id=999), bot_data={})

            original_create = ns["_batch_job_create"]

            def _boom(*args, **kwargs):
                raise RuntimeError("DB down")

            ns["_batch_job_create"] = _boom
            first_sb = _make_update(101, "/superbatch", update_id=70)
            coord.admit_update(first_sb)
            await ns["superbatch_start"](first_sb, ctx)
            self.assertFalse(ns["SUPER_BATCH_SESSION"]["active"])
            self.assertIsNone(coord._sessions.get(101))

            # DB recovers -> next /superbatch succeeds cleanly
            ns["_batch_job_create"] = original_create
            second_sb = _make_update(101, "/superbatch", update_id=71)
            coord.admit_update(second_sb)
            await ns["superbatch_start"](second_sb, ctx)
            self.assertTrue(ns["SUPER_BATCH_SESSION"]["active"])
            self.assertTrue(
                any("SUPER BATCH MODE ON" in text for text, _ in second_sb.message.replies),
                f"Expected retry /superbatch to succeed, got {second_sb.message.replies}",
            )

        asyncio.run(_run())

    def test_cancelbatch_command_registered_in_main(self):
        source = MAIN_PY.read_text(encoding="utf-8")
        self.assertIn('CommandHandler("cancelbatch", cancel_batch_command)', source)
        self.assertIn('CommandHandler("batchcancel", cancel_batch_command)', source)


if __name__ == "__main__":
    unittest.main()
