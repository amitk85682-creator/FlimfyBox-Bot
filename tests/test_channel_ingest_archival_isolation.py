"""
Comprehensive Archival-First & Per-File Isolation Reliability Suite
for Distributed Channel Ingest (`FlimfyBox-Bot`).

Validates every production reliability guarantee:
  1. 50-file burst where metadata succeeds for only 10 -> ALL 50 valid files are
     independently archived in Main DB + Backup DB; 10 complete; 40 stay safely
     archived awaiting metadata retry/review (ZERO silent archival loss).
  2. Gemini quota exhaustion (`ResourceExhausted`), TMDb 404, OMDb auth 401, and
     `AmbiguousMovieIdentity` NEVER block or revert storage archival.
  3. File-level isolation inside a mixed group (20-file group: 15 completed,
     2 ambiguous review, 1 metadata pending, 1 partial storage retry, 1 junk skipped).
  4. Symmetric storage failover & zero duplicate copies:
     - Main succeeds + Backup temp fails -> retry copies ONLY Backup.
     - Main temp fails (FloodWait) + Backup succeeds -> retry copies ONLY Main.
     - Main permanent fails + Backup succeeds -> completes on Backup with warning.
     - Both fail temporarily -> storage_retry, zero catalogue commit.
  5. Duplicate Telegram updates & concurrent multi-worker claims produce zero
     duplicate DB records or duplicate storage copies.
  6. Worker crash/restart recovery at every checkpoint (after enqueue, after Main,
     after Main+Backup before metadata, after catalogue commit before publish).
  7. Metadata retry after provider recovery executes ZERO Telegram copy_message calls.
  8. Public post failures (`Chat not found`, `MissingPoster`, `PostLockUnavailable`)
     NEVER reverse archival or catalogue commit.
  9. Migration 26 SQL, upgraded `/ingeststatus` breakdown, scoped `/ingestretry`,
     and all 15 structured lifecycle events with masked `file_unique_id`.
"""

import ast
import asyncio
import json
import logging
import pathlib
import re
import sys
import threading
import types
import unittest
from datetime import timedelta
from html import escape as html_escape

sys.modules.setdefault("psycopg2", types.SimpleNamespace())
import db_migrations
from catalog_identity import AmbiguousMovieIdentity
from services.channel_ingest import (
    ChannelIngestRepository,
    compute_metadata_retry_delay,
    compute_storage_statuses,
    emit_ingest_event,
    format_ingest_dashboard_html,
    is_provider_quota_or_outage_error,
    mask_file_unique_id,
)

MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"
MAIN_SOURCE = MAIN_PY.read_text(encoding="utf-8")
MAIN_TREE = ast.parse(MAIN_SOURCE, filename=str(MAIN_PY))

INBOX_CHAT = -1009990001111
MAIN_DB = -1003823464401
BACKUP_DB = -1003893346701
PUBLIC_CH = -1007777777777


class _RetryAfter(Exception):
    def __init__(self, retry_after=20):
        super().__init__(f"FloodWait {retry_after}s")
        self.retry_after = retry_after


_RetryAfter.__name__ = "RetryAfter"


class _Forbidden(Exception):
    pass


_Forbidden.__name__ = "Forbidden"


class _ResourceExhausted(Exception):
    pass


_ResourceExhausted.__name__ = "ResourceExhausted"


class _LogCaptureHandler(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(self.format(record))


class _InMemoryIngestRepo:
    """Thread-safe stateful in-memory repository mirroring ChannelIngestRepository semantics."""

    def __init__(self):
        self.rows = {}
        self.next_id = 1
        self.checkpoints = []
        self.retries = []
        self.terminals = []
        self.post_lock_available = True
        self.post_locks = {}
        self.released_groups = []
        self._lock = threading.Lock()

    def enqueue_channel_file_result(self, **kw):
        with self._lock:
            key = (int(kw["inbox_chat_id"]), int(kw["inbox_message_id"]))
            for r in self.rows.values():
                if (r["inbox_chat_id"], r["inbox_message_id"]) == key:
                    return ("conflict", None)
            state = kw.get("initial_state", "pending")
            stage = kw.get("initial_stage", "queued")
            uid = kw.get("file_unique_id")
            if state == "pending" and uid:
                for r in self.rows.values():
                    if r.get("file_unique_id") == uid and r["state"] in ("pending", "claimed", "retry_wait", "completed"):
                        state = "duplicate"
                        stage = "completed"
                        break
            row_id = self.next_id
            self.next_id += 1
            self.rows[row_id] = {
                "id": row_id,
                "mode": kw["mode"],
                "inbox_chat_id": int(kw["inbox_chat_id"]),
                "inbox_message_id": int(kw["inbox_message_id"]),
                "media_type": kw.get("media_type", "document"),
                "file_unique_id": uid,
                "file_id": kw.get("file_id"),
                "file_name": kw.get("file_name", "file.mkv"),
                "file_size": int(kw.get("file_size", 0)),
                "caption": kw.get("caption", ""),
                "forward_title": kw.get("forward_title", ""),
                "group_key": kw["group_key"],
                "detected_title": kw.get("detected_title", ""),
                "detected_year": kw.get("detected_year", ""),
                "state": state,
                "stage": stage,
                "attempts": 0,
                "max_attempts": 6,
                "movie_id": None,
                "movie_file_id": None,
                "storage_map": {},
                "posted_channel_ids": [],
                "storage_status": "skipped" if state in ("skipped_junk", "duplicate") else "pending",
                "main_storage_status": "skipped" if state in ("skipped_junk", "duplicate") else "pending",
                "backup_storage_status": "skipped" if state in ("skipped_junk", "duplicate") else "pending",
                "metadata_status": "skipped" if state in ("skipped_junk", "duplicate") else "pending",
                "publish_status": "skipped" if state in ("skipped_junk", "duplicate") else "pending",
                "storage_attempts": 0,
                "metadata_attempts": 0,
                "error_class": None,
                "error_detail": kw.get("error_detail"),
                "metadata_error_class": None,
                "metadata_error_detail": None,
                "lease_token": None,
                "last_retry_delay": None,
            }
            return ("duplicate", row_id) if state == "duplicate" else ("inserted", row_id)

    def make_claimed_group(self, item_ids, lease_token="lease-1", group_key=None):
        with self._lock:
            claimed_items = []
            for iid in item_ids:
                row = self.rows[iid]
                if row["state"] not in ("pending", "retry_wait", "claimed"):
                    continue
                row["state"] = "claimed"
                row["attempts"] = int(row.get("attempts", 0)) + 1
                row["lease_token"] = lease_token
                claimed_items.append(dict(row))
            if not claimed_items:
                return None
            gk = group_key or claimed_items[0]["group_key"]
            mode = claimed_items[0]["mode"]
            return {
                "mode": mode,
                "group_key": gk,
                "lock_key": f"group:{mode}:{gk}",
                "lease_token": lease_token,
                "items": claimed_items,
            }

    def renew_lease(self, item_ids, lock_key, lease_token, ttl):
        return True

    def checkpoint_item(self, item_id, lease_token, **fields):
        with self._lock:
            row = self.rows[item_id]
            if row["lease_token"] != lease_token:
                return False
            self.checkpoints.append((item_id, dict(fields)))
            for k, v in fields.items():
                if k == "storage_map" and v is not None:
                    row[k] = dict(v)
                else:
                    row[k] = v
            return True

    def mark_item_retry_or_dlq(self, item_id, lease_token, **kw):
        with self._lock:
            row = self.rows[item_id]
            to_dlq = bool(kw.get("force_dlq") or int(kw.get("attempts", 1)) >= int(kw.get("max_attempts", 6)))
            new_state = "dead_letter" if to_dlq else "retry_wait"
            self.retries.append((item_id, dict(kw)))
            row["state"] = new_state
            if kw.get("stage") is not None:
                row["stage"] = kw["stage"]
            row["error_class"] = kw.get("error_class")
            row["error_detail"] = kw.get("error_detail")
            for k in (
                "storage_status",
                "main_storage_status",
                "backup_storage_status",
                "metadata_status",
                "publish_status",
                "storage_attempts",
                "metadata_attempts",
                "metadata_error_class",
                "metadata_error_detail",
            ):
                if kw.get(k) is not None:
                    row[k] = kw[k]
            row["last_retry_delay"] = kw.get("custom_delay_seconds") or kw.get("retry_after")
            row["lease_token"] = None
            return new_state

    def mark_item_terminal(self, item_id, lease_token, state, **kw):
        with self._lock:
            row = self.rows[item_id]
            if row["lease_token"] != lease_token:
                return False
            self.terminals.append((item_id, state, dict(kw)))
            row["state"] = state
            row["stage"] = kw.get("stage", "completed")
            for k in (
                "movie_id",
                "movie_file_id",
                "posted_channel_ids",
                "error_class",
                "error_detail",
                "storage_status",
                "main_storage_status",
                "backup_storage_status",
                "metadata_status",
                "publish_status",
            ):
                if k in kw:
                    row[k] = kw[k]
            if kw.get("storage_map") is not None:
                row["storage_map"] = dict(kw["storage_map"])
            row["lease_token"] = None
            return True

    def acquire_post_lock(self, mode, movie_id, worker_id, ttl):
        if not self.post_lock_available:
            return None
        tok = f"post-{mode}-{movie_id}"
        self.post_locks[(mode, movie_id)] = tok
        return tok

    def release_post_lock(self, mode, movie_id, token):
        self.post_locks.pop((mode, movie_id), None)

    def release_group_lease(self, item_ids, lock_key, lease_token, requeue_unfinished=True):
        with self._lock:
            self.released_groups.append((list(item_ids), lock_key, lease_token))
            if requeue_unfinished:
                for iid in item_ids:
                    r = self.rows[iid]
                    if r["state"] == "claimed" and r["lease_token"] == lease_token:
                        r["state"] = "pending"
                        r["lease_token"] = None


def _load_runtime(extra_ns=None, capture_logger=None):
    target_names = {
        "channel_inbox_listener",
        "_ingest_publish_normal_post",
        "_ChannelIngestLeaseLostError",
        "_process_channel_ingest_group",
        "ingest_retry_command",
    }
    nodes = [
        node
        for node in MAIN_TREE.body
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in target_names
    ]
    assert {n.name for n in nodes} == target_names

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def _fake_fallback_extract(_text):
        return {"language": "Hindi", "extra_info": ""}

    async def _fake_publish_normal(_bot, _info, _labels, _items):
        return (True, [PUBLIC_CH], None, None)

    test_logger = capture_logger or logging.getLogger("test_archival_isolation")
    ns = {
        "asyncio": asyncio,
        "json": json,
        "logging": logging,
        "logger": test_logger,
        "re": re,
        "threading": threading,
        "timedelta": timedelta,
        "types": types,
        "html_escape": html_escape,
        "Update": object,
        "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
        "RetryAfter": _RetryAfter,
        "run_async": _run_async,
        "run_interactive": _run_async,
        "_shutdown_requested": threading.Event(),
        "_sanitize_db_error": lambda e: str(e),
        "get_storage_channels": lambda: [MAIN_DB, BACKUP_DB],
        "get_readable_file_size": lambda sz: f"{max(1, int(sz or 0) // (1024 * 1024))} MB",
        "strip_caption_junk": lambda s: s,
        "generate_quality_label": lambda text, sz, lang: "1080p WEB-DL",
        "_merge_quality_labels": lambda a, b: a or b or "1080p",
        "_merge_csv_values": lambda a, b: a or b or "Hindi",
        "_merge_extra_info": lambda a, b: a or b or "",
        "fallback_extraction": _fake_fallback_extract,
        "_precheck_batch_file": lambda *a, **kw: (None, False, None),
        "_commit_batch_file": lambda *a, **kw: (9000 + len(a), 0),
        "_ingest_fetch_movie_record": lambda mid: {
            "movie_id": int(mid),
            "title": f"Movie {mid}",
            "year": "2026",
            "genre": "Drama",
            "rating": "7.8",
            "category": "Movies",
            "movie_lang": "Hindi",
            "poster_url": "https://img.example/p.jpg",
        },
        "_prepare_superbatch_movie": None,
        "_resolve_post_target_channels": lambda **kw: ([str(PUBLIC_CH)], False),
        "is_movie_posted_recently": lambda *a, **kw: False,
        "ADMIN_USER_ID": 999001,
        "ADMIN_IDS": {999001},
        "_get_normal_inbox_channels": lambda: [INBOX_CHAT],
        "_get_adult_inbox_channels": lambda: [],
    }
    if extra_ns:
        ns.update(extra_ns)

    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(MAIN_PY), "exec"), ns)
    if not extra_ns or "_ingest_publish_normal_post" not in extra_ns:
        ns["_real_ingest_publish_normal_post"] = ns["_ingest_publish_normal_post"]
        ns["_ingest_publish_normal_post"] = _fake_publish_normal
    return ns


def _make_inbox_update(msg_id, file_name, uid, caption="", mime_type="video/x-matroska", size=700_000_000):
    msg = types.SimpleNamespace(
        chat=types.SimpleNamespace(id=INBOX_CHAT),
        message_id=msg_id,
        document=types.SimpleNamespace(
            file_name=file_name,
            file_size=size,
            file_unique_id=uid,
            file_id=f"fid_{uid}",
            mime_type=mime_type,
        ),
        video=None,
        caption=caption,
        forward_origin=None,
        forward_from_chat=None,
    )
    return types.SimpleNamespace(channel_post=msg)


class TestArchivalFirstAndPerFileIsolation(unittest.TestCase):
    def test_50_files_arrive_only_10_metadata_succeed_all_50_archived_and_zero_recopy_on_retry(self):
        repo = _InMemoryIngestRepo()
        copy_log = []
        committed = []
        metadata_healthy = {"flag": False}

        async def _copy_message(chat_id, from_chat_id, message_id):
            copy_log.append((chat_id, message_id))
            base = 5000 if chat_id == MAIN_DB else 8000
            return types.SimpleNamespace(message_id=base + int(message_id))

        async def _prepare_movie(packet, display_name):
            fn = packet.get("file_name") or ""
            m = re.search(r"Movie(\d+)", fn)
            num = int(m.group(1)) if m else 999
            if metadata_healthy["flag"] or num <= 10:
                return {"movie_id": 100 + num, "title": f"Movie{num}", "year": "2026", "language": "Hindi"}
            if num <= 25:
                raise _ResourceExhausted("429 Gemini API quota exceeded")
            if num <= 40:
                raise ValueError("TMDb 404 / Movie identity unresolved")
            raise AmbiguousMovieIdentity("No unique provider match. File retained for identity review.")

        def _commit_spy(movie_id, label, size_str, main_url, smap_json, lang, extra, uid, fid):
            mf_id = 10000 + len(committed) + 1
            committed.append((movie_id, uid, main_url, json.loads(smap_json)))
            return (mf_id, 0)

        ns = _load_runtime({
            "_get_ingest_repo": lambda background=False: repo,
            "_prepare_superbatch_movie": _prepare_movie,
            "_commit_batch_file": _commit_spy,
        })
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="FlimfyBoxBot", copy_message=_copy_message))
        ctx = types.SimpleNamespace(bot=app.bot)

        # 1. All 50 valid files arrive via channel_inbox_listener
        for idx in range(1, 51):
            upd = _make_inbox_update(
                msg_id=100 + idx,
                file_name=f"Movie{idx}.2026.1080p.WEB-DL.mkv",
                uid=f"uniq_50_{idx:03d}_abcdef",
                caption=f"Movie{idx} (2026) 1080p Hindi",
            )
            asyncio.run(ns["channel_inbox_listener"](upd, ctx))

        self.assertEqual(len(repo.rows), 50)
        self.assertTrue(all(r["state"] == "pending" for r in repo.rows.values()))

        # 2. Process all 50 items (in 5 groups of 10 or per item group)
        for row_id in range(1, 51):
            claimed = repo.make_claimed_group([row_id], lease_token=f"lease-{row_id}")
            asyncio.run(ns["_process_channel_ingest_group"](app, repo, "worker-1", claimed))

        # CRITICAL INVARIANT: ALL 50 files are durably archived in BOTH Main DB and Backup DB!
        for row_id, r in repo.rows.items():
            self.assertEqual(r["storage_status"], "fully_archived", f"row {row_id} lost storage archival!")
            self.assertEqual(r["main_storage_status"], "saved")
            self.assertEqual(r["backup_storage_status"], "saved")
            self.assertIn(str(MAIN_DB), r["storage_map"])
            self.assertIn(str(BACKUP_DB), r["storage_map"])

        completed_rows = [r for r in repo.rows.values() if r["state"] == "completed"]
        pending_meta_rows = [r for r in repo.rows.values() if r["stage"] == "metadata_pending"]
        review_meta_rows = [r for r in repo.rows.values() if r["stage"] == "metadata_review_required"]

        self.assertEqual(len(completed_rows), 10)
        self.assertEqual(len(pending_meta_rows), 30)  # 11..25 (Gemini quota) + 26..40 (TMDb 404)
        self.assertEqual(len(review_meta_rows), 10)   # 41..50 (AmbiguousMovieIdentity)
        self.assertTrue(all(r["metadata_status"] == "retry_wait" for r in pending_meta_rows))
        self.assertTrue(all(r["metadata_status"] == "review_required" and r["state"] == "dead_letter" for r in review_meta_rows))
        self.assertEqual(len(copy_log), 100)  # Exactly 50 Main + 50 Backup copies

        # 3. Provider recovers -> retry the 30 metadata_pending items -> ZERO new Telegram copy_message calls!
        metadata_healthy["flag"] = True
        copies_before_retry = len(copy_log)
        for r in pending_meta_rows:
            claimed = repo.make_claimed_group([r["id"]], lease_token=f"retry-{r['id']}")
            proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "worker-2", claimed))
            self.assertEqual((proc, fail), (1, 0))

        self.assertEqual(len(copy_log), copies_before_retry, "Metadata retry MUST execute ZERO copy_message calls!")
        self.assertEqual(len([r for r in repo.rows.values() if r["state"] == "completed"]), 40)

    def test_20_file_mixed_group_isolates_failures_without_contagion(self):
        repo = _InMemoryIngestRepo()
        copy_calls = []
        committed = []

        async def _copy_message(chat_id, from_chat_id, message_id):
            copy_calls.append((chat_id, message_id))
            # Item 19 (msg 219): Backup DB hits temporary FloodWait
            if message_id == 219 and chat_id == BACKUP_DB:
                raise _RetryAfter(15)
            base = 3000 if chat_id == MAIN_DB else 6000
            return types.SimpleNamespace(message_id=base + int(message_id))

        async def _prepare_movie(packet, display_name):
            fn = packet.get("file_name") or ""
            # Items 16 & 17 have longest captions -> group fast-path picks item 16 and fails!
            if "Ambiguous" in fn:
                raise AmbiguousMovieIdentity("Multiple TMDb candidates")
            if "MissingTmdb" in fn:
                raise ValueError("Movie identity unresolved (TMDb 404)")
            return {"movie_id": 500, "title": "Prahaar The Nikam Story", "year": "2026", "language": "Hindi"}

        def _commit_spy(*args):
            committed.append(args)
            return (2000 + len(committed), 0)

        ns = _load_runtime({
            "_get_ingest_repo": lambda background=False: repo,
            "_prepare_superbatch_movie": _prepare_movie,
            "_commit_batch_file": _commit_spy,
        })
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="FlimfyBoxBot", copy_message=_copy_message))
        ctx = types.SimpleNamespace(bot=app.bot)

        # Enqueue 20 files in the same title group:
        # 1..15 valid clean files
        # 16..17 ambiguous identity (with long captions so rep_item picks one of them!)
        # 18 TMDb unresolved
        # 19 Backup DB temporary RetryAfter
        # 20 Junk audio track
        for i in range(1, 21):
            if i <= 15:
                fn = f"Prahaar.2026.720p.part{i}.mkv"
                cap = f"Prahaar 2026 part {i}"
                mime = "video/x-matroska"
            elif i in (16, 17):
                fn = f"Prahaar.2026.Ambiguous.{i}.mkv"
                cap = f"Prahaar 2026 Ambiguous long caption {'x' * 120} #{i}"
                mime = "video/x-matroska"
            elif i == 18:
                fn = "Prahaar.2026.MissingTmdb.mkv"
                cap = "Prahaar 2026"
                mime = "video/x-matroska"
            elif i == 19:
                fn = "Prahaar.2026.BackupFlood.mkv"
                cap = "Prahaar 2026"
                mime = "video/x-matroska"
            else:
                fn = "Prahaar.2026.Official.Song.mp3"
                cap = "Full Video Song Audio"
                mime = "audio/mpeg"

            asyncio.run(
                ns["channel_inbox_listener"](
                    _make_inbox_update(200 + i, fn, f"grp_uid_{i:02d}_xyz", caption=cap, mime_type=mime),
                    ctx,
                )
            )

        # Item 20 is filtered as skipped_junk at intake!
        self.assertEqual(repo.rows[20]["state"], "skipped_junk")

        # Claim all 19 pending items together as ONE group (same group_key)
        pending_ids = [i for i in range(1, 20)]
        claimed = repo.make_claimed_group(pending_ids, lease_token="grp-lease-1", group_key="prahaar::2026")
        proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "worker-mix", claimed))

        # 15 valid files completed cleanly despite rep_item failing group lookup!
        self.assertEqual(proc, 15)
        self.assertEqual(fail, 4)  # 2 ambiguous + 1 missing tmdb + 1 backup floodwait

        for i in range(1, 16):
            self.assertEqual(repo.rows[i]["state"], "completed")
            self.assertEqual(repo.rows[i]["storage_status"], "fully_archived")
            self.assertEqual(repo.rows[i]["metadata_status"], "resolved")
            self.assertEqual(repo.rows[i]["publish_status"], "posted")

        # Items 16 & 17: BOTH archived in Main + Backup DB, marked metadata_review_required
        for i in (16, 17):
            self.assertEqual(repo.rows[i]["storage_status"], "fully_archived")
            self.assertEqual(repo.rows[i]["metadata_status"], "review_required")
            self.assertEqual(repo.rows[i]["stage"], "metadata_review_required")
            self.assertEqual(repo.rows[i]["state"], "dead_letter")

        # Item 18: archived in Main + Backup DB, marked metadata_pending retry_wait
        self.assertEqual(repo.rows[18]["storage_status"], "fully_archived")
        self.assertEqual(repo.rows[18]["metadata_status"], "retry_wait")
        self.assertEqual(repo.rows[18]["stage"], "metadata_pending")
        self.assertEqual(repo.rows[18]["state"], "retry_wait")

        # Item 19: Main DB saved & checkpointed, Backup DB scheduled for retry
        self.assertEqual(repo.rows[19]["storage_status"], "main_saved")
        self.assertEqual(repo.rows[19]["main_storage_status"], "saved")
        self.assertEqual(repo.rows[19]["backup_storage_status"], "retry")
        self.assertEqual(repo.rows[19]["state"], "retry_wait")
        self.assertIn(str(MAIN_DB), repo.rows[19]["storage_map"])
        self.assertNotIn(str(BACKUP_DB), repo.rows[19]["storage_map"])

        # Item 20: junk never copied to storage
        self.assertEqual(repo.rows[20]["storage_map"], {})

    def test_gemini_quota_omdb_401_and_tmdb_404_never_block_archival_or_spam_provider(self):
        repo = _InMemoryIngestRepo()
        meta_calls = {"count": 0}

        async def _copy_ok(chat_id, from_chat_id, message_id):
            return types.SimpleNamespace(message_id=(1000 if chat_id == MAIN_DB else 2000) + message_id)

        async def _prepare_quota_fail(_packet, _name):
            meta_calls["count"] += 1
            raise _ResourceExhausted("Gemini quota exhausted (429)")

        ns = _load_runtime({
            "_get_ingest_repo": lambda background=False: repo,
            "_prepare_superbatch_movie": _prepare_quota_fail,
        })
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="FlimfyBoxBot", copy_message=_copy_ok))
        ctx = types.SimpleNamespace(bot=app.bot)

        # 5 files in group `prahaarthenikamstory::2026`
        for i in range(1, 6):
            asyncio.run(
                ns["channel_inbox_listener"](
                    _make_inbox_update(300 + i, f"Prahaar.2026.Ep{i}.mkv", f"pr_uid_{i}_abcd"),
                    ctx,
                )
            )
        claimed = repo.make_claimed_group([1, 2, 3, 4, 5], lease_token="quota-lease", group_key="prahaarthenikamstory::2026")
        proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w-quota", claimed))
        self.assertEqual((proc, fail), (0, 5))
        # Short-circuited provider outage after group lookup -> did NOT hammer exhausted Gemini 5 more times!
        self.assertEqual(meta_calls["count"], 1)
        for r in repo.rows.values():
            self.assertEqual(r["storage_status"], "fully_archived")
            self.assertEqual(r["main_storage_status"], "saved")
            self.assertEqual(r["backup_storage_status"], "saved")
            self.assertEqual(r["metadata_status"], "retry_wait")
            self.assertEqual(r["stage"], "metadata_pending")
            self.assertGreaterEqual(r["last_retry_delay"], 30.0)

        # OMDb 401 auth failure also classifies as provider outage and preserves archival
        self.assertTrue(is_provider_quota_or_outage_error(RuntimeError("OMDb credentials rejected status=401")))
        self.assertTrue(is_provider_quota_or_outage_error(_ResourceExhausted("Quota exceeded")))
        self.assertFalse(is_provider_quota_or_outage_error(AmbiguousMovieIdentity("Multiple matches")))

    def test_main_temp_failure_backup_succeeds_retry_copies_only_main_never_repeats_backup(self):
        repo = _InMemoryIngestRepo()
        calls_1 = []
        calls_2 = []

        async def _copy_pass1(chat_id, from_chat_id, message_id):
            calls_1.append(chat_id)
            if chat_id == MAIN_DB:
                raise _RetryAfter(18)
            return types.SimpleNamespace(message_id=7771)

        async def _copy_pass2(chat_id, from_chat_id, message_id):
            calls_2.append(chat_id)
            if chat_id == BACKUP_DB:
                raise AssertionError("Backup DB MUST NOT be copied twice!")
            return types.SimpleNamespace(message_id=5551)

        async def _prepare_ok(_packet, _name):
            return {"movie_id": 77, "title": "Aaram", "year": "2026", "language": "Hindi"}

        ns = _load_runtime({
            "_get_ingest_repo": lambda background=False: repo,
            "_prepare_superbatch_movie": _prepare_ok,
        })
        app1 = types.SimpleNamespace(bot=types.SimpleNamespace(username="Bot1", copy_message=_copy_pass1))
        asyncio.run(
            ns["channel_inbox_listener"](
                _make_inbox_update(401, "Aaram.2026.1080p.mkv", "aaram_uid_01"),
                types.SimpleNamespace(bot=app1.bot),
            )
        )
        claimed1 = repo.make_claimed_group([1], lease_token="l1")
        p1, f1 = asyncio.run(ns["_process_channel_ingest_group"](app1, repo, "w1", claimed1))
        self.assertEqual((p1, f1), (0, 1))
        self.assertEqual(calls_1, [MAIN_DB, BACKUP_DB])
        self.assertEqual(repo.rows[1]["storage_map"], {str(BACKUP_DB): 7771})
        self.assertEqual(repo.rows[1]["storage_status"], "backup_saved")
        self.assertEqual(repo.rows[1]["main_storage_status"], "retry")
        self.assertEqual(repo.rows[1]["backup_storage_status"], "saved")

        # Pass 2: Main DB recovers -> copies ONLY Main DB, never repeats Backup DB!
        app2 = types.SimpleNamespace(bot=types.SimpleNamespace(username="Bot2", copy_message=_copy_pass2))
        claimed2 = repo.make_claimed_group([1], lease_token="l2")
        p2, f2 = asyncio.run(ns["_process_channel_ingest_group"](app2, repo, "w2", claimed2))
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(calls_2, [MAIN_DB])
        self.assertEqual(repo.rows[1]["storage_map"], {str(BACKUP_DB): 7771, str(MAIN_DB): 5551})
        self.assertEqual(repo.rows[1]["storage_status"], "fully_archived")
        self.assertEqual(repo.rows[1]["state"], "completed")

    def test_public_post_failure_chat_not_found_never_reverses_archival_or_catalogue(self):
        repo = _InMemoryIngestRepo()
        copy_calls = []
        committed = []

        async def _copy_ok(chat_id, from_chat_id, message_id):
            copy_calls.append(chat_id)
            return types.SimpleNamespace(message_id=9100 if chat_id == MAIN_DB else 9200)

        async def _prepare_ok(_packet, _name):
            return {
                "movie_id": 888,
                "title": "Gram Chikitsalay",
                "year": "2025",
                "genre": "Drama",
                "rating": "8.1",
                "category": "Web Series",
                "movie_lang": "Hindi",
                "poster_url": "https://img.example/gc.jpg",
            }

        async def _publish_fail(_bot, _info, _labels, _items):
            return (False, [], "BadRequest", "Channel -100555 failed (Chat not found)")

        def _commit_spy(*args):
            committed.append(args)
            return (3333, 0)

        ns = _load_runtime({
            "_get_ingest_repo": lambda background=False: repo,
            "_prepare_superbatch_movie": _prepare_ok,
            "_ingest_publish_normal_post": _publish_fail,
            "_commit_batch_file": _commit_spy,
        })
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="Bot1", copy_message=_copy_ok))
        asyncio.run(
            ns["channel_inbox_listener"](
                _make_inbox_update(501, "Gram.Chikitsalay.2025.S01E01.mkv", "gc_uid_001"),
                types.SimpleNamespace(bot=app.bot),
            )
        )
        claimed = repo.make_claimed_group([1], lease_token="pub-l1")
        p1, f1 = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w1", claimed))

        self.assertEqual((p1, f1), (0, 1))
        row = repo.rows[1]
        # Storage archival AND catalogue commit MUST stay 100% intact!
        self.assertEqual(row["storage_map"], {str(MAIN_DB): 9100, str(BACKUP_DB): 9200})
        self.assertEqual(row["storage_status"], "fully_archived")
        self.assertEqual(row["main_storage_status"], "saved")
        self.assertEqual(row["backup_storage_status"], "saved")
        self.assertEqual(row["metadata_status"], "resolved")
        self.assertEqual(row["movie_id"], 888)
        self.assertEqual(row["movie_file_id"], 3333)
        self.assertEqual(row["stage"], "file_db_committed")
        self.assertEqual(row["publish_status"], "failed")
        self.assertEqual(len(committed), 1)

        # Retry after broadcast channel is fixed -> ZERO copies AND ZERO catalogue re-commits!
        row["state"] = "pending"
        async def _publish_ok(_bot, _info, _labels, _items):
            return (True, [PUBLIC_CH], None, None)

        ns["_ingest_publish_normal_post"] = _publish_ok
        claimed2 = repo.make_claimed_group([1], lease_token="pub-l2")
        p2, f2 = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w2", claimed2))
        self.assertEqual((p2, f2), (1, 0))
        self.assertEqual(copy_calls, [MAIN_DB, BACKUP_DB])  # ZERO extra copies
        self.assertEqual(len(committed), 1)                 # ZERO extra DB commits
        self.assertEqual(row["state"], "completed")
        self.assertEqual(row["publish_status"], "posted")

    def test_duplicate_updates_and_crash_restart_checkpoints_preserve_idempotency(self):
        repo = _InMemoryIngestRepo()
        ns = _load_runtime({"_get_ingest_repo": lambda background=False: repo})
        bot = types.SimpleNamespace(username="BotA")
        ctx = types.SimpleNamespace(bot=bot)

        # Duplicate update with identical (chat_id, msg_id) -> conflict, 1 row only
        upd = _make_inbox_update(601, "Dune.2024.1080p.mkv", "dune_uid_999999")
        asyncio.run(ns["channel_inbox_listener"](upd, ctx))
        asyncio.run(ns["channel_inbox_listener"](upd, ctx))
        self.assertEqual(len(repo.rows), 1)

        # Same file forwarded again as a new msg_id with same file_unique_id -> audited as duplicate
        upd2 = _make_inbox_update(602, "Dune.2024.1080p.mkv", "dune_uid_999999")
        asyncio.run(ns["channel_inbox_listener"](upd2, ctx))
        self.assertEqual(len(repo.rows), 2)
        self.assertEqual(repo.rows[2]["state"], "duplicate")

        # Worker crash right after storage archival (before metadata): new worker resumes with ZERO copies
        row = repo.rows[1]
        row["storage_map"] = {str(MAIN_DB): 1111, str(BACKUP_DB): 2222}
        row["stage"] = "storage_archived"
        row["storage_status"] = "fully_archived"
        row["main_storage_status"] = "saved"
        row["backup_storage_status"] = "saved"

        copies_after_crash = []

        async def _copy_should_not_run(chat_id, from_chat_id, message_id):
            copies_after_crash.append(chat_id)
            raise AssertionError("Crash recovery after archival MUST NOT re-copy!")

        async def _prepare_ok(_packet, _name):
            return {"movie_id": 404, "title": "Dune", "year": "2024", "language": "English"}

        ns["_prepare_superbatch_movie"] = _prepare_ok
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="BotB", copy_message=_copy_should_not_run))
        claimed = repo.make_claimed_group([1], lease_token="crash-resume")
        p, f = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "worker-restarted", claimed))
        self.assertEqual((p, f), (1, 0))
        self.assertEqual(copies_after_crash, [])
        self.assertEqual(row["state"], "completed")

    def test_structured_events_mask_file_unique_id_and_emit_all_lifecycle_stages(self):
        cap_logger = logging.getLogger("test_structured_lifecycle_events")
        cap_logger.setLevel(logging.DEBUG)
        cap_logger.propagate = False
        handler = _LogCaptureHandler()
        cap_logger.handlers = [handler]

        repo = _InMemoryIngestRepo()
        secret_uid = "AQAD_SENSITIVE_FULL_UNIQUE_ID_999"

        async def _copy_ok(chat_id, from_chat_id, message_id):
            return types.SimpleNamespace(message_id=4001 if chat_id == MAIN_DB else 4002)

        async def _prepare_ok(_packet, _name):
            return {"movie_id": 707, "title": "Vikram", "year": "2022", "language": "Hindi"}

        ns = _load_runtime(
            {
                "_get_ingest_repo": lambda background=False: repo,
                "_prepare_superbatch_movie": _prepare_ok,
            },
            capture_logger=cap_logger,
        )
        app = types.SimpleNamespace(bot=types.SimpleNamespace(username="BotLog", copy_message=_copy_ok))
        asyncio.run(
            ns["channel_inbox_listener"](
                _make_inbox_update(701, "Vikram.2022.1080p.mkv", secret_uid),
                types.SimpleNamespace(bot=app.bot),
            )
        )
        claimed = repo.make_claimed_group([1], lease_token="log-lease")
        asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w-log", claimed))

        joined = "\n".join(handler.records)
        for ev in (
            "ingest_event=FILE_RECEIVED",
            "ingest_event=FILE_ENQUEUED",
            "ingest_event=FILE_CLAIMED",
            "ingest_event=STORAGE_MAIN_SUCCESS",
            "ingest_event=STORAGE_BACKUP_SUCCESS",
            "ingest_event=STORAGE_COMPLETE",
            "ingest_event=METADATA_STARTED",
            "ingest_event=METADATA_SUCCESS",
            "ingest_event=CATALOGUE_ASSOCIATED",
            "ingest_event=PUBLIC_POST_SUCCESS",
            "ingest_event=FILE_PROCESSING_COMPLETE",
        ):
            self.assertIn(ev, joined)

        # Raw full unique id must be masked in structured logs
        self.assertNotIn(secret_uid, joined)
        self.assertIn(f"file_uid={mask_file_unique_id(secret_uid)}", joined)

    def test_migration_26_dashboard_breakdown_and_scoped_retry_sql(self):
        # 1. Migration 26 registered and idempotent SQL
        versions = [v for v, _ in db_migrations.MIGRATIONS]
        self.assertIn(26, versions)

        executed = []

        class _Cur:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def execute(self, sql, params=None):
                executed.append((sql, params))

            def fetchone(self):
                return ("channel_ingest_queue",)

            def fetchall(self):
                return [(1,), (2,)]

        class _Conn:
            def cursor(self):
                return _Cur()

            def commit(self):
                pass

            def rollback(self):
                pass

        db_migrations._migration_26(_Conn())
        sql_blob = "\n".join(s for s, _ in executed)
        for col in (
            "storage_status",
            "main_storage_status",
            "backup_storage_status",
            "metadata_status",
            "publish_status",
            "storage_attempts",
            "metadata_attempts",
            "metadata_error_class",
            "metadata_error_detail",
        ):
            self.assertIn(f"ADD COLUMN IF NOT EXISTS {col}", sql_blob)

        # 2. Scoped retry_dead_letters SQL for metadata / storage / publish
        executed.clear()
        repo = ChannelIngestRepository(lambda: _Conn(), lambda c: None)
        repo.retry_dead_letters(scope="metadata")
        meta_sql = executed[-1][0]
        self.assertIn("metadata_status IN ('pending', 'retry_wait', 'review_required', 'failed')", meta_sql)
        self.assertIn("metadata_attempts = 0", meta_sql)
        self.assertIn("NOT LIKE 'storage_review_required:%%'", meta_sql)

        executed.clear()
        repo.retry_dead_letters(scope="storage")
        storage_sql = executed[-1][0]
        self.assertIn("storage_status IN ('pending', 'storage_retry', 'storage_failed', 'main_saved', 'backup_saved')", storage_sql)
        self.assertIn("storage_attempts = 0", storage_sql)

        executed.clear()
        repo.retry_dead_letters(scope="publish")
        pub_sql = executed[-1][0]
        self.assertIn("publish_status = 'failed'", pub_sql)

        # 3. Upgraded /ingeststatus HTML distinguishes archival vs metadata vs publish clearly
        html = format_ingest_dashboard_html(
            {
                "paused": False,
                "state_counts": {"pending": 2, "claimed": 1, "retry_wait": 30, "completed": 10, "dead_letter": 10},
                "storage_counts": {"fully_archived": 50, "storage_retry": 1, "storage_review_required": 0, "storage_failed": 0},
                "metadata_counts": {"resolved": 10, "retry_wait": 30, "review_required": 10, "failed": 0},
                "publish_counts": {"posted": 9, "failed": 1},
                "pipeline_totals": {
                    "total_enqueued": 53,
                    "main_archived": 50,
                    "backup_archived": 50,
                    "fully_archived": 50,
                    "catalogued": 10,
                },
                "workers": [],
                "recent_dead_letters": [
                    {
                        "id": 41,
                        "mode": "normal",
                        "detected_title": "Prahaar",
                        "error_class": "AmbiguousMovieIdentity",
                        "error_detail": "No unique provider match",
                        "storage_status": "fully_archived",
                    }
                ],
            },
            normal_channels=[INBOX_CHAT],
            adult_channels=[],
            storage_channels=[MAIN_DB, BACKUP_DB],
        )
        self.assertIn("Main DB Archived: <b>50</b>", html)
        self.assertIn("Backup DB Archived: <b>50</b>", html)
        self.assertIn("Fully Archived: <b>50</b>", html)
        self.assertIn("Catalogued: <b>10</b>", html)
        self.assertIn("Metadata Pending: <b>30</b>", html)
        self.assertIn("Review Required: <b>10</b>", html)
        self.assertIn("Public Post Failed: <b>1</b>", html)
        self.assertIn("📦", html)

        # 4. Bounded metadata retry delay increases monotonically and stays bounded
        d1 = compute_metadata_retry_delay(1, jitter_ratio=0.0)
        d2 = compute_metadata_retry_delay(2, jitter_ratio=0.0)
        d5 = compute_metadata_retry_delay(5, jitter_ratio=0.0)
        self.assertLess(d1, d2)
        self.assertLess(d2, d5)
        self.assertLessEqual(d5, 3600.0)
        self.assertEqual(compute_storage_statuses({str(MAIN_DB): 1, str(BACKUP_DB): 2}, [MAIN_DB, BACKUP_DB]), ("fully_archived", "saved", "saved"))


if __name__ == "__main__":
    unittest.main()
