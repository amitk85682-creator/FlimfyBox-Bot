import asyncio
import ast
import json
import logging
import os
import pathlib
import types
import unittest
from datetime import timedelta

from services.channel_ingest import (
    format_ingest_dashboard_html,
    resolve_inbox_mode,
    should_auto_post_inbox,
)

MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"

AUTO_POST_INBOX = -1006007836184
SILENT_ARCHIVE_INBOX = -1005702858354
MAIN_STORAGE = -1001111111111
BACKUP_STORAGE = -1002222222222


class _InMemoryRepo:
    def __init__(self, rows):
        self.rows = {r["id"]: dict(r) for r in rows}
        self.post_lock_calls = 0

    def renew_lease(self, item_ids, lock_key, lease_token, lease_seconds):
        return True

    def checkpoint_item(self, item_id, lease_token, **fields):
        row = self.rows[item_id]
        row.update(fields)
        return True

    def mark_item_terminal(self, item_id, lease_token, state, **fields):
        row = self.rows[item_id]
        row["state"] = state
        row.update(fields)
        return True

    def mark_item_retry_or_dlq(self, item_id, lease_token, **fields):
        row = self.rows[item_id]
        row["state"] = "dead_letter" if fields.get("force_dlq") else "retry_wait"
        row.update(fields)
        return row["state"]

    def acquire_post_lock(self, mode, movie_id, worker_id, ttl):
        self.post_lock_calls += 1
        return f"tok-{self.post_lock_calls}"

    def release_post_lock(self, mode, movie_id, token):
        return True

    def release_group_lease(self, item_ids, lock_key, lease_token, requeue_unfinished=True):
        return True


def _load_worker_processor(publish_calls):
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))
    wanted = {"_ChannelIngestLeaseLostError", "_process_channel_ingest_group"}
    nodes = [
        node
        for node in tree.body
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in wanted
    ]
    assert len(nodes) == 2

    async def _run_async(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def _fallback_extraction(text):
        return {"title": "Test Movie", "year": "2026", "language": "Hindi", "extra_info": ""}

    async def _prepare_superbatch_movie(rep_packet, display_name):
        return {
            "movie_id": 777,
            "movie_title": "Test Movie",
            "movie_year": 2026,
            "movie_lang": "Hindi",
        }

    async def _publish_normal(bot, movie_info, saved_labels, committed_items):
        publish_calls.append(
            {
                "movie_id": movie_info["movie_id"],
                "item_ids": [x["id"] for x in committed_items],
                "inbox_chats": [x["inbox_chat_id"] for x in committed_items],
            }
        )
        return True, [-1009999999999], None, None

    def _commit_file(*args, **kwargs):
        return 500 + len(publish_calls), False

    ns = {
        "asyncio": asyncio,
        "json": json,
        "logging": logging,
        "os": os,
        "timedelta": timedelta,
        "types": types,
        "logger": logging.getLogger("test_archive_inbox_routing"),
        "_shutdown_requested": asyncio.Event(),
        "RetryAfter": type("RetryAfter", (Exception,), {}),
        "run_async": _run_async,
        "get_storage_channels": lambda: [MAIN_STORAGE, BACKUP_STORAGE],
        "_get_normal_inbox_channels": lambda: {AUTO_POST_INBOX},
        "_get_normal_archive_inbox_channels": lambda: {SILENT_ARCHIVE_INBOX},
        "_get_adult_inbox_channels": lambda: set(),
        "_get_adult_archive_inbox_channels": lambda: set(),
        "fallback_extraction": _fallback_extraction,
        "_prepare_superbatch_movie": _prepare_superbatch_movie,
        "_ingest_publish_normal_post": _publish_normal,
        "_precheck_batch_file": lambda *a, **k: (None, False, None),
        "_commit_batch_file": _commit_file,
        "get_readable_file_size": lambda sz: "1.2 GB",
        "strip_caption_junk": lambda s: s,
        "generate_quality_label": lambda *a, **k: "1080p WEB-DL",
        "_merge_quality_labels": lambda a, b: a or b or "1080p",
        "_merge_csv_values": lambda a, b: a or b or "Hindi",
        "_merge_extra_info": lambda a, b: a or b or "",
        "_sanitize_db_error": lambda e: str(e),
    }
    mod = ast.Module(body=nodes, type_ignores=[])
    exec(compile(mod, str(MAIN_PY), "exec"), ns)
    return ns


def _make_item(item_id, inbox_chat_id, msg_id):
    return {
        "id": item_id,
        "mode": "normal",
        "inbox_chat_id": inbox_chat_id,
        "inbox_message_id": msg_id,
        "media_type": "document",
        "file_unique_id": f"uid_{item_id}",
        "file_id": f"fid_{item_id}",
        "file_name": f"Test.Movie.2026.1080p.WEB-DL.{item_id}.mkv",
        "file_size": 1200000000,
        "caption": "Test Movie (2026) Hindi 1080p",
        "forward_title": "",
        "group_key": "testmovie::2026",
        "detected_title": "Test Movie",
        "detected_year": "2026",
        "state": "claimed",
        "stage": "queued",
        "attempts": 1,
        "max_attempts": 6,
        "storage_map": {},
        "storage_status": "pending",
        "main_storage_status": "pending",
        "backup_storage_status": "pending",
        "metadata_status": "pending",
        "publish_status": "pending",
        "storage_attempts": 0,
        "metadata_attempts": 0,
    }


def _make_app():
    copy_calls = []

    async def _copy_message(chat_id, from_chat_id, message_id):
        copy_calls.append((chat_id, from_chat_id, message_id))
        return types.SimpleNamespace(message_id=1000 + len(copy_calls))

    return types.SimpleNamespace(bot=types.SimpleNamespace(copy_message=_copy_message)), copy_calls


class TestArchiveInboxRouting(unittest.TestCase):
    def test_resolve_inbox_mode_and_auto_post_gating(self):
        normal_ids = {AUTO_POST_INBOX}
        archive_ids = {SILENT_ARCHIVE_INBOX}
        adult_ids = {-1007777777777}
        adult_archive_ids = {-1008888888888}

        # Both active and archive normal inboxes resolve to normal mode
        self.assertEqual(
            resolve_inbox_mode(AUTO_POST_INBOX, normal_ids, adult_ids, normal_archive_ids=archive_ids),
            "normal",
        )
        self.assertEqual(
            resolve_inbox_mode(SILENT_ARCHIVE_INBOX, normal_ids, adult_ids, normal_archive_ids=archive_ids),
            "normal",
        )
        self.assertEqual(
            resolve_inbox_mode(-1008888888888, normal_ids, adult_ids, adult_archive_ids=adult_archive_ids),
            "adult",
        )

        # ONLY NORMAL_INBOX_CHANNEL_ID has auto-post ON; NORMAL_ARCHIVE_INBOX_CHANNEL_ID is OFF
        self.assertTrue(
            should_auto_post_inbox(AUTO_POST_INBOX, "normal", normal_ids=normal_ids, normal_archive_ids=archive_ids)
        )
        self.assertFalse(
            should_auto_post_inbox(SILENT_ARCHIVE_INBOX, "normal", normal_ids=normal_ids, normal_archive_ids=archive_ids)
        )
        # Overlap safety: if same channel is accidentally in both, silent archive wins
        self.assertFalse(
            should_auto_post_inbox(
                SILENT_ARCHIVE_INBOX,
                "normal",
                normal_ids={AUTO_POST_INBOX, SILENT_ARCHIVE_INBOX},
                normal_archive_ids=archive_ids,
            )
        )
        # Unknown channel when NORMAL_INBOX_CHANNEL_ID is configured must NOT auto-post
        self.assertFalse(
            should_auto_post_inbox(-1001234567890, "normal", normal_ids=normal_ids, normal_archive_ids=archive_ids)
        )
        # Adult active vs archive
        self.assertTrue(
            should_auto_post_inbox(-1007777777777, "adult", adult_ids=adult_ids, adult_archive_ids=adult_archive_ids)
        )
        self.assertFalse(
            should_auto_post_inbox(-1008888888888, "adult", adult_ids=adult_ids, adult_archive_ids=adult_archive_ids)
        )

    def test_archive_inbox_saves_storage_and_db_but_skips_public_broadcast(self):
        publish_calls = []
        ns = _load_worker_processor(publish_calls)
        app, copy_calls = _make_app()
        item = _make_item(1, SILENT_ARCHIVE_INBOX, 101)
        repo = _InMemoryRepo([item])
        claimed = {
            "mode": "normal",
            "group_key": "testmovie::2026",
            "lock_key": "normal:testmovie::2026",
            "lease_token": "lease-1",
            "items": [item],
        }

        proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w-archive", claimed))
        self.assertEqual((proc, fail), (1, 0))
        # Archived to both Main + Backup storage channels
        self.assertEqual(len(copy_calls), 2)
        # Saved in DB & completed, but NEVER posted to public broadcast channel
        self.assertEqual(len(publish_calls), 0)
        self.assertEqual(repo.post_lock_calls, 0)
        self.assertEqual(repo.rows[1]["state"], "completed")
        self.assertEqual(repo.rows[1]["stage"], "completed")
        self.assertEqual(repo.rows[1]["movie_id"], 777)
        self.assertEqual(repo.rows[1]["publish_status"], "skipped_archive")
        self.assertEqual(repo.rows[1]["posted_channel_ids"], [])

    def test_active_normal_inbox_archives_and_auto_posts_to_public_channel(self):
        publish_calls = []
        ns = _load_worker_processor(publish_calls)
        app, copy_calls = _make_app()
        item = _make_item(2, AUTO_POST_INBOX, 202)
        repo = _InMemoryRepo([item])
        claimed = {
            "mode": "normal",
            "group_key": "testmovie::2026",
            "lock_key": "normal:testmovie::2026",
            "lease_token": "lease-2",
            "items": [item],
        }

        proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w-active", claimed))
        self.assertEqual((proc, fail), (1, 0))
        self.assertEqual(len(copy_calls), 2)
        self.assertEqual(len(publish_calls), 1)
        self.assertEqual(publish_calls[0]["inbox_chats"], [AUTO_POST_INBOX])
        self.assertEqual(repo.rows[2]["state"], "completed")
        self.assertEqual(repo.rows[2]["publish_status"], "posted")

    def test_mixed_group_posts_only_active_inbox_and_silently_completes_archive_item(self):
        publish_calls = []
        ns = _load_worker_processor(publish_calls)
        app, _ = _make_app()
        it_arch = _make_item(3, SILENT_ARCHIVE_INBOX, 301)
        it_live = _make_item(4, AUTO_POST_INBOX, 302)
        repo = _InMemoryRepo([it_arch, it_live])
        claimed = {
            "mode": "normal",
            "group_key": "testmovie::2026",
            "lock_key": "normal:testmovie::2026",
            "lease_token": "lease-3",
            "items": [it_arch, it_live],
        }

        proc, fail = asyncio.run(ns["_process_channel_ingest_group"](app, repo, "w-mix", claimed))
        self.assertEqual((proc, fail), (2, 0))
        self.assertEqual(len(publish_calls), 1)
        self.assertEqual(publish_calls[0]["item_ids"], [4])
        self.assertEqual(repo.rows[3]["publish_status"], "skipped_archive")
        self.assertEqual(repo.rows[4]["publish_status"], "posted")

    def test_dashboard_displays_auto_post_and_silent_archive_inboxes(self):
        html = format_ingest_dashboard_html(
            {"paused": False, "state_counts": {"completed": 10}, "publish_counts": {"posted": 3, "skipped_archive": 7}},
            normal_channels=[AUTO_POST_INBOX],
            normal_archive_channels=[SILENT_ARCHIVE_INBOX],
            adult_channels=[],
            storage_channels=[MAIN_STORAGE, BACKUP_STORAGE],
        )
        self.assertIn(str(AUTO_POST_INBOX), html)
        self.assertIn(str(SILENT_ARCHIVE_INBOX), html)
        self.assertIn("Auto-Post ON", html)
        self.assertIn("Silent / Post OFF", html)
        self.assertIn("Silent Archived: <b>7</b>", html)


if __name__ == "__main__":
    unittest.main()
