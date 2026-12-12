import ast
import asyncio
import html
import json
import logging
import pathlib
import sys
import types
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from services.adult_catalog import (
    EXPLICIT_FILTER_TAGS,
    UNRATED_PLATFORMS,
    format_bytes_human,
    format_duration_seconds,
    is_unrated_movie_record,
    normalize_explicit_tags,
    parse_explicit_video_metadata,
)
from services.channel_ingest import (
    compute_ingest_group_identity,
    format_ingest_dashboard_html,
    parse_worker_modes,
    resolve_inbox_mode,
    should_auto_post_inbox,
)
from services.rls_audit import PUBLIC_CATALOG_TABLES

ROOT_DIR = pathlib.Path(__file__).resolve().parents[1]
MAIN_PY = ROOT_DIR / "main.py"
DB_MIGRATIONS_PY = ROOT_DIR / "db_migrations.py"


def _extract_functions(path: pathlib.Path, func_names, extra_globals=None):
    source = path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(path))
    wanted = set(func_names)
    selected_nodes = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted
    ]
    found = {node.name for node in selected_nodes}
    missing = wanted - found
    if missing:
        raise AssertionError(f"Functions not found in {path.name}: {sorted(missing)}")

    module_ast = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(module_ast)

    namespace = {
        "asyncio": asyncio,
        "json": json,
        "Update": object,
        "ContextTypes": SimpleNamespace(DEFAULT_TYPE=object),
        "telegram": SimpleNamespace(error=SimpleNamespace(BadRequest=RuntimeError, Forbidden=PermissionError)),
        "logger": logging.getLogger("test_three_tier_adult_catalog"),
        "html_escape": html.escape,
        "USER_FILE_DELETE_SECONDS": 120,
        "USER_TEXT_DELETE_SECONDS": 300,
    }
    if extra_globals:
        namespace.update(extra_globals)
    exec(compile(module_ast, str(path), "exec"), namespace)
    return namespace


class ThreeTierAdultCatalogTests(unittest.TestCase):
    def test_explicit_metadata_parser_extracts_title_quality_duration_size_and_tags(self):
        parsed = parse_explicit_video_metadata(
            caption="🔥 Desi Bhabhi Late Night Romance 1080p 18:45 #Indian #Uncensored @SomeSpamChannel",
            file_name="desi_bhabhi_romance_1080p_uncensored.mp4",
            file_size_bytes=450 * 1024 * 1024,
        )
        self.assertEqual(parsed["quality"], "1080p")
        self.assertEqual(parsed["duration_seconds"], 18 * 60 + 45)
        self.assertEqual(parsed["file_size"], "450.0 MB")
        self.assertEqual(parsed["category"], "Desi")
        self.assertNotIn("@SomeSpamChannel", parsed["title"])
        tag_tokens = {t.strip() for t in parsed["tags"].split(",") if t.strip()}
        self.assertIn("Desi", tag_tokens)
        self.assertIn("Full HD", tag_tokens)
        self.assertIn("Uncensored", tag_tokens)

    def test_explicit_duration_and_bytes_formatters(self):
        self.assertEqual(format_duration_seconds(0), "")
        self.assertEqual(format_duration_seconds(75), "01:15")
        self.assertEqual(format_duration_seconds(3665), "1:01:05")
        self.assertEqual(format_bytes_human(1024 * 1024 * 1536), "1.50 GB")

    def test_normalize_explicit_tags_deduplicates(self):
        self.assertEqual(
            normalize_explicit_tags("Desi, desi, Japanese,  Solo  , "),
            ["Desi", "Japanese", "Solo"],
        )

    def test_unrated_movie_record_detector(self):
        self.assertTrue(is_unrated_movie_record(content_tier="unrated", category="Web Series"))
        self.assertTrue(is_unrated_movie_record(content_tier="standard", category="Adult"))
        self.assertFalse(is_unrated_movie_record(content_tier="standard", category="Bollywood"))
        platform_labels = [label for _slug, label in UNRATED_PLATFORMS]
        self.assertIn("Ullu", platform_labels)
        self.assertIn("Desi", EXPLICIT_FILTER_TAGS)

    def test_three_tier_inbox_routing_and_silent_explicit_policy(self):
        normal_ids = {-100111}
        adult_ids = {-100222}
        explicit_ids = {-100333}

        self.assertEqual(
            resolve_inbox_mode(-100111, normal_ids, adult_ids, explicit_ids=explicit_ids),
            "normal",
        )
        self.assertEqual(
            resolve_inbox_mode(-100222, normal_ids, adult_ids, explicit_ids=explicit_ids),
            "adult",
        )
        self.assertEqual(
            resolve_inbox_mode(-100333, normal_ids, adult_ids, explicit_ids=explicit_ids),
            "explicit",
        )
        # Explicit mode MUST NEVER auto-post to public broadcast channels
        self.assertFalse(
            should_auto_post_inbox(
                -100333,
                "explicit",
                normal_ids=normal_ids,
                adult_ids=adult_ids,
            )
        )
        self.assertEqual(parse_worker_modes(None), ("normal", "adult", "explicit"))
        self.assertEqual(parse_worker_modes("explicit,normal"), ("explicit", "normal"))

    def test_explicit_group_identity_never_coalesces_distinct_clips(self):
        ident_a = compute_ingest_group_identity(
            "explicit",
            "private_clip_1080p.mp4",
            caption="Private Clip 1080p",
            fallback_id="-100333_101",
        )
        ident_b = compute_ingest_group_identity(
            "explicit",
            "private_clip_1080p.mp4",
            caption="Private Clip 1080p",
            fallback_id="-100333_102",
        )
        self.assertNotEqual(ident_a["group_key"], ident_b["group_key"])
        self.assertTrue(ident_a["group_key"].startswith("explicit:"))

    def test_migration_27_and_rls_audit_registered(self):
        self.assertIn("adult_videos", PUBLIC_CATALOG_TABLES)
        mig_source = DB_MIGRATIONS_PY.read_text(encoding="utf-8")
        self.assertIn("(27, _migration_27)", mig_source)

        from services.rls_audit import build_rls_remediation_statements

        ns = _extract_functions(
            DB_MIGRATIONS_PY,
            ["_migration_27"],
            {"build_rls_remediation_statements": build_rls_remediation_statements},
        )
        executed_sql = []

        class _FakeCursor:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def execute(self, sql, params=None):
                executed_sql.append(str(sql))

            def fetchone(self):
                return ("public.channel_ingest_queue",)

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        ns["_migration_27"](_FakeConn())
        joined = "\n".join(executed_sql)
        self.assertIn("ADD COLUMN IF NOT EXISTS content_tier", joined)
        self.assertIn("CREATE TABLE IF NOT EXISTS adult_videos", joined)
        self.assertIn("ADD COLUMN IF NOT EXISTS adult_video_id", joined)
        self.assertIn("CHECK (mode IN ('normal', 'adult', 'explicit'))", joined)

    def test_ingest_dashboard_includes_explicit_channels(self):
        html_out = format_ingest_dashboard_html(
            {"paused": False, "state_counts": {}},
            normal_channels=[-1001],
            adult_channels=[-1002],
            explicit_channels=[-1003],
            explicit_storage_channels=[-1003],
            storage_channels=[-1009],
        )
        self.assertIn("Explicit Videos Inbox", html_out)
        self.assertIn("-1003", html_out)
        self.assertIn("Zero-Hop", html_out)

    def test_consume_temp_link_sync_resolves_adult_video_and_increments_views(self):
        mock_cur = MagicMock()
        mock_cur.fetchone.side_effect = [
            (None, None, 42),
            (
                42,
                "Late Night Clip",
                612,
                "320.00 MB",
                "1080p",
                "Indian, HD",
                "Explicit",
                "Hindi",
                "https://t.me/c/99887766/55",
                "FILE_ID_42",
                {"-10099887766": 55},
            ),
        ]
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cur

        ns = _extract_functions(
            MAIN_PY,
            ["_consume_temp_link_sync"],
            {
                "get_db_connection": lambda: mock_conn,
                "close_db_connection": lambda _c: None,
                "resolve_file_display_language": lambda a, b: a or b or "",
            },
        )
        result = ns["_consume_temp_link_sync"]("tmp_abcdef123456")

        self.assertEqual(result["status"], "adult_video")
        self.assertEqual(result["adult_video_id"], 42)
        self.assertEqual(result["title"], "Late Night Clip")
        self.assertEqual(result["duration_seconds"], 612)
        self.assertEqual(result["storage_url"], "https://t.me/c/99887766/55")
        update_calls = [
            str(call.args[0])
            for call in mock_cur.execute.call_args_list
            if "UPDATE adult_videos SET views" in str(call.args[0])
        ]
        self.assertEqual(len(update_calls), 1)

    def test_send_explicit_video_to_user_copies_and_tracks_autodelete(self):
        update = MagicMock()
        update.effective_user.id = 777
        update.effective_chat.id = 777
        context = MagicMock()
        sent_msg = MagicMock()
        sent_msg.message_id = 909
        context.bot.copy_message = AsyncMock(return_value=sent_msg)

        tracked = []

        async def _fake_safe_send(fn):
            return await fn()

        ns = _extract_functions(
            MAIN_PY,
            ["send_explicit_video_to_user"],
            {
                "safe_send": _fake_safe_send,
                "track_message_for_deletion": lambda ctx, cid, mid, secs: tracked.append((cid, mid, secs)),
            },
        )

        payload = {
            "adult_video_id": 42,
            "title": "Test Clip <18+>",
            "quality": "1080p",
            "duration_seconds": 305,
            "file_size": "210 MB",
            "tags": "Indian, HD",
            "storage_url": "https://t.me/c/123456789/12",
            "file_id": None,
            "backup_map": {},
        }
        ok = asyncio.run(ns["send_explicit_video_to_user"](update, context, payload))

        self.assertTrue(ok)
        context.bot.copy_message.assert_awaited_once()
        kwargs = context.bot.copy_message.call_args.kwargs
        self.assertEqual(kwargs["from_chat_id"], -100123456789)
        self.assertEqual(kwargs["message_id"], 12)
        self.assertIn("Test Clip &lt;18+&gt;", kwargs["caption"])
        self.assertIn("05:05", kwargs["caption"])
        self.assertEqual(tracked, [(777, 909, 120)])

    def test_commit_explicit_video_db_upserts_adult_videos_without_tmdb(self):
        mock_cur = MagicMock()
        mock_cur.fetchone.return_value = (101,)
        mock_conn = MagicMock()
        mock_conn.cursor.return_value = mock_cur

        ns = _extract_functions(
            MAIN_PY,
            ["_commit_explicit_video_db"],
            {
                "get_background_db_connection": lambda: mock_conn,
                "close_db_connection": lambda _c: None,
            },
        )
        vid_id = ns["_commit_explicit_video_db"](
            {
                "caption": "Desi Solo 1080p #Indian #Solo",
                "file_name": "desi_solo_1080p.mp4",
                "file_size": 150 * 1024 * 1024,
                "detected_year": "dur:425",
                "file_unique_id": "AgADUnique123",
                "file_id": "BAACFile123",
                "inbox_chat_id": -100555,
                "inbox_message_id": 77,
            },
            {"-100888999": 321},
            [-100888999],
        )
        self.assertEqual(vid_id, 101)
        sql_str, params = mock_cur.execute.call_args.args
        self.assertIn("INSERT INTO adult_videos", sql_str)
        self.assertIn("ON CONFLICT (file_unique_id)", sql_str)
        self.assertEqual(params[1], 425)  # duration_seconds from dur:425
        self.assertEqual(params[3], "1080p")
        self.assertEqual(params[7], "https://t.me/c/888999/321")


if __name__ == "__main__":
    unittest.main()
