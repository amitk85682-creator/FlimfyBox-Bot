import ast
import asyncio
import html
import logging
import pathlib
import re
import unittest
from types import SimpleNamespace
from typing import Optional

from services.bot_reliability import (
    format_file_extra_display,
    resolve_file_display_language,
)


MAIN_PY = pathlib.Path(__file__).resolve().parents[1] / "main.py"


def _extract_main_functions(func_names, extra_globals=None):
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))
    wanted = set(func_names)
    selected_nodes = [
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in wanted
    ]
    found = {node.name for node in selected_nodes}
    missing = wanted - found
    if missing:
        raise AssertionError(f"Functions not found in main.py: {sorted(missing)}")

    module_ast = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(module_ast)

    namespace = {
        "asyncio": asyncio,
        "re": re,
        "Optional": Optional,
        "Update": object,
        "ContextTypes": SimpleNamespace(DEFAULT_TYPE=object),
        "InlineKeyboardButton": lambda text, **kwargs: {"text": text, **kwargs},
        "InlineKeyboardMarkup": lambda rows: {"inline_keyboard": rows},
        "telegram": SimpleNamespace(error=SimpleNamespace(BadRequest=RuntimeError, Forbidden=PermissionError)),
        "logger": logging.getLogger("test_file_delivery_language"),
        "html_escape": html.escape,
        "resolve_file_display_language": resolve_file_display_language,
        "format_file_extra_display": format_file_extra_display,
        "UPDATE_CHANNEL_URL": "https://t.me/update_backup",
        "FILMFYBOX_CHANNEL_URL": "https://t.me/filmfybox",
        "USER_FILE_DELETE_SECONDS": 120,
        "USER_TEXT_DELETE_SECONDS": 300,
    }
    if extra_globals:
        namespace.update(extra_globals)
    exec(compile(module_ast, str(MAIN_PY), "exec"), namespace)
    return namespace


class _FakeCursor:
    def __init__(self, responses):
        self._responses = list(responses)
        self.queries = []

    def execute(self, sql, params=None):
        self.queries.append((sql, params))

    def fetchone(self):
        return self._responses.pop(0) if self._responses else None

    def fetchall(self):
        return self._responses.pop(0) if self._responses else []

    def close(self):
        pass


class _FakeConn:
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


class ResolveFileDisplayLanguageTests(unittest.TestCase):
    def test_prefers_file_languages_over_movie_original_language(self):
        self.assertEqual(
            resolve_file_display_language("Hindi, Telugu, Dual Audio", "Telugu"),
            "Hindi, Telugu, Dual Audio",
        )
        self.assertEqual(
            resolve_file_display_language("Hindi, Dual Audio", "Telugu"),
            "Hindi, Dual Audio",
        )

    def test_falls_back_to_movie_language_when_file_language_missing_or_placeholder(self):
        self.assertEqual(resolve_file_display_language("", "Telugu"), "Telugu")
        self.assertEqual(resolve_file_display_language(None, "Telugu"), "Telugu")
        self.assertEqual(resolve_file_display_language("Unknown", "Telugu"), "Telugu")
        self.assertEqual(resolve_file_display_language("N/A", "Telugu"), "Telugu")

    def test_deduplicates_and_normalizes_separators(self):
        self.assertEqual(
            resolve_file_display_language("Hindi, hindi / Telugu | Dual Audio", "Telugu"),
            "Hindi, Telugu, Dual Audio",
        )


class FileDeliveryLanguageIntegrationTests(unittest.TestCase):
    def test_load_file_click_payload_uses_file_languages_not_movie_language(self):
        # Exact DB scenario reported by user: movies.language='Telugu', movie_files.languages has Hindi + Dual Audio
        qualities = [
            ("720p HDRip", "https://t.me/c/3823464401/27892", None, "1.07 GB", "Hindi, Telugu, Dual Audio", "UNCUT"),
            ("1080p HDRip", "https://t.me/c/3823464401/27893", None, "2.44 GB", "Hindi, Dual Audio", "UNCUT"),
            ("480p HDRip", "https://t.me/c/3823464401/85848", "file_id_3", "386.86 MB", "", "UNCUT"),
        ]
        movie_row = ("First Day First Show", "Comedy, Romance", 2022, "Telugu", {})

        for idx, expected_lang in [
            (0, "Hindi, Telugu, Dual Audio"),
            (1, "Hindi, Dual Audio"),
            (2, "Telugu"),
        ]:
            cur = _FakeCursor([movie_row, qualities])
            conn = _FakeConn(cur)
            ns = _extract_main_functions(
                ["_load_file_click_payload_sync"],
                {
                    "get_db_connection": lambda c=conn: c,
                    "close_db_connection": lambda c: None,
                },
            )
            payload = ns["_load_file_click_payload_sync"](12357, idx)
            self.assertEqual(payload["status"], "ok")
            self.assertEqual(payload["meta"]["language"], expected_lang)
            self.assertEqual(payload["meta"]["extra_info"], "UNCUT")

    def test_consume_temp_link_uses_movie_files_languages(self):
        cur = _FakeCursor([
            (12357, 51250),
            (
                "First Day First Show",
                "https://t.me/c/3823464401/27893",
                None,
                "Comedy, Romance",
                2022,
                "Telugu",
                {},
                "UNCUT",
                "Hindi, Dual Audio",
            ),
        ])
        conn = _FakeConn(cur)
        ns = _extract_main_functions(
            ["_consume_temp_link_sync"],
            {
                "get_db_connection": lambda: conn,
                "close_db_connection": lambda c: None,
            },
        )
        result = ns["_consume_temp_link_sync"]("tmp_0123456789abcdef")
        self.assertEqual(result["status"], "file")
        self.assertEqual(result["meta"]["language"], "Hindi, Dual Audio")
        self.assertEqual(result["meta"]["file_languages"], "Hindi, Dual Audio")
        self.assertIn("mf.languages", cur.queries[2][0])

    def test_load_send_movie_meta_fetches_file_languages_with_url_fallback(self):
        cur = _FakeCursor([
            ("Comedy, Romance", 2022, "Telugu", {}),
            None,  # file_id lookup miss
            ("UNCUT", "Hindi, Telugu, Dual Audio"),  # url fallback hit
        ])
        conn = _FakeConn(cur)
        ns = _extract_main_functions(
            ["_load_send_movie_meta_sync"],
            {
                "get_db_connection": lambda: conn,
                "close_db_connection": lambda c: None,
            },
        )
        movie_row, extra_val, file_langs = ns["_load_send_movie_meta_sync"](
            12357,
            url="https://t.me/c/3823464401/27892",
            file_id="missing_fid",
            need_movie_meta=True,
            need_extra_info=True,
            need_file_languages=True,
        )
        self.assertEqual(movie_row[2], "Telugu")
        self.assertEqual(extra_val, "UNCUT")
        self.assertEqual(file_langs, "Hindi, Telugu, Dual Audio")

    def test_send_movie_to_user_renders_file_languages_and_fetches_when_missing_from_meta(self):
        sent_captions = []

        class _FakeBot:
            username = "flimfybox_bot"

            async def copy_message(self, **kwargs):
                sent_captions.append(kwargs["caption"])
                return SimpleNamespace(message_id=99, video=object())

            async def send_message(self, **kwargs):
                return SimpleNamespace(message_id=100)

        meta_calls = []

        def _fake_load_meta(movie_id, url, file_id, need_movie_meta, need_extra_info, need_file_languages=True):
            meta_calls.append((movie_id, url, file_id, need_movie_meta, need_extra_info, need_file_languages))
            return (("Comedy, Romance", 2022, "Telugu", {}), "UNCUT", "Hindi, Telugu, Dual Audio")

        async def _run_interactive(fn, *args):
            return fn(*args)

        async def _safe_send(coro_fn):
            return await coro_fn()

        ns = _extract_main_functions(
            ["send_movie_to_user"],
            {
                "run_interactive": _run_interactive,
                "_load_send_movie_meta_sync": _fake_load_meta,
                "safe_send": _safe_send,
                "track_user_message_for_deletion": lambda *a, **kw: None,
                "track_message_for_deletion": lambda *a, **kw: None,
            },
        )

        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=555, type="private"),
            effective_user=SimpleNamespace(id=555),
            callback_query=None,
        )
        context = SimpleNamespace(bot=_FakeBot(), user_data={})

        # Case 1: Pre-fetched file click meta already has file_languages -> 0 DB calls, shows Hindi, Dual Audio
        ok1 = asyncio.run(
            ns["send_movie_to_user"](
                update,
                context,
                12357,
                "First Day First Show",
                url="https://t.me/c/3823464401/27893",
                file_id=None,
                pre_fetched_meta={
                    "genre": "Comedy, Romance",
                    "year": 2022,
                    "language": "Hindi, Dual Audio",
                    "file_languages": "Hindi, Dual Audio",
                    "seasons_data": {},
                    "extra_info": "UNCUT",
                },
                suppress_delete_notice=True,
            )
        )
        self.assertTrue(ok1)
        self.assertEqual(len(meta_calls), 0)
        self.assertIn("🔊 <b>Language:</b> Hindi, Dual Audio\n", sent_captions[-1])
        self.assertNotIn("Language:</b> Telugu", sent_captions[-1])

        # Case 2: Legacy caller passes movies.language='Telugu' without file_languages -> fetches movie_files.languages
        ok2 = asyncio.run(
            ns["send_movie_to_user"](
                update,
                context,
                12357,
                "First Day First Show",
                url="https://t.me/c/3823464401/27892",
                file_id=None,
                pre_fetched_meta={
                    "genre": "Comedy, Romance",
                    "year": 2022,
                    "language": "Telugu",
                    "seasons_data": {},
                },
                suppress_delete_notice=True,
            )
        )
        self.assertTrue(ok2)
        self.assertEqual(len(meta_calls), 1)
        self.assertIn("🔊 <b>Language:</b> Hindi, Telugu, Dual Audio\n", sent_captions[-1])

        # Case 3: File has empty languages -> gracefully falls back to movies.language='Telugu'
        ok3 = asyncio.run(
            ns["send_movie_to_user"](
                update,
                context,
                12357,
                "First Day First Show",
                url="https://t.me/c/3823464401/85848",
                file_id=None,
                pre_fetched_meta={
                    "genre": "Comedy, Romance",
                    "year": 2022,
                    "language": "Telugu",
                    "file_languages": "",
                    "seasons_data": {},
                    "extra_info": "UNCUT",
                },
                suppress_delete_notice=True,
            )
        )
        self.assertTrue(ok3)
        self.assertIn("🔊 <b>Language:</b> Telugu\n", sent_captions[-1])

    def test_deliver_movie_page_on_start_sets_language_per_file(self):
        captured_meta = []

        async def _fake_send_movie_to_user(update, context, movie_id, title, url, file_id, **kwargs):
            captured_meta.append((url, kwargs["pre_fetched_meta"]))
            return True

        async def _run_interactive(fn, *args):
            return (
                ("First Day First Show", "Comedy, Romance", 2022, "Telugu", {}),
                [
                    ("720p HDRip", "https://t.me/c/3823464401/27892", None, "1.07 GB", "Hindi, Telugu, Dual Audio", "UNCUT"),
                    ("1080p HDRip", "https://t.me/c/3823464401/27893", None, "2.44 GB", "Hindi, Dual Audio", "UNCUT"),
                    ("480p HDRip", "https://t.me/c/3823464401/85848", None, "386.86 MB", None, "UNCUT"),
                ],
            )

        async def _no_sleep(_):
            return None

        class _FakeBot:
            async def send_message(self, **kwargs):
                return SimpleNamespace(message_id=101)

        ns = _extract_main_functions(
            ["deliver_movie_page_on_start"],
            {
                "run_interactive": _run_interactive,
                "_load_movie_page_delivery_sync": lambda movie_id: None,
                "send_movie_to_user": _fake_send_movie_to_user,
                "track_message_for_deletion": lambda *a, **kw: None,
                "asyncio": SimpleNamespace(sleep=_no_sleep),
            },
        )
        update = SimpleNamespace(
            effective_chat=SimpleNamespace(id=555),
            effective_user=SimpleNamespace(id=555),
        )
        context = SimpleNamespace(bot=_FakeBot())
        asyncio.run(ns["deliver_movie_page_on_start"](update, context, 12357, 1))

        self.assertEqual(len(captured_meta), 3)
        self.assertEqual(captured_meta[0][1]["language"], "Hindi, Telugu, Dual Audio")
        self.assertEqual(captured_meta[0][1]["file_languages"], "Hindi, Telugu, Dual Audio")
        self.assertEqual(captured_meta[1][1]["language"], "Hindi, Dual Audio")
        self.assertEqual(captured_meta[1][1]["file_languages"], "Hindi, Dual Audio")
        self.assertEqual(captured_meta[2][1]["language"], "Telugu")
        self.assertEqual(captured_meta[2][1]["file_languages"], "")


class FilePartAndEpisodeLabelTests(unittest.TestCase):
    def test_format_file_link_label_shows_parts_and_episode_ranges(self):
        ns = _extract_main_functions(["_format_file_link_label"])
        fmt = ns["_format_file_link_label"]

        # Exact Andhe Ka Khel S01P01 / S01P02 / S01P03 scenario
        self.assertEqual(
            fmt("696.38 MB", "Andhe Ka Khel", "S01 P01", "1080p HDRip", "Hindi"),
            "696.38 MB | Andhe Ka Khel | Hindi | S01 | Part 1 | 1080p | HDRip",
        )
        self.assertEqual(
            fmt("755.06 MB", "Andhe Ka Khel", "S01 P02", "1080p HDRip", "Hindi"),
            "755.06 MB | Andhe Ka Khel | Hindi | S01 | Part 2 | 1080p | HDRip",
        )
        self.assertEqual(
            fmt("609.00 MB", "Andhe Ka Khel", "S01P03", "1080p HDRip", ""),
            "609.00 MB | Andhe Ka Khel | S01 | Part 3 | 1080p | HDRip",
        )
        self.assertEqual(
            fmt("512 MB", "Andhe Ka Khel", "S01 P01-P02", "720p HDRip", "Hindi"),
            "512 MB | Andhe Ka Khel | Hindi | S01 | Part 1-2 | 720p | HDRip",
        )
        # Movie parts & Volume & Episode ranges & Combined
        self.assertEqual(
            fmt("1.4 GB", "Dune", "PART002", "1080p BluRay", "Hindi, English"),
            "1.4 GB | Dune | Hindi, English | Part 2 | 1080p | BluRay",
        )
        self.assertEqual(
            fmt("2.1 GB", "Mirzapur", "S01 EP01-03", "720p WEB-DL", "Hindi"),
            "2.1 GB | Mirzapur | Hindi | S01 | E01-E03 | 720p | WEB-DL",
        )
        self.assertEqual(
            fmt("2.1 GB", "Mirzapur", "S01E01-E04", "720p WEB-DL", "Hindi"),
            "2.1 GB | Mirzapur | Hindi | S01 | E01-E04 | 720p | WEB-DL",
        )
        self.assertEqual(
            fmt("1.8 GB", "Anthology", "VOL 2", "1080p WEB-DL", "Hindi"),
            "1.8 GB | Anthology | Hindi | Vol 2 | 1080p | WEB-DL",
        )
        self.assertEqual(
            fmt("3.2 GB", "Series X", "S01 COMBINED", "720p WEB-DL", "Hindi"),
            "3.2 GB | Series X | Hindi | S01 | Combined | 720p | WEB-DL",
        )
        # Must NOT false-positive on 1080p, 720p, DDP5.1, HEVC, Esub, MP4
        self.assertEqual(
            fmt("285.68 MB", "Regular Movie", "", "720p DDP5.1 HEVC Esub MP4", "Hindi"),
            "285.68 MB | Regular Movie | Hindi | 720p | DDP5.1 HEVC Esub MP4",
        )

    def test_batch18_and_fallback_extract_compact_season_part_markers(self):
        from services.batch18_metadata import parse_batch18_text

        p1 = parse_batch18_text("Andhe Ka Khel (2023) S01P01 720p HEVC HDRip Esub.mkv")
        p2 = parse_batch18_text("Andhe Ka Khel (2023) S01P02 1080p HEVC HDRip Esub.mkv")
        p3 = parse_batch18_text("Andhe Ka Khel (2023) S01P01-P02 720p HEVC HDRip.mkv")
        self.assertEqual(p1["extra_info"], "S01 P01")
        self.assertEqual(p2["extra_info"], "S01 P02")
        self.assertEqual(p3["extra_info"], "S01 P01-P02")

        import unicodedata

        ns = _extract_main_functions(
            ["clean_telegram_text", "normalize_episodes", "_extract_web_series", "fallback_extraction"],
            {"unicodedata": unicodedata},
        )
        fb = asyncio.run(
            ns["fallback_extraction"]("Andhe Ka Khel (2023) S01P02 720p HEVC HDRip Esub.mkv")
        )
        self.assertEqual(fb["category"], "Web Series")
        self.assertEqual(fb["title"], "Andhe Ka Khel")
        self.assertEqual(fb["extra_info"], "S01 P02")

    def test_format_file_extra_display_labels_season_and_part(self):
        extra_html, _ = format_file_extra_display("S01 P01", {}, "📅 <b>Year:</b> 2023\n")
        self.assertEqual(extra_html, "📌 <b>Season & Part:</b> S01 P01\n")

        part_only_html, _ = format_file_extra_display("Part 2", {}, "📅 <b>Year:</b> 2023\n")
        self.assertEqual(part_only_html, "📌 <b>Part:</b> Part 2\n")

        ep_html, _ = format_file_extra_display("S01 E02", {}, "📅 <b>Year:</b> 2023\n")
        self.assertEqual(ep_html, "📌 <b>Season & Episode:</b> S01 E02\n")


if __name__ == "__main__":
    unittest.main()

