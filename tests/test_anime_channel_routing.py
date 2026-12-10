import ast
import asyncio
import logging
import os
import pathlib
import re
import types
import unittest
from html import escape as html_escape
from unittest import mock


MAIN_PY = pathlib.Path(__file__).resolve().parent.parent / "main.py"

TARGET_FUNCS = {
    "_get_anime_channel_ids",
    "_get_broadcast_channel_ids",
    "_is_anime_post",
    "_resolve_post_target_channels",
    "_metadata_category_from_signals",
    "is_movie_posted_recently",
    "post_to_topic_command",
    "handle_admin_poster",
    "build_cinema_channel_caption",
}

TARGET_ASSIGNS = {
    "DEFAULT_ANIME_CHANNEL_ID",
    "ANIME_CHANNEL_ID",
    "_TMDB_GENRE_ID_MAP",
    "UPDATE_CHANNEL_URL",
}


def _load_anime_runtime():
    source = MAIN_PY.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(MAIN_PY))

    selected_nodes = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in TARGET_FUNCS:
            selected_nodes.append(node)
        elif isinstance(node, ast.Assign):
            names = {t.id for t in node.targets if isinstance(t, ast.Name)}
            if names & TARGET_ASSIGNS:
                selected_nodes.append(node)

    found_funcs = {
        node.name for node in selected_nodes
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    missing = TARGET_FUNCS - found_funcs
    assert not missing, f"Missing expected definitions in main.py: {missing}"

    class _InlineKeyboardButton:
        def __init__(self, text, url=None, **kwargs):
            self.text = text
            self.url = url

    class _InlineKeyboardMarkup:
        def __init__(self, inline_keyboard):
            self.inline_keyboard = inline_keyboard

        def to_dict(self):
            return {
                "inline_keyboard": [
                    [{"text": btn.text, "url": btn.url} for btn in row]
                    for row in self.inline_keyboard
                ]
            }

    namespace = {
        "os": os,
        "re": re,
        "logging": logging,
        "logger": logging.getLogger("test_anime_routing"),
        "html_escape": html_escape,
        "Update": object,
        "ContextTypes": types.SimpleNamespace(DEFAULT_TYPE=object),
        "InlineKeyboardButton": _InlineKeyboardButton,
        "InlineKeyboardMarkup": _InlineKeyboardMarkup,
        "DEFAULT_POSTER": "https://example.com/default.png",
        "FILMFYBOX_CHANNEL_URL": "https://t.me/FlimfyBoxBackUp",
        "BATCH_SESSION": {"active": False},
        "ADMIN_IDS": {101},
        "is_admin": lambda uid: uid == 101,
    }

    module_ast = ast.Module(body=selected_nodes, type_ignores=[])
    ast.fix_missing_locations(module_ast)
    exec(compile(module_ast, str(MAIN_PY), "exec"), namespace)
    return namespace, source


class AnimeChannelRoutingTests(unittest.TestCase):
    def test_anime_channel_env_override_and_fallback(self):
        ns, _ = _load_anime_runtime()

        with mock.patch.dict(os.environ, {"ANIME_CHANNEL_ID": ""}, clear=False):
            self.assertEqual(ns["_get_anime_channel_ids"](), ["-1003523910286"])

        with mock.patch.dict(os.environ, {"ANIME_CHANNEL_ID": "-100999888777"}, clear=False):
            self.assertEqual(ns["_get_anime_channel_ids"](), ["-100999888777"])

        with mock.patch.dict(
            os.environ,
            {"ANIME_CHANNEL_ID": "-100111222333, -100444555666"},
            clear=False,
        ):
            self.assertEqual(
                ns["_get_anime_channel_ids"](),
                ["-100111222333", "-100444555666"],
            )

    def test_resolve_post_target_channels_classification(self):
        ns, _ = _load_anime_runtime()
        resolve = ns["_resolve_post_target_channels"]

        env = {
            "ANIME_CHANNEL_ID": "-100555000111",
            "BROADCAST_CHANNELS": "-100100200300,-100400500600",
        }
        with mock.patch.dict(os.environ, env, clear=False):
            # Explicit Anime / Cartoon category -> Anime channel
            channels, is_anime = resolve(category="Anime", genre="Action", language="Hindi")
            self.assertTrue(is_anime)
            self.assertEqual(channels, ["-100555000111"])

            channels, is_anime = resolve(category="Cartoon", genre="Comedy", language="Hindi")
            self.assertTrue(is_anime)
            self.assertEqual(channels, ["-100555000111"])

            # Anime mislabeled as Web Series, but Japanese Animation -> Anime channel
            channels, is_anime = resolve(
                category="Web Series",
                genre="Animation, Action, Fantasy",
                language="Japanese + Hindi",
            )
            self.assertTrue(is_anime)
            self.assertEqual(channels, ["-100555000111"])

            # Explicit anime subgenre -> Anime channel
            channels, is_anime = resolve(
                category="Movies",
                genre="Anime, Adventure",
                language="Hindi",
            )
            self.assertTrue(is_anime)
            self.assertEqual(channels, ["-100555000111"])

            # Western Disney/Pixar animation in English/Hindi -> Normal broadcast channels
            channels, is_anime = resolve(
                category="Hollywood",
                genre="Animation, Family, Comedy",
                language="English, Hindi",
            )
            self.assertFalse(is_anime)
            self.assertEqual(channels, ["-100100200300", "-100400500600"])

            # Bollywood / South live-action -> Normal broadcast channels
            channels, is_anime = resolve(
                category="Bollywood",
                genre="Action, Drama",
                language="Hindi",
            )
            self.assertFalse(is_anime)
            self.assertEqual(channels, ["-100100200300", "-100400500600"])

    def test_metadata_category_from_signals_handles_japanese_language_animation(self):
        ns, _ = _load_anime_runtime()
        fn = ns["_metadata_category_from_signals"]

        self.assertEqual(fn(country="United States", language="Japanese, English", genre="Animation, Action"), "Anime")
        self.assertEqual(fn(country="Japan", language="Japanese", genre="Animation, Drama"), "Anime")
        self.assertEqual(fn(country="United States", language="English", genre="Animation, Family"), "Hollywood")
        self.assertEqual(fn(country="India", language="Hindi", genre="Animation, Action"), "Bollywood")

    def test_is_movie_posted_recently_scopes_to_target_channels(self):
        ns, _ = _load_anime_runtime()
        executed = []

        class _FakeCursor:
            def execute(self, sql, params=None):
                executed.append((sql, params))

            def fetchone(self):
                return None

            def close(self):
                pass

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        ns["get_db_connection"] = lambda: _FakeConn()
        ns["close_db_connection"] = lambda conn: None

        # Per-channel check
        res = ns["is_movie_posted_recently"](42, days=7, channel_ids=["-1003523910286"])
        self.assertFalse(res)
        self.assertIn("channel_id = ANY(%s)", executed[-1][0])
        self.assertEqual(executed[-1][1], (42, [-1003523910286], 7))

        # Global check fallback when channel_ids is None
        res = ns["is_movie_posted_recently"](42, days=5)
        self.assertFalse(res)
        self.assertNotIn("channel_id = ANY(%s)", executed[-1][0])
        self.assertEqual(executed[-1][1], (42, 5))

    def test_post_to_topic_command_posts_anime_as_int_chat_id_without_topic_id_crash(self):
        ns, _ = _load_anime_runtime()
        sent_calls = []
        saved_posts = []
        replies = []

        class _FakeCursor:
            def execute(self, sql, params=None):
                pass

            def fetchone(self):
                return (
                    77,
                    "Solo Leveling",
                    2024,
                    "8.4",
                    "Animation, Action, Fantasy",
                    "https://example.com/solo.jpg",
                    "Hunter levels up.",
                    "Web Series",
                    {},
                    "Japanese, Hindi",
                    "Web Series",
                )

            def close(self):
                pass

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        async def _send_photo(**kwargs):
            sent_calls.append(kwargs)
            return types.SimpleNamespace(message_id=9001)

        async def _get_me():
            return types.SimpleNamespace(username="FlimfyBoxBot")

        async def _get_poster_bytes(url):
            return None

        async def _make_landscape_poster(src):
            return src

        async def _reply_text(text, **kwargs):
            replies.append(text)

        ns["get_db_connection"] = lambda: _FakeConn()
        ns["close_db_connection"] = lambda conn: None
        ns["is_movie_posted_recently"] = lambda movie_id, days=7, channel_ids=None: False
        ns["get_poster_bytes"] = _get_poster_bytes
        ns["make_landscape_poster"] = _make_landscape_poster
        ns["save_post_to_db"] = lambda **kwargs: saved_posts.append(kwargs)

        update = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=101),
            message=types.SimpleNamespace(reply_text=_reply_text),
        )
        context = types.SimpleNamespace(
            args=["Solo", "Leveling"],
            bot=types.SimpleNamespace(send_photo=_send_photo, get_me=_get_me),
        )

        with mock.patch.dict(os.environ, {"ANIME_CHANNEL_ID": "-1003523910286"}, clear=False):
            asyncio.run(ns["post_to_topic_command"](update, context))

        self.assertEqual(len(sent_calls), 1)
        self.assertEqual(sent_calls[0]["chat_id"], -1003523910286)
        self.assertIsInstance(sent_calls[0]["chat_id"], int)
        self.assertEqual(len(saved_posts), 1)
        self.assertEqual(saved_posts[0]["channel_id"], -1003523910286)
        self.assertEqual(saved_posts[0]["content_type"], "anime")
        self.assertTrue(any("Anime Channel" in r for r in replies))

    def test_handle_admin_poster_posts_anime_without_undefined_variables(self):
        ns, _ = _load_anime_runtime()
        sent_calls = []
        saved_posts = []
        edits = []

        class _FakeCursor:
            def execute(self, sql, params=None):
                pass

            def fetchone(self):
                return ("Demon Slayer", "Anime", "Animation, Action", "Japanese + Hindi", "Web Series")

            def close(self):
                pass

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        class _FakeStatus:
            async def edit_text(self, text, **kwargs):
                edits.append(text)

        async def _reply_text(text, **kwargs):
            return _FakeStatus()

        async def _send_photo(**kwargs):
            sent_calls.append(kwargs)
            return types.SimpleNamespace(message_id=505)

        ns["get_db_connection"] = lambda: _FakeConn()
        ns["close_db_connection"] = lambda conn: None
        ns["is_movie_posted_recently"] = lambda movie_id, days=7, channel_ids=None: False
        ns["save_post_to_db"] = lambda *args, **kwargs: saved_posts.append((args, kwargs))

        update = types.SimpleNamespace(
            effective_user=types.SimpleNamespace(id=101),
            message=types.SimpleNamespace(
                photo=[types.SimpleNamespace(file_id="photo_file_123")],
                reply_text=_reply_text,
            ),
        )
        context = types.SimpleNamespace(
            user_data={"waiting_for_poster": 88},
            bot=types.SimpleNamespace(send_photo=_send_photo),
        )

        with mock.patch.dict(os.environ, {"ANIME_CHANNEL_ID": "-1003523910286"}, clear=False):
            asyncio.run(ns["handle_admin_poster"](update, context))

        self.assertEqual(len(sent_calls), 1)
        self.assertEqual(sent_calls[0]["chat_id"], -1003523910286)
        self.assertIn("DEMON SLAYER", sent_calls[0]["caption"])
        self.assertIn("Animation • Action", sent_calls[0]["caption"])
        self.assertEqual(saved_posts[0][0][9], "anime")
        self.assertTrue(any("Anime Channel" in e for e in edits))
        self.assertNotIn("waiting_for_poster", context.user_data)

    def test_download_buttons_and_tmdb_anime_detection_preserved(self):
        _, source = _load_anime_runtime()
        self.assertEqual(source.count("📤 Click Here To Download 📤"), 12)
        self.assertIn("is_tmdb_anime", source)
        self.assertIn("_TMDB_GENRE_ID_MAP", source)


if __name__ == "__main__":
    unittest.main()
