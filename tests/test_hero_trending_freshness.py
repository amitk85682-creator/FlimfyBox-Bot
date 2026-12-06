import importlib
import logging
import os
import pathlib
import sys
import types
import unittest
from unittest import mock


ROOT = pathlib.Path(__file__).resolve().parent.parent
APP_JS = ROOT / "static" / "miniapp" / "app.js"
WEBAPP_ROUTES_PY = ROOT / "webapp_routes.py"


class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


class _FakeFlaskApp:
    def __init__(self):
        self.routes = {}

    def route(self, rule, methods=None):
        def decorator(fn):
            self.routes[rule] = fn
            return fn
        return decorator

    def before_request(self, fn):
        return fn

    def after_request(self, fn):
        return fn


def _import_webapp_routes_with_stubs(requests_get):
    fake_request = types.SimpleNamespace(args={}, headers={}, url_rule=None, environ={})

    fake_flask = types.ModuleType("flask")
    fake_flask.Blueprint = object
    fake_flask.jsonify = lambda payload: payload
    fake_flask.request = fake_request
    fake_flask.send_file = lambda *a, **kw: None
    fake_flask.render_template = lambda *a, **kw: ""
    fake_flask.redirect = lambda *a, **kw: None

    fake_flask_cors = types.ModuleType("flask_cors")
    fake_flask_cors.CORS = lambda *a, **kw: None

    fake_psycopg2 = types.ModuleType("psycopg2")
    fake_psycopg2.Error = Exception

    fake_requests = types.ModuleType("requests")
    fake_requests.RequestException = Exception
    fake_requests.get = requests_get

    fake_fuzzywuzzy = types.ModuleType("fuzzywuzzy")
    fake_fuzzywuzzy.process = types.SimpleNamespace(extract=lambda *a, **kw: [])
    fake_fuzzywuzzy.fuzz = types.SimpleNamespace(ratio=lambda a, b: 100 if a == b else 0)

    stub_modules = {
        "flask": fake_flask,
        "flask_cors": fake_flask_cors,
        "psycopg2": fake_psycopg2,
        "requests": fake_requests,
        "fuzzywuzzy": fake_fuzzywuzzy,
    }
    return stub_modules, fake_request


class HeroTrendingFreshnessTests(unittest.TestCase):
    def test_tmdb_trending_uses_short_ttl_and_includes_tv_and_backfills_recent_uploads(self):
        local_rows = [
            (
                205, "New Hindi Action", 2026,
                "https://image.tmdb.org/t/p/w500/p5.jpg",
                "https://image.tmdb.org/t/p/w1280/b5.jpg",
                "8.1", "Action", "Bollywood", "Hindi", "tt9990005", True, 50005, "Fresh upload 5", "Movie",
            ),
            (
                204, "New Sci-Fi Thriller", 2026,
                "https://image.tmdb.org/t/p/w500/p4.jpg",
                "https://image.tmdb.org/t/p/w1280/b4.jpg",
                "7.9", "Sci-Fi", "Hollywood", "English", "tt9990004", True, 50004, "Fresh upload 4", "Movie",
            ),
            (
                203, "Solo Leveling", 2024,
                "https://image.tmdb.org/t/p/w500/p3.jpg",
                "https://image.tmdb.org/t/p/w1280/b3.jpg",
                "8.6", "Animation, Action", "Anime", "Japanese, Hindi", "tt21209876", True, 127532, "Hunter levels up", "Web Series",
            ),
            (
                202, "Street Fighter", 2026,
                "https://image.tmdb.org/t/p/w500/p2.jpg",
                "https://image.tmdb.org/t/p/w1280/b2.jpg",
                "7.2", "Action", "Hollywood", "English", "tt1111111", True, 90001, "Martial arts tournament", "Movie",
            ),
            (
                201, "Adult Title Excluded", 2025,
                "https://image.tmdb.org/t/p/w500/p1.jpg",
                "https://image.tmdb.org/t/p/w1280/b1.jpg",
                "6.0", "Adult", "Adult", "Hindi", "tt9990001", True, 50001, "Adult desc", "Movie",
            ),
        ]

        requested_urls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            requested_urls.append(url)
            if "trending/all/day" in url:
                page = (params or {}).get("page", 1)
                if page == 1:
                    return _FakeResponse({
                        "results": [
                            {"id": 90001, "media_type": "movie", "title": "Street Fighter", "release_date": "2026-03-20", "overview": "Fighters clash"},
                            {"id": 127532, "media_type": "tv", "name": "Solo Leveling", "first_air_date": "2024-01-07", "overview": "Shadow monarch"},
                            {"id": 88888, "media_type": "person", "name": "Some Actor"},
                        ]
                    })
                return _FakeResponse({"results": []})
            return _FakeResponse({"imdb_id": ""})

        stub_modules, fake_request = _import_webapp_routes_with_stubs(_fake_get)
        fake_request.args = {"source": "day"}

        class _FakeCursor:
            def execute(self, sql, params=None):
                pass

            def fetchall(self):
                return local_rows

            def close(self):
                pass

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        with mock.patch.dict(sys.modules, stub_modules):
            sys.modules.pop("webapp_routes", None)
            webapp_routes = importlib.import_module("webapp_routes")
            fake_app = _FakeFlaskApp()
            webapp_routes.register_webapp_routes(
                fake_app,
                api_movies_cache={},
                search_cache={},
                get_db_connection=lambda: _FakeConn(),
                close_db_connection=lambda conn: None,
                store_user_request=lambda *a, **kw: None,
                TMDB_API_KEY="test-tmdb-key",
                logger=logging.getLogger("test_hero_trending"),
            )
            handler = fake_app.routes["/api/home/trending"]
            with mock.patch.dict(os.environ, {"HOME_TRENDING_HERO_LIMIT": "4", "TMDB_TRENDING_DAY_TTL": "180"}, clear=False):
                payload = handler()

        self.assertEqual(payload["status"], "success")
        titles = [item["title"] for item in payload["results"]]

        # Matches both movie and TV trending items AND backfills up to hero_limit=4 from recent uploads, excluding Adult
        self.assertEqual(len(titles), 4)
        self.assertIn("Street Fighter", titles)
        self.assertIn("Solo Leveling", titles)
        self.assertIn("New Hindi Action", titles)
        self.assertIn("New Sci-Fi Thriller", titles)
        self.assertNotIn("Adult Title Excluded", titles)
        # Ensure we hit trending/all/day and did NOT perform a 100-call movie detail storm
        self.assertTrue(any("trending/all/day" in u for u in requested_urls))
        self.assertLessEqual(len(requested_urls), 5)
        # Ensure description and content_type are included for hero UI
        solo = next(item for item in payload["results"] if item["title"] == "Solo Leveling")
        self.assertEqual(solo["content_type"], "Web Series")
        self.assertTrue(solo["description"])

    def test_webapp_routes_passes_short_ttl_to_tmdb_cached_request(self):
        source = WEBAPP_ROUTES_PY.read_text(encoding="utf-8")
        self.assertIn("f'tmdb-ranking-v2:{source}:{page}'", source)
        self.assertIn("ttl_seconds=source_ttl", source)

    def test_frontend_home_section_caps_stale_cache_and_live_updates_hero(self):
        app_js = APP_JS.read_text(encoding="utf-8")
        self.assertIn("HOME_SECTION_MAX_STALE_MS", app_js)
        self.assertIn("async function loadHomeSection(url, cacheKey, onRefresh = null)", app_js)
        self.assertIn("applyTrendingData(freshData, true)", app_js)


if __name__ == "__main__":
    unittest.main()
