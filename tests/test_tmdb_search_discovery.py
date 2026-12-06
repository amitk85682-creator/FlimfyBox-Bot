"""Regression tests for TMDb discovery of unreleased & missing movies in Mini App search + detail enrichment."""

import importlib
import logging
import os
import sys
import types
import unittest
from unittest import mock

from tests.test_hero_trending_freshness import (
    _FakeFlaskApp,
    _FakeResponse,
    _import_webapp_routes_with_stubs,
)


class _ArgsDict(dict):
    def get(self, key, default=None, type=None):
        val = super().get(key, default)
        if type is not None and val is not None:
            try:
                return type(val)
            except (TypeError, ValueError):
                return default
        return val


class TmdbSearchDiscoveryTests(unittest.TestCase):
    def _build_routes(self, local_rows, tmdb_handler):
        stub_modules, fake_request = _import_webapp_routes_with_stubs(tmdb_handler)

        class _FakeCursor:
            def __init__(self):
                self._rows = []

            def execute(self, sql, params=None):
                self._rows = list(local_rows)

            def fetchall(self):
                return self._rows

            def close(self):
                pass

        class _FakeConn:
            def cursor(self):
                return _FakeCursor()

        class _FakeCache(dict):
            def set(self, key, value, ttl=None):
                self[key] = value

        fake_app = _FakeFlaskApp()
        with mock.patch.dict(sys.modules, stub_modules):
            if "webapp_routes" in sys.modules:
                del sys.modules["webapp_routes"]
            webapp_routes = importlib.import_module("webapp_routes")
            webapp_routes.register_webapp_routes(
                fake_app,
                api_movies_cache=_FakeCache(),
                search_cache=_FakeCache(),
                get_db_connection=lambda: _FakeConn(),
                close_db_connection=lambda c: None,
                store_user_request=lambda *a, **kw: None,
                TMDB_API_KEY="test-key",
                logger=logging.getLogger("test_tmdb_search_discovery"),
            )
            return fake_app, fake_request, stub_modules

    def test_unreleased_avengers_doomsday_discovered_even_with_partial_local_match_and_autocomplete(self):
        # Local DB has "Avengers: Endgame" (available), NOT "Avengers: Doomsday"
        local_endgame = [
            (
                10, "Avengers: Endgame", 2019,
                "https://image.tmdb.org/t/p/w500/endgame.jpg",
                "8.4", "Action, Sci-Fi", "Hollywood",
                299534, "Movie", False, True,
            ),
        ]

        def _fake_tmdb_get(url, params=None, headers=None, timeout=None):
            if "/search/multi" in url:
                return _FakeResponse({
                    "results": [
                        {
                            "id": 1003596,
                            "media_type": "movie",
                            "title": "Avengers: Doomsday",
                            "release_date": "2026-12-18",
                            "poster_path": "/doomsday.jpg",
                            "backdrop_path": "/doomsday_bg.jpg",
                            "vote_average": 0,
                            "genre_ids": [28, 12, 878],
                            "overview": "Earth's mightiest heroes face Doctor Doom.",
                        },
                        {
                            "id": 299534,
                            "media_type": "movie",
                            "title": "Avengers: Endgame",
                            "release_date": "2019-04-24",
                            "poster_path": "/endgame.jpg",
                            "vote_average": 8.3,
                            "genre_ids": [28, 12, 878],
                            "overview": "Duplicate of local movie.",
                        },
                    ]
                })
            return _FakeResponse({})

        # 1) Full search when local DB returns a partial match ("Avengers: Endgame")
        fake_app, fake_request, stub_modules = self._build_routes(local_endgame, _fake_tmdb_get)
        with mock.patch.dict(sys.modules, stub_modules):
            fake_request.args = _ArgsDict({"q": "Avengers: Doomsday"})
            res = fake_app.routes["/api/search"]()
            self.assertEqual(res["status"], "success")
            titles = [m["title"] for m in res["results"]]
            self.assertEqual(titles[0], "Avengers: Doomsday")
            # Deduplicated: Endgame appears only once (the local record)
            self.assertEqual(titles.count("Avengers: Endgame"), 1)
            doomsday = res["results"][0]
            self.assertEqual(doomsday["source"], "tmdb")
            self.assertTrue(doomsday["is_upcoming"])
            self.assertEqual(doomsday["availability_state"], "upcoming")
            self.assertEqual(doomsday["genre"], "Action, Adventure, Sci-Fi")
            self.assertIn("doomsday_bg.jpg", doomsday["backdrop"])

        # 2) Live autocomplete (autocomplete=1) when local DB has 0 matches
        fake_app2, fake_request2, stub_modules2 = self._build_routes([], _fake_tmdb_get)
        with mock.patch.dict(sys.modules, stub_modules2):
            fake_request2.args = _ArgsDict({"q": "Avengers: Doomsday", "autocomplete": "1"})
            res2 = fake_app2.routes["/api/search"]()
            self.assertEqual(res2["status"], "success")
            self.assertEqual(res2["results"][0]["title"], "Avengers: Doomsday")
            self.assertEqual(res2["results"][0]["source"], "tmdb")

    def test_released_missing_movie_is_requestable_and_tmdb_details_endpoint_returns_rich_info(self):
        local_rows = [
            (
                20, "Final Destination", 2000,
                "https://image.tmdb.org/t/p/w500/fd1.jpg",
                "6.7", "Horror", "Hollywood",
                9532, "Movie", False, True,
            ),
        ]

        def _fake_tmdb_get(url, params=None, headers=None, timeout=None):
            if "/search/multi" in url:
                return _FakeResponse({
                    "results": [
                        {
                            "id": 574475,
                            "media_type": "movie",
                            "title": "Final Destination: Bloodlines",
                            "release_date": "2025-05-16",
                            "poster_path": "/fdb.jpg",
                            "backdrop_path": "/fdb_bg.jpg",
                            "vote_average": 7.2,
                            "genre_ids": [27, 9648],
                            "overview": "Plagued by a violent recurring nightmare, Stefanie heads home.",
                        }
                    ]
                })
            if "/movie/1003596" in url:
                return _FakeResponse({
                    "id": 1003596,
                    "title": "Avengers: Doomsday",
                    "release_date": "2026-12-18",
                    "poster_path": "/doomsday.jpg",
                    "backdrop_path": "/doomsday_bg.jpg",
                    "vote_average": 0,
                    "overview": "Doctor Doom arrives in the multiverse.",
                    "genres": [{"id": 28, "name": "Action"}, {"id": 878, "name": "Science Fiction"}],
                    "spoken_languages": [{"english_name": "English"}],
                    "credits": {"cast": [{"name": "Robert Downey Jr."}, {"name": "Pedro Pascal"}]},
                    "videos": {"results": [{"site": "YouTube", "type": "Trailer", "key": "dQw4w9WgXcQ"}]},
                    "external_ids": {"imdb_id": "tt21357150"},
                    "status": "Post Production",
                })
            return _FakeResponse({})

        fake_app, fake_request, stub_modules = self._build_routes(local_rows, _fake_tmdb_get)
        with mock.patch.dict(sys.modules, stub_modules):
            fake_request.args = _ArgsDict({"q": "Final Destination: Bloodlines"})
            search_res = fake_app.routes["/api/search"]()
            self.assertEqual(search_res["status"], "success")
            fdb = search_res["results"][0]
            self.assertEqual(fdb["title"], "Final Destination: Bloodlines")
            self.assertEqual(fdb["source"], "tmdb")
            self.assertFalse(fdb["is_available"])
            self.assertFalse(fdb["is_upcoming"])
            self.assertEqual(fdb["availability_state"], "unavailable")

            details_res = fake_app.routes["/api/tmdb/<media_type>/<int:tmdb_id>/details"]("movie", 1003596)
            self.assertEqual(details_res["status"], "success")
            movie = details_res["movie"]
            self.assertEqual(movie["title"], "Avengers: Doomsday")
            self.assertEqual(movie["imdb_id"], "tt21357150")
            self.assertIn("Robert Downey Jr.", movie["cast"])
            self.assertEqual(movie["trailer_key"], "dQw4w9WgXcQ")
            self.assertTrue(movie["is_upcoming"])
            self.assertEqual(movie["availability_state"], "upcoming")


if __name__ == "__main__":
    unittest.main()
