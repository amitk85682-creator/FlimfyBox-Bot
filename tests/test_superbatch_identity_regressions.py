import ast
import asyncio
import __future__
import logging
import re
import unicodedata
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote

import pytest

from catalog_identity import (
    MetadataProviderConfigurationError,
    MetadataProviderTransientError,
    canonical_identity_title,
    find_existing_upload,
    provider_json,
)


ROOT = Path(__file__).resolve().parents[1]


def _load_parser_functions():
    tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
    wanted = {
        "clean_telegram_text", "clean_catalog_title", "normalize_episodes",
        "_extract_web_series", "fallback_extraction", "_valid_evidence_title",
        "_normalize_evidence_dict", "_title_contains_filename_metadata",
        "_reconcile_filename_metadata_title",
    }
    body = [
        node for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name in wanted
    ]
    constants = {
        "_EVIDENCE_KEYS", "_CATALOG_RELEASE_SPLIT_RE",
        "_CATALOG_SERIES_SCOPE_RE", "_CATALOG_TRAILING_JUNK_RE",
    }
    body.extend(
        node for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id in constants for target in node.targets)
    )
    namespace = {
        "ast": ast,
        "logging": logging,
        "logger": logging.getLogger("test-superbatch-identity"),
        "re": re,
        "unicodedata": unicodedata,
    }
    exec(compile(ast.Module(body=body, type_ignores=[]), "main.py", "exec"), namespace)
    return namespace


def _response(status, payload=None, error=None):
    if error:
        def json():
            raise error
    else:
        json = lambda: payload
    return SimpleNamespace(status_code=status, json=json)


def _load_metadata_fetcher(request_get, *, omdb_key="omdb-test-key"):
    tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
    node = next(
        item for item in tree.body
        if isinstance(item, ast.FunctionDef) and item.name == "fetch_movie_metadata"
    )
    namespace = {
        "os": SimpleNamespace(environ={"OMDB_API_KEY": omdb_key} if omdb_key else {}),
        "re": re,
        "requests": SimpleNamespace(get=request_get),
        "TMDB_API_KEY": "tmdb-test-key",
        "quote": quote,
        "logger": logging.getLogger("test_metadata_fallback"),
        "normalize_artwork_url": lambda value: value,
        "_find_best_tmdb_match": lambda results, *_args: results[0] if results else None,
    }
    exec(compile(ast.Module(body=[node], type_ignores=[]), "main.py", "exec"), namespace)
    return namespace["fetch_movie_metadata"]


@pytest.mark.parametrize("omdb_response", [
    (401, {"Response": "False", "Error": "Invalid API key!"}),
    (429, {}),
    (200, {"Response": "False", "Error": "Request limit reached!"}),
])
def test_omdb_failure_falls_back_to_valid_tmdb_metadata(omdb_response):
    calls = []

    def request_get(url, **_kwargs):
        calls.append(url)
        if "omdbapi.com" in url:
            return _response(*omdb_response)
        if "/external_ids" in url:
            return _response(200, {"imdb_id": "tt1234567"})
        return _response(200, {"results": [{
            "id": 42,
            "media_type": "movie",
            "title": "Example Film",
            "release_date": "2024-01-01",
            "overview": "A verified TMDb result",
            "vote_average": 7.4,
            "poster_path": "/poster.jpg",
        }]})

    metadata = _load_metadata_fetcher(request_get)(
        "Example Film", "2024", "", False, "Movie", False
    )

    assert metadata is not None
    assert metadata[0] == "Example Film"
    assert metadata[4] == "tt1234567"
    assert any("api.themoviedb.org/3/search/multi" in call for call in calls)


def test_omdb_and_tmdb_outages_remain_visible_for_retry():
    def request_get(url, **_kwargs):
        if "omdbapi.com" in url:
            return _response(429, {})
        return _response(502, {})

    fetch_metadata = _load_metadata_fetcher(request_get)
    with pytest.raises(MetadataProviderTransientError, match="TMDb temporarily returned HTTP 502"):
        fetch_metadata("Example Film", "2024", "", False, "Movie", False)


def _load_batch_status(*, snapshot, failure_groups=(), review_result=()):
    tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
    nodes = [
        node for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "batch_status_command"
    ]
    replies = []

    def snapshot_lookup(_batch_id, _admin_id):
        raise AssertionError("run_async should intercept this call")

    def failure_lookup(_batch_id, _admin_id):
        raise AssertionError("run_async should intercept this call")

    def latest_lookup(_admin_id):
        raise AssertionError("run_async should intercept this call")

    async def run_async(function, *args, **_kwargs):
        if function is snapshot_lookup:
            return snapshot
        if function is failure_lookup:
            return list(failure_groups)
        if function is latest_lookup:
            return "batch-test"
        if getattr(function, "__name__", "") == "pending_identity_reviews":
            return review_result
        return None

    async def reply(_message, text, **_kwargs):
        replies.append(text)

    namespace = {
        "is_admin": lambda _user_id: True,
        "run_async": run_async,
        "_batch_latest_job_id": latest_lookup,
        "_batch_job_snapshot": snapshot_lookup,
        "_batch_failure_groups_fetch": failure_lookup,
        "_safe_batch_reply": reply,
        "BATCH_IDENTITY_REVIEW_ERROR_CLASSES": (
            "AmbiguousMovieIdentity", "MissingMovieIdentity", "MovieIdentityUnresolved",
        ),
        "get_db_connection": lambda: None,
        "close_db_connection": lambda _conn: None,
        "logger": logging.getLogger("test_batch_status"),
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "main.py", "exec",
                 flags=__future__.annotations.compiler_flag), namespace)
    return namespace["batch_status_command"], replies


@pytest.mark.parametrize("status", [408, 425, 429, 502, 503])
def test_provider_outages_remain_retryable(status):
    client = SimpleNamespace(get=lambda *_args, **_kwargs: _response(status, {}))
    with pytest.raises(MetadataProviderTransientError, match=f"HTTP {status}"):
        provider_json(client, "https://provider.test/search", timeout=2, provider="TMDb")


def test_provider_auth_failure_is_not_misreported_as_no_match():
    client = SimpleNamespace(get=lambda *_args, **_kwargs: _response(401, {}))
    with pytest.raises(MetadataProviderConfigurationError, match="HTTP 401"):
        provider_json(client, "https://provider.test/search", timeout=2, provider="TMDb")


def test_malformed_provider_json_is_retryable():
    client = SimpleNamespace(get=lambda *_args, **_kwargs: _response(200, error=ValueError("bad json")))
    with pytest.raises(MetadataProviderTransientError, match="malformed JSON"):
        provider_json(client, "https://provider.test/search", timeout=2, provider="TMDb")


def test_verified_alias_is_limited_to_the_matching_year_and_media_type():
    assert canonical_identity_title("The Greatest of All Time GOAT", 2024, "Movie") == "The Greatest of All Time"
    assert canonical_identity_title("The Greatest of All Time GOAT", 2025, "Movie") == "The Greatest of All Time GOAT"
    assert canonical_identity_title("The Greatest of All Time GOAT", 2024, "Web Series") == "The Greatest of All Time GOAT"


def test_verified_alias_reuses_only_its_matching_catalogue_row():
    row = (15999, "The Greatest of All Time", 2024, "Drama", "7.8", "plot",
           "Movies", "Tamil", "poster", "backdrop", "tt27487934", 1129608,
           "cast", "Movie", {}, None)

    class Connection:
        def __init__(self):
            self.params = []

        def cursor(self):
            return self

        def execute(self, _sql, params=None):
            if params is not None:
                self.params.append(params)

        def fetchall(self):
            return [row]

        def close(self):
            return None

    connection = Connection()
    result = find_existing_upload(
        lambda: connection, lambda conn: conn.close(),
        {"title": "The Greatest of All Time GOAT", "year": "2024", "category": "Movies"},
    )
    assert result["movie_id"] == 15999
    assert connection.params[0] == ("The Greatest of All Time",)


def test_underscore_season_marker_and_hyphenated_series_title_parse_cleanly():
    parser = _load_parser_functions()
    parsed = asyncio.run(parser["fallback_extraction"](
        "The.Lord.of.the.Rings-The.Rings.of.Power.S03E08-05.2026.1080p.WEB-DL.Hindi.mkv"
    ))
    assert parsed["title"] == "The Lord of the Rings-The Rings of Power"
    assert parsed["year"] == "2026"
    assert parsed["category"] == "Web Series"


def test_ai_reconciliation_keeps_filename_sequel_number():
    parser = _load_parser_functions()
    filename = {
        "title": "Confidential Assignment 2",
        "year": "2022",
        "language": "Hindi",
        "extra_info": "",
        "category": "Movies",
    }
    model = {
        "title": "Confidential Assignment",
        "year": "2022",
        "language": "Hindi",
        "extra_info": "",
        "category": "Movies",
    }
    fixed = parser["_reconcile_filename_metadata_title"](model, filename)
    assert fixed["title"] == "Confidential Assignment 2"


def test_batch_status_explains_failure_classes_and_manual_identity_review():
    command, replies = _load_batch_status(
        snapshot=("batch-test", "super", "completed_with_errors", None, None,
                  11, 5, 0, 6, 0, 0, 0),
        failure_groups=[
            ("AmbiguousMovieIdentity", "identity_reconciliation", 4, 0,
             "Ambiguous title; review required"),
            ("MetadataProviderTransientError", "metadata_lookup", 2, 2,
             "TMDb temporarily returned HTTP 502"),
        ],
        review_result=(
            [(index, f"file-{index}.mkv", "needs review", 10) for index in range(1, 9)],
            10,
        ),
    )
    update = SimpleNamespace(effective_user=SimpleNamespace(id=42), effective_message=object())
    asyncio.run(command(update, SimpleNamespace(args=[])))
    assert "Failure breakdown" in replies[0]
    assert "AmbiguousMovieIdentity" in replies[0]
    assert "Automatic recovery is queued for 2 file(s)" in replies[0]
    assert "will not guess" in replies[0]
    assert "page 1/2" in replies[1]
    assert "Next identity page: /batchstatus batch-test 2" in replies[1]
