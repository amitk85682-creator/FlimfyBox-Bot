from services.batch_reliability import (
    batch_retry_backoff_seconds,
    is_batch_error_retryable,
)


def test_transient_errors_keep_retrying_past_the_old_attempt_limit():
    for attempts in (0, 1, 5, 50, 10_000):
        assert is_batch_error_retryable("MetadataProviderTransientError", attempts)
        assert is_batch_error_retryable("OperationalError", attempts)
        assert is_batch_error_retryable("RetryAfter", attempts)


def test_identity_and_unsafe_copy_outcomes_are_held_for_review():
    for error_class in (
        "AmbiguousMovieIdentity",
        "MissingMovieIdentity",
        "MetadataProviderConfigurationError",
        "StorageCopyOutcomeUnknown",
        "NoStorageChannels",
    ):
        assert not is_batch_error_retryable(error_class, 0)
        assert not is_batch_error_retryable(error_class, 100)


def test_unclassified_errors_remain_bounded():
    assert is_batch_error_retryable("UnexpectedBug", 0)
    assert is_batch_error_retryable("UnexpectedBug", 4)
    assert not is_batch_error_retryable("UnexpectedBug", 5)


def test_retry_backoff_is_exponential_and_capped():
    assert [batch_retry_backoff_seconds(i) for i in range(1, 6)] == [30, 60, 120, 240, 480]
    assert batch_retry_backoff_seconds(6) == 900
    assert batch_retry_backoff_seconds(10_000) == 900


def test_one_held_identity_does_not_change_another_files_retryability():
    batch_items = [
        {"state": "failed", "error": "MetadataProviderTransientError", "attempts": 20},
        {"state": "succeeded", "error": None, "attempts": 1},
        {"state": "failed", "error": "AmbiguousMovieIdentity", "attempts": 3},
    ]

    retryable = [
        item["state"] == "failed"
        and is_batch_error_retryable(item["error"], item["attempts"])
        for item in batch_items
    ]

    assert retryable == [True, False, False]
import ast
import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace

import __future__

from services.batch_reliability import (
    MANUAL_REVIEW_BATCH_ERROR_CLASSES,
    TRANSIENT_BATCH_ERROR_CLASSES,
    batch_retry_backoff_seconds,
    is_batch_error_retryable,
)


ROOT = Path(__file__).resolve().parents[1]


class _Cursor:
    def __init__(self):
        self.query = None
        self.params = None
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def execute(self, query, params=()):
        self.query = query
        self.params = params

    def fetchall(self):
        return []

    def fetchone(self):
        return None


class _Connection:
    def __init__(self):
        self.last_cursor = None

    def cursor(self):
        self.last_cursor = _Cursor()
        return self.last_cursor

    def commit(self):
        pass

    def rollback(self):
        pass


def _load_db_batch_functions():
    tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
    names = {
        "_batch_job_snapshot", "_batch_failure_groups_fetch",
        "_batch_items_retry_due", "_batch_recovery_jobs_fetch",
    }
    body = [
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name in names
    ]
    connection = _Connection()
    namespace = {
        "get_db_connection": lambda: connection,
        "close_db_connection": lambda _conn: None,
        "BATCH_RETRY_ERROR_CLASSES": tuple(sorted(TRANSIENT_BATCH_ERROR_CLASSES)),
        "BATCH_MANUAL_REVIEW_ERROR_CLASSES": tuple(sorted(MANUAL_REVIEW_BATCH_ERROR_CLASSES)),
        "BATCH_IDENTITY_REVIEW_ERROR_CLASSES": (
            "AmbiguousMovieIdentity", "MissingMovieIdentity", "MovieIdentityUnresolved",
        ),
        "AUTO_BATCH_MAX_ATTEMPTS": 5,
    }
    exec(compile(ast.Module(body=body, type_ignores=[]), "main.py", "exec"), namespace)
    return namespace, connection


def _load_failure_checkpoint():
    tree = ast.parse((ROOT / "main.py").read_text(encoding="utf-8"))
    body = [
        node for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name == "_mark_superbatch_item_failed"
    ]
    captured = {}
    current = [None] * 19
    current[12] = "pending"
    current[14] = 0
    current[18] = None

    async def run_async(function, *args, **kwargs):
        return function(*args, **kwargs)

    def update(_item_id, **fields):
        captured.update(fields)

    namespace = {
        "asyncio": asyncio,
        "logger": logging.getLogger("test_batch_reliability"),
        "run_async": run_async,
        "_batch_item_fetch": lambda _item_id: current,
        "_batch_item_update": update,
        "is_batch_error_retryable": is_batch_error_retryable,
        "_batch_retry_after": lambda attempts: f"retry-after-{attempts}",
    }
    exec(compile(
        ast.Module(body=body, type_ignores=[]), "main.py", "exec",
        flags=__future__.annotations.compiler_flag,
    ), namespace)
    return namespace["_mark_superbatch_item_failed"], current, captured


def test_recovery_queries_bind_the_retry_allowlist_and_have_matching_placeholders():
    namespace, connection = _load_db_batch_functions()

    namespace["_batch_job_snapshot"]("batch-1", 42)
    assert connection.last_cursor.query.count("%s") == len(connection.last_cursor.params)

    namespace["_batch_failure_groups_fetch"]("batch-1", 42)
    assert connection.last_cursor.query.count("%s") == len(connection.last_cursor.params)

    namespace["_batch_items_retry_due"]("batch-1")
    query = connection.last_cursor.query
    params = connection.last_cursor.params
    assert query.count("%s") == len(params)
    assert list(sorted(TRANSIENT_BATCH_ERROR_CLASSES)) in params
    assert list(sorted(MANUAL_REVIEW_BATCH_ERROR_CLASSES)) in params
    assert "attempts < %s" in query

    namespace["_batch_recovery_jobs_fetch"](20)
    query = connection.last_cursor.query
    params = connection.last_cursor.params
    assert query.count("%s") == len(params)
    assert query.count("ANY(%s)") == 4
    assert len(params) == 7


def test_preclaim_movie_failure_is_counted_and_gets_automatic_backoff():
    checkpoint, current, captured = _load_failure_checkpoint()
    transient_error = type("MetadataProviderTransientError", (Exception,), {})

    asyncio.run(checkpoint(7, transient_error("provider busy"), "metadata_lookup"))

    assert captured["state"] == "failed"
    assert captured["attempts"] == 1
    assert captured["retry_after_at"] == "retry-after-1"
    assert captured["error_class"] == "MetadataProviderTransientError"


def test_ambiguous_identity_is_held_without_automatic_retry():
    checkpoint, _current, captured = _load_failure_checkpoint()
    ambiguous_error = type("AmbiguousMovieIdentity", (Exception,), {})

    asyncio.run(checkpoint(7, ambiguous_error("conflicting title"), "identity_reconciliation"))

    assert captured["state"] == "failed"
    assert captured["error_class"] == "AmbiguousMovieIdentity"
    assert captured["retry_after_at"] is None


def test_inflight_telegram_copy_stays_held_to_avoid_duplicate_forward():
    checkpoint, current, captured = _load_failure_checkpoint()
    current[18] = -100123
    timeout_error = TimeoutError("copy response timed out")

    asyncio.run(checkpoint(7, timeout_error, "storage_copying"))

    assert captured["state"] == "unrecoverable"
    assert captured["error_class"] == "StorageCopyOutcomeUnknown"
    assert captured["retry_after_at"] is None
