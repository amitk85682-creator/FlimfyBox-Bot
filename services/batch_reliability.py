"""Retry policy for durable batch ingestion.

Only transient infrastructure failures retry indefinitely. Identity ambiguity
and storage outcomes that could create duplicate files require explicit review.
"""

TRANSIENT_BATCH_ERROR_CLASSES = frozenset({
    "MetadataProviderTransientError",
    "TimeoutError",
    "Timeout",
    "TimedOut",
    "NetworkError",
    "RetryAfter",
    "ConnectionError",
    "ConnectionResetError",
    "ConnectionAbortedError",
    "BrokenPipeError",
    "ReadTimeout",
    "ConnectTimeout",
    "ClientError",
    "ServerTimeoutError",
    "OperationalError",
    "InterfaceError",
    "DeadlockDetected",
    "SerializationFailure",
    "ConnectionException",
    "QueryCanceled",
})

MANUAL_REVIEW_BATCH_ERROR_CLASSES = frozenset({
    "AmbiguousMovieIdentity",
    "MissingMovieIdentity",
    "MovieIdentityUnresolved",
    "MetadataProviderConfigurationError",
    "StorageCopyOutcomeUnknown",
    "PartialStorageCopyOutcomeUnknown",
    "UnsupportedMedia",
    "QualityDowngrade",
    "NoStorageChannels",
})


def is_batch_error_retryable(error_class, attempts, max_attempts=5):
    """Decide retryability consistently for the worker and batch reports."""
    name = str(error_class or "UnknownError")
    if name in TRANSIENT_BATCH_ERROR_CLASSES:
        return True
    if name in MANUAL_REVIEW_BATCH_ERROR_CLASSES:
        return False
    try:
        count = max(0, int(attempts or 0))
        limit = max(1, int(max_attempts))
    except (TypeError, ValueError):
        return False
    return count < limit


def batch_retry_backoff_seconds(attempts, *, base_seconds=30, max_seconds=900):
    """Exponential retry delay capped at fifteen minutes, safe for huge counts."""
    try:
        count = max(1, int(attempts or 1))
    except (TypeError, ValueError):
        count = 1
    exponent = min(count - 1, 5)
    return min(max_seconds, base_seconds * (2 ** exponent))
