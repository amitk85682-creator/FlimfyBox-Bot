"""
Military-Grade Distributed Inbox/Storage Channel + PostgreSQL Queue Engine.

Designed for multi-bot Telegram deployments sharing one repository and one
PostgreSQL database (e.g. 4 Render bots with independent TELEGRAM_BOT_TOKENs):
  - Passive `channel_post` ingestion with idempotent UNIQUE(inbox_chat_id, inbox_message_id)
  - Zero-hop storage optimization when an Inbox channel is also in STORAGE_CHANNELS
  - Adaptive title-group debounce so multi-quality uploads coalesce into one post
  - Distributed PostgreSQL group & post locks (`channel_ingest_locks`) + `FOR UPDATE SKIP LOCKED`
  - Fenced `lease_token` checkpoints so zombie workers cannot corrupt resumed work
  - Crash-proof stage checkpoints (`movie_id`, partial `storage_map`, `stage`)
  - FloodWait-aware retry scheduling, exponential backoff, and Dead-Letter Queue (DLQ)
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from services.batch18_automation import is_batch18_song_junk
from services.batch18_metadata import reconcile_batch18_identity

logger = logging.getLogger(__name__)

PAUSE_LOCK_KEY = "system:ingest_paused"
VALID_MODES = ("normal", "adult", "explicit")
TERMINAL_STATES = ("completed", "duplicate", "downgrade_blocked", "skipped_junk", "dead_letter", "cancelled")
VALID_RETRY_SCOPES = ("metadata", "storage", "publish", "ambiguous")

_PERMANENT_SKIP_ERROR_CLASSES = (
    "UnsupportedMedia",
    "Forbidden",
    "ChatNotFound",
    "ChatMigrated",
    "Unauthorized",
    "AmbiguousMovieIdentity",
    "StorageCopyOutcomeUnknown",
    "StorageCopyCheckpointFailed",
)

_NORMAL_CLEAN_RE = re.compile(
    r"(?i)\b("
    r"480p|540p|720p|1080p|1440p|2160p|4k|uhd|hd|fhd|sd|"
    r"web[\s.\-_]?dl|web[\s.\-_]?rip|hdrip|bluray|blu[\s.\-_]?ray|brrip|dvdrip|hdts|hdcam|camrip|predvd|cam|ts|"
    r"x264|x265|h\.?264|h\.?265|hevc|10bit|8bit|aac|ddp?5\.?1|dd5\.?1|ac3|atmos|esub|esubs|msub|msubs|hc|"
    r"dual[\s.\-_]?audio|multi[\s.\-_]?audio|hindi|english|tamil|telugu|malayalam|kannada|punjabi|bengali|marathi|japanese|korean|org|dubbed|subbed|"
    r"uncut|unrated|extended|directors?[\s.\-_]?cut|remastered|imax|proper|repack|nf|amzn|dsnp|zee5|jiocinema|sonyliv|hotstar|"
    r"complete|full[\s.\-_]?movie|mkv|mp4|avi|mov|webm|zip|rar"
    r")\b"
)
_SEASON_EP_RE = re.compile(r"(?i)\b(?:s\d{1,2}\s*e\d{1,3}|s\d{1,2}|season\s*\d{1,2}|ep(?:isode)?\s*\d{1,3}|vol(?:ume)?\s*\d{1,2})\b.*$")
_HANDLE_OR_URL_RE = re.compile(
    r"(?i)(?:https?://\S+|https?\s*:\s*t\s+me\s+\S+|t\.me/\S+|(?<![a-z])t\s+me\s+\S+|@[a-z0-9]+(?:\s|$|(?=[_\-.])))"
)
_PROMO_SPAM_TAIL_RE = re.compile(
    r"(?i)\b(?:join\s+(?:adult|our|backup|main|new)?\s*channel|click\s+here|subscribe\s+now|backup\s+(?:mp4|mkv|channel|link)|unrated\s+clubs)\b.*$"
)


def _strip_promo_and_urls(text: str) -> str:
    s = str(text or "")
    s = _HANDLE_OR_URL_RE.sub(" ", s)
    s = _PROMO_SPAM_TAIL_RE.sub(" ", s)
    s = re.sub(r"\b(?:https?|www)\b", " ", s, flags=re.IGNORECASE)
    return re.sub(r"\s+", " ", s).strip(" -_.:|")
_PIRACY_SITE_PREFIX_RE = re.compile(
    r"(?i)^[\s\[(\-_.:|]*(?:www\.)?(?:"
    r"filmy4wap|filmy4web|filmyzilla|filmywap|vegamovies|vegamovie|hdhub4u|hub4u|katmoviehd|ssrmovies|"
    r"pagalworld|pagalmovies|9xmovies|9xflix|bolly4u|bollyflix|skymovieshd|skymovie|mkvcinemas|downloadhub|worldfree4u|"
    r"123mkv|tamilrockers|movierulz|jiorockers|desiremovies|khatrimaza|okkhatrimaza|"
    r"extramovies|extramovie|moviesflix|themoviesflix|hdmovie2|hdmovie99|movies4u|uhdmovies|olamovies|"
    r"moviesmod|dotmovies|topmovies|allmovieshub|moviesdrive|moviesleech|mp4moviez|fzmovies|"
    r"otthdflix|hdflix|cinefry|ibomma|bappam|"
    r"cinevood|mkvking|psa|yify|yts|rarbg|pahe|toonworld4all|animesalt"
    r")(?:\s*[.\-]?\s*(?:xyz|com|in|net|org|fun|lol|vip|site|club|icu|pro|live|cc|to|me|tv|co|info))*(?=[\s._\-:|\]\)]|$)[\s._\-:|\]\)]*"
)
_YEAR_RE = re.compile(r"\b(19\d{2}|20\d{2})\b")
_SIZE_RE = re.compile(r"(?i)\b\d+(?:\.\d+)?\s*(?:gb|mb|kb)\b")
_EXT_RE = re.compile(r"(?i)\.(?:mkv|mp4|avi|mov|wmv|flv|webm|m4v|ts|mpeg|mpg)$")


def normalize_channel_id(raw: Any) -> Optional[int]:
    """Parse a Telegram channel ID string/int into a canonical negative integer when numeric."""
    if raw is None:
        return None
    text = str(raw).strip().strip('"').strip("'").strip()
    if not text or text.startswith("@"):
        return None
    try:
        value = int(text)
    except (TypeError, ValueError):
        return None
    digits = str(abs(value))
    if value > 0 and len(digits) >= 9:
        return int(f"-100{digits}")
    return value


def channel_id_variants(chat_id: Optional[int]) -> Set[int]:
    """Return canonical and raw -100 variants for reliable channel matching."""
    if chat_id is None:
        return set()
    try:
        cid = int(chat_id)
    except (TypeError, ValueError):
        return set()
    variants = {cid}
    s = str(cid)
    digits = str(abs(cid))
    if not s.startswith("-100") and len(digits) >= 9:
        variants.add(int(f"-100{digits}"))
    elif s.startswith("-100"):
        bare = s[4:]
        if bare.isdigit():
            variants.add(-int(bare))
    return variants


def parse_channel_id_set(*raw_values: Any) -> Set[int]:
    """Parse one or more comma/space/newline separated env vars into canonical channel IDs."""
    result: Set[int] = set()
    for raw in raw_values:
        if not raw:
            continue
        for token in re.split(r"[\s,;]+", str(raw).strip()):
            cid = normalize_channel_id(token)
            if cid is not None:
                result.add(cid)
    return result


def resolve_inbox_mode(
    chat_id: Optional[int],
    normal_ids: Iterable[int],
    adult_ids: Iterable[int],
    *,
    normal_archive_ids: Iterable[int] = (),
    adult_archive_ids: Iterable[int] = (),
    explicit_ids: Iterable[int] = (),
) -> Optional[str]:
    """Determine whether an incoming Telegram channel post belongs to normal, adult (Unrated OTT), or explicit inbox."""
    if chat_id is None:
        return None
    incoming_variants = channel_id_variants(chat_id)

    explicit_variants: Set[int] = set()
    for cid in list(explicit_ids):
        explicit_variants.update(channel_id_variants(cid))
    if incoming_variants & explicit_variants:
        return "explicit"

    adult_variants: Set[int] = set()
    for cid in list(adult_ids) + list(adult_archive_ids):
        adult_variants.update(channel_id_variants(cid))
    if incoming_variants & adult_variants:
        return "adult"

    normal_variants: Set[int] = set()
    for cid in list(normal_ids) + list(normal_archive_ids):
        normal_variants.update(channel_id_variants(cid))
    if incoming_variants & normal_variants:
        return "normal"
    return None


def should_auto_post_inbox(
    chat_id: Optional[int],
    mode: str,
    *,
    normal_ids: Iterable[int] = (),
    normal_archive_ids: Iterable[int] = (),
    adult_ids: Iterable[int] = (),
    adult_archive_ids: Iterable[int] = (),
) -> bool:
    """
    Decide whether a file ingested from `chat_id` is eligible for public broadcast posting.

    Safety-first rules:
      - `explicit` inbox items are NEVER auto-posted to regular public channels.
      - Any channel listed in `*_archive_ids` is ALWAYS silent (DB + Storage only, NO public post),
        even if accidentally also listed in active inbox env vars.
      - When active inbox channel IDs are configured for `mode`, ONLY files originating from
        those active inbox channels are auto-posted.
    """
    if mode == "explicit":
        return False
    if chat_id is None:
        return True
    incoming_variants = channel_id_variants(chat_id)
    if not incoming_variants:
        return True

    def _expand(cids: Iterable[int]) -> Set[int]:
        out: Set[int] = set()
        for cid in cids or ():
            out.update(channel_id_variants(cid))
        return out

    if mode == "adult":
        archive_vars = _expand(adult_archive_ids)
        active_vars = _expand(adult_ids)
    else:
        archive_vars = _expand(normal_archive_ids)
        active_vars = _expand(normal_ids)

    if incoming_variants & archive_vars:
        return False
    if active_vars:
        return bool(incoming_variants & active_vars)
    if archive_vars:
        return False
    return True


def parse_worker_modes(raw_modes: Optional[str]) -> Tuple[str, ...]:
    """Parse INGEST_WORKER_MODES env var into a safe tuple of ('normal', 'adult', 'explicit')."""
    if not raw_modes:
        return VALID_MODES
    chosen: List[str] = []
    for token in re.split(r"[\s,;]+", str(raw_modes).strip().lower()):
        if token in VALID_MODES and token not in chosen:
            chosen.append(token)
    return tuple(chosen) if chosen else VALID_MODES


def seed_zero_hop_storage_map(
    inbox_chat_id: int,
    inbox_message_id: int,
    storage_channels: Sequence[int],
    existing_map: Optional[Dict[str, Any]] = None,
) -> Tuple[Dict[str, int], List[int], bool]:
    """
    Zero-hop storage optimization + crash-safe resume calculator.

    If `inbox_chat_id` is already one of `storage_channels`, pre-populate
    `storage_map[str(channel_id)] = inbox_message_id` so the bot never wastes a
    Telegram copy_message() call copying a file back into the same channel.
    Also preserves any channels already present in `existing_map` from before a crash.
    """
    seeded: Dict[str, int] = {}
    if isinstance(existing_map, str):
        try:
            existing_map = json.loads(existing_map)
        except Exception:
            existing_map = {}
    if isinstance(existing_map, dict):
        for k, v in existing_map.items():
            if v is not None:
                try:
                    seeded[str(k)] = int(v)
                except (TypeError, ValueError):
                    pass

    inbox_variants = channel_id_variants(inbox_chat_id)
    zero_hop_used = False
    missing: List[int] = []

    for target_chat in storage_channels:
        target_key = str(target_chat)
        if target_key in seeded:
            continue
        if channel_id_variants(target_chat) & inbox_variants:
            seeded[target_key] = int(inbox_message_id)
            zero_hop_used = True
            continue
        missing.append(int(target_chat))

    return seeded, missing, zero_hop_used


def is_ingest_junk_file(mode: str, file_name: str, caption: str = "", mime_type: str = "") -> bool:
    """Reject audio-only tracks, music videos, trailers, and promotional spam."""
    mime = (mime_type or "").lower()
    if mime.startswith("audio/"):
        return True
    return is_batch18_song_junk(file_name or "", caption or "")


def _clean_normal_title_and_year(raw_text: str) -> Tuple[str, str]:
    text = str(raw_text or "").strip()
    if not text:
        return "", ""
    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    candidates = lines[:5] if lines else [text]
    best_title = ""
    best_year = ""
    for candidate in candidates:
        cleaned = _strip_promo_and_urls(candidate)
        cleaned = _EXT_RE.sub("", cleaned)
        cleaned = re.sub(r"[\[\](){}|•✦★🎬🔥🔞📦👉]+", " ", cleaned)
        cleaned = re.sub(r"[._]+", " ", cleaned).strip()
        cleaned = _PIRACY_SITE_PREFIX_RE.sub("", cleaned).strip()
        cleaned = _SIZE_RE.sub(" ", cleaned)

        year = ""
        year_matches = _YEAR_RE.findall(cleaned)
        if year_matches:
            year = year_matches[0]
            if not best_year:
                best_year = year
            cleaned = cleaned.split(year, 1)[0]

        cleaned = _SEASON_EP_RE.sub("", cleaned)
        cleaned = _NORMAL_CLEAN_RE.sub(" ", cleaned)
        cleaned = re.sub(r"[\-:–—]+$", "", cleaned)
        cleaned = re.sub(r"\s+", " ", cleaned).strip(" -_.")
        if len(cleaned) >= 2 and not best_title:
            best_title = cleaned
            if year:
                best_year = year
            break
    return best_title, best_year


def compute_ingest_group_identity(
    mode: str,
    file_name: str,
    caption: str = "",
    forward_title: str = "",
    fallback_id: str = "",
) -> Dict[str, str]:
    """Compute a stable deterministic (group_key, title, year) for queue coalescing."""
    if mode == "explicit":
        from services.adult_catalog import parse_explicit_video_metadata

        parsed = parse_explicit_video_metadata(
            caption=caption or "",
            file_name=file_name or "",
        )
        title = _strip_promo_and_urls((parsed.get("title") or "").strip()) or _strip_promo_and_urls(file_name or "") or "Explicit Video"
        title = title[:120]
        # Never coalesce unrelated explicit clips into one movie group.
        key = f"explicit:{fallback_id or uuid.uuid4().hex[:10]}"
        return {"group_key": key[:160], "title": title[:120], "year": ""}

    if mode == "adult":
        reconciled = reconcile_batch18_identity(
            caption_raw=caption or "",
            filename_raw=file_name or "",
            forward_title=forward_title or "",
        )
        title = _strip_promo_and_urls((reconciled.get("title") or "").strip())
        year = str(reconciled.get("year") or "").strip()
        jav_code = str(reconciled.get("jav_code") or "").strip().upper()
        norm = re.sub(r"[^a-z0-9]+", "", title.lower())
        if jav_code:
            key = f"jav:{jav_code.lower()}"
        elif norm:
            key = f"{norm}::{year}" if year else norm
        else:
            key = f"item:{fallback_id or uuid.uuid4().hex[:10]}"
        return {"group_key": key[:160], "title": title or (file_name or "Untitled")[:120], "year": year}

    # Normal movies / series / anime
    fn_title, fn_year = _clean_normal_title_and_year(file_name)
    cap_title, cap_year = _clean_normal_title_and_year(caption)
    title = fn_title if len(fn_title) >= 2 else cap_title
    if not title:
        title = cap_title or fn_title
    year = fn_year or cap_year
    norm = re.sub(r"[^a-z0-9]+", "", (title or "").lower())
    if norm:
        key = f"{norm}::{year}" if year else norm
    else:
        key = f"item:{fallback_id or uuid.uuid4().hex[:10]}"
    return {"group_key": key[:160], "title": title or (file_name or "Untitled")[:120], "year": year}


def compute_ingest_retry_delay(
    attempts: int,
    retry_after: Optional[float] = None,
    *,
    jitter_ratio: float = 0.0,
) -> float:
    """FloodWait-aware exponential backoff for failed queue items with optional bounded jitter."""
    if retry_after is not None:
        try:
            wait = float(retry_after)
            if wait > 0:
                return min(max(wait + 2.0, 5.0), 900.0)
        except (TypeError, ValueError):
            pass
    schedule = (30.0, 120.0, 300.0, 900.0, 1800.0)
    idx = max(0, min(int(attempts) - 1, len(schedule) - 1))
    base = schedule[idx]
    if jitter_ratio and jitter_ratio > 0:
        span = base * min(float(jitter_ratio), 0.35)
        return round(min(max(base + random.uniform(-span, span), 5.0), 3600.0), 2)
    return base


def compute_metadata_retry_delay(
    metadata_attempts: int,
    retry_after: Optional[float] = None,
    *,
    jitter_ratio: float = 0.15,
) -> float:
    """Bounded exponential backoff with jitter for metadata/provider retries to avoid hot loops."""
    if retry_after is not None:
        try:
            wait = float(retry_after)
            if wait > 0:
                return min(max(wait + 5.0, 30.0), 3600.0)
        except (TypeError, ValueError):
            pass
    schedule = (60.0, 180.0, 600.0, 1800.0, 3600.0)
    idx = max(0, min(max(int(metadata_attempts), 1) - 1, len(schedule) - 1))
    base = schedule[idx]
    if jitter_ratio and jitter_ratio > 0:
        span = base * min(float(jitter_ratio), 0.30)
        return round(min(max(base + random.uniform(-span, span), 30.0), 3600.0), 2)
    return base


def mask_file_unique_id(file_unique_id: Optional[str]) -> str:
    """Return a short masked identifier safe for structured production logs."""
    raw = str(file_unique_id or "").strip()
    if not raw:
        return "-"
    if len(raw) <= 8:
        return raw[:4] + "..."
    return f"{raw[:6]}...{raw[-2:]}"


def is_provider_quota_or_outage_error(exc: BaseException) -> bool:
    """Detect provider quota exhaustion / auth failure / upstream outage errors."""
    cls_lower = type(exc).__name__.lower()
    msg_lower = str(exc or "").lower()
    if any(
        tok in cls_lower
        for tok in ("resourceexhausted", "quota", "ratelimit", "toomanyrequests", "timeout", "connection")
    ):
        return True
    if any(
        tok in msg_lower
        for tok in (
            "quota",
            "resourceexhausted",
            "rate limit",
            "429",
            "credentials rejected",
            "invalid api key",
            "status=401",
            "status=403",
            "status=500",
            "status=502",
            "status=503",
            "status=504",
            "timed out",
            "temporarily unavailable",
        )
    ):
        return True
    return False


def compute_storage_statuses(
    storage_map: Optional[Dict[str, Any]],
    storage_channels: Sequence[int],
    *,
    failed_channels: Sequence[Tuple[int, BaseException, Optional[float]]] = (),
    review_required_chat: Optional[int] = None,
) -> Tuple[str, str, str]:
    """
    Deterministically compute (storage_status, main_storage_status, backup_storage_status)
    from confirmed `storage_map`, configured `storage_channels`, and any channel failures.
    Never downgrades a confirmed Main DB or Backup DB copy.
    """
    smap = {str(k): v for k, v in (storage_map or {}).items() if v is not None}
    channels = [int(c) for c in (storage_channels or [])]

    if not channels:
        return ("fully_archived", "saved", "not_configured")

    primary = channels[0]
    backups = channels[1:]
    failed_by_chat: Dict[int, BaseException] = {int(c): e for c, e, _ in (failed_channels or [])}

    main_saved = str(primary) in smap
    backups_saved_count = sum(1 for cid in backups if str(cid) in smap)
    all_backups_saved = bool(backups) and backups_saved_count == len(backups)

    if review_required_chat is not None:
        rev_cid = int(review_required_chat)
        main_st = "saved" if main_saved else ("review_required" if rev_cid == primary else "pending")
        if not backups:
            backup_st = "not_configured"
        elif all_backups_saved:
            backup_st = "saved"
        elif rev_cid in backups:
            backup_st = "review_required"
        elif backups_saved_count > 0:
            backup_st = "saved"
        else:
            backup_st = "pending"
        return ("storage_review_required", main_st, backup_st)

    # Main DB status
    if main_saved:
        main_st = "saved"
    elif primary in failed_by_chat:
        main_st = "failed" if is_permanent_ingest_error(failed_by_chat[primary]) else "retry"
    else:
        main_st = "pending"

    # Backup DB status
    if not backups:
        backup_st = "not_configured"
    elif all_backups_saved:
        backup_st = "saved"
    else:
        backup_errs = [failed_by_chat[cid] for cid in backups if cid in failed_by_chat and str(cid) not in smap]
        if backups_saved_count > 0 and not backup_errs:
            backup_st = "saved"
        elif backup_errs and all(is_permanent_ingest_error(e) for e in backup_errs):
            backup_st = "failed"
        elif backup_errs:
            backup_st = "retry"
        else:
            backup_st = "pending"

    # Aggregate storage_status
    if main_saved and (not backups or all_backups_saved):
        agg = "fully_archived"
    elif main_saved:
        agg = "main_saved"
    elif backups_saved_count > 0:
        agg = "backup_saved"
    elif failed_by_chat and all(is_permanent_ingest_error(e) for e in failed_by_chat.values()):
        agg = "storage_failed"
    elif failed_by_chat:
        agg = "storage_retry"
    else:
        agg = "pending"

    return (agg, main_st, backup_st)


def emit_ingest_event(
    target_logger: logging.Logger,
    event: str,
    *,
    level: int = logging.INFO,
    item_id: Optional[int] = None,
    chat_id: Optional[int] = None,
    msg_id: Optional[int] = None,
    file_unique_id: Optional[str] = None,
    file_name: Optional[str] = None,
    group_key: Optional[str] = None,
    worker_id: Optional[str] = None,
    stage: Optional[str] = None,
    prev_state: Optional[str] = None,
    new_state: Optional[str] = None,
    attempt: Optional[int] = None,
    storage_status: Optional[str] = None,
    main_db_status: Optional[str] = None,
    backup_db_status: Optional[str] = None,
    metadata_status: Optional[str] = None,
    reason: Optional[str] = None,
) -> None:
    """Emit a structured, searchable, secret-free ChannelIngest lifecycle log event."""
    safe_fname = re.sub(r"[\r\n\t]+", " ", str(file_name or ""))[:80]
    safe_reason = re.sub(r"[\r\n\t]+", " ", str(reason or ""))[:180]
    parts = [
        f"ingest_event={event}",
        f"item_id={item_id if item_id is not None else '-'}",
        f"chat_id={chat_id if chat_id is not None else '-'}",
        f"msg_id={msg_id if msg_id is not None else '-'}",
        f"file_uid={mask_file_unique_id(file_unique_id)}",
        f"group={group_key or '-'}",
        f"worker={worker_id or '-'}",
        f"stage={stage or '-'}",
        f"prev_state={prev_state or '-'}",
        f"new_state={new_state or '-'}",
        f"attempt={attempt if attempt is not None else '-'}",
        f"storage={storage_status or '-'}",
        f"main_db={main_db_status or '-'}",
        f"backup_db={backup_db_status or '-'}",
        f"metadata={metadata_status or '-'}",
        f"file={safe_fname!r}",
    ]
    if safe_reason:
        parts.append(f"reason={safe_reason!r}")
    target_logger.log(level, " ".join(parts))


STORAGE_COPY_PENDING_PREFIX = "storage_copy_pending:"
STORAGE_REVIEW_REQUIRED_PREFIX = "storage_review_required:"


def parse_storage_review_chat(stage: Optional[str]) -> Optional[int]:
    """Extract the target storage chat_id from storage_copy_pending:<chat> or storage_review_required:<chat>."""
    raw = str(stage or "").strip()
    for prefix in (STORAGE_REVIEW_REQUIRED_PREFIX, STORAGE_COPY_PENDING_PREFIX):
        if raw.startswith(prefix):
            chat_part = raw[len(prefix):].strip()
            try:
                return int(chat_part)
            except (TypeError, ValueError):
                return None
    return None


def is_safe_floodwait_error(exc: BaseException) -> bool:
    """Return True when Telegram explicitly rejected the call with HTTP 429 RetryAfter/FloodWait."""
    if type(exc).__name__ == "RetryAfter":
        return True
    if getattr(exc, "retry_after", None) is not None:
        return True
    return False


def is_definite_not_copied_storage_error(exc: BaseException) -> bool:
    """
    Return True ONLY when the error proves Telegram did NOT perform the copy:
      - Explicit RetryAfter / FloodWait response (HTTP 429)
      - Definite permanent Telegram channel/permission/request rejection
        (Forbidden, ChatNotFound, ChatMigrated, Unauthorized, BadRequest,
        UnsupportedMedia, InvalidToken, ValueError, or explicit Telegram rejection messages)

    Returns False for TimedOut, NetworkError, ConnectionError, asyncio.TimeoutError,
    OSError, HTTP transport errors, 5xx gateway errors, and any unclassified exception.
    """
    if is_safe_floodwait_error(exc):
        return True

    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return False

    cls_name = type(exc).__name__
    cls_lower = cls_name.lower()
    if any(
        tok in cls_lower
        for tok in (
            "timedout",
            "timeout",
            "networkerror",
            "connection",
            "readerror",
            "writeerror",
            "protocolerror",
            "sslerror",
            "brokenpipe",
            "incompleteread",
            "serverdisconnected",
            "badgateway",
            "serviceunavailable",
            "gatewaytimeout",
        )
    ):
        return False

    if cls_name in (
        "Forbidden",
        "ChatNotFound",
        "ChatMigrated",
        "Unauthorized",
        "BadRequest",
        "UnsupportedMedia",
        "InvalidToken",
        "ValueError",
    ):
        return True

    msg = str(exc or "").lower()
    if any(
        tok in msg
        for tok in (
            "chat not found",
            "not enough rights",
            "have no rights",
            "chat_write_forbidden",
            "channel_private",
            "bot was kicked",
            "bot is not a member",
            "forbidden",
            "peer_id_invalid",
            "chat_admin_required",
            "invalid chat",
            "message to copy not found",
            "message_id_invalid",
            "message can't be copied",
            "bad request:",
        )
    ):
        return True

    return False


def is_ambiguous_storage_copy_error(exc: BaseException) -> bool:
    """
    Return True when a Telegram storage copy outcome is uncertain (TimedOut, NetworkError,
    ConnectionError, asyncio.TimeoutError, or any error not proven to mean Telegram did not copy).
    """
    return not is_definite_not_copied_storage_error(exc)


def is_permanent_ingest_error(exc: Exception) -> bool:
    """Identify errors where retrying will never succeed so items move to DLQ immediately."""
    name = type(exc).__name__
    msg = str(exc or "").lower()
    if name in (
        "UnsupportedMedia",
        "Forbidden",
        "ChatNotFound",
        "ChatMigrated",
        "Unauthorized",
        "AmbiguousMovieIdentity",
    ):
        return True
    if any(
        tok in msg
        for tok in (
            "message to copy not found",
            "message_id_invalid",
            "chat not found",
            "not enough rights",
            "have no rights",
            "chat_write_forbidden",
            "channel_private",
            "bot was kicked",
            "bot is not a member",
            "forbidden",
            "peer_id_invalid",
            "chat_admin_required",
            "already attached to a different movie",
            "resolve to multiple stored file rows",
        )
    ):
        return True
    return False


def format_ingest_dashboard_html(
    snapshot: Dict[str, Any],
    *,
    normal_channels: Sequence[int],
    adult_channels: Sequence[int],
    storage_channels: Sequence[int],
    normal_archive_channels: Sequence[int] = (),
    adult_archive_channels: Sequence[int] = (),
    explicit_channels: Sequence[int] = (),
    explicit_storage_channels: Sequence[int] = (),
) -> str:
    """Render an executive HTML ops report for /ingeststatus."""
    from html import escape as html_escape

    paused = bool(snapshot.get("paused"))
    counts = snapshot.get("state_counts") or {}
    storage_counts = snapshot.get("storage_counts") or {}
    metadata_counts = snapshot.get("metadata_counts") or {}
    publish_counts = snapshot.get("publish_counts") or {}
    pipeline_totals = snapshot.get("pipeline_totals") or {}
    workers = snapshot.get("workers") or []
    recent_dlq = snapshot.get("recent_dead_letters") or []

    total_enqueued = int(pipeline_totals.get("total_enqueued") or sum(int(v or 0) for v in counts.values()))
    main_archived = int(pipeline_totals.get("main_archived") or 0)
    backup_archived = int(pipeline_totals.get("backup_archived") or 0)
    fully_archived = int(
        pipeline_totals.get("fully_archived")
        or storage_counts.get("fully_archived", 0)
    )
    catalogued = int(pipeline_totals.get("catalogued") or 0)

    storage_variants: Set[int] = set()
    for cid in list(storage_channels) + list(explicit_storage_channels):
        storage_variants.update(channel_id_variants(cid))

    def _fmt_ch_list(cids: Sequence[int]) -> str:
        if not cids:
            return "<i>Not configured</i>"
        parts = []
        for cid in sorted(set(cids)):
            zero_hop = " ⚡Zero-Hop" if (channel_id_variants(cid) & storage_variants) else ""
            parts.append(f"<code>{cid}</code>{zero_hop}")
        return ", ".join(parts)

    state_icon = "⏸️ <b>PAUSED</b>" if paused else "🟢 <b>ACTIVE</b>"
    lines = [
        f"🛰️ <b>Distributed Channel Ingest Control</b> — {state_icon}",
        "",
        f"📥 <b>Normal Inbox (Auto-Post ON):</b> {_fmt_ch_list(normal_channels)}",
        f"🗄️ <b>Normal Archive Inbox (Silent / Post OFF):</b> {_fmt_ch_list(normal_archive_channels)}",
        f"🔞 <b>Unrated / 18+ OTT Inbox:</b> {_fmt_ch_list(adult_channels)}",
    ]
    if adult_archive_channels:
        lines.append(f"🗄️ <b>Unrated Archive Inbox (Silent / Post OFF):</b> {_fmt_ch_list(adult_archive_channels)}")
    lines.append(f"🔒 <b>Explicit Videos Inbox (Isolated / Silent):</b> {_fmt_ch_list(explicit_channels)}")
    if explicit_storage_channels:
        lines.append(f"🔐 <b>Explicit Storage Channels:</b> {_fmt_ch_list(explicit_storage_channels)}")
    lines.extend([
        "",
        "📊 <b>Queue Telemetry:</b>",
        (
            f"• Received/Enqueued: <b>{total_enqueued}</b> | "
            f"Pending: <b>{counts.get('pending', 0)}</b> | "
            f"Claimed: <b>{counts.get('claimed', 0)}</b> | "
            f"Retry Wait: <b>{counts.get('retry_wait', 0)}</b>"
        ),
        (
            f"• Completed: <b>{counts.get('completed', 0)}</b> | "
            f"Duplicate: <b>{counts.get('duplicate', 0)}</b> | "
            f"Downgrade Blocked: <b>{counts.get('downgrade_blocked', 0)}</b>"
        ),
        (
            f"• Junk Skipped: <b>{counts.get('skipped_junk', 0)}</b> | "
            f"Dead Letter (DLQ): <b>{counts.get('dead_letter', 0)}</b>"
        ),
        "",
        "🗄️ <b>Storage Archival (Independent of Metadata):</b>",
        (
            f"• Main DB Archived: <b>{main_archived}</b> | "
            f"Backup DB Archived: <b>{backup_archived}</b> | "
            f"Fully Archived: <b>{fully_archived}</b>"
        ),
        (
            f"• Storage Retry: <b>{storage_counts.get('storage_retry', 0)}</b> | "
            f"Storage Review: <b>{storage_counts.get('storage_review_required', 0)}</b> | "
            f"Storage Failed: <b>{storage_counts.get('storage_failed', 0)}</b>"
        ),
        "",
        "🧠 <b>Metadata, Catalogue &amp; Publishing:</b>",
        (
            f"• Catalogued: <b>{catalogued}</b> | "
            f"Metadata Pending: <b>{metadata_counts.get('pending', 0) + metadata_counts.get('retry_wait', 0)}</b> | "
            f"Review Required: <b>{metadata_counts.get('review_required', 0)}</b> | "
            f"Metadata Failed: <b>{metadata_counts.get('failed', 0)}</b>"
        ),
        (
            f"• Public Posted: <b>{publish_counts.get('posted', 0) + publish_counts.get('already_posted', 0)}</b> | "
            f"Silent Archived: <b>{publish_counts.get('skipped_archive', 0)}</b> | "
            f"Public Post Failed: <b>{publish_counts.get('failed', 0)}</b>"
        ),
        "",
        f"🤖 <b>Live Bot Fleet ({len(workers)}):</b>",
    ])
    if not workers:
        lines.append("• <i>No active worker heartbeats in last 5 min</i>")
    else:
        for w in workers[:8]:
            uname = html_escape(str(w.get("bot_username") or w.get("worker_id") or "bot"))
            st = html_escape(str(w.get("status") or "idle"))
            grp = html_escape(str(w.get("current_group") or ""))
            proc = int(w.get("processed_count") or 0)
            fail = int(w.get("failed_count") or 0)
            grp_txt = f" → <code>{grp[:35]}</code>" if grp else ""
            lines.append(f"• @{uname} [{st}] ✅{proc} ❌{fail}{grp_txt}")

    if recent_dlq:
        lines.append("")
        lines.append("🚨 <b>Recent Dead-Letters (use <code>/ingestretry &lt;id|metadata|publish&gt;</code>):</b>")
        for dlq in recent_dlq[:5]:
            title = html_escape(str(dlq.get("detected_title") or dlq.get("file_name") or "Item")[:40])
            err = html_escape(str(dlq.get("error_class") or "Error")[:30])
            detail = html_escape(str(dlq.get("error_detail") or "")[:60])
            st_badge = ""
            s_stat = str(dlq.get("storage_status") or "")
            if s_stat in ("fully_archived", "main_saved", "backup_saved"):
                st_badge = " 📦"
            lines.append(
                f"• <code>#{dlq.get('id')}</code> [{html_escape(str(dlq.get('mode')))}]{st_badge} "
                f"{title} — <code>{err}</code> {detail}"
            )

    lines.append("")
    lines.append(
        "⚙️ Commands: <code>/ingestflush</code> | <code>/ingestretry</code> | "
        "<code>/ingestreconcile</code> | <code>/ingestpause</code> | <code>/ingestresume</code>"
    )
    return "\n".join(lines)


class ChannelIngestRepository:
    """
    PostgreSQL-backed distributed queue repository.

    Uses dependency-injected `get_conn` / `close_conn` callables so it integrates
    with main.py's self-healing connection pool and stays 100% unit-testable.
    """

    def __init__(self, get_conn: Callable[[], Any], close_conn: Callable[[Any], None]):
        self._get_conn = get_conn
        self._close_conn = close_conn

    def enqueue_channel_file_result(
        self,
        *,
        mode: str,
        inbox_chat_id: int,
        inbox_message_id: int,
        media_type: str,
        file_unique_id: Optional[str],
        file_id: Optional[str],
        file_name: str,
        file_size: int,
        caption: str,
        forward_title: str,
        group_key: str,
        detected_title: str,
        detected_year: str,
        ingested_by_bot: str = "",
        initial_state: str = "pending",
        initial_stage: str = "queued",
        error_detail: Optional[str] = None,
    ) -> Tuple[str, Optional[int]]:
        """
        Idempotently enqueue a channel file with an explicit status code:
          - ("inserted", id): new pending/skipped_junk row committed
          - ("duplicate", id): duplicate file_unique_id audited and committed
          - ("conflict", None): (inbox_chat_id, inbox_message_id) already ingested by another bot
          - ("error", None): DB unavailable or SQL failure (caller should retry / alert)
        """
        conn = self._get_conn()
        if not conn:
            return ("error", None)
        try:
            state = initial_state
            stage = initial_stage
            completed_now = state in TERMINAL_STATES
            with conn.cursor() as cur:
                if state == "pending" and file_unique_id:
                    cur.execute(
                        """
                        SELECT q.id FROM channel_ingest_queue q
                        WHERE q.file_unique_id = %s
                          AND (
                              q.state IN ('pending', 'claimed', 'retry_wait')
                              OR (
                                  q.state = 'completed'
                                  AND (
                                      q.mode = 'explicit'
                                      OR (
                                          q.movie_file_id IS NOT NULL
                                          AND EXISTS (
                                              SELECT 1 FROM movie_files mf WHERE mf.id = q.movie_file_id
                                          )
                                      )
                                  )
                              )
                          )
                        LIMIT 1
                        """,
                        (file_unique_id,),
                    )
                    if cur.fetchone() is not None:
                        state = "duplicate"
                        stage = "completed"
                        completed_now = True

                cur.execute(
                    """
                    INSERT INTO channel_ingest_queue (
                        mode, inbox_chat_id, inbox_message_id, media_type,
                        file_unique_id, file_id, file_name, file_size,
                        caption, forward_title, group_key, detected_title, detected_year,
                        state, stage, ingested_by_bot, error_detail, completed_at
                    )
                    VALUES (
                        %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        %s, %s, %s, %s, %s,
                        %s, %s, %s, %s,
                        CASE WHEN %s THEN CURRENT_TIMESTAMP ELSE NULL END
                    )
                    ON CONFLICT (inbox_chat_id, inbox_message_id) DO NOTHING
                    RETURNING id
                    """,
                    (
                        mode,
                        int(inbox_chat_id),
                        int(inbox_message_id),
                        media_type or "document",
                        file_unique_id,
                        file_id,
                        (file_name or "")[:500],
                        int(file_size or 0),
                        (caption or "")[:4000],
                        (forward_title or "")[:300],
                        (group_key or "")[:160],
                        (detected_title or "")[:300],
                        (detected_year or "")[:16],
                        state,
                        stage,
                        (ingested_by_bot or "")[:120],
                        (error_detail or None),
                        completed_now,
                    ),
                )
                row = cur.fetchone()
            conn.commit()
            if row is None:
                return ("conflict", None)
            row_id = int(row[0])
            return ("duplicate", row_id) if state == "duplicate" else ("inserted", row_id)
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest enqueue failed: %s", exc)
            return ("error", None)
        finally:
            self._close_conn(conn)

    def enqueue_channel_file(self, **kwargs: Any) -> Optional[int]:
        """Idempotently enqueue a channel file. Returns new row id or None on conflict/error."""
        status, row_id = self.enqueue_channel_file_result(**kwargs)
        return row_id if status in ("inserted", "duplicate") else None

    def is_paused(self) -> bool:
        """
        Fail-closed pause check: if the database is unreachable or errors while
        verifying the pause sentinel, treat the queue as paused rather than bypassing pause.
        """
        conn = self._get_conn()
        if not conn:
            logger.warning("channel_ingest is_paused check failed-closed: DB connection unavailable")
            return True
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM channel_ingest_locks WHERE lock_key = %s AND expires_at > CURRENT_TIMESTAMP",
                    (PAUSE_LOCK_KEY,),
                )
                return cur.fetchone() is not None
        except Exception as exc:
            logger.warning("channel_ingest is_paused check failed-closed: %s", exc)
            return True
        finally:
            self._close_conn(conn)

    def set_paused(self, paused: bool, owner_id: str) -> bool:
        conn = self._get_conn()
        if not conn:
            return False
        try:
            with conn.cursor() as cur:
                if paused:
                    cur.execute(
                        """
                        INSERT INTO channel_ingest_locks (lock_key, owner_id, lease_token, expires_at)
                        VALUES (%s, %s, %s, CURRENT_TIMESTAMP + INTERVAL '365 days')
                        ON CONFLICT (lock_key) DO UPDATE
                            SET owner_id = EXCLUDED.owner_id,
                                lease_token = EXCLUDED.lease_token,
                                acquired_at = CURRENT_TIMESTAMP,
                                expires_at = EXCLUDED.expires_at
                        """,
                        (PAUSE_LOCK_KEY, owner_id, uuid.uuid4().hex),
                    )
                else:
                    cur.execute("DELETE FROM channel_ingest_locks WHERE lock_key = %s", (PAUSE_LOCK_KEY,))
            conn.commit()
            return True
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest set_paused failed: %s", exc)
            return False
        finally:
            self._close_conn(conn)

    def reclaim_expired_leases(self) -> int:
        """
        Rescue work from dead/restarted bots without losing already-checkpointed
        `movie_id` or `storage_map` progress.
        """
        conn = self._get_conn()
        if not conn:
            return 0
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM channel_ingest_locks
                    WHERE expires_at <= CURRENT_TIMESTAMP
                      AND lock_key <> %s
                    """,
                    (PAUSE_LOCK_KEY,),
                )
                cur.execute(
                    """
                    UPDATE channel_ingest_queue
                    SET state = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                              OR COALESCE(stage, '') LIKE 'storage_review_required:%'
                                THEN 'dead_letter'
                            WHEN attempts >= max_attempts THEN 'dead_letter'
                            ELSE 'pending'
                        END,
                        stage = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                                THEN 'storage_review_required:' || SUBSTRING(stage FROM LENGTH('storage_copy_pending:') + 1)
                            ELSE stage
                        END,
                        storage_status = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                              OR COALESCE(stage, '') LIKE 'storage_review_required:%'
                                THEN 'storage_review_required'
                            ELSE storage_status
                        END,
                        leased_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        next_retry_at = CURRENT_TIMESTAMP,
                        error_class = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                                THEN 'StorageCopyCheckpointFailed'
                            WHEN COALESCE(stage, '') LIKE 'storage_review_required:%'
                                THEN COALESCE(error_class, 'StorageCopyCheckpointFailed')
                            WHEN attempts >= max_attempts THEN COALESCE(error_class, 'LeaseExpiredMaxAttempts')
                            ELSE 'LeaseReclaimed'
                        END,
                        error_detail = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                                THEN 'Telegram copy may have succeeded before storage_map checkpoint failed; verify storage channel before retrying'
                            WHEN COALESCE(stage, '') LIKE 'storage_review_required:%'
                                THEN COALESCE(error_detail, 'Telegram copy outcome uncertain; verify storage channel before retrying')
                            WHEN attempts >= max_attempts THEN COALESCE(error_detail, 'Worker crashed repeatedly before completion')
                            ELSE 'Reclaimed after worker lease expired; resuming from last checkpoint'
                        END,
                        completed_at = CASE
                            WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                              OR COALESCE(stage, '') LIKE 'storage_review_required:%'
                                THEN CURRENT_TIMESTAMP
                            ELSE completed_at
                        END,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE state = 'claimed'
                      AND lease_expires_at <= CURRENT_TIMESTAMP
                    RETURNING id
                    """
                )
                reclaimed = len(cur.fetchall() or [])
            conn.commit()
            return reclaimed
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest reclaim_expired_leases failed: %s", exc)
            return 0
        finally:
            self._close_conn(conn)

    def claim_next_ready_group(
        self,
        *,
        worker_id: str,
        modes: Sequence[str] = VALID_MODES,
        debounce_seconds: int = 90,
        max_group_wait_seconds: int = 600,
        max_group_size: int = 25,
        lease_seconds: int = 180,
    ) -> Optional[Dict[str, Any]]:
        """
        Atomically acquire a distributed title-group lock and claim all ready items
        for that `(mode, group_key)` using `FOR UPDATE SKIP LOCKED`.
        """
        valid_modes = [m for m in modes if m in VALID_MODES]
        if not valid_modes:
            return None

        conn = self._get_conn()
        if not conn:
            return None
        try:
            lease_token = uuid.uuid4().hex
            with conn.cursor() as cur:
                # 1. Respect global pause sentinel
                cur.execute(
                    "SELECT 1 FROM channel_ingest_locks WHERE lock_key = %s AND expires_at > CURRENT_TIMESTAMP",
                    (PAUSE_LOCK_KEY,),
                )
                if cur.fetchone() is not None:
                    conn.rollback()
                    return None

                # 2. Pick the oldest ready & unlocked title group satisfying debounce rules
                cur.execute(
                    """
                    SELECT q.mode, q.group_key
                    FROM channel_ingest_queue q
                    WHERE q.mode = ANY(%s)
                      AND q.state IN ('pending', 'retry_wait')
                      AND COALESCE(q.stage, '') NOT LIKE 'storage_copy_pending:%%'
                      AND COALESCE(q.stage, '') NOT LIKE 'storage_review_required:%%'
                      AND q.next_retry_at <= CURRENT_TIMESTAMP
                      AND NOT EXISTS (
                          SELECT 1 FROM channel_ingest_locks l
                          WHERE l.lock_key = ('group:' || q.mode || ':' || q.group_key)
                            AND l.expires_at > CURRENT_TIMESTAMP
                      )
                    GROUP BY q.mode, q.group_key
                    HAVING MAX(q.created_at) <= CURRENT_TIMESTAMP - make_interval(secs => %s)
                        OR MIN(q.created_at) <= CURRENT_TIMESTAMP - make_interval(secs => %s)
                        OR COUNT(*) >= %s
                        OR BOOL_OR(q.state = 'retry_wait')
                        OR BOOL_OR(q.next_retry_at <= q.created_at - INTERVAL '1 second')
                    ORDER BY BOOL_OR(q.state = 'pending') DESC, MIN(q.created_at) ASC, MIN(q.next_retry_at) ASC
                    LIMIT 1
                    """,
                    (
                        valid_modes,
                        int(max(0, debounce_seconds)),
                        int(max(1, max_group_wait_seconds)),
                        int(max(1, max_group_size)),
                    ),
                )
                group_row = cur.fetchone()
                if not group_row:
                    conn.rollback()
                    return None

                mode, group_key = group_row[0], group_row[1]
                lock_key = f"group:{mode}:{group_key}"

                # 3. Acquire distributed group lock (atomic across all 4 bots)
                cur.execute(
                    """
                    INSERT INTO channel_ingest_locks (lock_key, owner_id, lease_token, expires_at)
                    VALUES (%s, %s, %s, CURRENT_TIMESTAMP + make_interval(secs => %s))
                    ON CONFLICT (lock_key) DO UPDATE
                        SET owner_id = EXCLUDED.owner_id,
                            lease_token = EXCLUDED.lease_token,
                            acquired_at = CURRENT_TIMESTAMP,
                            expires_at = EXCLUDED.expires_at
                        WHERE channel_ingest_locks.expires_at <= CURRENT_TIMESTAMP
                    RETURNING lock_key
                    """,
                    (lock_key, worker_id, lease_token, int(max(30, lease_seconds))),
                )
                if cur.fetchone() is None:
                    conn.rollback()
                    return None

                # 4. Claim ready rows in this title group via FOR UPDATE SKIP LOCKED
                cur.execute(
                    """
                    SELECT id
                    FROM channel_ingest_queue
                    WHERE mode = %s
                      AND group_key = %s
                      AND state IN ('pending', 'retry_wait')
                      AND COALESCE(stage, '') NOT LIKE 'storage_copy_pending:%%'
                      AND COALESCE(stage, '') NOT LIKE 'storage_review_required:%%'
                      AND next_retry_at <= CURRENT_TIMESTAMP
                    ORDER BY id ASC
                    FOR UPDATE SKIP LOCKED
                    LIMIT %s
                    """,
                    (mode, group_key, int(max(1, max_group_size))),
                )
                item_ids = [int(r[0]) for r in (cur.fetchall() or [])]
                if not item_ids:
                    cur.execute(
                        "DELETE FROM channel_ingest_locks WHERE lock_key = %s AND lease_token = %s",
                        (lock_key, lease_token),
                    )
                    conn.commit()
                    return None

                cur.execute(
                    """
                    UPDATE channel_ingest_queue
                    SET state = 'claimed',
                        leased_by = %s,
                        lease_token = %s,
                        lease_expires_at = CURRENT_TIMESTAMP + make_interval(secs => %s),
                        attempts = attempts + 1,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = ANY(%s)
                    RETURNING
                        id, mode, inbox_chat_id, inbox_message_id, media_type,
                        file_unique_id, file_id, file_name, file_size, caption,
                        forward_title, group_key, detected_title, detected_year,
                        stage, attempts, max_attempts, movie_id, movie_file_id,
                        storage_map, posted_channel_ids,
                        storage_status, main_storage_status, backup_storage_status,
                        metadata_status, publish_status, storage_attempts, metadata_attempts
                    """,
                    (worker_id, lease_token, int(max(30, lease_seconds)), item_ids),
                )
                rows = cur.fetchall() or []
            conn.commit()

            items = []
            for r in rows:
                s_map = r[19]
                if isinstance(s_map, str):
                    try:
                        s_map = json.loads(s_map)
                    except Exception:
                        s_map = {}
                p_ch = r[20]
                if isinstance(p_ch, str):
                    try:
                        p_ch = json.loads(p_ch)
                    except Exception:
                        p_ch = []
                items.append({
                    "id": int(r[0]),
                    "mode": r[1],
                    "inbox_chat_id": int(r[2]),
                    "inbox_message_id": int(r[3]),
                    "media_type": r[4] or "document",
                    "file_unique_id": r[5],
                    "file_id": r[6],
                    "file_name": r[7] or "File",
                    "file_size": int(r[8] or 0),
                    "caption": r[9] or "",
                    "forward_title": r[10] or "",
                    "group_key": r[11] or group_key,
                    "detected_title": r[12] or "",
                    "detected_year": r[13] or "",
                    "stage": r[14] or "queued",
                    "attempts": int(r[15] or 1),
                    "max_attempts": int(r[16] or 6),
                    "movie_id": r[17],
                    "movie_file_id": r[18],
                    "storage_map": dict(s_map or {}),
                    "posted_channel_ids": list(p_ch or []),
                    "storage_status": (r[21] if len(r) > 21 and r[21] else "pending"),
                    "main_storage_status": (r[22] if len(r) > 22 and r[22] else "pending"),
                    "backup_storage_status": (r[23] if len(r) > 23 and r[23] else "pending"),
                    "metadata_status": (r[24] if len(r) > 24 and r[24] else "pending"),
                    "publish_status": (r[25] if len(r) > 25 and r[25] else "pending"),
                    "storage_attempts": int(r[26] or 0) if len(r) > 26 else 0,
                    "metadata_attempts": int(r[27] or 0) if len(r) > 27 else 0,
                })

            return {
                "mode": mode,
                "group_key": group_key,
                "lock_key": lock_key,
                "lease_token": lease_token,
                "items": items,
            }
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest claim_next_ready_group failed: %s", exc)
            return None
        finally:
            self._close_conn(conn)

    def renew_lease(
        self,
        item_ids: Sequence[int],
        lock_key: str,
        lease_token: str,
        lease_seconds: int = 180,
    ) -> bool:
        """Extend both group lock and claimed item leases while worker is healthy."""
        if not item_ids:
            return False
        conn = self._get_conn()
        if not conn:
            return False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE channel_ingest_locks
                    SET expires_at = CURRENT_TIMESTAMP + make_interval(secs => %s)
                    WHERE lock_key = %s AND lease_token = %s
                    """,
                    (int(max(30, lease_seconds)), lock_key, lease_token),
                )
                lock_ok = cur.rowcount > 0
                cur.execute(
                    """
                    UPDATE channel_ingest_queue
                    SET lease_expires_at = CURRENT_TIMESTAMP + make_interval(secs => %s),
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = ANY(%s)
                      AND state = 'claimed'
                      AND lease_token = %s
                    """,
                    (int(max(30, lease_seconds)), list(item_ids), lease_token),
                )
            conn.commit()
            return lock_ok
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest renew_lease failed: %s", exc)
            return False
        finally:
            self._close_conn(conn)

    def checkpoint_item(self, item_id: int, lease_token: str, **fields: Any) -> bool:
        """
        Fenced checkpoint update: succeeds ONLY if `lease_token` still matches the active lease.
        Prevents split-brain/zombie workers from overwriting resumed checkpoints.
        """
        allowed = {
            "stage", "movie_id", "movie_file_id", "storage_map",
            "posted_channel_ids", "error_class", "error_detail",
            "storage_status", "main_storage_status", "backup_storage_status",
            "metadata_status", "publish_status",
            "storage_attempts", "metadata_attempts",
            "metadata_error_class", "metadata_error_detail",
        }
        updates = {k: v for k, v in fields.items() if k in allowed}
        if not updates:
            return True

        assignments = []
        values: List[Any] = []
        for key, val in updates.items():
            if key in ("storage_map", "posted_channel_ids"):
                assignments.append(f"{key} = %s::jsonb")
                values.append(json.dumps(val if val is not None else ({} if key == "storage_map" else [])))
            else:
                assignments.append(f"{key} = %s")
                values.append(val)
        assignments.append("updated_at = CURRENT_TIMESTAMP")

        conn = self._get_conn()
        if not conn:
            return False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE channel_ingest_queue SET "
                    + ", ".join(assignments)
                    + " WHERE id = %s AND lease_token = %s",
                    values + [int(item_id), lease_token],
                )
                updated = cur.rowcount > 0
            conn.commit()
            return updated
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest checkpoint_item failed (id=%s): %s", item_id, exc)
            return False
        finally:
            self._close_conn(conn)

    def mark_item_terminal(
        self,
        item_id: int,
        lease_token: str,
        state: str,
        *,
        stage: str = "completed",
        movie_id: Optional[int] = None,
        movie_file_id: Optional[int] = None,
        storage_map: Optional[Dict[str, Any]] = None,
        posted_channel_ids: Optional[List[Any]] = None,
        error_class: Optional[str] = None,
        error_detail: Optional[str] = None,
        storage_status: Optional[str] = None,
        main_storage_status: Optional[str] = None,
        backup_storage_status: Optional[str] = None,
        metadata_status: Optional[str] = None,
        publish_status: Optional[str] = None,
        metadata_error_class: Optional[str] = None,
        metadata_error_detail: Optional[str] = None,
    ) -> bool:
        """Transition a leased item to a terminal state and release its lease."""
        if state not in TERMINAL_STATES:
            raise ValueError(f"Invalid terminal state: {state}")
        conn = self._get_conn()
        if not conn:
            return False
        try:
            assignments = [
                "state = %s",
                "stage = %s",
                "leased_by = NULL",
                "lease_token = NULL",
                "lease_expires_at = NULL",
                "error_class = %s",
                "error_detail = %s",
                "completed_at = CURRENT_TIMESTAMP",
                "updated_at = CURRENT_TIMESTAMP",
            ]
            values: List[Any] = [state, stage, error_class, error_detail]
            if movie_id is not None:
                assignments.append("movie_id = %s")
                values.append(movie_id)
            if movie_file_id is not None:
                assignments.append("movie_file_id = %s")
                values.append(movie_file_id)
            if storage_map is not None:
                assignments.append("storage_map = %s::jsonb")
                values.append(json.dumps(storage_map))
            if posted_channel_ids is not None:
                assignments.append("posted_channel_ids = %s::jsonb")
                values.append(json.dumps(posted_channel_ids))
            if storage_status is not None:
                assignments.append("storage_status = %s")
                values.append(storage_status)
            if main_storage_status is not None:
                assignments.append("main_storage_status = %s")
                values.append(main_storage_status)
            if backup_storage_status is not None:
                assignments.append("backup_storage_status = %s")
                values.append(backup_storage_status)
            if metadata_status is not None:
                assignments.append("metadata_status = %s")
                values.append(metadata_status)
            if publish_status is not None:
                assignments.append("publish_status = %s")
                values.append(publish_status)
            if metadata_error_class is not None:
                assignments.append("metadata_error_class = %s")
                values.append(metadata_error_class[:120] if metadata_error_class else None)
            if metadata_error_detail is not None:
                assignments.append("metadata_error_detail = %s")
                values.append(metadata_error_detail[:500] if metadata_error_detail else None)

            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE channel_ingest_queue SET "
                    + ", ".join(assignments)
                    + " WHERE id = %s AND lease_token = %s",
                    values + [int(item_id), lease_token],
                )
                ok = cur.rowcount > 0
            conn.commit()
            return ok
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest mark_item_terminal failed (id=%s): %s", item_id, exc)
            return False
        finally:
            self._close_conn(conn)

    def mark_item_retry_or_dlq(
        self,
        item_id: int,
        lease_token: str,
        *,
        attempts: int,
        max_attempts: int,
        error_class: str,
        error_detail: str,
        stage: Optional[str] = None,
        retry_after: Optional[float] = None,
        force_dlq: bool = False,
        storage_status: Optional[str] = None,
        main_storage_status: Optional[str] = None,
        backup_storage_status: Optional[str] = None,
        metadata_status: Optional[str] = None,
        publish_status: Optional[str] = None,
        storage_attempts: Optional[int] = None,
        metadata_attempts: Optional[int] = None,
        metadata_error_class: Optional[str] = None,
        metadata_error_detail: Optional[str] = None,
        custom_delay_seconds: Optional[float] = None,
    ) -> str:
        """
        Schedule a FloodWait/exponential retry OR escalate to `dead_letter` once
        `attempts >= max_attempts` (or on permanent errors). Returns new state.
        Never resets previously confirmed `storage_map` or `storage_status`.
        """
        to_dlq = bool(force_dlq or int(attempts) >= int(max_attempts))
        new_state = "dead_letter" if to_dlq else "retry_wait"
        if to_dlq:
            delay_seconds = 0.0
        elif custom_delay_seconds is not None:
            delay_seconds = float(max(0.0, custom_delay_seconds))
        else:
            delay_seconds = compute_ingest_retry_delay(attempts, retry_after=retry_after)
        conn = self._get_conn()
        if not conn:
            return new_state
        try:
            extra_sets: List[str] = []
            extra_vals: List[Any] = []
            if storage_status is not None:
                extra_sets.append("storage_status = %s")
                extra_vals.append(storage_status)
            if main_storage_status is not None:
                extra_sets.append("main_storage_status = %s")
                extra_vals.append(main_storage_status)
            if backup_storage_status is not None:
                extra_sets.append("backup_storage_status = %s")
                extra_vals.append(backup_storage_status)
            if metadata_status is not None:
                extra_sets.append("metadata_status = %s")
                extra_vals.append(metadata_status)
            if publish_status is not None:
                extra_sets.append("publish_status = %s")
                extra_vals.append(publish_status)
            if storage_attempts is not None:
                extra_sets.append("storage_attempts = %s")
                extra_vals.append(int(storage_attempts))
            if metadata_attempts is not None:
                extra_sets.append("metadata_attempts = %s")
                extra_vals.append(int(metadata_attempts))
            if metadata_error_class is not None:
                extra_sets.append("metadata_error_class = %s")
                extra_vals.append((metadata_error_class or "")[:120] or None)
            if metadata_error_detail is not None:
                extra_sets.append("metadata_error_detail = %s")
                extra_vals.append((metadata_error_detail or "")[:500] or None)

            extra_sql = (",\n                        " + ",\n                        ".join(extra_sets)) if extra_sets else ""
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE channel_ingest_queue
                    SET state = %s,
                        stage = COALESCE(%s, stage),
                        leased_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        next_retry_at = CURRENT_TIMESTAMP + make_interval(secs => %s),
                        error_class = %s,
                        error_detail = %s,
                        completed_at = CASE WHEN %s THEN CURRENT_TIMESTAMP ELSE completed_at END,
                        updated_at = CURRENT_TIMESTAMP{extra_sql}
                    WHERE id = %s AND lease_token = %s
                    """,
                    (
                        new_state,
                        stage,
                        float(delay_seconds),
                        (error_class or "Error")[:120],
                        (error_detail or "")[:500],
                        to_dlq,
                        *extra_vals,
                        int(item_id),
                        lease_token,
                    ),
                )
            conn.commit()
            return new_state
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest mark_item_retry_or_dlq failed (id=%s): %s", item_id, exc)
            return new_state
        finally:
            self._close_conn(conn)

    def release_group_lease(
        self,
        item_ids: Sequence[int],
        lock_key: str,
        lease_token: str,
        *,
        requeue_unfinished: bool = True,
        retry_delay_seconds: float = 0.0,
    ) -> None:
        """Release the group lock and optionally return still-claimed items to pending/retry_wait."""
        conn = self._get_conn()
        if not conn:
            return
        try:
            with conn.cursor() as cur:
                if requeue_unfinished and item_ids:
                    cur.execute(
                        """
                        UPDATE channel_ingest_queue
                        SET state = 'dead_letter',
                            stage = CASE
                                WHEN COALESCE(stage, '') LIKE 'storage_copy_pending:%%'
                                    THEN 'storage_review_required:' || SUBSTRING(stage FROM LENGTH('storage_copy_pending:') + 1)
                                ELSE stage
                            END,
                            storage_status = 'storage_review_required',
                            leased_by = NULL,
                            lease_token = NULL,
                            lease_expires_at = NULL,
                            error_class = 'StorageCopyCheckpointFailed',
                            error_detail = 'Telegram copy may have succeeded before storage_map checkpoint failed; verify storage channel before retrying',
                            completed_at = CURRENT_TIMESTAMP,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE id = ANY(%s)
                          AND state = 'claimed'
                          AND lease_token = %s
                          AND (
                              COALESCE(stage, '') LIKE 'storage_copy_pending:%%'
                              OR COALESCE(stage, '') LIKE 'storage_review_required:%%'
                          )
                        """,
                        (list(item_ids), lease_token),
                    )
                    next_state = "retry_wait" if retry_delay_seconds > 0 else "pending"
                    cur.execute(
                        """
                        UPDATE channel_ingest_queue
                        SET state = %s,
                            leased_by = NULL,
                            lease_token = NULL,
                            lease_expires_at = NULL,
                            next_retry_at = CURRENT_TIMESTAMP + make_interval(secs => %s),
                            updated_at = CURRENT_TIMESTAMP
                        WHERE id = ANY(%s)
                          AND state = 'claimed'
                          AND lease_token = %s
                          AND COALESCE(stage, '') NOT LIKE 'storage_copy_pending:%%'
                          AND COALESCE(stage, '') NOT LIKE 'storage_review_required:%%'
                        """,
                        (next_state, float(max(0.0, retry_delay_seconds)), list(item_ids), lease_token),
                    )
                cur.execute(
                    "DELETE FROM channel_ingest_locks WHERE lock_key = %s AND lease_token = %s",
                    (lock_key, lease_token),
                )
            conn.commit()
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest release_group_lease failed: %s", exc)
        finally:
            self._close_conn(conn)

    def acquire_post_lock(
        self,
        mode: str,
        movie_id: int,
        owner_id: str,
        lease_seconds: int = 120,
    ) -> Optional[str]:
        """Distributed at-most-once posting guard across all bots for (mode, movie_id)."""
        conn = self._get_conn()
        if not conn:
            return None
        lock_key = f"post:{mode}:{movie_id}"
        token = uuid.uuid4().hex
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO channel_ingest_locks (lock_key, owner_id, lease_token, expires_at)
                    VALUES (%s, %s, %s, CURRENT_TIMESTAMP + make_interval(secs => %s))
                    ON CONFLICT (lock_key) DO UPDATE
                        SET owner_id = EXCLUDED.owner_id,
                            lease_token = EXCLUDED.lease_token,
                            acquired_at = CURRENT_TIMESTAMP,
                            expires_at = EXCLUDED.expires_at
                        WHERE channel_ingest_locks.expires_at <= CURRENT_TIMESTAMP
                    RETURNING lease_token
                    """,
                    (lock_key, owner_id, token, int(max(30, lease_seconds))),
                )
                row = cur.fetchone()
            conn.commit()
            return str(row[0]) if row else None
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest acquire_post_lock failed: %s", exc)
            return None
        finally:
            self._close_conn(conn)

    def release_post_lock(self, mode: str, movie_id: int, lease_token: str) -> None:
        if not lease_token:
            return
        conn = self._get_conn()
        if not conn:
            return
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM channel_ingest_locks WHERE lock_key = %s AND lease_token = %s",
                    (f"post:{mode}:{movie_id}", lease_token),
                )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        finally:
            self._close_conn(conn)

    def upsert_worker_heartbeat(
        self,
        *,
        worker_id: str,
        bot_username: str,
        bot_id: Optional[int],
        modes: Sequence[str],
        status: str,
        current_group: str = "",
        processed_delta: int = 0,
        failed_delta: int = 0,
    ) -> None:
        conn = self._get_conn()
        if not conn:
            return
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO channel_ingest_workers (
                        worker_id, bot_username, bot_id, modes, status,
                        current_group, processed_count, failed_count, last_heartbeat
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (worker_id) DO UPDATE
                        SET bot_username = EXCLUDED.bot_username,
                            bot_id = EXCLUDED.bot_id,
                            modes = EXCLUDED.modes,
                            status = EXCLUDED.status,
                            current_group = EXCLUDED.current_group,
                            processed_count = channel_ingest_workers.processed_count + %s,
                            failed_count = channel_ingest_workers.failed_count + %s,
                            last_heartbeat = CURRENT_TIMESTAMP
                    """,
                    (
                        worker_id,
                        (bot_username or "")[:120],
                        bot_id,
                        ",".join(modes),
                        status[:40],
                        (current_group or "")[:160],
                        int(processed_delta),
                        int(failed_delta),
                        int(processed_delta),
                        int(failed_delta),
                    ),
                )
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
        finally:
            self._close_conn(conn)

    def retry_dead_letters(
        self,
        *,
        item_id: Optional[int] = None,
        mode: Optional[str] = None,
        scope: Optional[str] = None,
    ) -> int:
        """
        Re-queue dead_letter / retry_wait items back to immediate pending execution.
        Supports optional safe scoping ('metadata', 'storage', 'publish'), never
        clears confirmed storage_map entries, and always skips storage_review_required items.
        """
        conn = self._get_conn()
        if not conn:
            return 0
        try:
            where = [
                "state IN ('dead_letter', 'retry_wait')",
                "COALESCE(stage, '') NOT LIKE 'storage_copy_pending:%%'",
                "COALESCE(stage, '') NOT LIKE 'storage_review_required:%%'",
            ]
            params: List[Any] = []
            # Safe-by-default: `/ingestretry` skips permanent unmatchable/unsafe DLQ items
            # (like AmbiguousMovieIdentity) so they don't loop forever into the thousands.
            # Admins can still force-retry them with `/ingestretry ambiguous` or `/ingestretry <id>`.
            if item_id is None and scope != "ambiguous":
                where.append("COALESCE(error_class, '') <> ALL(%s)")
                params.append(list(_PERMANENT_SKIP_ERROR_CLASSES))
            if item_id is not None:
                where.append("id = %s")
                params.append(int(item_id))
            if mode in VALID_MODES:
                where.append("mode = %s")
                params.append(mode)
            if scope == "ambiguous":
                where.append("error_class = 'AmbiguousMovieIdentity'")
            elif scope == "metadata":
                where.append(
                    "(metadata_status IN ('pending', 'retry_wait', 'review_required', 'failed') "
                    "OR COALESCE(stage, '') IN ('metadata_lookup', 'metadata_pending', 'metadata_review_required'))"
                )
            elif scope == "storage":
                where.append(
                    "(storage_status IN ('pending', 'storage_retry', 'storage_failed', 'main_saved', 'backup_saved') "
                    "AND COALESCE(stage, '') IN ('queued', 'storage_copying'))"
                )
            elif scope == "publish":
                where.append(
                    "(publish_status = 'failed' OR COALESCE(stage, '') = 'file_db_committed')"
                )
            extra_resets = []
            if scope in (None, "metadata"):
                extra_resets.append("metadata_attempts = 0")
                extra_resets.append(
                    "metadata_status = CASE WHEN metadata_status IN ('failed', 'review_required') THEN 'pending' ELSE metadata_status END"
                )
            if scope in (None, "storage"):
                extra_resets.append("storage_attempts = 0")
            if scope in (None, "publish"):
                extra_resets.append(
                    "publish_status = CASE WHEN publish_status = 'failed' THEN 'pending' ELSE publish_status END"
                )
            extra_reset_sql = (",\n                        " + ",\n                        ".join(extra_resets)) if extra_resets else ""
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    UPDATE channel_ingest_queue
                    SET state = 'pending',
                        attempts = 0,
                        leased_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        next_retry_at = created_at - INTERVAL '2 seconds',
                        error_class = NULL,
                        error_detail = NULL,
                        completed_at = NULL,
                        updated_at = CURRENT_TIMESTAMP{extra_reset_sql}
                    WHERE {' AND '.join(where)}
                    RETURNING id
                    """,
                    tuple(params),
                )
                count = len(cur.fetchall() or [])
            conn.commit()
            return count
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest retry_dead_letters failed: %s", exc)
            return 0
        finally:
            self._close_conn(conn)

    def requeue_transient_dead_letters(
        self,
        *,
        cooldown_minutes: int = 20,
        max_items: int = 25,
    ) -> int:
        """
        Autonomous self-healing: after a cooldown, re-queue transient `dead_letter`
        items (e.g. provider outages, DB blips, PostLockUnavailable) with a bounded
        auto-heal cap (`max_attempts < 18`), while NEVER touching permanent errors
        or `storage_review_required` / `metadata_review_required` items.
        """
        conn = self._get_conn()
        if not conn:
            return 0
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    WITH candidates AS (
                        SELECT id
                        FROM channel_ingest_queue
                        WHERE state = 'dead_letter'
                          AND COALESCE(stage, '') NOT LIKE 'storage_copy_pending:%%'
                          AND COALESCE(stage, '') NOT LIKE 'storage_review_required:%%'
                          AND COALESCE(stage, '') <> 'metadata_review_required'
                          AND COALESCE(error_class, '') NOT IN (
                              'UnsupportedMedia', 'Forbidden', 'ChatNotFound',
                              'ChatMigrated', 'Unauthorized', 'AmbiguousMovieIdentity',
                              'StorageCopyOutcomeUnknown', 'StorageCopyCheckpointFailed'
                          )
                          AND max_attempts < 18
                          AND updated_at <= CURRENT_TIMESTAMP - make_interval(mins => %s)
                        ORDER BY updated_at ASC
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE channel_ingest_queue q
                    SET state = 'pending',
                        max_attempts = q.max_attempts + 3,
                        attempts = LEAST(q.attempts, q.max_attempts),
                        leased_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        next_retry_at = CURRENT_TIMESTAMP,
                        completed_at = NULL,
                        metadata_status = CASE WHEN q.metadata_status = 'failed' THEN 'pending' ELSE q.metadata_status END,
                        publish_status = CASE WHEN q.publish_status = 'failed' THEN 'pending' ELSE q.publish_status END,
                        updated_at = CURRENT_TIMESTAMP
                    FROM candidates c
                    WHERE q.id = c.id
                    RETURNING q.id
                    """,
                    (int(max(1, cooldown_minutes)), int(max(1, min(max_items, 100)))),
                )
                count = len(cur.fetchall() or [])
            conn.commit()
            return count
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest requeue_transient_dead_letters failed: %s", exc)
            return 0
        finally:
            self._close_conn(conn)

    def prune_old_terminal_noise(self, *, retention_days: int = 30) -> int:
        """
        Keep DB lean safely with bounded, zero-risk auto-cleanup:
        1. `channel_ingest_queue`: junk/duplicate/cancelled older than `retention_days`.
        2. `ingestion_batch_items`: ONLY under completed/completed_with_errors batches
           (succeeded/skipped > 14d, failed/unrecoverable > 30d; active/collecting untouched).
        3. `movie_provider_metadata_cache`: ONLY expired by > 7 days (keeps stale fallback).
        Never touches `movies`, `movie_files`, `movie_aliases`, `channel_posts`,
        `t2t_forward_log`, ratings/reviews caches, or dead_letter queue rows.
        """
        conn = self._get_conn()
        if not conn:
            return 0
        total_deleted = 0
        days = int(max(7, retention_days))
        try:
            # 1. channel_ingest_queue terminal noise (14d for junk/dup/cancelled, 45d for unlinked AmbiguousMovieIdentity)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        DELETE FROM channel_ingest_queue
                        WHERE id IN (
                            SELECT id FROM channel_ingest_queue
                            WHERE (
                                (state IN ('skipped_junk', 'duplicate', 'cancelled')
                                 AND COALESCE(completed_at, updated_at) < CURRENT_TIMESTAMP - make_interval(days => %s))
                                OR
                                (state = 'dead_letter'
                                 AND error_class = 'AmbiguousMovieIdentity'
                                 AND movie_id IS NULL
                                 AND updated_at < CURRENT_TIMESTAMP - INTERVAL '45 days')
                            )
                            LIMIT 500
                        )
                        """,
                        (days,),
                    )
                    total_deleted += int(cur.rowcount or 0)
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                logger.warning("channel_ingest prune queue noise failed: %s", exc)

            # 2. ingestion_batch_items (strictly completed parent batches only)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        DELETE FROM ingestion_batch_items
                        WHERE id IN (
                            SELECT i.id
                            FROM ingestion_batch_items i
                            JOIN ingestion_batches b ON b.id = i.batch_id
                            WHERE b.status IN ('completed', 'completed_with_errors')
                              AND (
                                (i.state IN ('succeeded', 'skipped') AND i.updated_at < CURRENT_TIMESTAMP - INTERVAL '14 days')
                                OR (i.state IN ('failed', 'unrecoverable') AND i.updated_at < CURRENT_TIMESTAMP - make_interval(days => %s))
                              )
                            LIMIT 500
                        )
                        """,
                        (days,),
                    )
                    total_deleted += int(cur.rowcount or 0)
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                logger.warning("channel_ingest prune ingestion_batch_items failed: %s", exc)

            # 3. movie_provider_metadata_cache (strictly expired > 7 days)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        DELETE FROM movie_provider_metadata_cache
                        WHERE (provider, provider_item_id, media_type) IN (
                            SELECT provider, provider_item_id, media_type
                            FROM movie_provider_metadata_cache
                            WHERE expires_at < CURRENT_TIMESTAMP - INTERVAL '7 days'
                            LIMIT 500
                        )
                        """
                    )
                    total_deleted += int(cur.rowcount or 0)
                conn.commit()
            except Exception as exc:
                try:
                    conn.rollback()
                except Exception:
                    pass
                logger.warning("channel_ingest prune movie_provider_metadata_cache failed: %s", exc)

            return total_deleted
        finally:
            self._close_conn(conn)

    def flush_pending_debounce(self) -> int:
        """Make all pending/retry_wait groups immediately eligible without waiting for debounce."""
        conn = self._get_conn()
        if not conn:
            return 0
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE channel_ingest_queue
                    SET next_retry_at = created_at - INTERVAL '2 seconds',
                        updated_at = CURRENT_TIMESTAMP
                    WHERE state IN ('pending', 'retry_wait')
                    RETURNING id
                    """
                )
                count = len(cur.fetchall() or [])
            conn.commit()
            return count
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            logger.warning("channel_ingest flush_pending_debounce failed: %s", exc)
            return 0
        finally:
            self._close_conn(conn)

    def get_dashboard_snapshot(self) -> Dict[str, Any]:
        """Return live fleet status, queue/storage/metadata/publish counts, pause flag, and recent dead letters."""
        empty = {
            "paused": False,
            "state_counts": {},
            "storage_counts": {},
            "metadata_counts": {},
            "publish_counts": {},
            "pipeline_totals": {},
            "workers": [],
            "recent_dead_letters": [],
        }
        conn = self._get_conn()
        if not conn:
            return empty
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM channel_ingest_locks WHERE lock_key = %s AND expires_at > CURRENT_TIMESTAMP",
                    (PAUSE_LOCK_KEY,),
                )
                paused = cur.fetchone() is not None

                cur.execute("SELECT state, COUNT(*) FROM channel_ingest_queue GROUP BY state")
                state_counts = {str(r[0]): int(r[1]) for r in (cur.fetchall() or [])}

                storage_counts: Dict[str, int] = {}
                metadata_counts: Dict[str, int] = {}
                publish_counts: Dict[str, int] = {}
                pipeline_totals: Dict[str, int] = {
                    "total_enqueued": sum(state_counts.values()),
                    "main_archived": 0,
                    "backup_archived": 0,
                    "fully_archived": 0,
                    "catalogued": 0,
                }
                try:
                    cur.execute(
                        """
                        SELECT
                            COUNT(*) AS total_enqueued,
                            COUNT(*) FILTER (WHERE main_storage_status = 'saved') AS main_archived,
                            COUNT(*) FILTER (WHERE backup_storage_status = 'saved') AS backup_archived,
                            COUNT(*) FILTER (WHERE storage_status = 'fully_archived') AS fully_archived,
                            COUNT(*) FILTER (WHERE movie_file_id IS NOT NULL) AS catalogued
                        FROM channel_ingest_queue
                        """
                    )
                    tot_row = cur.fetchone()
                    if tot_row:
                        pipeline_totals = {
                            "total_enqueued": int(tot_row[0] or 0),
                            "main_archived": int(tot_row[1] or 0),
                            "backup_archived": int(tot_row[2] or 0),
                            "fully_archived": int(tot_row[3] or 0),
                            "catalogued": int(tot_row[4] or 0),
                        }
                    cur.execute(
                        "SELECT COALESCE(storage_status, 'pending'), COUNT(*) "
                        "FROM channel_ingest_queue "
                        "WHERE state NOT IN ('duplicate', 'skipped_junk', 'downgrade_blocked', 'cancelled') "
                        "GROUP BY COALESCE(storage_status, 'pending')"
                    )
                    storage_counts = {str(r[0]): int(r[1]) for r in (cur.fetchall() or [])}

                    cur.execute(
                        "SELECT COALESCE(metadata_status, 'pending'), COUNT(*) "
                        "FROM channel_ingest_queue "
                        "WHERE state NOT IN ('duplicate', 'skipped_junk', 'downgrade_blocked', 'cancelled') "
                        "GROUP BY COALESCE(metadata_status, 'pending')"
                    )
                    metadata_counts = {str(r[0]): int(r[1]) for r in (cur.fetchall() or [])}

                    cur.execute(
                        "SELECT COALESCE(publish_status, 'pending'), COUNT(*) "
                        "FROM channel_ingest_queue "
                        "WHERE state NOT IN ('duplicate', 'skipped_junk', 'downgrade_blocked', 'cancelled') "
                        "GROUP BY COALESCE(publish_status, 'pending')"
                    )
                    publish_counts = {str(r[0]): int(r[1]) for r in (cur.fetchall() or [])}
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass

                cur.execute(
                    """
                    SELECT worker_id, bot_username, modes, status, current_group,
                           processed_count, failed_count, last_heartbeat
                    FROM channel_ingest_workers
                    WHERE last_heartbeat >= CURRENT_TIMESTAMP - INTERVAL '5 minutes'
                    ORDER BY last_heartbeat DESC
                    LIMIT 12
                    """
                )
                workers = [
                    {
                        "worker_id": r[0],
                        "bot_username": r[1],
                        "modes": r[2],
                        "status": r[3],
                        "current_group": r[4],
                        "processed_count": int(r[5] or 0),
                        "failed_count": int(r[6] or 0),
                        "last_heartbeat": r[7],
                    }
                    for r in (cur.fetchall() or [])
                ]

                try:
                    cur.execute(
                        """
                        SELECT id, mode, detected_title, file_name, error_class, error_detail,
                               stage, attempts, storage_status, metadata_status
                        FROM channel_ingest_queue
                        WHERE state = 'dead_letter'
                        ORDER BY updated_at DESC
                        LIMIT 8
                        """
                    )
                    dlq_rows = cur.fetchall() or []
                except Exception:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                    cur.execute(
                        """
                        SELECT id, mode, detected_title, file_name, error_class, error_detail, stage, attempts
                        FROM channel_ingest_queue
                        WHERE state = 'dead_letter'
                        ORDER BY updated_at DESC
                        LIMIT 8
                        """
                    )
                    dlq_rows = cur.fetchall() or []

                recent_dead_letters = [
                    {
                        "id": int(r[0]),
                        "mode": r[1],
                        "detected_title": r[2],
                        "file_name": r[3],
                        "error_class": r[4],
                        "error_detail": r[5],
                        "stage": r[6],
                        "attempts": int(r[7] or 0),
                        "storage_status": r[8] if len(r) > 8 else None,
                        "metadata_status": r[9] if len(r) > 9 else None,
                    }
                    for r in dlq_rows
                ]
            return {
                "paused": paused,
                "state_counts": state_counts,
                "storage_counts": storage_counts,
                "metadata_counts": metadata_counts,
                "publish_counts": publish_counts,
                "pipeline_totals": pipeline_totals,
                "workers": workers,
                "recent_dead_letters": recent_dead_letters,
            }
        except Exception as exc:
            logger.warning("channel_ingest get_dashboard_snapshot failed: %s", exc)
            return empty
        finally:
            self._close_conn(conn)

    def list_storage_review_items(
        self,
        *,
        mode: Optional[str] = None,
        limit: int = 25,
    ) -> List[Dict[str, Any]]:
        """
        Return Distributed Channel Ingest items requiring operator storage verification,
        including items left in `claimed` (processing) or `dead_letter` after a DB outage
        or ambiguous Telegram copy failure.
        """
        conn = self._get_conn()
        if not conn:
            raise RuntimeError("Database unavailable while inspecting ChannelIngest storage review items")
        try:
            where = [
                "state NOT IN ('completed', 'duplicate', 'downgrade_blocked', 'skipped_junk', 'cancelled')",
                "(COALESCE(stage, '') LIKE 'storage_review_required:%%' OR COALESCE(stage, '') LIKE 'storage_copy_pending:%%')",
            ]
            params: List[Any] = []
            if mode in VALID_MODES:
                where.append("mode = %s")
                params.append(mode)
            params.append(int(max(1, min(limit, 100))))
            with conn.cursor() as cur:
                cur.execute(
                    f"""
                    SELECT id, mode, group_key, detected_title, file_name,
                           state, stage, storage_map, error_class, error_detail
                    FROM channel_ingest_queue
                    WHERE {' AND '.join(where)}
                    ORDER BY id ASC
                    LIMIT %s
                    """,
                    params,
                )
                rows = cur.fetchall() or []
            results: List[Dict[str, Any]] = []
            for r in rows:
                smap = r[7]
                if isinstance(smap, str):
                    try:
                        smap = json.loads(smap)
                    except Exception:
                        smap = {}
                stage_val = str(r[6] or "")
                results.append({
                    "id": int(r[0]),
                    "mode": r[1],
                    "group_key": r[2] or "",
                    "detected_title": r[3] or "",
                    "file_name": r[4] or "",
                    "state": r[5],
                    "stage": stage_val,
                    "pending_chat": parse_storage_review_chat(stage_val),
                    "storage_map": dict(smap) if isinstance(smap, dict) else {},
                    "error_class": r[8],
                    "error_detail": r[9],
                })
            return results
        finally:
            self._close_conn(conn)

    def resolve_storage_review(
        self,
        item_id: int,
        *,
        verification: str,
        confirmed_message_id: Optional[int] = None,
        expected_chat_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Operator-verified recovery for a ChannelIngest `storage_review_required:<chat>` or
        `storage_copy_pending:<chat>` item (including rows left in `claimed` or `dead_letter`
        after a DB outage).

        Requires explicit verification ('present' with positive confirmed_message_id, or 'absent')
        and exact channel matching before clearing the marker and requeuing to `pending`.
        Preserves all previously confirmed `storage_map` entries.
        """
        ver = str(verification or "").strip().lower()
        if ver not in ("present", "absent"):
            raise ValueError("Verification must be explicitly 'present' (with message_id) or 'absent'.")
        if ver == "present":
            if confirmed_message_id is None or int(confirmed_message_id) <= 0:
                raise ValueError("Verification 'present' requires a positive confirmed_message_id from the channel.")
            confirmed_message_id = int(confirmed_message_id)
        else:
            if confirmed_message_id is not None:
                raise ValueError("Do not pass confirmed_message_id when verification is 'absent'.")
        if expected_chat_id is None:
            raise ValueError("Exact target storage chat_id is required to verify a ChannelIngest storage review item.")
        expected_chat_int = int(expected_chat_id)

        conn = self._get_conn()
        if not conn:
            raise RuntimeError("Database unavailable while resolving ChannelIngest storage review item")
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT id, mode, group_key, state, stage, storage_map, lease_token
                    FROM channel_ingest_queue
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (int(item_id),),
                )
                row = cur.fetchone()
                if not row:
                    raise ValueError(f"ChannelIngest item {item_id} not found.")
                _, mode, group_key, cur_state, cur_stage, raw_smap, cur_lease_token = row
                if cur_state in ("completed", "duplicate", "downgrade_blocked", "skipped_junk", "cancelled"):
                    raise ValueError(
                        f"ChannelIngest item {item_id} is already in terminal state '{cur_state}'."
                    )
                pending_chat = parse_storage_review_chat(cur_stage)
                if pending_chat is None:
                    raise ValueError(
                        f"ChannelIngest item {item_id} is not awaiting storage verification (stage='{cur_stage}')."
                    )
                if expected_chat_int != pending_chat:
                    raise ValueError(
                        f"Storage chat mismatch for ChannelIngest item {item_id}: "
                        f"expected {expected_chat_int}, actual pending chat is {pending_chat}."
                    )

                if isinstance(raw_smap, str):
                    try:
                        smap = json.loads(raw_smap)
                    except Exception:
                        smap = {}
                elif isinstance(raw_smap, dict):
                    smap = dict(raw_smap)
                else:
                    smap = {}

                if ver == "present":
                    smap[str(pending_chat)] = confirmed_message_id

                cur.execute(
                    """
                    UPDATE channel_ingest_queue
                    SET state = 'pending',
                        stage = 'storage_copying',
                        storage_map = %s::jsonb,
                        storage_status = CASE
                            WHEN storage_status = 'storage_review_required' THEN 'storage_retry'
                            ELSE storage_status
                        END,
                        attempts = 0,
                        storage_attempts = 0,
                        leased_by = NULL,
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        next_retry_at = created_at - INTERVAL '2 seconds',
                        error_class = NULL,
                        error_detail = NULL,
                        completed_at = NULL,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s AND stage = %s
                    """,
                    (json.dumps(smap), int(item_id), cur_stage),
                )
                if cur.rowcount != 1:
                    raise RuntimeError(
                        f"Failed to atomically clear storage review marker for ChannelIngest item {item_id}."
                    )

                if cur_lease_token and mode and group_key:
                    cur.execute(
                        "DELETE FROM channel_ingest_locks WHERE lock_key = %s AND lease_token = %s",
                        (f"group:{mode}:{group_key}", cur_lease_token),
                    )
            conn.commit()
            return {
                "item_id": int(item_id),
                "mode": mode,
                "group_key": group_key,
                "resolved_chat": pending_chat,
                "verification": ver,
                "confirmed_message_id": confirmed_message_id,
                "storage_map": smap,
                "state": "pending",
                "stage": "storage_copying",
            }
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            self._close_conn(conn)

    def get_existing_inbox_message_ids(
        self,
        inbox_chat_id: int,
        from_msg_id: int,
        to_msg_id: int,
    ) -> Set[int]:
        """Return inbox_message_id values already recorded in channel_ingest_queue for a range."""
        lo = min(int(from_msg_id), int(to_msg_id))
        hi = max(int(from_msg_id), int(to_msg_id))
        conn = self._get_conn()
        if not conn:
            raise RuntimeError("Database unavailable while checking existing inbox message IDs")
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT inbox_message_id
                    FROM channel_ingest_queue
                    WHERE inbox_chat_id = %s
                      AND inbox_message_id BETWEEN %s AND %s
                    """,
                    (int(inbox_chat_id), lo, hi),
                )
                return {int(row[0]) for row in cur.fetchall() if row and row[0] is not None}
        finally:
            self._close_conn(conn)

    def get_reconciliation_report(
        self,
        *,
        chat_ids: Optional[Sequence[int]] = None,
    ) -> Dict[str, Any]:
        """Build per-inbox message coverage, gap detection, state breakdown, and grouped errors."""
        conn = self._get_conn()
        if not conn:
            return {"chats": [], "grouped_errors": [], "state_counts": {}}
        try:
            with conn.cursor() as cur:
                if chat_ids:
                    cur.execute(
                        """
                        SELECT inbox_chat_id,
                               mode,
                               COUNT(*) AS total_count,
                               MIN(inbox_message_id) AS min_msg,
                               MAX(inbox_message_id) AS max_msg,
                               ARRAY_AGG(inbox_message_id ORDER BY inbox_message_id) AS msg_ids
                        FROM channel_ingest_queue
                        WHERE inbox_chat_id = ANY(%s)
                        GROUP BY inbox_chat_id, mode
                        ORDER BY inbox_chat_id ASC
                        """,
                        (list(int(c) for c in chat_ids),),
                    )
                else:
                    cur.execute(
                        """
                        SELECT inbox_chat_id,
                               mode,
                               COUNT(*) AS total_count,
                               MIN(inbox_message_id) AS min_msg,
                               MAX(inbox_message_id) AS max_msg,
                               ARRAY_AGG(inbox_message_id ORDER BY inbox_message_id) AS msg_ids
                        FROM channel_ingest_queue
                        GROUP BY inbox_chat_id, mode
                        ORDER BY inbox_chat_id ASC
                        """
                    )
                chat_rows = cur.fetchall()

                cur.execute(
                    """
                    SELECT state, COUNT(*)
                    FROM channel_ingest_queue
                    GROUP BY state
                    """
                )
                state_counts = {str(r[0]): int(r[1]) for r in cur.fetchall()}

                cur.execute(
                    """
                    SELECT mode,
                           group_key,
                           COALESCE(error_class, 'Unknown') AS err_cls,
                           COUNT(*) AS cnt,
                           MIN(id) AS sample_id,
                           MAX(COALESCE(error_detail, '')) AS sample_detail
                    FROM channel_ingest_queue
                    WHERE state IN ('retry_wait', 'dead_letter')
                    GROUP BY mode, group_key, COALESCE(error_class, 'Unknown')
                    ORDER BY cnt DESC, sample_id ASC
                    LIMIT 15
                    """
                )
                grouped_errors = [
                    {
                        "mode": r[0],
                        "group_key": r[1],
                        "error_class": r[2],
                        "count": int(r[3]),
                        "sample_id": int(r[4]),
                        "sample_detail": str(r[5] or ""),
                    }
                    for r in cur.fetchall()
                ]

            chats = []
            for row in chat_rows:
                cid = int(row[0])
                mode = str(row[1] or "normal")
                total_count = int(row[2] or 0)
                min_msg = int(row[3]) if row[3] is not None else None
                max_msg = int(row[4]) if row[4] is not None else None
                raw_ids = row[5] or []
                seen_ids = {int(x) for x in raw_ids if x is not None}
                gaps = []
                if min_msg is not None and max_msg is not None and (max_msg - min_msg) <= 5000:
                    gaps = [mid for mid in range(min_msg, max_msg + 1) if mid not in seen_ids]
                chats.append(
                    {
                        "inbox_chat_id": cid,
                        "mode": mode,
                        "total_count": total_count,
                        "min_msg_id": min_msg,
                        "max_msg_id": max_msg,
                        "span_count": (max_msg - min_msg + 1) if (min_msg is not None and max_msg is not None) else 0,
                        "missing_in_span": gaps,
                    }
                )
            return {
                "chats": chats,
                "state_counts": state_counts,
                "grouped_errors": grouped_errors,
            }
        finally:
            self._close_conn(conn)


def format_ingest_reconcile_html(
    report: Dict[str, Any],
    *,
    channel_health: Optional[Sequence[Dict[str, Any]]] = None,
) -> str:
    """Render an HTML reconciliation + channel health report for /ingestreconcile."""
    from html import escape as html_escape

    lines = ["🧾 <b>ChannelIngest Reconciliation &amp; Channel Health</b>", ""]

    if channel_health:
        lines.append("📡 <b>Channel Reachability:</b>")
        for entry in channel_health:
            role = html_escape(str(entry.get("role") or "Channel"))
            target = html_escape(str(entry.get("target") or "-"))
            ok = bool(entry.get("ok"))
            detail = html_escape(str(entry.get("detail") or ""))
            icon = "✅" if ok else "❌"
            lines.append(f"• {icon} <b>{role}</b> <code>{target}</code> — {detail}")
        lines.append("")

    counts = report.get("state_counts") or {}
    total_all = sum(int(v or 0) for v in counts.values())
    lines.append(
        f"📊 <b>Queue Total:</b> <b>{total_all}</b> "
        f"(✅{counts.get('completed', 0)} | ♻️Dup:{counts.get('duplicate', 0)} | "
        f"⏳Pend:{counts.get('pending', 0)} | 🔁Retry:{counts.get('retry_wait', 0)} | "
        f"🚨DLQ:{counts.get('dead_letter', 0)})"
    )

    chats = report.get("chats") or []
    if chats:
        lines.append("")
        lines.append("📥 <b>Captured Inbox Message Ranges:</b>")
        for ch in chats:
            cid = ch["inbox_chat_id"]
            mode = html_escape(str(ch["mode"]))
            mn, mx = ch.get("min_msg_id"), ch.get("max_msg_id")
            tot = ch.get("total_count", 0)
            gaps = ch.get("missing_in_span") or []
            gap_txt = f"⚠️ {len(gaps)} gaps: {gaps[:12]}" if gaps else "0 internal gaps"
            lines.append(
                f"• [{mode}] <code>{cid}</code>: <b>{tot}</b> captured "
                f"(msg <code>{mn}</code>..<code>{mx}</code>, {gap_txt})"
            )

    grouped = report.get("grouped_errors") or []
    if grouped:
        lines.append("")
        lines.append("🚨 <b>Pending Failures by Group:</b>")
        for g in grouped[:10]:
            gkey = html_escape(str(g.get("group_key") or "unknown")[:38])
            ecls = html_escape(str(g.get("error_class") or "Error")[:28])
            edet = html_escape(str(g.get("sample_detail") or "")[:65])
            lines.append(
                f"• <code>{gkey}</code> ({g.get('count', 0)} files, e.g. #{g.get('sample_id')}) "
                f"— <code>{ecls}</code> {edet}"
            )

    lines.append("")
    lines.append(
        "🛠️ <b>Backfill Missing Range:</b>\n"
        "<code>/ingestreconcile backfill &lt;from_msg_id&gt; &lt;to_msg_id&gt; [normal|adult]</code>\n"
        "<i>(Checks Inbox channel IDs not yet in queue and enqueues missing files idempotently.)</i>"
    )
    return "\n".join(lines)


