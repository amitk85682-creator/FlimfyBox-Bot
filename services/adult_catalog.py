"""Three-tier catalog helpers for Unrated (18+ OTT) and Explicit Adult Videos.

Separates:
  - Tier 1 (`standard`): Regular movies, TV series, and anime.
  - Tier 2 (`unrated`): 18+ OTT web series & movies (Ullu, PrimeShots, Kooku,
    Atrangii, MoodX, etc.) stored in `movies` with `content_tier = 'unrated'`.
  - Tier 3 (`explicit`): Standalone explicit adult videos stored strictly in
    the isolated `adult_videos` table (never mixed into standard search/home).
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Tuple


UNRATED_PLATFORMS: Tuple[Tuple[str, str], ...] = (
    ("ullu", "Ullu"),
    ("atrangii", "Atrangii"),
    ("primeshots", "PrimeShots"),
    ("woow", "WOOW"),
    ("9redmovies", "9RedMovies"),
    ("mastram", "Mastram"),
    ("rabbit", "Rabbit"),
    ("kooku", "Kooku"),
    ("moodx", "MoodX"),
    ("voovi", "Voovi"),
    ("altbalaji", "ALTBalaji"),
    ("besharams", "Besharams"),
    ("hunters", "Hunters"),
    ("nuefliks", "Nuefliks"),
    ("hotshots", "HotShots"),
    ("primeplay", "PrimePlay"),
    ("hitprime", "HitPrime"),
    ("boommovies", "BoomMovies"),
    ("fliz", "Fliz"),
    ("jalva", "Jalva"),
    ("kangan", "Kangan"),
    ("hulchul", "Hulchul"),
    ("chikooflix", "Chikooflix"),
    ("balloons", "Balloons"),
    ("neonx", "NeonX"),
    ("kahaniplay", "Kahani Play"),
    ("jugnu", "Jugnu"),
    ("xprime", "XPrime"),
)

_UNRATED_PLATFORM_CANONICAL: Dict[str, str] = {
    slug: label for slug, label in UNRATED_PLATFORMS
}
_UNRATED_PLATFORM_CANONICAL.update({
    "altt": "ALTBalaji",
    "altbalaji": "ALTBalaji",
    "rabbitmovies": "Rabbit",
    "rabbitapp": "Rabbit",
    "primeshot": "PrimeShots",
    "hotshot": "HotShots",
    "woowott": "WOOW",
    "9red": "9RedMovies",
    "flizmovies": "Fliz",
    "kanganapp": "Kangan",
    "primeplayapp": "PrimePlay",
    "moodxvip": "MoodX",
})

_OTT_DESC_RE = re.compile(
    r"(?i)(?:released\s+on\s+(?:the\s+)?|streaming\s+on\s+(?:the\s+)?|available\s+on\s+(?:the\s+)?)"
    r"([A-Za-z0-9][A-Za-z0-9 .+\-&]{1,28}?)\s+OTT(?:\s+platform)?"
)


def canonicalize_ott_platform(raw_name: Optional[str]) -> str:
    """Normalize an extracted OTT platform label (e.g. 'ULLU' -> 'Ullu', 'Rabbit Movies' -> 'Rabbit')."""
    cleaned = re.sub(r"\s+", " ", str(raw_name or "")).strip(" -:|,.")
    if not cleaned:
        return ""
    slug = re.sub(r"[^a-z0-9]", "", cleaned.lower())
    if not slug or slug in {"ott", "platform", "adult", "unrated", "webseries", "movie", "hindi"}:
        return ""
    if slug in _UNRATED_PLATFORM_CANONICAL:
        return _UNRATED_PLATFORM_CANONICAL[slug]
    return cleaned[:32]


def extract_unrated_ott_platform(
    description: Optional[str] = "",
    extra_info: Optional[str] = "",
    genre: Optional[str] = "",
    title: Optional[str] = "",
) -> str:
    """Extract canonical OTT platform name from Unrated title metadata."""
    desc_text = str(description or "")
    match = _OTT_DESC_RE.search(desc_text)
    if match:
        canon = canonicalize_ott_platform(match.group(1))
        if canon:
            return canon

    combined = f"{extra_info or ''} {desc_text} {genre or ''} {title or ''}"
    normalized = re.sub(r"[^a-z0-9]+", " ", combined.lower())
    compact = re.sub(r"[^a-z0-9]", "", combined.lower())
    for slug, label in UNRATED_PLATFORMS:
        if len(slug) <= 4:
            if re.search(rf"\b{re.escape(slug)}\b", normalized):
                return label
        elif slug in compact:
            return label
    return ""

EXPLICIT_TAG_RULES: Tuple[Tuple[str, str], ...] = (
    (r"\b(?:desi|indian|bhabhi|aunty|devar|village|gaon)\b", "Desi"),
    (r"\b(?:hindi|hinglish|urdu)\b", "Hindi"),
    (r"\b(?:english|foreign|western|brazzers|bangbros|naughty\s*america|reality\s*kings|blacked|vixen|tushy)\b", "International"),
    (r"\b(?:jav|japanese|censored|uncensored|tokyo)\b", "Japanese"),
    (r"\b(?:korean|asian|thai|pinay|filipino)\b", "Asian"),
    (r"\b(?:solo|masturbat|fingering)\b", "Solo"),
    (r"\b(?:couple|romantic|homemade|amateur|real\s*couple)\b", "Couple"),
    (r"\b(?:threesome|3some|ffm|mmf|group|orgy)\b", "Group"),
    (r"\b(?:lesbian|girl\s*on\s*girl|gg)\b", "Lesbian"),
    (r"\b(?:roleplay|step|office|teacher|maid|nurse)\b", "Roleplay"),
    (r"\b(?:4k|2160p|uhd)\b", "4K"),
    (r"\b(?:1080p|full\s*hd|fhd)\b", "Full HD"),
    (r"\b(?:720p|hd)\b", "HD"),
    (r"\b(?:uncut|uncensored|raw|unrated)\b", "Uncensored"),
    (r"\b(?:full\s*video|long|extended)\b", "Full Video"),
)

EXPLICIT_FILTER_TAGS: Tuple[str, ...] = (
    "Desi",
    "Hindi",
    "International",
    "Asian",
    "Japanese",
    "Couple",
    "Solo",
    "Roleplay",
    "Group",
    "Full HD",
    "HD",
    "Uncensored",
)

_PROMO_RE = re.compile(
    r"(?i)(?:https?://\S+|t\.me/\S+|telegram\.me/\S+|@[a-z0-9_]{3,}|#[a-z0-9_]+|"
    r"join\s+(?:now|fast|here|our|channel|backup)|must\s+join|shared\s+via)"
)
_EXT_RE = re.compile(r"(?i)\.(?:mkv|mp4|avi|mov|m4v|webm|ts|wmv|flv)$")
_RES_RE = re.compile(r"(?i)\b(2160p|4k|1440p|1080p|720p|540p|480p|360p)\b")
_SIZE_RE = re.compile(r"(?i)\b\d+(?:\.\d+)?\s*(?:gb|mb|kb)\b")
_LANG_MAP: Tuple[Tuple[str, str], ...] = (
    (r"\bhindi\b", "Hindi"),
    (r"\benglish\b", "English"),
    (r"\btamil\b", "Tamil"),
    (r"\btelugu\b", "Telugu"),
    (r"\bbengali\b", "Bengali"),
    (r"\bmarathi\b", "Marathi"),
    (r"\bpunjabi\b", "Punjabi"),
    (r"\bjapanese\b|\bjav\b", "Japanese"),
    (r"\bkorean\b", "Korean"),
)


def format_duration_seconds(seconds: Optional[int]) -> str:
    """Format duration in seconds into compact MM:SS or H:MM:SS text."""
    try:
        total = max(0, int(seconds or 0))
    except (TypeError, ValueError):
        return ""
    if total <= 0:
        return ""
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def format_bytes_human(num_bytes: Optional[int]) -> str:
    """Format integer byte count into readable MB/GB string."""
    try:
        size = int(num_bytes or 0)
    except (TypeError, ValueError):
        return ""
    if size <= 0:
        return ""
    gb = size / (1024 ** 3)
    if gb >= 1.0:
        return f"{gb:.2f} GB"
    mb = size / (1024 ** 2)
    if mb >= 1.0:
        return f"{mb:.1f} MB"
    kb = size / 1024
    return f"{max(1, int(round(kb)))} KB"


def normalize_explicit_tags(raw_tags: Optional[str]) -> List[str]:
    """Return clean, deduplicated tag labels from CSV text."""
    if not raw_tags:
        return []
    seen = set()
    out: List[str] = []
    for part in re.split(r"[,/|]+", str(raw_tags)):
        cleaned = re.sub(r"\s+", " ", part).strip()
        key = cleaned.casefold()
        if not cleaned or key in seen or len(cleaned) > 32:
            continue
        seen.add(key)
        out.append(cleaned)
    return out


def parse_explicit_video_metadata(
    caption: str = "",
    file_name: str = "",
    *,
    duration_seconds: int = 0,
    file_size_bytes: int = 0,
    file_size_text: str = "",
) -> Dict[str, Any]:
    """Deterministically parse explicit video caption/filename without calling TMDB/Gemini."""
    raw_caption = str(caption or "").strip()
    raw_filename = str(file_name or "").strip()
    combined = f"{raw_caption}\n{raw_filename}".strip()

    # Resolution / quality
    res_match = _RES_RE.search(combined)
    quality = ""
    if res_match:
        tok = res_match.group(1).upper()
        quality = "4K" if tok in ("4K", "2160P") else tok.lower()
    elif re.search(r"\b(?:full\s*hd|fhd)\b", combined, re.I):
        quality = "1080p"
    elif re.search(r"\bhd\b", combined, re.I):
        quality = "720p"
    else:
        quality = "HD"

    # Languages
    langs: List[str] = []
    spaced = re.sub(r"[._\-]+", " ", combined)
    for pat, label in _LANG_MAP:
        if re.search(pat, spaced, re.I) and label not in langs:
            langs.append(label)
    language = ", ".join(langs)

    # Tags
    tags: List[str] = []
    for pat, label in EXPLICIT_TAG_RULES:
        if re.search(pat, spaced, re.I) and label not in tags:
            tags.append(label)
    if not tags:
        tags.append("Explicit")

    # Primary category bucket
    category = "General"
    for preferred in ("Desi", "Japanese", "Asian", "International", "Couple", "Solo", "Roleplay", "Group"):
        if preferred in tags:
            category = preferred
            break

    # Clean display title (prefer first non-promo caption line, fall back to filename)
    def _clean_title(src: str) -> str:
        if not src:
            return ""
        for line in src.splitlines():
            candidate = _PROMO_RE.sub(" ", line).strip()
            candidate = _EXT_RE.sub("", candidate)
            candidate = _SIZE_RE.sub(" ", candidate)
            candidate = re.sub(r"[\[\](){}|•★☆🔥🔞🎬🎥📺📥⚡✨💎❤️👉👇]+", " ", candidate)
            candidate = re.sub(r"[._]+", " ", candidate)
            candidate = re.sub(
                r"(?i)\b(?:2160p|1440p|1080p|720p|540p|480p|360p|4k|uhd|hevc|x264|x265|h\.?264|h\.?265|aac|mp4|mkv|avi|web[\s\-]?dl|hdrip|esub|esubs)\b",
                " ",
                candidate,
            )
            candidate = re.sub(r"\s+", " ", candidate).strip(" -:|,._")
            if len(candidate) >= 3:
                return candidate[:140]
        return ""

    title = _clean_title(raw_caption) or _clean_title(raw_filename) or "Exclusive Video"
    size_label = str(file_size_text or "").strip() or format_bytes_human(file_size_bytes)
    dur_sec = max(0, int(duration_seconds or 0))
    if dur_sec == 0:
        dur_match = re.search(r"\b(?:(\d{1,2}):)?(\d{1,2}):(\d{2})\b", combined)
        if dur_match:
            h_val = int(dur_match.group(1) or 0)
            m_val = int(dur_match.group(2) or 0)
            s_val = int(dur_match.group(3) or 0)
            if m_val < 60 and s_val < 60:
                dur_sec = h_val * 3600 + m_val * 60 + s_val

    return {
        "title": title,
        "quality": quality,
        "tags": ", ".join(tags),
        "tag_list": tags,
        "category": category,
        "language": language,
        "duration_seconds": dur_sec,
        "duration_label": format_duration_seconds(dur_sec),
        "file_size": size_label,
    }


def is_unrated_movie_record(category: Optional[str] = "", content_tier: Optional[str] = "") -> bool:
    """Return True if a movies row belongs to the Unrated (18+ OTT) tier."""
    tier = str(content_tier or "").strip().lower()
    if tier in ("unrated", "explicit"):
        return True
    cat = str(category or "").strip().lower()
    return any(tok in cat for tok in ("adult", "unrated", "18+", "erotic"))
