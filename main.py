# -*- coding: utf-8 -*-
import traceback
import time
import os
import secrets
import pytz
import re
import json
import threading
import asyncio
import logging  # Logging import zaroori hai
import random
import uuid
import requests
import signal
import sys
import math
import types
import inspect
import concurrent.futures
from html import escape as html_escape
from PIL import Image, ImageOps
from db_migrations import run_migrations
from telegram import BotCommand, MenuButtonWebApp, WebAppInfo
import aiohttp
# import anthropic  # Agar zaroorat ho toh uncomment karein
from flask import jsonify
from flask_cors import CORS
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse, urlunparse, quote, unquote
from collections import defaultdict
from telegram.error import NetworkError, RetryAfter, TelegramError
from typing import Optional
from psycopg2 import pool
from io import BytesIO
from observability import current_request_id, log_search_timing

# Naya Lock banaya Auto-Batch ke liye
auto_batch_lock = asyncio.Lock()

# ==================== 1. LOGGING SETUP (SABSE PEHLE YEH AAYEGA) ====================
logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)


class _CredentialRedactionFilter(logging.Filter):
    def filter(self, record):
        try:
            message = record.getMessage()
            message = re.sub(
                r'(?i)([?&](?:api_key|apikey)=)[^&\s"<>]+',
                r'\1[REDACTED]',
                message,
            )
            message = re.sub(
                r'(?i)(/bot)\d+:[A-Za-z0-9_-]{20,}',
                r'\1[REDACTED]',
                message,
            )
            record.msg = message
            record.args = ()
        except Exception:
            pass
        return True


_credential_redaction_filter = _CredentialRedactionFilter()
for _handler in logging.getLogger().handlers:
    _handler.addFilter(_credential_redaction_filter)

# HTTP debug logs include full request URLs, which may contain Telegram and
# metadata-provider credentials. Keep transport libraries quiet in production.
for _quiet_logger_name in (
    "httpx",
    "httpcore",
    "urllib3",
    "telegram",
    "aiohttp.client",
):
    logging.getLogger(_quiet_logger_name).setLevel(logging.WARNING)
logger = logging.getLogger(__name__)

# ==================== CACHING ====================
from services.bot_reliability import (
    ThreadSafeFastCache as FastCache,
    TieredConnectionGate,
    cached_search_lookup,
    format_file_extra_display,
    is_valid_temp_link_token,
)

search_cache = FastCache(ttl_seconds=30, max_entries=1024)  # 30 Seconds cache for SQL/Fuzzy searches
api_movies_cache = FastCache(ttl_seconds=30, max_entries=512) # 30 Seconds cache for Web App Home
poster_cache = FastCache(ttl_seconds=3600, max_entries=160)

# Toggle lightweight search-stage timing instrumentation with env var SEARCH_TIMING=1
SEARCH_TIMING_ENABLED = os.environ.get('SEARCH_TIMING', '0') == '1'
GOOGLE_SUGGESTION_TIMEOUT_SECONDS = 1.5
SEARCH_POSTER_TIMEOUT_SECONDS = 2.0
GEMINI_RECONCILIATION_TIMEOUT_SECONDS = 25
SUPERBATCH_IDENTITY_TIMEOUT_SECONDS = 35
SUPERBATCH_MOVIE_TIMEOUT_SECONDS = 100
SUPERBATCH_IDENTIFICATION_TOTAL_TIMEOUT_SECONDS = 300
AUTO_BATCH_MAX_ATTEMPTS = 5
AUTO_BATCH_AMBIGUOUS_MAX_ATTEMPTS = 2
BATCH_RECOVERY_ITEM_TIMEOUT_SECONDS = 180

# ==================== 2. AB IMDB CHECK KAREIN (AB YE SAFE HAI) ====================
try:
    from imdb import Cinemagoer
    try:
        ia = Cinemagoer()
    except Exception as e:
        logger.warning(f"Cinemagoer initialization failed: {e}")
        ia = None
except ImportError:
    # Ab logger define ho chuka hai, toh yeh error nahi dega
    logger.warning("imdb (cinemagoer) module not found. Run: pip install cinemagoer")
    ia = None

# ==================== 3. BAAKI IMPORTS ====================
# Third-party imports
from bs4 import BeautifulSoup
import telegram
import psycopg2
from flask import Flask, request, session, g
import google.generativeai as genai
from googleapiclient.discovery import build
from fuzzywuzzy import process, fuzz
from telegram import Update, ReplyKeyboardRemove, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application,
    CommandHandler,
    MessageHandler,
    BaseUpdateProcessor,
    filters,
    ContextTypes,
    ConversationHandler,
    CallbackQueryHandler
)

def get_safe_font(text, style=None):
    """
    Normal text ko Premium Fonts mein convert karta hai.
    """
    if not text:
        return ""
    
    # 1. Bold Italic (𝑲𝒂𝒍𝒌𝒊 𝟐𝟖𝟗𝟖 𝑨𝑫)
    def to_bold_italic(s):
        result = ""
        for char in s:
            if 'a' <= char <= 'z': result += chr(0x1D482 + ord(char) - ord('a'))
            elif 'A' <= char <= 'Z': result += chr(0x1D468 + ord(char) - ord('A'))
            elif '0' <= char <= '9': result += chr(0x1D7CE + ord(char) - ord('0'))
            else: result += char
        return result

    return to_bold_italic(text)
# ==================== GLOBAL VARIABLES ====================
BATCH_18_SESSION = {'active': False, 'admin_id': None, 'files': []}

background_tasks = set()

DEFAULT_POSTER = os.environ.get(
    "DEFAULT_POSTER",
    "https://i.imgur.com/6XK4F6K.png"  # fallback placeholder
)
# ==================== CONVERSATION STATES (YEH MISSING HAI) ====================
WAITING_FOR_NAME, CONFIRMATION = range(2)
SEARCHING, REQUESTING, MAIN_MENU, REQUESTING_FROM_BUTTON = range(2, 6)
PUBLIC_BOT_COMMANDS = [
    BotCommand('start', 'Open the FlimfyBox menu'),
    BotCommand('search', 'Find a movie or series'),
    BotCommand('genres', 'Browse by genre'),
    BotCommand('help', 'How to use FlimfyBox'),
]
# ================= CONFIGURATION =================
# ================= CONFIGURATION =================
DEFAULT_ANIME_CHANNEL_ID = "-1003523910286"
ANIME_CHANNEL_ID = (
    os.environ.get("ANIME_CHANNEL_ID", DEFAULT_ANIME_CHANNEL_ID).strip()
    or DEFAULT_ANIME_CHANNEL_ID
)

_TMDB_GENRE_ID_MAP = {
    12: "Adventure",
    14: "Fantasy",
    16: "Animation",
    18: "Drama",
    27: "Horror",
    28: "Action",
    35: "Comedy",
    36: "History",
    37: "Western",
    53: "Thriller",
    80: "Crime",
    99: "Documentary",
    878: "Sci-Fi",
    9648: "Mystery",
    10402: "Music",
    10749: "Romance",
    10751: "Family",
    10752: "War",
    10759: "Action & Adventure",
    10762: "Kids",
    10765: "Sci-Fi & Fantasy",
    10768: "War & Politics",
}


def _get_anime_channel_ids():
    """Return configured Anime channel ID(s), honoring ANIME_CHANNEL_ID env override."""
    raw = os.environ.get("ANIME_CHANNEL_ID", "").strip()
    if raw:
        channels = [ch.strip() for ch in raw.split(",") if ch.strip()]
        if channels:
            return channels
    fallback = str(ANIME_CHANNEL_ID or DEFAULT_ANIME_CHANNEL_ID).strip()
    return [fallback] if fallback else []


def _get_broadcast_channel_ids():
    """Return configured standard broadcast channel ID(s) from BROADCAST_CHANNELS."""
    raw = os.environ.get("BROADCAST_CHANNELS", "")
    return [ch.strip() for ch in raw.split(",") if ch.strip()]


def _is_anime_post(category="", genre="", language="", content_type=""):
    """Return True when a movie/series should be posted to the Anime channel."""
    cat_low = str(category or "").strip().lower()
    ct_low = str(content_type or "").strip().lower()
    genre_low = str(genre or "").strip().lower()
    lang_low = str(language or "").strip().lower()

    if any(tok in cat_low for tok in ("anime", "cartoon", "animation")):
        return True
    if any(tok in ct_low for tok in ("anime", "cartoon", "animation")):
        return True
    if any(tok in genre_low for tok in ("anime", "isekai", "shonen", "shojo", "seinen", "donghua")):
        return True

    if "animation" in genre_low:
        lang_tokens = {
            tok.strip()
            for tok in re.split(r"[^a-z]+", lang_low)
            if tok.strip()
        }
        if lang_tokens & {"japanese", "japan", "ja", "jp", "jap"}:
            return True

    return False


def _resolve_post_target_channels(category="", genre="", language="", content_type=""):
    """Resolve (target_channels, is_anime) for all channel posting handlers."""
    is_anime = _is_anime_post(
        category=category,
        genre=genre,
        language=language,
        content_type=content_type,
    )
    if is_anime:
        return _get_anime_channel_ids(), True
    return _get_broadcast_channel_ids(), False
# =================================================

async def post_to_topic_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Channel par post karo + DB mein save karo (Restore ke liye)
    """
    user_id = update.effective_user.id
    if not is_admin(user_id):
        return

    # --- 1. MOVIE SEARCH ---
    movie_search_name = " ".join(context.args).strip() if context.args else ""

    conn = get_db_connection()
    if not conn:
        await update.message.reply_text("❌ Database connection failed.")
        return

    cursor = conn.cursor()

    query = """
        SELECT id, title, year, rating, genre, 
               poster_url, description, category, seasons_data,
               language, content_type
        FROM movies
    """

    if movie_search_name:
        cursor.execute(
            query + " WHERE title ILIKE %s LIMIT 1",
            (f"%{movie_search_name}%",)
        )
    elif BATCH_SESSION.get('active'):
        cursor.execute(
            query + " WHERE id = %s",
            (BATCH_SESSION['movie_id'],)
        )
    else:
        await update.message.reply_text(
            "❌ Naam batao!\nExample: `/post Pushpa`",
            parse_mode='Markdown'
        )
        cursor.close()
        close_db_connection(conn)
        return

    movie_data = cursor.fetchone()
    qrows = []
    if movie_data and hasattr(cursor, "fetchall"):
        try:
            cursor.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_data[0],))
            qrows = cursor.fetchall()
        except Exception:
            qrows = []
    cursor.close()
    close_db_connection(conn)

    if not movie_data:
        await update.message.reply_text("❌ Movie nahi mili database mein.")
        return

    # --- 2. DATA UNPACK ---
    movie_id, title, year, rating, genre, poster_url, description, category, seasons_data = movie_data[:9]
    movie_language = movie_data[9] if len(movie_data) > 9 else ""
    movie_content_type = movie_data[10] if len(movie_data) > 10 else ""
    
    import re
    if movie_search_name and seasons_data:
        season_match = re.search(r'(?i)season\s*(\d+)|s(\d+)', movie_search_name)
        if season_match:
            s_num = season_match.group(1) or season_match.group(2)
            s_num_str = str(int(s_num))
            if s_num_str in seasons_data:
                s_info = seasons_data[s_num_str]
                if s_info.get("year"): year = s_info["year"]
                if s_info.get("poster"): poster_url = s_info["poster"]
                title = f"{title} (Season {s_num_str})"

    # --- 3. TARGET CHANNEL SELECTION ---
    cat_lower = str(category or "").lower()
    target_channels, is_anime_target = _resolve_post_target_channels(
        category=category,
        genre=genre,
        language=movie_language,
        content_type=movie_content_type,
    )

    if not target_channels:
        await update.message.reply_text("❌ No channels configured for posting.")
        return

    # --- 4. MISSING DATA HANDLE ---
    final_photo = (
        poster_url
        if poster_url and poster_url != 'N/A'
        else DEFAULT_POSTER
    )
    res_list = sorted(
        list(set(
            re.search(r'(\d{3,4}p)', r[0]).group(1)
            for r in qrows
            if r and r[0] and re.search(r'(\d{3,4}p)', r[0])
        )),
        key=lambda x: int(x.replace('p', '')),
        reverse=True,
    )

    # --- 5. CAPTION (Option 1: Cinema Minimal) ---
    caption = build_cinema_channel_caption(
        title=title,
        year=year,
        genre=genre,
        language=movie_language or "Hindi",
        resolutions=res_list or ["1080p", "720p", "480p"],
        rating=rating,
        icon="🔞" if "adult" in cat_lower else "🎬",
    )

    # --- 6. KEYBOARD BUTTONS ---
    secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
    
    keyboard_data = {
        "inline_keyboard": [
            [
                {"text": "📤 Click Here To Download 📤", "url": secure_url}
            ],
            [
                {"text": "Join Channel", "url": FILMFYBOX_CHANNEL_URL}
            ]
        ]
    }

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)
        ],
        [
            InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)
        ]
    ])

    # --- 7. POST SEND (Anti-Block Mode) ---
    # 👇 PER-CHANNEL DUPLICATE CHECK — 7 din me same target channel me post hui ho to skip
    if is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
        await update.message.reply_text(
            f"⏭️ **{title}** pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.",
            parse_mode='Markdown'
        )
        return

    try:
        # Pehle image download karne ki koshish karo
        downloaded_poster = await get_poster_bytes(final_photo)

        # Agar download fail ho jaye, tabhi URL use karo (Fallback)
        photo_source = downloaded_poster if downloaded_poster else final_photo
        photo_to_send = await make_landscape_poster(photo_source)

        sent_records = []
        failed_errors = []
        for chat_id_str in target_channels:
            try:
                chat_id = int(chat_id_str)
                if hasattr(photo_to_send, 'read'):
                    photo_to_send.seek(0)
                sent = await context.bot.send_photo(
                    chat_id            = chat_id,
                    photo              = photo_to_send,
                    caption            = caption,
                    parse_mode         = 'HTML',
                    reply_markup       = keyboard
                )
                if sent:
                    sent_records.append((chat_id, sent))
            except Exception as e:
                logger.error(f"Failed to post to {chat_id_str}: {e}")
                failed_errors.append(f"{chat_id_str}: {e}")

        if not sent_records:
            err_detail = failed_errors[0] if failed_errors else "Unknown Telegram error"
            await update.message.reply_text(
                f"❌ **{title}** post nahi ho paya.\nError: `{err_detail}`",
                parse_mode='Markdown'
            )
            return

        # --- 8. DB SAVE (Restore ke liye) ---
        try:
            bot_info = await context.bot.get_me()
            post_content_type = (
                "adult"  if "adult"    in cat_lower else
                "anime"  if is_anime_target else
                "series" if "series"   in cat_lower else
                "movies"
            )
            for posted_chat_id, sent_msg in sent_records:
                save_post_to_db(
                    movie_id      = movie_id,
                    channel_id    = posted_chat_id,
                    message_id    = sent_msg.message_id,
                    bot_username  = bot_info.username,
                    caption       = caption,
                    media_file_id = final_photo,
                    media_type    = "photo",
                    keyboard_data = keyboard_data,
                    topic_id      = None,
                    content_type  = post_content_type
                )
            save_status = "💾 DB mein save hua ✅"
        except Exception as save_err:
            logger.warning(f"Post DB save failed (non-critical): {save_err}")
            save_status = "⚠️ DB save nahi hua"

        target_label = "Anime Channel" if is_anime_target else f"{len(sent_records)}/{len(target_channels)} channel(s)"
        await update.message.reply_text(
            f"✅ **{title}** posted to {target_label}\n"
            f"{save_status}",
            parse_mode='Markdown'
        )

    except Exception as e:
        logger.error(f"Post failed: {e}")
        await update.message.reply_text(f"❌ Post Error: {e}")

# ==================== ENVIRONMENT VARIABLES ====================
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY")
DATABASE_URL = os.environ.get('DATABASE_URL')
TMDB_API_KEY = os.environ.get("TMDB_API_KEY")
try:
    GLOBAL_CHAT_GROUP_ID = int(os.environ.get('GLOBAL_CHAT_GROUP_ID', '-1004327792876'))
except (TypeError, ValueError):
    GLOBAL_CHAT_GROUP_ID = None
    logger.error('GLOBAL_CHAT_GROUP_ID is invalid; Telegram Global Chat relay is disabled.')
GLOBAL_CHAT_RELAY_BOT_TOKEN = (
    os.environ.get('GLOBAL_CHAT_RELAY_BOT_TOKEN') or TELEGRAM_BOT_TOKEN
)
# Keep the Telegram Web App endpoint configurable. The old Render service was
# still hard-coded in several buttons, so Telegram opened the retired Mini App.
def normalize_mini_app_url(value: str) -> str:
    """Keep Telegram buttons on the current Mini App host and route."""
    fallback = 'https://flimfybox-bot-yht0.onrender.com/webapp'
    candidate = (value or '').strip()
    if not candidate:
        return fallback
    parsed = urlparse(candidate)
    if not parsed.scheme or not parsed.netloc:
        return fallback
    hostname = (parsed.hostname or '').lower()
    if hostname == 'flimfybox-bot-yht0.onrender.com':
        parsed = parsed._replace(netloc='flimfybox-bot-yht0.onrender.com')
    if not parsed.path or parsed.path == '/':
        parsed = parsed._replace(path='/webapp')
    return urlunparse(parsed).rstrip('/')


WEB_APP_URL = normalize_mini_app_url(
    os.environ.get('WEB_APP_URL', 'https://flimfybox-bot-yht0.onrender.com/webapp')
)
# Keep dedicated DB capacity for interactive bot search/file delivery and Mini App
# web requests while capping background workers so they can never starve users.
def _env_int_clamped(name: str, default: int, minimum: int, maximum: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except (TypeError, ValueError):
        value = default
    return max(minimum, min(value, maximum))

DB_POOL_MAX_CONNECTIONS = _env_int_clamped('DB_POOL_MAX_CONNECTIONS', 16, 8, 32)
DB_POOL_WEB_RESERVED_CONNECTIONS = _env_int_clamped(
    'DB_POOL_WEB_RESERVED_CONNECTIONS', 3, 1, max(1, DB_POOL_MAX_CONNECTIONS - 4)
)
DB_POOL_BG_MAX_CONNECTIONS = _env_int_clamped(
    'DB_POOL_BG_MAX_CONNECTIONS', 2, 1, max(1, DB_POOL_MAX_CONNECTIONS - DB_POOL_WEB_RESERVED_CONNECTIONS - 3)
)
DB_POOL_ACQUIRE_TIMEOUT_SECONDS = 4.0
DB_POOL_BG_ACQUIRE_TIMEOUT_SECONDS = 1.5
_db_pool_gate = TieredConnectionGate(
    max_connections=DB_POOL_MAX_CONNECTIONS,
    web_reserved=DB_POOL_WEB_RESERVED_CONNECTIONS,
    background_max=DB_POOL_BG_MAX_CONNECTIONS,
)

# 👇👇👇 START COPY HERE 👇👇👇
db_pool = None
_db_pool_init_lock = threading.Lock()
_db_pool_last_init_attempt = 0.0
_db_pool_last_init_error = ""
_DB_POOL_RETRY_COOLDOWN_SECONDS = 3.0
_db_checkout_tls = threading.local()
_startup_complete = threading.Event()
_shutdown_requested = threading.Event()


def _sanitize_db_error(err) -> str:
    """Return a concise, credential-free DB error label for logs and admin replies."""
    if err is None:
        return ""
    if isinstance(err, str):
        raw = err
        prefix = ""
    else:
        raw = str(err or "")
        prefix = type(err).__name__
    first_line = (raw.splitlines()[0] if raw else "").strip()
    first_line = re.sub(r'postgres(?:ql)?://\S+', '[redacted-dsn]', first_line, flags=re.IGNORECASE)
    first_line = re.sub(r'(password|passwd|pwd)\s*=\s*\S+', r'\1=[redacted]', first_line, flags=re.IGNORECASE)
    if len(first_line) > 120:
        first_line = first_line[:117] + "..."
    if prefix and first_line and not first_line.startswith(prefix):
        return f"{prefix}: {first_line}"
    return first_line or prefix


def _ensure_db_pool(force: bool = False):
    """Lazily initialize or self-heal the shared psycopg2 ThreadedConnectionPool."""
    global db_pool, _db_pool_last_init_attempt, _db_pool_last_init_error
    if db_pool is not None:
        return db_pool
    if _shutdown_requested.is_set():
        return None
    pool_url = DATABASE_URL
    if not pool_url:
        _db_pool_last_init_error = "DATABASE_URL not configured"
        return None
    with _db_pool_init_lock:
        if db_pool is not None:
            return db_pool
        if _shutdown_requested.is_set():
            return None
        now = time.monotonic()
        if (
            not force
            and _db_pool_last_init_attempt
            and (now - _db_pool_last_init_attempt) < _DB_POOL_RETRY_COOLDOWN_SECONDS
        ):
            return None
        _db_pool_last_init_attempt = now
        try:
            # Start with minconn=1 so idle/test instances do not hold multiple
            # dead sockets open, and enable TCP keepalives to detect dropped peers.
            try:
                pool_obj = psycopg2.pool.ThreadedConnectionPool(
                    1, DB_POOL_MAX_CONNECTIONS,
                    dsn=pool_url,
                    connect_timeout=10,
                    keepalives=1,
                    keepalives_idle=30,
                    keepalives_interval=10,
                    keepalives_count=5,
                )
            except TypeError:
                pool_obj = psycopg2.pool.ThreadedConnectionPool(
                    1, DB_POOL_MAX_CONNECTIONS,
                    dsn=pool_url,
                    connect_timeout=10,
                )
            db_pool = pool_obj
            _db_pool_last_init_error = ""
            logger.info(
                "✅ Database Connection Pool Created (max=%s; web_reserved=%s; bg_cap=%s; interactive_bot=%s)",
                DB_POOL_MAX_CONNECTIONS,
                DB_POOL_WEB_RESERVED_CONNECTIONS,
                DB_POOL_BG_MAX_CONNECTIONS,
                _db_pool_gate.bot_max,
            )
            return db_pool
        except Exception as e:
            _db_pool_last_init_error = _sanitize_db_error(e)
            logger.error("❌ Error creating pool: %s", _db_pool_last_init_error)
            return None


_ensure_db_pool(force=True)
# 👆👆👆 END COPY HERE 👆👆👆
BLOGGER_API_KEY = os.environ.get('BLOGGER_API_KEY')
BLOG_ID = os.environ.get('BLOG_ID')
UPDATE_SECRET_CODE = os.environ.get('UPDATE_SECRET_CODE')

if not TELEGRAM_BOT_TOKEN:
    logger.error("TELEGRAM_BOT_TOKEN environment variable is not set")
    raise ValueError("TELEGRAM_BOT_TOKEN is not set.")

if not DATABASE_URL:
    logger.error("DATABASE_URL environment variable is not set")
    raise ValueError("DATABASE_URL is not set.")

if not TMDB_API_KEY:
    logger.error("TMDB_API_KEY environment variable is not set")
    raise ValueError("TMDB_API_KEY is not set.")

if not UPDATE_SECRET_CODE:
    logger.error("UPDATE_SECRET_CODE environment variable is not set")
    raise ValueError("UPDATE_SECRET_CODE is not set.")
_admin_id = os.environ.get('ADMIN_USER_ID', '8675088364')
ADMIN_USER_ID = int(_admin_id) if _admin_id.isdigit() else 8675088364

# Dono accounts — main bot owner + userbot — dono ko full admin access
ADMIN_IDS = [ADMIN_USER_ID, 8438574164]
ADMIN_USERNAME = os.environ.get('ADMIN_USERNAME', 'Ownermahi')  # Admin ka Telegram username

def is_admin(user_id: int) -> bool:
    """Check karo ki user owner/admin hai ya nahi (dono accounts)"""
    return user_id in ADMIN_IDS

GROUP_CHAT_ID = os.environ.get('GROUP_CHAT_ID')
ADMIN_CHANNEL_ID = os.environ.get('ADMIN_CHANNEL_ID')

# ==================== DYNAMIC FSUB SYSTEM ====================
ACTIVE_FSUB = {
    'id': os.environ.get('REQUIRED_CHANNEL_ID', '-1003916450868'),
    'url': 'https://t.me/FlimfyBoxx' 
}
BACKUP_FSUB_LIST = [
    {'id': '-1003916450868', 'url': 'https://t.me/FlimfyBoxx'}, 
    {'id': '-1002222222222', 'url': 'https://t.me/BackupChannel2'}  
]
# =============================================================

# 👇👇 YAHAN YE EK LINE PASTE KAR DO 👇👇
FILMFYBOX_CHANNEL_URL = ACTIVE_FSUB['url']

# 📢 Update/Backup Channel (search results, not-found message, etc. me use hoga)
UPDATE_CHANNEL_URL = "https://t.me/FlimfyBoxBackUp"


def build_cinema_channel_caption(
    title,
    year=None,
    genre=None,
    language=None,
    resolutions=None,
    rating=None,
    quality_tag="V2 HQ-HDTC",
    icon="🎬",
    backup_url=None,
    note=None,
    extra_html=None,
):
    """Build Option 1 (Cinema Minimal) Telegram HTML channel post caption."""
    raw_title = str(title or "Unknown Title").strip()
    safe_title = html_escape(raw_title.upper())

    raw_year = str(year or "").strip()
    year_part = ""
    if raw_year and raw_year.lower() not in {"n/a", "none", "null", "unknown", "0"}:
        year_part = f" <code>({html_escape(raw_year)})</code>"

    raw_genre = str(genre or "").strip()
    genre_items = [
        html_escape(part.strip())
        for part in re.split(r"[,•|/]+", raw_genre)
        if part.strip() and part.strip().lower() not in {"n/a", "none", "unknown"}
    ]
    genre_display = " • ".join(genre_items) if genre_items else "Drama"

    raw_lang = str(language or "").strip()
    if not raw_lang or raw_lang.lower() in {"n/a", "none", "unknown"}:
        raw_lang = "Hindi"
    lang_display = html_escape(raw_lang)

    if isinstance(resolutions, (list, tuple, set)):
        res_items = [str(r).strip() for r in resolutions if str(r).strip()]
    else:
        raw_res = str(resolutions or "").strip()
        res_items = [
            part.strip()
            for part in re.split(r"[|•,]+", raw_res)
            if part.strip()
        ]
    if not res_items:
        res_items = ["1080p", "720p", "480p"]
    res_display = " • ".join(f"<code>{html_escape(r)}</code>" for r in res_items)
    safe_quality_tag = html_escape(str(quality_tag or "").strip())
    quality_line = f"{res_display} <i>({safe_quality_tag})</i>" if safe_quality_tag else res_display

    raw_rating = str(rating or "").strip()
    cleaned_rating = re.sub(r"/\s*10\s*$", "", raw_rating, flags=re.IGNORECASE).strip()
    if not cleaned_rating or cleaned_rating.lower() in {"n/a", "none", "null", "0", "0.0", "nan", "unknown"}:
        rating_display = "★ Pending"
    else:
        rating_display = f"★ {html_escape(cleaned_rating)}/10"

    safe_icon = html_escape(str(icon or "🎬"))
    target_backup = html_escape(str(backup_url or UPDATE_CHANNEL_URL), quote=True)
    note_str = str(note or "").strip()
    note_line = f"✨ <i>{html_escape(note_str)}</i>\n" if note_str else ""
    extra_block = f"{extra_html}\n" if extra_html else ""

    return (
        f"<blockquote>"
        f"{safe_icon} <b>{safe_title}</b>{year_part}\n\n"
        f"{note_line}"
        f"✦ <b>Genre:</b> {genre_display}\n"
        f"✦ <b>Audio:</b> {lang_display}\n"
        f"✦ <b>Quality:</b> {quality_line}\n"
        f"✦ <b>IMDb:</b> {rating_display}\n\n"
        f"━━━━━━━━━━━━━━━\n"
        f"{extra_block}"
        f"🔔 <b>Backup:</b> <a href='{target_backup}'>Join FlimfyBox Backup</a>\n"
        f"<b>⬇ Tap below to download</b>"
        f"</blockquote>"
    )


REQUIRED_GROUP_ID = os.environ.get('REQUIRED_GROUP_ID', '-1003930961567')
FILMFYBOX_GROUP_URL = 'https://t.me/+dxaCr_cMmGpkYTFl'
REQUEST_CHANNEL_ID = os.environ.get('REQUEST_CHANNEL_ID', '-1003078990647')
DUMP_CHANNEL_ID = os.environ.get('DUMP_CHANNEL_ID', '-1003893346701')
START_GIF_CHANNEL_ID = -1003893346701
START_GIF_MESSAGE_ID = 62
DUMP_CHANNEL_IDS = tuple(
    int(value.strip())
    for value in DUMP_CHANNEL_ID.split(',')
    if value.strip().lstrip('-').isdigit()
)

def get_primary_dump_channel_id() -> int:
    """Return the first configured dump channel for source-message copies."""
    if not DUMP_CHANNEL_IDS:
        raise ValueError("DUMP_CHANNEL_ID must contain at least one numeric Telegram chat ID")
    return DUMP_CHANNEL_IDS[0]
FORCE_JOIN_ENABLED = False

# ✅ NEW ENVIRONMENT VARIABLES FOR MULTI-CHANNEL & AI
CLAUDE_API_KEY = os.environ.get("CLAUDE_API_KEY")  # ✅ NEW: Claude API Key
STORAGE_CHANNELS = os.environ.get("STORAGE_CHANNELS", "-1003823464401")  # ✅ NEW: Backup Channels List

# Verified users cache (Taaki baar baar API call na ho)
verified_users = {}
VERIFICATION_CACHE_TIME = 3600  # 1 Hour

# --- Random GIF IDs for Search Failure ---
SEARCH_ERROR_GIFS = [
    'https://media.giphy.com/media/26hkhKd2Cp5WMWU1O/giphy.gif',
    'https://media.giphy.com/media/3o7aTskHEUdgCQAXde/giphy.gif',
    'https://media.giphy.com/media/l2JhkHg5y5tW3wO3u/giphy.gif',
    'https://media.giphy.com/media/14uQ3cOFteDaU/giphy.gif',
    'https://media.giphy.com/media/xT9IgG50Fb7Mi0prBC/giphy.gif',
    'https://media.giphy.com/media/3o7abB06u9bNzA8lu8/giphy.gif',
    'https://media.giphy.com/media/3o7qDP7gNY08v4wYLy/giphy.gif',
]

# Rate limiting dictionary
user_last_request = defaultdict(lambda: datetime.min)

# ===== Configurable rate-limiting and fuzzy settings =====
REQUEST_COOLDOWN_MINUTES = int(os.environ.get('REQUEST_COOLDOWN_MINUTES', '10'))
SIMILARITY_THRESHOLD = int(os.environ.get('SIMILARITY_THRESHOLD', '80'))
MAX_REQUESTS_PER_MINUTE = int(os.environ.get('MAX_REQUESTS_PER_MINUTE', '10'))

# Auto-delete tracking
messages_to_auto_delete = defaultdict(list)

# ✅ NEW GLOBAL VARIABLES FOR BATCH SESSION
BATCH_SESSION = {
    'active': False, 'movie_id': None, 'movie_title': None,
    'file_count': 0, 'admin_id': None, 'batch_id': None,
    'identity_reviewed_movie_id': None,
}
SUPER_BATCH_SESSION = {
    'active': False, 'admin_id': None, 'files': [],
    'batch_id': None, 'status': 'idle',
}
_SUPERBATCH_FINALIZATION_LOCK = asyncio.Lock()


def _reset_movie_batch_session():
    BATCH_SESSION.update({
        'active': False, 'movie_id': None, 'movie_title': None,
        'file_count': 0, 'admin_id': None, 'batch_id': None,
        'year': '', 'category': '', 'language': '',
        'extracted_thumb': None, 'identity_reviewed_movie_id': None,
    })


def _reset_superbatch_session(batch_id=None):
    if batch_id is not None and SUPER_BATCH_SESSION.get("batch_id") != batch_id:
        return
    SUPER_BATCH_SESSION.update({
        "active": False, "admin_id": None, "files": [],
        "batch_id": None, "status": "idle", "closing_update_id": None,
    })


def _has_valid_active_movie_batch():
    """Return True if BATCH_SESSION is genuinely active; auto-heal corrupt zombie state."""
    if not BATCH_SESSION.get("active"):
        return False
    if BATCH_SESSION.get("movie_id") is None and not BATCH_SESSION.get("batch_id"):
        logger.warning("Auto-healing corrupt active BATCH_SESSION with no movie_id or batch_id")
        _reset_movie_batch_session()
        return False
    return True


class BatchUploadCoordinator:
    """Tracks accepted uploads and the completion boundary for each batch."""

    def __init__(self):
        self._sessions = {}
        self._update_sessions = {}

    @staticmethod
    def _update_key(admin_id, update_id):
        return (admin_id, update_id) if update_id is not None else None

    def session_for_update(self, update):
        user = getattr(update, "effective_user", None)
        update_id = getattr(update, "update_id", None)
        if not user:
            return None
        key = self._update_key(user.id, update_id)
        if key and key in self._update_sessions:
            return self._update_sessions[key]
        return self._sessions.get(user.id)

    def begin(
        self, admin_id, movie_id, start_update_id=None, *,
        kind="movie", batch_id=None, starting=False,
    ):
        previous = self._sessions.get(admin_id)
        same_batch = (
            batch_id is None
            or not previous
            or previous.get("batch_id") in (None, batch_id)
        )
        if (
            previous
            and not previous.get("start_failed")
            and not previous.get("finalization_started")
            and previous.get("closing_update_id") is None
            and previous.get("kind") == kind
            and same_batch
        ):
            previous.update({
                "movie_id": movie_id if movie_id is not None else previous.get("movie_id"),
                "kind": kind,
                "batch_id": batch_id or previous.get("batch_id"),
                "starting": starting,
                "start_failed": False,
                "status": "starting" if starting else "collecting",
            })
            if start_update_id is not None:
                previous["start_update_id"] = start_update_id
            if not starting and previous.get("ready"):
                previous["ready"].set()
            return previous

        if previous and previous.get("ready") and not previous["ready"].is_set():
            previous["ready"].set()

        session = {
            "admin_id": admin_id,
            "movie_id": movie_id,
            "start_update_id": start_update_id,
            "kind": kind,
            "batch_id": batch_id,
            "starting": starting,
            "start_failed": False,
            "pending": {},
            "closing_update_id": None,
            "finalization_started": False,
            "ready": asyncio.Event(),
            "active": kind == "super",
            "files": [],
            "status": "starting" if starting else "collecting",
        }
        if not starting:
            session["ready"].set()
        self._sessions[admin_id] = session
        return session

    def mark_failed(self, admin_id, session=None):
        """Mark a starting/active session failed, unblock waiters, and evict it from _sessions."""
        current = self._sessions.get(admin_id)
        target = session or current
        if target:
            target["start_failed"] = True
            target["active"] = False
            target["starting"] = False
            target["status"] = "failed"
            if target.get("ready"):
                target["ready"].set()
        if current is not None and (session is None or current is session):
            self._sessions.pop(admin_id, None)
        return target

    def reconcile_movie_session(self, admin_id):
        """Ensure coordinator holds a valid ready movie session whenever BATCH_SESSION is active for admin_id."""
        if not _has_valid_active_movie_batch() or BATCH_SESSION.get("admin_id") != admin_id:
            return None
        session = self._sessions.get(admin_id)
        active_movie_id = BATCH_SESSION.get("movie_id")
        active_batch_id = BATCH_SESSION.get("batch_id")
        needs_rebind = (
            not session
            or session.get("kind") != "movie"
            or session.get("start_failed")
            or session.get("finalization_started")
            or (
                active_movie_id is not None
                and session.get("movie_id") not in (None, active_movie_id)
            )
            or (
                active_batch_id is not None
                and session.get("batch_id") not in (None, active_batch_id)
            )
        )
        if needs_rebind:
            logger.warning(
                "Reconciling drifted movie batch coordinator session for admin=%s movie_id=%s batch_id=%s",
                admin_id, active_movie_id, active_batch_id,
            )
            if session and session.get("ready"):
                session["ready"].set()
            self._sessions.pop(admin_id, None)
            session = self.begin(
                admin_id, active_movie_id, None,
                kind="movie", batch_id=active_batch_id, starting=False,
            )
        else:
            if active_movie_id is not None and session.get("movie_id") is None:
                session["movie_id"] = active_movie_id
            if active_batch_id and not session.get("batch_id"):
                session["batch_id"] = active_batch_id
            if session.get("starting"):
                session["starting"] = False
            if session.get("ready") and not session["ready"].is_set():
                session["ready"].set()
        return session

    def force_clear(self, admin_id):
        """Force-clear any coordinator session for admin_id and unblock waiters."""
        if admin_id is None:
            return None
        session = self._sessions.pop(admin_id, None)
        if session:
            session["active"] = False
            session["starting"] = False
            if session.get("ready"):
                session["ready"].set()
            for future in list((session.get("pending") or {}).values()):
                if future is not None and not future.done():
                    future.set_result(None)
            session["pending"] = {}
            stale_keys = [
                key for key, mapped in self._update_sessions.items()
                if mapped is session
            ]
            for key in stale_keys:
                self._update_sessions.pop(key, None)
        return session

    def reserve_superbatch(self, admin_id, start_update_id):
        session = self._sessions.get(admin_id)
        if (
            session
            and session.get("kind") == "super"
            and not session.get("start_failed")
            and not session.get("finalization_started")
            and session.get("closing_update_id") is None
            and (session.get("starting") or session.get("active"))
        ):
            session["duplicate_start_update_id"] = start_update_id
            return session
        return self.begin(
            admin_id, None, start_update_id, kind="super",
            batch_id=str(uuid.uuid4()), starting=True,
        )

    @staticmethod
    def _command(message):
        text = str(getattr(message, "text", "") or "").strip()
        match = re.match(r"^/([A-Za-z0-9_]+)(?:@\w+)?(?:\s|$)", text)
        return match.group(1).casefold() if match else ""

    @staticmethod
    def _is_done_command(message):
        return BatchUploadCoordinator._command(message) == "done"

    @staticmethod
    def _is_superdone_command(message):
        return BatchUploadCoordinator._command(message) == "superdone"

    @staticmethod
    def _is_upload(message):
        return bool(
            getattr(message, "document", None)
            or getattr(message, "video", None)
        )

    def admit_update(self, update):
        """Record batch update ordering before it can wait on the concurrency limit."""
        user = getattr(update, "effective_user", None)
        message = getattr(update, "effective_message", None)
        if not user or not message or not self._is_private_message(message):
            return None

        command = self._command(message)
        update_id = getattr(update, "update_id", None)
        if command == "superbatch" and update_id is not None and user.id in ADMIN_IDS:
            # A normal movie batch still owns the shared manual-save session.
            # SuperBatch processing does not, so another SuperBatch can safely
            # be collected while an earlier one is being finalized.
            if _has_valid_active_movie_batch():
                key = self._update_key(user.id, update_id)
                self._update_sessions[key] = None
                return (None, update_id, None, user.id)
            session = self.reserve_superbatch(user.id, update_id)
            key = self._update_key(user.id, update_id)
            if key:
                self._update_sessions[key] = session
            return (session, update_id, None, user.id)
        if command == "superdone" and update_id is not None and user.id in ADMIN_IDS:
            session = self._sessions.get(user.id)
            if (
                not session
                or session.get("kind") != "super"
                or session.get("start_failed")
                or not session.get("active")
            ):
                session = None
            else:
                if session["closing_update_id"] is None:
                    session["closing_update_id"] = update_id
                if SUPER_BATCH_SESSION.get("batch_id") == session.get("batch_id"):
                    SUPER_BATCH_SESSION["closing_update_id"] = update_id
                    SUPER_BATCH_SESSION["status"] = "closing"
            key = self._update_key(user.id, update_id)
            if key:
                self._update_sessions[key] = session
            return (session, update_id, None, user.id)
        if command in ("batch", "batchid") and update_id is not None and user.id in ADMIN_IDS:
            existing = self._sessions.get(user.id)
            if (
                existing is None
                or existing.get("start_failed")
                or existing.get("finalization_started")
                or existing.get("closing_update_id") is not None
                or not self._session_is_active(existing, user.id)
            ):
                if existing is not None:
                    self._sessions.pop(user.id, None)
                self.begin(
                    user.id, None, update_id, kind="movie",
                    batch_id=str(uuid.uuid4()), starting=True,
                )
            return None

        session = self._sessions.get(user.id)
        if update_id is None:
            return None
        if command == "done" and user.id in ADMIN_IDS:
            if _has_valid_active_movie_batch() and BATCH_SESSION.get("admin_id") == user.id:
                session = self.reconcile_movie_session(user.id)
        if (
            session
            and session.get("start_failed")
            and self._is_upload(message)
        ):
            self._sessions.pop(user.id, None)
            session = None
        if session is None and self._is_upload(message) and user.id in ADMIN_IDS:
            if not (
                _has_valid_active_movie_batch()
                or SUPER_BATCH_SESSION.get("active")
            ):
                session = self.begin(
                    user.id, None, update_id, kind="movie",
                    batch_id=str(uuid.uuid4()), starting=True,
                )
        if not session or not self._session_is_active(session, user.id):
            return None

        start_update_id = session["start_update_id"]
        if start_update_id is not None and update_id <= start_update_id:
            return None

        is_done = (
            self._is_superdone_command(message)
            if session["kind"] == "super"
            else self._is_done_command(message)
        )
        if is_done:
            if session["closing_update_id"] is None:
                session["closing_update_id"] = update_id
            if (
                session.get("kind") == "super"
                and SUPER_BATCH_SESSION.get("batch_id") == session.get("batch_id")
            ):
                SUPER_BATCH_SESSION["closing_update_id"] = update_id
                SUPER_BATCH_SESSION["status"] = "closing"
            key = self._update_key(user.id, update_id)
            if key:
                self._update_sessions[key] = session
            return (session, update_id, None, user.id)

        if not self._is_upload(message):
            return None
        cutoff = session["closing_update_id"]
        if cutoff is not None and update_id > cutoff:
            return None

        future = session["pending"].get(update_id)
        if future is None:
            future = asyncio.get_running_loop().create_future()
            session["pending"][update_id] = future
        key = self._update_key(user.id, update_id)
        if key:
            self._update_sessions[key] = session
        return session, update_id, future, user.id

    @staticmethod
    def _session_is_active(session, admin_id):
        if session.get("start_failed"):
            return False
        if session.get("closing_update_id") is not None:
            return True
        if session.get("starting"):
            return True
        if session.get("kind") == "super":
            return bool(session.get("active"))
        return bool(
            BATCH_SESSION.get("active")
            and BATCH_SESSION.get("admin_id") == admin_id
            and (
                session.get("movie_id") is None
                or BATCH_SESSION.get("movie_id") == session.get("movie_id")
            )
        )

    @staticmethod
    def _is_private_message(message):
        chat = getattr(message, "chat", None)
        return getattr(chat, "type", None) == "private"

    def is_upload_allowed(self, update):
        user = getattr(update, "effective_user", None)
        message = getattr(update, "effective_message", None)
        if not user or not message:
            return True
        session = self.session_for_update(update)
        if not session or not self._is_upload(message):
            return True
        if not self._session_is_active(session, user.id):
            return True
        cutoff = session["closing_update_id"]
        update_id = getattr(update, "update_id", None)
        start_update_id = session["start_update_id"]
        if (
            update_id is not None
            and start_update_id is not None
            and update_id <= start_update_id
        ):
            return False
        return cutoff is None or update_id is None or update_id < cutoff

    def is_active_done_update(self, update):
        user = getattr(update, "effective_user", None)
        message = getattr(update, "effective_message", None)
        if not user or not message:
            return False
        session = self.session_for_update(update)
        if not session:
            return False
        is_done = (
            self._is_superdone_command(message)
            if session["kind"] == "super"
            else self._is_done_command(message)
        )
        return bool(
            is_done and self._session_is_active(session, user.id)
        )

    async def wait_for_prior_uploads(self, admin_id, session=None):
        session = session or self._sessions.get(admin_id)
        if not session:
            return
        cutoff = session["closing_update_id"]
        if cutoff is None:
            return
        pending = [
            future for update_id, future in session["pending"].items()
            if update_id < cutoff
        ]
        if pending:
            await asyncio.gather(*pending)

    async def wait_until_ready(self, admin_id, session=None):
        session = session or self._sessions.get(admin_id)
        if session and session.get("ready"):
            await session["ready"].wait()
        return session

    def mark_ready(self, admin_id, session=None):
        session = session or self._sessions.get(admin_id)
        if session:
            session["starting"] = False
            if session.get("ready"):
                session["ready"].set()
        return session

    def claim_finalization(self, admin_id, session=None):
        session = session or self._sessions.get(admin_id)
        if not session or session["finalization_started"]:
            return False
        session["finalization_started"] = True
        return True

    def finish(self, admin_id, session=None):
        current = self._sessions.get(admin_id)
        if session is not None and current is not session:
            return session
        return self._sessions.pop(admin_id, None)

    @staticmethod
    def complete_upload(ticket):
        if not ticket:
            return
        session, update_id, future, admin_id = (
            (*ticket, None) if len(ticket) == 3 else ticket
        )
        if future is not None and not future.done():
            future.set_result(None)
        if session is not None:
            session["pending"].pop(update_id, None)
        key = BatchUploadCoordinator._update_key(admin_id, update_id)
        if key and batch_upload_coordinator._update_sessions.get(key) is session:
            batch_upload_coordinator._update_sessions.pop(key, None)


class BatchAwareUpdateProcessor(BaseUpdateProcessor):
    """Register update boundaries before semaphore waits; keep handlers concurrent."""

    def __init__(self, max_concurrent_updates):
        super().__init__(max_concurrent_updates)
        # Uploads can spend minutes resolving metadata. They must not consume
        # the same admission slots as searches and button presses.
        self._upload_semaphore = asyncio.Semaphore(min(8, max_concurrent_updates))

    async def do_process_update(self, update, coroutine):
        await coroutine

    async def process_update(self, update, coroutine):
        # PTB's base implementation acquires its semaphore before do_process_update.
        # Register first so earlier uploads queued behind the concurrency limit are
        # included in /done's barrier even though their handlers have not started.
        ticket = batch_upload_coordinator.admit_update(update)
        try:
            message = getattr(update, "effective_message", None)
            if batch_upload_coordinator.is_active_done_update(update):
                await self.do_process_update(update, coroutine)
            elif message and any(getattr(message, kind, None) for kind in ('document', 'video', 'audio', 'animation')):
                async with self._upload_semaphore:
                    await self.do_process_update(update, coroutine)
            else:
                async with self._semaphore:
                    await self.do_process_update(update, coroutine)
        finally:
            batch_upload_coordinator.complete_upload(ticket)

    async def initialize(self):
        return None

    async def shutdown(self):
        return None


batch_upload_coordinator = BatchUploadCoordinator()


def _batch_event(event, batch_id, stage, *, movie_index=None, movie_total=None,
                 file_index=None, file_total=None, duration_ms=None, outcome=None):
    logger.info(
        "batch_event=%s batch_id=%s stage=%s movie=%s/%s file=%s/%s "
        "duration_ms=%s outcome=%s",
        event,
        batch_id or "unassigned",
        stage,
        movie_index if movie_index is not None else "-",
        movie_total if movie_total is not None else "-",
        file_index if file_index is not None else "-",
        file_total if file_total is not None else "-",
        duration_ms if duration_ms is not None else "-",
        outcome or "-",
    )


async def _safe_batch_status_edit(status_message, text, **kwargs):
    if status_message is None:
        return False
    try:
        await asyncio.wait_for(status_message.edit_text(text, **kwargs), timeout=10)
        return True
    except Exception as exc:
        logger.warning(
            "Batch status edit failed; processing continues (error_class=%s)",
            type(exc).__name__,
        )
        return False


async def _safe_batch_reply(message, text, **kwargs):
    try:
        return await asyncio.wait_for(message.reply_text(text, **kwargs), timeout=10)
    except Exception as exc:
        logger.warning(
            "Batch status message could not be sent (error_class=%s)",
            type(exc).__name__,
        )
        return None


# Validate required environment variables
if not TELEGRAM_BOT_TOKEN:
    logger.error("TELEGRAM_BOT_TOKEN environment variable is not set")
    raise ValueError("TELEGRAM_BOT_TOKEN is not set.")

if not DATABASE_URL:
    logger.error("DATABASE_URL environment variable is not set")
    raise ValueError("DATABASE_URL is not set.")


# 👇👇👇 START COPY HERE (Line 290 ke aas-paas paste karein) 👇👇👇
import functools

# Keep interactive database lookups out of the metadata/download executor.
# Threads are created lazily; only short, bounded DB functions use this pool.
_interactive_executor = concurrent.futures.ThreadPoolExecutor(
    max_workers=8, thread_name_prefix='bot-search'
)


async def run_interactive(func, *args, **kwargs):
    return await asyncio.get_running_loop().run_in_executor(
        _interactive_executor, functools.partial(func, *args, **kwargs)
    )

async def run_async(func, *args, **kwargs):
    """
    Ye function blocking code (jaise Database/Fuzzy search) ko
    background thread me chalata hai taaki bot hang na ho.
    """
    func_partial = functools.partial(func, *args, **kwargs)
    return await asyncio.get_running_loop().run_in_executor(None, func_partial)


def schedule_recommendation_event(*, user_id, event_type, source, movie_id=None, metadata=None):
    """Persist search telemetry without delaying the user-facing response."""
    task = asyncio.create_task(run_async(
        record_recommendation_event_safely,
        user_id,
        event_type,
        source,
        movie_id=movie_id,
        metadata=metadata,
    ))
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)
# 👆👆👆 END COPY HERE 👆👆👆


# ==================== 🛡️ SAFE_SEND — Global Anti-FloodWait Wrapper ====================
_send_semaphore = asyncio.Semaphore(25)  # Max 25 concurrent outgoing messages
_last_send_time = 0

async def safe_send(send_factory, max_retries=3):
    """Send with bounded retries; the factory creates a fresh coroutine per attempt."""
    if not callable(send_factory):
        raise TypeError('safe_send requires a callable that creates a fresh Telegram request')

    global _last_send_time
    max_retries = max(1, min(int(max_retries), 5))
    for attempt in range(max_retries):
        try:
            async with _send_semaphore:
                now = time.time()
                gap = now - _last_send_time
                if gap < 0.04:
                    await asyncio.sleep(0.04 - gap)
                _last_send_time = time.time()
                request = send_factory()
                if not inspect.isawaitable(request):
                    raise TypeError('safe_send factory must return an awaitable')
                return await request
        except RetryAfter as error:
            if attempt == max_retries - 1:
                raise
            retry_after = error.retry_after
            delay = retry_after.total_seconds() if isinstance(retry_after, timedelta) else float(retry_after)
            delay = max(0.0, min(delay, 300.0)) + 1.0
            logger.warning(
                'Telegram rate limit; retrying after %.1fs (attempt %s/%s)',
                delay, attempt + 1, max_retries,
            )
            await asyncio.sleep(delay)
        except NetworkError as error:
            if attempt == max_retries - 1:
                logger.error('safe_send network failure after retries: %s', type(error).__name__)
                raise
            delay = min(0.5 * (2 ** attempt), 4.0)
            logger.warning(
                'safe_send network failure (%s); retrying in %.1fs (attempt %s/%s)',
                type(error).__name__, delay, attempt + 1, max_retries,
            )
            await asyncio.sleep(delay)
        except TelegramError:
            raise
    return None


# ==================== 🧹 STRIP_CAPTION_JUNK — Caption Cleaner ====================
def strip_caption_junk(text):
    """
    File caption se third-party promotions, links, usernames strip karta hai.
    Hindi/Regional characters aur Anime/Series ki multi-line info ko SAFE rakhta hai.
    Call karo BEFORE generate_quality_label().
    """
    if not text:
        return text

    cleaned_lines = []
    lines = text.split('\n')
    
    # Protection Keywords (Quality aur Season/Episode info)
    protection_pattern = r'(?i)\b(1080p|720p|480p|360p|2160p|4k|s\d+|e\d+|season|episode|ep|hindi|english|dual audio|multi|sub|dub|bluray|web-dl|webrip)\b'
    
    # Promotional Keywords
    promo_pattern = r'(?i)\b(join\s*now|join|subscribe|channel|visit|powered\s*by|telegram|premium|group|owner|main\s*channel|movie\s*channel|backup)\b'

    for line in lines:
        original_line = line
        
        # Line-by-Line Filter: Kachra links remove karo
        line = re.sub(r'\[([^\]]+)\]\(https?://[^\)]+\)', r'\1', line) # Markdown links
        line = re.sub(r'https?://\S+', '', line) # HTTP/HTTPS URLs
        line = re.sub(r'(?i)t\.me/\S+', '', line) # t.me/ links
        line = re.sub(r'@[a-zA-Z][a-zA-Z0-9_]{2,}', '', line) # @username (but file info like @480p safe)
        
        line = line.strip()
        
        if not line:
            continue
            
        # Smart Promo Drop: Agar line me promo words hain aur protection words NAHI hain, tabhi delete karo
        has_promo = re.search(promo_pattern, original_line)
        has_protection = re.search(protection_pattern, original_line)
        
        if has_promo and not has_protection:
            continue # Is line ko chhod do (delete)
            
        cleaned_lines.append(line)

    # Wapas lines join karo (taki multi-line structure safe rahe)
    text = '\n'.join(cleaned_lines)
    
    # Extra trailing spaces clean karo
    text = re.sub(r'[ \t]+', ' ', text).strip()

    return text


# ==================== UTILITY FUNCTIONS ====================

def extract_season_name(extra_info):
    """File ke extra_info se 'Season 1', 'Season 2' nikalta hai"""
    if not extra_info: 
        return "Extra Files"
    
    import re
    # S01, S1, Season 1, etc. ko dhoondhne ka regex
    match = re.search(r'(?i)(s\d{1,2}|season\s*\d+)', extra_info)
    if match:
        s = match.group().upper()
        # Number nikal lo (e.g., '01' se '1')
        num = re.search(r'\d+', s).group()
        return f"Season {int(num)}"
    return "Extra Files"
    
    import re
    # S01, S1, Season 1, etc. ko dhoondhne ka regex
    match = re.search(r'(?i)(s\d{1,2}|season\s*\d+)', extra_info)
    if match:
        s = match.group().upper()
        # Number nikal lo (e.g., '01' se '1')
        num = re.search(r'\d+', s).group()
        return f"Season {int(num)}"
    return "Extra Files"

async def get_poster_bytes(url):
    """
    Amazon/IMDb se fake browser (User-Agent) ban kar image download karta hai,
    taaki 'Region Block' wala error na aaye.
    """
    if not url or url == 'N/A':
        return None
        
    try:
        # Fake browser details taaki Amazon block na kare
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Accept': 'image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8',
            'Referer': 'https://www.imdb.com/'
        }
        
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as session:
            async with session.get(url, headers=headers) as response:
                if response.status == 200:
                    image_data = await response.read()
                    return BytesIO(image_data) # Image ko bytes me convert kar diya
        return None
    except Exception as e:
        logger.error(f"Error downloading poster: {e}")
        return None

import re
import unicodedata

def preprocess_query(query):
    """Clean and normalize user query"""
    query = re.sub(r'[^\w\s-]', '', query)
    return query

def clean_telegram_text(text):
    """Removes emojis and converts fancy fonts to normal text"""
    if not text: return ""
    
    # 👇 NAYA FIX: Sabse pehle ye faltu text hatao (taaki fancy font normal hone se pehle hi cut jaye)
    text = text.replace("@BuLMoviee 𝗝𝗼𝗶𝗻 𝗨𝘀 𝗢𝗻 𝗧𝗲𝗹𝗲𝗴𝗿𝗮𝗺", "")
    
    fancy = {'ᴀ':'a','ʙ':'b','ᴄ':'c','ᴅ':'d','ᴇ':'e','ғ':'f','ɢ':'g','ʜ':'h','ɪ':'i','ᴊ':'j','ᴋ':'k','ʟ':'l','ᴍ':'m','ɴ':'n','ᴏ':'o','ᴘ':'p','ǫ':'q','ʀ':'r','s':'s','ᴛ':'t','ᴜ':'u','ᴠ':'v','ᴡ':'w','x':'x','ʏ':'y','ᴢ':'z'}
    for k, v in fancy.items(): 
        text = text.replace(k, v)
    
    text = unicodedata.normalize('NFKC', text)
    
    text = re.sub(r'[^\w\s\.\-\'\[\]\(\)@:]', ' ', text)
    text = re.sub(r'\s+', ' ', text).strip()
    
    text = re.sub(r'^[\.\-\s]+', '', text)
    
    # "Name:", "Title:", "File Name:" jaise words ko shuruat se hata dega
    text = re.sub(r'(?i)^(name|title|file\s*name|movie)\s*:\s*', '', text).strip()
    
    # 👇 Ek aur safety check: Agar normalize hone ke baad simple text me bach gaya ho toh wo bhi hata dega
    text = text.replace("@BuLMoviee Join Us On Telegram", "").strip()
    
    return text
def _process_poster_sync(image_data):
    """Build the square blurred-background poster used by example.py."""
    from PIL import Image, ImageFilter, ImageOps

    img = Image.open(BytesIO(image_data)).convert("RGB")
    target_w = target_h = 800

    bg = ImageOps.fit(
        img,
        (target_w, target_h),
        method=Image.Resampling.LANCZOS,
        centering=(0.5, 0.5),
    )
    bg = bg.filter(ImageFilter.GaussianBlur(radius=40))

    fg_h = int(target_h * 0.95)
    fg_w = int(img.width * (fg_h / img.height))
    fg = img.resize((fg_w, fg_h), Image.Resampling.LANCZOS)
    bg.paste(fg, ((target_w - fg_w) // 2, (target_h - fg_h) // 2))

    output = BytesIO()
    output.name = "square_poster.jpg"
    bg.save(output, format="JPEG", quality=95)
    output.seek(0)
    return output


async def make_landscape_poster(url_or_bytes):
    """Download and transform a poster without blocking Telegram handlers."""
    if not url_or_bytes:
        return url_or_bytes

    if isinstance(url_or_bytes, str) and url_or_bytes.startswith("http"):
        cached = poster_cache.get(url_or_bytes)
        if cached is not None:
            return BytesIO(cached)
        downloaded = await get_poster_bytes(url_or_bytes)
        if not downloaded:
            return url_or_bytes
        image_data = downloaded.getvalue()
    elif isinstance(url_or_bytes, bytes):
        image_data = url_or_bytes
    elif hasattr(url_or_bytes, "getvalue"):
        image_data = url_or_bytes.getvalue()
    else:
        return url_or_bytes

    try:
        processed = await run_async(_process_poster_sync, image_data)
        poster_bytes = processed.getvalue()
        if isinstance(url_or_bytes, str):
            poster_cache.set(url_or_bytes, poster_bytes)
        return BytesIO(poster_bytes)
    except Exception as exc:
        logger.warning("Cinematic poster processing failed: %s", exc)
        return url_or_bytes


async def check_rate_limit(user_id):
    """Check if user is rate limited"""
    now = datetime.now()
    last_request = user_last_request[user_id]

    if now - last_request < timedelta(seconds=2):
        return False

    user_last_request[user_id] = now
    return True

async def upload_image_to_telegraph(bot, file_id):
    """Downloads photo from Telegram and uploads to Telegra.ph"""
    try:
        # File download karo
        file = await bot.get_file(file_id)
        byte_array = await file.download_as_bytearray()
        
        # Telegraph par upload karo
        async with aiohttp.ClientSession() as session:
            data = aiohttp.FormData()
            data.add_field('file', byte_array, filename='poster.jpg', content_type='image/jpeg')
            
            async with session.post('https://telegra.ph/upload', data=data) as resp:
                res = await resp.json()
                if isinstance(res, list) and 'src' in res[0]:
                    return f"https://telegra.ph{res[0]['src']}"
        return None
    except Exception as e:
        logger.error(f"❌ Telegraph upload failed: {e}")
        return None

# 👇 NAYA HELPER FUNCTION: Yeh aapki saari keys .env se nikal lega
def get_gemini_keys():
    keys = []
    # Purani standard key check karein
    std_key = os.environ.get("GEMINI_API_KEY")
    if std_key: keys.append(std_key)
    
    # Nayi numbered keys check karein (1 se 5 tak)
    for i in range(1, 6):
        k = os.environ.get(f"GEMINI_API_KEY_{i}")
        if k and k not in keys:
            keys.append(k)
    return keys


# 👇 UPDATED FUNCTION 1: Name Extraction (With Multi-Key Rotation)
async def get_movie_name_from_caption(caption_text, image_bytes=None):
    """
    🎯 FULLY AI-POWERED EXTRACTION (MULTIMODAL WITH AUTO-KEY ROTATION)
    🔧 FIXED: Ab first 5 lines bheji jaati hain + better prompt + retry logic
    """
    if not caption_text or len(caption_text.strip()) < 2:
        return {"title": "UNKNOWN", "year": "", "language": "", "extra_info": "", "category": ""}
    
    # 🔧 FIX: Pehle sirf first_line jaati thi — ab first 5 lines bheji jaayengi
    # Kyunki bahut se captions mein pehli line promo/group name hoti hai
    caption_lines = caption_text.strip().split('\n')
    # First 5 lines clean karke bhejo (ya jitni bhi hain)
    cleaned_lines = []
    for line in caption_lines[:5]:
        cleaned = clean_telegram_text(line.strip())
        if cleaned and len(cleaned) > 1:
            cleaned_lines.append(cleaned)
    
    caption_for_ai = '\n'.join(cleaned_lines) if cleaned_lines else clean_telegram_text(caption_lines[0].strip())
    first_line = cleaned_lines[0] if cleaned_lines else clean_telegram_text(caption_lines[0].strip())
    
    logger.info(f"📝 Processing caption ({len(cleaned_lines)} lines): {first_line[:100]}...")

    gemini_keys = get_gemini_keys()

    if gemini_keys:
        # 🔧 FIX: Enhanced prompt — explicitly tells AI to ignore promo/group text
        prompt = f"""Extract movie/series info from this file caption. Return ONLY JSON.

Caption:
\"\"\"
{caption_for_ai}
\"\"\"

IMPORTANT Rules:
- title: The ACTUAL movie/series name. Remove S01, E01, group tags, quality info, file extensions.
- IGNORE channel names, group promotions, @usernames, "Join" text — these are NOT the movie name.
- If multiple lines, the movie name is usually the line with quality tags (720p, 1080p) or file extension (.mkv, .mp4).
- year: 4-digit year if present (like 2023, 2024)
- language: Audio languages mentioned (Hindi, English, Multi Audio, Dual Audio, etc.)
- extra_info: Season/episode info (e.g., "S01 E01-12 COMBINED")
- category: 'Web Series' if season/episode found, 'Anime' if anime, else 'Movies'

Example 1:
Input: "A Gatherer's Adventure In Isekai S01 [E01-12] COMBiNED 720p AMZN WEB-DL HEVC Multi DDP2.0 MSub"
Output: {{"title": "A Gatherer's Adventure In Isekai", "year": "", "language": "Multi Audio", "extra_info": "S01 E01-12 COMBINED", "category": "Web Series"}}

Example 2:
Input: "@MovieChannel Join Now\\nPushpa 2 The Rule 2024 1080p WEB-DL Hindi DD5.1"
Output: {{"title": "Pushpa 2 The Rule", "year": "2024", "language": "Hindi", "extra_info": "", "category": "Movies"}}

JSON:"""

        contents = [prompt]
        if image_bytes:
            contents.append({"mime_type": "image/jpeg", "data": image_bytes})

        # 🚀 KEY ROTATION LOOP
        for key in gemini_keys:
            try:
                genai.configure(api_key=key)
                model = genai.GenerativeModel('gemini-flash-latest')
                response = await run_async(model.generate_content, contents)
                
                if response and response.text:
                    text = response.text.strip()
                    text = re.sub(r'```json|```', '', text)
                    json_match = re.search(r'\{.*\}', text, re.DOTALL)
                    if json_match:
                        data = json.loads(json_match.group())
                        if data.get("title") and len(data["title"]) > 2:
                            logger.info(f"✅ Gemini Success (Key used: {key[:5]}...): {data['title']}")
                            return data
                break # Agar response mila par JSON galat hai, toh aage wali key waste mat karo
                
            except Exception as e:
                error_msg = str(e).lower()
                logger.error(f"🛑 Asli Gemini Error Key {key[:5]} par: {str(e)}")
                
                if "429" in error_msg or "quota" in error_msg or "exhausted" in error_msg:
                    logger.warning(f"⚠️ Key {key[:5]}... limit reached. Shifting to next key...")
                    continue
                else:
                    logger.error(f"❌ Gemini Error on key {key[:5]}...: {e}")
                    break

    # FALLBACK: Improved version
    logger.info("⚠️ Keys exhausted or failed. Using fallback extraction...")
    
    # 🔧 FIX: Try each cleaned line for fallback (not just first line)
    # Sometimes the actual filename is on a different line
    for line in cleaned_lines:
        result = await fallback_extraction(line)
        if result.get("title") and result["title"] != "UNKNOWN" and len(result["title"]) > 2:
            return result
    
    # Last resort: try first line
    return await fallback_extraction(first_line)


# 👇 UPDATED FUNCTION 2: Alias Generation (With Multi-Key Rotation)
def generate_aliases_gemini(movie_title, year="", category=""):
    """
    🎯 AI se 50 search aliases generate karta hai (WITH AUTO-KEY ROTATION)
    """
    logger.info(f"🚀 Generating aliases for: '{movie_title}' ({year}) [{category}]")
    
    if not movie_title or movie_title == "UNKNOWN":
        return []
    
    gemini_keys = get_gemini_keys()
    if not gemini_keys:
        logger.error("❌ No GEMINI_API_KEY found!")
        return generate_basic_aliases(movie_title, year)

    prompt = f"""Generate 50 search aliases for the movie/show: "{movie_title}"
Year: {year if year else "N/A"}
Category: {category if category else "N/A"}

Include these types of variations:
1. Common misspellings (typos people make)
2. With and without year
3. Hindi transliterations if applicable
4. Short forms and abbreviations
5. With "movie", "film", "download" keywords
6. Without spaces, with hyphens
7. Regional language spellings

IMPORTANT: Return ONLY comma-separated aliases, nothing else.
Example format: alias1, alias2, alias3, alias4"""

    safety_settings = {
        genai.types.HarmCategory.HARM_CATEGORY_HARASSMENT: genai.types.HarmBlockThreshold.BLOCK_NONE,
        genai.types.HarmCategory.HARM_CATEGORY_HATE_SPEECH: genai.types.HarmBlockThreshold.BLOCK_NONE,
        genai.types.HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT: genai.types.HarmBlockThreshold.BLOCK_NONE,
        genai.types.HarmCategory.HARM_CATEGORY_DANGEROUS_CONTENT: genai.types.HarmBlockThreshold.BLOCK_NONE,
    }

    # 🚀 KEY ROTATION LOOP
    for key in gemini_keys:
        try:
            genai.configure(api_key=key)
            model = genai.GenerativeModel('gemini-flash-latest')
            response = model.generate_content(prompt, safety_settings=safety_settings)
            
            if not response or not response.parts:
                logger.warning("Gemini response was empty or blocked. Trying basic.")
                return generate_basic_aliases(movie_title, year)
            
            ai_text = response.text.strip()
            aliases = []
            
            # 👇 FIX 1: Ab bot comma (,) aur New Line (\n) dono ko split kar lega
            raw_items = re.split(r',|\n', ai_text)
            
            for item in raw_items:
                alias = item.strip().lower()
                # Numbers, bullets (*, -) sab hata dega
                alias = re.sub(r'^[\d\.\-\*\)]+\s*', '', alias).strip('"\'').strip()
                if alias and len(alias) >= 2 and len(alias) <= 100:
                    aliases.append(alias)
            
            aliases = list(dict.fromkeys(aliases))[:50]
            
            # 👇 FIX 2: Agar AI ne ajeeb format diya aur 0 alias bache, toh Basic aliases (Fallback) use kar lo
            if not aliases:
                logger.warning("AI returned bad format. Using fallback aliases.")
                return generate_basic_aliases(movie_title, year)
                
            logger.info(f"✅ Generated {len(aliases)} aliases (Key used: {key[:5]}...)")
            return aliases

        except Exception as e:
            error_msg = str(e).lower()
            # 👇 Yahan ek print statement add karo taaki actual error log me dikhe
            logger.error(f"🛑 Asli Gemini Error Key {key[:5]} par: {str(e)}")
            
            if "429" in error_msg or "quota" in error_msg or "exhausted" in error_msg:
                logger.warning(f"⚠️ Key {key[:5]}... limit reached. Shifting to next key...")
                continue
            else:
                logger.warning(f"❌ Alias Gemini error on key {key[:5]}...: {e}")
                break

    return generate_basic_aliases(movie_title, year)

def generate_basic_aliases(title, year=""):
    """
    Fallback function to generate simple search aliases without AI.
    """
    aliases = set()
    title_lower = title.lower().strip()
    aliases.add(title_lower)
    aliases.add(title_lower.replace(" ", ""))
    if year:
        aliases.add(f"{title_lower} {year}")
        aliases.add(f"{title_lower}{year}")
    # Remove leading 'the' variations
    if title_lower.startswith("the "):
        base = title_lower[4:]
        aliases.add(base)
        if year:
            aliases.add(f"{base} {year}")
            aliases.add(f"{base}{year}")
    return list(aliases)

def normalize_episodes(text):
    # 1. E12 22 -> E12-22
    text = re.sub(r'(?i)\b(e|ep|episode)\s*(\d{1,3})\s+(\d{1,3})\b(?!\s*p)', r'\1\2-\3', text)
    
    # 2. E12 e22 / E12 ep22 -> E12-22
    text = re.sub(r'(?i)\b(e|ep|episode)\s*(\d{1,3})\s+(?:e|ep|episode)\s*(\d{1,3})\b', r'\1\2-\3', text)
    
    # 3. E12 to 22 / E12 to22 -> E12-22
    text = re.sub(r'(?i)\b(e|ep|episode)\s*(\d{1,3})\s*to\s*(?:e|ep|episode)?\s*(\d{1,3})\b', r'\1\2-\3', text)
    
    return text
    
# =================================================================================
# EVIDENCE ENGINE - PHASE 1 FOUNDATION
# =================================================================================

_EVIDENCE_KEYS = ("title", "year", "language", "extra_info", "category")

_CATALOG_RELEASE_SPLIT_RE = re.compile(
    r"(?ix)(?:[\s._()\[\]-]+)(?:"
    r"(?:2160|1080|720|576|480|360)p?|4k|uhd|"
    r"ds4k|pre[\s._-]*dvd|hq[\s._-]*rip|"
    r"blu[\s._-]*ray|br[\s._-]*rip|bd[\s._-]*rip|remux|"
    r"web[\s._-]*dl|web[\s._-]*rip|hd[\s._-]*rip|hdtv|"
    r"dvd[\s._-]*rip|dvd[\s._-]*scr|bd|"
    r"cam[\s._-]*rip|hd[\s._-]*tc|hd[\s._-]*ts|hd[\s._-]*cam|"
    r"hall[\s._-]*print|screen[\s._-]*recording|recording|"
    r"x264|x265|h[\s._-]*264|h[\s._-]*265|hevc|avc|10bit"
    r")\b.*$"
)
_CATALOG_SERIES_SCOPE_RE = re.compile(
    r"(?ix)(?:[\s._()\[\]-]+)(?:"
    r"s[\s._-]*0*\d{1,2}(?:[\s._-]*(?:e|ep)\s*0*\d{1,3})?|"
    r"season[\s._-]*0*\d{1,2}|"
    r"(?:e|ep|episode)[\s._-]*0*\d{1,3}"
    r")(?:[\s._()\[\]-].*)?$"
)
_CATALOG_TRAILING_JUNK_RE = re.compile(
    r"(?ix)(?:[\s._()\[\]-]+(?:"
    r"hindi|english|tamil|telugu|malayalam|kannada|bengali|marathi|"
    r"punjabi|gujarati|korean|japanese|dual(?:[\s._-]+audio)?|multi(?:[\s._-]+audio)?|"
    r"dubbed|uncut|extended|unrated|remastered|imax|open[\s._-]+matte|"
    r"combined|complete|hq|true|south[\s._-]+movie|lionsgateplay|"
    r"hdmovie4|netflix|jiohotstar|hungama"
    r"))+$"
)


def clean_catalog_title(value, year="", category=""):
    """Remove release/file metadata without damaging punctuation in real titles."""
    title = clean_telegram_text(str(value or "")).strip()
    title = re.sub(r"\.(?:mkv|mp4|avi|m4v)\s*$", "", title, flags=re.IGNORECASE)
    title = re.sub(r"[._]+", " ", title)
    title = _CATALOG_RELEASE_SPLIT_RE.sub("", title).strip(" ._-:")
    title = _CATALOG_SERIES_SCOPE_RE.sub("", title).strip(" ._-:")
    clean_year = re.sub(r"\D", "", str(year or ""))
    if len(clean_year) == 4:
        title = re.sub(rf"\s+{re.escape(clean_year)}$", "", title).strip(" ._-:")
    title = _CATALOG_TRAILING_JUNK_RE.sub("", title).strip(" ._-:")
    if len(clean_year) == 4:
        title = re.sub(rf"\s+{re.escape(clean_year)}$", "", title).strip(" ._-:")
    return re.sub(r"\s+", " ", title).strip()


def _valid_evidence_title(value):
    value = str(value or "").strip()
    if not value or len(value) < 2:
        return False
    upper_val = value.upper()
    if upper_val in {"UNKNOWN", "UNKNOWN_MOVIE", "FILE", "DOCUMENT", "VIDEO"}:
        return False

    junk_pattern = re.compile(
        r'^(?:\W|episode\s*\W*\s*\d+|ep\s*\W*\s*\d+|e\d+|season\s*\W*\s*\d+|s\d+|quality\s*\W*\s*|1080p|720p|480p|2160p|4k|web-dl|webrip|bluray|hdrip|camrip|language\s*\W*\s*|hindi dub|dub by\s*\W*\s*|@\w+|join now|subscribe|download|powered by|hindi|tamil|telugu|malayalam|kannada|english|dual audio)+$',
        re.IGNORECASE
    )
    if junk_pattern.match(value):
        return False

    return True


def _normalize_evidence_dict(data):
    """Gemini/local parser output ko stable five-field dictionary mein normalize karta hai."""
    data = data if isinstance(data, dict) else {}
    normalized = {}
    for key in _EVIDENCE_KEYS:
        value = data.get(key, "")
        if value is None:
            value = ""
        normalized[key] = str(value).strip()
    if not normalized["category"]:
        normalized["category"] = "Movies"
    cleaned_title = clean_catalog_title(
        normalized["title"], normalized["year"], normalized["category"]
    )
    if cleaned_title:
        normalized["title"] = cleaned_title
    return normalized


def _merge_csv_values(primary, secondary):
    """Languages jaise comma/plus separated values ko order preserve karke merge karta hai."""
    items = []
    seen = set()
    for raw in (primary, secondary):
        if not raw:
            continue
        for item in re.split(r'\s*(?:,|\+|\||/)\s*', str(raw)):
            item = item.strip()
            if not item:
                continue
            key = item.casefold()
            if key not in seen:
                seen.add(key)
                items.append(item)
    return ", ".join(items)


def _merge_extra_info(primary, secondary):
    first = str(primary or "").strip()
    second = str(secondary or "").strip()
    if not first:
        return second
    if not second:
        return first
    if first.casefold() == second.casefold() or second.casefold() in first.casefold():
        return first
    if first.casefold() in second.casefold():
        return second
    return f"{first} {second}".strip()


def _local_evidence_fallback(caption_evidence, filename_evidence, forward_source=None):
    """Gemini unavailable/invalid ho to deterministic, field-wise safe merge."""
    cap = _normalize_evidence_dict(caption_evidence)
    fn = _normalize_evidence_dict(filename_evidence)

    cap_title_ok = _valid_evidence_title(cap.get("title"))
    fn_title_ok = _valid_evidence_title(fn.get("title"))
    
    fwd_title_ok = False
    fwd_title = ""
    if forward_source and forward_source.get("available"):
        t = forward_source.get("title", "")
        fwd_title_ok = _valid_evidence_title(t)
        fwd_title = t

    title = cap["title"] if cap_title_ok else fn["title"] if fn_title_ok else fwd_title if fwd_title_ok else "UNKNOWN"

    category = cap.get("category") or fn.get("category") or "Movies"
    for candidate in (cap.get("category", ""), fn.get("category", "")):
        if str(candidate).casefold() in {"web series", "series", "anime"}:
            category = candidate
            break

    return {
        "title": title,
        "year": cap.get("year") or fn.get("year") or "",
        "language": _merge_csv_values(cap.get("language"), fn.get("language")),
        "extra_info": _merge_extra_info(cap.get("extra_info"), fn.get("extra_info")),
        "category": category,
    }


def _title_contains_filename_metadata(title, filename_title, filename_year=""):
    """Detect a title that is actually a parsed title followed by release tags."""
    title_tokens = re.findall(r"[\w]+", clean_telegram_text(str(title or "")).casefold())
    filename_tokens = re.findall(
        r"[\w]+", clean_telegram_text(str(filename_title or "")).casefold()
    )
    if not filename_tokens or len(title_tokens) <= len(filename_tokens):
        return False
    if title_tokens[:len(filename_tokens)] != filename_tokens:
        return False

    suffix = " ".join(title_tokens[len(filename_tokens):])
    signals = (
        bool(filename_year and re.search(rf"\b{re.escape(str(filename_year))}\b", suffix)),
        bool(re.search(r"\b(?:360|480|576|720|1080|1440|2160)p\b", suffix)),
        bool(re.search(
            r"\b(?:HDTC|HDTS|HDRip|WEB[- ]?DL|WEBRip|BluRay|BRRip|DVDRip|"
            r"HDTV|DS4K|PreDVD|DVDScr|HDCAM|CAMRip|Hall[- ]?Print|"
            r"Screen[- ]?Recording|Recording)\b",
            suffix,
            re.IGNORECASE,
        )),
        bool(re.search(r"\b(?:x264|x265|HEVC|AVC|10bit)\b", suffix, re.IGNORECASE)),
    )
    return sum(signals) >= 2


def _reconcile_filename_metadata_title(final_data, filename_evidence):
    """Prefer the local filename parse when a model absorbed release tags as title."""
    filename = _normalize_evidence_dict(filename_evidence)
    corrected = dict(final_data)
    original_title = corrected.get("title", "")
    corrected["title"] = clean_catalog_title(
        original_title,
        corrected.get("year") or filename.get("year"),
        corrected.get("category"),
    ) or original_title
    filename_matches = (
        _valid_evidence_title(filename.get("title"))
        and re.sub(r"[^a-z0-9]", "", filename.get("title", "").casefold())
        == re.sub(r"[^a-z0-9]", "", corrected.get("title", "").casefold())
    )
    absorbed_metadata = _title_contains_filename_metadata(
        original_title, filename.get("title"), filename.get("year")
    )
    if absorbed_metadata or filename_matches:
        corrected["title"] = filename["title"]
        corrected["year"] = filename.get("year") or corrected.get("year", "")
        corrected["extra_info"] = filename.get("extra_info", "") or corrected.get("extra_info", "")
        filename_category = filename.get("category") or "Movies"
        if filename_category.casefold() == "movies" and not re.search(
            r"(?i)\b(?:s\d{1,2}|season\s*\d+|e\d{1,3}|ep(?:isode)?\s*\d+)\b",
            filename.get("extra_info", ""),
        ):
            corrected["category"] = "Movies"
        elif absorbed_metadata:
            corrected["category"] = filename_category
    if corrected.get("title") != original_title:
        logger.warning(
            "Replaced filename-metadata title with clean title: '%s' -> '%s'",
            original_title,
            corrected["title"],
        )
    return corrected


def _get_message_filename(message):
    """Raw Telegram message object se original media filename nikalta hai."""
    for attr in ("document", "video", "audio", "animation"):
        media = getattr(message, attr, None)
        if media:
            return getattr(media, "file_name", "") or ""
    return ""


async def extract_same_file_evidence(message):
    """Same Telegram file ka raw caption, raw filename aur dono local parser results."""
    caption_raw = (getattr(message, "caption", None) or getattr(message, "text", None) or "").strip()
    filename_raw = _get_message_filename(message).strip()

    # EXTRACT FORWARD INFO
    forward_title = ""
    forward_username = ""
    forward_id = ""
    is_forward = False
    
    if getattr(message, "forward_origin", None):
        is_forward = True
        origin = message.forward_origin
        if getattr(origin, "chat", None):
            forward_title = getattr(origin.chat, "title", "") or ""
            forward_username = getattr(origin.chat, "username", "") or ""
            forward_id = str(getattr(origin.chat, "id", "")) or ""
    elif getattr(message, "forward_from_chat", None):
        is_forward = True
        forward_title = getattr(message.forward_from_chat, "title", "") or ""
        forward_username = getattr(message.forward_from_chat, "username", "") or ""
        forward_id = str(getattr(message.forward_from_chat, "id", "")) or ""

    caption_evidence = await fallback_extraction(caption_raw) if caption_raw else {}
    filename_evidence = await fallback_extraction(filename_raw) if filename_raw else {}

    return {
        "caption_raw": caption_raw,
        "filename_raw": filename_raw,
        "caption_evidence": _normalize_evidence_dict(caption_evidence),
        "filename_evidence": _normalize_evidence_dict(filename_evidence),
        "forward_source": {
            "title": forward_title,
            "username": forward_username,
            "chat_id": forward_id,
            "available": is_forward
        }
    }


async def reconcile_evidence_with_gemini(
    caption_evidence: dict,
    filename_evidence: dict,
    caption_raw: str = "",
    filename_raw: str = "",
    forward_source: dict = None,
) -> dict:
    """
    Caption aur raw Telegram filename SAME file ke do evidence sources hain.
    Gemini sirf identity reconcile karta hai; TMDB/IMDb lookup baad mein code karta hai.
    """
    fallback = _local_evidence_fallback(caption_evidence, filename_evidence, forward_source)
    
    fwd_log = (forward_source or {}).get('title', 'UNKNOWN')
    cap_log = caption_evidence.get('title', 'UNKNOWN')
    fn_log = filename_evidence.get('title', 'UNKNOWN')
    logger.info("Evidence: forward_title='%s', caption_title='%s', filename_title='%s'", fwd_log, cap_log, fn_log)

    gemini_keys = get_gemini_keys()
    if not gemini_keys:
        return fallback

    evidence_bundle = {
        "source_context": (
            "You are receiving evidence from a Telegram media file. "
            "You have forward metadata (if forwarded), the caption, and the filename."
        ),
        "forward_source": forward_source or {
            "title": "",
            "username": "",
            "chat_id": "",
            "available": False
        },
        "caption_source": {
            "raw_text": caption_raw or "",
            "locally_extracted": _normalize_evidence_dict(caption_evidence),
        },
        "filename_source": {
            "raw_text": filename_raw or "",
            "locally_extracted": _normalize_evidence_dict(filename_evidence),
        },
    }

    prompt = f"""You are a movie/series identity reconciliation engine.

You are receiving ALL available evidence for a single Telegram media file:
1. The forwarded source channel metadata (if available).
2. The raw message caption and its locally extracted fields.
3. The raw Telegram filename and its locally extracted fields.

Your goal is to RECONCILE the evidence into ONE correct movie/series identity.
Local extraction is only a hint and may incorrectly extract metadata (e.g. 'Episode 12' or 'Hindi Dub') as the title.
Forwarded channel titles are strong evidence but NOT blind absolute truth (e.g., 'Latest Anime Updates' is generic, not a show name).

Rules:
- Return ONLY one valid JSON object; no markdown or explanation.
- Output keys must be exactly: title, year, language, extra_info, category.
- title: determine the most plausible official movie/series title. Reject metadata-only junk ('Episode 12'). Do not assume generic channel names are titles. If conflicts exist, pick the most plausible title.
- year: four digits only when supported by evidence; otherwise empty string.
- language: merge supported audio languages (e.g. 'Hindi Dub').
- extra_info: only season, episode, part, combined/complete, or edition information (e.g. 'Episode 12').
- category: Movies, Web Series, or Anime.
- If all sources contain only junk or generic promotional text, return UNKNOWN for title.
- Never fabricate a title from episode/quality/language metadata.

Same-file evidence bundle:
{json.dumps(evidence_bundle, ensure_ascii=False, indent=2)}

Required JSON example:
{{"title":"Movie Name","year":"2026","language":"Hindi Dub, English","extra_info":"Episode 12","category":"Web Series"}}
"""

    last_error_class = None
    per_attempt_timeout = min(int(GEMINI_RECONCILIATION_TIMEOUT_SECONDS or 10), 10)
    for attempt, key in enumerate(gemini_keys[:3]):
        started_at = time.monotonic()
        try:
            genai.configure(api_key=key)
            model = genai.GenerativeModel('gemini-flash-latest')
            response = await asyncio.wait_for(
                run_async(
                    model.generate_content,
                    prompt,
                    request_options={
                        "timeout": per_attempt_timeout,
                        "retry": None,
                    },
                ),
                timeout=per_attempt_timeout + 1,
            )
            response_text = (getattr(response, "text", "") or "").strip()
            json_match = re.search(r'\{.*\}', response_text, re.DOTALL)
            if not json_match:
                raise ValueError("Gemini returned no JSON object")

            parsed = json.loads(json_match.group())
            if not isinstance(parsed, dict):
                raise ValueError("Gemini JSON was not an object")

            final_data = _normalize_evidence_dict(parsed)
            for field in _EVIDENCE_KEYS:
                if not final_data.get(field):
                    final_data[field] = fallback.get(field, "")
            if not _valid_evidence_title(final_data.get("title")):
                final_data["title"] = fallback.get("title", "UNKNOWN")
            final_data = _reconcile_filename_metadata_title(
                final_data, filename_evidence
            )

            logger.info(
                "✅ Evidence reconciliation success. Final identity: '%s' (%s)",
                final_data.get("title"),
                final_data.get("year") or "no year",
            )
            logger.info(
                "batch_event=IDENTITY_RECONCILIATION_COMPLETED "
                "duration_ms=%d outcome=provider",
                int((time.monotonic() - started_at) * 1000),
            )
            return final_data
        except Exception as exc:
            last_error_class = type(exc).__name__
            error_msg = str(exc).lower()
            if "429" in error_msg or "quota" in error_msg or "exhausted" in error_msg:
                logger.warning(
                    "Evidence Gemini attempt %s quota exhausted; trying next configured key",
                    attempt + 1,
                )
            else:
                logger.warning(
                    "Evidence Gemini attempt %s failed with %s",
                    attempt + 1,
                    last_error_class,
                )
            if attempt < min(len(gemini_keys), 3) - 1:
                await asyncio.sleep(min(0.4 * (attempt + 1), 1.0))

    # Fast Groq fallback if Gemini keys timed out or hit quota
    groq_keys = [k for k in (os.environ.get("GROQ_API_KEY"), os.environ.get("GROQ_API_KEY_1"), os.environ.get("GROQ_API_KEY_2")) if k]
    for g_key in groq_keys:
        started_at = time.monotonic()
        try:
            g_resp = await run_async(
                requests.post,
                "https://api.groq.com/openai/v1/chat/completions",
                headers={"Authorization": f"Bearer {g_key}", "Content-Type": "application/json"},
                json={
                    "model": "llama-3.3-70b-versatile",
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.1,
                    "max_tokens": 250,
                },
                timeout=8,
            )
            if g_resp.status_code == 200:
                response_text = (g_resp.json()["choices"][0]["message"]["content"] or "").strip()
                json_match = re.search(r'\{.*\}', response_text, re.DOTALL)
                if json_match:
                    parsed = json.loads(json_match.group())
                    if isinstance(parsed, dict):
                        final_data = _normalize_evidence_dict(parsed)
                        for field in _EVIDENCE_KEYS:
                            if not final_data.get(field):
                                final_data[field] = fallback.get(field, "")
                        if not _valid_evidence_title(final_data.get("title")):
                            final_data["title"] = fallback.get("title", "UNKNOWN")
                        final_data = _reconcile_filename_metadata_title(final_data, filename_evidence)
                        logger.info(
                            "✅ Evidence reconciliation success via Groq. Final identity: '%s' (%s)",
                            final_data.get("title"),
                            final_data.get("year") or "no year",
                        )
                        logger.info(
                            "batch_event=IDENTITY_RECONCILIATION_COMPLETED duration_ms=%d outcome=groq_fallback",
                            int((time.monotonic() - started_at) * 1000),
                        )
                        return final_data
        except Exception as g_exc:
            logger.warning("Evidence Groq fallback failed with %s", type(g_exc).__name__)

    logger.error(
        "Evidence Engine reconciliation failed after bounded attempts; "
        "last_error_class=%s outcome=local_fallback",
        last_error_class or "NoConfiguredKey",
    )
    logger.info(
        "batch_event=IDENTITY_RECONCILIATION_COMPLETED outcome=local_fallback"
    )
    return fallback


async def process_file_with_evidence_engine(message) -> dict:
    """Normal auto-batch ke liye local caption+filename extraction, phir one Gemini reconciliation."""
    evidence = await extract_same_file_evidence(message)
    from catalog_identity import evidence_conflict, AmbiguousMovieIdentity
    conflict = evidence_conflict(evidence['caption_evidence'], evidence['filename_evidence'])
    if conflict:
        raise AmbiguousMovieIdentity(conflict)
    return await reconcile_evidence_with_gemini(
        evidence["caption_evidence"],
        evidence["filename_evidence"],
        caption_raw=evidence["caption_raw"],
        filename_raw=evidence["filename_raw"],
        forward_source=evidence.get("forward_source"),
    )


def _canonical_evidence_title(title):
    """Superbatch grouping ke liye conservative canonical title."""
    value = clean_telegram_text(str(title or "")).casefold()
    value = re.sub(r'\b(19|20)\d{2}\b', ' ', value)
    value = re.sub(r'[^\w\s]', ' ', value)
    value = re.sub(r'\s+', ' ', value).strip()
    return value


def _evidence_record_score(record):
    """Best representative file choose karne ke liye completeness score."""
    cap = record.get("caption_evidence", {}) or {}
    fn = record.get("filename_evidence", {}) or {}
    score = 0
    if _valid_evidence_title(cap.get("title")): score += 35
    if cap.get("year"): score += 15
    if cap.get("language"): score += 12
    if cap.get("extra_info"): score += 10
    if record.get("caption"): score += min(len(str(record.get("caption"))), 220) / 20
    if _valid_evidence_title(fn.get("title")): score += 18
    if fn.get("year"): score += 8
    if record.get("file_name"): score += 4
    return score


def _best_local_identity(record):
    merged = _local_evidence_fallback(
        record.get("caption_evidence", {}),
        record.get("filename_evidence", {}),
        forward_source=record.get("forward_source"),
    )
    title = merged.get("title") or "Unknown_Movie"
    year = str(merged.get("year") or "").strip()
    return title, year, _canonical_evidence_title(title)


def _build_superbatch_groups(files):
    """
    Group only exact canonical title, year and media type.
    Missing years and fuzzy/subset titles remain separate for identity review.
    """
    from catalog_identity import media_kind
    prepared = []
    for index, record in enumerate(files):
        title, year, canonical = _best_local_identity(record)
        evidence = _local_evidence_fallback(record.get('caption_evidence', {}), record.get('filename_evidence', {}))
        record['_identity_kind'] = media_kind(evidence.get('category'), evidence.get('extra_info'))
        record["display_title"] = f"{title} ({year})" if year else title
        prepared.append((record, title, year, canonical, index))

    prepared.sort(key=lambda item: (bool(item[2]), _evidence_record_score(item[0])), reverse=True)
    groups = []

    for record, title, year, canonical, original_index in prepared:
        compatible = []
        for group in groups:
            group_year = group["year"]
            years_ok = year == group_year
            if not years_ok or record['_identity_kind'] != group['kind']:
                continue
            if canonical and canonical == group["canonical"]:
                compatible.append((100, group))

        compatible.sort(key=lambda item: item[0], reverse=True)
        selected = None
        if len(compatible) == 1:
            selected = compatible[0][1]
        elif len(compatible) > 1 and compatible[0][0] >= compatible[1][0] + 3:
            selected = compatible[0][1]

        if selected is None:
            selected = {
                "canonical": canonical or f"unknown-{original_index}",
                "year": year,
                "kind": record['_identity_kind'],
                "display_title": record.get("display_title") or title,
                "files": [],
            }
            groups.append(selected)
        elif not selected["year"] and year:
            selected["year"] = year
            selected["display_title"] = f"{title} ({year})"

        selected["files"].append(record)

    grouped = {}
    for idx, group in enumerate(groups, 1):
        key = f"{group['canonical']}_{group['year'] or 'unknown'}_{idx}"
        grouped[key] = group["files"]
    return grouped


def _select_representative_file(movie_files):
    return max(movie_files, key=_evidence_record_score)


def _split_quality_label(label):
    text = str(label or "").strip()
    lower = text.casefold()
    resolution = ""
    if "4k" in lower or "2160p" in lower:
        resolution = "4K"
    else:
        match = re.search(r'\b(1080p|720p|576p|480p|360p)\b', text, re.IGNORECASE)
        if match:
            resolution = match.group(1).lower()

    source = ""
    if re.search(r"(?:hall[\s._-]*print|screen[\s._-]*recording|\brecording\b)", lower):
        source = "CAMRip"
    else:
        for candidate in (
            "WEB-DL", "BluRay", "Remux", "WEBRip", "HDRip", "HDTV",
            "HDTC", "HDTS", "PreDVD", "DVDScr", "HDCAM", "CAMRip",
        ):
            if candidate.casefold() in lower:
                source = candidate
                break
    return resolution, source


def _merge_quality_labels(caption_label, filename_label):
    """Resolution/source separately merge; explicit caption field has priority."""
    cap_res, cap_source = _split_quality_label(caption_label)
    fn_res, fn_source = _split_quality_label(filename_label)
    resolution = cap_res or fn_res or "HD"
    source = cap_source or fn_source

    if cap_res and fn_res and cap_res.casefold() != fn_res.casefold():
        logger.warning("⚠️ Caption/filename resolution conflict: %s vs %s; caption preferred", cap_res, fn_res)
    if cap_source and fn_source and cap_source.casefold() != fn_source.casefold():
        logger.warning("⚠️ Caption/filename source conflict: %s vs %s; caption preferred", cap_source, fn_source)

    return f"{resolution}{' ' + source if source else ''}".strip()


async def fallback_extraction(caption_text):
    """
    SMART FALLBACK: Improved regex-based extraction for both movies and web series.
    """
    try:
        text = clean_telegram_text(caption_text.strip())
        original = text

        # 1. Remove obvious group prefixes and promotional words
        text = re.sub(r'(?i)^(join\s+)?@\w+\s*', '', text)  # JOIN @channel ko udayega
        text = re.sub(r'(?i)^join\s+', '', text)            # Sirf JOIN likha ho toh udayega
        text = re.sub(r'^\{[^}]+\}\s*', '', text)           # {@Royal_Backup2} ko udayega
        text = re.sub(r'^@\w+\s+', '', text)                # @MRKUPDATES4U6 ko udayega
        text = re.sub(r'^\[[^\]]+\]\s*', '', text)          # [Group] ko udayega

        # SubsPlease releases encode episodes as "- 01v2" without S01.
        # Normalize that distinctive prefix format before generic movie parsing.
        subsplease_episode = re.match(
            r'(?i)^\[SubsPlease\].*?[\s._-]+(\d{1,3})(?:v\d+|\s*\(\d+)',
            original,
        )
        if subsplease_episode:
            episode_number = int(subsplease_episode.group(1))
            prefix = re.match(r'(?i)^\[SubsPlease\]\s*', original).group(0)
            insert_at = subsplease_episode.start(1) - len(prefix)
            text = text[:insert_at] + f"EP{episode_number:02d} " + text[
                insert_at + len(subsplease_episode.group(1)):]
        
        # A movie split into Part 1/Part 2 is still a movie. Only real
        # season/episode evidence may switch the catalogue type to series.
        season_pattern = re.compile(r'\b(S\d{1,2}(?:E\d{1,3})?|Season\s*\d+|\[?E\d{1,3}\s*(?:[-~_]|to)\s*(?:e|ep)?\d{1,3}\]?|EP\s*\d{1,3}(?:\s*(?:[-~_]|to)\s*(?:e|ep)?\d{1,3})?|Episode\s*\d+)\b', re.IGNORECASE)
        season_match = season_pattern.search(text)
        if season_match:
            # Use existing web series logic (kept from original)
            return await _extract_web_series(text, original)

        # 3. MOVIE EXTRACTION
        # Try to find year
        year_matches = list(re.finditer(r'[\(\[]?(19|20)\d{2}[\)\]]?', text))
        year_match = next(
            (match for match in year_matches if match.start() > 0),
            None,
        )
        year = year_match.group() if year_match else ""
        # Clean year to just digits
        year_clean = re.sub(r'[^0-9]', '', year) if year else ""

        # Determine split point
        split_pos = None
        if year_match:
            split_pos = year_match.start()
        else:
            # Look for first quality/resolution tag
            quality_patterns = [
                r'\b\d{3,4}p\b',                     # 480p, 720p, 1080p
                r'\b(HDRip|WEB-DL|BluRay|DVDRip|BRRip|HDTV|WEBRip|DS4K|'
                r'HDTC|HDTS|HDCAM|CAMRip|Hall[- ]?Print|Recording)\b',
                r'\.(mkv|mp4|avi|m4v)$'              # file extension at end
            ]
            for pat in quality_patterns:
                q_match = re.search(pat, text, re.IGNORECASE)
                if q_match:
                    split_pos = q_match.start()
                    break

        # Extract title
        if split_pos is not None:
            title_part = text[:split_pos].strip()
        else:
            title_part = text

        # Clean title
        title = title_part
        # Replace separators with space
        title = re.sub(r'[._\-]+', ' ', title)
        # Remove any remaining brackets and their content (often group names)
        title = re.sub(r'[\[\(].*?[\]\)]', '', title)
        # Remove URLs, mentions, hashtags
        title = re.sub(r'https?://\S+', '', title)
        title = re.sub(r'@\w+', '', title)
        title = re.sub(r'#\w+', '', title)
        # Collapse multiple spaces and strip
        title = re.sub(r'\s+', ' ', title).strip()
        # Remove trailing noise words (common tech tags)
        junk_words = [
            'hindi', 'english', 'tamil', 'telugu', 'malayalam', 'kannada', 'bengali',
            'dubbed', 'multi', 'audio', 'ddp', 'web', 'dl', 'bluray', 'amzn', 'hevc',
            'x264', 'x265', 'mkv', 'mp4', 'avi', '480p', '720p', '1080p', '2160p',
            'hdrip', 'webdl', 'webrip', 'hdtv', 'ds4k', 'uncut', 'extended', 'directors',
            'cut', 'edition', 'repack', 'proper', 'internal', 'nf', 'hulu', 'hotstar',
            'sony', 'zee5', 'mubi', 'esub', 'sub', 'aac', 'ac3', 'dd5', 'dd2', 'ddp5',
            'ddp2', 'xvid', 'divx', 'remux', 'bdrip', 'brrip', 'dvdrip', 'dvdr', 'pal',
            'ntsc', 'region', 'free', 'watch', 'online', 'download',
            'south', 'org', 'dual', 'truehd', 'atmos', 'dts', 'mp3',
            'flac', 'opus', 'aac2', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9',
            'xvid', 'full', 'half', 'brrip', 'bdrip', 'web', 'dl', 'hdr'
        ]
        words = title.split()
        if words:
            # Remove trailing junk words
            while words and words[-1].lower() in junk_words:
                words.pop()
            # Also remove leading junk? (rare, but possible)
            while words and words[0].lower() in junk_words:
                words.pop(0)
            title = ' '.join(words)

        # If title is too short after cleaning, reject it
        if len(title) < 3:
            title = "UNKNOWN"

        # 4. Language extraction (same as original)
        languages = []
        lang_map = {
            'japanese|日本語': 'Japanese', 'english': 'English',
            'hindi|हिन्दी': 'Hindi', 'tamil|தமிழ்': 'Tamil',
            'telugu|తెలుగు': 'Telugu', 'malayalam': 'Malayalam',
            'korean': 'Korean', 'dual.*audio': 'Dual Audio',
            'multi.*audio': 'Multi Audio'
        }
        for pattern, name in lang_map.items():
            if re.search(pattern, text, re.IGNORECASE):
                languages.append(name)
        language = ', '.join(dict.fromkeys(languages)) if languages else ""

        # 5. Extra info (for movies, we might capture edition like UNCUT, EXTENDED)
        extra_parts = []
        edition_match = re.search(r'\b(UNCUT|EXTENDED|DIRECTOR\'?S?\s*CUT|THEATRICAL|UNRATED|REMASTERED)\b', text, re.IGNORECASE)
        if edition_match:
            extra_parts.append(edition_match.group(0).upper())
        part_match = re.search(
            r'(?i)\b(?:PART|P)[\s._-]*0*(\d{1,3})\b', text
        )
        if part_match:
            extra_parts.append(f"PART{int(part_match.group(1)):03d}")
        extra_info = " ".join(extra_parts)

        # 6. Category
        category = "Movies"

        logger.info(f"✅ Movie Fallback: '{title}' | Year: {year_clean} | Lang: {language} | Extra: {extra_info} | Cat: {category}")

        return {
            "title": title,
            "year": year_clean,
            "language": language,
            "extra_info": extra_info,
            "category": category
        }

    except Exception as e:
        logger.error(f"❌ Fallback error: {e}")
        return {"title": "UNKNOWN", "year": "", "language": "", "extra_info": "", "category": ""}


async def _extract_web_series(text, original):
    try:
        # 1. Episode formats ko normalize karo (to22, ep22, space etc.)
        text = normalize_episodes(text)
        
        # 2. Remove language indicators line if present
        text = re.sub(r'🔊.*?(?:\n|$)', '', text, flags=re.DOTALL)

        # 2. Find season/episode/part position to split title
        split_pos = None
        season_patterns = [
            r'\bPart\s*\d+\b', r'\bP\d+\b',
            r'\bS\d{1,2}\b', r'\bSeason\s*\d+\b',
            r'\bS\d{1,2}E\d{1,3}\b', r'\[?E\d{1,3}[-~_]\d{1,3}\]?',
            r'\bEP\s*\d{1,3}(?:[-~_]\d{1,3})?\b', r'\bEpisode\s*\d+\b'
        ]
        for pattern in season_patterns:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                split_pos = match.start()
                break

        # 3. Extract title
        if split_pos is not None:
            title = text[:split_pos].strip()
        else:
            title = text

        # 4. Clean title (similar to movie cleaning)
        title = re.sub(r'[A-ZА-Я]{2,}\s*!+\s*\w+$', '', title, flags=re.IGNORECASE)
        title = re.sub(r'\[.*?\]', '', title)
        title = re.sub(r'\(.*?\)', '', title)
        title = re.sub(r'by\s+\w+$', '', title, flags=re.IGNORECASE)
        title = re.sub(r'https?://\S+', '', title)
        title = re.sub(r'@\w+', '', title)
        title = re.sub(r'#\w+', '', title)
        title = re.sub(r'[_\.\-]+', ' ', title)
        title = re.sub(r'\s+', ' ', title).strip()

        # Remove trailing junk words (common in web series too)
        junk = ['hindi', 'english', 'tamil', 'telugu', 'dubbed', 'multi', 'audio',
                'ddp', 'web', 'dl', 'bluray', 'amzn', 'hevc', 'x264', 'x265', 'mkv']
        words = title.split()
        while words and words[-1].lower() in junk:
            words.pop()
        title = ' '.join(words)

        # 5. Extract metadata
        year_match = re.search(r'[\(\[]?(19|20)\d{2}[\)\]]?', text)
        year = re.search(r'(19|20)\d{2}', year_match.group()) if year_match else ""
        year = year.group() if year else ""

        # Languages
        languages = []
        lang_map = {
            'japanese|日本語': 'Japanese', 'english': 'English',
            'hindi|हिन्दी': 'Hindi', 'tamil|தமிழ்': 'Tamil',
            'telugu|తెలుగు': 'Telugu', 'malayalam': 'Malayalam',
            'korean': 'Korean', 'dual.*audio': 'Dual Audio',
            'multi.*audio': 'Multi Audio'
        }
        for pattern, name in lang_map.items():
            if re.search(pattern, text, re.IGNORECASE):
                languages.append(name)
        language = ', '.join(dict.fromkeys(languages)) if languages else ""

        # Extra info (season/episodes/parts)
        extra_parts = []
        
        # Pehle Part dhoondo (e.g., P1, Part 1)
        p_match = re.search(r'(?i)\b(Part\s*\d+|P\d+)\b', text)
        if p_match:
            extra_parts.append(p_match.group().upper())
            
        s_match = re.search(r'(?i)(s\d{1,2}|season\s*\d+)', text)
        if s_match:
            extra_parts.append(s_match.group().upper())
        
        # Episode detection — S04E01 combined format + standalone E01/EP01
        e_match = re.search(
            r'(?i)(?:'
            r'S\d{1,2}(E\d{1,3}(?:\s*[-~_]\s*E?\d{1,3})?)'  # S04E01 or S04E01-E03
            r'|(\[?(?:ep|e|episode)\s*\d{1,3}\s*(?:[-~_]|to)\s*(?:e|ep)?\s*\d{1,3}\]?)'  # E01-E03, EP1 to 5
            r'|\b((?:ep|e|episode)\s*\d{1,3})\b'  # Standalone E01, EP01, Episode 1
            r')', text)
        if e_match:
            ep = (e_match.group(1) or e_match.group(2) or e_match.group(3) or '').strip()
            ep = re.sub(r'[\[\]]', '', ep).upper()
            if ep:
                extra_parts.append(ep)
            
        if re.search(r'(?i)(combined|complete|batch)', text):
            extra_parts.append('COMBINED')
            
        extra_info = ' '.join(extra_parts)

        # Category
        category = "Web Series"

        # Final check
        if not title or len(title) < 2:
            title = "UNKNOWN"

        logger.info(f"✅ Web Series Fallback: '{title}' | Year: {year} | Lang: {language} | Extra: {extra_info} | Cat: {category}")
        return {
            "title": title,
            "year": year,
            "language": language,
            "extra_info": extra_info,
            "category": category
        }
    except Exception as e:
        logger.error(f"❌ Web series fallback error: {e}")
        return {"title": "UNKNOWN", "year": "", "language": "", "extra_info": "", "category": ""}
# ==================== MEMBERSHIP CHECK LOGIC ====================
async def is_user_member(context, user_id: int, force_fresh: bool = False):
    """Check if user is member of channel and group (Smart Auto-Switch Logic)"""
    global ACTIVE_FSUB, BACKUP_FSUB_LIST
    
    if not FORCE_JOIN_ENABLED:
        return {'is_member': True, 'channel': True, 'group': True, 'error': None}
    
    current_time = datetime.now()
    if not force_fresh and user_id in verified_users:
        last_checked, cached = verified_users[user_id]
        if (current_time - last_checked).total_seconds() < VERIFICATION_CACHE_TIME:
            return cached
    
    result = {'is_member': False, 'channel': False, 'group': False, 'error': None}
    VALID_STATUSES = ['member', 'administrator', 'creator']
    
    # Start both membership checks together. Telegram API round trips are
    # independent, so waiting for the channel check before starting the group
    # check needlessly adds both network latencies to every uncached message.
    async def check_required_group():
        try:
            member = await asyncio.wait_for(context.bot.get_chat_member(
                chat_id=REQUIRED_GROUP_ID,
                user_id=user_id,
            ), timeout=5)
            return member.status in VALID_STATUSES
        except Exception as e:
            logger.error(f"Group Check Error: {e}")
            result['error'] = 'membership_check_unavailable'
            return False

    group_check_task = asyncio.create_task(check_required_group())

    # --- 1. SMART CHANNEL CHECK (WITH AUTO-SWITCH) ---
    try:
        channel_member = await asyncio.wait_for(
            context.bot.get_chat_member(chat_id=ACTIVE_FSUB['id'], user_id=user_id),
            timeout=5,
        )
        if channel_member.status in VALID_STATUSES:
            result['channel'] = True
            
    except telegram.error.Forbidden as e:
        # 🚨 ERROR 1: Bot ko channel se nikal diya gaya hai!
        logger.error(f"🚨 Bot banned from channel! Switching FSub...")
        if BACKUP_FSUB_LIST:
            next_backup = BACKUP_FSUB_LIST.pop(0)
            ACTIVE_FSUB['id'] = next_backup['id']
            ACTIVE_FSUB['url'] = next_backup['url']
            
            # Admin ko SOS Alert bhejo!
            try:
                await context.bot.send_message(
                    chat_id=ADMIN_USER_ID, 
                    text=f"🚨 **URGENT ALARM!** 🚨\n\nTumhara Main Channel ban ho gaya hai ya bot ko admin se hata diya gaya hai!\n\n✅ Maine automatically FSub ko naye channel par shift kar diya hai: {ACTIVE_FSUB['url']}", 
                    parse_mode='Markdown'
                )
            except: pass
            
            # Naye channel ke sath wapas check karo
            if not group_check_task.done():
                group_check_task.cancel()
            return await is_user_member(context, user_id, force_fresh)
        else:
            result['channel'] = True # Agar saare backup khatam, toh FSub bypass kar do taaki bot chalta rahe
            
    except telegram.error.BadRequest as e:
        if "chat not found" in str(e).lower():
            # 🚨 ERROR 2: Channel Telegram ne uda diya (Delete ho gaya)
            logger.error(f"🚨 Channel Deleted! Switching FSub...")
            if BACKUP_FSUB_LIST:
                next_backup = BACKUP_FSUB_LIST.pop(0)
                ACTIVE_FSUB['id'] = next_backup['id']
                ACTIVE_FSUB['url'] = next_backup['url']
                
                try:
                    await context.bot.send_message(
                        chat_id=ADMIN_USER_ID, 
                        text=f"🚨 **URGENT ALARM!** 🚨\n\nMain Channel Telegram dwara Delete/Ban kar diya gaya hai!\n\n✅ Maine traffic backup par shift kar diya hai: {ACTIVE_FSUB['url']}", 
                        parse_mode='Markdown'
                    )
                except: pass
                
                if not group_check_task.done():
                    group_check_task.cancel()
                return await is_user_member(context, user_id, force_fresh)
            else:
                result['channel'] = True
        else:
            # Koi chhota mota network error, channel active hai
            result['channel'] = False 
            
    except Exception as e:
        # Temporary glitch (ignore and allow/deny gracefully without switching)
        logger.error(f"Temporary Channel Check Error: {e}")
        result['channel'] = False 
        result['error'] = 'membership_check_unavailable'

    # --- 2. GROUP CHECK ---
    result['group'] = await group_check_task

    result['is_member'] = result['channel'] and result['group']
    # A Telegram timeout is not a real membership result. Caching it for an
    # hour prevented already-joined users from searching after one glitch.
    if not result['error']:
        verified_users[user_id] = (current_time, result)
    
    return result

def get_join_keyboard():
    """Join buttons keyboard"""
    global ACTIVE_FSUB
    return InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📢 Join Channel", url=ACTIVE_FSUB['url']),
            InlineKeyboardButton("💬 Join Group", url=FILMFYBOX_GROUP_URL)
        ],
        [InlineKeyboardButton("✅ Joined Both - Verify", callback_data="verify")]
    ])

def get_join_message(channel_status, group_status):
    """Generate message based on what is missing"""
    if not channel_status and not group_status:
        missing = "Channel and Group both"
    elif not channel_status:
        missing = "Channel"
    else:
        missing = "Group"
    
    return (
        f"📂 **Your File is Ready!**\n\n"
        f"🚫 **But Access Denied**\n\n"
        f"You haven't joined {missing}!\n\n"
        f"📢 Channel: {'✅' if channel_status else '❌'}\n"
        f"💬 Group: {'✅' if group_status else '❌'}\n\n"
        f"Join both, then click **Verify** button 👇"
    )

def is_valid_url(url):
    """Check if a URL is valid"""
    try:
        result = urlparse(url)
        return all([result.scheme, result.netloc])
    except ValueError:
        return False

def normalize_url(url):
    """Normalize and clean URLs"""
    try:
        if not url.startswith(('http://', 'https://')):
            url = 'https://' + url

        if 'blogspot.com' in url and 'import-urlhttpsfonts' in url:
            url = url.replace('import-urlhttpsfonts', 'import-url-https-fonts')

        if '#' in url:
            base, anchor = url.split('#', 1)
            parsed = urlparse(base)
            normalized_base = urlunparse((
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                parsed.params,
                parsed.query,
                ''
            ))
            url = f"{normalized_base}#{anchor}"
        else:
            parsed = urlparse(url)
            url = urlunparse((
                parsed.scheme,
                parsed.netloc,
                parsed.path,
                parsed.params,
                parsed.query,
                parsed.fragment
            ))

        return url
    except:
        return url

def _normalize_title_for_match(title: str) -> str:
    """Normalize title for fuzzy matching"""
    if not title:
        return ""
    t = re.sub(r'[^\w\s]', ' ', title)
    t = re.sub(r'\s+', ' ', t).strip()
    return t.lower()

# NEW: Function to safely escape characters for Admin Notification
def escape_markdown_v2(text: str) -> str:
    """Escapes special characters for Markdown V2 formatting."""
    # Use the simplest escape for characters that commonly break parsing
    return re.sub(r'([_*\[\]()~`>#+\-=|{}.!])', r'\\\1', text)

async def send_multi_bot_message(target_user_id, text_message, parse_mode='HTML'):
    """Teeno bots se message bhejkar try karega, jo chal jaye wahi sahi."""
    # Apne .env wale tokens yahan laayein
    tokens = [
        os.environ.get("TELEGRAM_BOT_TOKEN"),
        os.environ.get("BOT_TOKEN_2"),
        os.environ.get("BOT_TOKEN_3")
    ]
    tokens = [t for t in tokens if t] # Khali tokens hata do
    
    for token in tokens:
        try:
            # Temporary bot instance banayega aur message bhejega
            temp_bot = telegram.Bot(token=token)
            await temp_bot.send_message(chat_id=target_user_id, text=text_message, parse_mode=parse_mode)
            return True # Success ho gaya, function khatam
        except telegram.error.Forbidden:
            continue # User ne ye bot block kiya hai, agle bot par jao
        except Exception as e:
            logger.error(f"Multi-bot send error: {e}")
            continue
            
    return False # Teeno bots se fail ho gaya

def get_last_similar_request_for_user(user_id: int, title: str, minutes_window: int = REQUEST_COOLDOWN_MINUTES):
    """Look up the user's most recent request that is sufficiently similar to title"""
    conn = get_db_connection()
    if not conn:
        return None

    cur = None
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT movie_title, requested_at
            FROM user_requests
            WHERE user_id = %s
            ORDER BY requested_at DESC
            LIMIT 200
        """, (user_id,))
        rows = cur.fetchall()
        cur.close()
        close_db_connection(conn)

        if not rows:
            return None

        now = datetime.now()
        cutoff = now - timedelta(minutes=minutes_window)
        norm_target = _normalize_title_for_match(title)

        for stored_title, requested_at in rows:
            if not stored_title or not requested_at:
                continue
            try:
                if isinstance(requested_at, datetime):
                    requested_time = requested_at
                else:
                    requested_time = datetime.strptime(str(requested_at), '%Y-%m-%d %H:%M:%S')
            except Exception:
                requested_time = requested_at

            if requested_time < cutoff:
                break

            norm_stored = _normalize_title_for_match(stored_title)
            score = fuzz.token_sort_ratio(norm_target, norm_stored)
            if score >= SIMILARITY_THRESHOLD:
                return {
                    "stored_title": stored_title,
                    "requested_at": requested_time,
                    "score": score
                }

        return None
    except Exception as e:
        logger.error(f"Error checking last similar request for user {user_id}: {e}")
        try:
            close_db_connection(conn)
        except:
            pass
        return None

def user_burst_count(user_id: int, window_seconds: int = 60):
    """Count how many requests this user made in the last window_seconds"""
    conn = get_db_connection()
    if not conn:
        return 0
    try:
        cur = conn.cursor()
        since = datetime.now() - timedelta(seconds=window_seconds)
        cur.execute("SELECT COUNT(*) FROM user_requests WHERE user_id = %s AND requested_at >= %s", (user_id, since))
        
        result = cur.fetchone()
        cnt = result[0] if result else 0 
        
        cur.close()
        close_db_connection(conn)
        return cnt
    except Exception as e:
        logger.error(f"Error counting burst requests for user {user_id}: {e}")
        try:
            close_db_connection(conn)
        except:
            pass
        return 0

# ==================== DATABASE-BACKED AUTO-DELETE FUNCTIONS ====================
USER_TEXT_DELETE_SECONDS = 5 * 60
USER_FILE_DELETE_SECONDS = 2 * 60

def _save_delete_queue(bot_username, chat_id, message_ids, delay):
    """Persist deletion deadlines in a worker thread, never on the bot loop."""
    conn = get_background_db_connection()
    if not conn:
        return
    try:
        with conn.cursor() as cur:
            for msg_id in message_ids:
                cur.execute(
                    """INSERT INTO auto_delete_queue
                        (bot_username, chat_id, message_id, delete_at)
                    VALUES (%s, %s, %s, NOW() + (%s * INTERVAL '1 second'))""",
                    (bot_username, chat_id, msg_id, delay),
                )
        conn.commit()
    finally:
        close_db_connection(conn)


async def add_messages_to_db_queue(context, chat_id, message_ids, delay):
    """Persist deletion deadlines without delaying concurrent user messages."""
    try:
        bot_username = context.bot.username
        if not bot_username:
            bot_username = (await context.bot.get_me()).username
        await run_async(_save_delete_queue, bot_username, chat_id, message_ids, delay)
    except Exception as e:
        logger.error(f"Error saving to delete queue: {e}")

async def delete_messages_after_delay(context, chat_id, message_ids, delay=USER_TEXT_DELETE_SECONDS):
    """Persist messages for deletion after restarts."""
    await add_messages_to_db_queue(context, chat_id, message_ids, delay)

async def delete_message_directly_after_delay(context, chat_id, message_id, delay):
    """Delete the message in-process as a fast path; the DB queue remains the durable backup."""
    await asyncio.sleep(delay)
    try:
        await context.bot.delete_message(chat_id=chat_id, message_id=message_id)
    except telegram.error.BadRequest as exc:
        message = str(exc).lower()
        if "not found" not in message and "message to delete not found" not in message:
            logger.warning(
                "Direct auto-delete failed for chat=%s message=%s: %s",
                chat_id, message_id, exc
            )
    except Exception as exc:
        logger.warning(
            "Direct auto-delete failed for chat=%s message=%s: %s",
            chat_id, message_id, exc
        )

def track_message_for_deletion(context, chat_id, message_id, delay=USER_TEXT_DELETE_SECONDS):
    """Queue a message durably and schedule an in-process deletion fallback."""
    if not message_id:
        return
    logger.info(
        "Tracking message for auto-delete: chat=%s message=%s delay=%ss",
        chat_id, message_id, delay
    )
    
    queue_task = asyncio.create_task(
        add_messages_to_db_queue(context, chat_id, [message_id], delay)
    )
    direct_task = asyncio.create_task(
        delete_message_directly_after_delay(
            context, chat_id, message_id, delay
        )
    )
    for task in (queue_task, direct_task):
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)

def track_user_message_for_deletion(context, chat_id, message, is_file=False):
    """Use the user-facing retention policy for text and downloadable files."""
    if not message:
        return
    delay = USER_FILE_DELETE_SECONDS if is_file else USER_TEXT_DELETE_SECONDS
    track_message_for_deletion(context, chat_id, message.message_id, delay)

# ==================== DATABASE FUNCTIONS ====================

def save_post_to_db(
    movie_id, channel_id, message_id, bot_username, caption,
    media_file_id=None, media_type="photo", keyboard_data=None, topic_id=None, content_type="movies",
    movie_name=None, imdb_id=None, tmdb_id=None, channel_name=None
):
    """
    Post ka full data save karo.
    content_type = 'movies' / 'adult' / 'series' / 'anime'
    """
    conn = get_db_connection()
    if not conn:
        return False
    try:
        cur = conn.cursor()
        
        if not movie_name or not imdb_id:
            cur.execute("SELECT title, imdb_id FROM movies WHERE id = %s", (movie_id,))
            res = cur.fetchone()
            if res:
                if not movie_name: movie_name = res[0]
                if not imdb_id: imdb_id = res[1]

        cur.execute("""
            INSERT INTO channel_posts 
                (movie_id, channel_id, message_id, bot_username,
                 caption, media_file_id, media_type, 
                 keyboard_data, topic_id, content_type,
                 movie_name, imdb_id, tmdb_id, channel_name)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (channel_id, message_id) DO UPDATE SET
                caption       = EXCLUDED.caption,
                media_file_id = EXCLUDED.media_file_id,
                media_type    = EXCLUDED.media_type,
                keyboard_data = EXCLUDED.keyboard_data,
                topic_id      = EXCLUDED.topic_id,
                content_type  = EXCLUDED.content_type,
                movie_name    = COALESCE(EXCLUDED.movie_name, channel_posts.movie_name),
                imdb_id       = COALESCE(EXCLUDED.imdb_id, channel_posts.imdb_id),
                tmdb_id       = COALESCE(EXCLUDED.tmdb_id, channel_posts.tmdb_id),
                channel_name  = COALESCE(EXCLUDED.channel_name, channel_posts.channel_name)
        """, (
            movie_id, channel_id, message_id, bot_username,
            caption, media_file_id, media_type,
            json.dumps(keyboard_data) if keyboard_data else None,
            topic_id, content_type,
            movie_name, imdb_id, tmdb_id, channel_name
        ))
        conn.commit()
        cur.close()
        close_db_connection(conn)
        return True
    except Exception as e:
        logger.error(f"Save post error: {e}")
        if conn:
            conn.rollback()
            close_db_connection(conn)
        return False


# ==================== DUPLICATE POST CHECK ====================
def is_movie_posted_recently(movie_id, days=7, channel_ids=None):
    """Check if movie was posted within the last N days.
    When channel_ids is provided, checks only those target channel(s) so a prior
    post to a different channel (e.g. misrouted normal channel) does not block
    posting to the Anime channel.
    """
    conn = get_db_connection()
    if not conn:
        return False
    try:
        safe_days = max(1, int(days or 7))
        cur = conn.cursor()
        parsed_channel_ids = []
        if channel_ids:
            for ch in channel_ids:
                try:
                    parsed_channel_ids.append(int(str(ch).strip()))
                except (TypeError, ValueError):
                    continue

        if parsed_channel_ids:
            cur.execute(
                "SELECT 1 FROM channel_posts "
                "WHERE movie_id = %s "
                "AND channel_id = ANY(%s) "
                "AND posted_at >= NOW() - (%s * INTERVAL '1 day') "
                "LIMIT 1",
                (movie_id, parsed_channel_ids, safe_days)
            )
        else:
            cur.execute(
                "SELECT 1 FROM channel_posts "
                "WHERE movie_id = %s "
                "AND posted_at >= NOW() - (%s * INTERVAL '1 day') "
                "LIMIT 1",
                (movie_id, safe_days)
            )
        result = cur.fetchone()
        cur.close()
        return result is not None
    except Exception:
        return False
    finally:
        close_db_connection(conn)


# 👇👇👇 START COPY HERE (New Function) 👇👇👇
def _checkout_db_connection(*, web_request=False, role=None):
    """Wait briefly for a tiered DB slot, self-heal the pool, and discard stale sockets."""
    request_id = current_request_id()
    _db_checkout_tls.last_error = ""
    pool_ref = db_pool if db_pool is not None else _ensure_db_pool()
    if not pool_ref:
        reason = (
            f"db_pool_not_ready ({_db_pool_last_init_error})"
            if _db_pool_last_init_error
            else "db_pool_not_ready"
        )
        _db_checkout_tls.last_error = reason
        logger.error("Database pool is not ready request_id=%s reason=%s", request_id, reason)
        return None

    effective_role = role if role in ('web', 'bot', 'background') else ('web' if web_request else 'bot')
    acquire_timeout = (
        DB_POOL_BG_ACQUIRE_TIMEOUT_SECONDS
        if effective_role == 'background'
        else DB_POOL_ACQUIRE_TIMEOUT_SECONDS
    )
    started = time.monotonic()
    if not _db_pool_gate.acquire(effective_role, timeout=acquire_timeout):
        active = _db_pool_gate.active_count()
        _db_checkout_tls.last_error = (
            f"db_pool_timeout(role={effective_role}, active={active}/{DB_POOL_MAX_CONNECTIONS})"
        )
        logger.warning(
            "db_pool_checkout_timeout request_id=%s role=%s wait_ms=%s active=%s max=%s",
            request_id,
            effective_role,
            int(acquire_timeout * 1000),
            active,
            DB_POOL_MAX_CONNECTIONS,
        )
        return None

    connection = None
    lease_registered = False
    max_attempts = max(4, min(DB_POOL_MAX_CONNECTIONS, 8))
    last_attempt_error = ""
    try:
        # psycopg2's pool does not queue callers when all connections are in
        # use; the tiered gate above provides bounded waiting before getconn().
        # Multiple idle pooled sockets may have been closed by Supabase/PgBouncer,
        # so evict stale sockets across enough attempts to open a fresh healthy socket.
        for attempt in range(max_attempts):
            try:
                connection = pool_ref.getconn()
            except Exception as get_error:
                last_attempt_error = _sanitize_db_error(get_error)
                connection = None
                if attempt == 0:
                    logger.warning(
                        "Retrying DB pool getconn after %s request_id=%s role=%s",
                        last_attempt_error,
                        request_id,
                        effective_role,
                    )
                    time.sleep(0.15)
                    continue
                break

            if getattr(connection, 'closed', 0):
                last_attempt_error = "closed_pooled_socket"
                try:
                    pool_ref.putconn(connection, close=True)
                except Exception:
                    pass
                connection = None
                continue
            try:
                # Roll back any unfinished/aborted transaction. If this fails,
                # discard the dead connection and let the pool replace it.
                connection.rollback()
            except Exception as error:
                last_attempt_error = _sanitize_db_error(error)
                logger.warning(
                    "Discarding unhealthy pooled DB connection (%s)",
                    type(error).__name__,
                )
                try:
                    pool_ref.putconn(connection, close=True)
                except Exception:
                    pass
                connection = None
                continue

            active_connections = _db_pool_gate.register_lease(id(connection), effective_role)
            lease_registered = True
            _db_checkout_tls.last_error = ""
            waited_ms = int((time.monotonic() - started) * 1000)
            if waited_ms >= 100:
                logger.info(
                    "db_pool_checkout_wait request_id=%s role=%s wait_ms=%s active=%s max=%s",
                    request_id,
                    effective_role,
                    waited_ms,
                    active_connections,
                    DB_POOL_MAX_CONNECTIONS,
                )
            return connection

        _db_checkout_tls.last_error = last_attempt_error or f"unhealthy_pooled_connections(attempts={max_attempts})"
        logger.error(
            "db_pool_checkout_unhealthy request_id=%s role=%s attempts=%s reason=%s",
            request_id,
            effective_role,
            max_attempts,
            _db_checkout_tls.last_error,
        )
        return None
    except Exception as e:
        _db_checkout_tls.last_error = _sanitize_db_error(e)
        logger.error(
            "Error getting DB connection request_id=%s role=%s type=%s",
            request_id,
            effective_role,
            type(e).__name__,
        )
        return None
    finally:
        if not lease_registered:
            if connection is not None:
                try:
                    pool_ref.putconn(connection, close=True)
                except Exception:
                    pass
            _db_pool_gate.release_unregistered(effective_role)


def get_db_connection():
    """Get a pooled DB connection for interactive bot work (search, file delivery, callbacks)."""
    return _checkout_db_connection(role='bot')


def get_background_db_connection():
    """Get a capped pooled DB connection for background workers & telemetry."""
    return _checkout_db_connection(role='background')


def get_web_db_connection():
    """Get a pooled DB connection while preserving Mini App capacity."""
    return _checkout_db_connection(role='web')

def close_db_connection(conn):
    """Connection ko wapas pool me dalne ke liye helper"""
    if not conn:
        return
    lease_role = _db_pool_gate.release_lease(id(conn))
    if lease_role is None:
        # Prevent duplicate cleanup paths from returning a connection twice;
        # another request may already have checked it out again.
        logger.debug("Ignoring duplicate or unmanaged DB connection return.")
        return
    try:
        if db_pool:
            try:
                conn.rollback()
                db_pool.putconn(conn)
            except Exception as error:
                logger.warning(
                    "Discarding DB connection on return (%s)",
                    type(error).__name__,
                )
                try:
                    db_pool.putconn(conn, close=True)
                except Exception:
                    pass
    finally:
        _db_pool_gate.release_role(lease_role)


def _get_user_request_stats(user_id):
    """Read user-facing stats in a worker thread, never on the bot event loop."""
    conn = get_db_connection()
    if not conn:
        return None
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM user_requests WHERE user_id = %s",
            (user_id,),
        )
        requested = cur.fetchone()[0]
        cur.execute(
            "SELECT COUNT(*) FROM user_requests WHERE user_id = %s AND notified = TRUE",
            (user_id,),
        )
        fulfilled = cur.fetchone()[0]
        cur.close()
        return requested, fulfilled
    except Exception as exc:
        logger.error("User stats lookup failed (%s)", type(exc).__name__)
        return None
    finally:
        close_db_connection(conn)


def _get_movie_file_count(movie_id):
    """Fetch the existing file count without blocking Telegram updates."""
    conn = get_db_connection()
    if not conn:
        return 0
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT COUNT(*) FROM movie_files WHERE movie_id = %s",
            (movie_id,),
        )
        count = cur.fetchone()[0]
        cur.close()
        return count
    except Exception as exc:
        logger.error("Existing movie file count lookup failed (%s)", type(exc).__name__)
        return 0
    finally:
        close_db_connection(conn)


def _update_movie_poster(movie_id, public_url):
    """Persist a poster URL in a worker thread and report whether it changed."""
    conn = get_db_connection()
    if not conn:
        return False
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE movies SET poster_url = %s WHERE id = %s",
            (public_url, movie_id),
        )
        updated = cur.rowcount > 0
        conn.commit()
        cur.close()
        return updated
    except Exception as exc:
        logger.error("Poster update failed (%s)", type(exc).__name__)
        try:
            conn.rollback()
        except Exception:
            pass
        return False
    finally:
        close_db_connection(conn)


BATCH_PROCESS_ID = str(uuid.uuid4())
_RECOVERED_BATCH_IDS = set()
_ACTIVE_BATCH_RETRY_TASKS = {}


def _batch_job_create(batch_id, admin_id, kind, start_update_id=None, bot_id=None):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while creating batch checkpoint")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_batches
                    (id, admin_id, bot_id, kind, status, start_update_id,
                     lease_owner, lease_until)
                VALUES (
                    %s, %s, %s, %s, 'collecting', %s, %s,
                    CURRENT_TIMESTAMP + INTERVAL '5 minutes'
                )
                ON CONFLICT (id) DO NOTHING
                """,
                (
                    batch_id, admin_id, bot_id, kind, start_update_id,
                    BATCH_PROCESS_ID,
                ),
            )
        conn.commit()
        return batch_id
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_job_update(batch_id, **fields):
    allowed = {
        "status", "closing_update_id", "movie_id", "movie_metadata",
        "lease_owner", "completed_at",
    }
    updates = {key: value for key, value in fields.items() if key in allowed}
    if not updates:
        return
    assignments = []
    values = []
    for key, value in updates.items():
        if key == "movie_metadata":
            assignments.append("movie_metadata = %s::jsonb")
            values.append(json.dumps(value or {}))
        elif key == "completed_at" and value == "now":
            assignments.append("completed_at = CURRENT_TIMESTAMP")
        else:
            assignments.append(f"{key} = %s")
            values.append(value)
    assignments.extend([
        "updated_at = CURRENT_TIMESTAMP",
        "last_progress_at = CURRENT_TIMESTAMP",
    ])
    if "status" in updates:
        if (
            updates["status"] in ("collecting", "processing")
            and updates.get("lease_owner", BATCH_PROCESS_ID) is not None
        ):
            assignments.append(
                "lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes'"
            )
        else:
            assignments.append("lease_until = NULL")
    elif "lease_owner" in updates:
        if updates["lease_owner"] is not None:
            assignments.append(
                "lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes'"
            )
        else:
            assignments.append("lease_until = NULL")
    else:
        assignments.append(
            "lease_until = CASE WHEN status IN ('collecting', 'processing') "
            "AND lease_owner IS NOT NULL THEN CURRENT_TIMESTAMP + "
            "INTERVAL '5 minutes' ELSE lease_until END"
        )
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while updating batch checkpoint")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE ingestion_batches SET "
                + ", ".join(assignments)
                + " WHERE id = %s",
                values + [batch_id],
            )
            if cur.rowcount != 1:
                raise LookupError("Batch checkpoint no longer exists")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_active_heartbeat():
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while renewing batch leases")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingestion_batches
                SET lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes',
                    updated_at = CURRENT_TIMESTAMP
                WHERE lease_owner = %s
                  AND status IN ('collecting', 'processing')
                """,
                (BATCH_PROCESS_ID,),
            )
            cur.execute(
                """
                UPDATE ingestion_batch_items AS i
                SET lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes',
                    updated_at = CURRENT_TIMESTAMP
                FROM ingestion_batches AS b
                WHERE i.batch_id = b.id
                  AND i.lease_owner = %s
                  AND i.state = 'processing'
                  AND b.lease_owner = %s
                  AND b.status IN ('collecting', 'processing')
                """,
                (BATCH_PROCESS_ID, BATCH_PROCESS_ID),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_item_create(batch_id, update_id, message, record):
    media = message.document or message.video
    chat = getattr(message, "chat", None)
    if not media or chat is None or update_id is None:
        raise ValueError("Batch file update is missing its Telegram message reference")
    media_type = "video" if message.video else "document"
    evidence = {
        "caption_evidence": record.get("caption_evidence") or {},
        "filename_evidence": record.get("filename_evidence") or {},
        "forward_source": record.get("forward_source") or {},
        "thumb_id": record.get("thumb_id"),
    }
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while accepting batch file")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_batch_items
                    (batch_id, update_id, source_chat_id, source_message_id,
                     media_type, file_id, file_unique_id, file_name, file_size,
                     caption, evidence)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                ON CONFLICT (batch_id, update_id) DO UPDATE
                    SET updated_at = ingestion_batch_items.updated_at
                RETURNING id, state, stage
                """,
                (
                    batch_id, update_id, chat.id, message.message_id,
                    media_type, getattr(media, "file_id", None),
                    getattr(media, "file_unique_id", None),
                    record.get("file_name") or getattr(media, "file_name", "") or "",
                    getattr(media, "file_size", 0) or 0,
                    message.caption or message.text or "",
                    json.dumps(evidence),
                ),
            )
            result = cur.fetchone()
        conn.commit()
        if not result:
            raise RuntimeError("Batch file checkpoint insert returned no row")
        return result[0]
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_item_update(item_id, **fields):
    allowed = {
        "state", "stage", "attempts", "movie_id", "movie_file_id",
        "storage_map", "storage_pending_chat", "error_class", "error_detail",
        "retry_after_at",
    }
    updates = {key: value for key, value in fields.items() if key in allowed}
    if not updates:
        return
    assignments = []
    values = []
    for key, value in updates.items():
        if key == "storage_map":
            assignments.append("storage_map = %s::jsonb")
            values.append(json.dumps(value or {}))
        else:
            assignments.append(f"{key} = %s")
            values.append(value)
    assignments.append("updated_at = CURRENT_TIMESTAMP")
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while updating batch file")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE ingestion_batch_items SET "
                + ", ".join(assignments)
                + " WHERE id = %s",
                values + [item_id],
            )
            if cur.rowcount != 1:
                raise LookupError("Batch file checkpoint no longer exists")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_item_fetch(item_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while reading batch file")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, batch_id, update_id, source_chat_id, source_message_id,
                       media_type, file_id, file_unique_id, file_name, file_size,
                       caption, evidence, state, stage, attempts, movie_id,
                       movie_file_id, storage_map, storage_pending_chat,
                       retry_after_at, error_class, error_detail
                FROM ingestion_batch_items WHERE id = %s
                """,
                (item_id,),
            )
            return cur.fetchone()
    finally:
        close_db_connection(conn)


def _batch_items_fetch(batch_id, unfinished_only=False):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while reading batch files")
    try:
        with conn.cursor() as cur:
            query = """
                SELECT id, batch_id, update_id, source_chat_id, source_message_id,
                       media_type, file_id, file_unique_id, file_name, file_size,
                       caption, evidence, state, stage, attempts, movie_id,
                       movie_file_id, storage_map, storage_pending_chat,
                       retry_after_at, error_class, error_detail
                FROM ingestion_batch_items WHERE batch_id = %s
            """
            if unfinished_only:
                # Background recovery requeues bounded safe failures first;
                # this query returns the active work it can now claim.
                query += " AND state IN ('pending', 'processing')"
            cur.execute(query + " ORDER BY update_id, id", (batch_id,))
            return cur.fetchall()
    finally:
        close_db_connection(conn)


def _batch_job_fetch(batch_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while reading batch")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, admin_id, kind, status, start_update_id,
                       closing_update_id, movie_id, movie_metadata,
                       lease_owner, lease_until
                FROM ingestion_batches WHERE id = %s
                """,
                (batch_id,),
            )
            return cur.fetchone()
    finally:
        close_db_connection(conn)


def _batch_job_claim(batch_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while claiming batch recovery")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingestion_batches
                SET status = 'processing',
                    lease_owner = %s,
                    lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes',
                    updated_at = CURRENT_TIMESTAMP
                WHERE id = %s
                  AND status IN (
                      'collecting', 'processing', 'failed', 'completed_with_errors'
                  )
                  AND (lease_until IS NULL OR lease_until < CURRENT_TIMESTAMP
                       OR lease_owner = %s)
                RETURNING id
                """,
                (BATCH_PROCESS_ID, batch_id, BATCH_PROCESS_ID),
            )
            claimed = cur.fetchone()
        conn.commit()
        return bool(claimed)
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_item_claim(item_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while claiming batch file")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingestion_batch_items
                SET state = 'processing', attempts = attempts + 1,
                    lease_owner = %s,
                    lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes',
                    updated_at = CURRENT_TIMESTAMP,
                    error_class = NULL, error_detail = NULL
                WHERE id = %s
                  AND (
                      state = 'pending'
                      OR (state = 'processing' AND (lease_until IS NULL OR lease_until < CURRENT_TIMESTAMP))
                  )
                RETURNING id
                """,
                (BATCH_PROCESS_ID, item_id),
            )
            claimed = cur.fetchone()
        conn.commit()
        return bool(claimed)
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_job_snapshot(batch_id, admin_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while reading batch status")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT b.id, b.kind, b.status, b.created_at, b.last_progress_at,
                       COUNT(i.id),
                       COUNT(i.id) FILTER (WHERE i.state = 'succeeded'),
                       COUNT(i.id) FILTER (WHERE i.state = 'skipped'),
                       COUNT(i.id) FILTER (WHERE i.state = 'failed'),
                       COUNT(i.id) FILTER (WHERE i.state = 'unrecoverable'),
                       COUNT(i.id) FILTER (WHERE i.state = 'pending'),
                       COUNT(i.id) FILTER (WHERE i.state = 'processing')
                FROM ingestion_batches b
                LEFT JOIN ingestion_batch_items i ON i.batch_id = b.id
                WHERE b.id = %s AND b.admin_id = %s
                GROUP BY b.id
                """,
                (batch_id, admin_id),
            )
            return cur.fetchone()
    finally:
        close_db_connection(conn)


def _batch_latest_job_id(admin_id):
    """Return the admin's most recently active batch for command shortcuts."""
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while finding latest batch")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id
                FROM ingestion_batches
                WHERE admin_id = %s
                ORDER BY updated_at DESC, created_at DESC
                LIMIT 1
                """,
                (admin_id,),
            )
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        close_db_connection(conn)


def _batch_job_finish(batch_id, admin_id):
    snapshot = _batch_job_snapshot(batch_id, admin_id)
    if not snapshot:
        raise LookupError("Batch checkpoint no longer exists")
    failed_count = (
        (snapshot[8] or 0)
        + (snapshot[9] or 0)
        + (snapshot[10] or 0)
        + (snapshot[11] or 0)
    )
    _batch_job_update(
        batch_id,
        status="completed_with_errors" if failed_count else "completed",
        completed_at="now",
        lease_owner=None,
    )
    return snapshot


def _batch_item_retry_failed(batch_id, admin_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while retrying batch files")
    try:
        with conn.cursor() as cur:
            # Manual /batchretry explicitly overrides automatic backoff (retry_after_at)
            # and also releases any stale-lease processing items or already-pending items
            # left stranded by an earlier interrupted retry.
            cur.execute(
                """
                UPDATE ingestion_batch_items AS i
                SET state = 'pending',
                    attempts = 0,
                    error_class = NULL,
                    error_detail = NULL,
                    retry_after_at = NULL,
                    lease_owner = NULL,
                    lease_until = NULL,
                    updated_at = CURRENT_TIMESTAMP
                FROM ingestion_batches AS b
                WHERE i.batch_id = b.id AND i.batch_id = %s AND b.admin_id = %s
                  AND (
                      (
                          i.state = 'failed'
                          AND i.stage IN (
                              'accepted', 'identity_reconciliation', 'metadata_lookup',
                              'movie_db_committed', 'storage_copying', 'storage_copied',
                              'file_db_committed'
                          )
                      )
                      OR (
                          i.state = 'processing'
                          AND (i.lease_until IS NULL OR i.lease_until < CURRENT_TIMESTAMP)
                      )
                  )
                """,
                (batch_id, admin_id),
            )
            cur.execute(
                """
                SELECT COUNT(i.id)
                FROM ingestion_batch_items AS i
                JOIN ingestion_batches AS b ON b.id = i.batch_id
                WHERE i.batch_id = %s AND b.admin_id = %s
                  AND i.state = 'pending'
                """,
                (batch_id, admin_id),
            )
            row = cur.fetchone()
            retried = int(row[0] or 0) if row else 0
            if retried:
                cur.execute(
                    """
                    UPDATE ingestion_batches
                    SET status = 'processing', completed_at = NULL,
                        lease_owner = NULL, lease_until = NULL,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = %s AND admin_id = %s
                      AND status IN (
                          'collecting', 'processing', 'failed',
                          'completed_with_errors', 'completed'
                      )
                    """,
                    (batch_id, admin_id),
                )
        conn.commit()
        return retried
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_items_retry_due(batch_id):
    """Requeue bounded failures that can safely be retried without an admin."""
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while scheduling batch retries")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingestion_batch_items
                SET state = 'pending', error_class = NULL, error_detail = NULL,
                    retry_after_at = NULL, lease_owner = NULL, lease_until = NULL,
                    updated_at = CURRENT_TIMESTAMP
                WHERE batch_id = %s
                  AND state = 'failed'
                  AND attempts < %s
                  AND storage_pending_chat IS NULL
                  AND stage IN (
                      'accepted', 'identity_reconciliation', 'metadata_lookup',
                      'movie_db_committed', 'storage_copying', 'storage_copied',
                      'file_db_committed'
                  )
                  AND (retry_after_at IS NULL OR retry_after_at <= CURRENT_TIMESTAMP)
                  AND COALESCE(error_class, '') NOT IN (
                      'UnsupportedMedia', 'QualityDowngrade', 'NoStorageChannels',
                      'StorageCopyOutcomeUnknown', 'PartialStorageCopyOutcomeUnknown'
                  )
                  AND (error_class IS DISTINCT FROM 'AmbiguousMovieIdentity'
                       OR attempts < %s)
                """,
                (batch_id, AUTO_BATCH_MAX_ATTEMPTS,
                 AUTO_BATCH_AMBIGUOUS_MAX_ATTEMPTS),
            )
            retried = cur.rowcount
        conn.commit()
        return retried
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _batch_retry_after(attempts):
    """Exponential backoff for retries, capped at fifteen minutes."""
    delay_seconds = min(30 * (2 ** max(0, int(attempts or 1) - 1)), 900)
    return datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)


def _batch_recovery_job_fetch_by_id(batch_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while loading batch for retry")
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT b.id, b.admin_id, b.bot_id, b.kind, b.status,
                       b.start_update_id, b.closing_update_id,
                       b.movie_id, b.movie_metadata
                FROM ingestion_batches AS b
                WHERE b.id = %s
                """,
                (batch_id,),
            )
            return cur.fetchone()
    finally:
        close_db_connection(conn)


def _batch_recovery_jobs_fetch(limit=20, bot_id=None):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while finding interrupted batches")
    try:
        with conn.cursor() as cur:
            bot_filter = "AND (b.bot_id IS NULL OR b.bot_id = %s)" if bot_id is not None else ""
            params = []
            if bot_id is not None:
                params.append(bot_id)
            params.extend([
                AUTO_BATCH_MAX_ATTEMPTS,
                AUTO_BATCH_AMBIGUOUS_MAX_ATTEMPTS,
                AUTO_BATCH_MAX_ATTEMPTS,
                AUTO_BATCH_AMBIGUOUS_MAX_ATTEMPTS,
                max(1, min(int(limit), 100)),
            ])
            cur.execute(
                f"""
                SELECT b.id, b.admin_id, b.bot_id, b.kind, b.status,
                     b.start_update_id, b.closing_update_id,
                     b.movie_id, b.movie_metadata
                FROM ingestion_batches AS b
                WHERE b.status IN (
                    'collecting', 'processing', 'failed', 'completed_with_errors'
                )
                {bot_filter}
                AND (b.lease_until IS NULL OR b.lease_until < CURRENT_TIMESTAMP)
                AND (
                    EXISTS (
                        SELECT 1
                        FROM ingestion_batch_items AS i
                        WHERE i.batch_id = b.id
                            AND (
                                i.state = 'pending'
                                OR (i.state = 'processing'
                                    AND (i.lease_until IS NULL
                                         OR i.lease_until < CURRENT_TIMESTAMP))
                                OR (i.state = 'failed'
                                    AND i.attempts < %s
                                    AND i.storage_pending_chat IS NULL
                                    AND i.stage IN (
                                        'accepted', 'identity_reconciliation', 'metadata_lookup',
                                        'movie_db_committed', 'storage_copying', 'storage_copied',
                                        'file_db_committed'
                                    )
                                    AND (i.retry_after_at IS NULL
                                         OR i.retry_after_at <= CURRENT_TIMESTAMP)
                                    AND COALESCE(i.error_class, '') NOT IN (
                                        'UnsupportedMedia', 'QualityDowngrade',
                                        'NoStorageChannels', 'StorageCopyOutcomeUnknown',
                                        'PartialStorageCopyOutcomeUnknown'
                                    )
                                    AND (i.error_class IS DISTINCT FROM 'AmbiguousMovieIdentity'
                                         OR i.attempts < %s))
                            )
                    )
                    OR (
                        -- A received closing command must be swept when every
                        -- item is terminal. Keep retryable/backoff items open;
                        -- completed batches must not be claimed repeatedly.
                        b.closing_update_id IS NOT NULL
                        AND b.status IN ('collecting', 'processing', 'failed')
                        AND NOT EXISTS (
                            SELECT 1 FROM ingestion_batch_items AS i
                            WHERE i.batch_id=b.id
                              AND i.state IN ('pending','processing')
                        )
                        AND NOT EXISTS (
                            SELECT 1 FROM ingestion_batch_items AS i
                            WHERE i.batch_id=b.id
                              AND i.state='failed'
                              AND i.attempts < %s
                              AND i.storage_pending_chat IS NULL
                              AND i.stage IN (
                                  'accepted', 'identity_reconciliation', 'metadata_lookup',
                                  'movie_db_committed', 'storage_copying', 'storage_copied',
                                  'file_db_committed'
                              )
                              AND COALESCE(i.error_class, '') NOT IN (
                                  'UnsupportedMedia', 'QualityDowngrade', 'NoStorageChannels',
                                  'StorageCopyOutcomeUnknown', 'PartialStorageCopyOutcomeUnknown'
                              )
                              AND (i.error_class IS DISTINCT FROM 'AmbiguousMovieIdentity'
                                   OR i.attempts < %s)
                        )
                    )
                )
                ORDER BY CASE WHEN b.status = 'processing' THEN 0 ELSE 1 END, b.updated_at DESC
                LIMIT %s
                """,
                tuple(params),
            )
            return cur.fetchall()
    finally:
        close_db_connection(conn)


def close_db_pool():
    """Close all idle pooled connections during process shutdown."""
    global db_pool
    if db_pool:
        try:
            db_pool.closeall()
            logger.info("✅ Database connection pool closed.")
        except Exception:
            logger.exception("❌ Failed to close database connection pool.")
        finally:
            db_pool = None
# 👆👆👆 END COPY HERE 👆👆👆

def update_movies_in_db():
    """Update movies from Blogger API"""
    logger.info("Starting movie update process...")

    conn = None
    cur = None
    new_movies_added = 0

    try:
        conn = get_db_connection()
        if not conn:
            return "Database connection failed"

        cur = conn.cursor()

        cur.execute("SELECT last_sync FROM sync_info ORDER BY id DESC LIMIT 1;")
        last_sync_result = cur.fetchone()
        last_sync_time = last_sync_result[0] if last_sync_result else None

        cur.execute("SELECT title FROM movies;")
        existing_movies = {row[0] for row in cur.fetchall()}

        if not BLOGGER_API_KEY or not BLOG_ID:
            return "Blogger API keys not configured"

        service = build('blogger', 'v3', developerKey=BLOGGER_API_KEY)
        all_items = []

        posts_request = service.posts().list(blogId=BLOG_ID, maxResults=500)
        while posts_request is not None:
            posts_response = posts_request.execute()
            all_items.extend(posts_response.get('items', []))
            posts_request = service.posts().list_next(posts_request, posts_response)

        pages_request = service.pages().list(blogId=BLOG_ID)
        pages_response = pages_request.execute()
        all_items.extend(pages_response.get('items', []))

        unique_titles = set()
        for item in all_items:
            title = item.get('title')
            url = item.get('url')

            if last_sync_time and 'published' in item:
                try:
                    published_time = datetime.strptime(item['published'], '%Y-%m-%dT%H:%M:%S.%fZ')
                    if published_time < last_sync_time:
                        continue
                except:
                    pass

            if title and url and title.strip() not in existing_movies and title.strip() not in unique_titles:
                try:
                    cur.execute("INSERT INTO movies (title, url) VALUES (%s, %s);", (title.strip(), url.strip()))
                    new_movies_added += 1
                    unique_titles.add(title.strip())
                except psycopg2.Error as e:
                    logger.error(f"Error inserting movie {title}: {e}")
                    conn.rollback()
                    continue

        cur.execute("INSERT INTO sync_info (last_sync) VALUES (CURRENT_TIMESTAMP);")

        conn.commit()
        return f"Update complete. Added {new_movies_added} new items."

    except Exception as e:
        logger.error(f"Error during movie update: {e}")
        if conn:
            conn.rollback()
        return f"An error occurred during update: {e}"

    finally:
        if cur: cur.close()
        if conn: close_db_connection(conn)


def _normalize_search_text(text: str) -> str:
    """
    Search query aur DB title dono ko sirf lowercase letters/numbers tak todta hai
    (spaces, hyphens, colons, punctuation sab hata deta hai).
    Isse "spider man", "spiderman", "Spider-Man" — teeno ek hi cheez maane jaate hain,
    chahe DB me title kaise bhi likha ho.
    """
    normalized = re.sub(r"['\u2019]s\b", '', (text or '').lower())
    return re.sub(r'[^a-z0-9]', '', normalized)


def _select_single_search_result(query, movies):
    """Return one result only when the catalogue has a single candidate."""
    if not movies:
        return None

    unique_movies = []
    seen_ids = set()
    for movie in movies:
        movie_id = movie[0] if movie else None
        if movie_id in seen_ids:
            continue
        seen_ids.add(movie_id)
        unique_movies.append(movie)

    # An exact title may still have sequels, remakes, or a series with the
    # same name. Only skip the chooser when the database returned one unique
    # exact or confidently similar catalogue record.
    if len(unique_movies) != 1 or len(unique_movies[0]) <= 1:
        return None

    candidate = unique_movies[0]
    normalized_query = _normalize_search_text(query)
    normalized_title = _normalize_search_text(candidate[1])
    if normalized_query and normalized_title == normalized_query:
        return candidate
    return candidate if fuzz.WRatio(normalized_query, normalized_title) >= 62 else None


def get_google_title_suggestions(query: str, limit: int = 3):
    """Resolve common misspellings server-side so Telegram clients need no JSONP."""
    cache_key = f"google_title_suggestions_{query.lower()}"
    cached = search_cache.get(cache_key)
    if cached is not None:
        return cached
    try:
        response = requests.get(
            'https://suggestqueries.google.com/complete/search',
            params={'client': 'firefox', 'q': f'{query} movie'},
            headers={'User-Agent': 'Mozilla/5.0'},
            timeout=GOOGLE_SUGGESTION_TIMEOUT_SECONDS,
        )
        data = response.json()
        suggestions = data[1] if isinstance(data, list) and len(data) > 1 else []
        clean = []
        for item in suggestions:
            # Google commonly suggests searches such as "Reacher movie cast"
            # and "Reacher movie 2026".  Those are queries, not title choices.
            title = re.sub(
                r'\s+(?:movie|film|series|web\s+series)(?:\s+(?:cast|trailer|release\s+date|review|episodes?|season\s*\d+|\d{4}))*\s*$',
                '', str(item), flags=re.I
            ).strip()
            # Do not show unrelated Google search phrases as a movie button.
            if (
                title and title.lower() != query.lower()
                and fuzz.WRatio(query, title) >= 60
                and title.lower() not in {saved.lower() for saved in clean}
            ):
                clean.append(title)
        result = clean[:limit]
    except Exception as e:
        logger.info('Google suggestion lookup skipped type=%s', type(e).__name__)
        result = []
    search_cache.set(cache_key, result)
    return result


async def get_google_title_suggestions_with_timeout(query: str, limit: int = 3):
    """Run the optional Google fallback without holding the search response open."""
    try:
        return await asyncio.wait_for(
            run_async(get_google_title_suggestions, query, limit=limit),
            timeout=GOOGLE_SUGGESTION_TIMEOUT_SECONDS,
        )
    except asyncio.TimeoutError:
        logger.info("Google suggestion lookup timed out")
        return []


def _get_movies_from_db_with_status(user_query, limit=10):
    cache_key = f"db_fuzzy_{user_query}_{limit}"
    return cached_search_lookup(
        search_cache,
        cache_key,
        lambda: _get_movies_from_db_nocache_status(user_query, limit),
    )


def get_movies_from_db(user_query, limit=10):
    rows, _db_ok = _get_movies_from_db_with_status(user_query, limit)
    return rows


def _get_movies_from_db_nocache(user_query, limit=10):
    rows, _db_ok = _get_movies_from_db_nocache_status(user_query, limit)
    return rows


def _get_movies_from_db_nocache_status(user_query, limit=10):
    """Search normalized titles/aliases, then rank a bounded typo candidate set."""
    conn = None
    try:
        conn = get_db_connection()
        if not conn:
            return [], False

        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")

        logger.info('catalogue_search_started')

        # Match the expression used by the existing normalized trigram indexes.
        norm_query = re.sub(r'[^a-z0-9]', '', user_query.lower())

        if not norm_query:
            # Sirf symbols/spaces type kiye the — kuch bhi search karne layak nahi hai
            cur.close()
            return [], True

        selection_metadata_sql = """
            COALESCE(NULLIF(BTRIM(m.content_type), ''), 'Movie') AS content_type
        """

        cur.execute(
            f"""SELECT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                      m.year, m.genre, {selection_metadata_sql}
               FROM movies m
               WHERE regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g') LIKE %s
               ORDER BY m.title LIMIT %s""",
            (f'%{norm_query}%', limit)
        )
        exact_matches = cur.fetchall()

        if exact_matches:
            logger.info(f"Found {len(exact_matches)} exact matches")
            cur.close()
            return exact_matches, True

        cur.execute("""
            SELECT DISTINCT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                   m.year, m.genre,
                   COALESCE(NULLIF(BTRIM(m.content_type), ''), 'Movie') AS content_type
            FROM movies m
            JOIN movie_aliases ma ON m.id = ma.movie_id
            WHERE regexp_replace(LOWER(ma.alias), '[^a-z0-9]', '', 'g') LIKE %s
            ORDER BY m.title
            LIMIT %s
        """, (f'%{norm_query}%', limit))
        alias_matches = cur.fetchall()

        if alias_matches:
            logger.info(f"Found {len(alias_matches)} alias matches")
            cur.close()
            return alias_matches, True

        # The % operator can use the GIN index; SIMILARITY(...) > threshold
        # alone cannot. SET LOCAL is reset when the pooled transaction closes.
        cur.execute("SET LOCAL pg_trgm.similarity_threshold = 0.15")
        cur.execute("""
            SELECT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                   m.year, m.genre,
                   COALESCE(NULLIF(BTRIM(m.content_type), ''), 'Movie') AS content_type
            FROM movies m
            WHERE regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g') %% %s
            ORDER BY SIMILARITY(
                regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g'), %s
            ) DESC, id
            LIMIT %s
        """, (norm_query, norm_query, min(max(limit * 5, 50), 100)))
        candidates = cur.fetchall()
        # Use movie IDs as keys: duplicate titles from different years must
        # survive, and fuzzywuzzy returns 3-tuples only for mapping inputs.
        movie_dict = {movie[0]: movie for movie in candidates}
        matches = process.extract(
            user_query, {movie[0]: movie[1] for movie in candidates},
            scorer=fuzz.WRatio, limit=limit,
        )
        filtered_movies = [movie_dict[movie_id] for _, score, movie_id in matches if score >= 58]

        logger.info(f"Found {len(filtered_movies)} fuzzy matches")

        cur.close()
        return filtered_movies[:limit], True

    except Exception as e:
        logger.error('catalogue_search_failed type=%s err=%s', type(e).__name__, e)
        return [], False
    finally:
        if conn:
            try:
                close_db_connection(conn)
            except Exception:
                pass


def _get_movies_fast_sql_with_status(query: str, limit: int = 5):
    cache_key = f"db_fast_{query}_{limit}"
    return cached_search_lookup(
        search_cache,
        cache_key,
        lambda: _get_movies_fast_sql_nocache_status(query, limit),
    )


def get_movies_fast_sql(query: str, limit: int = 5):
    rows, _db_ok = _get_movies_fast_sql_with_status(query, limit)
    return rows


def _get_movies_fast_sql_nocache(query: str, limit: int = 5):
    rows, _db_ok = _get_movies_fast_sql_nocache_status(query, limit)
    return rows


def _get_movies_fast_sql_nocache_status(query: str, limit: int = 5):
    """
    Smart SQL Search: Fast like SQL + Smart like FuzzyWuzzy.
    Handles typos using PostgreSQL 'pg_trgm' (Similarity) and alias fallback.
    Returns (results, db_ok) so callers never cache transient DB outages.
    """
    conn = None
    try:
        conn = get_db_connection()
        if not conn:
            return [], False

        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")

        # Keep the common title lookup independent from fuzzy matching. An OR
        # with SIMILARITY forces PostgreSQL to score every row even when the
        # indexed ILIKE branch already has an exact/partial match.
        normalized_query = _normalize_search_text(query)
        if not normalized_query:
            cur.close()
            return [], True
        normalized_title_sql = "regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g')"
        selection_metadata_sql = """
            COALESCE(NULLIF(BTRIM(m.content_type), ''), 'Movie') AS content_type
        """
        if len(normalized_query) < 3:
            # One/two-character patterns have no useful trigrams. Use the
            # existing text_pattern_ops expression index instead of scanning
            # the whole catalogue for a contains match.
            prefix_sql = f"""
                SELECT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                       m.year, m.genre, {selection_metadata_sql},
                       0.0 as sim_score
                FROM movies m
                WHERE {normalized_title_sql} LIKE %s
                ORDER BY
                    CASE WHEN {normalized_title_sql} = %s THEN 0 ELSE 1 END,
                    m.year DESC NULLS LAST, LENGTH(m.title), m.title
                LIMIT %s
            """
            cur.execute(prefix_sql, (f'{normalized_query}%', normalized_query, limit))
            results = cur.fetchall()
        else:
            exact_sql = f"""
                SELECT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                       m.year, m.genre, {selection_metadata_sql},
                       0.0 as sim_score
                FROM movies m
                WHERE {normalized_title_sql} LIKE %s
                ORDER BY
                    CASE
                        WHEN {normalized_title_sql} = %s THEN 0
                        WHEN {normalized_title_sql} LIKE %s THEN 1
                        ELSE 2
                    END,
                    m.year DESC NULLS LAST, LENGTH(m.title), m.title
                LIMIT %s
            """
            cur.execute(exact_sql, (
                f'%{normalized_query}%', normalized_query, f'{normalized_query}%', limit
            ))
            results = cur.fetchall()

        if not results and len(normalized_query) >= 3:
            # Fast indexed alias lookup so group and PM searches both find aliases.
            cur.execute(f"""
                SELECT DISTINCT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                       m.year, m.genre, {selection_metadata_sql},
                       0.0 as sim_score
                FROM movies m
                JOIN movie_aliases ma ON m.id = ma.movie_id
                WHERE regexp_replace(LOWER(ma.alias), '[^a-z0-9]', '', 'g') LIKE %s
                ORDER BY m.title
                LIMIT %s
            """, (f'%{normalized_query}%', limit))
            results = cur.fetchall()

        if not results and len(normalized_query) >= 3:
            cur.execute("SET LOCAL pg_trgm.similarity_threshold = 0.3")
            fuzzy_sql = f"""
                SELECT m.id, m.title, m.url, m.file_id, m.imdb_id, m.poster_url,
                       m.year, m.genre, {selection_metadata_sql},
                       SIMILARITY(m.title, %s) as sim_score
                FROM movies m
                WHERE m.title %% %s
                ORDER BY sim_score DESC
                LIMIT %s
            """
            cur.execute(fuzzy_sql, (query, query, limit))
            results = cur.fetchall()

        # Format results (remove score from tuple)
        final_results = [tuple(r[:9]) for r in results]

        cur.close()
        return final_results, True

    except Exception as e:
        logger.error(f"Smart SQL Search Error: {e}")
        return [], False
    finally:
        if conn:
            try:
                close_db_connection(conn)
            except Exception:
                pass


def search_movies_catalog(query: str, limit: int = 100, include_fuzzy: bool = True):
    """Run indexed SQL search (+ optional fuzzy fallback) and return (movies, db_error)."""
    movies, db_ok = _get_movies_fast_sql_with_status(query, limit=limit)
    if movies:
        return movies, False
    if not db_ok:
        return [], True
    if include_fuzzy and len(_normalize_search_text(query)) >= 3:
        fuzzy_movies, fuzzy_ok = _get_movies_from_db_with_status(query, limit=limit)
        if fuzzy_movies:
            return fuzzy_movies, False
        if not fuzzy_ok:
            return [], True
    return [], False


def get_movie_by_imdb_id(imdb_id: str):
    """Get movie from database by IMDb ID"""
    conn = None
    try:
        conn = get_db_connection()
        if not conn:
            return None

        cur = conn.cursor()
        cur.execute(
            """SELECT id, title, url, file_id, imdb_id, poster_url, year, genre 
               FROM movies WHERE imdb_id = %s LIMIT 1""",
            (imdb_id,)
        )
        result = cur.fetchone()
        cur.close()
        close_db_connection(conn)
        return result

    except Exception as e:
        logger.error(f"Error fetching movie by IMDb ID: {e}")
        return None
    finally:
        if conn:
            try:
                close_db_connection(conn)
            except:
                pass


def update_movie_metadata(
    movie_id: int,
    imdb_id: str = None,
    poster_url: str = None,
    year: int = None,
    genre: str = None,
    rating: str = None,
    description: str = None,
    category: str = None,
    content_type: str = None,
    seasons_data: dict = None
):
    conn = None
    try:
        conn = get_db_connection()
        if not conn:
            return False

        cur = conn.cursor()
        updates, values = [], []

        def add(field, val):
            updates.append(f"{field} = %s")
            values.append(val)

        if imdb_id: add("imdb_id", imdb_id)
        if poster_url: add("poster_url", poster_url)
        if year is not None: add("year", year)
        if genre: add("genre", genre)
        if rating: add("rating", rating)
        if description: add("description", description)
        if category: add("category", category)
        if content_type: add("content_type", content_type)
        if seasons_data is not None:
            import json
            add("seasons_data", json.dumps(seasons_data))

        if not updates:
            return False

        values.append(movie_id)
        cur.execute(f"UPDATE movies SET {', '.join(updates)} WHERE id = %s", values)
        conn.commit()
        cur.close()
        return True

    except Exception as e:
        logger.error(f"Error updating movie metadata: {e}", exc_info=True)
        try:
            if conn: conn.rollback()
        except Exception:
            pass
        return False
    finally:
        if conn:
            close_db_connection(conn)


def store_user_request(user_id, username, first_name, movie_title, group_id=None, message_id=None):
    """Store user request in database"""
    try:
        conn = get_db_connection()
        if not conn:
            return False

        cur = conn.cursor()
        cur.execute("""
            INSERT INTO user_requests (user_id, username, first_name, movie_title, group_id, message_id)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT ON CONSTRAINT user_requests_unique_constraint DO UPDATE
                SET requested_at = EXCLUDED.requested_at
            RETURNING id
        """, (user_id, username, first_name, movie_title, group_id, message_id))
        request_id = cur.fetchone()[0]
        conn.commit()
        cur.close()
        close_db_connection(conn)
        return request_id
    except Exception as e:
        logger.error(f"Error storing user request: {e}")
        try:
            conn.rollback()
            close_db_connection(conn)
        except:
            pass
        return False


def record_telegram_user(user, chat_id=None):
    """Create/update the user's passwordless Mini App profile from Telegram."""
    if not user:
        return
    conn = get_background_db_connection()
    if not conn:
        return
    try:
        user_id = user.id
        username = user.username or ''
        first_name = user.first_name or ''
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO miniapp_users (user_id, username, first_name, last_seen)
            VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
            ON CONFLICT (user_id) DO UPDATE SET
                username = EXCLUDED.username,
                first_name = EXCLUDED.first_name,
                last_seen = CURRENT_TIMESTAMP
        """, (user_id, username, first_name))
        # Older production databases may not have the UNIQUE(user_id) index
        # required by ON CONFLICT. Serialize per user, update if present, insert
        # otherwise; this also repairs existing duplicate rows without deleting data.
        cur.execute(
            "SELECT pg_advisory_xact_lock(1179407958, hashtext(%s))",
            (str(user_id),),
        )
        cur.execute("""
            UPDATE user_activity
            SET username = %s, first_name = %s, chat_id = %s,
                last_seen = CURRENT_TIMESTAMP
            WHERE user_id = %s
        """, (username, first_name, chat_id, user_id))
        if cur.rowcount == 0:
            cur.execute("""
                INSERT INTO user_activity (user_id, username, first_name, chat_id, last_seen)
                VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
            """, (user_id, username, first_name, chat_id))
        conn.commit()
        cur.close()
    except Exception as e:
        logger.warning(f"Could not record Telegram user {getattr(user, 'id', 'unknown')}: {e}")
        conn.rollback()
    finally:
        close_db_connection(conn)


RECOMMENDATION_EVENT_TYPES = {
    'pm_search',
    'pm_exact_match',
    'pm_file_request',
    'group_search',
    'group_selection',
    'miniapp_open_details',
    'miniapp_download',
    'watchlist_add',
    'watchlist_remove',
    'rating_submitted',
    'surprise_impression',
    'surprise_click',
    'surprise_skip',
}


def record_recommendation_event(user_id, event_type, source, movie_id=None, metadata=None):
    """Persist one normalized interaction for recommendation ranking."""
    if not user_id:
        raise ValueError("Recommendation events require a user_id")
    if event_type not in RECOMMENDATION_EVENT_TYPES:
        raise ValueError(f"Unsupported recommendation event type: {event_type}")
    if not source:
        raise ValueError("Recommendation events require a source")

    conn = get_background_db_connection()
    if not conn:
        return
    try:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO miniapp_users (user_id)
            VALUES (%s)
            ON CONFLICT (user_id) DO NOTHING
        """, (user_id,))
        cur.execute("""
            INSERT INTO user_recommendation_events
                (user_id, movie_id, event_type, source, metadata)
            VALUES (%s, %s, %s, %s, %s::jsonb)
        """, (
            user_id,
            movie_id,
            event_type,
            source,
            json.dumps(metadata or {}, ensure_ascii=True),
        ))
        conn.commit()
    except Exception:
        conn.rollback()
        logger.warning(
            "Failed to record recommendation event user_id=%s event_type=%s",
            user_id,
            event_type,
        )
        raise
    finally:
        close_db_connection(conn)


def record_recommendation_event_safely(user_id, event_type, source, movie_id=None, metadata=None):
    """Record telemetry without interrupting the user-facing bot flow."""
    try:
        record_recommendation_event(
            user_id=user_id,
            event_type=event_type,
            source=source,
            movie_id=movie_id,
            metadata=metadata,
        )
    except Exception as exc:
        logger.debug(
            "Recommendation telemetry skipped user_id=%s event_type=%s type=%s",
            user_id,
            event_type,
            type(exc).__name__,
        )


# ==================== METADATA FUNCTIONS ====================

def is_valid_imdb_id(imdb_id: str) -> bool:
    """Validate IMDb ID format (tt1234567 or tt12345678)"""
    if not imdb_id:
        return False
    return bool(re.match(r'^tt\d{7,8}$', imdb_id.strip()))


def normalize_artwork_url(value):
    """Return only a real HTTP artwork URL; provider sentinels are missing data."""
    text = str(value or "").strip()
    if text.casefold() in {"", "n/a", "na", "none", "null", "not_found", "unknown"}:
        return None
    if not re.match(r"^https?://", text, re.I):
        return None
    return text


def normalize_trailer_key(value):
    """Return a bare, valid YouTube video key and reject legacy sentinels/URLs."""
    text = str(value or "").strip()
    if text.casefold() in {"", "n/a", "na", "none", "null", "not_found", "unknown"}:
        return None
    return text if re.fullmatch(r"[A-Za-z0-9_-]{11}", text) else None


def normalize_catalog_labels(category="", content_type=None, language="", extra_info="", genre="", title=""):
    """Return stable regional category and media content type for catalogue rows."""
    category_text = str(category or "").strip()
    category_lower = category_text.casefold()
    content_lower = str(content_type or "").strip().casefold()
    structural_signal = " ".join(
        str(value or "").casefold()
        for value in (category_text, content_type, extra_info, title)
    )
    explicit_anime = (
        category_lower in {"anime", "cartoon"}
        or content_lower in {"anime", "cartoon"}
        or " anime" in f" {category_lower}"
    )
    if (
        content_lower in {"web series", "tv series", "tv", "series", "television"}
        or any(token in structural_signal for token in ("web series", "tv series", "television", "season", "episode", " s01", " s02"))
    ):
        media_type = "Web Series"
    else:
        media_type = "Movie"

    if "bollywood" in category_lower:
        region = "Bollywood"
    elif "south" in category_lower:
        region = "South"
    elif "hollywood" in category_lower:
        region = "Hollywood"
    elif explicit_anime:
        region = "Anime"
    elif category_text and category_lower not in {"movies", "movie", "web series", "tv series"}:
        region = category_text
    else:
        region = "Movies" if media_type == "Movie" else "Web Series"
    return region, media_type


def normalize_seasons_data(value):
    """Return seasons metadata as a mapping regardless of DB/API encoding."""
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError, json.JSONDecodeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _metadata_identity_kind(content_type, category):
    from catalog_identity import media_kind
    return media_kind(content_type) or media_kind(category)


def _metadata_category_from_signals(country, language='', genre=''):
    country_tokens = set()
    if isinstance(country, (list, tuple)):
        for item in country:
            if isinstance(item, dict):
                country_tokens.update((str(item.get('iso_3166_1') or '').casefold(), str(item.get('name') or '').casefold()))
            else:
                country_tokens.add(str(item).casefold())
    else:
        country_tokens.update(re.split(r'[,/&|]', str(country or '').casefold()))
    country_tokens = {token.strip() for token in country_tokens if token.strip()}
    language_tokens = {token.strip() for token in re.split(r'[,/&|]', str(language or '').casefold()) if token.strip()}
    genre_text = str(genre or '').casefold()
    india = bool(country_tokens & {'in', 'india'})
    if (
        'anime' in genre_text
        or (
            india is False
            and 'animation' in genre_text
            and (
                bool(country_tokens & {'jp', 'japan'})
                or bool(language_tokens & {'ja', 'jp', 'japanese'})
            )
        )
    ):
        return 'Anime'
    if india:
        return 'South' if language_tokens & {'ta', 'te', 'ml', 'kn', 'tamil', 'telugu', 'malayalam', 'kannada'} else 'Bollywood'
    if country_tokens & {'us', 'usa', 'united states', 'gb', 'uk', 'united kingdom', 'ca', 'canada', 'au', 'australia', 'nz', 'new zealand'}:
        return 'Hollywood'
    return ''


def _metadata_release_state(value):
    """Return a validated ISO date and its current unreleased state."""
    release_date = str(value or '').strip()
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', release_date):
        return None, None
    try:
        release_day = datetime.strptime(release_date, '%Y-%m-%d').date()
    except (TypeError, ValueError):
        return None, None
    return release_date, release_day > datetime.now(timezone.utc).date()


def _metadata_identity_matches(local_title, local_year, local_kind, provider_title, provider_year, provider_kind, allow_missing_local_year=False):
    from catalog_identity import title_key, release_year
    local_title_key = title_key(local_title)
    provider_title_key = title_key(provider_title)
    local_year_key = release_year(local_year)
    provider_year_key = release_year(provider_year)
    return bool(
        local_title_key
        and local_title_key == provider_title_key
        and provider_year_key
        and ((allow_missing_local_year and not local_year_key) or local_year_key == provider_year_key)
        and local_kind
        and local_kind == provider_kind
    )


def _upsert_movie_provider_snapshot(provider, provider_item_id, media_type, payload, ttl_seconds=30 * 86400):
    if provider not in {'tmdb', 'imdb'} or media_type not in {'movie', 'tv'} or not provider_item_id:
        return False
    conn = get_db_connection()
    if not conn:
        return False
    try:
        with conn.cursor() as cur:
            cur.execute("""
                INSERT INTO movie_provider_metadata_cache
                    (provider, provider_item_id, media_type, payload, fetched_at, expires_at)
                VALUES (%s, %s, %s, %s::jsonb, CURRENT_TIMESTAMP,
                        CURRENT_TIMESTAMP + (%s * INTERVAL '1 second'))
                ON CONFLICT (provider, provider_item_id, media_type) DO UPDATE SET
                    payload = EXCLUDED.payload,
                    fetched_at = CURRENT_TIMESTAMP,
                    expires_at = EXCLUDED.expires_at
            """, (provider, str(provider_item_id), media_type, json.dumps(payload, allow_nan=False), max(60, int(ttl_seconds))))
            try:
                score = float(payload.get('rating'))
                votes_raw = payload.get('vote_count') if provider == 'tmdb' else payload.get('votes')
                votes_text = str(votes_raw or '').strip()
                votes_count = int(re.sub(r'[^0-9]', '', votes_text) or 0)
                if not math.isfinite(score) or not 0 <= score <= 10 or votes_count <= 0:
                    raise ValueError('rating has no valid score/votes')
                ttl_name = 'MINIAPP_TMDB_RATING_CACHE_SECONDS' if provider == 'tmdb' else 'MINIAPP_OMDB_RATING_CACHE_SECONDS'
                try:
                    rating_ttl = max(60, min(int(os.environ.get(ttl_name, 6 * 60 * 60)), 30 * 86400))
                except (TypeError, ValueError):
                    rating_ttl = 6 * 60 * 60
                cur.execute("""
                    INSERT INTO movie_provider_ratings_cache
                        (provider, provider_item_id, media_type, score, votes, via, fetched_at, expires_at)
                    VALUES (%s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP,
                            CURRENT_TIMESTAMP + (%s * INTERVAL '1 second'))
                    ON CONFLICT (provider, provider_item_id, media_type) DO UPDATE SET
                        score = EXCLUDED.score, votes = EXCLUDED.votes, via = EXCLUDED.via,
                        fetched_at = CURRENT_TIMESTAMP, expires_at = EXCLUDED.expires_at
                """, (
                    provider, str(provider_item_id), media_type, score, votes_text,
                    str(payload.get('via') or ('TMDb' if provider == 'tmdb' else 'OMDb')),
                    rating_ttl,
                ))
            except (TypeError, ValueError, OverflowError):
                # A missing or zero-vote provider score must not clear a saved rating.
                pass
        conn.commit()
        return True
    except Exception as exc:
        conn.rollback()
        logger.warning("Could not persist %s metadata snapshot (%s)", provider, type(exc).__name__)
        return False
    finally:
        close_db_connection(conn)


def _refresh_tmdb_reviews_for_catalogue(tmdb_id, media_type):
    if not TMDB_API_KEY or not tmdb_id or media_type not in {'movie', 'tv'}:
        return False
    try:
        response = requests.get(
            f'https://api.themoviedb.org/3/{media_type}/{int(tmdb_id)}/reviews',
            params={'api_key': TMDB_API_KEY, 'language': 'en-US', 'page': 1},
            headers={'User-Agent': 'FlimfyBox/1.0'},
            timeout=(3, 8),
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get('results'), list):
            raise ValueError('invalid TMDb reviews payload')
    except (requests.RequestException, ValueError, TypeError) as exc:
        logger.warning('TMDb review refresh unavailable for %s (%s)', tmdb_id, type(exc).__name__)
        conn = get_db_connection()
        if conn:
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO movie_provider_review_sync
                            (provider, provider_item_id, media_type, status, review_count,
                             fetched_at, last_attempt_at, expires_at, last_error)
                        VALUES ('tmdb', %s, %s, 'error', 0, CURRENT_TIMESTAMP,
                                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP + INTERVAL '60 seconds', %s)
                        ON CONFLICT (provider, provider_item_id, media_type) DO UPDATE SET
                            status = 'error', last_attempt_at = CURRENT_TIMESTAMP,
                            expires_at = CURRENT_TIMESTAMP + INTERVAL '60 seconds',
                            last_error = EXCLUDED.last_error
                    """, (str(tmdb_id), media_type, type(exc).__name__))
                conn.commit()
            except Exception:
                conn.rollback()
            finally:
                close_db_connection(conn)
        return False

    ttl_seconds = 6 * 60 * 60
    try:
        ttl_seconds = max(60, min(int(os.environ.get('MINIAPP_TMDB_REVIEW_CACHE_SECONDS', ttl_seconds)), 30 * 86400))
    except (TypeError, ValueError):
        pass
    raw_reviews = payload.get('results') or []
    try:
        review_count = max(0, int(payload.get('total_results', len(raw_reviews))))
    except (TypeError, ValueError):
        review_count = len(raw_reviews)
    conn = get_db_connection()
    if not conn:
        return False
    try:
        with conn.cursor() as cur:
            # Replace the page-one snapshot only after a successful provider response.
            cur.execute("""
                DELETE FROM movie_provider_reviews_cache
                WHERE provider = 'tmdb' AND provider_item_id = %s AND media_type = %s
            """, (str(tmdb_id), media_type))
            for item in raw_reviews[:20]:
                if not isinstance(item, dict):
                    continue
                review_id = str(item.get('id') or '').strip()
                if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}', review_id):
                    continue
                content = BeautifulSoup(str(item.get('content') or ''), 'html.parser').get_text(' ', strip=True)
                content = re.sub(r'\s+', ' ', content).strip()[:1200]
                if not content:
                    continue
                author = BeautifulSoup(str(item.get('author') or 'TMDb member'), 'html.parser').get_text(' ', strip=True)
                author = re.sub(r'\s+', ' ', author).strip()[:100] or 'TMDb member'
                raw_url = str(item.get('url') or '')
                parsed_url = urlparse(raw_url)
                safe_url = raw_url[:500] if (
                    parsed_url.scheme == 'https' and parsed_url.hostname == 'www.themoviedb.org'
                    and parsed_url.port in (None, 443)
                    and re.fullmatch(r'/review/[A-Za-z0-9_-]+/?', parsed_url.path)
                ) else ''
                raw_rating = (item.get('author_details') or {}).get('rating') if isinstance(item.get('author_details'), dict) else None
                try:
                    review_rating = float(raw_rating) if raw_rating is not None else None
                    if review_rating is not None and not 0 <= review_rating <= 10:
                        review_rating = None
                except (TypeError, ValueError):
                    review_rating = None
                created_at = None
                try:
                    raw_created = str(item.get('created_at') or '').replace('Z', '+00:00')
                    created_at = datetime.fromisoformat(raw_created) if raw_created else None
                except (TypeError, ValueError):
                    pass
                cur.execute("""
                    INSERT INTO movie_provider_reviews_cache
                        (provider, provider_item_id, media_type, review_id, author,
                         content, rating, review_url, provider_created_at, fetched_at)
                    VALUES ('tmdb', %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (provider, provider_item_id, media_type, review_id)
                    DO UPDATE SET author = EXCLUDED.author, content = EXCLUDED.content,
                        rating = EXCLUDED.rating, review_url = EXCLUDED.review_url,
                        provider_created_at = EXCLUDED.provider_created_at,
                        fetched_at = CURRENT_TIMESTAMP
                """, (str(tmdb_id), media_type, review_id, author, content,
                      review_rating, safe_url, created_at))
            cur.execute("""
                DELETE FROM movie_provider_reviews_cache
                WHERE provider = 'tmdb' AND provider_item_id = %s AND media_type = %s
                  AND fetched_at < CURRENT_TIMESTAMP - INTERVAL '180 days'
            """, (str(tmdb_id), media_type))
            cur.execute("""
                INSERT INTO movie_provider_review_sync
                    (provider, provider_item_id, media_type, status, review_count,
                     fetched_at, last_success_at, last_attempt_at, expires_at, last_error)
                VALUES ('tmdb', %s, %s, 'success', %s, CURRENT_TIMESTAMP,
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP,
                        CURRENT_TIMESTAMP + (%s * INTERVAL '1 second'), NULL)
                ON CONFLICT (provider, provider_item_id, media_type) DO UPDATE SET
                    status = 'success', review_count = EXCLUDED.review_count,
                    fetched_at = CURRENT_TIMESTAMP, last_success_at = CURRENT_TIMESTAMP,
                    last_attempt_at = CURRENT_TIMESTAMP, expires_at = EXCLUDED.expires_at,
                    last_error = NULL
            """, (str(tmdb_id), media_type, review_count, ttl_seconds))
        conn.commit()
        return True
    except Exception as exc:
        conn.rollback()
        logger.warning('TMDb review cache save failed for %s (%s)', tmdb_id, type(exc).__name__)
        return False
    finally:
        close_db_connection(conn)


_OMDB_AUTH_FAILURE_LOCK = threading.Lock()
_OMDB_AUTH_FAILURE_UNTIL = 0.0


def _omdb_auth_failure_active():
    with _OMDB_AUTH_FAILURE_LOCK:
        return time.monotonic() < _OMDB_AUTH_FAILURE_UNTIL


def _record_omdb_auth_failure():
    global _OMDB_AUTH_FAILURE_UNTIL
    try:
        cooldown_seconds = max(
            60, min(int(os.environ.get('OMDB_AUTH_FAILURE_COOLDOWN_SECONDS', '900')), 86400)
        )
    except (TypeError, ValueError):
        cooldown_seconds = 900
    with _OMDB_AUTH_FAILURE_LOCK:
        _OMDB_AUTH_FAILURE_UNTIL = max(
            _OMDB_AUTH_FAILURE_UNTIL, time.monotonic() + cooldown_seconds
        )
    return cooldown_seconds


def _fetch_omdb_snapshot(imdb_id):
    api_key = os.environ.get('OMDB_API_KEY', '').strip()
    if not api_key or not is_valid_imdb_id(imdb_id):
        return None, 'not_configured'
    if _omdb_auth_failure_active():
        return None, 'unavailable'
    try:
        response = requests.get(
            'https://www.omdbapi.com/',
            params={'i': imdb_id, 'apikey': api_key, 'plot': 'full'},
            headers={'User-Agent': 'FlimfyBox/1.0'},
            timeout=(3, 8),
        )
        response.raise_for_status()
        payload = response.json()
    except (requests.RequestException, ValueError, TypeError) as exc:
        status_code = getattr(getattr(exc, 'response', None), 'status_code', None)
        if status_code == 401:
            cooldown_seconds = _record_omdb_auth_failure()
            logger.warning(
                'OMDb credentials rejected; pausing metadata lookups cooldown_seconds=%s',
                cooldown_seconds,
            )
        else:
            logger.warning(
                'OMDb metadata refresh unavailable for %s (error_class=%s http_status=%s)',
                imdb_id, type(exc).__name__, status_code or 'n/a',
            )
        return None, 'unavailable'
    if not isinstance(payload, dict) or payload.get('Response') != 'True' or payload.get('imdbID') != imdb_id:
        return None, 'unmatched'
    provider_type = str(payload.get('Type') or '').casefold()
    provider_kind = 'tv' if provider_type == 'series' else 'movie' if provider_type in {'movie', 'feature', 'short'} else ''
    year = str(payload.get('Year') or '').split('–', 1)[0].strip()
    genre = str(payload.get('Genre') or '').strip()
    description = str(payload.get('Plot') or '').strip()
    language = str(payload.get('Language') or '').strip()
    released = str(payload.get('Released') or '').strip()
    runtime_text = str(payload.get('Runtime') or '').strip()
    try:
        release_date = datetime.strptime(released, '%d %b %Y').date().isoformat()
    except (TypeError, ValueError):
        release_date = None
    runtime_match = re.search(r'\b(\d{1,4})\s*min\b', runtime_text, re.I)
    runtime = int(runtime_match.group(1)) if runtime_match else None
    _, is_unreleased = _metadata_release_state(release_date)
    if genre.casefold() in {'', 'n/a', 'na', 'none', 'unknown'}:
        genre = ''
    if description.casefold() in {'', 'n/a', 'na', 'none', 'unknown'}:
        description = ''
    if language.casefold() in {'', 'n/a', 'na', 'none', 'unknown'}:
        language = ''
    snapshot = {
        'via': 'OMDb',
        'imdb_id': imdb_id,
        'title': str(payload.get('Title') or '').strip(),
        'year': year,
        'media_type': provider_kind,
        'genre': genre,
        'language': language,
        'runtime': runtime,
        'release_date': release_date,
        'is_unreleased': is_unreleased,
        'category': _metadata_category_from_signals(
            payload.get('Country'), payload.get('Language'), genre
        ),
        'rating': payload.get('imdbRating') if str(payload.get('imdbRating') or '').strip().upper() not in {'', 'N/A'} else None,
        'votes': payload.get('imdbVotes') if str(payload.get('imdbVotes') or '').strip().upper() not in {'', 'N/A'} else None,
        'poster_url': normalize_artwork_url(payload.get('Poster')),
        'description': description,
    }
    if not snapshot['title'] or not year.isdigit() or not provider_kind:
        return None, 'unmatched'
    return snapshot, 'success'


def _search_tmdb_catalogue_identity(record):
    """Resolve ID-less catalogue entries only from a unique exact title/year match."""
    from catalog_identity import pick_tmdb_identity, release_year

    title = clean_catalog_title(
        record.get('title'), record.get('year'), record.get('content_type')
    )
    year = release_year(record.get('year'))
    if not TMDB_API_KEY:
        return None, title, 'unavailable'
    if len(title) < 2 or not year:
        return None, title, 'unmatched'

    try:
        params = {
            'api_key': TMDB_API_KEY,
            'query': title,
            'include_adult': 'false',
            'page': 1,
        }
        response = requests.get(
            'https://api.themoviedb.org/3/search/multi',
            params=params,
            headers={'User-Agent': 'FlimfyBox/1.0'},
            timeout=(3, 8),
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or not isinstance(payload.get('results'), list):
            return None, title, 'unavailable'
        try:
            total_pages = max(1, int(payload.get('total_pages') or 1))
        except (TypeError, ValueError):
            total_pages = 1
        # Do not choose from a truncated search result set. Very common or noisy
        # titles are left for review instead of receiving a guessed provider ID.
        if total_pages > 5:
            return None, title, 'unmatched'
        results = list(payload['results'])
        for page in range(2, total_pages + 1):
            page_response = requests.get(
                'https://api.themoviedb.org/3/search/multi',
                params={**params, 'page': page},
                headers={'User-Agent': 'FlimfyBox/1.0'},
                timeout=(3, 8),
            )
            page_response.raise_for_status()
            page_payload = page_response.json()
            if not isinstance(page_payload, dict) or not isinstance(page_payload.get('results'), list):
                return None, title, 'unavailable'
            results.extend(page_payload['results'])
        candidate = pick_tmdb_identity(results, title, year, '')
        if not candidate or candidate.get('media_type') not in {'movie', 'tv'}:
            return None, title, 'unmatched'
        return candidate, title, 'success'
    except (requests.RequestException, ValueError, TypeError) as exc:
        logger.warning('TMDb title lookup unavailable for catalogue item %s (%s)', record.get('id'), type(exc).__name__)
        return None, title, 'unavailable'


def _fetch_verified_tmdb_snapshot(record, reference_year=None):
    imdb_id = str(record.get('imdb_id') or '').strip()
    local_title = str(record.get('title') or '').strip()
    local_year = record.get('year')
    local_kind = _metadata_identity_kind(record.get('content_type'), record.get('category'))
    identity_title = clean_catalog_title(local_title, local_year or reference_year, record.get('content_type'))
    has_imdb_id = is_valid_imdb_id(imdb_id)
    if not local_title or not identity_title:
        return None, 'unmatched'

    try:
        if record.get('tmdb_id'):
            if not local_kind:
                return None, 'unmatched'
            media_type = 'tv' if local_kind == 'tv' else 'movie'
            response = requests.get(
                f"https://api.themoviedb.org/3/{media_type}/{int(record['tmdb_id'])}",
                params={'api_key': TMDB_API_KEY, 'append_to_response': 'external_ids,videos,credits'},
                headers={'User-Agent': 'FlimfyBox/1.0'},
                timeout=(3, 8),
            )
            response.raise_for_status()
            details = response.json()
            if not isinstance(details, dict):
                return None, 'unavailable'
            external_ids = details.get('external_ids') or {}
            linked_imdb = str(external_ids.get('imdb_id') or '').strip()
            if not is_valid_imdb_id(linked_imdb):
                linked_imdb = ''
            if imdb_id and linked_imdb != imdb_id:
                logger.warning('TMDb metadata identity conflict for catalogue item %s', record['id'])
                return None, 'unmatched'
        elif has_imdb_id:
            if not local_kind:
                return None, 'unmatched'
            found = _tmdb_find_by_imdb_id(imdb_id, timeout=8)
            if not found:
                return None, 'unavailable'
            matches = found.get('tv_results' if local_kind == 'tv' else 'movie_results') or []
            if not matches:
                return None, 'unmatched' if 'movie_results' in found or 'tv_results' in found else 'unavailable'
            from catalog_identity import release_year
            local_year_key = release_year(local_year) or release_year(reference_year)
            exact = []
            from catalog_identity import title_key
            for item in matches:
                provider_title = item.get('name') if local_kind == 'tv' else item.get('title')
                if title_key(provider_title) != title_key(identity_title):
                    continue
                provider_date = item.get('first_air_date') if local_kind == 'tv' else item.get('release_date')
                if local_year_key and release_year(provider_date) != local_year_key:
                    continue
                if not local_year_key:
                    continue  # No year evidence: do not attach a new provider ID.
                exact.append(item)
            exact_ids = {int(item.get('id')) for item in exact if item.get('id') is not None}
            if len(exact_ids) != 1:
                return None, 'unmatched'
            tmdb_id = next(iter(exact_ids))
            media_type = 'tv' if local_kind == 'tv' else 'movie'
            response = requests.get(
                f'https://api.themoviedb.org/3/{media_type}/{tmdb_id}',
                params={'api_key': TMDB_API_KEY, 'append_to_response': 'external_ids,videos,credits'},
                headers={'User-Agent': 'FlimfyBox/1.0'},
                timeout=(3, 8),
            )
            response.raise_for_status()
            details = response.json()
            if not isinstance(details, dict):
                return None, 'unavailable'
            linked_imdb = str((details.get('external_ids') or {}).get('imdb_id') or '').strip()
            if not is_valid_imdb_id(linked_imdb):
                linked_imdb = ''
            if imdb_id and linked_imdb != imdb_id:
                return None, 'unmatched'
        else:
            candidate, identity_title, search_status = _search_tmdb_catalogue_identity(record)
            if not candidate:
                return None, search_status
            media_type = candidate['media_type']
            local_kind = media_type
            try:
                tmdb_id = int(candidate.get('id'))
            except (TypeError, ValueError):
                return None, 'unmatched'
            if tmdb_id <= 0:
                return None, 'unmatched'
            response = requests.get(
                f'https://api.themoviedb.org/3/{media_type}/{tmdb_id}',
                params={'api_key': TMDB_API_KEY, 'append_to_response': 'external_ids,videos,credits'},
                headers={'User-Agent': 'FlimfyBox/1.0'},
                timeout=(3, 8),
            )
            response.raise_for_status()
            details = response.json()
            if not isinstance(details, dict):
                return None, 'unavailable'
            linked_imdb = str((details.get('external_ids') or {}).get('imdb_id') or '').strip()
            if not is_valid_imdb_id(linked_imdb):
                linked_imdb = ''

        provider_title = str((details.get('name') if media_type == 'tv' else details.get('title')) or '').strip()
        provider_date = details.get('first_air_date') if media_type == 'tv' else details.get('release_date')
        provider_year = str(provider_date or '')[:4]
        release_date, is_unreleased = _metadata_release_state(provider_date)
        if not _metadata_identity_matches(
            identity_title, local_year or reference_year, local_kind,
            provider_title, provider_year, media_type,
        ):
            return None, 'unmatched'

        videos = ((details.get('videos') or {}).get('results') or [])
        trailer = next((
            item.get('key') for item in videos
            if item.get('site') == 'YouTube'
            and item.get('type') in {'Trailer', 'Teaser'}
            and item.get('official') is True
            and normalize_trailer_key(item.get('key'))
        ), None)
        cast = ((details.get('credits') or {}).get('cast') or [])
        season_map = {}
        for season in details.get('seasons') or []:
            season_number = season.get('season_number')
            try:
                season_number = int(season_number)
            except (TypeError, ValueError):
                continue
            if season_number <= 0:
                continue
            air_date = str(season.get('air_date') or '')
            try:
                episode_count = max(0, int(season.get('episode_count') or 0))
            except (TypeError, ValueError):
                episode_count = 0
            season_map[str(season_number)] = {
                'year': int(air_date[:4]) if air_date[:4].isdigit() else 0,
                'poster': normalize_artwork_url(
                    f"https://image.tmdb.org/t/p/original{season.get('poster_path')}"
                    if season.get('poster_path') else None
                ),
                'air_date': air_date,
                'episode_count': episode_count,
                'episodes': {},
            }
        runtime = details.get('runtime')
        if media_type == 'tv':
            episode_runtimes = details.get('episode_run_time') or []
            runtime = next((value for value in episode_runtimes if isinstance(value, int) and value > 0), None)
        snapshot = {
            'tmdb_id': str(details.get('id') or ''),
            'imdb_id': linked_imdb or imdb_id,
            'media_type': media_type,
            'title': provider_title,
            'original_title': str((details.get('original_name') if media_type == 'tv' else details.get('original_title')) or '').strip(),
            'year': provider_year,
            'release_date': release_date,
            'is_unreleased': is_unreleased,
            'rating': details.get('vote_average'),
            'vote_count': details.get('vote_count'),
            'category': _metadata_category_from_signals(
                details.get('production_countries'), details.get('original_language'),
                ', '.join(str(item.get('name')) for item in details.get('genres') or [] if item.get('name')),
            ),
            'poster_url': normalize_artwork_url(f"https://image.tmdb.org/t/p/original{details.get('poster_path')}" if details.get('poster_path') else None),
            'backdrop_url': normalize_artwork_url(f"https://image.tmdb.org/t/p/original{details.get('backdrop_path')}" if details.get('backdrop_path') else None),
            'trailer_key': normalize_trailer_key(trailer),
            'genre': ', '.join(str(item.get('name')) for item in details.get('genres') or [] if item.get('name')),
            'language': ', '.join(dict.fromkeys(
                str(item.get('english_name') or item.get('name') or '').strip()
                for item in details.get('spoken_languages') or []
                if isinstance(item, dict) and str(item.get('english_name') or item.get('name') or '').strip()
            )),
            'description': str(details.get('overview') or '').strip(),
            'cast': ', '.join(str(item.get('name')) for item in cast[:10] if item.get('name')),
            'runtime': int(runtime) if isinstance(runtime, (int, float)) and not isinstance(runtime, bool) and runtime > 0 else None,
            'seasons_data': season_map if media_type == 'tv' and season_map else None,
        }
        if not snapshot['tmdb_id'] or not provider_year.isdigit():
            return None, 'unmatched'
        return snapshot, 'success'
    except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
        logger.warning('TMDb metadata refresh unavailable for catalogue item %s (%s)', record.get('id'), type(exc).__name__)
        return None, 'unavailable'


def auto_fetch_and_update_metadata(movie_id: int, movie_title: str):
    """Refresh one movie only when title, year, media type, and provider IDs agree."""
    conn = get_background_db_connection()
    if not conn:
        return None
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT id, title, imdb_id, tmdb_id, year, content_type, category,
                   poster_url, backdrop_poster_url, trailer_key, genre, rating,
                   description, "cast", seasons_data
            FROM movies WHERE id = %s
        """, (movie_id,))
        row = cur.fetchone()
    finally:
        close_db_connection(conn)
    if not row:
        return False
    record = dict(zip(
        ('id', 'title', 'imdb_id', 'tmdb_id', 'year', 'content_type', 'category',
         'poster_url', 'backdrop_poster_url', 'trailer_key', 'genre', 'rating',
         'description', 'cast', 'seasons_data'), row
    ))
    imdb_id = str(record.get('imdb_id') or '').strip()
    local_kind = _metadata_identity_kind(record['content_type'], record['category'])
    has_provider_id = is_valid_imdb_id(imdb_id) or bool(record.get('tmdb_id'))
    if not str(record.get('title') or '').strip() or (not has_provider_id and not record.get('year')):
        return False
    original_record = dict(record)
    identity_title = clean_catalog_title(
        record['title'], record['year'], record.get('content_type')
    )

    imdb_snapshot, imdb_status = (
        _fetch_omdb_snapshot(imdb_id) if is_valid_imdb_id(imdb_id)
        else (None, 'not_configured')
    )
    omdb_kind = local_kind or ((imdb_snapshot or {}).get('media_type'))
    omdb_matches = bool(
        imdb_snapshot
        and omdb_kind == imdb_snapshot.get('media_type')
        and _metadata_identity_matches(
            identity_title, record['year'], omdb_kind,
            imdb_snapshot['title'], imdb_snapshot['year'], imdb_snapshot['media_type'],
            allow_missing_local_year=True,
        )
    )
    if not omdb_matches:
        imdb_snapshot = None
    tmdb_snapshot, tmdb_status = _fetch_verified_tmdb_snapshot(
        record, (imdb_snapshot or {}).get('year')
    )
    if tmdb_snapshot and not imdb_snapshot:
        linked_imdb_id = str(tmdb_snapshot.get('imdb_id') or '').strip()
        if is_valid_imdb_id(linked_imdb_id):
            linked_snapshot, linked_status = _fetch_omdb_snapshot(linked_imdb_id)
            imdb_status = linked_status
            if (
                linked_snapshot
                and linked_snapshot.get('media_type') == tmdb_snapshot.get('media_type')
                and _metadata_identity_matches(
                    identity_title, record['year'], tmdb_snapshot['media_type'],
                    linked_snapshot['title'], linked_snapshot['year'],
                    linked_snapshot['media_type'], allow_missing_local_year=True,
                )
            ):
                imdb_snapshot = linked_snapshot
    if not imdb_snapshot and not tmdb_snapshot:
        if imdb_status == 'unavailable' or tmdb_status == 'unavailable':
            return None
        return False

    resolved_kind = (
        (tmdb_snapshot or imdb_snapshot or {}).get('media_type') or local_kind
    )
    if resolved_kind not in {'movie', 'tv'}:
        return False
    if imdb_snapshot:
        _upsert_movie_provider_snapshot(
            'imdb', imdb_snapshot.get('imdb_id') or imdb_id, resolved_kind, imdb_snapshot
        )
    if tmdb_snapshot:
        _upsert_movie_provider_snapshot('tmdb', tmdb_snapshot['tmdb_id'], resolved_kind, tmdb_snapshot)

    poster = (tmdb_snapshot or {}).get('poster_url') or (imdb_snapshot or {}).get('poster_url')
    backdrop = (tmdb_snapshot or {}).get('backdrop_url')
    trailer = (tmdb_snapshot or {}).get('trailer_key')
    genre = (imdb_snapshot or {}).get('genre') or (tmdb_snapshot or {}).get('genre')
    category = (imdb_snapshot or {}).get('category') or (tmdb_snapshot or {}).get('category')
    language = (tmdb_snapshot or {}).get('language') or (imdb_snapshot or {}).get('language')
    runtime = (tmdb_snapshot or {}).get('runtime') or (imdb_snapshot or {}).get('runtime')
    release_date = (tmdb_snapshot or {}).get('release_date') or (imdb_snapshot or {}).get('release_date')
    is_unreleased = (tmdb_snapshot or {}).get('is_unreleased')
    if is_unreleased is None:
        is_unreleased = (imdb_snapshot or {}).get('is_unreleased')
    if is_unreleased is None and release_date:
        _, is_unreleased = _metadata_release_state(release_date)
    description = (tmdb_snapshot or {}).get('description') or (imdb_snapshot or {}).get('description')
    cast = (tmdb_snapshot or {}).get('cast')
    try:
        tmdb_rating = float((tmdb_snapshot or {}).get('rating'))
        if not math.isfinite(tmdb_rating) or not 0 <= tmdb_rating <= 10:
            tmdb_rating = None
    except (TypeError, ValueError):
        tmdb_rating = None
    try:
        tmdb_votes = int((tmdb_snapshot or {}).get('vote_count') or 0)
    except (TypeError, ValueError):
        tmdb_votes = 0
    rating = tmdb_rating if tmdb_snapshot and tmdb_votes > 0 else (imdb_snapshot or {}).get('rating')
    seasons_data = (tmdb_snapshot or {}).get('seasons_data')

    conn = get_background_db_connection()
    if not conn:
        return None
    try:
        cur = conn.cursor()
        provider_imdb_id = (
            (tmdb_snapshot or {}).get('imdb_id')
            or (imdb_snapshot or {}).get('imdb_id')
            or imdb_id
        )
        provider_tmdb_id = (tmdb_snapshot or {}).get('tmdb_id')
        try:
            identity_owner_id = _find_movie_by_provider_identity(
                cur, provider_imdb_id, provider_tmdb_id, resolved_kind
            )
        except ValueError:
            conn.rollback()
            logger.info(
                'metadata_refresh_skipped conflicting_provider_identity movie_id=%s',
                movie_id,
            )
            return 'duplicate_identity'
        if identity_owner_id is not None and identity_owner_id != movie_id:
            conn.rollback()
            logger.info(
                'metadata_refresh_skipped duplicate_provider_identity movie_id=%s owner_id=%s',
                movie_id, identity_owner_id,
            )
            return 'duplicate_identity'
        cur.execute("SET LOCAL statement_timeout = '10s'")
        cur.execute("""
            UPDATE movies
            SET title = CASE WHEN BTRIM(COALESCE(%s, '')) <> '' THEN %s ELSE title END,
                year = CASE WHEN COALESCE(year, 0) = 0 THEN %s ELSE year END,
                imdb_id = COALESCE(NULLIF(imdb_id, ''), NULLIF(%s, '')),
                tmdb_id = COALESCE(tmdb_id, NULLIF(%s, '')::bigint),
                content_type = CASE WHEN %s = 'tv' THEN 'Web Series' ELSE 'Movie' END,
                category = COALESCE(NULLIF(%s, ''), category),
                poster_url = COALESCE(%s, poster_url),
                backdrop_poster_url = COALESCE(%s, backdrop_poster_url),
                trailer_key = COALESCE(%s, trailer_key),
                genre = COALESCE(NULLIF(%s, ''), genre),
                rating = COALESCE(NULLIF(%s::text, ''), rating),
                description = COALESCE(NULLIF(%s, ''), description),
                "cast" = COALESCE(NULLIF(%s, ''), "cast"),
                language = COALESCE(NULLIF(%s, ''), language),
                runtime = COALESCE(%s, runtime),
                is_unreleased = COALESCE(%s, is_unreleased),
                seasons_data = CASE WHEN %s::jsonb IS NOT NULL AND %s::jsonb <> '{}'::jsonb
                                    THEN %s::jsonb ELSE seasons_data END
            WHERE id = %s
              AND title IS NOT DISTINCT FROM %s
              AND year IS NOT DISTINCT FROM %s
              AND content_type IS NOT DISTINCT FROM %s
              AND imdb_id IS NOT DISTINCT FROM %s
              AND tmdb_id IS NOT DISTINCT FROM %s
        """, (
            (tmdb_snapshot or imdb_snapshot)['title'], (tmdb_snapshot or imdb_snapshot)['title'],
            int((tmdb_snapshot or imdb_snapshot)['year']),
            (tmdb_snapshot or {}).get('imdb_id'), (tmdb_snapshot or {}).get('tmdb_id'), resolved_kind, category, poster, backdrop, trailer,
            genre, rating, description, cast, language, runtime, is_unreleased,
            json.dumps(seasons_data) if seasons_data else None,
            json.dumps(seasons_data) if seasons_data else None,
            json.dumps(seasons_data) if seasons_data else None,
            movie_id, original_record['title'], original_record['year'],
            original_record['content_type'], original_record['imdb_id'], original_record['tmdb_id'],
        ))
        if cur.rowcount != 1:
            conn.rollback()
            return False
        conn.commit()
        close_db_connection(conn)
        conn = None
        if tmdb_snapshot:
            _refresh_tmdb_reviews_for_catalogue(tmdb_snapshot['tmdb_id'], resolved_kind)
        return True
    except psycopg2.errors.UniqueViolation as exc:
        if conn:
            conn.rollback()
        constraint_name = getattr(getattr(exc, 'diag', None), 'constraint_name', None)
        if constraint_name in {
            'movies_imdb_id_unique_idx', 'movies_tmdb_id_unique_idx', 'movies_imdb_key',
        }:
            logger.info(
                'metadata_refresh_skipped concurrent_provider_identity movie_id=%s constraint=%s',
                movie_id, constraint_name,
            )
            return 'duplicate_identity'
        raise
    except Exception:
        if conn:
            conn.rollback()
        raise
    finally:
        if conn:
            close_db_connection(conn)


def _claim_movie_metadata_refresh_batch(limit=4):
    conn = get_background_db_connection()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '10s'")
            cur.execute("""
                WITH candidates AS (
                    SELECT m.id
                    FROM movies m
                    LEFT JOIN movie_metadata_sync s ON s.movie_id = m.id
                    WHERE (s.movie_id IS NULL OR s.next_attempt_at <= CURRENT_TIMESTAMP)
                      AND (s.lease_until IS NULL OR s.lease_until <= CURRENT_TIMESTAMP)
                    ORDER BY
                      CASE WHEN m.imdb_id ~ '^tt[0-9]{7,8}$' THEN 0 ELSE 1 END,
                      CASE WHEN NULLIF(BTRIM(COALESCE(m.poster_url, '')), '') IS NULL THEN 0 ELSE 1 END,
                      m.id
                    LIMIT %s
                    FOR UPDATE OF m SKIP LOCKED
                ), claimed AS (
                    INSERT INTO movie_metadata_sync
                        (movie_id, status, attempts, next_attempt_at, lease_until, updated_at)
                    SELECT id, 'processing', 1,
                           CURRENT_TIMESTAMP + INTERVAL '15 minutes',
                           CURRENT_TIMESTAMP + INTERVAL '10 minutes', CURRENT_TIMESTAMP
                    FROM candidates
                    ON CONFLICT (movie_id) DO UPDATE SET
                        status = 'processing',
                        attempts = movie_metadata_sync.attempts + 1,
                        next_attempt_at = CURRENT_TIMESTAMP + INTERVAL '15 minutes',
                        lease_until = CURRENT_TIMESTAMP + INTERVAL '10 minutes',
                        updated_at = CURRENT_TIMESTAMP
                    RETURNING movie_id
                )
                SELECT m.id, m.title
                FROM movies m JOIN claimed c ON c.movie_id = m.id
                ORDER BY m.id
            """, (max(1, min(int(limit), 32)),))
            rows = cur.fetchall()
        conn.commit()
        return rows
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _finish_movie_metadata_refresh(movie_id, outcome):
    conn = get_background_db_connection()
    if not conn:
        return
    if outcome is True:
        try:
            refresh_days = max(1, min(int(os.environ.get('MOVIE_METADATA_REFRESH_DAYS', '30')), 365))
        except (TypeError, ValueError):
            refresh_days = 30
        status, delay_seconds, error_text = 'success', refresh_days * 86400, None
    elif outcome == 'duplicate_identity':
        status, delay_seconds, error_text = (
            'skipped', 7 * 86400,
            'Provider identity is already attached to another catalogue row; review duplicate before linking.',
        )
    elif outcome is False:
        status, delay_seconds, error_text = 'skipped', 7 * 86400, 'Identity not verified or provider returned no matching title.'
    else:
        status, delay_seconds, error_text = 'error', 3600, 'Provider or database temporarily unavailable.'
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE movie_metadata_sync
                SET status = %s,
                    next_attempt_at = CURRENT_TIMESTAMP + (%s * INTERVAL '1 second'),
                    lease_until = NULL,
                    last_checked_at = CURRENT_TIMESTAMP,
                    last_success_at = CASE WHEN %s = 'success' THEN CURRENT_TIMESTAMP ELSE last_success_at END,
                    last_error = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE movie_id = %s
            """, (status, delay_seconds, status, error_text, movie_id))
        conn.commit()
    except Exception as exc:
        conn.rollback()
        logger.warning('Could not update metadata refresh state for %s (%s)', movie_id, type(exc).__name__)
    finally:
        close_db_connection(conn)


async def _refresh_movie_metadata_worker():
    """Resumable, low-concurrency pass over the catalogue; keeps interactive bot fast."""
    worker_concurrency = _env_int_clamped('METADATA_REFRESH_CONCURRENCY', 1, 1, 3)
    batch_size = _env_int_clamped('METADATA_REFRESH_BATCH_SIZE', 4, 1, 8)
    batch_pause_seconds = _env_int_clamped('METADATA_REFRESH_PAUSE_SECONDS', 5, 1, 60)
    logger.info(
        'Movie metadata refresh worker started (concurrency=%s batch=%s pause=%ss).',
        worker_concurrency, batch_size, batch_pause_seconds,
    )
    semaphore = asyncio.Semaphore(worker_concurrency)

    async def refresh_one(movie_id, title):
        async with semaphore:
            try:
                outcome = await run_async(auto_fetch_and_update_metadata, movie_id, title)
            except Exception as exc:
                logger.warning('Metadata refresh failed for movie %s (%s)', movie_id, type(exc).__name__)
                outcome = None
            try:
                await run_async(_finish_movie_metadata_refresh, movie_id, outcome)
            except Exception as exc:
                logger.warning('Metadata refresh state save failed for movie %s (%s)', movie_id, type(exc).__name__)

    while not _shutdown_requested.is_set():
        try:
            rows = await run_async(_claim_movie_metadata_refresh_batch, batch_size)
            if rows:
                await asyncio.gather(*(refresh_one(movie_id, title) for movie_id, title in rows))
                await asyncio.sleep(batch_pause_seconds)
            else:
                await asyncio.sleep(45)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning('Metadata refresh worker paused after database error (%s)', type(exc).__name__)
            await asyncio.sleep(30)

# ============================================================================
# 🔍 GOOGLE SEARCH METADATA FETCHER (Premium Edition)
# ============================================================================

async def fetch_metadata_from_google(query: str, search_year: str = ""):
    API_KEY = os.environ.get("GOOGLE_API_KEY")
    CX_ID = os.environ.get("GOOGLE_CX_ID")
    
    if not API_KEY or not CX_ID:
        return None
    
    search_query = f"{query} {search_year} poster plot".strip()
    
    try:
        encoded = quote(search_query)
        
        base_url = "https://www.googleapis.com/customsearch/v1"
        
        # ---------- IMAGE SEARCH ----------
        img_url = f"{base_url}?key={API_KEY}&cx={CX_ID}&q={encoded}&num=5&searchType=image"
        response = await run_async(requests.get, img_url, timeout=10)
        data = response.json()
        
        items = data.get("items", [])
        
        # ---------- FALLBACK TO TEXT ----------
        if not items:
            txt_url = f"{base_url}?key={API_KEY}&cx={CX_ID}&q={encoded}&num=5"
            response = await run_async(requests.get, txt_url, timeout=10)
            data = response.json()
            items = data.get("items", [])
        
        if not items:
            return None
        
        # ---------- PICK BEST RESULT ----------
        best_item = items[0]
        
        title = clean_title(best_item.get("title", query))
        snippet = best_item.get("snippet", "")
        
        # ---------- IMAGE EXTRACTION ----------
        image_url = None
        pagemap = best_item.get("pagemap", {})
        
        if "cse_image" in pagemap:
            image_url = pagemap["cse_image"][0].get("src")
        elif "cse_thumbnail" in pagemap:
            image_url = pagemap["cse_thumbnail"][0].get("src")
        
        # fallback: direct link image
        if not image_url:
            link = best_item.get("link", "")
            if link.lower().endswith((".jpg", ".jpeg", ".png", ".webp")):
                image_url = link
        
        # ---------- EXTRA CLEANUPS ----------
        plot = snippet[:300] if snippet else "Premium content available."
        
        # better genre detection (thoda smart banaya 😏)
        q_lower = query.lower()
        if any(x in q_lower for x in ['bhabhi', 'unrated', 'adult', 'hot']):
            genre = "Adult"
        elif any(x in q_lower for x in ['crime', 'murder', 'thriller']):
            genre = "Crime/Thriller"
        else:
            genre = "Drama"
        
        return {
            "title": title,
            "poster": image_url or DEFAULT_POSTER,
            "plot": plot,
            "year": search_year or "2024-2026",
            "genre": genre,
            "category": "Web Series"
        }
        
    except Exception as e:
        logger.error(f"Google Search Error: {e}")
        return None

# ============================================================================
# 🔧 HELPER FUNCTIONS
# ============================================================================

def clean_google_title(raw_title: str) -> str:
    """Google title se junk hatao"""
    # Common patterns remove karo
    junk_patterns = [
        r' - IMDb$', r' - Wikipedia$', r' - Rotten Tomatoes$',
        r' \| Netflix$', r' - Prime Video$', r' \| .*?Official',
        r'Watch ', r' Online', r' Full Movie', r' Download'
    ]
    
    title = raw_title
    for pattern in junk_patterns:
        title = re.sub(pattern, '', title, flags=re.IGNORECASE)
    
    # Year hatao agar title me hai
    title = re.sub(r'\s*\(\d{4}\)\s*', ' ', title)
    title = re.sub(r'\s+', ' ', title).strip()
    
    return title


def clean_plot(raw_snippet: str) -> str:
    """Google snippet ko clean plot banao"""
    # Ellipsis hatao
    plot = raw_snippet.replace('...', ' ')
    
    # URLs hatao
    plot = re.sub(r'https?://\S+', '', plot)
    
    # Extra spaces clean karo
    plot = re.sub(r'\s+', ' ', plot).strip()
    
    # Limit karo
    if len(plot) > 300:
        plot = plot[:297] + "..."
    
    return plot if plot else "Premium content available on FlimfyBox."


async def extract_imdb_poster(imdb_url: str) -> Optional[str]:
    """IMDb page se poster nikalo (Fallback)"""
    try:
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.0'
        }
        response = await run_async(requests.get, imdb_url, headers=headers, timeout=8)
        soup = BeautifulSoup(response.text, 'html.parser')
        
        # Meta tag se poster
        meta_img = soup.find('meta', property='og:image')
        if meta_img:
            return meta_img.get('content')
        
        # JSON-LD se poster
        script = soup.find('script', type='application/ld+json')
        if script:
            import json
            data = json.loads(script.string)
            if 'image' in data:
                return data['image']
                
    except Exception as e:
        logger.warning(f"IMDb poster extraction failed: {e}")
    
    return None


def extract_tmdb_poster_from_url(tmdb_url: str) -> Optional[str]:
    """TMDB URL se poster ID nikalo"""
    try:
        # Pattern: themoviedb.org/movie/12345-movie-name
        match = re.search(r'/(movie|tv)/(\d+)', tmdb_url)
        if match:
            media_type, tmdb_id = match.groups()
            # TMDB poster URL construct karo
            return f"https://image.tmdb.org/t/p/w500/{tmdb_id}.jpg"  # Simplified
    except:
        pass
    return None


def _tmdb_find_by_imdb_id(imdb_id: str, timeout: int = 10) -> dict:
    """Reuse TMDb's IMDb-ID resolution across poster, cast, and trailer lookups."""
    normalized_id = str(imdb_id or "").strip()
    if not re.fullmatch(r"tt\d{7,8}", normalized_id) or not TMDB_API_KEY:
        return {}

    function_state = _tmdb_find_by_imdb_id.__dict__
    cache = function_state.setdefault("cache", {})
    cache_lock = function_state.get("cache_lock")
    if cache_lock is None:
        cache_lock = function_state.setdefault("cache_lock", threading.Lock())

    now = time.monotonic()
    with cache_lock:
        cached = cache.get(normalized_id)
        if cached and cached[0] > now:
            return cached[1]
        if cached:
            cache.pop(normalized_id, None)
        inflight = function_state.setdefault("inflight", {})
        lookup_lock = inflight.setdefault(normalized_id, threading.Lock())

    try:
        with lookup_lock:
            now = time.monotonic()
            with cache_lock:
                cached = cache.get(normalized_id)
                if cached and cached[0] > now:
                    return cached[1]
                if cached:
                    cache.pop(normalized_id, None)

            try:
                response = requests.get(
                    f"https://api.themoviedb.org/3/find/{quote(normalized_id)}",
                    params={"api_key": TMDB_API_KEY, "external_source": "imdb_id"},
                    timeout=timeout,
                ).json()
                if not isinstance(response, dict) or response.get("success") is False:
                    return {}
                if "movie_results" not in response and "tv_results" not in response:
                    return {}
            except Exception as exc:
                logger.warning(
                    "TMDb IMDb lookup failed for %s (%s)",
                    normalized_id,
                    type(exc).__name__,
                )
                return {}

            with cache_lock:
                cache[normalized_id] = (time.monotonic() + 900, response)
                if len(cache) > 512:
                    expired_ids = [
                        cache_id for cache_id, (expires_at, _payload) in cache.items()
                        if expires_at <= time.monotonic()
                    ]
                    for cache_id in expired_ids:
                        cache.pop(cache_id, None)
                    while len(cache) > 512:
                        cache.pop(next(iter(cache)))
            return response
    finally:
        with cache_lock:
            if function_state.get("inflight", {}).get(normalized_id) is lookup_lock:
                function_state["inflight"].pop(normalized_id, None)

def fetch_cast_from_imdb(imdb_id: str, limit: int = 5) -> str:
    """Fetch cast list from TMDB using IMDb ID, return comma-separated string."""
    try:
        api_key = TMDB_API_KEY
        resp = _tmdb_find_by_imdb_id(imdb_id, timeout=10)
        tmdb_results = resp.get('movie_results', [])
        if not tmdb_results:
            tmdb_results = resp.get('tv_results', [])
        if not tmdb_results:
            return ""
        tmdb_id = tmdb_results[0]['id']
        media_type = 'movie' if resp.get('movie_results') else 'tv'
        credits_url = f"https://api.themoviedb.org/3/{media_type}/{tmdb_id}/credits?api_key={api_key}"
        credits = requests.get(credits_url, timeout=10).json()
        cast = credits.get('cast', [])[:limit]
        if cast:
            return ', '.join([c['name'] for c in cast])
    except Exception as e:
        logger.error("Failed to fetch cast for %s (%s)", imdb_id, type(e).__name__)
    return ""


def fetch_tmdb_trailer_key(title: str, year: str = "", imdb_id: str = None, category: str = "") -> Optional[str]:
    """Resolve and return a YouTube trailer key while metadata is being saved."""
    api_key = TMDB_API_KEY
    category_lower = str(category).lower()
    media_type = 'tv' if any(token in category_lower for token in ('tv', 'series', 'web')) else 'movie'
    type_is_explicit = bool(
        any(token in category_lower for token in ('tv', 'series', 'web', 'movie', 'film'))
        or category_lower.strip() in {'bollywood', 'hollywood', 'south'}
    )
    candidates = []
    try:
        if imdb_id and str(imdb_id).startswith('tt'):
            find_response = _tmdb_find_by_imdb_id(imdb_id, timeout=8)
            candidates = [
                (item, 'movie') for item in find_response.get('movie_results', [])
            ] + [
                (item, 'tv') for item in find_response.get('tv_results', [])
            ]
        if not candidates and title and not imdb_id:
            search_response = requests.get(
                "https://api.themoviedb.org/3/search/multi",
                params={'api_key': api_key, 'query': title, 'include_adult': 'true'},
                timeout=8
            ).json()
            candidates = [
                (item, item.get('media_type'))
                for item in search_response.get('results', [])
                if item.get('media_type') in {'movie', 'tv'}
            ]
            match = _find_best_tmdb_match(
                [item for item, _kind in candidates], title, str(year or ""), category
            )
            candidates = [(match, match.get('media_type', media_type))] if match else []
        if candidates:
            preferred = [item for item in candidates if item[1] == media_type]
            if len(preferred) == 1:
                candidates = preferred
            elif type_is_explicit:
                candidates = []
            elif len(candidates) == 1:
                candidates = candidates
            else:
                strict_match = _find_best_tmdb_match(
                    [dict(item, media_type=kind) for item, kind in candidates],
                    title,
                    str(year or ""),
                    category,
                )
                candidates = [
                    (strict_match, strict_match.get("media_type", media_type))
                ] if strict_match else []
        if len(candidates) != 1:
            return None

        for candidate, candidate_type in candidates[:3]:
            videos = requests.get(
                f"https://api.themoviedb.org/3/{candidate_type}/{candidate['id']}/videos",
                params={'api_key': api_key, 'language': 'en-US'},
                timeout=8
            ).json()
            youtube_videos = [
                video for video in videos.get('results', [])
                if video.get('site') == 'YouTube' and normalize_trailer_key(video.get('key'))
            ]
            preferred = [
                video for video in youtube_videos
                if video.get('type') == 'Trailer' and (
                    video.get('official') or 'official' in (video.get('name') or '').lower()
                )
            ] or [video for video in youtube_videos if video.get('type') == 'Trailer']
            if preferred:
                return normalize_trailer_key(preferred[0]['key'])
    except Exception as exc:
        logger.warning("TMDb trailer lookup failed for '%s' (%s)", title, type(exc).__name__)
    return None


def resolve_trailer_key(
    title: str,
    year: str = "",
    imdb_id: str = None,
    category: str = "",
    fallback_title: str = "",
) -> Optional[str]:
    """Resolve a trailer using canonical metadata, then original file identity."""
    trailer_key = normalize_trailer_key(
        fetch_tmdb_trailer_key(title, year, imdb_id, category)
    )
    if trailer_key or not fallback_title or fallback_title.strip().casefold() == str(title or "").strip().casefold():
        return trailer_key
    # A second title-only guess can attach an unrelated namesake's trailer. Only
    # use the fallback when the same provider identity is still constraining it.
    if not imdb_id:
        return None
    return normalize_trailer_key(
        fetch_tmdb_trailer_key(fallback_title, year, imdb_id, category)
    )

def fetch_tmdb_artwork(
    title: str,
    year: str = "",
    imdb_id: str = None,
    category: str = "",
) -> tuple:
    """Resolve poster and landscape backdrop URLs for a stored movie."""
    api_key = TMDB_API_KEY
    if not api_key or not title:
        return None, None

    try:
        candidates = []
        if imdb_id and str(imdb_id).startswith("tt"):
            found = _tmdb_find_by_imdb_id(imdb_id, timeout=8)
            candidates = [
                (item, "movie") for item in found.get("movie_results", [])
            ] + [
                (item, "tv") for item in found.get("tv_results", [])
            ]

        if candidates:
            category_lower = str(category).lower()
            expected_type = (
                "tv" if any(token in category_lower for token in ("tv", "series", "web"))
                else "movie"
            )
            type_is_explicit = bool(
                any(token in category_lower for token in ("tv", "series", "web", "movie", "film"))
                or category_lower.strip() in {"bollywood", "hollywood", "south"}
            )
            preferred = [item for item in candidates if item[1] == expected_type]
            if len(preferred) == 1:
                candidates = preferred
            elif type_is_explicit:
                candidates = []
            elif len(candidates) > 1:
                strict_match = _find_best_tmdb_match(
                    [dict(item, media_type=kind) for item, kind in candidates],
                    title,
                    str(year or ""),
                    category,
                )
                candidates = [
                    (strict_match, strict_match.get("media_type", expected_type))
                ] if strict_match else []
        if len(candidates) > 1:
            return None, None
        if candidates:
            match = candidates[0][0]
            media_type = candidates[0][1]
        else:
            if imdb_id:
                return None, None
            found = requests.get(
                "https://api.themoviedb.org/3/search/multi",
                params={"api_key": api_key, "query": title, "include_adult": "true"},
                timeout=8,
            ).json()
            results = [
                item for item in found.get("results", [])
                if item.get("media_type") in {"movie", "tv"}
            ]
            match = _find_best_tmdb_match(results, title, str(year or ""), category)
            if not match:
                return None, None
            media_type = match.get("media_type") or (
                "tv" if any(token in str(category).lower() for token in ("tv", "series", "web")) else "movie"
            )

        tmdb_id = match.get("id")
        if tmdb_id and not match.get("backdrop_path"):
            details = requests.get(
                f"https://api.themoviedb.org/3/{media_type}/{tmdb_id}",
                params={"api_key": api_key},
                timeout=8,
            ).json()
            match = {**match, **details}

        poster_path = match.get("poster_path")
        backdrop_path = match.get("backdrop_path")
        poster_url = (
            f"https://image.tmdb.org/t/p/original{poster_path}"
            if poster_path else None
        )
        backdrop_url = (
            f"https://image.tmdb.org/t/p/original{backdrop_path}"
            if backdrop_path else None
        )
        return normalize_artwork_url(poster_url), normalize_artwork_url(backdrop_url)
    except Exception as exc:
        logger.warning("TMDb artwork lookup failed for '%s' (%s)", title, type(exc).__name__)
        return None, None

# ==================== NEW METADATA HELPER FUNCTIONS ====================

def get_tmdb_backdrop(query, search_year=""):
    """Use the same strict identity rules for legacy poster enrichment."""
    poster, _backdrop = fetch_tmdb_artwork(query, search_year)
    return poster
def _find_best_tmdb_match(tmdb_results, search_query, search_year="", hint_category=""):
    from catalog_identity import pick_tmdb_identity
    return pick_tmdb_identity(tmdb_results, search_query, search_year, hint_category)

def resolve_tmdb_id_from_imdb(imdb_id: str, hint_category: str = ""):
    """Resolve the canonical TMDB identity without relying on a display title."""
    if not imdb_id or not re.match(r"^tt\d{7,8}$", str(imdb_id).strip()):
        return None

    try:
        response = _tmdb_find_by_imdb_id(imdb_id, timeout=10)
        preferred = (
            ["tv_results", "movie_results"]
            if any(token in str(hint_category).lower() for token in ("series", "tv", "web"))
            else ["movie_results", "tv_results"]
        )
        for result_type in preferred:
            results = response.get(result_type) or []
            if results and results[0].get("id") is not None:
                return int(results[0]["id"])
    except Exception as exc:
        logger.warning("TMDB identity lookup failed for %s (%s)", imdb_id, type(exc).__name__)
    return None


def _find_movie_by_provider_identity(cur, imdb_id=None, tmdb_id=None, content_type=""):
    from catalog_identity import media_kind
    """Return the existing movie ID for provider IDs, never for title alone."""
    imdb_id = str(imdb_id).strip() if imdb_id else None
    tmdb_id = int(tmdb_id) if tmdb_id is not None else None
    if not imdb_id and tmdb_id is None:
        return None

    conditions = []
    params = []
    if imdb_id:
        conditions.append("imdb_id = %s")
        params.append(imdb_id)
    kind = media_kind(content_type)
    if tmdb_id is not None and kind:
        conditions.append("(tmdb_id = %s AND LOWER(content_type) = ANY(%s))")
        params.extend([tmdb_id, ['web series', 'tv series', 'tv', 'series'] if kind == 'tv' else ['movie', 'movies']])
    if not conditions:
        return None

    cur.execute(
        f"SELECT id, imdb_id, tmdb_id FROM movies WHERE {' OR '.join(conditions)}",
        tuple(params),
    )
    matches = cur.fetchall()
    if not matches:
        return None

    ids = {row[0] for row in matches}
    if len(ids) > 1:
        raise ValueError(
            f"IMDb/TMDB identities point to different movies: imdb_id={imdb_id!r}, "
            f"tmdb_id={tmdb_id!r}"
        )
    for row in matches:
        if imdb_id and row[1] and imdb_id != row[1]:
            raise ValueError("Stored IMDb identity conflicts with incoming TMDB identity")
        if tmdb_id is not None and row[2] is not None and int(row[2]) != tmdb_id:
            raise ValueError("Stored TMDB identity conflicts with incoming IMDb identity")
    return matches[0][0]


def _has_compatible_title_candidate(cur, title, year, content_type):
    """Detect exact title collisions that need provider identity to resolve safely."""
    cur.execute(
        """
        SELECT id, year, content_type
        FROM movies
        WHERE LOWER(BTRIM(title)) = LOWER(BTRIM(%s))
        """,
        (title,),
    )
    incoming_year = int(year or 0)
    incoming_type = str(content_type or "").strip().casefold()
    for _movie_id, candidate_year, candidate_type in cur.fetchall():
        candidate_year = int(candidate_year or 0)
        candidate_type = str(candidate_type or "").strip().casefold()
        years_compatible = (
            not incoming_year or not candidate_year or incoming_year == candidate_year
        )
        types_compatible = (
            not incoming_type or not candidate_type or incoming_type == candidate_type
        )
        if years_compatible and types_compatible:
            return True
    return False


def fetch_movie_metadata(query: str, search_year: str = "", search_lang: str = "", adult_mode: bool = False, hint_category: str = "", include_seasons: bool = True):
    """
    IMDb से डेटा और TMDb से सिर्फ Lamba (Portrait) पोस्टर निकालने वाला इंजन
    adult_mode=True होने पर TMDb सर्च में include_adult=true भेजेगा और OMDb को बायपास करेगा।
    """
    omdb_api_key = os.environ.get("OMDB_API_KEY")
    tmdb_api_key = TMDB_API_KEY

    search_query = query.strip()
    is_imdb_id = bool(re.match(r'^tt\d{7,8}$', search_query))

    logger.info(
        'metadata_search_started query_length=%s year=%s category_hint=%s',
        len(search_query), search_year or '-', hint_category or '-',
    )

    # ----- एडल्ट मोड: Smart Dual Movie+TV Multi-Variant TMDB Deep Lookup -----
    if adult_mode:
        try:
            from services.batch18_metadata import (
                build_batch18_search_queries,
                score_tmdb_adult_candidate,
            )

            search_queries = build_batch18_search_queries(search_query)
            seen_keys = set()
            results = []

            def _collect_tmdb(endpoint: str, q_text: str, use_year: bool) -> None:
                tmdb_search = (
                    f"https://api.themoviedb.org/3/search/{endpoint}"
                    f"?api_key={tmdb_api_key}&query={quote(q_text)}&include_adult=true"
                )
                if use_year and search_year and search_year.strip().isdigit():
                    if endpoint == "tv":
                        tmdb_search += f"&first_air_date_year={search_year.strip()}"
                    elif endpoint == "movie":
                        tmdb_search += f"&year={search_year.strip()}"
                t_resp = requests.get(tmdb_search, timeout=8).json()
                for item in t_resp.get("results") or []:
                    if item.get("media_type") == "person":
                        continue
                    mtype = item.get("media_type") or (endpoint if endpoint in ("movie", "tv") else "movie")
                    key = (mtype, item.get("id"))
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    item["media_type"] = mtype
                    results.append(item)

            # Search BOTH movie & tv for primary query so adult films aren't shadowed by random TV hits
            primary_q = search_queries[0] if search_queries else search_query
            for ep in ("movie", "tv"):
                _collect_tmdb(ep, primary_q, use_year=bool(search_year and search_year.strip().isdigit()))

            # If year-filtered search returned nothing, retry without year filter on multi
            if not results and search_year:
                _collect_tmdb("multi", primary_q, use_year=False)

            # If still nothing or weak score, try smart query variants (subtitles, Hinglish swaps, etc.)
            best_match = None
            best_score = -100
            for item in results:
                s = score_tmdb_adult_candidate(item, search_queries, search_year, hint_category)
                if s > best_score:
                    best_score = s
                    best_match = item

            if best_score < 45 and len(search_queries) > 1:
                for alt_q in search_queries[1:4]:
                    _collect_tmdb("multi", alt_q, use_year=False)
                for item in results:
                    s = score_tmdb_adult_candidate(item, search_queries, search_year, hint_category)
                    if s > best_score:
                        best_score = s
                        best_match = item

            if not best_match or best_score < 28:
                return None

            tmdb_id = best_match.get("id")
            media_type = best_match.get("media_type") or "movie"
            title = best_match.get("title") or best_match.get("name") or search_query
            year_str = str(best_match.get("release_date") or best_match.get("first_air_date") or "")[:4]
            year = int(year_str) if year_str.isdigit() else 0
            plot = best_match.get("overview") or ""
            rating = str(round(best_match.get("vote_average", 0), 1)) if best_match.get("vote_average") else "N/A"
            category = "Adult"
            genre = "Adult, Romance, Drama"
            path = best_match.get("poster_path")
            poster_url = f"https://image.tmdb.org/t/p/original{path}" if path else None
            imdb_id = None
            cast_str = ""
            trailer_key = None

            # Fetch full TMDB details + credits + external_ids + videos in one call
            try:
                det_url = (
                    f"https://api.themoviedb.org/3/{media_type}/{tmdb_id}"
                    f"?api_key={tmdb_api_key}&append_to_response=credits,external_ids,videos"
                )
                det = requests.get(det_url, timeout=8).json()
                if det and not det.get("status_code"):
                    if det.get("title") or det.get("name"):
                        title = det.get("title") or det.get("name")
                    d_year = str(det.get("release_date") or det.get("first_air_date") or "")[:4]
                    if d_year.isdigit():
                        year = int(d_year)
                    if det.get("overview"):
                        plot = det["overview"]
                    if det.get("poster_path") and not poster_url:
                        poster_url = f"https://image.tmdb.org/t/p/original{det['poster_path']}"
                    genres_list = [g.get("name") for g in (det.get("genres") or []) if g.get("name")]
                    if genres_list:
                        genre = ", ".join(genres_list[:4])
                    ext = det.get("external_ids") or {}
                    imdb_id = ext.get("imdb_id") or det.get("imdb_id")
                    cast_items = (det.get("credits") or {}).get("cast") or []
                    if cast_items:
                        cast_str = ", ".join(c.get("name") for c in cast_items[:5] if c.get("name"))
                    for vid in (det.get("videos") or {}).get("results") or []:
                        if vid.get("site") == "YouTube" and vid.get("key") and vid.get("type") in ("Trailer", "Teaser"):
                            trailer_key = vid["key"]
                            break
            except Exception as de:
                logger.warning("Adult TMDb detail enrichment failed (%s)", type(de).__name__)

            extra_details = {
                "tmdb_id": tmdb_id,
                "media_type": media_type,
                "content_type": "Web Series" if media_type == "tv" else "Movie",
                "cast": cast_str,
                "trailer_key": trailer_key,
            }
            return title, year, poster_url, genre, imdb_id, rating, plot, category, extra_details
        except Exception as e:
            logger.error("Adult TMDb Fetch Error (%s)", type(e).__name__)
            return None

    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
    # 🔧 FIXED: NORMAL MODE — Smart OMDb → TMDb Chain
    # ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

    try:
        omdb_resp = None
        
        # ━━━━━ STEP 1: OMDb Search (agar key hai toh) ━━━━━
        if omdb_api_key and not is_imdb_id:
            from catalog_identity import lookup_omdb_identity
            omdb_resp = lookup_omdb_identity(
                requests, omdb_api_key, search_query, search_year, hint_category
            )
        elif omdb_api_key and is_imdb_id:
            url = f"https://www.omdbapi.com/?i={search_query}&apikey={omdb_api_key}&plot=full"
            resp = requests.get(url, timeout=10).json()
            if resp.get("Response") == "True":
                omdb_resp = resp

        # ━━━━━ STEP 2: OMDb se data mila — process karo ━━━━━
        if omdb_resp:
            title = omdb_resp.get('Title')
            year = int(omdb_resp.get('Year', '0').split('–')[0]) if omdb_resp.get('Year') else 0
            genre = omdb_resp.get('Genre', 'Action, Drama')
            rating = omdb_resp.get('imdbRating', 'N/A')
            plot = omdb_resp.get('Plot', 'No story available.')
            imdb_id = omdb_resp.get('imdbID')
            country = omdb_resp.get('Country', '')
            lang = omdb_resp.get('Language', '').lower()

            # Region and media type are separate database fields. Encode both in
            # this provider signal so normalize_catalog_labels can preserve each.
            category = "Movies"
            omdb_type = omdb_resp.get('Type', '').lower()
            g_low = genre.lower()
            country_low = country.casefold()

            hint_low = str(hint_category or "").lower()
            if (
                "anime" in g_low
                or ("animation" in g_low and ("japan" in country_low or "japanese" in lang))
                or (("anime" in hint_low or "cartoon" in hint_low) and ("animation" in g_low or "india" not in country_low))
            ):
                category = "Anime"
            elif "india" in country_low:
                if any(x in lang for x in ['telugu', 'tamil', 'kannada', 'malayalam']):
                    category = "South"
                else:
                    category = "Bollywood"
            elif any(origin in country_low for origin in (
                "united states", "usa", "united kingdom", "canada",
                "australia", "new zealand",
            )):
                category = "Hollywood"
            else:
                category = "Movies"
            if omdb_type == 'series' and category != "Anime":
                category = (
                    "Web Series" if category == "Movies"
                    else f"{category} Web Series"
                )

            # TMDb se HD poster laao
            poster_url = normalize_artwork_url(omdb_resp.get('Poster'))
            if imdb_id and imdb_id != 'N/A':
                try:
                    t_resp = _tmdb_find_by_imdb_id(imdb_id, timeout=10)
                    results = (
                        t_resp.get('tv_results', [])
                        if omdb_type == 'series'
                        else t_resp.get('movie_results', [])
                    )
                    if results:
                        path = results[0].get('poster_path')
                        if path:
                            poster_url = f"https://image.tmdb.org/t/p/original{path}"
                except:
                    pass
            else:
                try:
                    tmdb_search = f"https://api.themoviedb.org/3/search/multi?api_key={tmdb_api_key}&query={quote(title)}"
                    t_resp = requests.get(tmdb_search, timeout=10).json()
                    match = _find_best_tmdb_match(t_resp.get('results', []), title, str(year), category)
                    if match and match.get('poster_path'):
                        poster_url = f"https://image.tmdb.org/t/p/original{match['poster_path']}"
                except:
                    pass

            
            seasons_data = {}
            try:
                tmdb_id = None
                if include_seasons and category in ["Web Series", "Anime", "Adult"]:
                    if not tmdb_id and imdb_id:
                        t_resp = _tmdb_find_by_imdb_id(imdb_id, timeout=10)
                        tv_res = t_resp.get('tv_results', [])
                        if tv_res: tmdb_id = tv_res[0].get('id')
                    if tmdb_id:
                        tv_details = requests.get(f"https://api.themoviedb.org/3/tv/{tmdb_id}?api_key={tmdb_api_key}", timeout=10).json()
                        for s in tv_details.get('seasons', []):
                            s_num = str(s.get('season_number', ''))
                            if s_num and str(s_num) != "0":
                                s_air_date = str(s.get('air_date', ''))
                                s_year = s_air_date[:4]
                                s_poster = f"https://image.tmdb.org/t/p/original{s.get('poster_path')}" if s.get('poster_path') else None
                                episode_count = s.get('episode_count', 0)
                                episodes_info = {}
                                try:
                                    season_url = f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{s_num}?api_key={tmdb_api_key}"
                                    season_details = requests.get(season_url, timeout=5).json()
                                    for ep in season_details.get('episodes', []):
                                        ep_num = str(ep.get('episode_number'))
                                        episodes_info[ep_num] = {'air_date': ep.get('air_date', '')}
                                except Exception as ep_e:
                                    logger.error("Episode fetch error (%s)", type(ep_e).__name__)
                                seasons_data[str(s_num)] = {
                                    "year": int(s_year) if s_year.isdigit() else 0,
                                    "poster": s_poster,
                                    "air_date": s_air_date,
                                    "episode_count": episode_count,
                                    "episodes": episodes_info
                                }
            except Exception as e:
                logger.error("Seasons Fetch Error (%s)", type(e).__name__)
                
            logger.info(f"✅ OMDb Success: '{title}' ({year}) [{category}]")
            return title, year, normalize_artwork_url(poster_url), genre, imdb_id, rating, plot, category, seasons_data

        # ━━━━━ STEP 3: OMDb fail — TMDb SMART FALLBACK ━━━━━
        logger.info('OMDb metadata miss; trying TMDb smart search')
        
        # 🔧 FIX: search/multi use karo (movie + tv dono milenge) 
        if is_imdb_id:
            return None

        tmdb_search = f"https://api.themoviedb.org/3/search/multi?api_key={tmdb_api_key}&query={quote(search_query)}"
        if search_year and str(search_year).strip().isdigit():
            tmdb_search += f"&year={search_year.strip()}"
        t_resp = requests.get(tmdb_search, timeout=10).json()
        
        if not t_resp.get('results'):
            # Agar multi mein nahi mila, try TV-only search (agar series hint hai)
            is_series = "series" in hint_category.lower() if hint_category else False
            if is_series:
                tmdb_tv = f"https://api.themoviedb.org/3/search/tv?api_key={tmdb_api_key}&query={quote(search_query)}"
                if search_year and str(search_year).strip().isdigit():
                    tmdb_tv += f"&first_air_date_year={search_year.strip()}"
                t_resp = requests.get(tmdb_tv, timeout=10).json()
            
            if not t_resp.get('results'):
                logger.warning('TMDb metadata search returned no results')
                return None

        # 🔧 FIX: Smart match — blindly first nahi lega!
        best_match = _find_best_tmdb_match(t_resp['results'], search_query, search_year, hint_category)
        if not best_match:
            return None

        title = best_match.get('title') or best_match.get('name') or search_query
        year_str = str(best_match.get('release_date', best_match.get('first_air_date', '')))[:4]
        year = int(year_str) if year_str.isdigit() else 0
        plot = best_match.get('overview', 'No story available.')
        rating = str(round(best_match.get('vote_average', 0), 1)) if best_match.get('vote_average') else 'N/A'
        
        # Smart category & genre from TMDb metadata (including Anime detection)
        media_type = best_match.get('media_type', '')
        genre_ids = best_match.get('genre_ids') or []
        mapped_genres = [_TMDB_GENRE_ID_MAP[gid] for gid in genre_ids if gid in _TMDB_GENRE_ID_MAP]
        genre = ", ".join(mapped_genres[:3]) if mapped_genres else "Action, Drama"

        orig_lang = str(best_match.get('original_language') or '').strip().lower()
        origin_countries = {
            str(c).strip().upper()
            for c in (best_match.get('origin_country') or [])
            if str(c).strip()
        }
        hint_low = str(hint_category or '').strip().lower()
        is_tmdb_anime = (
            "anime" in hint_low
            or "cartoon" in hint_low
            or (16 in genre_ids and (orig_lang == 'ja' or 'JP' in origin_countries))
        )

        if is_tmdb_anime:
            category = "Anime"
        elif media_type == 'tv':
            category = "Web Series"
        elif media_type == 'movie':
            category = "Movies"
        else:
            category = "Web Series" if "series" in hint_low else "Movies"
        
        # TMDb poster
        path = best_match.get('poster_path')
        poster_url = normalize_artwork_url(
            f"https://image.tmdb.org/t/p/original{path}" if path else None
        )

        # IMDb ID nikalo TMDb se
        imdb_id = None
        try:
            tmdb_id = best_match.get('id')
            mt = 'tv' if media_type == 'tv' else 'movie'
            ext_url = f"https://api.themoviedb.org/3/{mt}/{tmdb_id}/external_ids?api_key={tmdb_api_key}"
            imdb_id = requests.get(ext_url, timeout=5).json().get('imdb_id')
        except:
            pass

        
        seasons_data = {}
        try:
            if include_seasons and category in ["Web Series", "Anime", "Adult"] and tmdb_id:
                tv_details = requests.get(f"https://api.themoviedb.org/3/tv/{tmdb_id}?api_key={tmdb_api_key}", timeout=10).json()
                for s in tv_details.get('seasons', []):
                    s_num = str(s.get('season_number', ''))
                    if s_num and str(s_num) != "0":
                        s_air_date = str(s.get('air_date', ''))
                        s_year = s_air_date[:4]
                        s_poster = f"https://image.tmdb.org/t/p/original{s.get('poster_path')}" if s.get('poster_path') else None
                        episode_count = s.get('episode_count', 0)
                        episodes_info = {}
                        try:
                            season_url = f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{s_num}?api_key={tmdb_api_key}"
                            season_details = requests.get(season_url, timeout=5).json()
                            for ep in season_details.get('episodes', []):
                                ep_num = str(ep.get('episode_number'))
                                episodes_info[ep_num] = {'air_date': ep.get('air_date', '')}
                        except Exception as ep_e:
                            logger.error("Episode fetch error (%s)", type(ep_e).__name__)
                        seasons_data[str(s_num)] = {
                            "year": int(s_year) if s_year.isdigit() else 0,
                            "poster": s_poster,
                            "air_date": s_air_date,
                            "episode_count": episode_count,
                            "episodes": episodes_info
                        }
        except Exception as e:
            logger.error("Seasons Fetch Error (%s)", type(e).__name__)
            
        logger.info(f"✅ TMDb Success: '{title}' ({year}) [{category}]")
        return title, year, poster_url, genre, imdb_id, rating, plot, category, seasons_data

    except Exception as e:
        logger.error("Metadata Fetch Error (%s)", type(e).__name__)
        return None

# ==================== AI INTENT ANALYSIS ====================
# 👇👇👇 START COPY HERE 👇👇👇
async def analyze_intent(message_text):
    """
    Bina AI (Gemini) ke message analyze karna.
    Isse API limit waste nahi hogi!
    """
    try:
        text_lower = message_text.lower().strip()
        
        # 1. Agar message bahut lamba hai ya usme Link hai, toh reject kar do
        if len(text_lower) > 60 or "http" in text_lower or "t.me" in text_lower:
            return {"is_request": False, "content_title": None}

        # 2. Agar chota message hai, toh usko direct Movie ka naam maan lo
        # Faltu words hatane ki koshish (Optional)
        words_to_remove = ["please", "plz", "bhai", "movie", "series", "chahiye", "give", "me"]
        clean_name = text_lower
        for word in words_to_remove:
            clean_name = clean_name.replace(word, "").strip()

        if len(clean_name) < 2:
            return {"is_request": False, "content_title": None}

        return {"is_request": True, "content_title": message_text.strip()}

    except Exception as e:
        logger.error(f"Error in intent analysis: {e}")
        return {"is_request": True, "content_title": message_text.strip()}
# 👆👆👆 END COPY HERE 👆👆👆

# ==================== NOTIFICATION FUNCTIONS ====================
async def send_admin_notification(context, user, movie_title, group_info=None, request_id=None):
    """Send notification to admin channel about a new request with Lifetime Buttons"""
    if not REQUEST_CHANNEL_ID: return

    try:
        safe_movie_title = movie_title.replace('<', '&lt;').replace('>', '&gt;')
        safe_username = user.username if user.username else 'N/A'
        safe_first_name = (user.first_name or 'Unknown').replace('<', '&lt;').replace('>', '&gt;')

        # 🌟 Premium Mention
        if user.username:
            user_display = f"<a href='https://t.me/{safe_username}'>{safe_first_name}</a>"
        else:
            user_display = f"<a href='tg://user?id={user.id}'>{safe_first_name}</a>"

        message = f"<b>━━━━━ 🎬 𝗡𝗲𝘄 𝗥𝗲𝗾𝘂𝗲𝘀𝘁! ━━━━━</b>\n\n"
        message += f"◈ Movie: <b>{safe_movie_title}</b>\n"
        message += f"◈ User: {user_display}\n"
        message += f"◈ ID: <code>{user.id}</code>\n"
        message += f"◈ From: {'Group: '+str(group_info) if group_info else 'Private Message'}\n"
        message += f"◈ Time: {datetime.now().strftime('%Y-%m-%d %I:%M %p')}\n"
        message += f"<b>━━━━━━━━━━━━━━━━━━━</b>"

        keyboard = None
        if request_id:
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Movie Add Kar Di Gai Hai", callback_data=f"reqA_{request_id}")],
                [InlineKeyboardButton("❌ Nahi Mili", callback_data=f"reqN_{request_id}")]
            ])

        await context.bot.send_message(
            chat_id=REQUEST_CHANNEL_ID,
            text=message,
            parse_mode='HTML',
            reply_markup=keyboard
        )
    except Exception as e:
        logger.error(f"Error sending admin notification: {e}")

def _load_requested_title_users(movie_title, include_group=False):
    conn = get_db_connection()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            columns = "user_id, username, first_name, group_id, message_id" if include_group else "user_id, username, first_name"
            cur.execute(
                f"SELECT {columns} FROM user_requests WHERE movie_title ILIKE %s AND notified = FALSE",
                (f'%{movie_title}%',),
            )
            return cur.fetchall()
    finally:
        close_db_connection(conn)


def _mark_title_requests_notified(movie_title, user_ids):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Request notification state could not be saved")
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute(
                "UPDATE user_requests SET notified = TRUE WHERE user_id = ANY(%s) AND movie_title ILIKE %s",
                (list(user_ids), f'%{movie_title}%'),
            )
        conn.commit()
    finally:
        close_db_connection(conn)


async def notify_users_for_movie(context: ContextTypes.DEFAULT_TYPE, movie_title, movie_url_or_file_id):
    logger.info(f"Attempting to notify users for movie: {movie_title}")
    notified_count = 0

    caption_text = (
        f"🎬 <b>{movie_title}</b>\n\n"
        "➖➖➖➖➖➖➖➖➖➖\n"
        "🔹 <b>Please drop the movie name, and I'll find it for you as soon as possible. 🎬✨👇</b>\n"
        "➖➖➖➖➖➖➖➖➖➖\n"
        "🔹 <b>Support group:</b> https://t.me/+dxaCr_cMmGpkYTFl\n"
    )
    join_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("➡️ Join Channel", url=FILMFYBOX_CHANNEL_URL)]])

    try:
        users_to_notify = await run_async(_load_requested_title_users, movie_title)

        for user_id, username, first_name in users_to_notify:
            try:
                # 🌟 Premium Mention Format
                safe_name = (first_name or username or 'there').replace('<', '&lt;').replace('>', '&gt;')
                if username:
                    user_display = f"<a href='https://t.me/{username}'>{safe_name}</a>"
                else:
                    user_display = f"<a href='tg://user?id={user_id}'>{safe_name}</a>"

                # Optional heads-up text with premium mention
                try:
                    await safe_send(lambda: context.bot.send_message(
                        chat_id=user_id,
                        text=(
                            f"<b>━━━━━ 🎉 𝗚𝗼𝗼𝗱 𝗡𝗲𝘄𝘀! ━━━━━</b>\n\n"
                            f"✦ Hey {user_display}!\n\n"
                            f"◈ आपकी requested movie '<b>{movie_title}</b>' अब उपलब्ध है! 🥳\n\n"
                            f"<b>━━━━━━━━━━━━━━━━━━━</b>"
                        ),
                        parse_mode='HTML'
                    ))
                except Exception:
                    pass

                warning_msg = None
                try:
                    warning_msg = await safe_send(lambda: context.bot.copy_message(
                        chat_id=user_id,
                        from_chat_id=get_primary_dump_channel_id(),
                        message_id=3384
                    ))
                except Exception:
                    warning_msg = None

                sent_msg = None

                val = str(movie_url_or_file_id or "").strip()

                # Telegram file_id heuristics (your existing logic)
                is_file_id = any(val.startswith(prefix) for prefix in ["BQAC", "BAAC", "CAAC", "AQAC"])

                if is_file_id:
                    # try video then document
                    try:
                        sent_msg = await safe_send(lambda: context.bot.send_video(
                            chat_id=user_id, video=val, caption=caption_text,
                            parse_mode='HTML', reply_markup=join_keyboard
                        ))
                    except telegram.error.BadRequest:
                        sent_msg = await safe_send(lambda: context.bot.send_document(
                            chat_id=user_id, document=val, caption=caption_text,
                            parse_mode='HTML', reply_markup=join_keyboard
                        ))

                elif val.startswith("https://t.me/c/"):
                    parts = val.split('/')
                    from_chat_id = int("-100" + parts[-2])
                    msg_id = int(parts[-1])
                    sent_msg = await safe_send(lambda: context.bot.copy_message(
                        chat_id=user_id,
                        from_chat_id=from_chat_id,
                        message_id=msg_id,
                        caption=caption_text,
                        parse_mode='HTML',
                        reply_markup=join_keyboard
                    ))

                elif val.startswith("http"):
                    sent_msg = await safe_send(lambda: context.bot.send_message(
                        chat_id=user_id,
                        text=f"{caption_text}\n\n<b>Link:</b> {val}",
                        parse_mode='HTML',
                        disable_web_page_preview=True,
                        reply_markup=join_keyboard
                    ))

                else:
                    # last fallback: try send as document
                    sent_msg = await safe_send(lambda: context.bot.send_document(
                        chat_id=user_id,
                        document=val,
                        caption=caption_text,
                        parse_mode='HTML',
                        reply_markup=join_keyboard
                    ))

                if not sent_msg:
                    continue
                if sent_msg:
                    # copy_message() returns MessageId rather than a media-bearing
                    # Message, so infer file retention from the delivery source too.
                    is_file_message = bool(is_file_id or val.startswith("https://t.me/")) or any(
                        getattr(sent_msg, media_type, None)
                        for media_type in ('document', 'video', 'audio', 'photo')
                    )
                    track_user_message_for_deletion(
                        context, user_id, sent_msg, is_file=is_file_message
                    )
                if warning_msg:
                    track_user_message_for_deletion(
                        context, user_id, warning_msg, is_file=True
                    )

                await run_async(_mark_title_requests_notified, movie_title, [user_id])
                notified_count += 1

                await asyncio.sleep(0.1)

            except telegram.error.Forbidden:
                logger.error(f"User {user_id} blocked the bot")
                continue
            except Exception as e:
                logger.error(f"Error notifying user {user_id}: {e}", exc_info=True)
                continue

        return notified_count

    except Exception as e:
        logger.error(f"Error in notify_users_for_movie: {e}", exc_info=True)
        return 0


async def notify_in_group(context: ContextTypes.DEFAULT_TYPE, movie_title):
    """Notify users in group when a requested movie becomes available"""
    logger.info(f"Attempting to notify users in group for movie: {movie_title}")
    try:
        users_to_notify = await run_async(_load_requested_title_users, movie_title, True)

        if not users_to_notify:
            return

        groups_to_notify = defaultdict(list)
        for user_id, username, first_name, group_id, message_id in users_to_notify:
            if group_id:
                groups_to_notify[group_id].append((user_id, username, first_name, message_id))

        for group_id, users in groups_to_notify.items():
            try:
                notification_text = "<b>━━━━━ 🎉 𝗨𝗽𝗱𝗮𝘁𝗲! ━━━━━</b>\n\n✦ आपकी requested movie अब आ गई है! 🥳\n\n"
                notified_users_ids = []
                user_mentions = []
                for user_id, username, first_name, message_id in users:
                    name_to_show = first_name or username
                    if username:
                        mention = f"[{name_to_show}](https://t.me/{username})"
                    else:
                        mention = f"[{name_to_show}](tg://user?id={user_id})"
                    user_mentions.append(mention)
                    notified_users_ids.append(user_id)

                notification_text += "◈ " + ", ".join(user_mentions)
                notification_text += f"\n\n◈ आपकी फिल्म '{movie_title}' अब उपलब्ध है! इसे पाने के लिए, कृपया मुझे private में नाम भेजें...\n\n**━━━━━━━━━━━━━━━━━━━**"

                await context.bot.send_message(
                    chat_id=group_id,
                    text=notification_text,
                    parse_mode='Markdown'
                )

                await run_async(_mark_title_requests_notified, movie_title, notified_users_ids)

            except Exception as e:
                logger.error(f"Failed to send message to group {group_id}: {e}")
                continue

    except Exception as e:
        logger.error(f"Error in notify_in_group: {e}")

# ==================== NEW GENRE FUNCTIONS ====================

def get_all_genres_from_db():
    """Fetch all unique genres from database"""
    conn = get_db_connection()
    if not conn:
        return []
    
    try:
        cur = conn.cursor()
        cur.execute("SELECT DISTINCT genre FROM movies WHERE genre IS NOT NULL AND genre != ''")
        results = cur.fetchall()
        
        # Parse comma-separated genres and flatten
        all_genres = []
        for row in results:
            genre_str = row[0]
            if genre_str:
                # Split by comma and strip spaces
                genres = [g.strip() for g in genre_str.split(',')]
                all_genres.extend(genres)
        
        # Remove duplicates and return sorted list
        unique_genres = sorted(set(all_genres))
        cur.close()
        close_db_connection(conn)
        return unique_genres
        
    except Exception as e:
        logger.error(f"Error fetching genres: {e}")
        return []
    finally:
        if conn:
            close_db_connection(conn)


def create_genre_selection_keyboard():
    """Create inline keyboard with genre selection buttons"""
    genres = get_all_genres_from_db()
    
    if not genres:
        return InlineKeyboardMarkup([[InlineKeyboardButton("❌ No Genres Found", callback_data="cancel_genre")]])
    
    keyboard = []
    row = []
    
    for idx, genre in enumerate(genres):
        row.append(InlineKeyboardButton(
            f"📂 {genre}",
            callback_data=f"genre_{genre}"
        ))
        
        # 2 buttons per row
        if (idx + 1) % 2 == 0:
            keyboard.append(row)
            row = []
    
    # Add remaining buttons
    if row:
        keyboard.append(row)
    
    keyboard.append([InlineKeyboardButton("❌ Cancel", callback_data="cancel_genre")])
    return InlineKeyboardMarkup(keyboard)


def get_movies_by_genre(genre: str, limit: int = 10):
    """Fetch movies filtered by genre"""
    conn = get_db_connection()
    if not conn:
        return []
    
    try:
        cur = conn.cursor()
        # Use ILIKE for case-insensitive search within genre string
        cur.execute("""
            SELECT id, title, url, file_id, poster_url, year 
            FROM movies 
            WHERE genre ILIKE %s
            ORDER BY year DESC NULLS LAST
            LIMIT %s
        """, (f'%{genre}%', limit))
        
        results = cur.fetchall()
        cur.close()
        close_db_connection(conn)
        return results
        
    except Exception as e:
        logger.error(f"Error fetching movies by genre: {e}")
        return []
    finally:
        if conn:
            close_db_connection(conn)


async def show_genre_selection(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle 'Browse by Genre' button click"""
    if update.message:
        chat_id = update.effective_chat.id
        user_id = update.effective_user.id
        
        # FSub check
        check = await is_user_member(context, user_id)
        if not check['is_member']:
            msg = await update.message.reply_text(
                get_join_message(check['channel'], check['group']),
                reply_markup=get_join_keyboard(),
                parse_mode='Markdown'
            )
            track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return
        
        # Show genre selection
        keyboard = create_genre_selection_keyboard()
        msg = await update.message.reply_text(
            "📂 **Select a genre to browse movies:**",
            reply_markup=keyboard,
            parse_mode='Markdown'
        )
        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)


async def handle_genre_selection(update: Update, context:  ContextTypes.DEFAULT_TYPE):
    """Handle genre selection callback"""
    query = update.callback_query
    await query.answer()
    
    data = query. data
    
    if data == "cancel_genre":
        await query.edit_message_text("❌ Genre browsing cancelled.")
        return
    
    if data.startswith("genre_"):
        genre = data.replace("genre_", "")
        
        # Fetch movies for this genre
        movies = get_movies_by_genre(genre, limit=15)
        
        if not movies:
            await query.edit_message_text(
                f"😕 No movies found for genre: **{genre}**\n\n"
                "Try another genre or use 🔍 Search.",
                parse_mode='Markdown'
            )
            return
        
        # Create movie selection keyboard
        context.user_data['search_results'] = movies
        context.user_data['search_query'] = genre
        
        keyboard = create_movie_selection_keyboard(movies, page=0)  # ✅ Now handles 6-tuple
        
        await query.edit_message_text(
            f"🎬 **Found {len(movies)} movies in '{genre}' genre**\n\n"
            "👇 Select a movie:",
            reply_markup=keyboard,
            parse_mode='Markdown'
        )
# ==================== KEYBOARD MARKUPS ====================
def get_main_keyboard():
    # The Mini App/menu button is now the single navigation surface. Returning
    # this markup removes the old six-button reply keyboard for existing users.
    return ReplyKeyboardRemove()

def get_admin_request_keyboard(user_id, movie_title):
    """Inline keyboard for admin actions on a user request"""
    sanitized_title = movie_title[:30]

    keyboard = [
        [InlineKeyboardButton("✅ FULFILL MOVIE", callback_data=f"admin_fulfill_{user_id}_{sanitized_title}")],
        [InlineKeyboardButton("❌ IGNORE/DELETE", callback_data=f"admin_delete_{user_id}_{sanitized_title}")]
    ]
    return InlineKeyboardMarkup(keyboard)

def get_movie_options_keyboard(movie_title, url, movie_id=None, file_info=None):
    keyboard = []

    # Scan info only if movie_id is available
    if movie_id is not None:
        keyboard.append([InlineKeyboardButton("ℹ️ SCAN INFO : AUDIO & SUBS", callback_data=f"scan_{movie_id}")])

    if url:
        keyboard.append([InlineKeyboardButton("🎬 Watch Now", url=url)])

    keyboard.append([InlineKeyboardButton("📥 Download", callback_data=f"download_{movie_title[:50]}")])
    keyboard.append([InlineKeyboardButton("➡️ Join Channel", url=FILMFYBOX_CHANNEL_URL)])

    return InlineKeyboardMarkup(keyboard)

def create_movie_selection_keyboard(movies, page=0, movies_per_page=5, requester_id=None):
    """Movie selection keyboard. requester_id set karo to group me buttons locked honge sirf us user ke liye."""
    start_idx = page * movies_per_page
    end_idx = start_idx + movies_per_page
    current_movies = movies[start_idx:end_idx]

    # Group buttons ke liye user_id suffix
    u_suffix = f"_u{requester_id}" if requester_id else ""

    keyboard = []

    for movie in current_movies:
        # FIX: check 8-tuple before 6-tuple
        if len(movie) >= 8:
            movie_id, title, url, file_id, imdb_id, poster_url, year, genre = movie[:8]
        elif len(movie) >= 6:
            movie_id, title, url, file_id, poster_url, year = movie[:6]
        else:
            movie_id, title = movie[0], movie[1]

        year_text = ""
        if len(movie) >= 7 and movie[6]:
            try:
                parsed_year = int(movie[6])
                if parsed_year > 0:
                    year_text = str(parsed_year)[:4]
            except (TypeError, ValueError):
                year_text = str(movie[6])[:4]

        raw_content_type = str(movie[8] or "").strip().lower() if len(movie) >= 9 else ""
        if "series" in raw_content_type or "tv" in raw_content_type:
            media_type = "Series"
        elif raw_content_type in ("movie", "film"):
            media_type = "Movie"
        else:
            media_type = raw_content_type[:14]

        details = [part for part in (year_text, media_type) if part]
        suffix = f" · {' · '.join(details)}" if details else ""

        button_text = f"{title}{suffix}"
        # Keep Telegram's 64-character inline-button limit while preserving
        # the year and media type that disambiguate matches.
        max_button_chars = 60
        if len(button_text) > max_button_chars:
            max_title_chars = max(1, max_button_chars - len("🎬 ") - len(suffix) - 1)
            button_text = f"{title[:max_title_chars]}…{suffix}"
        keyboard.append([InlineKeyboardButton(f"🎬 {button_text}", callback_data=f"movie_{movie_id}{u_suffix}")])

    total_pages = (len(movies) + movies_per_page - 1) // movies_per_page
    nav_buttons = []

    if page > 0:
        nav_buttons.append(InlineKeyboardButton("◀️ Previous", callback_data=f"page_{page-1}{u_suffix}"))
    if end_idx < len(movies):
        nav_buttons.append(InlineKeyboardButton("Next ▶️", callback_data=f"page_{page+1}{u_suffix}"))

    if nav_buttons:
        keyboard.append(nav_buttons)

    keyboard.append([InlineKeyboardButton("📢 Update Channel: Join BackUp", url=UPDATE_CHANNEL_URL)])
    keyboard.append([InlineKeyboardButton("❌ Cancel", callback_data=f"cancel_selection{u_suffix}")])
    return InlineKeyboardMarkup(keyboard)

def get_all_movie_qualities(movie_id):
    """Fetch all available qualities and their SIZES for a given movie ID"""
    conn = get_db_connection()
    if not conn:
        return []

    try:
        cur = conn.cursor()
        # NAYI QUERY: languages aur extra_info add kiya hai
        cur.execute("""
            SELECT quality, url, file_id, file_size, languages, extra_info
            FROM movie_files
            WHERE movie_id = %s AND (url IS NOT NULL OR file_id IS NOT NULL)
            ORDER BY CASE quality
                WHEN '4K' THEN 1
                WHEN 'HD Quality' THEN 2
                WHEN 'Standart Quality'  THEN 3
                WHEN 'Low Quality'  THEN 4
                ELSE 5
            END DESC
        """, (movie_id,))
        results = cur.fetchall()
        cur.close()
        return results
    except Exception as e:
        logger.error(f"Error fetching movie qualities for {movie_id}: {e}")
        return []
    finally:
        if conn:
            close_db_connection(conn)


def get_movie_delivery_meta(movie_id):
    """Load the small metadata row needed before rendering a file menu."""
    conn = get_db_connection()
    if not conn:
        return "", None
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT category, poster_url FROM movies WHERE id = %s",
            (movie_id,),
        )
        result = cur.fetchone()
        cur.close()
        return (
            result[0] if result else "",
            result[1] if result and len(result) > 1 else None,
        )
    except Exception as e:
        logger.error(f"Error fetching movie metadata for {movie_id}: {e}")
        return "", None
    finally:
        close_db_connection(conn)


def get_movie_delivery_data(movie_id):
    """Fetch file qualities and rendering metadata in one database round-trip."""
    conn = get_db_connection()
    if not conn:
        return [], ("", None)

    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT m.category, m.poster_url,
                   mf.quality, mf.url, mf.file_id, mf.file_size,
                   mf.languages, mf.extra_info
            FROM movies AS m
            LEFT JOIN movie_files AS mf
              ON mf.movie_id = m.id
             AND (mf.url IS NOT NULL OR mf.file_id IS NOT NULL)
            WHERE m.id = %s
            ORDER BY CASE mf.quality
                WHEN '4K' THEN 1
                WHEN 'HD Quality' THEN 2
                WHEN 'Standart Quality' THEN 3
                WHEN 'Low Quality' THEN 4
                ELSE 5
            END DESC
        """, (movie_id,))
        rows = cur.fetchall()
        cur.close()

        if not rows:
            return [], ("", None)

        category = rows[0][0] or ""
        poster_url = rows[0][1]
        qualities = [
            (row[2], row[3], row[4], row[5], row[6], row[7])
            for row in rows
            if row[2] is not None
        ]
        return qualities, (category, poster_url)
    except Exception as e:
        logger.error(f"Error fetching delivery data for {movie_id}: {e}")
        return [], ("", None)
    finally:
        if conn:
            close_db_connection(conn)


# create_quality_selection_keyboard function ko isse replace karein ya modify karein:

def create_quality_selection_keyboard(movie_id, view="main", page=1, total_pages=1, current_files=None, season_view=False):
    """नया UI: फाइल्स के लिए बटन्स, फिल्टर्स और पेजिनेशन"""
    keyboard = []
    
    if view == "main":

        # 2. अगर सीजन के अंदर हैं, तो बैक बटन दिखाओ
        if season_view:
            keyboard.append([InlineKeyboardButton("🔙 Back to Seasons", callback_data=f"back_to_seasons_{movie_id}")])

        # 3. Send All, Trending (Row 1)
        keyboard.append([
            InlineKeyboardButton("◆ SEND ALL", callback_data=f"sendall_{movie_id}_{page}"),
            InlineKeyboardButton("TRENDING", url=FILMFYBOX_GROUP_URL)
        ])
        
        # 4. Filters (Row 2)
        keyboard.append([
            InlineKeyboardButton("QUALITY", callback_data=f"v_qual_{movie_id}"),
            InlineKeyboardButton("LANGUAGE", callback_data=f"v_lang_{movie_id}"),
            InlineKeyboardButton("SEASON", callback_data=f"v_seas_{movie_id}")
        ])
        
        # 5. Pagination (Premium look)
        nav_buttons = []
        nav_buttons.append(InlineKeyboardButton("◀️ ᴘʀᴇᴠ" if page > 1 else "ᴘᴀɢᴇ", callback_data=f"vpage_{movie_id}_{page-1}" if page > 1 else "ignore"))
        nav_buttons.append(InlineKeyboardButton(f"{page}/{total_pages}", callback_data="ignore"))
        nav_buttons.append(InlineKeyboardButton("ɴᴇxᴛ ▶️" if page < total_pages else "ɴᴇxᴛ >", callback_data=f"vpage_{movie_id}_{page+1}" if page < total_pages else "ignore"))
        keyboard.append(nav_buttons)

    # ... (बाकी व्यूज जैसे language, quality, season पहले जैसे ही रहेंगे)
    elif view == "language":
                keyboard.append([InlineKeyboardButton("MALAYALAM", callback_data=f"fl_lang_{movie_id}_Malayalam"), InlineKeyboardButton("TAMIL", callback_data=f"fl_lang_{movie_id}_Tamil")])
                keyboard.append([InlineKeyboardButton("ENGLISH", callback_data=f"fl_lang_{movie_id}_English"), InlineKeyboardButton("HINDI", callback_data=f"fl_lang_{movie_id}_Hindi")])
                keyboard.append([InlineKeyboardButton("TELUGU", callback_data=f"fl_lang_{movie_id}_Telugu"), InlineKeyboardButton("KANNADA", callback_data=f"fl_lang_{movie_id}_Kannada")])
                # ✅ NAYA: Gujarati, Marathi aur Punjabi add ho gaye
                keyboard.append([InlineKeyboardButton("GUJARATI", callback_data=f"fl_lang_{movie_id}_Gujarati"), InlineKeyboardButton("MARATHI", callback_data=f"fl_lang_{movie_id}_Marathi")])
                keyboard.append([InlineKeyboardButton("PUNJABI", callback_data=f"fl_lang_{movie_id}_Punjabi")])
                keyboard.append([InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all")])
                keyboard.append([InlineKeyboardButton("<< BACK TO FILES >>", callback_data=f"v_main_{movie_id}")])

    elif view == "quality":
                keyboard.append([InlineKeyboardButton("360P", callback_data=f"fl_qual_{movie_id}_360p"), InlineKeyboardButton("480P", callback_data=f"fl_qual_{movie_id}_480p")])
                keyboard.append([InlineKeyboardButton("720P", callback_data=f"fl_qual_{movie_id}_720p"), InlineKeyboardButton("1080P", callback_data=f"fl_qual_{movie_id}_1080p")])
                # ✅ NAYA: 1440P aur 2160P (Premium Quality) add ho gaye
                keyboard.append([InlineKeyboardButton("1440P", callback_data=f"fl_qual_{movie_id}_1440p"), InlineKeyboardButton("2160P", callback_data=f"fl_qual_{movie_id}_2160p")])
                keyboard.append([InlineKeyboardButton("4K", callback_data=f"fl_qual_{movie_id}_4K")])
                keyboard.append([InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all")])
                keyboard.append([InlineKeyboardButton("<< BACK TO FILES >>", callback_data=f"v_main_{movie_id}")])

    elif view == "season":
        # ये डमी है, असली सीजन्स डायनामिकली बनते हैं
        keyboard.append([InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all")])
        keyboard.append([InlineKeyboardButton("<< BACK TO FILES >>", callback_data=f"v_main_{movie_id}")])

    return InlineKeyboardMarkup(keyboard)


def _load_movie_page_delivery_sync(movie_id: int):
    """Load movie metadata and all qualities in one DB checkout (off event loop)."""
    conn = get_db_connection()
    if not conn:
        return None, None
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            "SELECT title, genre, year, language, seasons_data FROM movies WHERE id = %s",
            (movie_id,),
        )
        movie = cur.fetchone()
        if not movie:
            cur.close()
            return False, []
        cur.execute("""
            SELECT quality, url, file_id, file_size, languages, extra_info
            FROM movie_files
            WHERE movie_id = %s AND (url IS NOT NULL OR file_id IS NOT NULL)
            ORDER BY CASE quality
                WHEN '4K' THEN 1
                WHEN 'HD Quality' THEN 2
                WHEN 'Standart Quality' THEN 3
                WHEN 'Low Quality' THEN 4
                ELSE 5
            END DESC
        """, (movie_id,))
        qualities = cur.fetchall()
        cur.close()
        return movie, qualities
    except Exception as e:
        logger.error(f"Error loading movie page delivery data for {movie_id}: {e}")
        return None, None
    finally:
        close_db_connection(conn)


def _load_send_movie_meta_sync(movie_id: int, url: Optional[str] = None, file_id: Optional[str] = None, need_movie_meta: bool = True, need_extra_info: bool = True):
    """Fetch movie caption metadata and specific file extra_info in ONE DB checkout."""
    conn = get_db_connection()
    if not conn:
        return None, ""
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        movie_row = None
        extra_val = ""
        if need_movie_meta:
            cur.execute(
                "SELECT genre, year, language, seasons_data FROM movies WHERE id = %s",
                (movie_id,),
            )
            movie_row = cur.fetchone()
        if need_extra_info and (file_id or url):
            if file_id:
                cur.execute(
                    "SELECT extra_info FROM movie_files WHERE file_id = %s LIMIT 1",
                    (file_id,),
                )
            else:
                cur.execute(
                    "SELECT extra_info FROM movie_files WHERE url = %s LIMIT 1",
                    (url,),
                )
            res = cur.fetchone()
            if res and res[0]:
                extra_val = str(res[0]).strip()
        cur.close()
        return movie_row, extra_val
    except Exception as e:
        logger.error(f"Error fetching movie delivery metadata for {movie_id}: {e}")
        return None, ""
    finally:
        close_db_connection(conn)


def _load_movie_for_start_delivery_sync(movie_id: int):
    """Load movie title, url, file_id, and caption metadata in one DB checkout."""
    conn = get_db_connection()
    if not conn:
        return None
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            "SELECT title, url, file_id, genre, year, language, seasons_data FROM movies WHERE id = %s",
            (movie_id,),
        )
        row = cur.fetchone()
        cur.close()
        return row if row else False
    except Exception as e:
        logger.error(f"Error loading movie {movie_id} for start delivery: {e}")
        return None
    finally:
        close_db_connection(conn)


def _consume_temp_link_sync(token: str):
    """Resolve a short-lived token without consuming it before delivery."""
    conn = get_db_connection()
    if not conn:
        return {'status': 'db_error'}
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("""
            SELECT movie_id, movie_file_id
            FROM temp_links
            WHERE token = %s
              AND created_at >= NOW() - INTERVAL '1 minute'
        """, (token,))
        res = cur.fetchone()
        if not res:
            cur.close()
            conn.commit()
            return {'status': 'expired'}

        movie_id, movie_file_id = res
        if movie_file_id:
            cur.execute("""
                SELECT m.title, mf.url, mf.file_id,
                       m.genre, m.year, m.language, m.seasons_data, mf.extra_info
                FROM movie_files mf
                JOIN movies m ON m.id = mf.movie_id
                WHERE mf.id = %s AND mf.movie_id = %s
            """, (movie_file_id, movie_id))
            selected_file = cur.fetchone()
            cur.close()
            conn.commit()
            if not selected_file:
                return {'status': 'file_missing', 'movie_id': movie_id}

            title, url, file_id, db_genre, db_year, db_lang, db_seasons, extra_info = selected_file
            return {
                'status': 'file',
                'movie_id': movie_id,
                'movie_file_id': movie_file_id,
                'title': title,
                'url': url,
                'file_id': file_id,
                'meta': {
                    'genre': db_genre,
                    'year': db_year,
                    'language': db_lang,
                    'seasons_data': db_seasons,
                    'extra_info': str(extra_info or '').strip(),
                },
            }

        cur.close()
        conn.commit()
        return {'status': 'movie', 'movie_id': movie_id}
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.exception("Secure temp-link lookup failed")
        return {'status': 'db_error'}
    finally:
        close_db_connection(conn)


def _delete_temp_link_sync(token: str) -> bool:
    """Delete a one-time token only after its delivery has succeeded."""
    conn = get_db_connection()
    if not conn:
        return False
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM temp_links WHERE token = %s", (token,))
        deleted = cur.rowcount > 0
        conn.commit()
        cur.close()
        return deleted
    except Exception:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.exception("Secure temp-link cleanup failed")
        return False
    finally:
        close_db_connection(conn)

def _load_file_click_payload_sync(movie_id: int, file_index: int):
    """Fetch movie metadata + requested file index in ONE DB round-trip (off event loop)."""
    if file_index < 0:
        return {'status': 'not_found'}
    conn = get_db_connection()
    if not conn:
        return {'status': 'db_error'}
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            "SELECT title, genre, year, language, seasons_data FROM movies WHERE id = %s",
            (movie_id,),
        )
        movie_row = cur.fetchone()
        cur.execute("""
            SELECT quality, url, file_id, file_size, languages, extra_info
            FROM movie_files
            WHERE movie_id = %s AND (url IS NOT NULL OR file_id IS NOT NULL)
            ORDER BY CASE quality
                WHEN '4K' THEN 1
                WHEN 'HD Quality' THEN 2
                WHEN 'Standart Quality' THEN 3
                WHEN 'Low Quality' THEN 4
                ELSE 5
            END DESC
        """, (movie_id,))
        qualities = cur.fetchall()
        cur.close()
        if not qualities or file_index >= len(qualities):
            return {'status': 'not_found'}
        file_data = qualities[file_index]
        title = movie_row[0] if movie_row and movie_row[0] else "Requested File"
        meta = {}
        if movie_row:
            meta = {
                'genre': movie_row[1],
                'year': movie_row[2],
                'language': movie_row[3],
                'seasons_data': movie_row[4],
                'extra_info': str(file_data[5] or '').strip() if len(file_data) > 5 else '',
            }
        return {
            'status': 'ok',
            'title': title,
            'url': file_data[1],
            'file_id': file_data[2],
            'meta': meta,
        }
    except Exception as e:
        logger.error(f"Error loading file click payload for movie={movie_id} idx={file_index}: {e}")
        return {'status': 'db_error'}
    finally:
        close_db_connection(conn)


async def deliver_movie_page_on_start(update: Update, context: ContextTypes.DEFAULT_TYPE, movie_id: int, page: int):
    """Deliver the requested Send All page after a user starts the bot in PM."""
    page = max(1, page)
    movie, qualities = await run_interactive(_load_movie_page_delivery_sync, movie_id)
    if movie is None:
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="❌ System is temporarily unavailable. Please try again."
        )
        return

    if movie is False:
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="❌ Movie not found or deleted."
        )
        return

    title, genre, year, language, seasons_data = movie
    start = (page - 1) * 10
    page_files = (qualities or [])[start:start + 10]
    if not page_files:
        await context.bot.send_message(
            chat_id=update.effective_chat.id,
            text="❌ This file page is no longer available."
        )
        return

    metadata = {
        'genre': genre,
        'year': year,
        'language': language,
        'seasons_data': seasons_data,
    }
    for file_data in page_files:
        metadata['extra_info'] = str(file_data[5]).strip() if len(file_data) > 5 and file_data[5] else ""
        await send_movie_to_user(
            update,
            context,
            movie_id,
            title,
            file_data[1],
            file_data[2],
            send_warning=False,
            pre_fetched_meta=dict(metadata),
            suppress_delete_notice=True,
        )
        await asyncio.sleep(0.3)

    # Send auto-delete notice only once after all files are delivered
    try:
        target_chat_id = update.effective_user.id
        warn_text_msg = await context.bot.send_message(
            chat_id=target_chat_id,
            text=(
                "⚠️ <b>𝗔𝘂𝘁𝗼-𝗗𝗲𝗹𝗲𝘁𝗲 𝗡𝗼𝘁𝗶𝗰𝗲</b>\n\n"
                "◈ ऊपर भेजी गयी file <b>2 minutes</b> बाद auto-delete हो जाएगी।\n"
                "◈ कृपया file को <b>forward/save</b> कर लें। 🔄"
            ),
            parse_mode='HTML'
        )
        track_message_for_deletion(
            context, target_chat_id, warn_text_msg.message_id, USER_FILE_DELETE_SECONDS,
        )
    except Exception:
        pass

def load_movie_selection_data(movie_id):
    """Reload callback state from the database after a file-link click clears memory."""
    conn = get_db_connection()
    if not conn:
        return None
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            "SELECT id, title, category FROM movies WHERE id = %s",
            (movie_id,)
        )
        movie = cur.fetchone()
        if not movie:
            cur.close()
            return None
        cur.execute("""
            SELECT quality, url, file_id, file_size, languages, extra_info
            FROM movie_files
            WHERE movie_id = %s AND (url IS NOT NULL OR file_id IS NOT NULL)
            ORDER BY CASE quality
                WHEN '4K' THEN 1
                WHEN 'HD Quality' THEN 2
                WHEN 'Standart Quality' THEN 3
                WHEN 'Low Quality' THEN 4
                ELSE 5
            END DESC
        """, (movie_id,))
        qualities = cur.fetchall()
        cur.close()
        return {
            'id': movie[0],
            'title': movie[1] or "Requested Movie",
            'category': movie[2] or "",
            'qualities': qualities,
        }
    except Exception as exc:
        logger.error(f"Could not reload movie selection {movie_id}: {exc}")
        return None
    finally:
        close_db_connection(conn)

# ==================== HELPER FUNCTION ====================
async def send_movie_to_user(update: Update, context: ContextTypes.DEFAULT_TYPE, movie_id: int, title: str, url: Optional[str] = None, file_id: Optional[str] = None, send_warning: bool = True, pre_fetched_meta: dict = None, require_exact_file: bool = False, suppress_delete_notice: bool = False):
    """Sends the movie file/link to the user with THUMBNAIL PROTECTION - OPTIMIZED & NON-BLOCKING"""
    chat_id = update.effective_chat.id
    sent_msg = None

    # --- 1. Fetch movie details (Genre, Year, Language) + file extra_info off event loop ---
    genre = ""
    year = ""
    lang_display = ""
    extra_display = ""
    seasons_data_db = None

    has_movie_meta = bool(pre_fetched_meta and (
        'genre' in pre_fetched_meta or 'year' in pre_fetched_meta or 'language' in pre_fetched_meta
    ))
    has_extra_key = bool(pre_fetched_meta is not None and 'extra_info' in pre_fetched_meta)
    pre_extra = str(pre_fetched_meta.get('extra_info') or '').strip() if pre_fetched_meta else ''

    need_movie_meta = not has_movie_meta
    need_extra_info = bool((url or file_id) and not has_extra_key)

    if has_movie_meta:
        db_genre = pre_fetched_meta.get('genre')
        db_year = pre_fetched_meta.get('year')
        db_lang = pre_fetched_meta.get('language')
        seasons_data_db = pre_fetched_meta.get('seasons_data')
        if db_genre and db_genre != 'Unknown':
            genre = f"🎭 <b>Genre:</b> {db_genre}\n"
        if db_year and db_year > 0:
            year = f"📅 <b>Year:</b> {db_year}\n"
        if db_lang and str(db_lang).strip():
            lang_display = f"🔊 <b>Language:</b> {db_lang}\n"

    extra_val = pre_extra
    if need_movie_meta or need_extra_info:
        movie_row, fetched_extra = await run_interactive(
            _load_send_movie_meta_sync,
            movie_id,
            url,
            file_id,
            need_movie_meta,
            need_extra_info,
        )
        if need_movie_meta and movie_row:
            db_genre, db_year, db_lang, seasons_data_db = movie_row
            if db_genre and db_genre != 'Unknown':
                genre = f"🎭 <b>Genre:</b> {db_genre}\n"
            if db_year and db_year > 0:
                year = f"📅 <b>Year:</b> {db_year}\n"
            if db_lang and str(db_lang).strip():
                lang_display = f"🔊 <b>Language:</b> {db_lang}\n"
        if need_extra_info and fetched_extra:
            extra_val = fetched_extra

    if extra_val:
        try:
            extra_display, year = format_file_extra_display(extra_val, seasons_data_db, year)
        except Exception as parse_e:
            logger.error(f"Error parsing extra display/season date: {parse_e}")

    # A Mini App quality button must never fall back to the whole movie list.
    # It always carries a concrete movie_files id; if that record has no usable
    # source, fail clearly instead of sending every available quality.
    if require_exact_file and not url and not file_id:
        await safe_send(lambda: context.bot.send_message(
            chat_id=update.effective_user.id,
            text="❌ Selected file is unavailable. Please choose another quality from the Mini App."
        ))
        return False

    # 1. Multi-Quality Check (Agar direct link/file nahi hai)
    if not url and not file_id:
        all_qualities = await run_interactive(get_all_movie_qualities, movie_id)
        if all_qualities:
            context.user_data['selected_movie_data'] = {'id': movie_id, 'title': title, 'qualities': all_qualities}
            context.user_data['active_filter'] = None
            context.user_data.pop('selected_season', None)
            
            limit = 10
            total_pages = (len(all_qualities) + limit - 1) // limit if all_qualities else 1
            current_files = all_qualities[0:limit]
            
            # 👇 YAHAN SE FIX SHURU HOTA HAI (HTML INLINE LINKS KE LIYE) 👇
            bot_username = context.bot.username
            text = (
                f"<b>🎬 {title}</b>\n"
                "<i>Choose your preferred version</i>\n\n"
            )
            
            
            for idx, f_data in enumerate(current_files, start=1):
                q_name = str(f_data[0])
                
                # Kachra saaf kar rahe hain taaki deep links perfect banein
                q_name = re.sub(r'\[([^\]]+)\]\(https?://[^\)]+\)', r'\1', q_name)
                q_name = re.sub(r'\(https?://[^\)]+\)', '', q_name)
                q_name = re.sub(r'https?://[^\s]+', '', q_name)
                q_name = re.sub(r'(?i)t\.me/[^\s]+', '', q_name)
                q_name = re.sub(r'@[a-zA-Z0-9_]+', '', q_name)
                
                f_size = f_data[3] if len(f_data)>3 else "Unknown"
                
                e_info = str(f_data[5]) if len(f_data)>5 else ""
                e_info = re.sub(r'\[([^\]]+)\]\(https?://[^\)]+\)', r'\1', e_info)
                e_info = re.sub(r'\(https?://[^\)]+\)', '', e_info)
                e_info = re.sub(r'https?://[^\s]+', '', e_info)
                e_info = re.sub(r'(?i)t\.me/[^\s]+', '', e_info)
                e_info = re.sub(r'@[a-zA-Z0-9_]+', '', e_info)
                
                # ✅ NAYA: HTML wala Neela (Inline) link
                real_idx = all_qualities.index(f_data)
                label = html_escape(
                    _format_file_link_label(f_size, title, e_info, q_name)
                )
                text += f"<b>{idx}.</b> <b><a href='https://t.me/{bot_username}?start=file_{movie_id}_{real_idx}'>{label}</a></b>\n\n"
            
            text += (
                f"\n<b>◆ More updates:</b> <a href='{UPDATE_CHANNEL_URL}'>Join BackUp</a>"
            )

            keyboard = create_quality_selection_keyboard(movie_id, view="main", page=1, total_pages=total_pages, current_files=current_files)
            
            # ✅ NAYA: parse_mode='HTML' kar diya aur link preview off kar diya
            msg = await safe_send(lambda: context.bot.send_message(
                chat_id=chat_id, 
                text=text, 
                reply_markup=keyboard, 
                parse_mode='HTML', 
                disable_web_page_preview=True
            ))
            # 👆 FIX KHATAM 👆
            
            if not msg:
                return False
            track_message_for_deletion(
                context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS
            )
            
            if update.callback_query:
                try:
                    await update.callback_query.answer("This file menu expires in 5 minutes.", show_alert=True)
                except:
                    pass
            return True

    target_chat_id = update.effective_user.id if (url or file_id) else chat_id

    try:
        warning_msg = None
        # ❌ WARNING STICKER DISABLED — Ab yahan se koi sticker nahi jayega
        # if send_warning:
        #     try:
        #         warning_msg = await safe_send(context.bot.copy_message(
        #             chat_id=target_chat_id,
        #             from_chat_id=-1003893346701,
        #             message_id=3384
        #         ))
        #     except Exception as e:
        #         logger.error(f"Warning file send failed: {e}")
        
        # --- CAPTION UPDATE WITH EXTRA INFO ---
        caption_text = (
            f"<b>━━━━━ 🎬 𝗙𝗶𝗹𝗲 𝗗𝗲𝘁𝗮𝗶𝗹𝘀 ━━━━━</b>\n"
            f"✦ <b>{title}</b>\n"
            f"{extra_display}"
            f"{year}"        
            f"{genre}"       
            f"{lang_display}"  
            f"<b>Update Channel:</b> <a href='{UPDATE_CHANNEL_URL}'>Join BackUp</a>\n"
            f"\n◈ <b>JOIN »</b> <a href='{FILMFYBOX_CHANNEL_URL}'>FilmfyBox</a>\n\n"
            f"◈ <b>Drop the movie name, I'll find it for you 🎬✨👇</b>\n"
            f"◈ <b><a href='https://t.me/+dxaCr_cMmGpkYTFl'>FlimfyBox Chat</a></b>\n"
            f"<b>━━━━━━━━━━━━━━━━━━━</b>"
        )
        
        join_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("➡️ Join Channel", url=FILMFYBOX_CHANNEL_URL)]])

        sent_msg = None
        if url and ("t.me/c/" in url or "t.me/" in url) and "http" in url:
            try:
                clean_url = url.strip()
                parts = clean_url.rstrip('/').split('/')
                msg_id = int(parts[-1])
                
                if "t.me/c/" in clean_url:
                    from_chat_id = int("-100" + parts[-2])
                else:
                    from_chat_id = f"@{parts[-2]}"

                sent_msg = await safe_send(lambda: context.bot.copy_message(
                    chat_id=target_chat_id,
                    from_chat_id=from_chat_id,
                    message_id=msg_id,
                    caption=caption_text,
                    parse_mode='HTML',
                    reply_markup=join_keyboard
                ))
            except Exception as e:
                logger.error(f"Copy link failed: {e}")

        if not sent_msg and file_id:
            clean_file_id = str(file_id).strip()
            try:
                sent_msg = await safe_send(lambda: context.bot.send_video(
                    chat_id=target_chat_id,
                    video=clean_file_id,
                    caption=caption_text,
                    parse_mode='HTML',
                    reply_markup=join_keyboard
                ))
            except telegram.error.BadRequest:
                try:
                    sent_msg = await safe_send(lambda: context.bot.send_document(
                        chat_id=target_chat_id,
                        document=clean_file_id,
                        caption=caption_text,
                        parse_mode='HTML',
                        reply_markup=join_keyboard
                    ))
                except Exception as e:
                    logger.error(f"Send Document failed: {e}")

        if not sent_msg and url and "http" in url and "t.me" not in url:
             sent_msg = await safe_send(lambda: context.bot.send_message(
                chat_id=target_chat_id,
                text=f"🎬 <b>{title}</b>\n\n🔗 <b>Watch/Download:</b> {url}",
                parse_mode='HTML',
                reply_markup=join_keyboard
            ))

        if sent_msg:
            # Downloadable media is retained for 2 minutes; link-only replies
            # are retained for the normal 5-minute user-message window.
            is_file_message = bool(
                file_id or (url and "t.me/" in str(url))
            ) or any(
                getattr(sent_msg, media_type, None)
                for media_type in ('document', 'video', 'audio', 'photo')
            )
            track_user_message_for_deletion(
                context, target_chat_id, sent_msg, is_file=is_file_message
            )
        if warning_msg:
            track_user_message_for_deletion(context, target_chat_id, warning_msg)
        elif not sent_msg:
            err_msg = await safe_send(lambda: context.bot.send_message(
                chat_id=target_chat_id,
                text="❌ Error: File not found or Bot needs Admin rights in Source Channel.",
            ))
            if not err_msg:
                return False
            track_message_for_deletion(context, target_chat_id, err_msg.message_id, USER_TEXT_DELETE_SECONDS)

        if sent_msg and update.callback_query:
            try:
                await update.callback_query.answer("✅ File Sent!\n⚠️ Ye file aur message 2 minutes baad delete ho jayegi.", show_alert=True)
            except:
                pass
        elif sent_msg and not update.callback_query and not suppress_delete_notice:
            # 🛡️ PM search / Deep link — no callback popup available, so text warning bhejo
            # Send All flow suppresses this and sends one notice after the loop.
            try:
                warn_text_msg = await safe_send(lambda: context.bot.send_message(
                    chat_id=target_chat_id,
                    text=(
                        "⚠️ <b>𝗔𝘂𝘁𝗼-𝗗𝗲𝗹𝗲𝘁𝗲 𝗡𝗼𝘁𝗶𝗰𝗲</b>\n\n"
                        "◈ ऊपर भेजी गयी file <b>2 minutes</b> बाद auto-delete हो जाएगी।\n"
                        "◈ कृपया file को <b>forward/save</b> कर लें। 🔄"
                    ),
                    parse_mode='HTML'
                ))
                # Keep the notice in the same deletion window as the file it
                # describes, so no stale warning remains after the file is gone.
                track_message_for_deletion(
                    context,
                    target_chat_id,
                    warn_text_msg.message_id,
                    USER_FILE_DELETE_SECONDS,
                )
            except:
                pass

        return bool(sent_msg)

    except telegram.error.Forbidden:
        if sent_msg:
            return True
        if update.callback_query:
            try:
                bot_username = context.bot.username
                if bot_username and update.effective_chat.type in ("group", "supergroup"):
                    start_url = f"https://t.me/{bot_username}?start=sendall_{movie_id}_{context.user_data.get('sendall_page', 1)}"
                    # A callback URL opens the bot PM directly. Do not add a
                    # second group message just to explain the same action.
                    await update.callback_query.answer(url=start_url)
                else:
                    await update.callback_query.answer(
                        "⚠️ Please START the bot in PM first to receive files!",
                        show_alert=True
                    )
            except:
                pass
        logger.warning(f"User {target_chat_id} blocked or hasn't started the bot.")
        return False
    except Exception:
        logger.exception(
            "Critical error sending movie movie_id=%s chat_id=%s",
            movie_id,
            target_chat_id,
        )
        # If Telegram accepted the file already, preserve success and avoid a duplicate retry.
        if sent_msg:
            return True
        try:
            await safe_send(lambda: context.bot.send_message(
                chat_id=target_chat_id,
                text="❌ System Error.",
            ))
        except Exception:
            pass
        return False

# ==================== TELEGRAM BOT HANDLERS ====================
# ============================================================================
# NEW BACKGROUND SEARCH & START LOGIC
# ============================================================================

async def background_search_and_send(update: Update, context: ContextTypes.DEFAULT_TYPE, query_text: str, status_msg):
    """
    Runs database search in background to prevent blocking the bot.
    """
    chat_id = update.effective_chat.id
    try:
        # Use the same indexed catalogue path as normal Telegram searches so
        # deep links don't bypass sibling titles (for example Spider-Man 2).
        normalized_query = _normalize_search_text(query_text)
        movies_found, db_error = await run_interactive(
            search_movies_catalog, query_text, limit=100, include_fuzzy=True
        )

        # 2. Result Handle karein
        if not movies_found:
            try:
                await status_msg.delete()
            except Exception:
                pass

            if db_error:
                retry_msg = await context.bot.send_message(
                    chat_id=chat_id,
                    text="⏳ <b>Server abhi busy hai.</b> Kripya 2 second baad dobara try karein.",
                    parse_mode='HTML',
                )
                track_user_message_for_deletion(context, chat_id, retry_msg)
                return

            safe_query = quote(query_text)
            web_app_url = f"{WEB_APP_URL}?req={safe_query}"
            suggestions = []
            if len(normalized_query) >= 3:
                suggestions = await get_google_title_suggestions_with_timeout(query_text, limit=3)
            keyboard_rows = []
            for title in suggestions:
                callback_title = quote(title[:35], safe='')
                if len(f"retrysearch_{callback_title}".encode('utf-8')) <= 64:
                    keyboard_rows.append([InlineKeyboardButton(f"🔎 Search: {title}", callback_data=f"retrysearch_{callback_title}")])
            request_title = quote(query_text[:35], safe='')
            if len(f"request_prefill_{request_title}".encode('utf-8')) <= 64:
                keyboard_rows.append([InlineKeyboardButton("🙋 Request this title", callback_data=f"request_prefill_{request_title}")])
            keyboard_rows.append([InlineKeyboardButton("🌐 Open Request Portal", web_app=WebAppInfo(url=web_app_url))])
            keyboard = InlineKeyboardMarkup(keyboard_rows)
            await context.bot.send_message(
                chat_id=chat_id,
                text=f"😕 Sorry, <b>'{html_escape(query_text)}'</b> not found.\n\nस्पेलिंग चेक करने और Request भेजने के लिए नीचे क्लिक करें 👇",
                reply_markup=keyboard,
                parse_mode='HTML'
            )
            return

        # 3. Movie Mil gayi - Send karein
        if len(movies_found) > 1:
            context.user_data['search_results'] = movies_found
            context.user_data['search_query'] = query_text
            try:
                await status_msg.delete()
            except Exception:
                pass
            if len(movies_found) >= 100:
                selection_text = (
                    f"🎬 <b>Showing the first 100 matches for</b> "
                    f"<b>{html_escape(query_text)}</b>. Add more words to narrow your search.\n\n"
                )
            else:
                selection_text = (
                    f"🎬 <b>Multiple results found for</b> "
                    f"<b>{html_escape(query_text)}</b>\n\n"
                )
            await context.bot.send_message(
                chat_id=chat_id,
                text=selection_text + "👇 Select the correct title and year:",
                reply_markup=create_movie_selection_keyboard(movies_found, page=0),
                parse_mode="HTML",
            )
            return

        movie_id, title, url, file_id = movies_found[0][:4]

        # Loading msg delete karein
        try:
            await status_msg.delete()
        except Exception:
            pass

        # Send the movie using your existing helper function
        await send_movie_to_user(update, context, movie_id, title, url, file_id)

    except Exception as e:
        logger.error(f"Background Search Error: {e}")
        try:
            await status_msg.edit_text("❌ Error fetching movie. Please try again.")
        except Exception:
            pass

# ==================== CLEAN LOADING FUNCTION (FIXED) ====================
async def deliver_movie_on_start(update: Update, context: ContextTypes.DEFAULT_TYPE, movie_id: int) -> bool:
    """Load and deliver an older movie-level deep link without consuming it on failure."""
    chat_id = update.effective_chat.id
    status_msg = None
    movie_data = None

    try:
        status_msg = await context.bot.send_message(
            chat_id,
            "⏳ <b>Please wait...</b>",
            parse_mode='HTML',
        )
        track_message_for_deletion(
            context, chat_id, status_msg.message_id, USER_TEXT_DELETE_SECONDS
        )
    except Exception as error:
        logger.info(
            "Could not send legacy-link progress message (%s)",
            type(error).__name__,
        )

    try:
        movie_data = await run_interactive(
            _load_movie_for_start_delivery_sync,
            movie_id,
        )
        if status_msg:
            try:
                await status_msg.delete()
            except TelegramError:
                pass

        if movie_data is None:
            retry_msg = await context.bot.send_message(
                chat_id,
                "⏳ <b>Server abhi busy hai.</b> Kripya thodi der baad dobara click karein.",
                parse_mode='HTML',
            )
            track_user_message_for_deletion(context, chat_id, retry_msg)
            return False

        if movie_data is False:
            fail_msg = await context.bot.send_message(
                chat_id,
                "❌ <b>Movie not found or deleted.</b>",
                parse_mode='HTML',
            )
            track_message_for_deletion(
                context, chat_id, fail_msg.message_id, USER_TEXT_DELETE_SECONDS
            )
            return False

        title, url, file_id, db_genre, db_year, db_lang, db_seasons = movie_data
        metadata = {
            'genre': db_genre,
            'year': db_year,
            'language': db_lang,
            'seasons_data': db_seasons,
        }
        return bool(await send_movie_to_user(
            update,
            context,
            movie_id,
            title,
            url,
            file_id,
            pre_fetched_meta=metadata,
        ))
    except Exception:
        logger.exception("Legacy temp-link delivery failed movie_id=%s", movie_id)
        if status_msg:
            try:
                await status_msg.delete()
            except TelegramError:
                pass
        try:
            await context.bot.send_message(
                chat_id,
                "⚠️ We couldn’t prepare this file just now. Please tap the version again to retry.",
            )
        except TelegramError:
            logger.info(
                "Could not send legacy-link retry notice movie_id=%s",
                movie_id,
            )
        return False

# Add this at the top level
from asyncio import Lock
from collections import defaultdict

user_processing_locks = defaultdict(Lock)
_processing_temp_links = set()
_consumed_temp_links = {}


def _configured_donation_upi():
    upi_id = os.environ.get('UPI_ID', '').strip()
    placeholders = {'default_id@ybl', 'your_upi_id@upi', 'example@upi', 'test@upi'}
    if upi_id.casefold() in placeholders:
        return ''
    return upi_id if re.fullmatch(r'[A-Za-z0-9._-]{2,100}@[A-Za-z0-9.-]{2,64}', upi_id) else ''


def build_premium_start_menu(user, bot_info):
    """Return a safe, honest welcome card and compact Telegram action menu."""
    user_id = getattr(user, 'id', None)
    user_name = html_escape(str(getattr(user, 'first_name', None) or 'there'))
    greeting_name = (
        f"<a href='tg://user?id={int(user_id)}'>{user_name}</a>"
        if user_id else user_name
    )
    bot_name = html_escape(str(getattr(bot_info, 'first_name', None) or 'FlimfyBox'))
    username = str(getattr(bot_info, 'username', '') or '').strip().lstrip('@')
    local_hour = datetime.now(timezone(timedelta(hours=5, minutes=30))).hour
    greeting = (
        'Good morning' if 5 <= local_hour < 12 else
        'Good afternoon' if 12 <= local_hour < 17 else
        'Good evening' if 17 <= local_hour < 21 else 'Good night'
    )
    caption = (
        f"<b>🎬 {bot_name}</b> · your movie finder\n\n"
        f"{greeting}, {greeting_name}.\n\n"
        "Search movies and series from Telegram, choose an available version, "
        "or explore the catalogue in the Mini App.\n\n"
        "<b>Quick start</b>\n"
        "🔎 Type a title here or use <code>/search Reacher</code>\n"
        "🎞 Choose a match and then pick a file\n"
        "🌐 Browse filters, details and availability in the app\n\n"
        "<i>Search results reflect files currently listed in the catalogue.</i>"
    )
    keyboard = [
        [
            InlineKeyboardButton('🔎 Search in chat', callback_data='start_search'),
            InlineKeyboardButton('🌐 Browse catalogue', web_app=WebAppInfo(url=WEB_APP_URL)),
        ],
        [InlineKeyboardButton('❔ Help', callback_data='start_help'), InlineKeyboardButton('ℹ️ About', callback_data='start_about')],
    ]
    if username:
        keyboard.append([InlineKeyboardButton('➕ Add to your group', url=f'https://t.me/{username}?startgroup=true')])
    if _configured_donation_upi():
        keyboard.append([InlineKeyboardButton('💛 Support FlimfyBox', callback_data='start_donate')])
    return caption, InlineKeyboardMarkup(keyboard)


def build_premium_help_message():
    return (
        "<b>FlimfyBox · quick guide</b>\n\n"
        "<b>Search in chat</b>\n"
        "Type a movie or series name, or use <code>/search Reacher</code>. "
        "Add a year when titles share a name.\n\n"
        "<b>Get a listed version</b>\n"
        "Open the matching title, choose the quality you want, and use its file button.\n\n"
        "<b>Explore</b>\n"
        "Use <code>/genres</code> to browse by genre or tap <b>Browse catalogue</b> "
        "for filters, title details and available versions.\n\n"
        "<b>Can’t find it?</b>\n"
        "Open the catalogue and use its request option. Search only includes titles "
        "and files currently listed in FlimfyBox."
    )


async def _send_premium_start_menu(context, chat_id, user):
    bot_info = await context.bot.get_me()
    caption, keyboard = build_premium_start_menu(user, bot_info)
    try:
        message = await context.bot.copy_message(
            chat_id=chat_id,
            from_chat_id=START_GIF_CHANNEL_ID,
            message_id=START_GIF_MESSAGE_ID,
            caption=caption,
            parse_mode='HTML',
            reply_markup=keyboard,
        )
    except TelegramError as error:
        logger.info('Welcome media unavailable; sending the text menu (%s)', type(error).__name__)
        message = await context.bot.send_message(
            chat_id=chat_id, text=caption, parse_mode='HTML', reply_markup=keyboard,
            disable_web_page_preview=True,
        )
    track_message_for_deletion(context, chat_id, message.message_id, delay=300)
    return message


async def _edit_start_menu_panel(query, context, text, keyboard):
    """Keep help/about transitions on the current welcome message when possible."""
    try:
        if getattr(query.message, 'caption', None) is not None:
            await query.edit_message_caption(
                caption=text, parse_mode='HTML', reply_markup=keyboard
            )
        else:
            await query.edit_message_text(text, parse_mode='HTML', reply_markup=keyboard)
    except TelegramError as error:
        logger.info('Could not edit welcome panel; sending a new one (%s)', type(error).__name__)
        message = await query.message.reply_text(text, parse_mode='HTML', reply_markup=keyboard)
        track_user_message_for_deletion(context, query.message.chat_id, message)

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    # User registration is bookkeeping and must not delay deep-link delivery
    # or the welcome response. Keep failures visible in the background task.
    async def record_user():
        try:
            await run_async(record_telegram_user, update.effective_user, chat_id)
        except Exception as e:
            logger.warning(f"Telegram profile setup failed for {user_id}: {e}")

    task = asyncio.create_task(record_user())
    background_tasks.add(task)
    task.add_done_callback(background_tasks.discard)
    
    # ✅ FIX 1: Message ko safe tarike se nikalein (Button aur Text dono ke liye)
    message = update.effective_message 

    is_group_chat = update.effective_chat.type in ("group", "supergroup")

    # Membership checks are meaningful for private users only. In groups,
    # Telegram routes /start@<this bot username> to this same handler
    # automatically; no bot username is hardcoded here.
    if not is_group_chat:
        cached_entry = verified_users.get(user_id)
        is_recently_verified = bool(
            cached_entry
            and cached_entry[1].get('is_member')
            and (datetime.now() - cached_entry[0]).total_seconds() < VERIFICATION_CACHE_TIME
        )
        force_check = bool(context.args) and not is_recently_verified
        check = await is_user_member(context, user_id, force_fresh=force_check)

        if not check['is_member']:
            # Agar deep link (args) hain to unhe save kar lo
            if context.args:
                context.user_data['pending_start_args'] = context.args

            msg = await context.bot.send_message(
                chat_id=chat_id,
                text=get_join_message(check['channel'], check['group']),
                reply_markup=get_join_keyboard(),
                parse_mode='Markdown'
            )
            track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return
    # ==================

    logger.info(f"START called by user {user_id} with args: {context.args}")

    # Purani states clear karein
    context.user_data.clear()
    if hasattr(context, 'conversation') and context.conversation:
        context.conversation = None

    # === DEEP LINK PROCESSING ===
    if context.args and len(context.args) > 0:
        payload = context.args[0]
        
        # Check lock (taaki user spam na kare)
        if user_processing_locks[user_id].locked():
            await context.bot.send_message(
                chat_id=chat_id, 
                text="⏳ Please wait! Your previous request is still processing..."
            )
            return

        async with user_processing_locks[user_id]:
            
            # 🔐 NAYA: ANTI-BOT TEMPORARY LINK SYSTEM (BURN ON READ, NON-BLOCKING DB)
            if payload.startswith("tmp_"):
                if not is_valid_temp_link_token(payload):
                    await context.bot.send_message(chat_id, "❌ Link Expired ya Invalid hai!")
                    return

                now = time.monotonic()
                for old_token, expiry in list(_consumed_temp_links.items()):
                    if expiry <= now:
                        _consumed_temp_links.pop(old_token, None)
                if payload in _consumed_temp_links:
                    await context.bot.send_message(
                        chat_id,
                        "✅ This file link has already been used. Choose the version again for a fresh link.",
                    )
                    return
                if payload in _processing_temp_links:
                    await context.bot.send_message(
                        chat_id,
                        "⏳ This file is already being prepared. Please wait a moment.",
                    )
                    return

                # Add before the first await to prevent two updates in this process
                # from delivering the same short-lived link concurrently.
                _processing_temp_links.add(payload)
                processing_stage = "lookup"
                movie_id = None
                movie_file_id = None
                try:
                    # The database helper reads and resolves the token, but only
                    # a successful Telegram delivery is allowed to delete it.
                    token_result = await run_interactive(_consume_temp_link_sync, payload)
                    status = token_result.get('status')

                    if status == 'db_error':
                        await context.bot.send_message(
                            chat_id,
                            "⏳ Server abhi busy hai. Please tap the version again in a moment.",
                        )
                        return

                    if status == 'expired':
                        msg = await context.bot.send_message(
                            chat_id,
                            "❌ <b>Link Expired ya Invalid hai!</b>\nKripya app par jaakar dobara click karein.",
                            parse_mode='HTML',
                        )
                        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
                        return

                    movie_id = token_result['movie_id']
                    movie_file_id = token_result.get('movie_file_id')
                    if status == 'file_missing':
                        await context.bot.send_message(
                            chat_id,
                            "❌ Selected file is no longer available.",
                        )
                        return

                    processing_stage = "delivery"
                    if status == 'file':
                        delivered = await send_movie_to_user(
                            update,
                            context,
                            movie_id,
                            token_result['title'],
                            token_result['url'],
                            token_result['file_id'],
                            send_warning=True,
                            pre_fetched_meta=token_result['meta'],
                            require_exact_file=True,
                        )
                    elif status == 'movie':
                        delivered = await deliver_movie_on_start(update, context, movie_id)
                    else:
                        raise ValueError("Unsupported secure-link payload status")

                    if not delivered:
                        return

                    # Keep successful redemptions blocked locally even if a
                    # transient DB error prevents cleanup after the file was sent.
                    _consumed_temp_links[payload] = time.monotonic() + 60
                    processing_stage = "cleanup"
                    removed = await run_interactive(_delete_temp_link_sync, payload)
                    if not removed:
                        logger.warning(
                            "secure_temp_link_cleanup_deferred user_id=%s movie_id=%s file_id=%s",
                            user_id,
                            movie_id,
                            movie_file_id or "legacy",
                        )
                    logger.info(
                        "secure_temp_link_redeemed user_id=%s movie_id=%s file_id=%s",
                        user_id,
                        movie_id,
                        movie_file_id or "legacy",
                    )
                    return

                except Exception:
                    logger.exception(
                        "secure_temp_link_processing_failed stage=%s user_id=%s movie_id=%s file_id=%s update_id=%s",
                        processing_stage,
                        user_id,
                        movie_id,
                        movie_file_id or "legacy",
                        getattr(update, 'update_id', None) or "-",
                    )
                    try:
                        await context.bot.send_message(
                            chat_id,
                            "⚠️ We couldn’t prepare this file just now. Please tap the version again to retry.",
                        )
                    except TelegramError:
                        logger.info(
                            "secure_temp_link_retry_notice_failed user_id=%s",
                            user_id,
                        )
                    return
                finally:
                    _processing_temp_links.discard(payload)

            # --- SEND ALL FROM GROUP: START PM THEN DELIVER THE REQUESTED PAGE ---
            if payload.startswith("sendall_"):
                try:
                    parts = payload.split('_')
                    movie_id = int(parts[1])
                    page = int(parts[2]) if len(parts) > 2 else 1
                    await deliver_movie_page_on_start(update, context, movie_id, page)
                except (TypeError, ValueError, IndexError):
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text="❌ Invalid file request. Please search again."
                    )
                except Exception as e:
                    logger.error(f"Send All deep-link error: {e}", exc_info=True)
                    await context.bot.send_message(
                        chat_id=chat_id,
                        text="❌ Files could not be sent. Please try again."
                    )
                return

            # --- CASE NAYA: DIRECT FILE CLICK FROM TEXT LINK ---
            if payload.startswith("file_"):
                try:
                    parts = payload.split('_')
                    movie_id = int(parts[1])
                    file_index = int(parts[2])

                    # Single non-blocking DB round-trip fetches title, metadata, and chosen file.
                    file_payload = await run_interactive(
                        _load_file_click_payload_sync, movie_id, file_index
                    )
                    if file_payload.get('status') == 'db_error':
                        retry_msg = await context.bot.send_message(
                            chat_id=chat_id,
                            text="⏳ Server abhi busy hai. Kripya file link par dobara click karein.",
                        )
                        track_user_message_for_deletion(context, chat_id, retry_msg)
                        return

                    if file_payload.get('status') == 'ok':
                        await send_movie_to_user(
                            update,
                            context,
                            movie_id,
                            file_payload['title'],
                            file_payload['url'],
                            file_payload['file_id'],
                            send_warning=True,
                            pre_fetched_meta=file_payload['meta'],
                        )
                    else:
                        await context.bot.send_message(chat_id=chat_id, text="❌ File not found or expired.")
                    return
                except Exception as e:
                    logger.error(f"File click error: {e}")
                    await context.bot.send_message(chat_id=chat_id, text="❌ Invalid File Link")
                    return
                    
            # --- CASE 1: DIRECT MOVIE ID (movie_123) ---
            if payload.startswith("movie_"):
                try:
                    movie_id = int(payload.split('_')[1])
                    
                    # ✅ FIX 3: send_message use karein
                    status_msg = await context.bot.send_message(
                        chat_id=chat_id,
                        text=f"🎬 Deep link detected!\nMovie ID: {movie_id}\nFetching... Please wait ⏳"
                    )
                    
                    try:
                        await deliver_movie_on_start(update, context, movie_id)
                        
                        # Success hone par status msg delete karein
                        try: await status_msg.delete() 
                        except: pass
                        
                        logger.info(f"✅ Deep link SUCCESS for user {user_id}, movie {movie_id}")
                        
                    except Exception as e:
                        logger.error(f"❌ Deep link FAILED: {e}")
                        await status_msg.edit_text(f"❌ Error fetching movie: {e}")
                    
                    return # Movie mil gayi, Welcome msg mat dikhao

                except Exception as e:
                    logger.error(f"Invalid movie link: {e}")
                    await context.bot.send_message(chat_id=chat_id, text="❌ Invalid Link Format")
                    return

            # --- CASE 2: AUTO SEARCH (q_kalki) ---
            # ✅ RESTORED: Ye logic maine wapas add kar di hai
            elif payload.startswith("q_"):
                try:
                    query_text = payload[2:].replace("_", " ").strip()
                    
                    # ✅ FIX 4: send_message use karein
                    status_msg = await context.bot.send_message(
                        chat_id=chat_id,
                        text=f"🔎 Deep link search detected!\nQuery: '{query_text}'\nSearching... Please wait ⏳"
                    )
                    
                    try:
                        # Background search function call karein
                        await background_search_and_send(update, context, query_text, status_msg)
                        logger.info(
                            'deep_link_search_succeeded update_id=%s',
                            getattr(update, 'update_id', None) or '-',
                        )
                        
                    except Exception as e:
                        logger.error(
                            'deep_link_search_failed update_id=%s type=%s',
                            getattr(update, 'update_id', None) or '-',
                            type(e).__name__,
                        )
                        error_text = f"❌ Search failed for '{query_text}'.\nTry searching manually."
                        try: await status_msg.edit_text(error_text)
                        except: await context.bot.send_message(chat_id=chat_id, text=error_text)
                    
                    return # Search ho gaya, Welcome msg mat dikhao
                    
                except Exception as e:
                    logger.error(f"Deep link search error: {e}")
                    await context.bot.send_message(chat_id=chat_id, text="❌ Error processing search link.")
                    return

    # Group commands should not post the private welcome GIF/menu or run
    # private-user membership UX. Give the group a concise usage response.
    if is_group_chat:
        bot_info = await context.bot.get_me()
        bot_username = html_escape(bot_info.username or "this bot")
        group_keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🎬 Open FlimfyBox", url=WEB_APP_URL)]
        ])
        msg = await context.bot.send_message(
            chat_id=chat_id,
            text=(
                f"👋 <b>{html_escape(bot_info.first_name or 'FlimfyBox')}</b> group me active hai.\n\n"
                "Movie ya series ka naam isi group me bhejo, "
                "main matching files dikha dunga.\n\n"
                f"Bot ko direct start karne ke liye: <code>/start@{bot_username}</code>"
            ),
            reply_markup=group_keyboard,
            parse_mode='HTML'
        )
        track_user_message_for_deletion(context, chat_id, msg)
        return

    user = update.effective_user
    try:
        await context.bot.set_chat_menu_button(
            chat_id=chat_id,
            menu_button=MenuButtonWebApp(text='🎬 FlimfyBox', web_app=WebAppInfo(url=WEB_APP_URL)),
        )
    except TelegramError as error:
        logger.info('Could not set the Mini App menu button for %s (%s)', chat_id, type(error).__name__)
    try:
        # Remove a legacy reply keyboard from users who opened an older bot version.
        menu_msg = await context.bot.send_message(
            chat_id=chat_id, text='Updating menu…', reply_markup=get_main_keyboard()
        )
        await menu_msg.delete()
    except TelegramError as error:
        logger.debug('Legacy reply keyboard cleanup skipped (%s)', type(error).__name__)
    await _send_premium_start_menu(context, chat_id, user)
    return
async def main_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle main menu options"""
    try:
        query = update.message.text

        if query == '🔍 Search Movies':
            msg = await update.message.reply_text("Great! Tell me the name of the movie you want to search for.")
            track_user_message_for_deletion(context, update.effective_chat.id, msg)
            return SEARCHING

        elif query == '🙋 Request Movie':
            msg = await update.message.reply_text("Okay, you've chosen to request a new movie. Please tell me the name of the movie you want me to add.")
            track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return REQUESTING

        elif query == '📊 My Stats':
            user_id = update.effective_user.id
            try:
                stats = await run_interactive(_get_user_request_stats, user_id)
                if stats is not None:
                    request_count, fulfilled_count = stats
                    stats_text = f"""
📊 Your Stats:
- Total Requests: {request_count}
- Fulfilled Requests: {fulfilled_count}
"""
                    msg = await update.message.reply_text(stats_text)
                    track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
                else:
                    await update.message.reply_text("Sorry, database connection failed.")
            except Exception as e:
                logger.error(f"Error getting stats: {e}")
                await update.message.reply_text("Sorry, couldn't retrieve your stats at the moment.")

            return MAIN_MENU

        elif query == '❓ Help':
            help_text = """
🤖 How to use FlimfyBox Bot:

🔍 Search Movies: Find movies in our collection
🙋 Request Movie: Request a new movie to be added
📊 My Stats: View your request statistics

Just use the buttons below to navigate!
            """
            msg = await update.message.reply_text(help_text)
            track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return MAIN_MENU
        else:
            return await search_movies(update, context)

    except Exception as e:
        logger.error(f"Error in main menu: {e}")
        return MAIN_MENU

def _format_requested_files_header(title, qualities, user, bot_info):
    """Build the compact branded header used above every file list."""
    languages = []
    for file_data in qualities or []:
        raw_language = str(file_data[4]).strip() if len(file_data) > 4 and file_data[4] else ""
        for language in re.split(r"[,/|]+", raw_language):
            language = re.sub(r"\s+", " ", language).strip()
            if language and language.casefold() not in {item.casefold() for item in languages}:
                languages.append(language)
    language_label = ", ".join(languages)
    requester = (
        getattr(user, "first_name", None)
        or getattr(user, "username", None)
        or "User"
    )
    requester_name = html_escape(str(requester).lstrip("@"))
    requester_id = getattr(user, "id", None)
    requester = (
        f"<a href='tg://user?id={requester_id}'>{requester_name}</a>"
        if requester_id
        else requester_name
    )
    display_title = html_escape(str(title or "Requested Movie").strip().title())
    language_label = html_escape(language_label)
    language_line = (
        f"<b>🧱 𝙻𝚊𝚗𝚐𝚞𝚊ɢᴇ </b><code>{language_label}</code>\n\n"
        if language_label
        else ""
    )
    bot_name = html_escape(
        str(getattr(bot_info, "first_name", None) or getattr(bot_info, "username", None) or "FlimfyBox")
    )
    bot_id = getattr(bot_info, "id", None)
    bot_mention = (
        f"<a href='tg://user?id={bot_id}'>⚡️{bot_name}</a>"
        if bot_id
        else f"⚡️{bot_name}"
    )
    return (
        f"<b>🏷 ᴛɪᴛʟᴇ : </b><code>{display_title}</code>\n"
        f"{language_line}"
        f"📝 ʀᴇǫᴜᴇsᴛᴇᴅ ʙʏ : {requester}\n"
        f"⚜️ ᴘᴏᴡᴇʀᴇᴅ ʙʏ : {bot_mention} 🔍\n\n"
        "Your Requested Files Are Here\n\n"
    )
    return (
        f"<b>🏷 ᴛɪᴛʟᴇ : </b><code>{display_title}</code>\n"
        f"🧱 𝙻𝚊𝚗𝚐𝚞𝚊𝚐𝚎 : <b><code>{language_label}</code></b>\n"
        f"📝 ʀᴇǫᴜᴇsᴛᴇᴅ ʙʏ : {requester}\n"
        f"⚜️ ᴘᴏᴡᴇʀᴇᴅ ʙʏ : {bot_mention} 🔍\n\n"
        "Your Requested Files Are Here\n\n"
    )


def _format_file_link_label(file_size, title, extra_info, quality, language=""):
    """Build consistent, pipe-separated file labels for Telegram links."""
    parts = [
        str(file_size or "Unknown Size").strip(),
        str(title or "Requested Movie").strip(),
    ]
    if language and str(language).strip():
        parts.append(str(language).strip())

    metadata = " ".join(
        value for value in (str(extra_info or ""), str(quality or ""))
        if value.strip()
    )
    episode_pattern = re.compile(
        r"(?i)\b(?:S\d{1,2}E\d{1,3}|S\d{1,2}|E\d{1,3}|EP\d{1,3}|"
        r"Season\s*\d+|Episode\s*\d+)\b"
    )
    episodes = []
    for match in episode_pattern.finditer(metadata):
        token = match.group(0).upper()
        combined = re.fullmatch(r"S(\d{1,2})E(\d{1,3})", token)
        if combined:
            tokens = (f"S{int(combined.group(1)):02}", f"E{int(combined.group(2)):02}")
        elif token.startswith("SEASON"):
            season = re.search(r"\d+", token)
            tokens = (f"S{int(season.group()):02}",) if season else ()
        elif token.startswith("EPISODE") or token.startswith("EP"):
            episode = re.search(r"\d+", token)
            tokens = (f"E{int(episode.group()):02}",) if episode else ()
        else:
            number = re.search(r"\d+", token)
            prefix = "S" if token.startswith("S") else "E"
            tokens = (f"{prefix}{int(number.group()):02}",) if number else ()
        for item in tokens:
            if item not in episodes:
                episodes.append(item)

    parts.extend(episodes)
    quality_text = episode_pattern.sub("", str(quality or ""))
    quality_text = re.sub(r"\s+", " ", quality_text).strip()
    resolution = re.search(
        r"(?i)\b(4K|2160p|1440p|1080p|720p|576p|480p|360p)\b", quality_text
    )
    if resolution:
        parts.append(resolution.group(1))
        source = quality_text[resolution.end():].strip(" -_|")
        if source:
            parts.append(source)
    elif quality_text:
        parts.append(quality_text)

    return " | ".join(part for part in parts if part)


async def process_movie_exact_match(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    movie_id: int,
    title: str,
    timing: Optional[dict] = None,
):
    delivery_start = time.perf_counter() if SEARCH_TIMING_ENABLED else None
    qualities, (category, poster_url) = await run_interactive(
        get_movie_delivery_data, movie_id
    )
    if timing is not None and delivery_start is not None:
        timing['delivery_data_ms'] = int((time.perf_counter() - delivery_start) * 1000)
    if not qualities:
        await update.message.reply_text("No files found!")
        return

    context.user_data['selected_movie_data'] = {
        'id': movie_id,
        'title': title,
        'category': category,
        'qualities': qualities
    }

    bot_info = context.bot
    if not bot_info.username:
        bot_info = await context.bot.get_me()
    bot_username = bot_info.username
    file_list_text = _format_requested_files_header(
        title,
        qualities,
        update.effective_user,
        bot_info,
    )
    
    for idx, file_data in enumerate(qualities[:10], start=1):
        quality = file_data[0]
        file_size = file_data[3] if len(file_data) > 3 else "Unknown Size"
        extra_info = file_data[5] if len(file_data) > 5 else ""
        real_idx = qualities.index(file_data)
        label = html_escape(
            _format_file_link_label(file_size, title, extra_info, quality)
        )
        file_list_text += f"<b>{idx}.</b> <b><a href='https://t.me/{bot_username}?start=file_{movie_id}_{real_idx}'>{label}</a></b>\n\n"

    limit = 10
    total_pages = (len(qualities) + limit - 1) // limit if qualities else 1
    context.user_data['active_filter'] = None
    
    current_files = qualities[:limit]
    keyboard_markup = create_quality_selection_keyboard(
        movie_id=movie_id, 
        view="main", 
        page=1, 
        total_pages=total_pages, 
        current_files=current_files
    )
    
    # File links are the result. Do not delay them for remote poster downloads,
    # Pillow processing or Telegram's media upload/fetch pipeline.
    response_start = time.perf_counter() if SEARCH_TIMING_ENABLED else None
    msg = await update.message.reply_text(
        file_list_text, reply_markup=keyboard_markup, parse_mode='HTML',
        disable_web_page_preview=True,
    )
    if timing is not None and response_start is not None:
        timing['telegram_response_ms'] = int((time.perf_counter() - response_start) * 1000)
    track_message_for_deletion(
        context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS
    )


async def send_search_progress(update: Update, context: ContextTypes.DEFAULT_TYPE, query: str = None):
    """Compatibility hook: search results are sent without a loading message."""
    return None


async def remove_search_progress(progress_message):
    if not progress_message:
        return
    try:
        await progress_message.delete()
    except Exception as exc:
        logger.debug(f"Search progress message could not be deleted: {exc}")


async def search_movies(update: Update, context: ContextTypes.DEFAULT_TYPE, query_text: str = None):
    """Search for movies in the database"""
    progress_message = None
    try:
        # Agar ye button click se aya hai (cancel/back)
        if update.callback_query:
            query = update.callback_query
            await query.answer()
            # Yahan hum kuch return nahi kar rahe, bas message bhej rahe hain
            return

        # Agar message text nahi hai
        if not update.message or not update.message.text:
            return 

        query = str(query_text if query_text is not None else update.message.text).strip()
        
        # Safety check
        if query in ['🔍 Search Movies', '📊 My Stats', '❓ Help']:
             return await main_menu_or_search(update, context)

        # 👇 NAYA FIX: Search query se Season/Episode tags hata do taaki main show mil jaye 👇
        import re
        clean_query = re.sub(r'(?i)\b(s\d{1,2}|season\s*\d+|ep\s?\d+|e\d{1,2})\b.*', '', query).strip()
        search_term = clean_query if (clean_query and len(clean_query) > 1) else query

        # Lightweight timing instrumentation for debug (disabled by default)
        times = {}
        if SEARCH_TIMING_ENABLED:
            times['handler_start'] = time.perf_counter()
            logger.info(
                'search_timing update_id=%s stage=handler_started',
                getattr(update, 'update_id', None) or '-',
            )

        progress_message = context.user_data.pop('_search_progress_message', None)
        if progress_message is None:
            progress_message = await send_search_progress(update, context, search_term)
        if SEARCH_TIMING_ENABLED:
            times['progress_sent'] = time.perf_counter()

        schedule_recommendation_event(
            user_id=update.effective_user.id if update.effective_user else None,
            event_type='pm_search',
            source='pm',
            metadata={'query': search_term[:200]},
        )

        # 1. Use the indexed similarity query (+ alias/fuzzy fallback) without
        # caching transient DB outages.
        if SEARCH_TIMING_ENABLED:
            times['before_first_db'] = time.perf_counter()
        short_prefix_query = len(_normalize_search_text(search_term)) < 3
        movies, db_error = await run_interactive(
            search_movies_catalog,
            search_term,
            limit=100,
            include_fuzzy=not short_prefix_query,
        )
        if SEARCH_TIMING_ENABLED:
            times['first_db'] = time.perf_counter()

        # 2. Not Found vs transient DB busy
        if not movies:
            if db_error:
                retry_msg = await update.message.reply_text(
                    "⏳ <b>Server abhi busy hai.</b> Kripya 2 second baad dobara search karein.",
                    parse_mode='HTML',
                )
                track_user_message_for_deletion(context, update.effective_chat.id, retry_msg)
                return

            # Google runs on the server (not through a WebView JSONP callback),
            # so a spelling such as "rechar" can be retried from Telegram too.
            suggestions = []
            if not short_prefix_query:
                if SEARCH_TIMING_ENABLED:
                    times['google_start'] = time.perf_counter()
                suggestions = await get_google_title_suggestions_with_timeout(
                    search_term, limit=3
                )
                if SEARCH_TIMING_ENABLED:
                    times['google_end'] = time.perf_counter()

            not_found_text = (
                "<b>━━━━ ❌ 𝗡𝗼𝘁 𝗙𝗼𝘂𝗻𝗱 ━━━━</b>\n\n"
                "✦ माफ़ करें, मुझे कोई मिलती-जुलती फ़िल्म नहीं मिली\n\n"
                "◈ <b><a href='https://www.google.com/'>𝗚𝗼𝗼𝗴𝗹𝗲</a></b> ☜ सर्च करें..!!\n\n"
                "◈ मूवी की स्पेलिंग गूगल पर सर्च करके, कॉपी करे, उसके बाद यहां टाइप करें।✔️\n\n"
                "◈ बस मूवी का नाम + वर्ष लिखें, उसके आगे पीछे कुछ भी ना लिखे..।♻️\n\n"
                "<b>⟐ 𝗘𝘅𝗮𝗺𝗽𝗹𝗲</b>\n\n"
                "╭──── सही है.!‼️ ────╮\n"
                "│\n"
                "│  𝑲𝒈𝒇 𝟐 ✔️  ❙  𝑲𝒈𝒇 𝟐 𝑴𝒐𝒗𝒊𝒆 ❌\n"
                "│  𝑨𝒔𝒖𝒓 𝑺𝟎𝟏 𝑬𝟎𝟑 ✔️  ❙  𝑨𝒔𝒖𝒓 𝑺𝒆𝒂𝒔𝒐𝒏𝟑 ❌\n"
                "│\n"
                "╰────────────────────╯\n\n"
                "👇 <b>सही स्पेलिंग ढूँढने और Request करने के लिए नीचे क्लिक करें:</b>"
            )

            # 🌐 NAYA JUGAD: Web App URL jisme user ki galat spelling (query) attach hogi
            safe_query = quote(query)
            web_app_url = f"{WEB_APP_URL}?req={safe_query}"

            keyboard_rows = []
            for title in suggestions:
                callback_title = quote(title[:35], safe='')
                # Telegram callback_data is capped at 64 bytes.
                if len(f"retrysearch_{callback_title}".encode('utf-8')) <= 64:
                    keyboard_rows.append([InlineKeyboardButton(f"🔎 Search: {title}", callback_data=f"retrysearch_{callback_title}")])
            # This lets a user request the typed title without opening the mini app.
            request_title = quote(query[:35], safe='')
            if len(f"request_prefill_{request_title}".encode('utf-8')) <= 64:
                keyboard_rows.append([InlineKeyboardButton("🙋 Request this title", callback_data=f"request_prefill_{request_title}")])
            keyboard_rows.extend([
                [InlineKeyboardButton("🌐 Open Request Portal", web_app=WebAppInfo(url=web_app_url))],
                [InlineKeyboardButton("📢 Update Channel: Join BackUp", url=UPDATE_CHANNEL_URL)]
            ])
            keyboard = InlineKeyboardMarkup(keyboard_rows)

            msg = await update.message.reply_text(
                text=not_found_text,
                reply_markup=keyboard,
                parse_mode='HTML',
                disable_web_page_preview=True
            )
            # Auto Delete Not Found Msg
            track_user_message_for_deletion(context, update.effective_chat.id, msg)
            return # <--- YAHAN SE MAIN_MENU HATA DIYA HAI

        # 3. Found
        chosen_movie = _select_single_search_result(query, movies)
        
        if chosen_movie:
            movie_id, title, url, file_id = chosen_movie[:4]
            schedule_recommendation_event(
                user_id=update.effective_user.id if update.effective_user else None,
                event_type='pm_exact_match',
                source='pm',
                movie_id=movie_id,
                metadata={'query': search_term[:200], 'title': title},
            )
            # Exact match par qualities menu dikhao
            if SEARCH_TIMING_ENABLED:
                times['exact_match_decision'] = time.perf_counter()
            await process_movie_exact_match(
                update, context, movie_id, title, timing=times
            )
            return

        context.user_data['search_results'] = movies
        context.user_data['search_query'] = query

        keyboard = create_movie_selection_keyboard(movies, page=0)
        if len(movies) >= 100:
            result_summary = (
                f"✦ Showing the first <b>100</b> matches for "
                f"'<b>{html_escape(query)}</b>'. "
                "Add more words to narrow your search."
            )
        else:
            result_summary = (
                f"✦ 𝗙𝗼𝘂𝗻𝗱 <b>{len(movies)}</b> results for "
                f"'<b>{html_escape(query)}</b>'"
            )
        
        msg = await update.message.reply_text(
            f"<b>━━━━━━ 🎬 𝗦𝗲𝗮𝗿𝗰𝗵 𝗥𝗲𝘀𝘂𝗹𝘁𝘀 ━━━━━━</b>\n\n"
            f"{result_summary}\n\n"
            f"👇 <b>𝗦𝗲𝗹𝗲𝗰𝘁 𝘆𝗼𝘂𝗿 𝗺𝗼𝘃𝗶𝗲 𝗯𝗲𝗹𝗼𝘄:</b>",
            reply_markup=keyboard,
            parse_mode='HTML'
        )
        
        track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        return # <--- YAHAN SE BHI MAIN_MENU HATA DIYA HAI

    except Exception as e:
        await remove_search_progress(progress_message)
        logger.exception(
            'search_failed update_id=%s type=%s',
            getattr(update, 'update_id', None) or '-',
            type(e).__name__,
        )
        try:
            if update.message:
                err_msg = await update.message.reply_text(
                    "⏳ Search temporarily unavailable. Kripya thodi der baad dobara try karein."
                )
                track_user_message_for_deletion(context, update.effective_chat.id, err_msg)
        except Exception:
            pass
        return
    finally:
        # The temporary loading GIF must never remain after the search finishes.
        await remove_search_progress(progress_message)
        # Optional: log per-stage timing when enabled
        try:
            if SEARCH_TIMING_ENABLED and 'times' in locals() and times.get('handler_start'):
                handler_start = times.get('handler_start')
                end = time.perf_counter()
                deltas = {}
                deltas['total_ms'] = int((end - handler_start) * 1000)
                if times.get('progress_sent'):
                    deltas['to_progress_ms'] = int((times.get('progress_sent') - handler_start) * 1000)
                if times.get('before_first_db') and times.get('first_db'):
                    deltas['first_db_ms'] = int((times.get('first_db') - times.get('before_first_db')) * 1000)
                if times.get('fuzzy_db_start') and times.get('fuzzy_db_end'):
                    deltas['fuzzy_db_ms'] = int((times.get('fuzzy_db_end') - times.get('fuzzy_db_start')) * 1000)
                if times.get('google_start') and times.get('google_end'):
                    deltas['google_ms'] = int((times.get('google_end') - times.get('google_start')) * 1000)
                if times.get('exact_match_decision'):
                    deltas['exact_match_decision_ms'] = int(
                        (times.get('exact_match_decision') - handler_start) * 1000
                    )
                timing_data = {
                    key: value for key, value in times.items()
                    if key in ('delivery_data_ms', 'poster_ms', 'telegram_response_ms')
                }
                deltas.update(timing_data)
                log_search_timing(
                    logger,
                    getattr(update, 'update_id', None),
                    deltas,
                )
        except Exception as e:
            logger.debug("Failed to log search timing type=%s", type(e).__name__)

async def request_movie(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle movie requests with duplicate detection, fuzzy matching and cooldowns"""
    try:
        user_message = (update.message.text or "").strip()
        user = update.effective_user

        if not user_message:
            await update.message.reply_text("कृपया मूवी का नाम भेजें।")
            return REQUESTING

        burst = user_burst_count(user.id, window_seconds=60)
        if burst >= MAX_REQUESTS_PER_MINUTE:
            msg = await update.message.reply_text(
                "🛑 तुम बहुत जल्दी-जल्दी requests भेज रहे हो। कुछ देर रोकें (कुछ मिनट) और फिर कोशिश करें।\n"
                "बार‑बार भेजने से फ़ायदा नहीं होगा।"
            )
            track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return REQUESTING

        intent = await analyze_intent(user_message)
        if not intent["is_request"]:
            msg = await update.message.reply_text("यह एक मूवी/सीरीज़ का नाम नहीं लग रहा है। कृपया सही नाम भेजें।")
            track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            return REQUESTING

        movie_title = intent["content_title"] or user_message

        similar = get_last_similar_request_for_user(user.id, movie_title, minutes_window=REQUEST_COOLDOWN_MINUTES)
        if similar:
            last_time = similar.get("requested_at")
            elapsed = datetime.now() - last_time
            minutes_passed = int(elapsed.total_seconds() / 60)
            minutes_left = max(0, REQUEST_COOLDOWN_MINUTES - minutes_passed)
            if minutes_left > 0:
                strict_text = (
                    "🛑 Ruk jao! Aapne ye request abhi bheji thi.\n\n"
                    "Baar‑baar request karne se movie jaldi nahi aayegi.\n\n"
                    f"Similar previous request: \"{similar.get('stored_title')}\" ({similar.get('score')}% match)\n"
                    f"Kripya {minutes_left} minute baad dobara koshish karein. 🙏"
                )
                msg = await update.message.reply_text(strict_text)
                track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
                return REQUESTING

        stored = await run_async(store_user_request,
            user.id,
            user.username,
            user.first_name,
            movie_title,
            update.effective_chat.id if update.effective_chat.type != "private" else None,
            update.message.message_id
        )
        if not stored:
            logger.error("Failed to store user request in DB.")
            await update.message.reply_text("Sorry, आपका request store नहीं हो पाया। बाद में कोशिश करें।")
            return REQUESTING

        group_info = update.effective_chat.title if update.effective_chat.type != "private" else None
        await send_admin_notification(
            context, user, movie_title, group_info, request_id=stored
        )

        msg = await update.message.reply_text(
            f"✅ Got it! Your request for '{movie_title}' has been sent. I'll let you know when it's available.",
            reply_markup=get_main_keyboard()
        )
        track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)

        return MAIN_MENU

    except Exception as e:
        logger.error(f"Error in request_movie: {e}")
        await update.message.reply_text("Sorry, an error occurred while processing your request.")
        return REQUESTING

async def request_movie_from_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Handle movie request after user sends movie name following button click"""
    try:
        user_message = (update.message.text or "").strip()
        
        # Check for Main Menu Buttons (Emergency Exit)
        menu_buttons = ['🔍 Search Movies', '🙋 Request Movie', '📊 My Stats', '❓ Help', '/start']
        if user_message in menu_buttons:
            if 'awaiting_request' in context.user_data:
                del context.user_data['awaiting_request']
            if 'pending_request' in context.user_data:
                del context.user_data['pending_request']
            return await main_menu(update, context)

        if not user_message:
            await update.message.reply_text("कृपया मूवी का नाम भेजें।")
            return REQUESTING_FROM_BUTTON

        # Store movie name
        context.user_data['pending_request'] = user_message
        
        confirm_keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📽️ Confirm 🎬", callback_data=f"confirm_request_{user_message[:40]}")]
        ])
        
        msg = await update.message.reply_text(
            f"✅ आपने '<b>{user_message}</b>' को रिक्वेस्ट करना चाहते हैं?\n\n"
            f"<b>💫 अब बस अपनी मूवी या वेब-सीरीज़ का मूल नाम भेजें और कन्फर्म बटन पर क्लिक करें!</b>\n\n"
            f"कृपया कन्फर्म बटन पर क्लिक करें 👇",
            reply_markup=confirm_keyboard,
            parse_mode='HTML'
        )
        track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        
        return MAIN_MENU

    except Exception as e:
        logger.error(f"Error in request_movie_from_button: {e}")
        return MAIN_MENU

def _load_webapp_request_sync(request_id: int):
    conn = get_db_connection()
    if not conn:
        return None, False
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(
            """
            SELECT user_id, first_name, movie_title, notified
            FROM user_requests
            WHERE id = %s
            """,
            (request_id,),
        )
        row = cur.fetchone()
        cur.close()
        return row, True
    except Exception as exc:
        logger.error("WebApp request load failed for request %s: %s", request_id, exc)
        return None, False
    finally:
        close_db_connection(conn)


def _mark_webapp_request_notified_sync(request_id: int):
    conn = get_db_connection()
    if not conn:
        return False
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE user_requests SET notified = TRUE WHERE id = %s AND notified IS NOT TRUE",
            (request_id,),
        )
        updated = cur.rowcount == 1
        conn.commit()
        cur.close()
        return updated
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.error("WebApp request mark-notified failed for request %s: %s", request_id, exc)
        return False
    finally:
        close_db_connection(conn)


async def handle_webapp_request_callback(query, action, request_id):
    """Notify the requester for one DB-backed WebApp request action."""
    if not query.from_user or query.from_user.id not in ADMIN_IDS:
        await query.answer("❌ Admin only!", show_alert=True)
        return

    request_row, db_ok = await run_interactive(_load_webapp_request_sync, request_id)
    if not db_ok:
        await query.answer("❌ Database connection failed. Please retry.", show_alert=True)
        return

    try:
        if not request_row:
            await query.answer("❌ Request not found.", show_alert=True)
            return

        requester_id, first_name, movie_title, notified = request_row
        if notified:
            await query.answer("ℹ️ This request was already notified.", show_alert=True)
            return
        if requester_id <= 0:
            await query.answer(
                "⚠️ This guest request has no Telegram identity; DM is unavailable.",
                show_alert=True,
            )
            return

        escaped_name = html_escape(first_name or "User")
        escaped_title = html_escape(movie_title or "your requested movie")
        if action == "reqA":
            user_message = (
                f"<b>━━━━━ 🎉 𝗡𝗲𝘄 𝗨𝗽𝗱𝗮𝘁𝗲 𝗙𝗼𝗿 𝗬𝗼𝘂! ━━━━━</b>\n\n"
                f"✦ Hey {escaped_name}!\n\n"
                f"◈ आपकी requested movie अब उपलब्ध है।\n\n"
                f"🎬 File: <b>{escaped_title}</b>\n\n"
                "इसे पाने के लिए अभी बॉट में मूवी का नाम टाइप करें और एन्जॉय करें! 😊\n\n"
                f"<b>━━━━━━━━━━━━━━━━━━━</b>\n◈ Regards, <b>@{html_escape(ADMIN_USERNAME)}</b>"
            )
            result_label = "✅ User Notified: Added"
        else:
            user_message = (
                f"<b>━━━━━ 😔 𝗨𝗽𝗱𝗮𝘁𝗲 𝗙𝗼𝗿 𝗬𝗼𝘂 ━━━━━</b>\n\n"
                f"✦ Hey {escaped_name}!\n\n"
                f"◈ आपकी requested movie (<b>{escaped_title}</b>) अभी हमें नहीं मिल पाई है।\n\n"
                "जैसे ही यह available होगी, हम आपको जरूर बताएंगे।\n\n"
                f"<b>━━━━━━━━━━━━━━━━━━━</b>\n◈ Regards, <b>@{html_escape(ADMIN_USERNAME)}</b>"
            )
            result_label = "❌ User Notified: Not Found"

        sent = await send_multi_bot_message(requester_id, user_message)
        if not sent:
            await query.answer(
                "❌ Telegram notification failed. Request remains retryable.",
                show_alert=True,
            )
            return

        updated = await run_interactive(_mark_webapp_request_notified_sync, request_id)
        if not updated:
            await query.answer(
                "⚠️ Message was sent, but request status could not be updated. Check before retrying.",
                show_alert=True,
            )
            return
        await query.answer("✅ Requester notified.")
        if query.message:
            await query.edit_message_text(
                f"{query.message.text}\n\n{result_label} 📩",
                parse_mode="HTML",
            )
    except Exception as exc:
        logger.error("WebApp request callback failed for request %s: %s", request_id, exc)
        await query.answer("❌ Could not process request. Please retry.", show_alert=True)


def _load_autopost_movie_sync(movie_id: int):
    conn = get_db_connection()
    if not conn:
        return [], None, False
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
        rows = cur.fetchall()
        cur.execute("""
            SELECT title, genre, language, poster_url, category, year, rating
            FROM movies WHERE id = %s
        """, (movie_id,))
        m_data = cur.fetchone()
        cur.close()
        return rows, m_data, True
    except Exception as e:
        logger.error(f"Error loading autopost movie {movie_id}: {e}")
        return [], None, False
    finally:
        close_db_connection(conn)


def _load_scan_movie_info_sync(movie_id: int):
    conn = get_db_connection()
    if not conn:
        return None, False
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("SELECT title, year, genre FROM movies WHERE id = %s", (movie_id,))
        res = cur.fetchone()
        cur.close()
        return res, True
    except Exception as e:
        logger.error(f"Error loading scan info for movie {movie_id}: {e}")
        return None, False
    finally:
        close_db_connection(conn)


def _clear_movie_files_sync(movie_id: int):
    conn = get_db_connection()
    if not conn:
        return 0, False
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM movie_files WHERE movie_id = %s", (movie_id,))
        deleted_count = cur.rowcount
        conn.commit()
        cur.close()
        return deleted_count, True
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.error(f"Delete Error: {e}")
        return 0, False
    finally:
        close_db_connection(conn)


def _cleanup_empty_movie_sync(movie_id: int):
    conn = get_db_connection()
    if not conn:
        return
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM movie_files WHERE movie_id = %s", (movie_id,))
        file_count = cur.fetchone()[0]
        if file_count == 0:
            cur.execute("DELETE FROM movies WHERE id = %s", (movie_id,))
            conn.commit()
        cur.close()
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.error(f"Cleanup error: {e}")
    finally:
        close_db_connection(conn)


def _lookup_movie_by_title_exact_sync(movie_title: str):
    conn = get_db_connection()
    if not conn:
        return None, False
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("SELECT id, url, file_id FROM movies WHERE title = %s LIMIT 1", (movie_title,))
        movie_data = cur.fetchone()
        cur.close()
        return movie_data, True
    except Exception as e:
        logger.error(f"Error looking up movie '{movie_title}': {e}")
        return None, False
    finally:
        close_db_connection(conn)


def _delete_user_request_sync(user_id: int, movie_title: str):
    conn = get_db_connection()
    if not conn:
        return False
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM user_requests WHERE user_id = %s AND movie_title = %s", (user_id, movie_title))
        conn.commit()
        cur.close()
        return True
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.error(f"Error deleting user request: {e}")
        return False
    finally:
        close_db_connection(conn)


def _lookup_movie_for_download_sync(movie_title: str):
    conn = get_db_connection()
    if not conn:
        return None, False
    try:
        cur = conn.cursor()
        cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute("SELECT id, title, url, file_id FROM movies WHERE title ILIKE %s LIMIT 1", (f'%{movie_title}%',))
        movie = cur.fetchone()
        cur.close()
        return movie, True
    except Exception as e:
        logger.error(f"Error looking up download shortcut '{movie_title}': {e}")
        return None, False
    finally:
        close_db_connection(conn)


async def button_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    user_id = query.from_user.id
    chat_id = query.message.chat.id
    data = query.data

    webapp_request_match = re.fullmatch(r"req([AN])_(\d+)", data or "")
    if webapp_request_match:
        action = "reqA" if webapp_request_match.group(1) == "A" else "reqN"
        await handle_webapp_request_callback(
            query, action, int(webapp_request_match.group(2))
        )
        return

    # Server-side spelling suggestions shown after a failed Telegram search.
    # Re-run the normal DB fuzzy search with the suggested, corrected title.
    if data.startswith("retrysearch_"):
        await query.answer()
        suggested_title = unquote(data[len("retrysearch_"):]).strip()
        if not suggested_title:
            return
        movies, db_error = await run_interactive(
            search_movies_catalog, suggested_title, limit=100, include_fuzzy=True
        )
        if not movies:
            if db_error:
                await query.edit_message_text(
                    "⏳ <b>Server thoda busy hai.</b>\n\n"
                    f"Kripya kuch seconds baad <b>{html_escape(suggested_title)}</b> dobara search karein.",
                    parse_mode='HTML',
                    disable_web_page_preview=True,
                )
                return
            request_title = quote(suggested_title[:35], safe='')
            keyboard_rows = []
            if len(f"request_prefill_{request_title}".encode('utf-8')) <= 64:
                keyboard_rows.append([
                    InlineKeyboardButton(
                        "🙋 Request this title",
                        callback_data=f"request_prefill_{request_title}",
                    )
                ])
            keyboard_rows.append([
                InlineKeyboardButton("🌐 Open Request Portal", web_app=WebAppInfo(url=WEB_APP_URL))
            ])
            await query.edit_message_text(
                f"❌ <b>{html_escape(suggested_title)}</b> अभी database में available नहीं है।\n\n"
                "आप चाहें तो इसी title को request कर सकते हैं:",
                reply_markup=InlineKeyboardMarkup(keyboard_rows),
                parse_mode='HTML',
                disable_web_page_preview=True,
            )
            return

        # A correction button (for example "Dhurandhar") is already the
        # user's final choice.  When it resolves to one exact local title,
        # open that title's files immediately instead of making the user click
        # the same title a second time in a selection list.
        chosen_movie = _select_single_search_result(suggested_title, movies)
        if chosen_movie:
            movie_id, title, url, file_id = chosen_movie[:4]
            try:
                await query.edit_message_text(
                    f"🔎 <b>{title}</b> मिल गई — नीचे files चुनें 👇",
                    parse_mode='HTML'
                )
            except Exception:
                pass
            await send_movie_to_user(update, context, movie_id, title, url, file_id)
            return

        context.user_data['search_results'] = movies
        context.user_data['search_query'] = suggested_title
        result_summary = (
            f"✦ Showing the first <b>100</b> matches for '<b>{html_escape(suggested_title)}</b>'. "
            "Add more words to narrow your search."
            if len(movies) >= 100 else
            f"✦ Found <b>{len(movies)}</b> results for '<b>{html_escape(suggested_title)}</b>'"
        )
        await query.edit_message_text(
            f"<b>━━━━━━ 🎬 𝗦𝗲𝗮𝗿𝗰𝗵 𝗥𝗲𝘀𝘂𝗹𝘁𝘀 ━━━━━━</b>\n\n"
            f"{result_summary}\n\n"
            "👇 <b>Select your movie below:</b>",
            reply_markup=create_movie_selection_keyboard(movies, page=0),
            parse_mode='HTML'
        )
        return

    # ✅ IMPROVED: Group Authorization Check using callback_data embedded user_id
    # Agar callback_data me _u{user_id} suffix hai, to check karo ki click karne wala wahi user hai
    if chat_id < 0 and "_u" in data:
        # Extract requester user_id from callback_data (e.g., movie_123_u987654321)
        try:
            u_part = data.split("_u")[-1]  # "987654321"
            original_user_id = int(u_part)
            if user_id != original_user_id:
                user_name = query.from_user.first_name
                alert_text = (
                    f"✋ 𝗛𝗲𝗹𝗹𝗼 {user_name}!\n\n"
                    f"🚫 𝗧𝗵𝗶𝘀 𝗶𝘀 𝗡𝗢𝗧 𝘆𝗼𝘂𝗿 𝗺𝗼𝘃𝗶𝗲 𝗿𝗲𝗾𝘂𝗲𝘀𝘁.\n"
                    f"🔍 𝗣𝗹𝗲𝗮𝘀𝗲 𝗿𝗲𝗾𝘂𝗲𝘀𝘁 𝘆𝗼𝘂𝗿'𝘀...\n\n"
                    f"👍 𝗢𝗞"
                )
                await query.answer(alert_text, show_alert=True)
                return
        except (ValueError, IndexError):
            pass  # Agar parsing fail ho to ignore karo


    # ✅ NAYA: Video wala Pages Button Popup
    if data == "ignore":
        await query.answer("THIS IS PAGES BUTTON 🔴", show_alert=False)
        return

    if data.startswith("fl_") or data.startswith("v_"):
        parts = query.data.split('_')
        view_type = parts[1] if parts[0] == "v" else "main" 
        
        # ✅ NAYA: Video wale cool popups!
        if view_type in ["lang", "qual", "seas"]:
             await query.answer("Select a filter below 👇", show_alert=False)

    # ==================== NAYA: SINGLE FILE SEND ====================
    if data.startswith("send_single_"):
        # Telegram File IDs mein underscores (_) ho sakte hain, isliye safai se nikalenge
        parts = data.split('_')
        movie_id = int(parts[-1]) # Aakhri hissa hamesha movie_id hota hai
        file_id_to_send = data.replace("send_single_", "").replace(f"_{movie_id}", "")
        
        # Memory se movie ka naam nikal lo
        movie_data = context.user_data.get('selected_movie_data')
        if not movie_data or movie_data.get('id') != movie_id:
            movie_data = await run_interactive(load_movie_selection_data, movie_id)
        title = movie_data['title'] if movie_data else "Requested Movie"

        try:
            # 🚀 NAYA: Ab simple text ki jagah tera Premium function use hoga!
            await send_movie_to_user(
                update=update, 
                context=context, 
                movie_id=movie_id, 
                title=title, 
                url=None, 
                file_id=file_id_to_send, 
                send_warning=True  # Single file click → ek baar GIF bhejna zaroori hai
            )
        except Exception as e:
            await query.answer("❌ Error sending file.", show_alert=True)
            logger.error(f"Single file send error: {e}")
        return

    elif data.startswith("back_to_seasons_"):
        movie_id = int(data.split('_')[3])
        context.user_data.pop('active_filter', None)
        context.user_data.pop('selected_season', None)
        movie_data = context.user_data.get('selected_movie_data')
        if not movie_data or movie_data.get('id') != movie_id:
            movie_data = await run_interactive(load_movie_selection_data, movie_id)
            if movie_data:
                context.user_data['selected_movie_data'] = movie_data
        if not movie_data:
            await query.answer("❌ Movie data is no longer available.", show_alert=True)
            return
        title = movie_data['title']
        qualities = movie_data['qualities']
        seasons = set()
        for f in qualities:
            extra = f[5] if len(f) > 5 else ""
            if extra:
                s_name = extract_season_name(extra)
                if s_name != "Extra Files": seasons.add(s_name)
        
        keyboard = []
        keyboard.append([InlineKeyboardButton("🎬 Movie", callback_data=f"showseason_{movie_id}_Extra Files")])
        for s in sorted(list(seasons)):
            keyboard.append([InlineKeyboardButton(f"📁 {s}", callback_data=f"showseason_{movie_id}_{s}")])
        keyboard.append([InlineKeyboardButton("❌ Cancel", callback_data="cancel_selection")])
        
        await query.edit_message_text(f"📺 **{title}**\n\n👇 **Select Option:**", reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        return

    
    
    # === START MENU BUTTONS LOGIC ===
    if data.startswith("start_"):
        if data == "start_search":
            await query.answer('Send a movie or series title in this chat.')
            back_btn = InlineKeyboardMarkup([[InlineKeyboardButton('🔙 Back to menu', callback_data='start_back')]])
            await _edit_start_menu_panel(
                query, context,
                '<b>Search FlimfyBox</b>\n\n'
                'Type a movie or series name in this chat, or use '
                '<code>/search Reacher</code>. Add a year when titles share a name.',
                back_btn,
            )
            return

        if data == "start_help":
            await query.answer()
            back_btn = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to menu", callback_data="start_back")]])
            await _edit_start_menu_panel(query, context, build_premium_help_message(), back_btn)
            return

        elif data == "start_about":
            await query.answer()
            bot_info = context.bot
            if not getattr(bot_info, 'first_name', None):
                bot_info = await context.bot.get_me()
            bot_name = html_escape(str(bot_info.first_name or 'FlimfyBox'))
            text = (
                f"<b>About {bot_name}</b>\n\n"
                "FlimfyBox helps you find titles in the catalogue, compare listed versions, "
                "and open richer details in the Mini App.\n\n"
                f"Support: @{html_escape(str(ADMIN_USERNAME).lstrip('@'))}"
            )
            back_btn = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to menu", callback_data="start_back")]])
            await _edit_start_menu_panel(query, context, text, back_btn)
            return
            
        elif data == "start_donate":
            await query.answer()
            user = update.effective_user
            upi_id = _configured_donation_upi()
            if not upi_id:
                back_btn = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to menu", callback_data="start_back")]])
                await _edit_start_menu_panel(
                    query, context,
                    '<b>Support FlimfyBox</b>\n\nPayment support is not configured right now.',
                    back_btn,
                )
                return
            try:
                amount = max(1, int(os.environ.get('DONATION_AMOUNT_INR', '10')))
            except (TypeError, ValueError):
                amount = 10
            
            try:
                import qrcode
                from io import BytesIO
                
                note = f"TG-{user.id}"
                upi_url = (
                    f"upi://pay?pa={quote(upi_id, safe='')}"
                    f"&pn={quote('FlimfyBox Support', safe='')}"
                    f"&am={amount}&tn={quote(note, safe='')}&cu=INR"
                )
                
                qr = qrcode.QRCode(version=1, box_size=10, border=4)
                qr.add_data(upi_url)
                qr.make(fit=True)
                img = qr.make_image(fill_color="black", back_color="white")
                bio = BytesIO()
                img.save(bio, format='PNG')
                bio.seek(0)
                
                text = (
                    f"💎 <b>VIP DONATION - ₹{amount}</b>\n\n"
                    f"📱 <b>Scan QR Code</b> from any UPI app (GPay/PhonePe/Paytm)\n"
                    f"💳 <b>UPI ID:</b> <code>{upi_id}</code>\n\n"
                    f"✅ Payment ke baad:\n"
                    f"1️⃣ <b>Screenshot</b> bhejo yahan\n"
                    f"2️⃣ Phir <b>UTR Number</b> type karke bhejo\n\n"
                    f"📸 <i>Intezaar hai aapke screenshot ka...</i>"
                )
                
                # Bot ko batana ki user ab screenshot bhejega
                context.user_data['payment_step'] = 'screenshot'
                
                # Purana menu delete karke QR bhejna. The callback can arrive
                # after Telegram has already removed the old menu.
                try:
                    await query.message.delete()
                except TelegramError as exc:
                    logger.info(f"Start menu was already unavailable: {exc}")
                donation_msg = await context.bot.send_photo(
                    chat_id=query.message.chat_id,
                    photo=bio,
                    caption=text,
                    parse_mode='HTML',
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="start_back")]])
                )
                track_user_message_for_deletion(context, chat_id, donation_msg)
            except Exception as e:
                logger.warning('Donation QR could not be generated (%s)', type(e).__name__)
                text = (
                    f"<b>FlimfyBox support · ₹{amount}</b>\n\n"
                    f"UPI ID: <code>{html_escape(upi_id)}</code>"
                )
                back_btn = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to menu", callback_data="start_back")]])
                try:
                    await query.edit_message_caption(caption=text, parse_mode='HTML', reply_markup=back_btn)
                except TelegramError:
                    await context.bot.send_message(chat_id=chat_id, text=text, parse_mode='HTML', reply_markup=back_btn)
            return

    if data == "start_back":
        await query.answer()
        chat_id = query.message.chat_id
        try:
            await query.message.delete()
        except TelegramError as error:
            logger.info('Welcome panel was already removed (%s)', type(error).__name__)
        await _send_premium_start_menu(context, chat_id, update.effective_user)
        return
        
    # =======================================================
    # 🖼️ NEW: ASK POSTER LOGIC (Semi-Auto Post)
    # =======================================================
    if data.startswith("askposter_"):
        if update.effective_user.id not in ADMIN_IDS:
            await query.answer("❌ Admin only!", show_alert=True)
            return

        movie_id = int(data.split("_")[1])
        
        # Bot ko yaad dilao ki ab agli photo is movie ke liye aayegi
        context.user_data['waiting_for_poster'] = movie_id
        
        await query.answer()
        await query.message.reply_text(
            "🖼️ **Please send the Landscape Poster (Image) for this movie now.**\n\n"
            "*(सिर्फ़ फोटो भेजें, कोई कैप्शन लिखने की ज़रूरत नहीं है)*",
            parse_mode='Markdown'
        )
        return
        
    # Iske niche aapke baki ke callback conditions waise hi rahenge (autopost_, cancel_genre aadi...)
    
    # =======================================================
    # 🤖 NEW: AUTO POST LOGIC (Premium Cinematic & Random Styles)
    # =======================================================
    if query.data.startswith("autopost_"):
        await query.answer("⏳ Premium Post Generate ho rahi hai...")
        movie_id = int(query.data.split("_")[1])
        
        # --- 1. DATABASE SE DATA NIKALNA (off event loop) ---
        rows, m_data, db_ok = await run_interactive(_load_autopost_movie_sync, movie_id)
        if not db_ok:
            await query.edit_message_text("⏳ Database busy hai, thodi der baad dobara try karein.")
            return
        if not m_data:
            await query.edit_message_text("❌ Error: Movie DB mein nahi mili!")
            return

        # क्वालिटी फॉर्मेटिंग
        res_list = []
        for r in rows:
            if r and r[0]:
                match = re.search(r'(\d{3,4}p)', str(r[0]))
                if match: res_list.append(match.group(1))
        res_list = sorted(list(set(res_list)), key=lambda x: int(x.replace('p','')), reverse=True)
        dynamic_res = " | ".join(res_list) if res_list else "1080p | 720p | 480p"

        m_title = m_data[0] if m_data[0] else "Unknown Movie"
        m_genre = m_data[1] if m_data[1] else "Action, Drama"
        m_lang = m_data[2] if m_data[2] else "Hindi + English"
        m_poster = m_data[3] if len(m_data) > 3 and m_data[3] else None
        m_category = m_data[4] if len(m_data) > 4 and m_data[4] else ""
        m_year = m_data[5] if len(m_data) > 5 and m_data[5] else "N/A"
        m_rating = m_data[6] if len(m_data) > 6 and m_data[6] else "N/A"

        # --- 2. POSTER PROCESSING (Cinematic Square Effect) ---
        # 🚀 NAYA FIX: Pehle TMDB ka link uthao. Agar TMDB poster nahi hai, tabhi Thumbnail use karo.
        raw_photo = m_poster if (m_poster and m_poster != 'N/A' and m_poster.startswith('http')) else None
        
        if not raw_photo:
            thumb_id = context.bot_data.get(f"auto_thumb_{movie_id}")
            if isinstance(thumb_id, str) and not thumb_id.startswith("http"):
                try:
                    tg_file = await context.bot.get_file(thumb_id)
                    raw_photo = bytes(await tg_file.download_as_bytearray())
                except Exception as e:
                    logger.error(f"Autopost thumb download error: {e}")
                    raw_photo = None
        
        # Yahan hum naya blurred poster banayenge
        if raw_photo:
            photo_to_send = await make_landscape_poster(raw_photo)
        else:
            # Default poster agar kuch na mile
            photo_to_send = "https://i.imgur.com/6XK4F6K.png"

        # --- 3. CINEMA MINIMAL POST TEMPLATE (Option 1) ---
        channel_caption = build_cinema_channel_caption(
            title=m_title,
            year=m_year,
            genre=m_genre,
            language=m_lang,
            resolutions=res_list or dynamic_res,
            rating=m_rating,
            icon="🔞" if "adult" in str(m_category or "").lower() else "🎬",
        )

        # --- 4. SECURE LINK & BUTTONS ---
        secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
        channel_link = os.environ.get('FILMFYBOX_CHANNEL_URL', 'https://t.me/your_channel')

        post_keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
            [InlineKeyboardButton("Join Channel", url=channel_link)]
        ])

        # --- 5. BROADCASTING TO CHANNELS ---
        target_channels, is_anime_target = _resolve_post_target_channels(
            category=m_category,
            genre=m_genre,
            language=m_lang,
        )

        if not target_channels:
            missing_env = "ANIME_CHANNEL_ID" if is_anime_target else "BROADCAST_CHANNELS"
            await query.edit_message_text(f"{query.message.text}\n\n❌ Error: No {missing_env} found in env.")
            return

        # 👇 PER-CHANNEL DUPLICATE CHECK — 7 din me same target channel me post hui ho to skip
        if is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
            await query.edit_message_text(f"⏭️ **{m_title}** pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.", parse_mode='Markdown')
            return

        sent_count = 0
        last_error = ""
        telegram_photo_id = None 
        post_content_type = "anime" if is_anime_target else ("series" if "series" in str(m_category or "").lower() else "movies")

        for chat_id_str in target_channels:
            try:
                chat_id = int(chat_id_str)
                
                # Fast posting ke liye Telegram File ID use karo
                if telegram_photo_id:
                    sent_msg = await context.bot.send_photo(
                        chat_id=chat_id,
                        photo=telegram_photo_id,
                        caption=channel_caption,
                        parse_mode='HTML',
                        reply_markup=post_keyboard
                    )
                else:
                    # BytesIO pointer ko start par reset karna zaroori hai
                    if hasattr(photo_to_send, 'seek'):
                        photo_to_send.seek(0)
                        
                    sent_msg = await context.bot.send_photo(
                        chat_id=chat_id,
                        photo=photo_to_send,
                        caption=channel_caption,
                        parse_mode='HTML',
                        reply_markup=post_keyboard
                    )
                    # Agle channel ke liye File ID save kar lo
                    if sent_msg and sent_msg.photo:
                        telegram_photo_id = sent_msg.photo[-1].file_id

                # DB mein save karne wala tera purana logic
                if sent_msg:
                    try:
                        save_post_to_db(movie_id, chat_id, sent_msg.message_id, "bot3", channel_caption, telegram_photo_id, "photo", post_keyboard.to_dict(), None, post_content_type)
                    except Exception as db_err:
                        logger.error(f"Save to DB Error: {db_err}")
                        
                sent_count += 1
                await asyncio.sleep(1) # Flood se bachne ke liye chhota delay
                
            except Exception as e:
                logger.error(f"Auto-post failed for {chat_id_str}: {e}")
                last_error = str(e)

        # --- 6. SUCCESS MESSAGE ---
        target_label = "Anime Channel" if is_anime_target else f"{sent_count} channels"
        if sent_count > 0:
            result_msg = f"✅ <b>Auto-Posted (Cinema Minimal) to {target_label}!</b>"
        else:
            result_msg = f"❌ <b>Auto-Post failed for {target_label}!</b>"
        if sent_count == 0 and last_error: 
            result_msg += f"\n❌ <b>Failed Reason:</b> <code>{html_escape(last_error)}</code>"

        await query.edit_message_text(result_msg, parse_mode='HTML')
        
        # Memory saaf karo
        context.bot_data.pop(f"auto_thumb_{movie_id}", None)
        return
    
    # === NEW: GENRE CALLBACK HANDLER ===
    if data.startswith(("genre_", "cancel_genre")):
        await handle_genre_selection(update, context)
        return
    
    # === SEND ALL FILES LOGIC (CURRENT PAGE ONLY) ===
    if query.data.startswith("sendall_"):
        parts = query.data.split("_")
        movie_id = int(parts[1])
        # Page number callback data se lo, nahi mila toh 1 assume karo
        current_page = int(parts[2]) if len(parts) > 2 else 1
        chat_id = update.effective_chat.id

        # Send All must always be delivered in PM. A group callback cannot
        # reliably tell whether this user has started or blocked the bot
        # without attempting a private Telegram action, so hand the request
        # to /start first. The deep-link handler then delivers the page only
        # after Telegram has accepted the user's PM update.
        if update.effective_chat.type in ("group", "supergroup"):
            bot_username = context.bot.username
            if not bot_username:
                bot_username = (await context.bot.get_me()).username
            if bot_username:
                start_url = (
                    f"https://t.me/{bot_username}"
                    f"?start=sendall_{movie_id}_{current_page}"
                )
                await query.answer(url=start_url)
            else:
                await query.answer(
                    "⚠️ Please START the bot in PM first to receive files!",
                    show_alert=True,
                )
            return

        # ✅ FAST FETCH: Single DB checkout off event loop (metadata + qualities together)
        res, qualities = await run_interactive(_load_movie_page_delivery_sync, movie_id)
        if res is None:
            await query.answer("⏳ Database busy hai, please retry.", show_alert=True)
            return

        if res:
            title, db_genre, db_year, db_lang, db_seasons = res
            pre_fetched_meta = {'genre': db_genre, 'year': db_year, 'language': db_lang, 'seasons_data': db_seasons}
        else:
            title = "Movie"
            pre_fetched_meta = {}
        
        # NAYA: Filter apply karo taaki Send All sirf filter ki hui files bheje
        active_filter = context.user_data.get('active_filter')
        if active_filter:
            f_type = active_filter['type']
            f_val = active_filter['value'].lower()
            temp_list = []
            for q in qualities:
                q_name = str(q[0]).lower()
                lang_name = str(q[4]).lower() if len(q) > 4 else ""
                extra = str(q[5]).lower() if len(q) > 5 else ""
                if f_type == "lang" and f_val in lang_name: temp_list.append(q)
                elif f_type == "qual" and f_val in q_name: temp_list.append(q)
                elif f_type == "seas" and f_val in extract_season_name(extra).lower(): temp_list.append(q)
            qualities = temp_list

        if not qualities:
            await query.answer("❌ No files found!", show_alert=True)
            return

        # 🚀 CURRENT PAGE KI FILES NIKALO (limit = 10 per page)
        limit = 10
        start_idx = (current_page - 1) * limit
        end_idx = start_idx + limit
        page_files = qualities[start_idx:end_idx]

        if not page_files:
            await query.answer("❌ Is page par koi file nahi hai!", show_alert=True)
            return

        context.user_data['sendall_page'] = current_page
        await query.answer(f"🚀 Sending {len(page_files)} files (Page {current_page})...")
        status_msg = await query.message.reply_text(f"🚀 **Sending {len(page_files)} files (Page {current_page})...**", parse_mode='Markdown')
        
        # 1. LOOP: SIRF CURRENT PAGE KI FILES BHEJO
        # ⚡ SPEED FIX: extra_info bhi pre_fetched_meta mein pass karo + sleep kam kiya
        count = 0
        for file_data in page_files:
            url = file_data[1]
            file_id = file_data[2]
            
            # Har file ka extra_info directly qualities tuple se nikal lo (DB call nahi lagegi)
            file_extra_info = str(file_data[5]).strip() if len(file_data) > 5 and file_data[5] else ""
            file_meta = dict(pre_fetched_meta)  # Copy banao taaki original change na ho
            file_meta['extra_info'] = file_extra_info  # Ye pass karo taaki send_movie_to_user DB na hit kare
            
            try:
                await send_movie_to_user(
                    update, context, movie_id, title, url, file_id, 
                    send_warning=False,
                    pre_fetched_meta=file_meta,
                    suppress_delete_notice=True,
                )
                await asyncio.sleep(0.3)  # ⚡ 1.2s → 0.3s (safe_send mein flood protection already hai)
                count += 1
            except Exception as e:
                logger.error(f"Send All Error: {e}")

        # Send auto-delete notice only once after all files are delivered
        if count > 0:
            try:
                warn_text_msg = await context.bot.send_message(
                    chat_id=chat_id,
                    text=(
                        "⚠️ <b>𝗔𝘂𝘁𝗼-𝗗𝗲𝗹𝗲𝘁𝗲 𝗡𝗼𝘁𝗶𝗰𝗲</b>\n\n"
                        "◈ ऊपर भेजी गयी file <b>2 minutes</b> बाद auto-delete हो जाएगी।\n"
                        "◈ कृपया file को <b>forward/save</b> कर लें। 🔄"
                    ),
                    parse_mode='HTML'
                )
                track_message_for_deletion(
                    context, chat_id, warn_text_msg.message_id, USER_FILE_DELETE_SECONDS,
                )
            except:
                pass

        await status_msg.edit_text(f"✅ **Sent {count}/{len(page_files)} Files (Page {current_page})!**", parse_mode='Markdown')
        track_message_for_deletion(context, chat_id, status_msg.message_id, USER_TEXT_DELETE_SECONDS)
        return
    
    # === NEW: SCAN INFO POPUP ===
    if data.startswith("scan_"):
        m_id = int(data.split("_")[1])
        
        res, db_ok = await run_interactive(_load_scan_movie_info_sync, m_id)
        if not db_ok:
            await query.answer("⏳ Database busy hai, please retry.", show_alert=True)
            return

        if res:
            title, year, genre = res
            # Ye wo text hai jo Popup mein dikhega
            popup_text = (
                f"📂 File Info:\n"
                f"🎬 Movie: {title}\n"
                f"📅 Year: {year}\n"
                f"🎭 Genre: {genre}\n"
                f"🔊 Audio: Hindi, English (Dual)\n" # Ise DB se dynamic bana sakte ho
                f"📝 Subs: English, Hindi"
            )
            # show_alert=True ka matlab hai Screen par bada popup aayega!
            await query.answer(popup_text, show_alert=True)
        else:
            await query.answer("❌ Info not found", show_alert=True)
        return
    
    # ===================================
    
    # 👇👇👇 YE NAYA CODE ADD KARO 👇👇👇
    if query.data.startswith("clearfiles_"):
        if update.effective_user.id not in ADMIN_IDS:
            await query.answer("❌ Sirf Admin ke liye!", show_alert=True)
            return

        movie_id = int(query.data.split("_")[1])
        deleted_count, db_ok = await run_interactive(_clear_movie_files_sync, movie_id)
        if db_ok:
            # 👇 NAYA: BATCH_SESSION ke counter ko bhi zero (0) kar do
            if BATCH_SESSION.get('movie_id') == movie_id:
                BATCH_SESSION['file_count'] = 0

            await query.answer(f"✅ {deleted_count} purani files delete ho gayi!", show_alert=True)
            await query.edit_message_text(
                f"🗑️ **Deleted {deleted_count} old files.**\n\n"
                f"✅ **Clean Slate!** Ab nayi files upload karo.",
                parse_mode='Markdown'
            )
        else:
            await query.answer("❌ Error deleting files", show_alert=True)
        return
    
    
    # === CANCEL BATCH LOGIC ===
    if query.data == "cancel_batch":
        if update.effective_user.id not in ADMIN_IDS:
            await query.answer("❌ Sirf Admin ke liye!", show_alert=True)
            return

        await _cancel_active_batches(update.effective_user.id)

        await query.answer("🛑 Batch Stopped & Cleaned!", show_alert=True)
        await query.edit_message_text(
            "❌ **Batch Cancelled & Junk Data Removed.**\n\n"
            "Aap ab `/superbatch` ya manually `/batch Sahi Movie Name, 2024` start kar sakte ho.",
            parse_mode='Markdown'
        )
        return
        
    # === CANCEL 18+ BATCH LOGIC ===
    if query.data == "cancel_batch18":
        if update.effective_user.id not in ADMIN_IDS:
            await query.answer("❌ Sirf Admin ke liye!", show_alert=True)
            return

        active_batch_id = BATCH_18_SESSION.get('batch_id')
        active_status = BATCH_18_SESSION.get('status')
        if active_status == 'processing':
            BATCH_18_SESSION['cancel_requested'] = True
            await query.answer("🛑 Stopping after current title...", show_alert=True)
            try:
                await query.edit_message_text(
                    "🛑 <b>18+ Batch stop requested.</b>\n"
                    "Current title complete hote hi pipeline safely ruk jayegi.",
                    parse_mode='HTML'
                )
            except Exception:
                pass
            return

        if active_batch_id:
            try:
                await run_async(_batch18_db_update_job, active_batch_id, status='cancelled', completed_at='now')
            except Exception as exc:
                logger.warning("Batch18 cancel checkpoint update skipped: %s", exc)

        _reset_batch18_session()

        await query.answer("🛑 18+ Batch Cancelled!", show_alert=True)
        try:
            await query.edit_message_text(
                "🛑 <b>18+ Batch Cancelled.</b>\n\n"
                "Naya 18+ batch start karne ke liye <code>/batch18</code> chalayein.",
                parse_mode='HTML'
            )
        except Exception:
            pass
        return
    
    # === 1. VERIFY BUTTON LOGIC (UPDATED) ===
    if data == "verify":
        await query.answer("🔍 Checking membership...", show_alert=False) # Alert False rakha taki user disturb na ho
        
        # Force Fresh Check
        check = await is_user_member(context, user_id, force_fresh=True)
        
        if check['is_member']:
            # ✅ SCENARIO 1: Agar koi Deep Link pending tha (e.g. start=movie_123)
            if 'pending_start_args' in context.user_data:
                saved_args = context.user_data.pop('pending_start_args')
                
                # "Verified" wala msg delete kar do taaki clean lage
                try: await query.message.delete()
                except: pass
                
                # Start function ko manually call karo saved args ke saath
                context.args = saved_args
                await start(update, context)
                return

            # ✅ SCENARIO 2: Agar koi Text Search pending tha (e.g. "Kalki")
            elif 'pending_search_query' in context.user_data:
                saved_query = context.user_data.pop('pending_search_query')
                
                # "Verified" wala msg delete kar do
                try: await query.message.delete()
                except: pass
                
                # Search Movies ko call karne ke liye update object ko modify karein
                # Hum current query message ko use karenge par text replace kar denge
                update.message = query.message 
                update.message.text = saved_query
                
                # User ko feedback do ki search shuru ho gaya
                await search_movies(update, context)
                return

            # ✅ SCENARIO 3: Agar koi pending request nahi thi (Normal Verify)
            else:
                await query.edit_message_text(
                    "✅ **Verified Successfully!**\n\n"
                    "You can now use the bot! 🎬\n"
                    "Click /start or search any movie.",
                    parse_mode='Markdown'
                )
                track_message_for_deletion(context, chat_id, query.message.message_id, USER_TEXT_DELETE_SECONDS)
        else:
            # Agar abhi bhi join nahi kiya
            try:
                await query.edit_message_text(
                    get_join_message(check['channel'], check['group']),
                    reply_markup=get_join_keyboard(),
                    parse_mode='Markdown'
                )
            except telegram.error.BadRequest:
                await query.answer("❌ You haven't joined yet!", show_alert=True)
        return
    # ==============================

    # === 2. OTHER BUTTONS PROTECTION (Optional but Recommended) ===
    # Agar user 'download', 'movie', 'request' dabaye to bhi check karo
    if data.startswith(("movie_", "download_", "quality_", "request_")):
        check = await is_user_member(context, user_id) # Cache use karega
        if not check['is_member']:
            await query.answer("❌ Please join channels first!", show_alert=True)
            await query.edit_message_text(
                get_join_message(check['channel'], check['group']),
                reply_markup=get_join_keyboard(),
                parse_mode='Markdown'
            )
            return
    # ==============================================================

    try:
        # ==================== MOVIE SELECTION ====================
        if query.data.startswith("movie_"):
            # Strip _u{user_id} suffix if present (group buttons)
            movie_data_part = re.sub(r'_u\d+$', '', query.data)
            movie_id = int(movie_data_part.replace("movie_", ""))

            movie_data = await run_interactive(load_movie_selection_data, movie_id)
            if not movie_data:
                await query.edit_message_text("❌ Movie not found in database.")
                return

            title = movie_data['title']
            category = movie_data.get('category', '')
            qualities = movie_data['qualities']

            if not qualities:
                await query.answer("❌ No files found!", show_alert=True)
                return

            # Data context mein save karo aage ke liye
            context.user_data['selected_movie_data'] = {
                'id': movie_id,
                'title': title,
                'category': category,
                'qualities': qualities
            }

            bot_info = context.bot
            if not bot_info.username:
                bot_info = await context.bot.get_me()
            bot_username = bot_info.username
            file_list_text = _format_requested_files_header(
                title,
                qualities,
                query.from_user,
                bot_info,
            )
            
            for idx, file_data in enumerate(qualities[:10], start=1):
                quality = file_data[0]
                file_size = file_data[3] if len(file_data) > 3 else "Unknown Size"
                extra_info = file_data[5] if len(file_data) > 5 else ""
                real_idx = qualities.index(file_data)
                label = html_escape(
                    _format_file_link_label(file_size, title, extra_info, quality)
                )
                file_list_text += f"<b>{idx}.</b> <b><a href='https://t.me/{bot_username}?start=file_{movie_id}_{real_idx}'>{label}</a></b>\n\n"

            selection_text = file_list_text
            
            # Pagination calculate karo pehli baar ke liye
            limit = 10
            total_pages = (len(qualities) + limit - 1) // limit if qualities else 1
            
            # CLEAR PREVIOUS FILTERS
            context.user_data['active_filter'] = None
            
            current_files = qualities[:limit]
            keyboard_markup = create_quality_selection_keyboard(
                movie_id=movie_id, 
                view="main", 
                page=1, 
                total_pages=total_pages, 
                current_files=current_files
            )
            
            # Deliver file links immediately without waiting for remote poster
            # downloads, Pillow processing, or Telegram media upload.
            try:
                await query.edit_message_text(
                    selection_text,
                    reply_markup=keyboard_markup,
                    parse_mode='HTML',
                    disable_web_page_preview=True
                )
                track_message_for_deletion(context, update.effective_chat.id, query.message.message_id, USER_TEXT_DELETE_SECONDS)
            except Exception:
                msg = await context.bot.send_message(
                    chat_id=update.effective_chat.id,
                    text=selection_text,
                    reply_markup=keyboard_markup,
                    parse_mode='HTML',
                    disable_web_page_preview=True
                )
                track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            
            return


        # ==================== SEASON SELECTION (NEW) ====================
        elif query.data.startswith("showseason_"):
            parts = query.data.split('_', 2)
            movie_id = int(parts[1])
            selected_season = parts[2]
            
            # Context me season save karo
            context.user_data['selected_season'] = selected_season
            context.user_data['active_filter'] = None
            
            # 🚀 FIX: `query.data` read-only hai, usko badalna allowed nahi hai. 
            # Iski jagah sidha update.callback_query_data object modify nahi karke
            # manually call karte hain ya redirect code yahi execute karte hain.
            
            # Naye UI logic ki taraf redirect
            # Hum data ko sidha bhej rahe hain taaki button_callback khud ise handle kare, bina modify kiye
            class FakeQuery:
                def __init__(self, from_user, message, data):
                    self.from_user = from_user
                    self.message = message
                    self.data = data
                    
                async def answer(self, *args, **kwargs):
                    pass # Silent ignore
                    
                async def edit_message_text(self, *args, **kwargs):
                    return await query.edit_message_text(*args, **kwargs)

                async def edit_message_caption(self, *args, **kwargs):
                    return await query.edit_message_caption(*args, **kwargs)

            # Ek naya fake query object banaya taki read-only error na aaye
            update._callback_query = FakeQuery(query.from_user, query.message, f"v_main_{movie_id}")
            
            await button_callback(update, context)
            return
                
            title = movie_data['title']
            all_qualities = movie_data['qualities']
            
            # Sirf wahi files filter karo jo is selected season ki hain
            filtered_qualities = []
            for file_data in all_qualities:
                extra_info = file_data[5] if len(file_data) > 5 else ""
                if extract_season_name(extra_info) == selected_season:
                    filtered_qualities.append(file_data)
                    
            if not filtered_qualities:
                await query.answer("❌ No files found for this season!", show_alert=True)
                return
                
            # Ab sirf is Season ki files list karo
            # Video jaisa Text List format banana
            bot_info = await context.bot.get_me()
            file_list_text = _format_requested_files_header(
                f"{title} - {selected_season}",
                filtered_qualities,
                query.from_user,
                bot_info,
            )
            
            for idx, file_data in enumerate(filtered_qualities[:10], start=1):
                quality = file_data[0]
                file_size = file_data[3] if len(file_data) > 3 else "Unknown Size"
                extra_info = file_data[5] if len(file_data) > 5 else ""
                label = _format_file_link_label(file_size, title, extra_info, quality)
                file_list_text += f"**{idx}.** 💾 {label}\n\n"

            selection_text = file_list_text
            keyboard_markup = create_quality_selection_keyboard(movie_id, title, filtered_qualities, page=0, season=selected_season, view="main")
            
            # Hum wahi purana keyboard function use kar rahe hain, bas list chhoti bhej rahe hain
            keyboard_markup = create_quality_selection_keyboard(movie_id, title, filtered_qualities, page=0, season=selected_season)
            
            # ✅ FIX: InlineKeyboardMarkup ke andar list 'inline_keyboard' ek tuple ki tarah return hoti hai naye python-telegram-bot versions me.
            # Isliye humein pehle usko list mein badalna padega, tab usme Naya button daalna hoga.
            
            keyboard_list = list(keyboard_markup.inline_keyboard)
            keyboard_list.insert(0, [InlineKeyboardButton("🔙 Back to Seasons", callback_data=f"movie_{movie_id}")])
            
            new_keyboard = InlineKeyboardMarkup(keyboard_list)
            
            await query.edit_message_text(
                selection_text,
                reply_markup=keyboard_markup,
                parse_mode='HTML',
                disable_web_page_preview=True
            )
            return
            

        # ==================== ADMIN ACTIONS ====================
        
        # ==================== NAYA UI VIEWS, FILTERS & PAGINATION ====================
        elif query.data.startswith("v_") or query.data.startswith("fl_") or query.data.startswith("vpage_"):
            movie_data = context.user_data.get('selected_movie_data')
            callback_parts = query.data.split('_')
            try:
                movie_id_from_callback = int(
                    callback_parts[2] if callback_parts[0] != "vpage" else callback_parts[1]
                )
            except (IndexError, ValueError):
                movie_id_from_callback = None
            if movie_id_from_callback is not None and (
                not movie_data or movie_data.get('id') != movie_id_from_callback
            ):
                movie_data = await run_interactive(load_movie_selection_data, movie_id_from_callback)
                if movie_data:
                    context.user_data['selected_movie_data'] = movie_data
            if not movie_data:
                await query.answer("❌ Movie data is no longer available.", show_alert=True)
                return

            movie_id = movie_data['id']
            title = movie_data['title']
            all_qualities = movie_data['qualities']

            if 'active_filter' not in context.user_data:
                context.user_data['active_filter'] = None

            # Filter Handle Karna
            if query.data.startswith("fl_"):
                parts = query.data.split('_', 3)
                f_type = parts[1]
                if f_type == "clear":
                    context.user_data['active_filter'] = None
                    await query.answer("✅ Filters Cleared!")
                else:
                    f_val = parts[3]
                    context.user_data['active_filter'] = {'type': f_type, 'value': f_val}
                    await query.answer(f"✅ Filter Applied: {f_val}")
                view_type = "main"
                page = 1
                
            # Pagination Handle Karna
            elif query.data.startswith("vpage_"):
                parts = query.data.split('_')
                page = int(parts[2])
                view_type = "main"
                
            # Menu Navigation
            else:
                parts = query.data.split('_')
                view_type = parts[1]
                page = 1 
                
                # ✅ NAYA: Video wale cool popups! (Removed duplicate answer call)

            # ==========================================
            # 🚀 SMART FILTER LOGIC (Seasons + Lang + Qual)
            # ==========================================
            filtered_qualities = all_qualities
            active_filter = context.user_data.get('active_filter')
            
            if active_filter:
                f_type = active_filter.get('type')
                f_val = active_filter.get('value').lower()
                temp_list = []
                
                for f in all_qualities:
                    # File ki saari details combine kar rahe hain
                    quality_str = str(f[0]).lower()
                    lang_name = str(f[4]).lower() if len(f) > 4 else ""
                    extra_info = str(f[5]).lower() if len(f) > 5 else ""
                    combined_text = f"{quality_str} {lang_name} {extra_info}"
                    
                    if f_type == 'seas':
                        s_name = extract_season_name(f[5] if len(f) > 5 else "").lower()
                        if s_name == f_val:
                            temp_list.append(f)
                            
                    elif f_type == 'lang':
                        if f_val in combined_text:
                            temp_list.append(f)
                            
                    elif f_type == 'qual':
                        if f_val in combined_text:
                            temp_list.append(f)
                            
                # ✅ NAYA POP-UP LOGIC: Agar is filter ki koi file nahi mili
                if not temp_list:
                    # 1. Telegram ka in-built Popup dikhao
                    await query.answer(f"❌ {active_filter['value'].upper()} format me file abhi available nahi hai!", show_alert=True)
                    # 2. Galat filter ko history se uda do taaki bot aage na atke
                    context.user_data['active_filter'] = None 
                    # 3. Yahi se waapis bhej do (UI change nahi hoga, waisa hi rahega)
                    return
                            
                filtered_qualities = temp_list

            # ==========================================
            # Pagination Logic (10 files per page)
            # ==========================================
            limit = 10
            total_pages = (len(filtered_qualities) + limit - 1) // limit if filtered_qualities else 1
            if page > total_pages: page = total_pages
            if page < 1: page = 1
            
            start_idx = (page - 1) * limit
            end_idx = start_idx + limit
            current_page_files = filtered_qualities[start_idx:end_idx]

            # UI Text Banana
            if view_type == "main" or view_type == "seas":
                bot_info = context.bot
                if not bot_info.username:
                    bot_info = await context.bot.get_me()
                text = _format_requested_files_header(
                    title,
                    filtered_qualities,
                    query.from_user,
                    bot_info,
                )
                
                # 🚀 NAYA FIX: Season ko alag se bada aur highlight dikhane ke liye
                if 'selected_season' in context.user_data and context.user_data['selected_season']:
                    s_name = context.user_data['selected_season'].upper()
                    text += f"━━━━━━━━━━━━━━━━━━━━\n"
                    text += f" <b>[ {s_name} ]</b> \n"
                    text += f"━━━━━━━━━━━━━━━━━━━━\n"
                    
                if active_filter:
                    text += f"🔍 Filter: <b>{active_filter['value']}</b>\n"
                if not filtered_qualities:
                    text += "❌ No files found for this filter.\n"
                else:
                    bot_username = bot_info.username
                    
                    for idx, file_data in enumerate(current_page_files, start=start_idx + 1):
                        quality = str(file_data[0])
                        
                        # 🚀 NAYA FIX: Doosre Bot (Manvi Bot) ke links ko hamesha ke liye uda do
                        quality = re.sub(r'\[([^\]]+)\]\(https?://[^\)]+\)', r'\1', quality)
                        quality = re.sub(r'\(https?://[^\)]+\)', '', quality)
                        quality = re.sub(r'https?://[^\s]+', '', quality)
                        # 👇 Ye 2 lines nayi add karni hain: t.me aur @usernames udane ke liye
                        quality = re.sub(r'(?i)t\.me/[^\s]+', '', quality)
                        quality = re.sub(r'@[a-zA-Z0-9_]+', '', quality)
                        
                        file_size = file_data[3] if len(file_data) > 3 else "Unknown"
                        
                        # Extra Info (Episodes) se bhi link saaf karo
                        extra_info = str(file_data[5]) if len(file_data) > 5 else ""
                        extra_info = re.sub(r'\[([^\]]+)\]\(https?://[^\)]+\)', r'\1', extra_info)
                        extra_info = re.sub(r'\(https?://[^\)]+\)', '', extra_info)
                        extra_info = re.sub(r'https?://[^\s]+', '', extra_info)
                        # 👇 Ye 2 lines yahan bhi add karni hain
                        extra_info = re.sub(r'(?i)t\.me/[^\s]+', '', extra_info)
                        extra_info = re.sub(r'@[a-zA-Z0-9_]+', '', extra_info)
                        
                        lang_name = str(file_data[4]).strip() if len(file_data) > 4 and file_data[4] else ""
                        real_idx = all_qualities.index(file_data)
                        label = html_escape(
                            _format_file_link_label(
                                file_size, title, extra_info, quality, lang_name
                            )
                        )
                        text += f"<b>{idx}.</b> <b><a href='https://t.me/{bot_username}?start=file_{movie_id}_{real_idx}'>{label}</a></b>\n\n"

            elif view_type in ["lang", "qual"]:
                text = f"📁 <b>{title}</b>\n\n👇 <b>Select {view_type.upper()} Filter:</b>\n\n"

            # Keyboard Banana
            keyboard = []
            
            # 1. MAIN MENU: Yahan normal buttons dikhenge
            if view_type == "main":
                if filtered_qualities:
                    keyboard.append([
                        InlineKeyboardButton("🔶 Sᴇɴᴅ Aʟʟ 🔶", callback_data=f"sendall_{movie_id}_{page}"),
                        InlineKeyboardButton("⚡ Tʀᴇɴᴅɪɴɢ", url=FILMFYBOX_GROUP_URL)
                    ])
                else:
                    keyboard.append([
                        InlineKeyboardButton("⚡ Tʀᴇɴᴅɪɴɢ", url=FILMFYBOX_GROUP_URL)
                    ])
                
                keyboard.append([
                    InlineKeyboardButton("📍 Qᴜᴀʟɪᴛʏ", callback_data=f"v_qual_{movie_id}"),
                    InlineKeyboardButton("🔊 Lᴀɴɢᴜᴀɢᴇ", callback_data=f"v_lang_{movie_id}"),
                    InlineKeyboardButton("🏷️ Sᴇᴀsᴏɴ", callback_data=f"v_seas_{movie_id}")
                ])
                
                nav_buttons = []
                nav_buttons.append(InlineKeyboardButton("◀️ ᴘʀᴇᴠ" if page > 1 else "ᴘᴀɢᴇ", callback_data=f"vpage_{movie_id}_{page-1}" if page > 1 else "ignore"))
                nav_buttons.append(InlineKeyboardButton(f"{page}/{total_pages}", callback_data="ignore"))
                nav_buttons.append(InlineKeyboardButton("ɴᴇxᴛ ▶️" if page < total_pages else "ɴᴇxᴛ >", callback_data=f"vpage_{movie_id}_{page+1}" if page < total_pages else "ignore"))
                keyboard.append(nav_buttons)

            # 2. SEASON MENU: 🚀 NAYA FIX - Yahan baaki kachra gayab, sirf Seasons!
            elif view_type == "seas":
                keyboard.append([InlineKeyboardButton("⬇ SELECT SEASON ⬇", callback_data="ignore")])
                
                seasons = set()
                for f in all_qualities:
                    extra = f[5] if len(f) > 5 else ""
                    if extra:
                        s = extract_season_name(extra)
                        if s != "Extra Files": seasons.add(s)
                        
                s_list = sorted(list(seasons))
                row = []
                for s in s_list:
                    btn_text = s.upper()
                    if btn_text.startswith("SEASON ") and len(btn_text.split(" ")[1]) == 1:
                        btn_text = btn_text.replace("SEASON ", "SEASON 0")
                        
                    row.append(InlineKeyboardButton(btn_text, callback_data=f"fl_seas_{movie_id}_{s}"))
                    if len(row) == 2:
                        keyboard.append(row)
                        row = []
                if row: keyboard.append(row)
                
                keyboard.append([
                    InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all"),
                    InlineKeyboardButton("🔼 BACK TO MENU", callback_data=f"v_main_{movie_id}")
                ])

            # 3. LANGUAGE MENU
            elif view_type == "lang":
                keyboard.append([InlineKeyboardButton("⬇ SELECT LANGUAGE ⬇", callback_data="ignore")])
                
                languages = set()
                for f in all_qualities:
                    lang = f[4] if len(f) > 4 and f[4] else ""
                    if lang and lang.strip():
                        for l in lang.split(','):
                            languages.add(l.strip())
                            
                l_list = sorted(list(languages))
                row = []
                for l in l_list:
                    row.append(InlineKeyboardButton(l.upper(), callback_data=f"fl_lang_{movie_id}_{l}"))
                    if len(row) == 2:
                        keyboard.append(row)
                        row = []
                if row: keyboard.append(row)
                
                keyboard.append([
                    InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all"),
                    InlineKeyboardButton("🔼 BACK TO MENU", callback_data=f"v_main_{movie_id}")
                ])

            # 4. QUALITY MENU
            elif view_type == "qual":
                keyboard.append([InlineKeyboardButton("⬇ SELECT QUALITY ⬇", callback_data="ignore")])
                
                quals = set()
                for f in all_qualities:
                    q = f[0] if len(f) > 0 and f[0] else ""
                    if q and q.strip():
                        quals.add(q.strip())
                        
                q_list = sorted(list(quals))
                row = []
                for q in q_list:
                    row.append(InlineKeyboardButton(q.upper(), callback_data=f"fl_qual_{movie_id}_{q}"))
                    if len(row) == 2:
                        keyboard.append(row)
                        row = []
                if row: keyboard.append(row)
                
                keyboard.append([
                    InlineKeyboardButton("🔄 CLEAR FILTER", callback_data=f"fl_clear_{movie_id}_all"),
                    InlineKeyboardButton("🔼 BACK TO MENU", callback_data=f"v_main_{movie_id}")
                ])

            # 👇 YAHAN disable_web_page_preview=True ADD KAR DIYA HAI 👇
            if query.message.photo:
                try:
                    await query.edit_message_caption(
                        caption=text,
                        reply_markup=InlineKeyboardMarkup(keyboard),
                        parse_mode='HTML'
                    )
                except Exception as e:
                    pass
            else:
                await query.edit_message_text(
                    text=text, 
                    reply_markup=InlineKeyboardMarkup(keyboard), 
                    parse_mode='HTML',
                    disable_web_page_preview=True 
                )
            return
        
        # ==================== QUALITY PAGINATION (NEXT/BACK) ====================
        elif query.data.startswith("qualpage_"):
            # FIX: Split up to 3 times to get the season name safely
            parts = query.data.split('_', 3)
            movie_id = int(parts[1])
            page = int(parts[2])
            selected_season = parts[3] if len(parts) > 3 else None

            # Try fetching data from user_data first (Fast)
            movie_data = context.user_data.get('selected_movie_data')
            
            # Agar data expire ho gaya ho ya ID match na kare, to DB se nikalo (off event loop)
            if not movie_data or movie_data.get('id') != movie_id:
                movie_data = await run_interactive(load_movie_selection_data, movie_id)
                if not movie_data:
                    await query.answer("❌ Movie data is no longer available.", show_alert=True)
                    return
                context.user_data['selected_movie_data'] = movie_data

            title = movie_data['title']
            qualities = movie_data['qualities']

            # 👇 FIX: Agar Season select kiya tha, toh pehle wapas files filter karo page badalne se pehle
            if selected_season:
                filtered_qualities = []
                for file_data in qualities:
                    extra_info = file_data[5] if len(file_data) > 5 else ""
                    if extract_season_name(extra_info) == selected_season:
                        filtered_qualities.append(file_data)
                
                keyboard_markup = create_quality_selection_keyboard(movie_id, title, filtered_qualities, page=page, season=selected_season)
                
                # Season wale Next/Back mein bhi Upar "Back to Seasons" daalna zaroori hai
                keyboard_list = list(keyboard_markup.inline_keyboard)
                keyboard_list.insert(0, [InlineKeyboardButton("🔙 Back to Seasons", callback_data=f"movie_{movie_id}")])
                keyboard = InlineKeyboardMarkup(keyboard_list)
            else:
                # Normal Movie Pagination
                keyboard = create_quality_selection_keyboard(movie_id, title, qualities, page=page)
            
            # Sirf buttons update karein (Text same rahega)
            await query.edit_message_reply_markup(reply_markup=keyboard)
            return
        
        elif query.data.startswith("admin_fulfill_"):
            parts = query.data.split('_', 3)
            user_id = int(parts[2])
            movie_title = parts[3]

            movie_data, db_ok = await run_interactive(_lookup_movie_by_title_exact_sync, movie_title)
            if not db_ok:
                await query.edit_message_text("❌ Database error during fulfillment.")
            elif movie_data:
                movie_id, url, file_id = movie_data
                value_to_send = file_id if file_id else url
                num_notified = await notify_users_for_movie(context, movie_title, value_to_send)

                await query.edit_message_text(
                    f"✅ FULFILLED: Movie '{movie_title}' updated and user (ID: {user_id}) notified ({num_notified} total users).",
                    parse_mode='Markdown'
                )
            else:
                await query.edit_message_text(f"❌ ERROR: Movie '{movie_title}' not found in the `movies` table. Please add it first.", parse_mode='Markdown')

        elif query.data.startswith("admin_delete_"):
            parts = query.data.split('_', 3)
            user_id = int(parts[2])
            movie_title = parts[3]

            db_ok = await run_interactive(_delete_user_request_sync, user_id, movie_title)
            if db_ok:
                await query.edit_message_text(f"❌ DELETED: Request for '{movie_title}' from User ID {user_id} removed.", parse_mode='Markdown')
            else:
                await query.edit_message_text("❌ Database error during deletion.")

        # ==================== QUALITY SELECTION ====================
        # ==================== QUALITY SELECTION ====================
        elif query.data.startswith("quality_"):
            parts = query.data.split('_')
            movie_id = int(parts[1])
            selected_quality = parts[2]

            movie_data = context.user_data.get('selected_movie_data')

            if not movie_data or movie_data.get('id') != movie_id:
                qualities = await run_interactive(get_all_movie_qualities, movie_id)
                movie_data = {'id': movie_id, 'title': 'Movie', 'qualities': qualities}

            if not movie_data or 'qualities' not in movie_data:
                await query.edit_message_text("❌ Error: Could not retrieve movie data. Please search again.")
                return

            chosen_file = None
            
            # 👇 NAYA BULLETPROOF CODE 👇
            for file_data in movie_data['qualities']:
                quality = file_data[0]
                url = file_data[1]
                file_id = file_data[2]
                
                if quality == selected_quality:
                    chosen_file = {'url': url, 'file_id': file_id}
                    break

            if not chosen_file:
                await query.edit_message_text("❌ Error fetching the file for that quality.")
                return

            title = movie_data['title']
            await query.edit_message_text(f"Sending **{title}**...", parse_mode='Markdown')

            await send_movie_to_user(
                update,
                context,
                movie_id,
                title,
                chosen_file['url'],
                chosen_file['file_id']
            )

            if 'selected_movie_data' in context.user_data:
                del context.user_data['selected_movie_data']

        # ==================== PAGINATION ====================
        elif query.data.startswith("page_"):
            # Strip _u{user_id} suffix if present (group buttons)
            page_data_part = re.sub(r'_u\d+$', '', query.data)
            page = int(page_data_part.replace("page_", ""))

            if 'search_results' not in context.user_data:
                await query.edit_message_text("❌ Search results expired. Please search again.")
                return

            movies = context.user_data['search_results']
            search_query = context.user_data.get('search_query', 'your search')

            # Group me user_id wapas pass karo taaki naye page ke buttons bhi locked rahen
            requester_id = None
            if "_u" in query.data:
                try:
                    requester_id = int(query.data.split("_u")[-1])
                except (ValueError, IndexError):
                    pass

            if len(movies) >= 100:
                selection_text = (
                    f"🎬 <b>Showing the first 100 movies matching "
                    f"'{html_escape(search_query)}'</b>\n\n"
                    "Add more words to narrow your search."
                )
            else:
                selection_text = (
                    f"🎬 <b>Found {len(movies)} movies matching "
                    f"'{html_escape(search_query)}'</b>\n\n"
                    "Please select the movie you want:"
                )
            keyboard = create_movie_selection_keyboard(movies, page=page, requester_id=requester_id)

            await query.edit_message_text(
                selection_text,
                reply_markup=keyboard,
                parse_mode='HTML'
            )

        elif query.data.startswith("cancel_selection"):
            await query.edit_message_text("❌ Selection cancelled.")
            keys_to_clear = ['search_results', 'search_query', 'selected_movie_data', 'awaiting_request', 'pending_request']
            for key in keys_to_clear:
                if key in context.user_data:
                    del context.user_data[key]

        
        # ==================== DOWNLOAD SHORTCUT ====================
        elif query.data.startswith("download_"):
            movie_title = query.data.replace("download_", "")

            movie, db_ok = await run_interactive(_lookup_movie_for_download_sync, movie_title)
            if not db_ok:
                await query.answer("❌ Database connection failed.", show_alert=True)
                return

            if movie:
                movie_id, title, url, file_id = movie
                await send_movie_to_user(update, context, movie_id, title, url, file_id)
            else:
                await query.answer("❌ Movie not found.", show_alert=True)

    except Exception as e:
        logger.error(f"Error in button callback: {e}")
        try:
            await query.answer(f"❌ Error: {str(e)}", show_alert=True)
        except:
            pass

async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel the current operation"""
    msg = await update.message.reply_text("Operation cancelled.", reply_markup=get_main_keyboard())
    track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
    return MAIN_MENU

# ==================== NEW MULTI-CHANNEL BACKUP FUNCTIONS ====================

def get_storage_channels():
    """Load channel list from .env"""
    channels_str = os.environ.get('STORAGE_CHANNELS', '')
    return [int(c.strip()) for c in channels_str.split(',') if c.strip()]

# ==================== 🔄 THEATER PRINT AUTO-UPGRADE SYSTEM ====================

# 4-Level Hierarchy: Higher level aane par lower level auto-delete ho jayega
_SOURCE_LEVELS = {
    # Level 1 — Camera Prints (सबसे घटिया)
    1: ['cam', 'camrip', 'hdcam', 'hd-cam', 'hqcam', 'hq-cam',
        'telecine', 'tc', 'telesync', 'ts', 'hallprint', 'hall-print',
        'hall print', 'screen recording', 'screen-recording', 'recording'],
    # Level 2 — Theater Prints with Better Audio
    2: ['hdts', 'hd-ts', 'predvd', 'pre-dvd', 'dvdscr', 'dvdscreener',
        'scr', 'screener', 'line', 'line audio', 'hdtc', 'hd-tc', 'hq-hdtc'],
    # Level 3 — Good Digital but Compressed/TV
    3: ['hdrip', 'webrip', 'web-rip', 'hc-webrip', 'hdtv'],
    # Level 4 — Ultimate OTT / Disc Quality
    4: ['web-dl', 'webdl', 'bluray', 'blu-ray', 'bdrip', 'brrip',
        'ds4k', 'remux'],
}

# Reverse lookup: keyword → level (for fast detection)
_KEYWORD_TO_LEVEL = {}
for _lvl, _keywords in _SOURCE_LEVELS.items():
    for _kw in _keywords:
        _KEYWORD_TO_LEVEL[_kw] = _lvl


def get_source_level(text):
    """
    File name ya quality label se source level detect karta hai.
    Level 1 = CamRip (सबसे घटिया)
    Level 2 = HDTS/PreDVD (थोड़ा अच्छा theater print)
    Level 3 = HDRip/WEBRip (Good digital, compressed)
    Level 4 = WEB-DL/BluRay (Ultimate OTT/Disc)
    Returns: 0 (unknown), 1, 2, 3, or 4
    """
    if not text:
        return 0
    text_lower = text.lower()

    matches = []
    for kw in sorted(_KEYWORD_TO_LEVEL.keys(), key=len, reverse=True):
        if re.search(r'(?:^|[\s._\-\[\(])' + re.escape(kw) + r'(?:$|[\s._\-\]\)])', text_lower):
            matches.append(_KEYWORD_TO_LEVEL[kw])

    # Contradictory legacy labels such as "CamRip HDRip" must remain dirty.
    # Choosing the lowest detected level prevents a theatre print from being
    # preserved merely because a better-source word also appears in its label.
    return min(matches) if matches else 0


def get_resolution(text):
    """
    File name ya quality label se resolution extract karta hai.
    Returns: '2160p', '1080p', '720p', '576p', '480p', '360p', ya 'unknown'
    """
    if not text:
        return 'unknown'
    text_lower = text.lower()

    # 4K / 2160p check
    if '2160p' in text_lower or '4k' in text_lower:
        return '2160p'
    # Standard resolutions (higher to lower)
    for res in ['1080p', '720p', '576p', '480p', '360p']:
        if res in text_lower:
            return res

    return 'unknown'


def get_file_content_scope(extra_info):
    """Return the exact movie/season/episode unit represented by a file row."""
    text = str(extra_info or '').upper()
    season_match = re.search(r'\b(?:S|SEASON)\s*0*(\d{1,2})(?=\s|E|EP|$)', text)
    episode_match = re.search(
        r'(?:\b(?:E|EP|EPISODE)|(?<=\d)E)\s*0*(\d{1,3})(?:\s*(?:-|~|TO)\s*(?:E|EP|EPISODE)?\s*0*(\d{1,3}))?\b',
        text
    )
    part_match = re.search(r'\b(?:P|PART)\s*0*(\d{1,3})\b', text)

    if season_match and episode_match:
        start = int(episode_match.group(1))
        end = int(episode_match.group(2) or start)
        return f"series:s{int(season_match.group(1)):02d}:e{start:03d}-{end:03d}"
    if season_match:
        return f"series:s{int(season_match.group(1)):02d}:season-pack"
    if part_match:
        return f"part:{int(part_match.group(1)):03d}"
    return "movie"


def _content_scope_is_replaced(new_extra_info, old_extra_info):
    """Whether the new digital file fully covers the older content unit."""
    new_scope = get_file_content_scope(new_extra_info)
    old_scope = get_file_content_scope(old_extra_info)
    if new_scope == old_scope:
        return True

    # A complete movie supersedes split theatre-print parts.
    if new_scope == "movie" and old_scope.startswith("part:"):
        return True

    new_season = re.fullmatch(r"series:s(\d{2}):season-pack", new_scope)
    old_episode = re.fullmatch(
        r"series:s(\d{2}):e(\d{3})-(\d{3})", old_scope
    )
    if new_season and old_episode:
        return new_season.group(1) == old_episode.group(1)

    new_episode = re.fullmatch(
        r"series:s(\d{2}):e(\d{3})-(\d{3})", new_scope
    )
    if new_episode and old_episode and new_episode.group(1) == old_episode.group(1):
        return (
            int(new_episode.group(2)) <= int(old_episode.group(2))
            and int(new_episode.group(3)) >= int(old_episode.group(3))
        )
    return False


def _language_set(value):
    return {
        item.strip().casefold()
        for item in re.split(r"\s*(?:,|\+|\||/)\s*", str(value or ""))
        if item.strip()
    }


def _legacy_source_is_replaced(old_label, old_languages, new_label, new_languages):
    """Safely prune old resolution-only rows when an explicit digital equivalent exists."""
    if get_source_level(old_label) != 0:
        return False
    old_resolution = get_resolution(old_label)
    if old_resolution == "unknown" or old_resolution != get_resolution(new_label):
        return False
    old_langs = _language_set(old_languages)
    new_langs = _language_set(new_languages)
    if not old_langs:
        return not new_langs
    return old_langs.issubset(new_langs)


def is_downgrade(movie_id, new_quality_label, new_extra_info, conn):
    """
    Theatre-print shield, scoped to the exact movie/episode.
    Digital sources (HDRip, WEBRip, WEB-DL, BluRay) are additive; a theatre
    print is rejected only when a better theatre/digital source exists for the
    same content scope.
    """
    new_level = get_source_level(new_quality_label)
    # Unknown and digital files are additive; never block them.
    if new_level == 0 or new_level >= 3:
        return False, None

    cur = None
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT quality, extra_info FROM movie_files WHERE movie_id = %s",
            (movie_id,)
        )
        existing_files = cur.fetchall()
        for row in existing_files:
            old_label, old_extra_info = row
            if not _content_scope_is_replaced(old_extra_info, new_extra_info):
                continue
            old_level = get_source_level(old_label)

            # Digital makes theatre prints obsolete. Before that, don't add a
            # worse theatre print after a better theatre print for this episode.
            if old_level >= 3 or old_level > new_level:
                logger.info(
                    f"🛡️ Anti-Downgrade BLOCKED: movie_id={movie_id} | "
                    f"Tried='{new_quality_label}' (L{new_level}) | "
                    f"DB has='{old_label}' (L{old_level}) | "
                    f"scope={get_file_content_scope(new_extra_info)}"
                )
                return True, old_label

        return False, None
    except Exception as exc:
        logger.error(
            "Anti-downgrade check failed for movie_id=%s (%s)",
            movie_id, type(exc).__name__,
        )
        raise RuntimeError("Could not verify existing file quality") from exc
    finally:
        if cur:
            cur.close()


def auto_upgrade_delete(movie_id, new_quality_label, new_extra_info, conn, new_languages=""):
    """
    Digital-release cleanup, scoped to the exact movie/episode.
    When HDRip/WEBRip/WEB-DL/BluRay arrives, remove only CAM/HDTC/HDTS-style
    theatre prints for that same scope. Digital qualities always coexist.
    Returns: (deleted_count, deleted_labels)
    """
    new_level = get_source_level(new_quality_label)

    if new_level < 3:
        return 0, []

    new_scope = get_file_content_scope(new_extra_info)

    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT id, quality, extra_info, languages "
            "FROM movie_files WHERE movie_id = %s",
            (movie_id,),
        )
        existing_files = cur.fetchall()

        ids_to_delete = []
        labels_to_delete = []
        for row in existing_files:
            file_row_id, old_label, old_extra_info, old_languages = row
            if not _content_scope_is_replaced(new_extra_info, old_extra_info):
                continue
            old_level = get_source_level(old_label)

            # Theatre prints are disposable only after a digital release for
            # the same/covered movie, part, season or episode scope. Legacy
            # resolution-only rows are removed only with a same-resolution,
            # language-compatible explicit digital replacement.
            if old_level in (1, 2) or _legacy_source_is_replaced(
                old_label, old_languages, new_quality_label, new_languages
            ):
                ids_to_delete.append(file_row_id)
                labels_to_delete.append(old_label)

        deleted_count = 0
        if ids_to_delete:
            placeholders = ','.join(['%s'] * len(ids_to_delete))
            cur.execute(
                f"DELETE FROM movie_files WHERE movie_id = %s AND id IN ({placeholders})",
                [movie_id] + ids_to_delete
            )
            deleted_count = cur.rowcount
            conn.commit()
            logger.info(
                f"🔄 Auto-Upgrade: movie_id={movie_id} | "
                f"New='{new_quality_label}' (L{new_level}) | scope={new_scope} | "
                f"Deleted {deleted_count} theatre print(s): {labels_to_delete}"
            )

        cur.close()
        return deleted_count, labels_to_delete

    except Exception as e:
        logger.error(f"❌ Auto-Upgrade Error for movie_id={movie_id}: {e}")
        return 0, []


def upsert_movie_file(conn, movie_id, label, file_size_str, main_url, backup_map_json, f_lang, f_extra, file_unique_id, file_id=None):
    """
    Idempotent UPSERT for movie_files table.

    Telegram file identity is the only deduplication key: file_unique_id and
    file_id are independently unique in the database. Quality, size, filename,
    language, and episode metadata describe a file but do not identify it.
    When neither Telegram identifier is available, there is no safe way to
    infer that two records are the same file, so each is retained.
    """
    file_unique_id = file_unique_id or None
    file_id = file_id or None
    cur = conn.cursor()
    try:
        def update_existing(row_id):
            cur.execute(
                """
                UPDATE movie_files
                SET quality = %s,
                    file_size = %s,
                    url = %s,
                    backup_map = %s,
                    languages = %s,
                    extra_info = %s,
                    file_unique_id = COALESCE(file_unique_id, %s),
                    file_id = COALESCE(%s, file_id)
                WHERE id = %s AND movie_id = %s
                RETURNING id
                """,
                (
                    label, file_size_str, main_url, backup_map_json,
                    f_lang, f_extra, file_unique_id, file_id,
                    row_id, movie_id,
                ),
            )
            updated = cur.fetchone()
            if not updated:
                raise ValueError(
                    "Telegram file identity is already attached to a different movie"
                )
            return updated[0]

        existing = _find_existing_movie_file(
            conn, movie_id, file_unique_id, file_id
        )
        if existing:
            movie_file_id = update_existing(existing[0])
        elif not file_unique_id and not file_id:
            # With no Telegram identity there is no legitimate deduplication
            # key. Keep distinct files even when their quality/size matches.
            cur.execute(
                """
                INSERT INTO movie_files
                    (movie_id, quality, file_size, url, backup_map,
                     languages, extra_info, file_unique_id, file_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    movie_id, label, file_size_str, main_url,
                    backup_map_json, f_lang, f_extra, None, None,
                ),
            )
            movie_file_id = cur.fetchone()[0]
        else:
            # file_unique_id and file_id are independent unique indexes. A
            # targetless DO NOTHING is valid for either conflict; DO UPDATE
            # without a conflict target is invalid PostgreSQL syntax.
            cur.execute(
                """
                INSERT INTO movie_files
                    (movie_id, quality, file_size, url, backup_map,
                     languages, extra_info, file_unique_id, file_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING id
                """,
                (
                    movie_id, label, file_size_str, main_url,
                    backup_map_json, f_lang, f_extra,
                    file_unique_id, file_id,
                ),
            )
            inserted = cur.fetchone()
            if inserted:
                movie_file_id = inserted[0]
            else:
                # A concurrent worker inserted one of the Telegram identities
                # while this transaction was waiting. In READ COMMITTED the
                # next statement sees it; validate ownership before updating.
                existing = _find_existing_movie_file(
                    conn, movie_id, file_unique_id, file_id
                )
                if not existing:
                    raise RuntimeError(
                        "Telegram file conflict could not be reconciled"
                    )
                movie_file_id = update_existing(existing[0])

        conn.commit()
        cur.close()
        logger.info(
            "✅ upsert_movie_file: Saved '%s' for movie_id=%s (file_unique_id=%s, file_id=%s)",
            label, movie_id, file_unique_id, file_id,
        )
        return movie_file_id
    except Exception as err:
        conn.rollback()
        try:
            cur.close()
        except Exception:
            pass
        logger.error("❌ upsert_movie_file FAILED: %s", err)
        raise


def _find_existing_movie_file(conn, movie_id, file_unique_id, file_id):
    if not file_unique_id and not file_id:
        return None
    cur = conn.cursor()
    try:
        cur.execute(
            """
            SELECT id, movie_id, quality
            FROM movie_files
            WHERE (%s IS NOT NULL AND file_unique_id = %s)
               OR (%s IS NOT NULL AND file_id = %s)
            """,
            (file_unique_id, file_unique_id, file_id, file_id),
        )
        rows = cur.fetchall()
    finally:
        cur.close()
    if not rows:
        return None
    if len({row[0] for row in rows}) != 1:
        raise ValueError("Telegram identifiers resolve to multiple stored file rows")
    row = rows[0]
    if row[1] != movie_id:
        raise ValueError("Telegram file is already attached to a different movie")
    return row


def generate_quality_label(file_name, file_size_str="", ai_language=""):
    """
    File name se CLEAN quality label generate karta hai.
    Returns ONLY: resolution + source + episode info.
    Example: '1080p WEB-DL', '720p CAMRip', 'S01E03 480p HDRip'
    
    NOTE: file_size_str aur ai_language params backward compat ke liye hain,
    but ye quality label me INCLUDE nahi hote. Ye apne dedicated DB columns
    (file_size, languages) me separately store hone chahiye.
    """
    # Pehle episode format ko hamesha ke liye theek karo (S07E12 22 -> S07E12-22)
    name_lower = normalize_episodes(file_name.lower())
    quality = "HD"

    # 1. Detect Quality (576p bhi add kiya)
    if "4k" in name_lower or "2160p" in name_lower: quality = "4K"
    elif "1080p" in name_lower: quality = "1080p"
    elif "720p" in name_lower:  quality = "720p"
    elif "576p" in name_lower:  quality = "576p"
    elif "480p" in name_lower:  quality = "480p"
    elif "360p" in name_lower:  quality = "360p"
    elif re.search(
        r"(?:^|[\s._\-\[(])(?:cam|hdcam|hqcam|hall[\s._-]*print|"
        r"screen[\s._-]*recording|recording)(?:$|[\s._\-\])])",
        name_lower,
    ):
        quality = "CamRip"

    # 2. Detect Source (ALL levels — Level 4 to Level 1, longest keywords first)
    source_tag = ""
    # Level 4 — Ultimate OTT / Disc
    if "web-dl" in name_lower or "webdl" in name_lower:   source_tag = " WEB-DL"
    elif "bluray" in name_lower or "blu-ray" in name_lower: source_tag = " BluRay"
    elif "bdrip" in name_lower or "brrip" in name_lower:  source_tag = " BluRay"
    elif "remux" in name_lower:                            source_tag = " Remux"
    # Level 3 — Good Digital
    elif "webrip" in name_lower or "web-rip" in name_lower: source_tag = " WEBRip"
    elif "hc-webrip" in name_lower:                        source_tag = " WEBRip"
    elif "hdrip" in name_lower:                            source_tag = " HDRip"
    elif "hdtv" in name_lower:                             source_tag = " HDTV"
    # Level 2 — Theater Print with Better Audio (check BEFORE Level 1)
    elif "hq-hdtc" in name_lower or "hqhdtc" in name_lower: source_tag = " HDTC"
    elif "hdtc" in name_lower or "hd-tc" in name_lower:   source_tag = " HDTC"
    elif "hdts" in name_lower or "hd-ts" in name_lower:   source_tag = " HDTS"
    elif "predvd" in name_lower or "pre-dvd" in name_lower: source_tag = " PreDVD"
    elif "dvdscr" in name_lower or "screener" in name_lower: source_tag = " DVDScr"
    # Level 1 — Camera Prints (सबसे घटिया)
    elif "hdcam" in name_lower or "hd-cam" in name_lower: source_tag = " HDCAM"
    elif "hqcam" in name_lower or "hq-cam" in name_lower: source_tag = " HDCAM"
    elif re.search(r"hall[\s._-]*print", name_lower):       source_tag = " CAMRip"
    elif re.search(r"screen[\s._-]*recording", name_lower): source_tag = " CAMRip"
    elif re.search(r"(?:^|[\s._-])recording(?:$|[\s._-])", name_lower): source_tag = " CAMRip"
    elif "camrip" in name_lower:                           source_tag = " CAMRip"
    elif "telecine" in name_lower or "tc" in name_lower.split(): source_tag = " CAMRip"
    elif "telesync" in name_lower or "ts" in name_lower.split(): source_tag = " CAMRip"
    elif "cam" in name_lower.split():                      source_tag = " CAMRip"

    # 3. Detect Series (S01, S02, S01E01, S01P01, Season 1, etc.)
    # \b used taaki 1080p 10bit ka 'p 10' E10 na ban jaye
    season_match = re.search(
        r'(?i)(\bs\d{1,2}\s*(?:[ep]\d{1,3})?'
        r'|\bs\d{1,2}\s*\[?(?:e|ep|episode|p|part)\s*\d{1,3}'
        r'|\b\[?(?:e|ep|episode|p|part)\s*\d{1,3}(?:\s*(?:[-~_]|to)\s*(?:e|ep|episode|p|part)?\s*\d{1,3})?\]?'
        r'|\bseason\s?\d+\b)',
        name_lower
    )

    if season_match:
        episode_tag = season_match.group(0).upper().replace("P", "E").strip()
        # Episode/Season should NOT go into quality string, it goes to extra_info.
        pass

    # ✅ CLEAN: Resolution + Source ONLY
    return f"{quality}{source_tag}".strip()

def get_readable_file_size(size_in_bytes):
    """Converts bytes to readable format (MB, GB)"""
    try:
        if not size_in_bytes: return "N/A"
        size = int(size_in_bytes)
        for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
            if size < 1024:
                return f"{size:.2f} {unit}"
            size /= 1024
    except Exception:
        return "Unknown"
    return "Unknown"

# ============================================================================
# 🎬 BATCH ID COMMAND (Fully Automatic via TMDB/IMDb)
# ============================================================================
async def batch_id_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS: return
    if not context.args:
        await update.message.reply_text("❌ Usage: `/batchid tt1234567`")
        return
        
    imdb_id = context.args[0].strip()
    status_msg = await update.message.reply_text(f"⏳ Extracting all details for {imdb_id}...")
    
    try:
        # 1. Metadata + Poster
        data = await run_async(fetch_movie_metadata, imdb_id)
        if not data:
            await status_msg.edit_text("❌ IMDb से डेटा नहीं मिला। API Key चेक करें।")
            return
        
        title, year, poster, genre, imdb_id_f, rating, plot, category, seasons_data = data
        seasons_data = normalize_seasons_data(seasons_data)
        tmdb_id = await run_async(
            resolve_tmdb_id_from_imdb, imdb_id_f, category
        )
        category, content_type = normalize_catalog_labels(
            category=category,
            language="Hindi",
            extra_info=" ".join(seasons_data.keys()),
            genre=genre,
            title=title,
        )
        
        # 2. Cast/Stars लाना
        cast_str = await run_async(fetch_cast_from_imdb, imdb_id_f, 5)
        
        # 3. DB Insertion (All Fields)
        trailer_key = await run_async(
            resolve_trailer_key, title, year, imdb_id_f, content_type, title
        )
        trailer_key = normalize_trailer_key(trailer_key)
        poster = normalize_artwork_url(poster)
        conn = get_db_connection()
        if not conn:
            raise RuntimeError("Database unavailable while creating /batchid batch")
        cur = conn.cursor()
        
        # 🛑 "cast" quoted and year is integer
        # 🎯 NAYA LOGIC: Title ki jagah IMDb ID par conflict check karega
        import json
        movie_values = (
            title, imdb_id_f, tmdb_id, poster, year, genre, rating, plot, category,
            content_type, "Hindi", cast_str,
            json.dumps(seasons_data) if seasons_data else '{}', trailer_key,
        )
        existing_movie_id = _find_movie_by_provider_identity(
            cur, imdb_id_f, tmdb_id, content_type
        )
        if existing_movie_id:
            cur.execute(
                """
                UPDATE movies
                SET poster_url = COALESCE(%s, NULLIF(NULLIF(poster_url, ''), 'N/A')),
                    category = %s,
                    content_type = %s,
                    trailer_key = COALESCE(%s, NULLIF(NULLIF(trailer_key, ''), 'NOT_FOUND')),
                    tmdb_id = COALESCE(%s, tmdb_id),
                    updated_at = NOW()
                WHERE id = %s
                RETURNING id
                """,
                (
                    poster, category, content_type, trailer_key,
                    tmdb_id, existing_movie_id,
                ),
            )
        else:
            cur.execute("""
                INSERT INTO movies
                    (title, url, imdb_id, tmdb_id, poster_url, year, genre, rating,
                     description, category, content_type, language, "cast",
                     seasons_data, trailer_key)
                VALUES (%s, '', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
            """, movie_values)
        
        movie_id = cur.fetchone()[0]
        
        # 👇 NAYA: Database se check karein ki kya pehle se files hain
        cur.execute("SELECT COUNT(*) FROM movie_files WHERE movie_id = %s", (movie_id,))
        file_count = cur.fetchone()[0]
        
        conn.commit()
        cur.close()
        close_db_connection(conn)
        conn = None

        coordinator_session = batch_upload_coordinator._sessions.get(
            update.effective_user.id
        )
        if (
            coordinator_session
            and (
                coordinator_session.get("start_failed")
                or coordinator_session.get("kind") != "movie"
                or coordinator_session.get("finalization_started")
            )
        ):
            coordinator_session = None
        batch_id = (
            coordinator_session.get("batch_id")
            if coordinator_session else str(uuid.uuid4())
        )
        async with auto_batch_lock:
            if _has_valid_active_movie_batch() or SUPER_BATCH_SESSION.get("active"):
                if coordinator_session and coordinator_session.get("starting"):
                    batch_upload_coordinator.mark_failed(
                        update.effective_user.id, coordinator_session
                    )
                await _safe_batch_status_edit(
                    status_msg,
                    "❌ Another batch became active while metadata was loading. "
                    "No batch was started. Use /done or /cancelbatch to clear it."
                )
                return
            await run_async(
                _batch_job_create, batch_id, update.effective_user.id,
                "movie", update.update_id, context.bot.id,
            )
            await run_async(
                _batch_job_update,
                batch_id,
                movie_id=movie_id,
                movie_metadata={
                    "title": title, "year": year, "category": category,
                    "language": "Hindi", "identity_reviewed_movie_id": movie_id,
                },
            )

            BATCH_SESSION.update({
                'active': True, 'movie_id': movie_id, 'movie_title': title,
                'file_count': file_count, 'admin_id': update.effective_user.id,
                'batch_id': batch_id,
                'language': 'Hindi', 'category': category,
                'identity_reviewed_movie_id': movie_id,
            })
            batch_upload_coordinator.begin(
                update.effective_user.id, movie_id, update.update_id,
                kind="movie", batch_id=batch_id,
            )

        # 5. Success Message with Details
        success_msg = (
            f"✅ **Dada! Metadata Fetched Successfully**\n\n"
            f"🎬 **Title:** `{title}`\n"
            f"🆔 **Batch ID:** `{batch_id}`\n"
            f"📅 **Year:** {year}\n"
            f"🎭 **Genre:** {genre}\n"
            f"⭐️ **Rating:** {rating}\n"
            f"🏷️ **Category:** {category}\n"
            f"👥 **Cast:** {cast_str}\n\n"
        )
        
        if file_count > 0:
            success_msg += f"⚠️ **Old Files Found:** {file_count} (Aap inhe delete kar sakte hain ya nayi add kar sakte hain)\n\n"
            
        success_msg += f"🚀 **अब फाइल्स भेजें, फिर /done लिखें।**"
        
        # 👇 NAYA: Button Add Karein (Agar files hain tabhi delete button aayega)
        keyboard = []
        if file_count > 0:
            keyboard.append([InlineKeyboardButton("🗑️ Delete OLD Files", callback_data=f"clearfiles_{movie_id}")])
        keyboard.append([InlineKeyboardButton("❌ Cancel Batch", callback_data="cancel_batch")])
        
        await _safe_batch_status_edit(
            status_msg, success_msg, parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup(keyboard),
        )

    # ✅ BAS YE 3 LINES YAHAN ADD KARNI HAIN 👇
    except Exception as e:
        stale_session = batch_upload_coordinator._sessions.get(update.effective_user.id)
        if stale_session and stale_session.get("starting") and stale_session.get("kind") == "movie":
            batch_upload_coordinator.mark_failed(update.effective_user.id, stale_session)
        logger.error("Batch ID command failed (%s)", type(e).__name__)
        await _safe_batch_status_edit(
            status_msg, "❌ Movie metadata could not be saved. Please retry."
        )
    finally:
        if 'conn' in locals() and conn:
            close_db_connection(conn)


# ============================================================================
# ✍️ BATCH MANUAL COMMAND (For Custom Names & Details)
# ============================================================================

async def batch_add_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if not is_admin(user_id): return

    if not context.args: 
        await update.message.reply_text(
            "❌ **Galat Format!** Aise use karein:\n\n"
            "`/batch Movie Name, Year, Language, Genre, Category`\n\n"
            "**Example:**\n"
            "`/batch Pink Bra, 2023, Hindi, Adult, Web Series`", 
            parse_mode='Markdown'
        )
        return

    # 1. Parsing Custom Format
    raw_text = " ".join(context.args)
    parts = [p.strip() for p in raw_text.split(',')]
    
    title = parts[0] if len(parts) > 0 else "Unknown Title"
    year = parts[1] if len(parts) > 1 else ""
    language = parts[2] if len(parts) > 2 else "Hindi"
    genre = parts[3] if len(parts) > 3 else "Adult, Drama"
    category = parts[4] if len(parts) > 4 else "Web Series"
    category, content_type = normalize_catalog_labels(
        category=category,
        language=language,
        extra_info="",
        genre=genre,
        title=title,
    )
    
    rating = "N/A"
    plot = "Watch exclusive content on FlimfyBox Premium."
    poster_url = None
    
    # Retrieve stored IMDb ID and cast from user_data (if batchid was used)
    imdb_id = context.user_data.pop('batch_imdb_id', None)
    cast_str = context.user_data.pop('batch_cast', None)
    coordinator_session = batch_upload_coordinator._sessions.get(user_id)
    if (
        not coordinator_session
        or coordinator_session.get("start_failed")
        or coordinator_session.get("kind") != "movie"
        or coordinator_session.get("finalization_started")
    ):
        coordinator_session = batch_upload_coordinator.begin(
            user_id, None, getattr(update, "update_id", None),
            kind="movie", batch_id=str(uuid.uuid4()), starting=True,
        )
    batch_id = coordinator_session["batch_id"]

    status_msg = await update.message.reply_text(f"⏳ Saving '{title}' to Database...", parse_mode='Markdown')

    try:
        trailer_key = await run_async(
            resolve_trailer_key, title, year, imdb_id, content_type, title
        )
        trailer_key = normalize_trailer_key(trailer_key)
        poster_url = normalize_artwork_url(poster_url)
        tmdb_id = await run_async(resolve_tmdb_id_from_imdb, imdb_id, content_type)
    except Exception as exc:
        batch_upload_coordinator.mark_failed(user_id, coordinator_session)
        logger.error("Manual batch metadata lookup failed (%s)", type(exc).__name__)
        await _safe_batch_status_edit(
            status_msg,
            "❌ Metadata lookup failed; no batch was started. Please retry /batch."
        )
        return

    conn = get_db_connection()
    if not conn:
        batch_upload_coordinator.mark_failed(user_id, coordinator_session)
        await _safe_batch_status_edit(
            status_msg,
            "❌ Database unavailable; no batch was started. Please retry /batch."
        )
        return

    try:
        cur = conn.cursor()

        # ✅ FIXED: Quote "cast" because it's a reserved keyword
        existing_id = _find_movie_by_provider_identity(cur, imdb_id, tmdb_id, content_type)
        values = (
            title, imdb_id, tmdb_id, poster_url, year, genre, rating, plot,
            category, content_type, language, cast_str, trailer_key,
        )
        if existing_id:
            cur.execute(
                """
                UPDATE movies
                SET title = %s, imdb_id = COALESCE(%s, movies.imdb_id),
                    tmdb_id = COALESCE(%s, movies.tmdb_id),
                    poster_url = COALESCE(%s, NULLIF(NULLIF(poster_url, ''), 'N/A')), year = %s,
                    genre = %s, rating = %s, description = %s,
                    category = %s, content_type = %s, language = %s,
                    "cast" = COALESCE(%s, "cast"),
                    trailer_key = COALESCE(%s, NULLIF(NULLIF(trailer_key, ''), 'NOT_FOUND'))
                WHERE id = %s
                RETURNING id
                """,
                (*values, existing_id),
            )
        else:
            cur.execute(
                """
                INSERT INTO movies
                    (title, url, imdb_id, tmdb_id, poster_url, year, genre,
                     rating, description, category, content_type, language,
                     "cast", trailer_key)
                VALUES (%s, '', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                values,
            )
        movie_id = cur.fetchone()[0]
        conn.commit()

        cur.execute("SELECT COUNT(*) FROM movie_files WHERE movie_id = %s", (movie_id,))
        file_count = cur.fetchone()[0]
        cur.close()
        close_db_connection(conn)
        conn = None

        async with auto_batch_lock:
            if _has_valid_active_movie_batch() or SUPER_BATCH_SESSION.get("active"):
                batch_upload_coordinator.mark_failed(user_id, coordinator_session)
                await _safe_batch_status_edit(
                    status_msg,
                    "❌ Another batch became active while this request was loading. "
                    "No batch was started. Use /done or /cancelbatch to clear it."
                )
                return
            await run_async(
                _batch_job_create,
                batch_id,
                user_id,
                "movie",
                getattr(update, "update_id", None),
                context.bot.id,
            )
            await run_async(
                _batch_job_update,
                batch_id,
                movie_id=movie_id,
                movie_metadata={
                    "title": title, "year": year, "category": category,
                    "language": language, "identity_reviewed_movie_id": movie_id,
                },
            )

            BATCH_SESSION.update({
                'active': True,
                'movie_id': movie_id,
                'movie_title': title,
                'file_count': file_count,
                'admin_id': user_id,
                'batch_id': batch_id,
                'language': language,
                'category': category,
                'identity_reviewed_movie_id': movie_id,
            })
            batch_upload_coordinator.begin(
                user_id, movie_id, update.update_id,
                kind="movie", batch_id=batch_id,
            )

        # Show cast in confirmation message (if any)
        cast_display = f"👥 **Cast:** {cast_str}\n" if cast_str else ""
        msg_text = (
            f"✅ **Batch Custom Mode Started!**\n\n"
            f"🎬 **Title:** {title}\n"
            f"🆔 **Batch ID:** `{batch_id}`\n"
            f"📅 **Year:** {year}\n"
            f"🎭 **Genre:** {genre}\n"
            f"🗣️ **Language:** {language}\n"
            f"🏷️ **Category:** {category}\n"
            f"{cast_display}"
            f"🚀 **Step 1:** Ab movie/series ki Files (Video/Doc) bhejo.\n"
            f"🖼️ **Step 2:** Poster ke liye koi bhi ek Image bhej do.\n"
            f"✅ **Step 3:** Jab sab ho jaye to `/done` bhejo."
        )

        keyboard = []
        if file_count > 0:
            keyboard.append([InlineKeyboardButton("🗑️ Delete OLD Files", callback_data=f"clearfiles_{movie_id}")])
        keyboard.append([InlineKeyboardButton("❌ Cancel Batch", callback_data="cancel_batch")])
        
        await _safe_batch_status_edit(
            status_msg, msg_text, parse_mode='Markdown',
            reply_markup=InlineKeyboardMarkup(keyboard),
        )

    except Exception as e:
        _reset_movie_batch_session()
        batch_upload_coordinator.mark_failed(user_id, coordinator_session)
        logger.error("Manual batch creation failed (%s)", type(e).__name__)
        await _safe_batch_status_edit(
            status_msg, "❌ Batch could not be created. Please retry /batch."
        )
    finally:
        if conn: close_db_connection(conn)

# ============================================================================
# 🚀 SUPER BATCH SYSTEM (Smart Grouping + Auto Post)
# ============================================================================

async def superbatch_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Super Batch shuru karega"""
    if update.effective_user.id not in ADMIN_IDS:
        return
    session = batch_upload_coordinator.session_for_update(update)
    if not session or session.get("kind") != "super":
        if _has_valid_active_movie_batch():
            active_title = BATCH_SESSION.get("movie_title") or "Unknown Movie"
            owner_id = BATCH_SESSION.get("admin_id")
            if owner_id and owner_id != update.effective_user.id:
                await update.message.reply_text(
                    f"❌ A normal movie batch is active ({active_title}, started by admin {owner_id}).\n"
                    "👉 Wait for them to send /done, or run /cancelbatch to clear it before starting SuperBatch."
                )
            else:
                await update.message.reply_text(
                    f"❌ A normal movie batch is active ({active_title}).\n"
                    "👉 Send /done to finish it or /cancelbatch to abort it before starting SuperBatch."
                )
        else:
            await update.message.reply_text("❌ SuperBatch session could not be reserved. Try again.")
        return
    if session.get("start_update_id") != getattr(update, "update_id", None):
        await update.message.reply_text(
            "❌ A SuperBatch is already collecting files. Finish it with `/superdone` or abort with `/cancelbatch`.",
            parse_mode="Markdown",
        )
        return

    async with auto_batch_lock:
        current_superbatch_id = SUPER_BATCH_SESSION.get("batch_id")
        if _has_valid_active_movie_batch() or (
            SUPER_BATCH_SESSION.get("active")
            and current_superbatch_id != session.get("batch_id")
            and SUPER_BATCH_SESSION.get("status") != "closing"
        ):
            batch_upload_coordinator.mark_failed(update.effective_user.id, session)
            if _has_valid_active_movie_batch():
                active_title = BATCH_SESSION.get("movie_title") or "Unknown Movie"
                await update.message.reply_text(
                    f"❌ A normal movie batch is active ({active_title}).\n"
                    "👉 Send /done to finish it or /cancelbatch to abort it before starting SuperBatch."
                )
            else:
                await update.message.reply_text(
                    "❌ Another batch is collecting files. Finish it with /superdone or abort with /cancelbatch."
                )
            return
        batch_id = session["batch_id"]
        session.update({
            "active": True,
            "admin_id": update.effective_user.id,
            "files": [],
            "status": "starting",
        })
        SUPER_BATCH_SESSION.update({
            "active": True,
            "admin_id": update.effective_user.id,
            "files": session["files"],
            "batch_id": batch_id,
            "status": "starting",
            "closing_update_id": None,
        })
        try:
            await run_async(
                _batch_job_create,
                batch_id,
                update.effective_user.id,
                "super",
                getattr(update, "update_id", None),
                context.bot.id,
            )
        except Exception as exc:
            _reset_superbatch_session(batch_id)
            batch_upload_coordinator.mark_failed(update.effective_user.id, session)
            logger.error(
                "Batch checkpoint creation failed (error_class=%s)",
                type(exc).__name__,
            )
            await update.message.reply_text(
                "❌ Batch could not start because its durable checkpoint was unavailable."
            )
            return

        SUPER_BATCH_SESSION["status"] = "collecting"
        session["status"] = "collecting"
        batch_upload_coordinator.mark_ready(update.effective_user.id, session)
        await update.message.reply_text(
            "🚀 **SUPER BATCH MODE ON!**\n\n"
            f"🆔 Batch ID: `{batch_id}`\n"
            "👉 Ab aap ek sath 50-100 files (alag-alag movies ki) yahan forward kar dein.\n"
            "👉 Bot khud unhe movies ke hisaab se group karega.\n"
            "👉 Jab sab bhej dein, to type karein: `/superdone`",
            parse_mode='Markdown'
        )

# 🎵 SONG FILTER: Superbatch me kabhi-kabhi movie ke saath "Song.mkv" jaisi
# standalone video-song files bhi aa jaati hain, jo galti se movie/episode
# samajh ke DB me save aur channel pe auto-post ho jaati hain. Neeche wala
# helper aisi files ko pehchan ke superbatch collection se hi bahar rakh deta hai.
_SONG_FILENAME_PATTERN = re.compile(
    r'(?i)(?<![a-z0-9])('
    r'video[\s._-]*song|full[\s._-]*song|song[\s._-]*video|title[\s._-]*track|'
    r'lyrical(?:[\s._-]*video)?|jukebox|ost|soundtrack|item[\s._-]*song|'
    r'audio[\s._-]*song|music[\s._-]*video|song'
    r')(?![a-z0-9])'
)
_SONG_MAX_DURATION_SECONDS = 480  # 8 min — extended/unplugged songs bhi cover, real movie/episode kabhi itni chhoti nahi hoti


def _looks_like_song_file(message, record) -> bool:
    """
    True agar filename/caption me koi song-indicator keyword mile ("Video Song",
    "Jukebox", "OST", etc.) YA file bahut chhoti duration (< 5 min) ki video/audio ho —
    dono hi cases me ye asli movie/episode nahi, balki ek standalone song lagti hai.
    """
    text = f"{record.get('file_name') or ''} {record.get('caption') or ''}"
    if _SONG_FILENAME_PATTERN.search(text):
        return True

    media_with_duration = getattr(message, "video", None) or getattr(message, "audio", None)
    duration = getattr(media_with_duration, "duration", 0) or 0
    if duration and duration < _SONG_MAX_DURATION_SECONDS:
        return True

    return False


async def _collect_superbatch_file(message):
    """Telegram file ka raw data + local evidence ek consistent record mein collect karta hai."""
    if not message or not (message.document or message.video or message.audio):
        return None

    media = message.document or message.video or message.audio
    evidence = await extract_same_file_evidence(message)
    thumb = getattr(media, "thumbnail", None) or getattr(media, "thumb", None)

    return {
        "file_id": getattr(media, "file_id", None),
        "file_unique_id": getattr(media, "file_unique_id", None),
        "file_name": evidence["filename_raw"] or getattr(media, "file_name", None) or "File",
        "file_size": getattr(media, "file_size", 0) or 0,
        "caption": evidence["caption_raw"],
        "thumb_id": getattr(thumb, "file_id", None) if thumb else None,
        "message_obj": message,
        "caption_evidence": evidence["caption_evidence"],
        "filename_evidence": evidence["filename_evidence"],
        "forward_source": evidence.get("forward_source"),
    }


async def superbatch_listener(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Compatibility listener; active wiring pm_file_listener ko use karti hai."""
    session = batch_upload_coordinator.session_for_update(update)
    if not session or session.get("kind") != "super" or not session.get("active"):
        return
    session = await batch_upload_coordinator.wait_until_ready(
        update.effective_user.id, session
    )
    record = await _collect_superbatch_file(update.effective_message)
    if not record:
        return
    try:
        item_id = await run_async(
            _batch_item_create,
            session["batch_id"],
            getattr(update, "update_id", None),
            update.effective_message,
            record,
        )
    except Exception as exc:
        logger.error(
            "SuperBatch file was not acknowledged (error_class=%s)",
            type(exc).__name__,
        )
        await update.effective_message.reply_text(
            "❌ File checkpoint failed; please resend this file."
        )
        return
    record["batch_item_id"] = item_id
    record["update_id"] = update.update_id
    session["files"].append(record)
    count = len(session["files"])
    if count % 10 == 0:
        await update.effective_message.reply_text(f"📥 Received {count} files so far...")


async def superbatch_done(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    admin_id = update.effective_user.id
    session = batch_upload_coordinator.session_for_update(update)
    if not session:
        await _safe_batch_reply(update.message, "❌ Koi active SuperBatch nahi hai!")
        return
    session = await batch_upload_coordinator.wait_until_ready(admin_id, session)
    if (
        not session
        or session.get("kind") != "super"
        or session.get("start_failed")
        or not session.get("active")
    ):
        await _safe_batch_reply(update.message, "❌ Koi active SuperBatch nahi hai!")
        return
    if not batch_upload_coordinator.claim_finalization(admin_id, session):
        return

    await batch_upload_coordinator.wait_for_prior_uploads(admin_id, session)
    batch_id = session.get("batch_id")
    _RECOVERED_BATCH_IDS.discard(batch_id)
    closing_update_id = session.get("closing_update_id")
    files = list(session.get("files") or [])
    session["active"] = False
    session["status"] = "queued"
    session["files"] = files
    if SUPER_BATCH_SESSION.get("batch_id") == batch_id:
        SUPER_BATCH_SESSION.update({
            "active": False, "admin_id": None, "files": [],
            "batch_id": None, "status": "idle", "closing_update_id": None,
        })
    status_msg = await _safe_batch_reply(
        update.message,
        f"✅ Batch `{batch_id}` accepted with {len(files)} files. "
        "It will process after the current batch finishes.",
        parse_mode="Markdown",
    )
    succeeded = False
    try:
        # Mark queued finalizations durable before waiting on the processing
        # lock. The heartbeat keeps this lease alive if the current batch is large.
        await run_async(
            _batch_job_update,
            batch_id,
            status="processing",
            closing_update_id=closing_update_id,
            lease_owner=BATCH_PROCESS_ID,
        )
        async with _SUPERBATCH_FINALIZATION_LOCK:
            await run_async(
                _batch_job_update,
                batch_id,
                status="processing",
                closing_update_id=closing_update_id,
                lease_owner=BATCH_PROCESS_ID,
            )
            session["status"] = "processing"
            await _superbatch_done_impl(
                update, context, batch_id=batch_id, files=files,
                status_msg=status_msg,
            )
            succeeded = True
    except Exception as exc:
        logger.error(
            "SuperBatch finalization failed (batch_id=%s, error_class=%s)",
            batch_id,
            type(exc).__name__,
        )
        try:
            await run_async(
                _batch_job_update,
                batch_id,
                status="failed",
                lease_owner=None,
            )
        except Exception as checkpoint_exc:
            logger.error(
                "Could not persist SuperBatch failure (error_class=%s)",
                type(checkpoint_exc).__name__,
            )
        try:
            await _safe_batch_reply(
                update.message,
                "❌ SuperBatch processing stopped unexpectedly. "
                "Use /batchstatus with the batch ID to inspect recoverable files."
            )
        except Exception as reply_exc:
            logger.warning(
                "SuperBatch failure message could not be sent (error_class=%s)",
                type(reply_exc).__name__,
            )
    finally:
        try:
            if succeeded:
                await run_async(_batch_job_finish, batch_id, admin_id)
            else:
                await run_async(
                    _batch_job_update,
                    batch_id,
                    status="failed",
                    lease_owner=None,
                )
        except Exception as exc:
            logger.error(
                "Could not finalize SuperBatch checkpoint (error_class=%s)",
                type(exc).__name__,
            )
        if SUPER_BATCH_SESSION.get("batch_id") == batch_id:
            SUPER_BATCH_SESSION.update({
                "active": False, "admin_id": None, "files": [],
                "batch_id": None, "status": "idle", "closing_update_id": None,
            })
        batch_upload_coordinator.finish(admin_id, session)


async def _mark_superbatch_item_failed(item_id, exc, stage=None):
    """A broken checkpoint must not abort the remaining movies/files."""
    if not item_id:
        return
    try:
        current = await asyncio.wait_for(run_async(_batch_item_fetch, item_id), timeout=10)
        if not current or current[12] in ("succeeded", "skipped", "unrecoverable"):
            return
        uncertain = len(current) > 18 and current[18] is not None
        await asyncio.wait_for(run_async(
            _batch_item_update, item_id,
            state="unrecoverable" if uncertain else "failed",
            stage=stage or current[13],
            error_class="StorageCopyOutcomeUnknown" if uncertain else type(exc).__name__,
            error_detail=str(exc)[:500] if type(exc).__name__ == "AmbiguousMovieIdentity" else "SuperBatch stage failed or timed out; confirmed copies retained",
        ), timeout=10)
    except Exception as checkpoint_exc:
        logger.error("SuperBatch failure checkpoint unavailable item=%s (%s)", item_id, type(checkpoint_exc).__name__)


async def _prepare_superbatch_movie(representative, display_name):
    from catalog_identity import evidence_conflict, AmbiguousMovieIdentity
    conflict = evidence_conflict(representative.get('caption_evidence', {}), representative.get('filename_evidence', {}))
    if conflict:
        raise AmbiguousMovieIdentity(conflict + "; use /batchid <IMDb ID>")
    try:
        reconciled = await asyncio.wait_for(reconcile_evidence_with_gemini(
            representative.get('caption_evidence', {}),
            representative.get('filename_evidence', {}),
            caption_raw=representative.get('caption', ''),
            filename_raw=representative.get('file_name', ''),
            forward_source=representative.get('forward_source'),
        ), timeout=SUPERBATCH_IDENTITY_TIMEOUT_SECONDS)
    except asyncio.TimeoutError:
        logger.warning("SuperBatch identity timed out; using local evidence: %s", display_name)
        reconciled = _local_evidence_fallback(
            representative.get('caption_evidence', {}),
            representative.get('filename_evidence', {}),
            representative.get('forward_source'),
        )
    return await asyncio.wait_for(_core_movie_processor(
        representative.get('caption') or representative.get('file_name') or display_name,
        reconciled_data=reconciled,
    ), timeout=SUPERBATCH_MOVIE_TIMEOUT_SECONDS)


async def _save_one_superbatch_file(item, context, movie_state):
    movie_id = movie_state["movie_id"]
    item_id = item.get("batch_item_id")
    if item_id and not await run_async(_batch_item_claim, item_id):
        item_state = await run_async(_batch_item_fetch, item_id)
        if not item_state or item_state[12] in ("skipped", "unrecoverable"):
            return None
        if item_state[12] != "succeeded":
            logger.warning(
                "SuperBatch item claim unavailable (item_id=%s)",
                item_id,
            )
            return None
    else:
        await run_async(
            _batch_item_update,
            item_id,
            state="processing",
            stage="movie_db_committed",
            movie_id=movie_id,
        ) if item_id else None

    return await _pm_save_file(
        item["message_obj"], context, item_id, batch_state=movie_state
    )


async def _save_superbatch_files(movie_files, context, movie_state, progress=None):
    saved_labels = []
    for index, item in enumerate(movie_files, 1):
        item_id = item.get("batch_item_id")
        if progress:
            try:
                await asyncio.wait_for(progress(index, len(movie_files)), timeout=10)
            except Exception as progress_exc:
                logger.warning(
                    "SuperBatch progress update failed (error_class=%s)",
                    type(progress_exc).__name__,
                )
        try:
            # The five-minute limit is for identity/metadata only. Saving has
            # its own Telegram and database I/O timeouts, so do not cancel the
            # whole save and mark it failed while an underlying worker can
            # still finish a copy or commit.
            label = await _save_one_superbatch_file(item, context, movie_state)
            if label:
                saved_labels.append(label)
        except Exception as exc:
            logger.error(
                "SuperBatch file failed (item_id=%s, error_class=%s)",
                item_id,
                type(exc).__name__,
            )
            await _mark_superbatch_item_failed(item_id, exc)
        await asyncio.sleep(0.5)
    return saved_labels


async def _superbatch_done_impl(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    *,
    batch_id,
    files,
    status_msg=None,
):
    """
    Superbatch ka kaam:
      1. Files ko movie ke hisaab se group karo
      2. Har movie ke liye _core_movie_processor (Phase 1) → local movie state banao
      3. Har file ke liye _pm_save_file (Phase 2) — pm_file_listener ka exact same code
      4. Post karo channel pe
    """
    if not files:
        await _safe_batch_status_edit(status_msg, "❌ Koi file nahi mili!")
        return

    await _safe_batch_status_edit(
        status_msg, f"🔄 **{len(files)} files group ho rahi hain...**",
        parse_mode='Markdown',
    )

    # ── STEP 1: CONSERVATIVE LOCAL GROUPING ─────────────────────────────
    # Gemini grouping ke baad identity reconcile karega. Isliye grouping yahan
    # exact/very-high-confidence aur ambiguity-safe rules se hoti hai.
    grouped_movies = _build_superbatch_groups(files)

    total_movies = len(grouped_movies)
    await _safe_batch_status_edit(
        status_msg,
        f"✅ **Files grouped into {total_movies} unique movies!**\n\n"
        "🚀 Auto-Processing & Posting starts now...",
        parse_mode='Markdown',
    )

    success_movies = 0
    total_files_saved = 0           # 👈 NAYA: Kitni files save hui uski ginti
    movies_posted_list = []         # 👈 NAYA: Jo movies post hui unki list
    channel_post_errors = []        # Channel post failures surface karne ke liye
    channels = get_storage_channels()
    identification_timeout = globals().get(
        "SUPERBATCH_IDENTIFICATION_TOTAL_TIMEOUT_SECONDS", 300
    )

    for i, (group_key, movie_files) in enumerate(grouped_movies.items(), 1):
        async def update_movie_status(text, **kwargs):
            try:
                return await asyncio.wait_for(
                    _safe_batch_status_edit(status_msg, text, **kwargs),
                    timeout=10,
                )
            except Exception as status_exc:
                logger.warning(
                    "Movie progress update failed (error_class=%s)",
                    type(status_exc).__name__,
                )
                return False

        async def mark_movie_files_failed(exc, stage=None):
            for item in movie_files:
                try:
                    await asyncio.wait_for(
                        _mark_superbatch_item_failed(
                            item.get("batch_item_id"), exc, stage
                        ),
                        timeout=20,
                    )
                except Exception as checkpoint_exc:
                    logger.warning(
                        "Movie failure checkpoint delayed (error_class=%s)",
                        type(checkpoint_exc).__name__,
                    )

        try:
            representative = _select_representative_file(movie_files)
            display_name = representative.get('display_title', group_key)
            await update_movie_status(
                f"⚙️ Processing Movie {i}/{total_movies}...\n"
                f"🎬 Name: {display_name}\nStage: identity & metadata",
            )

            image_bytes = None
            if representative.get('thumb_id'):
                try:
                    # Thumbnail multimodal analysis abhi intentionally disabled hai.
                    image_bytes = None
                except Exception:
                    image_bytes = None

            # Exactly ONE Gemini reconciliation per finalized group, using the
            # most complete same-file caption+filename evidence packet. The
            # five-minute deadline applies only to identity and metadata.
            result = await asyncio.wait_for(
                _prepare_superbatch_movie(representative, display_name),
                timeout=identification_timeout,
            )

            if not result:
                logger.warning(f"Superbatch: '{display_name}' process nahi ho paya, skip kar raha hoon.")
                await mark_movie_files_failed(
                    ValueError("Movie identity unresolved"), "identity_reconciliation"
                )
                continue

            movie_id   = result['movie_id']
            title      = result['title']
            year       = result['year']
            genre      = result['genre']
            rating     = result['rating']
            plot       = result['plot']
            category   = result['category']
            movie_lang = result['movie_lang']
            poster_url = result['poster_url']
            imdb_id    = result['imdb_id']

            # Each finalizer owns its own state; concurrent batches must never
            # change the shared manual `/batch` session used by the PM listener.
            movie_state = {
                'active':      True,
                'movie_id':    movie_id,
                'movie_title': title,
                'file_count':  0,
                'admin_id':    update.effective_user.id,
                'batch_id':    batch_id,
                'year':        str(year) if year else '',
                'category':    category,
                'language':    movie_lang,
                'extracted_thumb': None,
            }

            # ── STEP 3: Har file ke liye unified Phase 2 saver ───────────────
            async def file_progress(index, total):
                # Avoid a Telegram edit per file on large episode collections.
                if index == 1 or index % 5 == 0 or index == total:
                    await update_movie_status(
                        f"⚙️ Processing Movie {i}/{total_movies}...\n"
                        f"🎬 Name: {title}\n📁 Saving file {index}/{total}",
                    )

            saved_labels = await _save_superbatch_files(
                movie_files, context, movie_state, progress=file_progress
            )

            if not saved_labels:
                logger.warning(f"Superbatch: '{display_name}' — koi file save nahi ho paya")
                continue
            total_files_saved += len(saved_labels)

            # 🚫 AI Alias Generation OFF — Flask Web App mein Google Suggest + pg_trgm handles typos
            # generate_basic_aliases() bhi hata diya — DB clean rahega
            aliases = []
            alias_count = 0
            
            # --- POSTER PROCESSING (Landscape Blur Effect) ---
            raw_photo = poster_url if (poster_url and poster_url != 'N/A' and poster_url.startswith('http')) else None
            
            if not raw_photo and image_bytes:
                raw_photo = image_bytes
                
            # 👇 NAYA LOGIC: अगर ओरिजिनल इमेज (poster) नहीं मिली, तो इस मूवी को पोस्ट मत करो
            if not raw_photo:
                logger.warning(f"⚠️ Post Skipped: '{title}' के लिए कोई इमेज नहीं मिली।")
                continue  # 'continue' का मतलब है ये चैनल/फोरम में पोस्ट किए बिना अगली मूवी पर चला जायेगा
                
            # अगर असली इमेज है, तभी लैंडस्केप पोस्टर बनाओ
            await update_movie_status(
                f"⚙️ Processing Movie {i}/{total_movies}...\n🎬 Name: {title}\nStage: channel post"
            )
            photo_to_send = await asyncio.wait_for(make_landscape_poster(raw_photo), timeout=15)

            # 🛑 100% SAFE HTML CAPTION + RANDOM STYLES
            safe_rating = rating if rating else "N/A"
            safe_genre = genre if genre else "Unknown"

            res_set = set()
            for lbl in saved_labels:
                match = re.search(r'(\d{3,4}p)', lbl)
                if match:
                    res_set.add(match.group(1))
            # file_names se bhi try karo agar label mein nahi mila
            if not res_set:
                for f in movie_files:
                    match = re.search(r'(\d{3,4}p)', str(f.get('file_name', '')).lower())
                    if match:
                        res_set.add(match.group(1))
            res_list = sorted(list(res_set), key=lambda x: int(x.replace('p','')), reverse=True)
            dynamic_res = " | ".join(res_list) if res_list else "HD"
            
            caption = build_cinema_channel_caption(
                title=title,
                year=year,
                genre=safe_genre,
                language=movie_lang if movie_lang else 'Hindi',
                resolutions=res_list or dynamic_res,
                rating=safe_rating,
            )

            # --- SECURE LINK & BUTTONS (As it was) ---
            secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"

            post_keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
                [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
            ])

            # --- TARGET CHANNEL SELECTION (New System) ---
            target_channels, is_anime_target = _resolve_post_target_channels(
                category=category,
                genre=genre,
                language=movie_lang,
            )
            post_content_type = (
                "anime" if is_anime_target
                else ("series" if "series" in str(category or "").lower() else "movies")
            )

            # 👇 YAHAN SE MAIN CHANNEL PAR BHEJNE KA ASLI LOGIC SHURU HOTA HAI 👇
            
            # --- THE "NINJA FIX" --- 
            # Pehle decide karte hain ki photo kya bhejna hai
            is_bytes = hasattr(photo_to_send, 'read')
            current_media = photo_to_send
            
            uploaded_file_id = None # Isme Telegram ki File ID store hogi
            posted_any = False

            # 👇 PER-CHANNEL DUPLICATE CHECK — same target channel me 7 din me post hui ho to skip 👇
            if target_channels and await asyncio.wait_for(
                run_async(is_movie_posted_recently, movie_id, days=7, channel_ids=target_channels),
                timeout=15
            ):
                logger.info(f"⏭️ Skipping '{title}' (already posted within the last 7 days in target channel(s) {target_channels}).")
                continue
            
            if target_channels:
                for chat_id_str in target_channels: 
                    try:
                        chat_id = int(chat_id_str)

                        sent_msg = None
                        
                        # Agar humare pass pehle se ID hai, toh file upload nahi karni
                        if uploaded_file_id:
                            sent_msg = await asyncio.wait_for(context.bot.send_photo(
                                chat_id=chat_id,
                                photo=uploaded_file_id, # 👈 Direct ID
                                caption=caption,
                                parse_mode='HTML',
                                reply_markup=post_keyboard
                            ), timeout=35)
                        else:
                            # Pehli baar upload karna hai (Bytes se)
                            if is_bytes:
                                current_media.seek(0) # File pointer ko shuru me laao
                                
                            sent_msg = await asyncio.wait_for(context.bot.send_photo(
                                chat_id=chat_id,
                                photo=current_media, # 👈 Actual bytes
                                caption=caption,
                                parse_mode='HTML',
                                reply_markup=post_keyboard
                            ), timeout=35)
                            # Ek baar upload hone ke baad, Telegram se permanent File ID save karlo
                            if sent_msg and sent_msg.photo:
                                uploaded_file_id = sent_msg.photo[-1].file_id 
                                
                        # ✅ DB me save karna zaroori hai taaki baad me /restore kaam kare
                        if sent_msg:
                            posted_any = True
                            ch_name = sent_msg.chat.title if sent_msg.chat else "Unknown"
                            await asyncio.wait_for(run_async(save_post_to_db,
                                movie_id, chat_id, sent_msg.message_id, "FlimfyBoxBot", caption, 
                                uploaded_file_id or poster_url, "photo", post_keyboard.to_dict(), None, post_content_type,
                                movie_name=title, imdb_id=imdb_id, tmdb_id=None, channel_name=ch_name
                            ), timeout=20)
                            await asyncio.sleep(1.5)
                            
                    except Exception as e:
                        logger.error(f"❌ Failed to post '{title}' in channel {chat_id_str}: {e}")
                        channel_post_errors.append(f"{title} ({chat_id_str}): {str(e)[:80]}")

            if posted_any:
                success_movies += 1
                movies_posted_list.append(title)
            await asyncio.sleep(2) # Flood limit se bachne ke liye delay

        except Exception as exc:
            logger.error(
                "SuperBatch movie failed (error_class=%s)",
                type(exc).__name__,
            )
            await mark_movie_files_failed(exc)
            continue

    # 📝 NAYA: List format banana
    posted_names = _superbatch_posted_summary(movies_posted_list)

    try:
        batch_snapshot = await asyncio.wait_for(run_async(
            _batch_job_snapshot, batch_id, update.effective_user.id
        ), timeout=15)
    except Exception as exc:
        logger.warning("Final batch snapshot unavailable (%s)", type(exc).__name__)
        batch_snapshot = None
    saved_count = batch_snapshot[6] if batch_snapshot else total_files_saved
    failed_count = batch_snapshot[8] if batch_snapshot else "unknown"
    unrecoverable_count = batch_snapshot[9] if batch_snapshot else "unknown"
    skipped_count = batch_snapshot[7] if batch_snapshot else "unknown"
    pending_count = (
        batch_snapshot[10] + batch_snapshot[11]
        if batch_snapshot and len(batch_snapshot) > 11 else "unknown"
    )
    automatic_retry_count = globals().get("AUTO_BATCH_MAX_ATTEMPTS", 5)

    post_error_block = ""
    if channel_post_errors:
        shown_errors = "\n".join(
            f"• <code>{html_escape(err)}</code>"
            for err in channel_post_errors[:5]
        )
        post_error_block = f"\n\n⚠️ <b>Channel Post Errors ({len(channel_post_errors)}):</b>\n{shown_errors}"

    # 🎉 NAYA: Final Message (HTML format me)
    final_text = (
        f"🎉 <b>SUPER BATCH COMPLETED!</b>\n\n"
        f"🆔 <b>Batch ID:</b> {batch_id}\n"
        f"💾 <b>Total Files Saved in DB:</b> {saved_count}\n"
        f"⏭️ <b>Skipped:</b> {skipped_count} | "
        f"❌ <b>Failed:</b> {failed_count} | "
        f"⏳ <b>Queued auto-resume:</b> {pending_count} | "
        f"⚠️ <b>Unrecoverable:</b> {unrecoverable_count}\n"
        f"🚀 <b>Movies/Series Auto-Posted:</b> {len(movies_posted_list)}/{total_movies}\n\n"
        f"<b>📑 Posted List:</b>\n{posted_names}{post_error_block}\n\n"
        f"Temporary failures retry automatically (up to {automatic_retry_count} attempts); "
        "pending files resume automatically.\n"
        f"Inspect: <code>/batchstatus {batch_id}</code>\n"
        f"Optional manual retry: <code>/batchretry {batch_id}</code>"
    )

    if not await _safe_batch_status_edit(status_msg, final_text, parse_mode='HTML'):
        await _safe_batch_reply(update.message, final_text, parse_mode='HTML')

def _superbatch_posted_summary(titles):
    """Keep completion below Telegram's limit, even for hundreds of movies."""
    lines = []
    size = 0
    for title in titles:
        line = "🔹 " + html_escape(str(title)[:120])
        line_size = len(line.encode('utf-16-le')) // 2
        if size + line_size > 2400:
            break
        lines.append(line)
        size += line_size + 1
    if len(lines) < len(titles):
        lines.append(f"… aur {len(titles) - len(lines)} titles")
    return "\n".join(lines) or "Koyi nayi movie post nahi hui."


# ==============================================================================
# 🎯 CORE MOVIE PROCESSOR — PM FILE LISTENER KA DIL
# ==============================================================================
# Yeh function ek "engine" hai.
# pm_file_listener aur superbatch_done DONO isko call karte hain.
# Iska matlab: superbatch ko wahi accuracy milegi jo pm_file_listener ko milti hai.
#
# Flow: raw_text + image_bytes
#         → Gemini AI  (title, year, language, category extract)
#         → TMDB       (HD poster, genre, rating, plot)
#         → IMDb       (cast)
#         → DB INSERT  (pm_file_listener wala COMPLETE ON CONFLICT logic)
#         → Returns dict with movie_id aur saari details
# ==============================================================================
def _set_batch_db_limits(conn):
    """Bound lock/query waits for this transaction, without changing migrations."""
    cur = conn.cursor()
    try:
        cur.execute("SET LOCAL statement_timeout = '30s'")
        cur.execute("SET LOCAL lock_timeout = '5s'")
    finally:
        cur.close()


async def _optional_movie_lookup(function, *args, default=None):
    try:
        return await asyncio.wait_for(run_async(function, *args), timeout=12)
    except Exception as exc:
        logger.warning("Optional movie lookup %s skipped (%s)", function.__name__, type(exc).__name__)
        return default


_metadata_refresh_pending = set()
_metadata_refresh_last_attempt = {}


async def _refresh_existing_movie_metadata(movie):
    """Refresh missing artwork in the background, at most once per hour per title."""
    movie_id = movie.get('movie_id')
    if not movie_id or not movie.get('imdb_id'):
        return
    if normalize_artwork_url(movie.get('poster_url')) and normalize_trailer_key(movie.get('trailer_key')):
        return
    now = time.monotonic()
    if movie_id in _metadata_refresh_pending or now - _metadata_refresh_last_attempt.get(movie_id, -3600) < 3600:
        return
    if len(_metadata_refresh_pending) >= 4:
        return
    _metadata_refresh_pending.add(movie_id)
    if len(_metadata_refresh_last_attempt) >= 4096:
        _metadata_refresh_last_attempt.clear()
    _metadata_refresh_last_attempt[movie_id] = now
    try:
        await run_async(auto_fetch_and_update_metadata, movie_id, movie.get('title', ''))
    except Exception as exc:
        logger.warning("Metadata refresh failed for movie %s: %s", movie_id, type(exc).__name__)
    finally:
        _metadata_refresh_pending.discard(movie_id)


async def _core_movie_processor(raw_text: str, image_bytes: bytes = None, reconciled_data: dict = None) -> dict:
    """
    Ek jagah se sab kuch. Returns movie dict ya None agar fail ho.
    """
    # --- STEP 1: Reconciled identity (ya legacy Gemini fallback) ---
    if reconciled_data:
        ai_data = reconciled_data
    else:
        ai_data = await get_movie_name_from_caption(raw_text, image_bytes)
        
    movie_name = ai_data.get("title", "UNKNOWN")
    movie_year = ai_data.get("year", "")
    movie_lang = ai_data.get("language", "")
    extra_info = ai_data.get("extra_info", "")
    gemini_category = ai_data.get("category", "")

    if movie_name == "UNKNOWN" or len(movie_name) < 2:
        return None

    from catalog_identity import find_existing_upload, media_kind, release_year, AmbiguousMovieIdentity
    existing = await run_async(find_existing_upload, get_db_connection, close_db_connection, ai_data)
    if existing:
        asyncio.create_task(_refresh_existing_movie_metadata(existing))
        return existing

    # --- STEP 2: TMDB + IMDb METADATA ---
    # This ingestion path never consumes seasons_data. Fetching every episode
    # of a long-running series can otherwise take minutes before saving a file.
    metadata = await asyncio.wait_for(
        run_async(fetch_movie_metadata, movie_name, movie_year, movie_lang, False, gemini_category, False),
        timeout=40,
    )
    if metadata:
        title, year, poster_url, genre, imdb_id, rating, plot, category, seasons_data = metadata
        expected_kind = media_kind(gemini_category, extra_info)
        actual_kind = media_kind(category)
        if (release_year(movie_year) and release_year(year) != release_year(movie_year)) or (
            expected_kind and actual_kind and expected_kind != actual_kind
        ):
            raise AmbiguousMovieIdentity("Provider result conflicts with the file year or Movie / Series type; use /batchid <IMDb ID>")

    else:
        raise AmbiguousMovieIdentity("No unique provider match. File retained for identity review; use /batchstatus and /batchresolve.")
    if not imdb_id:
        raise AmbiguousMovieIdentity("Provider identity is missing. Review the title before attaching files.")

    # Gemini may explicitly identify anime/cartoon, but a generic Animation
    # genre is not sufficient evidence (Disney/Pixar must not become Anime).
    cat_lower = str(gemini_category or "").lower()
    if "anime" in cat_lower or "cartoon" in cat_lower:
        category = "Anime"
    category, content_type = normalize_catalog_labels(
        category=category,
        language=movie_lang,
        extra_info=extra_info,
        genre=genre,
        title=title,
    )

    # --- STEP 3: IMDb CAST ---
    cast_str, trailer_key, artwork, tmdb_id = await asyncio.gather(
        _optional_movie_lookup(fetch_cast_from_imdb, imdb_id, 5, default="")
        if imdb_id else asyncio.sleep(0, result=""),
        _optional_movie_lookup(resolve_trailer_key, title, year, imdb_id, content_type, movie_name),
        _optional_movie_lookup(fetch_tmdb_artwork, title, year, imdb_id, content_type, default=(None, None)),
        _optional_movie_lookup(resolve_tmdb_id_from_imdb, imdb_id, content_type),
    )
    artwork_poster_url, backdrop_poster_url = artwork
    poster_url = normalize_artwork_url(poster_url)
    artwork_poster_url = normalize_artwork_url(artwork_poster_url)
    backdrop_poster_url = normalize_artwork_url(backdrop_poster_url)
    trailer_key = normalize_trailer_key(trailer_key)
    if artwork_poster_url and not poster_url:
        poster_url = artwork_poster_url

    # --- STEP 4: DB INSERT (pm_file_listener ka EXACT ON CONFLICT logic) ---
    if not imdb_id:  # Fix for empty string violating unique constraint
        imdb_id = None

    def persist_movie():
        conn = get_db_connection()
        if not conn:
            return None

        try:
            _set_batch_db_limits(conn)
            cur = conn.cursor()
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(LOWER(BTRIM(%s))))", (title,))
            existing_id = _find_movie_by_provider_identity(cur, imdb_id, tmdb_id, content_type)
            if not existing_id and _has_compatible_title_candidate(
                cur, title, year, content_type
            ):
                logger.warning(
                    "Holding movie ingestion for unresolved exact-title candidate: '%s' (%s)",
                    title,
                    year or "no year",
                )
                raise AmbiguousMovieIdentity("A matching catalogue entry appeared during lookup. Review the existing identity before retrying.")

            movie_values = (
                title, imdb_id, tmdb_id, poster_url, backdrop_poster_url, year,
                genre, rating, plot, category, content_type, movie_lang,
                extra_info, cast_str, trailer_key,
            )
            if existing_id:
                cur.execute(
                    """
                    UPDATE movies
                    SET imdb_id = COALESCE(%s, imdb_id),
                        tmdb_id = COALESCE(%s, tmdb_id),
                        poster_url = CASE
                            WHEN %s IS NOT NULL AND (
                                poster_url IS NULL OR BTRIM(poster_url) = '' OR
                                LOWER(BTRIM(poster_url)) IN ('n/a','na','none','null','not_found','unknown') OR
                                poster_url !~* '^https?://'
                            ) THEN %s ELSE poster_url END,
                        backdrop_poster_url = CASE
                            WHEN %s IS NOT NULL AND (
                                backdrop_poster_url IS NULL OR BTRIM(backdrop_poster_url) = '' OR
                                LOWER(BTRIM(backdrop_poster_url)) IN ('n/a','na','none','null','not_found','unknown') OR
                                backdrop_poster_url !~* '^https?://'
                            ) THEN %s ELSE backdrop_poster_url END,
                        trailer_key = CASE
                            WHEN %s IS NOT NULL THEN %s
                            WHEN LOWER(BTRIM(COALESCE(trailer_key, ''))) IN
                                 ('n/a','na','none','null','not_found','unknown')
                                THEN NULL
                            WHEN trailer_key !~ '^[A-Za-z0-9_-]{11}$' THEN NULL
                            ELSE trailer_key END,
                        category = CASE
                            WHEN %s IS NULL THEN category
                            WHEN LOWER(BTRIM(%s)) IN ('movie','movies','web series','tv series')
                                 AND NULLIF(BTRIM(category), '') IS NOT NULL
                                THEN category
                            ELSE %s END,
                        content_type = COALESCE(%s, content_type),
                        updated_at = NOW()
                    WHERE id = %s
                    RETURNING id
                    """,
                    (
                        imdb_id, tmdb_id,
                        poster_url, poster_url,
                        backdrop_poster_url, backdrop_poster_url,
                        trailer_key, trailer_key,
                        category, category, category,
                        content_type, existing_id,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO movies
                        (title, url, imdb_id, tmdb_id, poster_url, backdrop_poster_url,
                         year, genre, rating, description, category, content_type,
                         language, extra_info, "cast", trailer_key)
                    VALUES (%s, '', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    movie_values,
                )
            movie_id = cur.fetchone()[0]
            conn.commit()
            cur.close()

            return {
                'movie_id':   movie_id,
                'title':      title,
                'year':       year,
                'genre':      genre,
                'rating':     rating,
                'plot':       plot,
                'category':   category,
                'movie_lang': movie_lang,
                'poster_url': poster_url,
                'backdrop_poster_url': backdrop_poster_url,
                'imdb_id':    imdb_id,
                'tmdb_id':    tmdb_id,
                'cast_str':   cast_str,
            }
        except ValueError as e:
            conn.rollback()
            raise AmbiguousMovieIdentity(str(e)) from e
        except Exception as e:
            logger.error(f"_core_movie_processor DB Error: {e}")
            if conn: conn.rollback()
            return None
        finally:
            close_db_connection(conn)

    return await run_async(persist_movie)


# ==============================================================================
# 📤 _pm_save_file — pm_file_listener ka Phase 2 (ek jagah, sab use karein)
# superbatch_done bhi isko call karta hai — alag/duplicate code nahi
# ==============================================================================
_FILE_SAVE_LOCKS = {}
_FILE_SAVE_LOCKS_GUARD = asyncio.Lock()


def _precheck_batch_file(movie_id, file_unique_id, file_id, label, extra):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable for file precheck")
    try:
        _set_batch_db_limits(conn)
        existing_file = _find_existing_movie_file(conn, movie_id, file_unique_id, file_id)
        rejected, existing = (False, None) if existing_file else is_downgrade(movie_id, label, extra, conn)
        return existing_file, rejected, existing
    finally:
        close_db_connection(conn)


def _commit_batch_file(movie_id, label, file_size, url, backups, language, extra, unique_id, file_id):
    # The worker owns its connection through completion, even if its awaiting
    # coroutine times out. Never return a connection while a thread is using it.
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable for file save")
    try:
        _set_batch_db_limits(conn)
        movie_file_id = upsert_movie_file(
            conn, movie_id, label, file_size, url, backups, language, extra,
            unique_id, file_id=file_id,
        )
        deleted = 0
        try:
            _set_batch_db_limits(conn)
            deleted, _labels = auto_upgrade_delete(
                movie_id, label, extra, conn, new_languages=language
            )
        except Exception as exc:
            logger.warning("Batch quality cleanup skipped (%s)", type(exc).__name__)
        return movie_file_id, deleted
    finally:
        close_db_connection(conn)


async def _pm_save_file(
    message, context, batch_item_id=None, *, batch_state=None
) -> str | None:
    media = getattr(message, "document", None) or getattr(message, "video", None)
    identity = (
        getattr(media, "file_unique_id", None)
        or getattr(media, "file_id", None)
        or (f"batch-item:{batch_item_id}" if batch_item_id else None)
    )
    if not identity:
        return await _pm_save_file_locked(
            message, context, batch_item_id, batch_state=batch_state
        )

    async with _FILE_SAVE_LOCKS_GUARD:
        slot = _FILE_SAVE_LOCKS.get(identity)
        if slot is None:
            slot = {"lock": asyncio.Lock(), "users": 0}
            _FILE_SAVE_LOCKS[identity] = slot
        slot["users"] += 1
    try:
        async with slot["lock"]:
            return await _pm_save_file_locked(
                message, context, batch_item_id, batch_state=batch_state
            )
    finally:
        async with _FILE_SAVE_LOCKS_GUARD:
            slot["users"] -= 1
            if slot["users"] == 0:
                _FILE_SAVE_LOCKS.pop(identity, None)


async def _pm_save_file_locked(
    message, context, batch_item_id=None, *, batch_state=None
) -> str | None:
    """
    Unified Phase 2 saver. Gemini bilkul use nahi hota.
    Caption aur raw filename separately parse hote hain, field-wise merge hota hai,
    downgrade upload se PEHLE block hota hai, phir storage copy + DB upsert hota hai.
    """
    session_state = batch_state if batch_state is not None else BATCH_SESSION
    media = message.document or message.video
    if not media:
        logger.error("_pm_save_file: Unsupported media type")
        if batch_item_id:
            await run_async(
                _batch_item_update, batch_item_id,
                state="failed", stage="accepted",
                error_class="UnsupportedMedia",
                error_detail="Batch item has no supported document or video",
            )
        return None

    movie_id = session_state.get('movie_id')
    if not movie_id:
        logger.error("_pm_save_file: BATCH_SESSION movie_id missing")
        if batch_item_id:
            await run_async(
                _batch_item_update, batch_item_id,
                state="failed", stage="identity_reconciliation",
                error_class="MissingMovieIdentity",
                error_detail="The batch item has no resolved movie_id",
            )
        return None

    file_name = getattr(media, 'file_name', None) or "File"
    file_size = getattr(media, 'file_size', 0) or 0
    file_unique_id = getattr(media, 'file_unique_id', None)
    file_id = getattr(media, 'file_id', None)
    file_size_str = get_readable_file_size(file_size)
    current_lang = session_state.get('language', '')
    raw_caption = message.caption or message.text or ""

    # Independent local extraction; no Gemini in Phase 2.
    cap_data = await fallback_extraction(raw_caption) if raw_caption else {}
    fn_data = await fallback_extraction(file_name) if file_name else {}
    from catalog_identity import validate_file_target, AmbiguousMovieIdentity
    checkpoint = await run_async(_batch_item_fetch, batch_item_id) if batch_item_id else None
    evidence = (checkpoint[11] or {}) if checkpoint else {}
    if isinstance(evidence, str):
        evidence = json.loads(evidence)
    reviewed = evidence.get('reviewed_movie_id') == movie_id
    admin_selected_movie_id = session_state.get('identity_reviewed_movie_id')
    admin_selected_title = (
        admin_selected_movie_id is not None
        and str(admin_selected_movie_id) == str(movie_id)
    )
    if not reviewed:
        try:
            await run_async(validate_file_target, get_db_connection, close_db_connection,
                            movie_id, cap_data, fn_data,
                            allow_title_variant=admin_selected_title)
        except AmbiguousMovieIdentity as exc:
            if batch_item_id:
                await run_async(_batch_item_update, batch_item_id, state='failed',
                                stage='identity_reconciliation', error_class='AmbiguousMovieIdentity',
                                error_detail=str(exc)[:500])
            return None

    cap_clean = strip_caption_junk(raw_caption) if raw_caption else ""

    cap_label = generate_quality_label(cap_clean, file_size_str, current_lang) if cap_clean else ""
    fn_label = generate_quality_label(file_name, file_size_str, current_lang) if file_name else ""
    label = _merge_quality_labels(cap_label, fn_label)
    f_lang = _merge_csv_values(cap_data.get('language'), fn_data.get('language'))
    f_extra = _merge_extra_info(cap_data.get('extra_info'), fn_data.get('extra_info'))

    saved_item = None
    storage_map = {}
    pending_chat = None
    if batch_item_id:
        saved_item = await run_async(_batch_item_fetch, batch_item_id)
        if not saved_item:
            raise LookupError("Batch item checkpoint no longer exists")
        storage_map = saved_item[17] or {}
        pending_chat = saved_item[18]
        if saved_item[12] in ("succeeded", "skipped"):
            return label if saved_item[12] == "succeeded" else None
        if pending_chat is not None:
            await run_async(
                _batch_item_update, batch_item_id,
                state="unrecoverable", stage="storage_copying",
                error_class="StorageCopyOutcomeUnknown",
                error_detail="The process stopped during a Telegram storage copy",
            )
            return None

    async def checkpoint(**fields):
        if batch_item_id:
            await run_async(_batch_item_update, batch_item_id, **fields)

    # Exact Telegram identifiers are checked before copying to storage.
    existing_file = None
    rejected = False
    quality_check_error = None
    try:
        existing_file, rejected, existing = await run_async(
            _precheck_batch_file, movie_id, file_unique_id, file_id, label, f_extra
        )
    except Exception as exc:
        quality_check_error = type(exc).__name__

    if quality_check_error:
        logger.error(
            "_pm_save_file pre-upload identity/quality check failed (%s)",
            quality_check_error,
        )
        await checkpoint(
            state="failed", stage="identity_reconciliation",
            error_class=quality_check_error,
            error_detail="Existing file or quality could not be verified",
        )
        return None

    if existing_file:
        if not (batch_item_id and storage_map):
            await checkpoint(
                state="succeeded", stage="file_db_committed",
                movie_id=movie_id, movie_file_id=existing_file[0],
                error_class=None, error_detail=None,
                storage_pending_chat=None,
            )
            return existing_file[2] or label

    if rejected:
        logger.info("🛡️ _pm_save_file: REJECTED '%s' — DB already has better '%s'", label, existing)
        await checkpoint(
            state="skipped", stage="completed", movie_id=movie_id,
            error_class="QualityDowngrade",
            error_detail=f"A better existing quality was retained: {existing or 'unknown'}",
        )
        return None

    channels = get_storage_channels()
    if not channels:
        logger.error("_pm_save_file: No STORAGE_CHANNELS found")
        await checkpoint(
            state="failed", stage="storage_copying",
            error_class="NoStorageChannels",
            error_detail="No configured Telegram storage channels are available",
        )
        return None

    backup_map = dict(storage_map)
    uncertain_chat = None
    retry_after_secs = None
    backup_retry_after_secs = None
    primary_channel = channels[0] if channels else None
    for chat_id in channels:
        if str(chat_id) in backup_map:
            continue
        await checkpoint(
            stage="storage_copying", storage_map=backup_map,
            storage_pending_chat=chat_id,
            error_class=None, error_detail=None,
        )
        try:
            sent = await asyncio.wait_for(
                message.copy(chat_id=chat_id),
                timeout=35,
            )
            backup_map[str(chat_id)] = sent.message_id
            await checkpoint(
                stage="storage_copying", storage_map=backup_map,
                storage_pending_chat=None, retry_after_at=None,
            )
            await asyncio.sleep(0.3)
        except RetryAfter as exc:
            delay_value = exc.retry_after
            if isinstance(delay_value, timedelta):
                delay_value = delay_value.total_seconds()
            retry_after = max(0, float(delay_value))
            if retry_after <= 5:
                await asyncio.sleep(retry_after)
                try:
                    sent = await asyncio.wait_for(
                        message.copy(chat_id=chat_id),
                        timeout=35,
                    )
                    backup_map[str(chat_id)] = sent.message_id
                    await checkpoint(
                        stage="storage_copying", storage_map=backup_map,
                        storage_pending_chat=None, retry_after_at=None,
                    )
                    continue
                except RetryAfter as retry_exc:
                    retry_delay = retry_exc.retry_after
                    if isinstance(retry_delay, timedelta):
                        retry_delay = retry_delay.total_seconds()
                    delay_f = max(0.0, float(retry_delay))
                    retry_after_secs = delay_f if retry_after_secs is None else min(retry_after_secs, delay_f)
                    if chat_id != primary_channel:
                        backup_retry_after_secs = delay_f if backup_retry_after_secs is None else min(backup_retry_after_secs, delay_f)
                    await checkpoint(
                        stage="storage_copying", storage_map=backup_map,
                        storage_pending_chat=None,
                        error_class="RetryAfter",
                        error_detail=f"Telegram requested a delayed storage retry for {chat_id}",
                    )
                    continue
                except Exception as retry_exc:
                    logger.error(
                        "_pm_save_file retry failed for chat=%s (%s); continuing fallback channels",
                        chat_id,
                        type(retry_exc).__name__,
                    )
                    if type(retry_exc).__name__ in (
                        "TimedOut", "NetworkError", "TimeoutError"
                    ):
                        if uncertain_chat is None:
                            uncertain_chat = chat_id
                    await checkpoint(
                        stage="storage_copying",
                        storage_map=backup_map, storage_pending_chat=uncertain_chat,
                        error_class=type(retry_exc).__name__,
                        error_detail=f"Telegram storage copy failed for {chat_id} after retry",
                    )
                    continue
            retry_after_secs = retry_after if retry_after_secs is None else min(retry_after_secs, retry_after)
            if chat_id != primary_channel:
                backup_retry_after_secs = retry_after if backup_retry_after_secs is None else min(backup_retry_after_secs, retry_after)
            await checkpoint(
                stage="storage_copying", storage_map=backup_map,
                storage_pending_chat=None,
                error_class="RetryAfter",
                error_detail=f"Telegram requested a delayed storage retry for {chat_id}",
            )
            continue
        except Exception as exc:
            logger.error(
                "_pm_save_file upload failed for chat=%s (%s); continuing fallback channels",
                chat_id,
                type(exc).__name__,
            )
            if type(exc).__name__ in (
                "TimedOut", "NetworkError", "TimeoutError"
            ):
                if uncertain_chat is None:
                    uncertain_chat = chat_id
            await checkpoint(
                stage="storage_copying",
                storage_map=backup_map, storage_pending_chat=uncertain_chat,
                error_class=type(exc).__name__,
                error_detail=f"Telegram storage copy failed for {chat_id}",
            )

    if not backup_map:
        logger.error("_pm_save_file: All uploads failed")
        if batch_item_id:
            if retry_after_secs is not None:
                await checkpoint(
                    state="failed", stage="storage_copying",
                    storage_map=backup_map, storage_pending_chat=None,
                    error_class="RetryAfter",
                    error_detail="Telegram requested a delayed storage retry",
                    retry_after_at=datetime.now(timezone.utc)
                    + timedelta(seconds=retry_after_secs),
                )
            else:
                await checkpoint(
                    state="unrecoverable" if uncertain_chat is not None else "failed",
                    stage="storage_copying",
                    storage_map=backup_map,
                    storage_pending_chat=uncertain_chat,
                    error_class=(
                        "StorageCopyOutcomeUnknown"
                        if uncertain_chat is not None
                        else "StorageCopyFailed"
                    ),
                    error_detail=(
                        "Telegram did not confirm whether storage accepted the copy"
                        if uncertain_chat is not None
                        else "No storage channel accepted the file"
                    ),
                )
        return None

    # If primary succeeded and a backup channel hit RetryAfter, defer retry while preserving
    # the checkpointed primary copy in storage_map so Main DB is never repeated on retry.
    if (
        batch_item_id
        and primary_channel is not None
        and str(primary_channel) in backup_map
        and backup_retry_after_secs is not None
    ):
        await checkpoint(
            state="failed", stage="storage_copying",
            storage_map=backup_map, storage_pending_chat=None,
            error_class="RetryAfter",
            error_detail="Main DB copy checkpointed; waiting to retry Backup DB copy",
            retry_after_at=datetime.now(timezone.utc)
            + timedelta(seconds=backup_retry_after_secs),
        )
        return None

    if uncertain_chat is not None:
        await checkpoint(
            stage="storage_copying", storage_map=backup_map,
            storage_pending_chat=uncertain_chat,
            error_class="PartialStorageCopyOutcomeUnknown",
            error_detail="A storage channel copy timed out after another copy succeeded",
        )

    main_channel_id = next((cid for cid in channels if str(cid) in backup_map), None)
    main_message_id = backup_map.get(str(main_channel_id)) if main_channel_id is not None else None
    main_url = f"https://t.me/c/{str(main_channel_id).replace('-100', '')}/{main_message_id}"

    thumb = getattr(media, 'thumbnail', None) or getattr(media, 'thumb', None)
    if thumb:
        session_state['extracted_thumb'] = getattr(thumb, 'file_id', None)

    try:
        movie_file_id, deleted = await run_async(
            _commit_batch_file, movie_id, label, file_size_str, main_url,
            json.dumps(backup_map), f_lang, f_extra, file_unique_id, file_id,
        )
        session_state['file_count'] = session_state.get('file_count', 0) + 1
        await checkpoint(
            state="processing", stage="file_db_committed",
            movie_id=movie_id, movie_file_id=movie_file_id,
            storage_map=backup_map, storage_pending_chat=uncertain_chat,
            error_class=(
                "PartialStorageCopyOutcomeUnknown"
                if uncertain_chat is not None else None
            ),
            error_detail=(
                "At least one storage copy succeeded; another channel outcome is unknown"
                if uncertain_chat is not None else None
            ),
        )
        logger.info(
            "_pm_save_file saved: %s — %s [%s]",
            session_state.get('movie_title'), label, file_size_str,
        )

        if deleted:
            session_state['file_count'] = max(0, session_state.get('file_count', 0) - deleted)

        await checkpoint(
            state="succeeded", stage="completed",
            movie_id=movie_id, movie_file_id=movie_file_id,
            storage_map=backup_map, storage_pending_chat=uncertain_chat,
            retry_after_at=None,
            error_class=(
                "PartialStorageCopyOutcomeUnknown"
                if uncertain_chat is not None else None
            ),
            error_detail=(
                "The file was saved, but one storage channel response was uncertain"
                if uncertain_chat is not None else None
            ),
        )
        return label
    except Exception as exc:
        logger.error("_pm_save_file DB error (%s)", type(exc).__name__)
        await checkpoint(
            state="failed", stage="storage_copied",
            movie_id=movie_id, storage_map=backup_map,
            storage_pending_chat=uncertain_chat,
            error_class=type(exc).__name__,
            error_detail=(
                f"File DB save failed: {type(exc).__name__}: "
                f"{str(exc)[:300]}"
            ),
        )
        return None


class _RecoveredTelegramMessage:
    def __init__(self, bot, row):
        item_id, batch_id, update_id, chat_id, message_id, media_type = row[:6]
        self.bot = bot
        self.chat = type("RecoveredChat", (), {"id": chat_id})()
        self.message_id = message_id
        self.caption = row[10] or ""
        self.text = None
        self.document = None
        self.video = None
        media = type(
            "RecoveredMedia",
            (),
            {
                "file_id": row[6],
                "file_unique_id": row[7],
                "file_name": row[8] or "",
                "file_size": row[9] or 0,
                "thumbnail": None,
                "thumb": None,
            },
        )()
        setattr(self, media_type, media)

    async def copy(self, chat_id):
        return await self.bot.copy_message(
            chat_id=chat_id,
            from_chat_id=self.chat.id,
            message_id=self.message_id,
        )


def _evidence_dict(value):
    if isinstance(value, str):
        return json.loads(value)
    return value if isinstance(value, dict) else {}


def _recovered_batch_record(bot, row):
    evidence = _evidence_dict(row[11])
    return {
        "file_id": row[6],
        "file_unique_id": row[7],
        "file_name": row[8] or "",
        "file_size": row[9] or 0,
        "caption": row[10] or "",
        "caption_evidence": evidence.get("caption_evidence") or {},
        "filename_evidence": evidence.get("filename_evidence") or {},
        "forward_source": evidence.get("forward_source") or {},
        "thumb_id": evidence.get("thumb_id"),
        "message_obj": _RecoveredTelegramMessage(bot, row),
        "batch_item_id": row[0],
        "update_id": row[2],
    }


def _movie_batch_metadata_fetch(movie_id):
    conn = get_db_connection()
    if not conn:
        raise RuntimeError("Database unavailable while restoring movie batch")
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT title, year, category, language FROM movies WHERE id = %s",
                (movie_id,),
            )
            return cur.fetchone()
    finally:
        close_db_connection(conn)


async def _resume_batch_item(bot, job, row):
    item_id = row[0]
    try:
        claimed = await asyncio.wait_for(
            run_async(_batch_item_claim, item_id), timeout=15
        )
    except Exception as exc:
        # A claim failure belongs to this file. Let the caller continue to the
        # next item; the persisted pending/expired lease is safe to retry later.
        logger.error(
            "Batch item claim failed (batch_id=%s, item_id=%s, error_class=%s)",
            row[1], item_id, type(exc).__name__,
        )
        return False
    if not claimed:
        return False

    batch_id, admin_id, kind = job[0], job[1], job[3]
    movie_id = row[15] or job[7]
    metadata = _evidence_dict(job[8])
    record = _recovered_batch_record(bot, row)
    message = record["message_obj"]
    try:
        if movie_id:
            movie_data = await run_async(_movie_batch_metadata_fetch, movie_id)
            if not movie_data:
                raise LookupError("The batch movie no longer exists")
            title, year, category, language = movie_data
            result = {
                "movie_id": movie_id,
                "title": title,
                "year": year,
                "category": category,
                "movie_lang": language,
            }
        else:
            # A retry must use current parser rules against the preserved raw
            # strings; persisted parsed evidence may contain the bug that caused
            # the first attempt to be held.
            filename_evidence = (
                await fallback_extraction(record["file_name"])
                if record["file_name"] else record["filename_evidence"]
            )
            caption_evidence = (
                await fallback_extraction(record["caption"])
                if record["caption"] else record["caption_evidence"]
            )
            reconciled = await reconcile_evidence_with_gemini(
                caption_evidence,
                filename_evidence,
                caption_raw=record["caption"],
                filename_raw=record["file_name"],
                forward_source=record["forward_source"],
            )
            result = await _core_movie_processor(
                record["caption"] or record["file_name"],
                reconciled_data=reconciled,
            )
            if not result:
                raise LookupError("Movie identity could not be resolved during recovery")
            movie_id = result["movie_id"]
            title = result["title"]
            year = result["year"]
            category = result["category"]
            language = result["movie_lang"]
            if kind == "movie":
                metadata = {
                    "title": title, "year": year, "category": category,
                    "language": language,
                }
                await run_async(
                    _batch_job_update,
                    batch_id,
                    movie_id=movie_id,
                    movie_metadata=metadata,
                )

        local_batch_state = {
            "active": True,
            "movie_id": movie_id,
            "movie_title": title,
            "file_count": 0,
            "admin_id": admin_id,
            "batch_id": batch_id,
            "identity_reviewed_movie_id": metadata.get("identity_reviewed_movie_id"),
            "year": str(year) if year else "",
            "category": category or "",
            "language": language or "",
            "extracted_thumb": record.get("thumb_id"),
        }
        await run_async(
            _batch_item_update,
            item_id,
            state="processing",
            stage="movie_db_committed",
            movie_id=movie_id,
        )
        saved_label = await _pm_save_file(
            message,
            type("RecoveredContext", (), {"bot": bot})(),
            item_id,
            batch_state=local_batch_state,
        )
        if not saved_label:
            current = await run_async(_batch_item_fetch, item_id)
            if (
                current and current[12] == "failed"
                and current[18] is None and current[19] is None
            ):
                await run_async(
                    _batch_item_update, item_id,
                    retry_after_at=_batch_retry_after(current[14]),
                )
        return True
    except Exception as exc:
        logger.error(
            "Batch item recovery failed (batch_id=%s, item_id=%s, error_class=%s)",
            batch_id,
            item_id,
            type(exc).__name__,
        )
        retry_after = _batch_retry_after((row[14] or 0) + 1)
        try:
            await run_async(
                _batch_item_update,
                item_id,
                state="failed",
                stage=row[13] or "identity_reconciliation",
                error_class=type(exc).__name__,
                error_detail=str(exc)[:500] if type(exc).__name__ == "AmbiguousMovieIdentity" else f"{type(exc).__name__}: {str(exc)[:240]}",
                retry_after_at=retry_after,
            )
        except Exception as checkpoint_exc:
            logger.error(
                "Batch item failure checkpoint unavailable "
                "(batch_id=%s, item_id=%s, error_class=%s)",
                batch_id, item_id, type(checkpoint_exc).__name__,
            )
        return False


async def _recover_interrupted_batches(application, target_batch_id=None):
    try:
        await run_async(_batch_active_heartbeat)
        if target_batch_id:
            single_job = await run_async(_batch_recovery_job_fetch_by_id, target_batch_id)
            jobs = [single_job] if single_job else []
        else:
            bot_id = getattr(getattr(application, "bot", None), "id", None)
            jobs = await run_async(_batch_recovery_jobs_fetch, 20, bot_id)
    except Exception as exc:
        logger.error("Batch recovery scan failed (%s)", type(exc).__name__)
        return

    for job in jobs:
        batch_id, admin_id, kind = job[0], job[1], job[3]
        if batch_id in _ACTIVE_BATCH_RETRY_TASKS and not _ACTIVE_BATCH_RETRY_TASKS[batch_id].done():
            continue
        if job[2] is not None and job[2] != application.bot.id:
            continue
        if batch_id in _RECOVERED_BATCH_IDS:
            continue
        active_session = batch_upload_coordinator._sessions.get(admin_id)
        if active_session and active_session.get("batch_id") != batch_id:
            continue
        if (
            BATCH_SESSION.get("active")
            and BATCH_SESSION.get("batch_id") != batch_id
        ) or (
            SUPER_BATCH_SESSION.get("active")
            and SUPER_BATCH_SESSION.get("batch_id") != batch_id
        ):
            continue
        try:
            if not await run_async(_batch_job_claim, batch_id):
                continue
            initial_rows = await run_async(_batch_items_fetch, batch_id, False)
            movie_id = job[7] or next(
                (row[15] for row in initial_rows if row[15]), None
            )
            batch_metadata = _evidence_dict(job[8])
            first_file_update_id = next(
                (row[2] for row in initial_rows if row[2] is not None), None
            )
            admin_started_movie_batch = (
                kind == "movie"
                and movie_id is not None
                and job[5] is not None
                and first_file_update_id is not None
                and int(first_file_update_id) != int(job[5])
            )
            if (
                admin_started_movie_batch
                and str(batch_metadata.get("identity_reviewed_movie_id"))
                != str(movie_id)
            ):
                # Older /batch and /batchid jobs predate the persisted marker.
                # Their start update is the admin command, while automatic
                # batches start on the same update as their first file.
                batch_metadata["identity_reviewed_movie_id"] = movie_id
                await run_async(
                    _batch_job_update,
                    batch_id,
                    movie_metadata=batch_metadata,
                )
                job = (*job[:8], batch_metadata, *job[9:])
                requeued_title_variants = 0
                for item in initial_rows:
                    if (
                        len(item) > 21
                        and
                        item[12] == "failed"
                        and item[20] == "AmbiguousMovieIdentity"
                        and str(item[21] or "").startswith(
                            "File title conflicts with catalogue #"
                        )
                    ):
                        await run_async(
                            _batch_item_update,
                            item[0],
                            state="pending",
                            attempts=0,
                            error_class=None,
                            error_detail=None,
                            retry_after_at=None,
                        )
                        requeued_title_variants += 1
                if requeued_title_variants:
                    logger.info(
                        "Recovered %s admin-selected title variant file(s) in batch %s",
                        requeued_title_variants, batch_id,
                    )
            await run_async(_batch_items_retry_due, batch_id)
            rows = await run_async(_batch_items_fetch, batch_id, True)
            deferred_item = False
            for row in rows:
                if row[12] in ("pending", "processing"):
                    try:
                        resumed = await asyncio.wait_for(
                            _resume_batch_item(application.bot, job, row),
                            timeout=BATCH_RECOVERY_ITEM_TIMEOUT_SECONDS,
                        )
                    except asyncio.TimeoutError as exc:
                        logger.error(
                            "Batch recovery item timed out "
                            "(batch_id=%s, item_id=%s)", batch_id, row[0],
                        )
                        await _mark_superbatch_item_failed(row[0], exc)
                        resumed = False
                    except Exception as exc:
                        logger.error(
                            "Batch recovery item failed "
                            "(batch_id=%s, item_id=%s, error_class=%s)",
                            batch_id, row[0], type(exc).__name__,
                        )
                        await _mark_superbatch_item_failed(row[0], exc)
                        resumed = False
                    if row[12] == "processing" and not resumed:
                        current = await run_async(_batch_item_fetch, row[0])
                        if current and current[12] == "processing":
                            deferred_item = True

            all_rows = await run_async(_batch_items_fetch, batch_id, False)
            if kind == "super" and job[6] is not None:
                # /superdone was already received before the interruption.
                # Resume from persisted per-file checkpoints and close the job
                # automatically instead of restoring a session that needs the
                # admin to send /superdone again.
                await run_async(_batch_job_finish, batch_id, admin_id)
                logger.info(
                    "Automatically resumed finalized SuperBatch %s (%s files)",
                    batch_id, len(all_rows),
                )
                continue

            if kind == "super":
                recovered_files = [
                    _recovered_batch_record(application.bot, row)
                    for row in all_rows
                ]
                SUPER_BATCH_SESSION.update({
                    "active": True,
                    "admin_id": admin_id,
                    "files": recovered_files,
                    "batch_id": batch_id,
                    "status": "collecting",
                    "closing_update_id": None,
                })
                recovered_session = batch_upload_coordinator.begin(
                    admin_id, None, job[5], kind="super", batch_id=batch_id
                )
                recovered_session.update({
                    "active": True,
                    "files": recovered_files,
                    "status": "collecting",
                })
            else:
                movie_id = job[7]
                if not movie_id:
                    recovered = next(
                        (row[15] for row in all_rows if row[15]), None
                    )
                    movie_id = recovered
                movie_data = (
                    await run_async(_movie_batch_metadata_fetch, movie_id)
                    if movie_id else None
                )
                if movie_data:
                    title, year, category, language = movie_data
                    movie_metadata = _evidence_dict(job[8])
                    BATCH_SESSION.update({
                        "active": True,
                        "movie_id": movie_id,
                        "movie_title": title,
                        "file_count": 0,
                        "admin_id": admin_id,
                        "batch_id": batch_id,
                        "identity_reviewed_movie_id": movie_metadata.get(
                            "identity_reviewed_movie_id"
                        ),
                        "year": str(year) if year else "",
                        "category": category or "",
                        "language": language or "",
                    })
                    batch_upload_coordinator.begin(
                        admin_id, movie_id, job[5], kind="movie",
                        batch_id=batch_id,
                    )
                else:
                    raise LookupError("Could not restore the movie batch identity")

            restored = batch_upload_coordinator._sessions.get(admin_id)
            if restored and job[6] is not None:
                restored["closing_update_id"] = job[6]
            await run_async(
                _batch_job_update,
                batch_id,
                status="collecting",
                closing_update_id=job[6],
                lease_owner=BATCH_PROCESS_ID,
            )
            logger.info(
                "Recovered batch %s for admin %s (%s)",
                batch_id, admin_id, kind,
            )
            if job[6] is not None:
                await application.bot.send_message(
                    chat_id=admin_id,
                    text=(
                        f"Batch {batch_id} was recovered. All eligible earlier "
                        "files have been resumed; resend /done or /superdone "
                        "to complete its finalization."
                    ),
                )
            if not deferred_item:
                _RECOVERED_BATCH_IDS.add(batch_id)
        except Exception as exc:
            logger.error(
                "Batch recovery failed (batch_id=%s, error_class=%s)",
                batch_id,
                type(exc).__name__,
            )
            try:
                await run_async(
                    _batch_job_update,
                    batch_id,
                    status="failed",
                    lease_owner=None,
                )
            except Exception as checkpoint_exc:
                logger.error(
                    "Failed to persist recovery error (%s)",
                    type(checkpoint_exc).__name__,
                )


async def _batch_recovery_loop(application):
    while True:
        await _recover_interrupted_batches(application)
        await asyncio.sleep(30)


async def _batch_lease_heartbeat_loop():
    while True:
        try:
            await run_async(_batch_active_heartbeat)
        except Exception as exc:
            logger.warning("Batch lease heartbeat failed (%s)", type(exc).__name__)
        await asyncio.sleep(30)


async def batch_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_admin(update.effective_user.id):
        return
    admin_id = update.effective_user.id
    batch_id = context.args[0].strip() if context.args else None
    if not batch_id:
        try:
            batch_id = await run_async(_batch_latest_job_id, admin_id)
        except Exception as exc:
            logger.error("Latest batch lookup failed (%s)", type(exc).__name__)
            await _safe_batch_reply(
                update.effective_message,
                "❌ Latest batch status is temporarily unavailable.",
            )
            return
        if not batch_id:
            await _safe_batch_reply(
                update.effective_message,
                "Abhi tak koi batch history nahi mili.",
            )
            return
    if len(batch_id) > 80:
        await _safe_batch_reply(update.effective_message, "Invalid batch ID.")
        return
    try:
        snapshot = await run_async(
            _batch_job_snapshot, batch_id, admin_id
        )
    except Exception as exc:
        logger.error("Batch status lookup failed (%s)", type(exc).__name__)
        await _safe_batch_reply(
            update.effective_message,
            "❌ Batch status is temporarily unavailable.",
        )
        return
    if not snapshot:
        await _safe_batch_reply(
            update.effective_message, "❌ Batch not found for this admin."
        )
        return
    status_text = (
        f"Batch: {snapshot[0]}\nStatus: {snapshot[2]}\n"
        f"Items: {snapshot[5]} | Saved: {snapshot[6]} | "
        f"Skipped: {snapshot[7]} | Failed: {snapshot[8]} | "
        f"Unrecoverable: {snapshot[9]} | Pending: {snapshot[10]} | "
        f"Processing: {snapshot[11]}"
    )
    if snapshot[8]:
        status_text += (
            "\n\nTemporary failures retry automatically. "
            f"Optional manual retry: /batchretry {snapshot[0]}"
        )
    await _safe_batch_reply(update.effective_message, status_text)

    from catalog_identity import pending_identity_reviews
    reviews = await run_async(pending_identity_reviews, get_db_connection, close_db_connection,
                              batch_id, admin_id)
    if reviews:
        text = "Identity review needed (files retained):\n" + "\n".join(
            f"Item {item_id}: {str(name or '')[:90]}\n{str(reason or '')[:230]}"
            for item_id, name, reason in reviews)
        await _safe_batch_reply(update.effective_message, text +
            "\nChoose after checking: /batchresolve <item_id> <catalogue_id>, then /batchretry " + batch_id)


async def batch_resolve_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_admin(update.effective_user.id):
        return
    if len(context.args) != 2 or not all(str(arg).isdigit() for arg in context.args):
        await _safe_batch_reply(update.effective_message, "Usage: /batchresolve <item_id> <catalogue_id> (after checking the file identity)")
        return
    from catalog_identity import resolve_review_item
    try:
        batch_id = await run_async(resolve_review_item, get_db_connection, close_db_connection,
                                   int(context.args[0]), int(context.args[1]), update.effective_user.id)
        await _safe_batch_reply(update.effective_message, f"Identity selected. Resume retained file with /batchretry {batch_id}")
    except (ValueError, RuntimeError) as exc:
        await _safe_batch_reply(update.effective_message, str(exc))


async def _run_manual_batch_retry(application, batch_id, admin_id, status_msg=None, total_target=0):
    """Execute a targeted manual /batchretry run with live progress and a final report."""
    processed = 0
    saved_now = 0
    skipped_now = 0
    failed_now = 0
    last_edit_ts = 0.0

    async def _publish_status(text):
        if status_msg is not None:
            edited = await _safe_batch_status_edit(status_msg, text)
            if edited:
                return
        try:
            await application.bot.send_message(chat_id=admin_id, text=text)
        except Exception as send_exc:
            logger.warning("Manual batch retry status delivery failed (%s)", type(send_exc).__name__)

    try:
        job = await run_async(_batch_recovery_job_fetch_by_id, batch_id)
        if not job:
            await _publish_status(f"❌ Batch {batch_id} database me nahi mila.")
            return

        claimed = await run_async(_batch_job_claim, batch_id)
        if not claimed:
            await _publish_status(
                f"⚠️ Batch {batch_id} abhi kisi aur worker ke lease me hai. Thodi der baad dobara /batchretry chalayein."
            )
            return

        rows = await run_async(_batch_items_fetch, batch_id, True)
        total_run = len(rows) or total_target
        if not rows:
            snapshot = await run_async(_batch_job_finish, batch_id, admin_id)
            await _publish_status(
                f"✅ Batch {batch_id} me koi pending file bachi nahi hai.\n"
                f"Saved: {snapshot[6]} | Skipped: {snapshot[7]} | Failed: {snapshot[8]}"
            )
            return

        for idx, row in enumerate(rows, start=1):
            if idx % 5 == 1:
                try:
                    await run_async(
                        _batch_job_update,
                        batch_id,
                        status="processing",
                        lease_owner=BATCH_PROCESS_ID,
                    )
                except Exception:
                    pass
            try:
                await asyncio.wait_for(
                    _resume_batch_item(application.bot, job, row),
                    timeout=BATCH_RECOVERY_ITEM_TIMEOUT_SECONDS,
                )
            except asyncio.TimeoutError as exc:
                logger.error(
                    "Manual batch retry item timed out (batch_id=%s, item_id=%s)",
                    batch_id, row[0],
                )
                await _mark_superbatch_item_failed(row[0], exc)
            except Exception as exc:
                logger.error(
                    "Manual batch retry item failed (batch_id=%s, item_id=%s, error_class=%s)",
                    batch_id, row[0], type(exc).__name__,
                )
                await _mark_superbatch_item_failed(row[0], exc)

            processed += 1
            latest = await run_async(_batch_item_fetch, row[0])
            latest_state = latest[12] if latest else "failed"
            if latest_state == "succeeded":
                saved_now += 1
            elif latest_state == "skipped":
                skipped_now += 1
            else:
                failed_now += 1

            now_ts = time.monotonic()
            if status_msg is not None and (
                processed == total_run or processed % 5 == 0 or (now_ts - last_edit_ts) >= 4.0
            ):
                last_edit_ts = now_ts
                await _safe_batch_status_edit(
                    status_msg,
                    f"⏳ Retrying batch {batch_id}...\n"
                    f"Progress: {processed}/{total_run}\n"
                    f"Saved: {saved_now} | Skipped: {skipped_now} | Failed: {failed_now}",
                )

        snapshot = await run_async(_batch_job_finish, batch_id, admin_id)
        all_rows = await run_async(_batch_items_fetch, batch_id, False)
        failure_reasons = []
        seen_reasons = set()
        for item in all_rows:
            if item[12] in ("failed", "unrecoverable"):
                reason_class = item[20] or "Error"
                reason_detail = str(item[21] or "").strip()
                reason_text = f"{reason_class}: {reason_detail}" if reason_detail else reason_class
                if reason_text not in seen_reasons:
                    seen_reasons.add(reason_text)
                    failure_reasons.append(reason_text[:180])
                if len(failure_reasons) >= 3:
                    break

        remaining_failed = (snapshot[8] or 0) + (snapshot[9] or 0)
        header = (
            f"✅ Batch retry complete: {batch_id}"
            if remaining_failed == 0
            else f"⚠️ Batch retry finished with {remaining_failed} failed file(s): {batch_id}"
        )
        summary = (
            f"{header}\n"
            f"Retried Now: {processed} (Saved: {saved_now} | Skipped: {skipped_now} | Failed: {failed_now})\n"
            f"Batch Total — Items: {snapshot[5]} | Saved: {snapshot[6]} | "
            f"Skipped: {snapshot[7]} | Failed: {snapshot[8]} | Unrecoverable: {snapshot[9]}"
        )
        if failure_reasons:
            summary += "\n\nTop failure reason(s):\n• " + "\n• ".join(failure_reasons)
            summary += f"\n\nInspect details: /batchstatus {batch_id}"
        await _publish_status(summary)
    except Exception as exc:
        logger.error(
            "Manual batch retry crashed (batch_id=%s, error_class=%s)",
            batch_id, type(exc).__name__,
        )
        try:
            await run_async(_batch_job_update, batch_id, status="failed", lease_owner=None)
        except Exception:
            pass
        await _publish_status(
            f"❌ Batch retry error ({type(exc).__name__}) for {batch_id}. "
            f"Processed: {processed} (Saved: {saved_now}, Failed: {failed_now})."
        )
    finally:
        _ACTIVE_BATCH_RETRY_TASKS.pop(batch_id, None)


async def batch_retry_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or not is_admin(update.effective_user.id):
        return
    if not context.args:
        await _safe_batch_reply(
            update.effective_message,
            "Usage: /batchretry <batch_id>",
        )
        return
    admin_id = update.effective_user.id
    batch_id = context.args[0].strip()
    existing_task = _ACTIVE_BATCH_RETRY_TASKS.get(batch_id)
    if existing_task and not existing_task.done():
        await _safe_batch_reply(
            update.effective_message,
            f"⏳ Batch {batch_id} ka retry pehle se chal raha hai. Complete hone ka wait karein.",
        )
        return
    try:
        snapshot = await run_async(_batch_job_snapshot, batch_id, admin_id)
        if not snapshot:
            await _safe_batch_reply(
                update.effective_message, "❌ Batch not found for this admin."
            )
            return

        job = await run_async(_batch_recovery_job_fetch_by_id, batch_id)
        current_bot_id = getattr(getattr(context, "bot", None), "id", None)
        if job and job[2] is not None and current_bot_id is not None and job[2] != current_bot_id:
            await _safe_batch_reply(
                update.effective_message,
                f"⚠️ Ye batch doosre bot (ID: {job[2]}) par upload hua tha. "
                "Telegram file IDs bot-specific hoti hain, isliye /batchretry usi bot par chalayein.",
            )
            return

        active_session = batch_upload_coordinator._sessions.get(admin_id)
        if (
            (active_session and active_session.get("batch_id") != batch_id)
            or (BATCH_SESSION.get("active") and BATCH_SESSION.get("batch_id") != batch_id)
            or (SUPER_BATCH_SESSION.get("active") and SUPER_BATCH_SESSION.get("batch_id") != batch_id)
        ):
            await _safe_batch_reply(
                update.effective_message,
                "⚠️ Abhi ek aur batch session active hai. Pehle use /done ya /cancel karein, phir /batchretry chalayein.",
            )
            return

        retried = await run_async(_batch_item_retry_failed, batch_id, admin_id)
        if not retried:
            await _safe_batch_reply(
                update.effective_message,
                "No failed or pending files are currently eligible for retry. "
                "Use /batchstatus to inspect the batch.",
            )
            return

        _RECOVERED_BATCH_IDS.discard(batch_id)
        status_msg = await _safe_batch_reply(
            update.effective_message,
            f"⏳ Retrying {retried} file(s) in batch {batch_id}...\nProgress: 0/{retried}",
        )
        task = asyncio.create_task(
            _run_manual_batch_retry(
                context.application,
                batch_id,
                admin_id,
                status_msg=status_msg,
                total_target=retried,
            )
        )
        _ACTIVE_BATCH_RETRY_TASKS[batch_id] = task
    except Exception as exc:
        logger.error("Batch retry failed (%s)", type(exc).__name__)
        await _safe_batch_reply(
            update.effective_message,
            "❌ Batch retry could not be started.",
        )


async def pm_file_listener(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = getattr(update, "effective_user", None)
    reserved = batch_upload_coordinator.session_for_update(update) if user else None
    if reserved and reserved.get("kind") == "super" and reserved.get("starting"):
        reserved = await batch_upload_coordinator.wait_until_ready(user.id, reserved)
    if reserved and reserved.get("start_failed"):
        return

    if not batch_upload_coordinator.is_upload_allowed(update):
        logger.info(
            "Ignoring upload update %s received after batch completion request for admin %s",
            getattr(update, "update_id", "unknown"),
            getattr(getattr(update, "effective_user", None), "id", "unknown"),
        )
        return

    # 🛑 18+ Batch active hai toh yahan kuch nahi karna
    if BATCH_18_SESSION.get('active'):
        return

    if (
        BATCH_SESSION.get("active")
        and BATCH_SESSION.get("admin_id") != getattr(user, "id", None)
    ):
        return
    # ==========================================
    # 🚀 SUPERBATCH: PM FILE LISTENER HI MUH HAI
    # Jab Superbatch active ho, files yahan se hi andar jayengi
    # Alag superbatch_listener ki zaroorat nahi — ek hi entry point
    # ==========================================
    if reserved and reserved.get("kind") == "super":
        if not reserved.get("active"):
            return

        record = await _collect_superbatch_file(update.effective_message)
        if record:
            try:
                item_id = await run_async(
                    _batch_item_create,
                    reserved["batch_id"],
                    getattr(update, "update_id", None),
                    update.effective_message,
                    record,
                )
            except Exception as exc:
                logger.error(
                    "SuperBatch file was not acknowledged (error_class=%s)",
                    type(exc).__name__,
                )
                await update.effective_message.reply_text(
                    "❌ File checkpoint failed; please resend this file."
                )
                return
            record["batch_item_id"] = item_id
            record["update_id"] = getattr(update, "update_id", None)
        if record and _looks_like_song_file(update.effective_message, record):
            await run_async(
                _batch_item_update,
                record["batch_item_id"],
                state="skipped",
                stage="completed",
                error_class="FilteredMedia",
                error_detail="Excluded by the existing likely-song filter",
            )
            logger.info(f"Superbatch: skipping likely song file: {record.get('file_name')}")
            await update.effective_message.reply_text(
                f"⏭️ **Skip kiya (Song lag rahi hai):** `{record.get('file_name')}`\n"
                f"Agar ye galat hai (genuine movie/episode thi), ise `/batch` se manually add kar dena.",
                parse_mode='Markdown',
            )
            return

        if record:
            record["batch_id"] = reserved["batch_id"]
            if not any(
                existing.get("update_id") == record.get("update_id")
                for existing in reserved["files"]
            ):
                reserved["files"].append(record)
            count = len(reserved["files"])
            if count % 10 == 0:
                await update.effective_message.reply_text(
                    f"📥 **{count} files mil gayi hain!**\nJab sab bhej do, `/superdone` karo.",
                    parse_mode='Markdown',
                )
        return

    # 1. VIP Payment Check (Safe for channels)
    if context.user_data and context.user_data.get('payment_step') == 'screenshot' and update.message and update.message.photo:
        await payment_photo_handler(update, context)
        return

    message = update.effective_message
    if not message:
        return

    # 2. Security: Yeh function sirf PM mein chalega, aur sirf ADMIN ke liye
    # (Handler filter already ChatType.PRIVATE hai, yeh double-check hai)
    if not update.effective_user or not is_admin(update.effective_user.id):
        return

    # ==========================================
    # 🖼️ CUSTOM POSTER UPLOAD LOGIC (Photo & URL Both Supported)
    # Sirf PM se poster update hoga
    # ==========================================
    if BATCH_SESSION.get('active'):
        is_poster_update = False
        public_url = None
        
        # 1. Agar Admin ne Photo bheji hai
        if message.photo:
            is_poster_update = True
            status_msg = await message.reply_text("🖼️ Image received! Uploading poster to cloud...")
            photo_file_id = message.photo[-1].file_id
            public_url = await upload_image_to_telegraph(context.bot, photo_file_id)
            
        # 2. Agar Admin ne direct Image URL bheja hai (http/https se shuru hone wala)
        elif message.text and message.text.strip().startswith("http"):
            is_poster_update = True
            status_msg = await message.reply_text("🔗 Image URL received! Linking poster directly...")
            public_url = message.text.strip()

        # Agar dono mein se koi bhi step trigger hua hai (Photo ya URL)
        if is_poster_update:
            if public_url:
                movie_id = BATCH_SESSION['movie_id']
                updated = await run_async(_update_movie_poster, movie_id, public_url)
                if updated:
                    await status_msg.edit_text("✅ **Poster Successfully Updated!**\nAb aap files bhej sakte hain ya `/done` kar sakte hain.", parse_mode='Markdown')
                else:
                    await status_msg.edit_text("❌ Poster database update failed. Please retry.")
            else:
                await status_msg.edit_text("❌ Poster upload fail ho gaya. Kripya image ya URL dobara bhejein.")
            
            return # Yahan ruk jao taaki image/url aage file ki tarah save na ho
        
    # --- ISKE NEECHE TUMHARA PURANA PHASE 2 WALA CODE AAYEGA JO FILES SAVE KARTA HAI ---
    if not (message.document or message.video): return
    
    # ... (purana file save aur forward logic) ...
    message = update.effective_message
    if not (message.document or message.video or message.photo): return

    caption = message.caption or ""
    if caption.startswith('/post_query'):
        return

    # 🚀 THE MAIN FIX: Agar sirf Photo aayi hai (bina caption ke) aur Batch OFF hai,
    # toh isko Poster maan lo aur koi Error message mat do (Takrav khatam).
    if message.photo and not caption and not BATCH_SESSION.get('active'):
        return 

    async with auto_batch_lock:
        
        # ==========================================
        # 🤖 PHASE 1: START BATCH — _core_movie_processor se power lelo
        # ==========================================
        if not _has_valid_active_movie_batch():
            coordinator_session = batch_upload_coordinator._sessions.get(user.id)
            if (
                coordinator_session
                and (
                    coordinator_session.get("start_failed")
                    or coordinator_session.get("kind") != "movie"
                    or coordinator_session.get("finalization_started")
                )
            ):
                coordinator_session = None
            batch_id = (
                coordinator_session.get("batch_id")
                if coordinator_session else str(uuid.uuid4())
            )
            try:
                await run_async(
                    _batch_job_create, batch_id, user.id, "movie",
                    getattr(update, "update_id", None), context.bot.id,
                )
                first_record = await _collect_superbatch_file(message)
                if not first_record:
                    raise ValueError("The first batch update is not a supported file")
                first_item_id = await run_async(
                    _batch_item_create, batch_id, update.update_id,
                    message, first_record,
                )
                if not await run_async(_batch_item_claim, first_item_id):
                    raise RuntimeError("The first batch file could not be claimed")
            except Exception as exc:
                if coordinator_session:
                    batch_upload_coordinator.mark_failed(user.id, coordinator_session)
                logger.error(
                    "Automatic batch checkpoint failed (error_class=%s)",
                    type(exc).__name__,
                )
                await message.reply_text(
                    "❌ The first file could not be checkpointed. "
                    "Please resend it or use /batch Movie Name."
                )
                return

            raw_caption = message.caption or message.text or ""
            raw_filename = _get_message_filename(message)
            if not raw_caption and not raw_filename:
                await run_async(
                    _batch_item_update, first_item_id,
                    state="failed", stage="identity_reconciliation",
                    error_class="MissingMovieIdentity",
                    error_detail="The first file has no caption or filename identity",
                )
                if coordinator_session:
                    batch_upload_coordinator.mark_failed(user.id, coordinator_session)
                await message.reply_text(
                    "❌ **Batch Off!**\nCaption ya Telegram filename mein movie identity nahi mili.",
                    parse_mode='Markdown',
                )
                return

            status_msg = await _safe_batch_reply(
                message,
                "🧠 Caption + Filename Evidence → Gemini → TMDB/IMDb pipeline chal raha hai...",
                quote=True,
            )

            # Thumbnail extract karo BATCH_SESSION ke liye (poster backup)
            image_bytes = None
            try:
                thumb_file_id = None
                if message.photo:
                    thumb_file_id = message.photo[-1].file_id
                elif message.video and message.video.thumbnail:
                    thumb_file_id = message.video.thumbnail.file_id
                elif message.document and message.document.thumbnail:
                    thumb_file_id = message.document.thumbnail.file_id
                if thumb_file_id:
                    BATCH_SESSION['extracted_thumb'] = thumb_file_id
                    # image_bytes = bytes(await (await context.bot.get_file(thumb_file_id)).download_as_bytearray())
                    image_bytes = None  # TEMPORARY BYPASS
            except Exception as e:
                logger.error(f"Thumbnail extract error: {e}")

            # Same file ke caption aur raw Telegram filename ko local parser se
            # separately extract karke Gemini ek baar reconcile karega.
            try:
                reconciled_data = await process_file_with_evidence_engine(message)
                result = await _core_movie_processor(
                    raw_caption or raw_filename,
                    image_bytes,
                    reconciled_data=reconciled_data,
                )
            except Exception as exc:
                result = None
                await run_async(
                    _batch_item_update, first_item_id,
                    state="failed", stage="identity_reconciliation",
                    error_class=type(exc).__name__,
                    error_detail=str(exc)[:500] if type(exc).__name__ == "AmbiguousMovieIdentity" else "Movie identity processing failed",
                )
                logger.error(
                    "Automatic batch identity processing failed (%s)",
                    type(exc).__name__,
                )

            if not result:
                if coordinator_session:
                    batch_upload_coordinator.mark_failed(user.id, coordinator_session)
                await _safe_batch_status_edit(
                    status_msg,
                    f"⚠️ Movie identity unresolved; file retained.\nInspect: /batchstatus {batch_id}\nSelect the correct title with /batchresolve <item_id> <catalogue_id>.",
                )
                return

            movie_id   = result['movie_id']
            title      = result['title']
            year       = result['year']
            category   = result['category']
            movie_lang = result['movie_lang']

            # File count check (existing files)
            file_count = await run_async(_get_movie_file_count, movie_id)

            BATCH_SESSION.update({
                'active': True, 'movie_id': movie_id, 'movie_title': title,
                'file_count': file_count, 'admin_id': user.id,
                'batch_id': batch_id,
                'year': str(year) if year else "", 'category': category, 'language': movie_lang,
                'identity_reviewed_movie_id': None,
            })
            try:
                await run_async(
                    _batch_job_update,
                    batch_id,
                    movie_id=movie_id,
                    movie_metadata={
                        "title": title, "year": year, "category": category,
                        "language": movie_lang,
                    },
                )
                await run_async(
                    _batch_item_update, first_item_id,
                    state="processing", stage="movie_db_committed",
                    movie_id=movie_id,
                )
            except Exception as exc:
                _reset_movie_batch_session()
                if coordinator_session:
                    batch_upload_coordinator.mark_failed(user.id, coordinator_session)
                logger.error(
                    "Automatic batch identity checkpoint failed (%s)",
                    type(exc).__name__,
                )
                await _safe_batch_status_edit(
                    status_msg,
                    "❌ Movie was identified, but its batch checkpoint failed. "
                    "No file was copied to storage; resend or use /batch."
                )
                return
            batch_upload_coordinator.begin(
                user.id, movie_id, update.update_id,
                kind="movie", batch_id=batch_id,
            )

            keyboard = []
            if file_count > 0:
                keyboard.append([InlineKeyboardButton("🗑️ Delete OLD Files", callback_data=f"clearfiles_{movie_id}")])
            keyboard.append([InlineKeyboardButton("❌ Cancel Batch", callback_data="cancel_batch")])

            await _safe_batch_status_edit(
                status_msg,
                f"✅ **Batch Started!**\n\n🎬 Movie: **{title}**\n📅 Year: {year if year else 'N/A'}\n🏷️ Category: {category}\n\n🚀 **Ab apni files bhejna shuru karo!**\nJab ho jaye: `/done`",
                parse_mode='Markdown', reply_markup=InlineKeyboardMarkup(keyboard)
            )
            first_label = None
            try:
                first_label = await _pm_save_file(message, context, first_item_id)
            except Exception as exc:
                logger.error(
                    "First automatic batch file failed (error_class=%s)",
                    type(exc).__name__,
                )
            finally:
                batch_upload_coordinator.mark_ready(user.id)
            if first_label:
                first_size = getattr(
                    message.document or message.video, "file_size", 0
                ) or 0
                await _safe_batch_status_edit(
                    status_msg,
                    f"✅ **Batch Started & First File Saved**\n\n"
                    f"🎬 Movie: **{title}**\n"
                    f"🆔 Batch ID: `{batch_id}`\n"
                    f"💾 `{title} {first_label}` "
                    f"[{get_readable_file_size(first_size)}]\n"
                    f"🔢 Total Files: {BATCH_SESSION.get('file_count', 0)}\n"
                    "Send remaining files, then `/done`.",
                    parse_mode='Markdown',
                    reply_markup=InlineKeyboardMarkup(keyboard),
                )
            else:
                await _safe_batch_status_edit(
                    status_msg,
                    f"✅ **Batch Started** for **{title}**, but the first file was "
                    "not saved. It is checkpointed for retry; send remaining files "
                    "or use /batchretry after completion.",
                    parse_mode='Markdown',
                    reply_markup=InlineKeyboardMarkup(keyboard),
                )
            return

        # ==========================================
        # 📤 PHASE 2: SAVE FILES (Jab Batch ON ho)
        # ==========================================
        upload_status = await _safe_batch_reply(
            message, "⏳ Uploading file...", quote=True
        )
        # ... (Baaki ka Phase 2 ka code aapka same rahega)

        # 📤 PHASE 2: UNIFIED FILE SAVING
        try:
            file_record = await _collect_superbatch_file(message)
            batch_item_id = await run_async(
                _batch_item_create,
                BATCH_SESSION["batch_id"],
                update.update_id,
                message,
                file_record,
            )
            if not await run_async(_batch_item_claim, batch_item_id):
                raise RuntimeError("The batch file could not be claimed")
        except Exception as exc:
            logger.error(
                "Movie batch file was not acknowledged (error_class=%s)",
                type(exc).__name__,
            )
            await _safe_batch_status_edit(
                upload_status,
                "❌ File checkpoint failed; please resend this file."
            )
            return

        try:
            label = await _pm_save_file(message, context, batch_item_id)
        except Exception as exc:
            logger.error(
                "Movie batch file save failed (error_class=%s)",
                type(exc).__name__,
            )
            await _safe_batch_status_edit(
                upload_status,
                "❌ The file could not be saved. Its checkpoint was retained for retry."
            )
            return
        
        if label:
            file_size = message.document.file_size if message.document else (message.video.file_size if message.video else 0)
            file_size_str = get_readable_file_size(file_size)
            movie_title = BATCH_SESSION.get('movie_title', 'Movie')
            await _safe_batch_status_edit(
                upload_status,
                f"✅ **Saved:** `{movie_title} {label}` [{file_size_str}]\n🔢 Total Files: {BATCH_SESSION.get('file_count', 0)}", 
                parse_mode='Markdown'
            )
        else:
            item_state = await run_async(_batch_item_fetch, batch_item_id)
            if item_state and item_state[12] == "skipped":
                detail = item_state[20] or "QualityDowngrade"
                detail_text = item_state[21] if len(item_state) > 21 else ""
                await _safe_batch_status_edit(
                    upload_status,
                    f"⏭️ File skipped ({detail}): {detail_text or 'an equal or better quality is already stored.'}",
                )
            elif item_state:
                stage = item_state[13] or "unknown stage"
                error_class = item_state[20] or "UnknownError"
                detail_text = item_state[21] if len(item_state) > 21 else ""
                batch_id = BATCH_SESSION.get("batch_id") or ""
                explanation = (
                    f"\n{detail_text}"
                    if error_class == "AmbiguousMovieIdentity" and detail_text
                    else ""
                )
                await _safe_batch_status_edit(
                    upload_status,
                    f"❌ Save failed at {stage} ({error_class}).{explanation}\n"
                    f"The file checkpoint is retained. Use /batchstatus {batch_id} for details.",
                )
            else:
                await _safe_batch_status_edit(
                    upload_status,
                    "❌ The file was not saved. Its checkpoint is retained; check /batchstatus for the reason.",
                )
    
async def _cancel_active_batches(requesting_admin_id):
    """Safely cancel any active/stuck normal movie batch or collecting SuperBatch."""
    movie_cancelled = False
    movie_title = None
    super_cancelled = False
    stale_cleared = False

    movie_id = BATCH_SESSION.get("movie_id")
    movie_batch_id = BATCH_SESSION.get("batch_id")
    movie_owner_id = BATCH_SESSION.get("admin_id")
    if BATCH_SESSION.get("active") or movie_id or movie_batch_id:
        movie_cancelled = bool(BATCH_SESSION.get("active"))
        movie_title = BATCH_SESSION.get("movie_title") or "Unknown Movie"
        if movie_id:
            try:
                await run_interactive(_cleanup_empty_movie_sync, movie_id)
            except Exception as exc:
                logger.warning("Cancel batch empty-movie cleanup skipped (%s)", type(exc).__name__)
        if movie_batch_id:
            _RECOVERED_BATCH_IDS.discard(movie_batch_id)
            try:
                await run_async(
                    _batch_job_update,
                    movie_batch_id,
                    status="completed",
                    completed_at="now",
                    lease_owner=None,
                )
            except Exception as exc:
                logger.warning("Cancel movie batch checkpoint update skipped (%s)", type(exc).__name__)
        _reset_movie_batch_session()
        if movie_owner_id is not None:
            batch_upload_coordinator.force_clear(movie_owner_id)

    super_batch_id = SUPER_BATCH_SESSION.get("batch_id")
    super_owner_id = SUPER_BATCH_SESSION.get("admin_id")
    if SUPER_BATCH_SESSION.get("active") and SUPER_BATCH_SESSION.get("status") != "processing":
        super_cancelled = True
        if super_batch_id:
            _RECOVERED_BATCH_IDS.discard(super_batch_id)
            try:
                await run_async(
                    _batch_job_update,
                    super_batch_id,
                    status="completed",
                    completed_at="now",
                    lease_owner=None,
                )
            except Exception as exc:
                logger.warning("Cancel SuperBatch checkpoint update skipped (%s)", type(exc).__name__)
        _reset_superbatch_session()
        if super_owner_id is not None:
            batch_upload_coordinator.force_clear(super_owner_id)

    if batch_upload_coordinator.force_clear(requesting_admin_id) is not None:
        stale_cleared = True

    return {
        "movie_cancelled": movie_cancelled,
        "movie_title": movie_title,
        "super_cancelled": super_cancelled,
        "stale_cleared": stale_cleared,
    }


async def cancel_batch_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Force-cancel and clean any active or stuck movie batch / collecting SuperBatch."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return

    summary = await _cancel_active_batches(update.effective_user.id)
    if summary["movie_cancelled"] or summary["super_cancelled"] or summary["stale_cleared"]:
        parts = []
        if summary["movie_cancelled"]:
            parts.append(f"🎬 Movie Batch (`{summary['movie_title']}`)")
        if summary["super_cancelled"]:
            parts.append("🚀 SuperBatch (collecting)")
        if not parts and summary["stale_cleared"]:
            parts.append("🧹 Stale batch lock")
        await update.message.reply_text(
            "🛑 **Batch Reset Ho Gaya!**\n\n"
            f"Cleared: {', '.join(parts)}\n"
            "Ab aap naya `/superbatch` ya `/batch Movie Name, Year` start kar sakte hain.",
            parse_mode="Markdown",
        )
    else:
        await update.message.reply_text(
            "ℹ️ Koi active ya stuck batch nahi tha. Ab aap `/superbatch` ya `/batch` start kar sakte hain.",
            parse_mode="Markdown",
        )


async def batch_done_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    admin_id = update.effective_user.id
    session = await batch_upload_coordinator.wait_until_ready(admin_id)
    movie_batch_active = _has_valid_active_movie_batch()
    if movie_batch_active and BATCH_SESSION.get("admin_id") != admin_id:
        active_title = BATCH_SESSION.get("movie_title") or "Unknown Movie"
        owner_id = BATCH_SESSION.get("admin_id")
        await update.message.reply_text(
            f"⚠️ Active movie batch `{active_title}` dusre admin (`{owner_id}`) ne start kiya hai.\n"
            "👉 Unse `/done` karwayein ya force-reset ke liye `/cancelbatch` chalayein.",
            parse_mode="Markdown",
        )
        return
    if movie_batch_active and BATCH_SESSION.get("admin_id") == admin_id:
        if (
            not session
            or session.get("kind") != "movie"
            or session.get("start_failed")
        ):
            session = batch_upload_coordinator.reconcile_movie_session(admin_id)
    if (
        not movie_batch_active
        or not session
        or session.get("kind") != "movie"
        or session.get("start_failed")
        or BATCH_SESSION.get("admin_id") != admin_id
    ):
        if session and (session.get("start_failed") or session.get("kind") == "movie"):
            batch_upload_coordinator.force_clear(admin_id)
        await update.message.reply_text("❌ Koi batch active nahi hai!")
        return

    if not batch_upload_coordinator.claim_finalization(admin_id, session):
        return
    
    status_msg = await update.message.reply_text("🔄 **Batch complete kar raha hoon...**", parse_mode='Markdown')
    batch_id = session.get("batch_id") or BATCH_SESSION.get("batch_id")

    try:
        await batch_upload_coordinator.wait_for_prior_uploads(admin_id, session)
        if batch_id:
            await run_async(
                _batch_job_update,
                batch_id,
                status="processing",
                closing_update_id=session.get("closing_update_id"),
                lease_owner=BATCH_PROCESS_ID,
            )

        movie_id = BATCH_SESSION.get('movie_id')
        movie_title = BATCH_SESSION.get('movie_title', 'Unknown')
        movie_year = BATCH_SESSION.get('year', '')
        movie_category = BATCH_SESSION.get('category', '')
        
        # DB से क्वालिटी और डेटा निकालें
        conn = get_db_connection()
        if not conn:
            raise RuntimeError("Database unavailable while finalizing batch")
        cur = conn.cursor()
        try:
            cur.execute("SELECT genre, language, \"cast\", poster_url, rating FROM movies WHERE id = %s", (movie_id,))
            minfo = cur.fetchone()
            cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
            qrows = cur.fetchall()
        finally:
            cur.close()
            close_db_connection(conn)

        db_genre = minfo[0] if minfo and minfo[0] else "Unknown"
        db_lang = minfo[1] if minfo and minfo[1] else "Hindi (LiNE) + HC-ESubs"
        m_poster = minfo[3] if minfo else None
        m_rating = minfo[4] if minfo else "N/A"

        # क्वालिटी अलाइनमेंट
        res_list = sorted(list(set(re.search(r'(\d{3,4}p)', r[0]).group(1) for r in qrows if re.search(r'(\d{3,4}p)', r[0]))), key=lambda x: int(x.replace('p','')), reverse=True)
        dynamic_res = " | ".join(res_list) if res_list else "1080p | 720p | 480p"

        # 🎯 Cinema Minimal Post Template (Option 1)
        caption = build_cinema_channel_caption(
            title=movie_title,
            year=movie_year,
            genre=db_genre,
            language=db_lang,
            resolutions=res_list or dynamic_res,
            rating=m_rating,
        )
        
        # 🚫 AI Alias Generation OFF — Flask Web App mein Google Suggest + pg_trgm already handles typos
        # generate_aliases_gemini() hata diya — Gemini API keys bachegi + DB clean rahega
        aliases = []
        alias_count = 0

        # 🚀 POST TO FORUM
        forum_post_status = "⏳ Posting to Forum..."
        

        # --- SECURE LINK FOR SUPERBATCH POST ---
        secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"

        post_keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
            [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
        ])
        
        photo_to_send = m_poster if (m_poster and m_poster != 'N/A' and m_poster.startswith('http')) else None
        if not photo_to_send:
            thumb_file_id = context.bot_data.get(f"auto_thumb_{movie_id}")
            if thumb_file_id:
                photo_to_send = thumb_file_id
        if not photo_to_send: photo_to_send = DEFAULT_POSTER

        saved_files_count = len(qrows)
        if batch_id:
            snapshot = await run_async(_batch_job_snapshot, batch_id, admin_id)
            if snapshot:
                saved_files_count = snapshot[6]

        report = (
            f"🎉 **Batch Completed!**\n\n"
            f"🎬 **Movie:** `{movie_title}`\n"
            f"🆔 **Batch ID:** `{batch_id or 'N/A'}`\n"
            f"📅 **Year:** {movie_year if movie_year else 'N/A'}\n"
            f"🏷️ **Category:** {movie_category}\n"
            f"📂 **Files Saved:** {saved_files_count}\n\n"
        )

        extracted_thumb = BATCH_SESSION.get('extracted_thumb')
        if extracted_thumb: context.bot_data[f"auto_thumb_{movie_id}"] = extracted_thumb

        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🤖 Auto Post (HD TMDB Poster)", callback_data=f"autopost_{movie_id}")],
            [InlineKeyboardButton("📢 Manual Post (Send Poster)", callback_data=f"askposter_{movie_id}")]
        ])

        await _safe_batch_status_edit(
            status_msg, report, parse_mode='Markdown', reply_markup=keyboard
        )

    except Exception as exc:
        logger.error(
            "Batch finalization failed (batch_id=%s, error_class=%s)",
            batch_id,
            type(exc).__name__,
        )
        await _safe_batch_status_edit(
            status_msg,
            "❌ Error during /done. Use /batchstatus with the batch ID to inspect recoverable files.",
        )

    finally:
        if batch_id:
            try:
                await run_async(_batch_job_finish, batch_id, admin_id)
            except Exception as exc:
                logger.error(
                    "Could not finalize batch checkpoint (error_class=%s)",
                    type(exc).__name__,
                )
        _reset_movie_batch_session()
        batch_upload_coordinator.finish(admin_id, session)

                
async def handle_admin_poster(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Admin se photo lekar clean caption ke sath channel me post karega"""
    user_id = update.effective_user.id
    if not is_admin(user_id): 
        return

    # Check karo ki bot photo ka wait kar raha tha ya nahi
    movie_id = context.user_data.get('waiting_for_poster')
    if not movie_id: 
        return # Agar wait nahi kar raha tha, to ignore karo

    if not update.message.photo:
        await update.message.reply_text("❌ Please send a valid PHOTO.")
        return

    # Sabse acchi quality ki photo nikalo
    file_id = update.message.photo[-1].file_id
    status_msg = await update.message.reply_text("⏳ Publishing to channels...")

    # 1. Database se Movie metadata nikalo
    conn = get_db_connection()
    if not conn: return
    try:
        cur = conn.cursor()
        cur.execute("SELECT title, category, genre, language, content_type, year, rating FROM movies WHERE id = %s", (movie_id,))
        res = cur.fetchone()
        qrows = []
        if hasattr(cur, "fetchall"):
            cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
            qrows = cur.fetchall()
        cur.close()
    finally:
        close_db_connection(conn)

    if not res:
        await status_msg.edit_text("❌ Movie not found in DB.")
        context.user_data.pop('waiting_for_poster', None)
        return
    
    m_title = res[0]
    m_category = res[1] or ""
    m_genre = res[2] or "Action, Drama"
    m_lang = res[3] or "Hindi + English"
    m_content_type = res[4] or ""
    m_year = res[5] if len(res) > 5 else None
    m_rating = res[6] if len(res) > 6 else None
    res_list = sorted(
        list(set(re.search(r'(\d{3,4}p)', r[0]).group(1) for r in qrows if r and r[0] and re.search(r'(\d{3,4}p)', r[0]))),
        key=lambda x: int(x.replace('p', '')),
        reverse=True,
    )

    channel_caption = build_cinema_channel_caption(
        title=m_title,
        year=m_year,
        genre=m_genre,
        language=m_lang,
        resolutions=res_list or ["1080p", "720p", "480p"],
        rating=m_rating,
    )

    # 3. Download Buttons Banao
    secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"

    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
        [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
    ])

    # 4. Channels me Post karo
    target_channels, is_anime_target = _resolve_post_target_channels(
        category=m_category,
        genre=m_genre,
        language=m_lang,
        content_type=m_content_type,
    )

    if not target_channels:
        missing_env = "ANIME_CHANNEL_ID" if is_anime_target else "BROADCAST_CHANNELS"
        await status_msg.edit_text(f"❌ Error: No {missing_env} found in .env")
        context.user_data.pop('waiting_for_poster', None)
        return

    # 👇 PER-CHANNEL DUPLICATE CHECK — 7 din me same target channel me post hui ho to skip
    if is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
        await status_msg.edit_text(f"⏭️ <b>{m_title}</b> pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.", parse_mode='HTML')
        context.user_data.pop('waiting_for_poster', None)
        return

    sent_count = 0
    last_error = ""
    post_content_type = "anime" if is_anime_target else ("series" if "series" in str(m_category or "").lower() else "movies")
    for chat_id_str in target_channels:
        try:
            chat_id = int(chat_id_str)
            sent_msg = await context.bot.send_photo(
                chat_id=chat_id,
                photo=file_id,
                caption=channel_caption,
                parse_mode='HTML',
                reply_markup=keyboard
            )
            
            # Restore Feature ke liye DB me save karo
            if sent_msg:
                save_post_to_db(
                    movie_id, chat_id, sent_msg.message_id, "FlimfyBoxBot",  # ✅ NAYA: bot3 hat gaya!
                    channel_caption, file_id, "photo", keyboard.to_dict(), None, post_content_type
                )
                sent_count += 1
        except Exception as e:
            logger.error(f"Auto-post failed for {chat_id_str}: {e}")
            last_error = str(e)

    # 5. Finish and Clear State
    target_label = "Anime Channel" if is_anime_target else f"{sent_count} channels"
    if sent_count > 0:
        await status_msg.edit_text(f"✅ <b>Posted successfully to {target_label}!</b>", parse_mode='HTML')
    else:
        err_note = f"\n❌ <b>Failed Reason:</b> <code>{html_escape(last_error)}</code>" if last_error else ""
        await status_msg.edit_text(f"❌ <b>Failed to post to {target_label}!</b>{err_note}", parse_mode='HTML')
    context.user_data.pop('waiting_for_poster', None)

POST_QUERY_MEDIA_GROUPS = defaultdict(list)
POST_QUERY_TASKS = {}
GLOBAL_ALBUM_CACHE = {}

async def global_album_cacher(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.media_group_id:
        return
    mg_id = msg.media_group_id
    if mg_id not in GLOBAL_ALBUM_CACHE:
        if len(GLOBAL_ALBUM_CACHE) > 500:
            GLOBAL_ALBUM_CACHE.pop(next(iter(GLOBAL_ALBUM_CACHE)))
        GLOBAL_ALBUM_CACHE[mg_id] = []
    GLOBAL_ALBUM_CACHE[mg_id].append(msg)


async def collect_post_query_album(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user_id = update.effective_user.id
    if not is_admin(user_id):
        return

    message = update.message
    if not message or not message.media_group_id:
        return
        
    mg_id = message.media_group_id
    POST_QUERY_MEDIA_GROUPS[mg_id].append(message)
    
    if mg_id not in POST_QUERY_TASKS:
        POST_QUERY_TASKS[mg_id] = asyncio.create_task(process_post_query_album(mg_id, update, context))

def create_image_collage(image_bytes_list):
    from PIL import Image, ImageOps
    import math
    images = []
    for img_bytes in image_bytes_list:
        try:
            img = Image.open(BytesIO(img_bytes)).convert("RGB")
            images.append(img)
        except Exception as e:
            logger.error(f"Failed to open image for collage: {e}")
            
    if not images:
        return None
        
    num_images = len(images)
    if num_images > 4:
        images = images[:4]
        num_images = 4
        
    cols = 2 if num_images >= 2 else 1
    rows = math.ceil(num_images / cols)
    
    cell_size = 600
    
    collage_w = cols * cell_size
    collage_h = rows * cell_size
    
    collage = Image.new("RGB", (collage_w, collage_h), color=(255, 255, 255))
    
    for i, img in enumerate(images):
        row = i // cols
        col = i % cols
        
        fitted_img = ImageOps.fit(img, (cell_size, cell_size), method=Image.Resampling.LANCZOS)
        collage.paste(fitted_img, (col * cell_size, row * cell_size))
        
    output = BytesIO()
    output.name = "collage.jpg"
    collage.save(output, format='JPEG', quality=90)
    output.seek(0)
    return output

async def process_post_query_album(mg_id: str, update: Update, context: ContextTypes.DEFAULT_TYPE):
    await asyncio.sleep(2.5)  # Wait for all album parts to arrive
    
    messages = POST_QUERY_MEDIA_GROUPS.pop(mg_id, [])
    POST_QUERY_TASKS.pop(mg_id, None)
    
    if not messages:
        return
        
    # Find the message with the caption
    caption_msg = None
    for msg in messages:
        if msg.caption and msg.caption.startswith('/post_query'):
            caption_msg = msg
            break
            
    if not caption_msg:
        # Not a post query album, just ignore
        return

    # Now we process the album
    caption_text = caption_msg.caption
    raw_input = caption_text.replace('/post_query', '').strip()
    
    if ',' in raw_input:
        parts = raw_input.split(',', 1)
        query_text = parts[0].strip()
        custom_msg = parts[1].strip()
    else:
        query_text = raw_input
        custom_msg = ""

    if not query_text:
        await caption_msg.reply_text("❌ Movie name missing")
        return

    # Find Movie in DB
    movie_id = None
    movie_title_db = query_text
    movie_category = ""
    movie_genre = ""
    movie_lang = ""
    movie_content_type = ""
    movie_year = None
    movie_rating = None
    res_list = []
    conn = get_db_connection()

    if conn:
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT id, category, genre, language, content_type, title, year, rating FROM movies WHERE title ILIKE %s LIMIT 1",
                (f"%{query_text}%",)
            )
            row = cur.fetchone()
            if row:
                movie_id = row[0]
                movie_category = row[1] or ""
                movie_genre = row[2] or ""
                movie_lang = row[3] or ""
                movie_content_type = row[4] or ""
                if len(row) > 5 and row[5]:
                    movie_title_db = row[5]
                movie_year = row[6] if len(row) > 6 else None
                movie_rating = row[7] if len(row) > 7 else None
                if hasattr(cur, "fetchall"):
                    cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
                    qrows = cur.fetchall()
                    res_list = sorted(
                        list(set(
                            re.search(r'(\d{3,4}p)', r[0]).group(1)
                            for r in qrows
                            if r and r[0] and re.search(r'(\d{3,4}p)', r[0])
                        )),
                        key=lambda x: int(x.replace('p', '')),
                        reverse=True,
                    )
            cur.close()
        except Exception as e:
            logger.error(f"DB Error: {e}")
        finally:
            close_db_connection(conn)

    # Generate Secure Links
    bot1 = "FlimfyBox_SearchBot"
    bot2 = "urmoviebot"
    bot3 = "FlimfyBoxBot"
    
    if movie_id:
        secure_link = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
        link1 = secure_link
        link2 = secure_link
        link3 = secure_link
    else:
        import re
        safe_query = re.sub(r'[^a-zA-Z0-9_-]', '', query_text.replace(' ', '_'))
        link_param = f"q_{safe_query}"[:64]
        
        link1 = f"https://t.me/{bot1}?start={link_param}"
        link2 = f"https://t.me/{bot2}?start={link_param}"
        link3 = f"https://t.me/{bot3}?start={link_param}"

    # Build Keyboard
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📤 Click Here To Download 📤", url=link1)],
        [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
    ])

    # Build Caption (Option 1: Cinema Minimal)
    channel_caption = build_cinema_channel_caption(
        title=movie_title_db,
        year=movie_year,
        genre=movie_genre,
        language=movie_lang or "Hindi",
        resolutions=res_list or ["1080p", "720p", "480p"],
        rating=movie_rating,
        note=custom_msg,
    )

    # Send to Channels
    target_channels, is_anime_target = _resolve_post_target_channels(
        category=movie_category,
        genre=movie_genre,
        language=movie_lang,
        content_type=movie_content_type,
    )

    if not target_channels:
        missing_env = "ANIME_CHANNEL_ID" if is_anime_target else "BROADCAST_CHANNELS"
        await caption_msg.reply_text(f"❌ No {missing_env} configured in .env")
        return

    if movie_id and is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
        await caption_msg.reply_text(f"⏭️ <b>{query_text}</b> pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.", parse_mode='HTML')
        return

    # Build the collage
    messages.sort(key=lambda x: x.message_id)
    
    if any(m.video for m in messages):
        await caption_msg.reply_text("❌ Videos wale album supported nahi hain. Sirf images ka album ya single video bhejein.")
        return

    photo_msgs = [m for m in messages if m.photo]
    if not photo_msgs:
        return

    status_msg = await caption_msg.reply_text("⏳ Generating image collage, please wait...")

    image_bytes_list = []
    for m in photo_msgs:
        try:
            file = await context.bot.get_file(m.photo[-1].file_id)
            img_bytes = await file.download_as_bytearray()
            image_bytes_list.append(img_bytes)
        except Exception as e:
            logger.error(f"Error downloading image for collage: {e}")

    collage_bytesio = await run_async(create_image_collage, image_bytes_list)
    
    if not collage_bytesio:
        await status_msg.edit_text("❌ Failed to create image collage.")
        return

    sent_count = 0
    failed_list = []
    post_content_type = "anime" if is_anime_target else "movies"

    for chat_id_str in target_channels:
        try:
            chat_id = int(chat_id_str)
            logger.info(f"📤 Sending Collage to {chat_id}...")
            
            # Reset the pointer of the BytesIO object for each upload
            collage_bytesio.seek(0)
            
            # Send single photo with caption and keyboard
            sent_msg = await context.bot.send_photo(
                chat_id=chat_id,
                photo=collage_bytesio,
                caption=channel_caption,
                reply_markup=keyboard,
                parse_mode='HTML'
            )

            # Save post to db for restore
            if sent_msg and movie_id:
                try:
                    # Save the collage photo to db
                    save_post_to_db(
                        movie_id, chat_id, sent_msg.message_id, "FlimfyBoxBot",
                        channel_caption, sent_msg.photo[-1].file_id, "photo", keyboard.to_dict(), None, post_content_type
                    )
                except Exception as save_err:
                    logger.warning(f"Album DB save failed (non-critical): {save_err}")

            if sent_msg:
                sent_count += 1

        except Exception as e:
            failed_list.append(f"{chat_id_str}: {str(e)[:30]}")
            logger.error(f"Error sending collage to {chat_id_str}: {e}")

    await status_msg.delete()

    # Final Report
    report = f"✅ <b>Post Processed (Collage: {len(photo_msgs)} images)</b>\n\n"
    report += f"📤 <b>Sent:</b> {sent_count}/{len(target_channels)}\n"
    report += f"❌ <b>Failed:</b> {len(failed_list)}\n\n"
    report += f"🎬 <b>Movie:</b> {query_text}\n"
    report += f"📝 <b>Extra:</b> {custom_msg or 'None'}"

    if failed_list:
        report += "\n\n<b>Errors:</b>\n"
        for err in failed_list[:3]:
            report += f"• {err}\n"

    await caption_msg.reply_text(report, parse_mode='HTML')


async def admin_post_query(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    ✅ FIXED: Smart Post Generator with proper error handling
    """
    try:
        user_id = update.effective_user.id
        if not is_admin(user_id):
            return

        message = update.message
        
        # 1. Check Media
        if not (message.photo or message.video):
            await message.reply_text("❌ Photo ya Video bhejo caption ke sath")
            return

        if message.media_group_id:
            # Media groups are handled by collect_post_query_album instead
            return

        caption_text = message.caption or ""
        if not caption_text.startswith('/post_query'):
            return

        # 2. Extract Media
        file_id = None
        media_type = 'photo'

        if message.photo:
            file_id = message.photo[-1].file_id
            media_type = 'photo'
        elif message.video:
            file_id = message.video.file_id
            media_type = 'video'

        # 3. Parse Query
        raw_input = caption_text.replace('/post_query', '').strip()
        
        if ',' in raw_input:
            parts = raw_input.split(',', 1)
            query_text = parts[0].strip()
            custom_msg = parts[1].strip()
        else:
            query_text = raw_input
            custom_msg = ""

        if not query_text:
            await message.reply_text("❌ Movie name missing")
            return

        # 4. Find Movie in DB
        movie_id = None
        movie_title_db = query_text
        movie_category = ""
        movie_genre = ""
        movie_lang = ""
        movie_content_type = ""
        movie_year = None
        movie_rating = None
        res_list = []
        conn = get_db_connection()

        if conn:
            try:
                cur = conn.cursor()
                cur.execute(
                    "SELECT id, category, genre, language, content_type, title, year, rating FROM movies WHERE title ILIKE %s LIMIT 1",
                    (f"%{query_text}%",)
                )
                row = cur.fetchone()
                if row:
                    movie_id = row[0]
                    movie_category = row[1] or ""
                    movie_genre = row[2] or ""
                    movie_lang = row[3] or ""
                    movie_content_type = row[4] or ""
                    if len(row) > 5 and row[5]:
                        movie_title_db = row[5]
                    movie_year = row[6] if len(row) > 6 else None
                    movie_rating = row[7] if len(row) > 7 else None
                    if hasattr(cur, "fetchall"):
                        cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
                        qrows = cur.fetchall()
                        res_list = sorted(
                            list(set(
                                re.search(r'(\d{3,4}p)', r[0]).group(1)
                                for r in qrows
                                if r and r[0] and re.search(r'(\d{3,4}p)', r[0])
                            )),
                            key=lambda x: int(x.replace('p', '')),
                            reverse=True,
                        )
                cur.close()
            except Exception as e:
                logger.error(f"DB Error: {e}")
            finally:
                close_db_connection(conn)

        # 5. Generate Secure Links (Anti-Bot)
        bot1 = "FlimfyBox_SearchBot"
        bot2 = "urmoviebot"
        bot3 = "FlimfyBoxBot"
        
        if movie_id:
            # ✅ FIXED: Web App Secure Link (Exactly like /superdone)
            secure_link = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
            link1 = secure_link
            link2 = secure_link
            link3 = secure_link
        else:
            import re
            # ⚠️ Agar movie DB me nahi hai (Sirf search query hai), to purana link chalega
            # Clean text to contain only alphanumeric, underscores, and hyphens, and limit to 64 bytes
            safe_query = re.sub(r'[^a-zA-Z0-9_-]', '', query_text.replace(' ', '_'))
            link_param = f"q_{safe_query}"[:64]
            
            link1 = f"https://t.me/{bot1}?start={link_param}"
            link2 = f"https://t.me/{bot2}?start={link_param}"
            link3 = f"https://t.me/{bot3}?start={link_param}"

        # 6. Build Keyboard
        if movie_id:
            # ✅ Yahan se web_app= hata diya hai, ab direct tumhara /watch/ wala link khulega
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Click Here To Download 📤", url=link1)],
                [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
            ])
        else:
            # Agar fallback tg:// link hai, toh normal URL rehne do
            keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("📤 Click Here To Download 📤", url=link1)],
                [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
            ])
        # 7. Build Caption (Option 1: Cinema Minimal)
        channel_caption = build_cinema_channel_caption(
            title=movie_title_db,
            year=movie_year,
            genre=movie_genre,
            language=movie_lang or "Hindi",
            resolutions=res_list or ["1080p", "720p", "480p"],
            rating=movie_rating,
            note=custom_msg,
        )

        # 8. Send to Channels (Anime → Anime Channel, Baaki → BROADCAST_CHANNELS)
        target_channels, is_anime_target = _resolve_post_target_channels(
            category=movie_category,
            genre=movie_genre,
            language=movie_lang,
            content_type=movie_content_type,
        )

        if not target_channels:
            missing_env = "ANIME_CHANNEL_ID" if is_anime_target else "BROADCAST_CHANNELS"
            await message.reply_text(f"❌ No {missing_env} configured in .env")
            return

        # 👇 PER-CHANNEL DUPLICATE CHECK — 7 din me same target channel me post hui ho to skip
        if movie_id and is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
            await message.reply_text(f"⏭️ <b>{query_text}</b> pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.", parse_mode='HTML')
            return

        sent_count = 0
        failed_list = []

        for chat_id_str in target_channels:
            try:
                # ✅ FIXED: Parse channel ID properly
                try:
                    chat_id = int(chat_id_str)
                except ValueError:
                    failed_list.append(f"Invalid ID: {chat_id_str}")
                    continue

                logger.info(f"📤 Sending to {chat_id}...")

                sent_msg = None

                if media_type == 'video':
                    sent_msg = await context.bot.send_video(
                        chat_id=chat_id,
                        video=file_id,
                        caption=channel_caption,
                        reply_markup=keyboard,
                        parse_mode='HTML'
                    )
                else:
                    sent_msg = await context.bot.send_photo(
                        chat_id=chat_id,
                        photo=file_id,
                        caption=channel_caption,
                        reply_markup=keyboard,
                        parse_mode='HTML'
                    )

                if sent_msg:
                    logger.info(f"✅ Sent to {chat_id}, Message ID: {sent_msg.message_id}")
                    sent_count += 1

            except telegram.error.BadRequest as e:
                error = str(e)
                if "group is deactivated" in error or "not found" in error:
                    failed_list.append(f"{chat_id_str}: Channel inactive/deleted")
                else:
                    failed_list.append(f"{chat_id_str}: {error}")
                logger.error(f"BadRequest for {chat_id_str}: {e}")
                
            except telegram.error.Forbidden as e:
                failed_list.append(f"{chat_id_str}: Bot blocked/no access")
                logger.error(f"Forbidden for {chat_id_str}: {e}")
                
            except Exception as e:
                failed_list.append(f"{chat_id_str}: {str(e)[:30]}")
                logger.error(f"Error sending to {chat_id_str}: {e}")

        # 9. Final Report
        report = f"""✅ <b>Post Processed ({media_type.capitalize()})</b>

📤 <b>Sent:</b> {sent_count}/{len(target_channels)}
❌ <b>Failed:</b> {len(failed_list)}

🎬 <b>Movie:</b> {query_text}
📝 <b>Extra:</b> {custom_msg or 'None'}"""

        if failed_list:
            report += "\n\n<b>Errors:</b>\n"
            for err in failed_list[:3]:  # Show first 3 errors
                report += f"• {err}\n"

        await message.reply_text(report, parse_mode='HTML')

    except Exception as e:
        logger.error(f"Critical error in post_query: {e}", exc_info=True)


async def admin_post_query_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Reply-based /post_query mode.
    Command format: /post_query Custom Movie Name (as a reply to a media message)
    """
    try:
        user_id = update.effective_user.id
        if not is_admin(user_id):
            return

        message = update.message
        # Check if it's a reply
        if not message.reply_to_message:
            return

        replied_msg = message.reply_to_message
        if not (replied_msg.photo or replied_msg.video):
            # Ignore if not replying to media
            return

        command_text = message.text or ""
        if not command_text.startswith('/post_query'):
            return

        query_text = command_text.replace('/post_query', '', 1).strip()
        if not query_text:
            await message.reply_text("❌ Movie name missing. Use: /post_query Custom Movie Name")
            return

        # 1. Database Lookup
        movie_id = None
        movie_category = ""
        movie_genre = ""
        movie_lang = ""
        movie_content_type = ""
        conn = get_db_connection()
        if conn:
            try:
                cur = conn.cursor()
                cur.execute(
                    "SELECT id, category, genre, language, content_type FROM movies WHERE title ILIKE %s LIMIT 1",
                    (f"%{query_text}%",)
                )
                row = cur.fetchone()
                if row:
                    movie_id = row[0]
                    movie_category = row[1] or ""
                    movie_genre = row[2] or ""
                    movie_lang = row[3] or ""
                    movie_content_type = row[4] or ""
                cur.close()
            except Exception as e:
                logger.error(f"DB Error: {e}")
            finally:
                close_db_connection(conn)

        # 2. Generate Secure Links
        bot1 = "FlimfyBox_SearchBot"
        bot2 = "urmoviebot"
        bot3 = "FlimfyBoxBot"
        
        if movie_id:
            secure_link = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
            link1 = secure_link
            link2 = secure_link
            link3 = secure_link
        else:
            import re
            safe_query = re.sub(r'[^a-zA-Z0-9_-]', '', query_text.replace(' ', '_'))
            link_param = f"q_{safe_query}"[:64]
            link1 = f"https://t.me/{bot1}?start={link_param}"
            link2 = f"https://t.me/{bot2}?start={link_param}"
            link3 = f"https://t.me/{bot3}?start={link_param}"

        # 3. Build Keyboard
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("📤 Click Here To Download 📤", url=link1)],
            [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)]
        ])

        # 4. Target Channels
        target_channels, is_anime_target = _resolve_post_target_channels(
            category=movie_category,
            genre=movie_genre,
            language=movie_lang,
            content_type=movie_content_type,
        )

        if not target_channels:
            missing_env = "ANIME_CHANNEL_ID" if is_anime_target else "BROADCAST_CHANNELS"
            await message.reply_text(f"❌ No {missing_env} configured in .env")
            return

        # 5. Per-Channel Duplicate Check
        if movie_id and is_movie_posted_recently(movie_id, days=7, channel_ids=target_channels):
            await message.reply_text(f"⏭️ <b>{query_text}</b> pehle se 7 din ke andar is channel mein post ho chuki hai. Skipping.", parse_mode='HTML')
            return

        # 6. Copy Media Logic
        is_album = bool(replied_msg.media_group_id)
        sent_count = 0
        failed_list = []

        if is_album:
            mg_id = replied_msg.media_group_id
            if mg_id not in GLOBAL_ALBUM_CACHE:
                await message.reply_text("❌ Album not found in cache. Please forward the album to the bot again and then reply.")
                return
                
            album_messages = GLOBAL_ALBUM_CACHE[mg_id]
            album_messages.sort(key=lambda x: x.message_id)
            ordered_message_ids = [m.message_id for m in album_messages]
            
            # Find caption index in original album
            caption_index = -1
            for i, m in enumerate(album_messages):
                if m.caption:
                    caption_index = i
                    break
            
            if caption_index == -1:
                caption_index = 0

            for chat_id_str in target_channels:
                try:
                    chat_id = int(chat_id_str)
                    copied = await context.bot.copy_messages(
                        chat_id=chat_id,
                        from_chat_id=replied_msg.chat_id,
                        message_ids=ordered_message_ids
                    )
                    
                    if copied and len(copied) > caption_index:
                        await context.bot.edit_message_reply_markup(
                            chat_id=chat_id,
                            message_id=copied[caption_index].message_id,
                            reply_markup=keyboard
                        )
                    sent_count += 1
                except Exception as e:
                    failed_list.append(f"{chat_id_str}: {str(e)[:30]}")
                    logger.error(f"Error copying album to {chat_id_str}: {e}")
                    
        else:
            # Single photo/video
            for chat_id_str in target_channels:
                try:
                    chat_id = int(chat_id_str)
                    await context.bot.copy_message(
                        chat_id=chat_id,
                        from_chat_id=replied_msg.chat_id,
                        message_id=replied_msg.message_id,
                        reply_markup=keyboard
                    )
                    sent_count += 1
                except Exception as e:
                    failed_list.append(f"{chat_id_str}: {str(e)[:30]}")
                    logger.error(f"Error copying media to {chat_id_str}: {e}")

        # Final Report
        media_type = 'album' if is_album else ('video' if replied_msg.video else 'photo')
        report = f"✅ <b>Post Processed ({media_type.capitalize()}) [Reply Mode]</b>\n\n"
        report += f"📤 <b>Sent:</b> {sent_count}/{len(target_channels)}\n"
        report += f"❌ <b>Failed:</b> {len(failed_list)}\n\n"
        report += f"🎬 <b>Movie:</b> {query_text}"

        if failed_list:
            report += "\n\n<b>Errors:</b>\n"
            for err in failed_list[:3]:
                report += f"• {err}\n"

        await message.reply_text(report, parse_mode='HTML')
        
        # Delete the command message
        try:
            await message.delete()
        except Exception:
            pass

    except Exception as e:
        logger.error(f"Critical error in admin_post_query_text: {e}", exc_info=True)
        await message.reply_text(f"❌ Error: {str(e)[:100]}")

# ==========================================
# 🚀 AUTO MASS-FORWARD & LINK SHORTENER
# ==========================================

async def shorten_link(long_url):
    """GPLinks API se link chota karke Earning link banata hai."""
    api_key = os.environ.get('GPLINKS_API_KEY')
    if not api_key:
        return long_url # Agar API key nahi hai, toh purana link hi chalne do
        
    api_url = f"https://gplinks.in/api?api={api_key}&url={long_url}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(api_url) as resp:
                data = await resp.json()
                if data.get("status") == "success":
                    return data.get("shortenedUrl")
    except Exception as e:
        print(f"Shortener Error: {e}")
    return long_url


# ==========================================
# 🚀 18+ MASS-FORWARD BATCH SYSTEM (SAFE)
# ==========================================

async def shorten_link(long_url):
    """GPLinks API se link chota karke Earning link banata hai."""
    api_key = os.environ.get('GPLINKS_API_KEY')
    if not api_key:
        return long_url
        
    api_url = f"https://gplinks.in/api?api={api_key}&url={long_url}"
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(api_url) as resp:
                data = await resp.json()
                if data.get("status") == "success":
                    return data.get("shortenedUrl")
    except Exception as e:
        logger.error(f"Shortener Error: {e}")
    return long_url

# ==================== 18+ BATCH 400-FILE AUTOMATION SYSTEM (ISOLATED FROM SUPERBATCH) ====================

BATCH18_MAX_FILES = 400
BATCH18_SESSION_LOCK = asyncio.Lock()
BATCH18_PROCESS_LOCK = asyncio.Lock()
_BATCH18_TABLES_ENSURED = False

BATCH_18_SESSION = {
    'active': False,
    'status': 'idle',  # idle | collecting | processing
    'batch_id': None,
    'admin_id': None,
    'collector': None,
    'files': [],
    'movie_id': None,
    'movie_title': None,
    'file_count': 0,
    'year': '',
    'category': '',
    'language': '',
    'limit_notified': False,
    'cancel_requested': False,
    'progress': {'current_title_index': 0, 'total_titles': 0, 'current_title': ''},
}

LAST_BATCH18_STATE = {
    'batch_id': None,
    'admin_id': None,
    'failed_records': [],
    'summary_text': '',
}


def _reset_batch18_session():
    BATCH_18_SESSION.update({
        'active': False,
        'status': 'idle',
        'batch_id': None,
        'admin_id': None,
        'collector': None,
        'files': [],
        'movie_id': None,
        'movie_title': None,
        'file_count': 0,
        'year': '',
        'category': '',
        'language': '',
        'limit_notified': False,
        'cancel_requested': False,
        'progress': {'current_title_index': 0, 'total_titles': 0, 'current_title': ''},
    })


_batch18_last_checkpoint_error = ""


def _is_batch18_undefined_table_error(exc) -> bool:
    """Detect PostgreSQL UndefinedTable (42P01) for Batch18 checkpoint tables."""
    if getattr(exc, 'pgcode', None) == '42P01':
        return True
    msg = str(exc or '').lower()
    return 'does not exist' in msg and ('batch18_jobs' in msg or 'batch18_job_items' in msg)


def _open_batch18_direct_connection():
    """Open a single short-lived direct psycopg2 connection when the pool is unavailable."""
    if not DATABASE_URL:
        return None
    return psycopg2.connect(DATABASE_URL, connect_timeout=10)


def _batch18_ensure_tables_sync(force: bool = False):
    """Idempotently ensure dedicated batch18_jobs & batch18_job_items tables exist."""
    global _BATCH18_TABLES_ENSURED
    if _BATCH18_TABLES_ENSURED and not force:
        return True
    conn = get_db_connection()
    is_direct = False
    if not conn:
        try:
            conn = _open_batch18_direct_connection()
            is_direct = conn is not None
        except Exception as exc:
            logger.warning("Batch18 table ensure direct connect failed: %s", _sanitize_db_error(exc))
            return False
    if not conn:
        return False
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS batch18_jobs (
                    id TEXT PRIMARY KEY,
                    admin_id BIGINT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'collecting'
                        CHECK (status IN (
                            'collecting', 'processing', 'completed',
                            'completed_with_errors', 'failed', 'cancelled'
                        )),
                    max_files INTEGER NOT NULL DEFAULT 400,
                    collected_count INTEGER NOT NULL DEFAULT 0,
                    duplicates_skipped INTEGER NOT NULL DEFAULT 0,
                    junk_skipped INTEGER NOT NULL DEFAULT 0,
                    titles_total INTEGER NOT NULL DEFAULT 0,
                    titles_posted INTEGER NOT NULL DEFAULT 0,
                    titles_failed INTEGER NOT NULL DEFAULT 0,
                    files_saved INTEGER NOT NULL DEFAULT 0,
                    files_failed INTEGER NOT NULL DEFAULT 0,
                    summary JSONB NOT NULL DEFAULT '{}'::jsonb,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    completed_at TIMESTAMPTZ
                )
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS batch18_job_items (
                    id BIGSERIAL PRIMARY KEY,
                    batch_id TEXT NOT NULL REFERENCES batch18_jobs(id) ON DELETE CASCADE,
                    item_index INTEGER NOT NULL,
                    update_id BIGINT,
                    source_chat_id BIGINT,
                    source_message_id BIGINT,
                    media_type TEXT NOT NULL DEFAULT 'document',
                    file_id TEXT,
                    file_unique_id TEXT,
                    file_name TEXT NOT NULL DEFAULT '',
                    file_size BIGINT NOT NULL DEFAULT 0,
                    caption TEXT NOT NULL DEFAULT '',
                    forward_title TEXT NOT NULL DEFAULT '',
                    detected_title TEXT NOT NULL DEFAULT '',
                    detected_year TEXT NOT NULL DEFAULT '',
                    group_key TEXT NOT NULL DEFAULT '',
                    state TEXT NOT NULL DEFAULT 'pending'
                        CHECK (state IN (
                            'pending', 'processing', 'succeeded',
                            'duplicate', 'downgrade_blocked', 'failed', 'cancelled'
                        )),
                    stage TEXT NOT NULL DEFAULT 'accepted',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    movie_id BIGINT,
                    storage_map JSONB NOT NULL DEFAULT '{}'::jsonb,
                    error_class TEXT,
                    error_detail TEXT,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (batch_id, item_index)
                )
            """)
            cur.execute("""
                ALTER TABLE batch18_job_items
                ADD COLUMN IF NOT EXISTS storage_map JSONB NOT NULL DEFAULT '{}'::jsonb
            """)
        conn.commit()
        _BATCH18_TABLES_ENSURED = True
        return True
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.warning("Batch18 table ensure skipped: %s", _sanitize_db_error(exc))
        return False
    finally:
        if is_direct:
            try:
                conn.close()
            except Exception:
                pass
        else:
            close_db_connection(conn)


def _batch18_db_create_job(batch_id: str, admin_id: int, max_files: int = BATCH18_MAX_FILES):
    """Create the durable Batch18 parent checkpoint row with self-healing retry & direct fallback."""
    global _batch18_last_checkpoint_error
    _batch18_last_checkpoint_error = ""
    ensured_tables_after_missing = False

    for attempt in range(2):
        conn = get_db_connection()
        is_direct = False
        if not conn:
            # Force a pool recovery check on retry, and fall back to a short-lived direct
            # connection if the pool is still unavailable or exhausted.
            if attempt == 0:
                _ensure_db_pool(force=True)
                conn = get_db_connection()
            if not conn:
                try:
                    conn = _open_batch18_direct_connection()
                    is_direct = conn is not None
                except Exception as direct_exc:
                    _batch18_last_checkpoint_error = _sanitize_db_error(direct_exc)
                    logger.warning(
                        "Batch18 create job direct DB fallback failed (attempt=%s): %s",
                        attempt + 1,
                        _batch18_last_checkpoint_error,
                    )
                    if attempt == 0:
                        time.sleep(0.25)
                        continue
                    return None
        if not conn:
            _batch18_last_checkpoint_error = (
                getattr(_db_checkout_tls, 'last_error', '')
                or _db_pool_last_init_error
                or "db_connection_unavailable"
            )
            logger.warning(
                "Batch18 create job could not acquire DB connection (attempt=%s): %s",
                attempt + 1,
                _batch18_last_checkpoint_error,
            )
            if attempt == 0:
                time.sleep(0.25)
                continue
            return None

        missing_table = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch18_jobs (id, admin_id, status, max_files)
                    VALUES (%s, %s, 'collecting', %s)
                    ON CONFLICT (id) DO NOTHING
                    """,
                    (batch_id, admin_id, max_files),
                )
            conn.commit()
            _batch18_last_checkpoint_error = ""
            return batch_id
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            if _is_batch18_undefined_table_error(exc) and not ensured_tables_after_missing:
                missing_table = True
                ensured_tables_after_missing = True
                _batch18_last_checkpoint_error = _sanitize_db_error(exc)
            else:
                _batch18_last_checkpoint_error = _sanitize_db_error(exc)
                logger.warning(
                    "Batch18 create job checkpoint failed (attempt=%s): %s",
                    attempt + 1,
                    _batch18_last_checkpoint_error,
                )
        finally:
            if is_direct:
                try:
                    conn.close()
                except Exception:
                    pass
            else:
                close_db_connection(conn)

        if missing_table:
            _batch18_ensure_tables_sync(force=True)
            continue
        if attempt == 0:
            time.sleep(0.25)

    return None


def _batch18_db_update_job(batch_id: str, **fields):
    if not batch_id:
        return
    allowed = {
        "status", "collected_count", "duplicates_skipped", "junk_skipped",
        "titles_total", "titles_posted", "titles_failed",
        "files_saved", "files_failed", "summary", "completed_at",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return
    assignments = []
    values = []
    for key, val in updates.items():
        if key == "summary":
            assignments.append("summary = %s::jsonb")
            values.append(json.dumps(val or {}))
        elif key == "completed_at" and val == "now":
            assignments.append("completed_at = CURRENT_TIMESTAMP")
        else:
            assignments.append(f"{key} = %s")
            values.append(val)
    assignments.append("updated_at = CURRENT_TIMESTAMP")
    conn = get_db_connection()
    if not conn:
        return
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE batch18_jobs SET " + ", ".join(assignments) + " WHERE id = %s",
                values + [batch_id],
            )
        conn.commit()
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.warning("Batch18 update job checkpoint failed (%s): %s", batch_id, exc)
    finally:
        close_db_connection(conn)


def _batch18_db_add_item(batch_id: str, record: dict):
    global _BATCH18_TABLES_ENSURED
    if not batch_id:
        return None
    ensured_after_missing = False
    for attempt in range(2):
        conn = get_db_connection()
        is_direct = False
        if not conn:
            if attempt == 0:
                _ensure_db_pool(force=True)
                conn = get_db_connection()
            if not conn:
                try:
                    conn = _open_batch18_direct_connection()
                    is_direct = conn is not None
                except Exception as direct_exc:
                    logger.warning(
                        "Batch18 add item direct DB fallback failed (attempt=%s): %s",
                        attempt + 1,
                        _sanitize_db_error(direct_exc),
                    )
                    if attempt == 0:
                        time.sleep(0.2)
                        continue
                    return None
        if not conn:
            if attempt == 0:
                time.sleep(0.2)
                continue
            return None
        missing_table = False
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch18_job_items
                        (batch_id, item_index, update_id, source_chat_id, source_message_id,
                         media_type, file_id, file_unique_id, file_name, file_size,
                         caption, forward_title, detected_title, detected_year)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (batch_id, item_index) DO UPDATE
                        SET updated_at = CURRENT_TIMESTAMP
                    RETURNING id
                    """,
                    (
                        batch_id,
                        int(record.get("index", 0)),
                        record.get("update_id"),
                        record.get("source_chat_id"),
                        record.get("source_message_id"),
                        record.get("media_type") or "document",
                        record.get("file_id"),
                        record.get("file_unique_id"),
                        record.get("file_name") or "",
                        int(record.get("file_size") or 0),
                        record.get("caption") or "",
                        record.get("forward_title") or "",
                        record.get("detected_title") or "",
                        record.get("detected_year") or "",
                    ),
                )
                row = cur.fetchone()
                cur.execute(
                    "UPDATE batch18_jobs SET collected_count = collected_count + 1, updated_at = CURRENT_TIMESTAMP WHERE id = %s",
                    (batch_id,),
                )
            conn.commit()
            _BATCH18_TABLES_ENSURED = True
            return row[0] if row else None
        except Exception as exc:
            try:
                conn.rollback()
            except Exception:
                pass
            if _is_batch18_undefined_table_error(exc) and not ensured_after_missing:
                missing_table = True
                ensured_after_missing = True
            else:
                logger.warning("Batch18 add item checkpoint failed: %s", _sanitize_db_error(exc))
                if attempt == 0:
                    time.sleep(0.2)
                    continue
                return None
        finally:
            if is_direct:
                try:
                    conn.close()
                except Exception:
                    pass
            else:
                close_db_connection(conn)
        if missing_table:
            _batch18_ensure_tables_sync(force=True)
    return None


def _batch18_db_update_item(item_id, **fields):
    if not item_id:
        return
    allowed = {
        "group_key", "state", "stage", "attempts", "movie_id",
        "storage_map", "error_class", "error_detail",
    }
    updates = {k: v for k, v in fields.items() if k in allowed}
    if not updates:
        return
    assignments = []
    values = []
    for k, v in updates.items():
        if k == "storage_map":
            assignments.append("storage_map = %s::jsonb")
            values.append(json.dumps(v or {}))
        else:
            assignments.append(f"{k} = %s")
            values.append(v)
    assignments.append("updated_at = CURRENT_TIMESTAMP")
    values.append(item_id)
    conn = get_db_connection()
    if not conn:
        return
    try:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE batch18_job_items SET " + ", ".join(assignments) + " WHERE id = %s",
                values,
            )
        conn.commit()
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        logger.warning("Batch18 update item checkpoint failed (%s): %s", item_id, exc)
    finally:
        close_db_connection(conn)


def _batch18_db_get_latest_job(admin_id: int):
    _batch18_ensure_tables_sync()
    conn = get_db_connection()
    if not conn:
        return None
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, status, collected_count, duplicates_skipped, junk_skipped,
                       titles_total, titles_posted, titles_failed,
                       files_saved, files_failed, created_at, completed_at
                FROM batch18_jobs
                WHERE admin_id = %s
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (admin_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "id": row[0],
                "status": row[1],
                "collected_count": row[2],
                "duplicates_skipped": row[3],
                "junk_skipped": row[4],
                "titles_total": row[5],
                "titles_posted": row[6],
                "titles_failed": row[7],
                "files_saved": row[8],
                "files_failed": row[9],
                "created_at": row[10],
                "completed_at": row[11],
            }
    except Exception as exc:
        logger.warning("Batch18 fetch latest job failed: %s", exc)
        return None
    finally:
        close_db_connection(conn)


def _batch18_db_get_failed_items(admin_id: int, batch_id: Optional[str] = None):
    _batch18_ensure_tables_sync()
    conn = get_db_connection()
    if not conn:
        return None, []
    try:
        with conn.cursor() as cur:
            target_batch_id = batch_id
            if not target_batch_id:
                cur.execute(
                    """
                    SELECT j.id
                    FROM batch18_jobs j
                    WHERE j.admin_id = %s
                      AND EXISTS (
                          SELECT 1 FROM batch18_job_items i
                          WHERE i.batch_id = j.id AND i.state = 'failed'
                      )
                    ORDER BY j.created_at DESC
                    LIMIT 1
                    """,
                    (admin_id,),
                )
                row = cur.fetchone()
                if not row:
                    return None, []
                target_batch_id = row[0]

            cur.execute(
                """
                SELECT id, item_index, update_id, source_chat_id, source_message_id,
                       media_type, file_id, file_unique_id, file_name, file_size,
                       caption, forward_title, detected_title, detected_year,
                       COALESCE(storage_map, '{}'::jsonb)
                FROM batch18_job_items
                WHERE batch_id = %s AND state = 'failed'
                ORDER BY item_index ASC
                """,
                (target_batch_id,),
            )
            rows = cur.fetchall()
            records = []
            for r in rows:
                raw_smap = r[14] if len(r) > 14 else {}
                if isinstance(raw_smap, str):
                    try:
                        raw_smap = json.loads(raw_smap)
                    except Exception:
                        raw_smap = {}
                records.append({
                    "batch_item_id": r[0],
                    "index": r[1],
                    "update_id": r[2],
                    "source_chat_id": r[3],
                    "source_message_id": r[4],
                    "media_type": r[5] or "document",
                    "file_id": r[6],
                    "file_unique_id": r[7],
                    "file_name": r[8] or "File",
                    "file_size": int(r[9] or 0),
                    "caption": r[10] or "",
                    "forward_title": r[11] or "",
                    "detected_title": r[12] or "",
                    "detected_year": r[13] or "",
                    "storage_map": dict(raw_smap) if isinstance(raw_smap, dict) else {},
                    "message": None,
                })
            return target_batch_id, records
    except Exception as exc:
        logger.warning("Batch18 fetch failed items error: %s", exc)
        return None, []
    finally:
        close_db_connection(conn)


async def batch18_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Start Batch18 only after its durable parent checkpoint exists."""
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        return

    if BATCH_SESSION.get('active'):
        await update.message.reply_text("❌ पहले से नॉर्मल बैच चल रहा है। कृपया उसे /done या /cancel करें।")
        return

    if SUPER_BATCH_SESSION.get('active'):
        await update.message.reply_text("❌ पहले से SuperBatch चल रहा है। कृपया उसे /superdone या /cancel करें।")
        return

    from services.batch18_automation import Batch18Collector, MAX_BATCH18_FILES

    job_created = False
    async with BATCH18_SESSION_LOCK:
        if BATCH_18_SESSION.get('active') and BATCH_18_SESSION.get('status') == 'processing':
            await update.message.reply_text(
                "⏳ <b>Batch18 abhi processing mein hai.</b>\n"
                "Live status dekhne ke liye <code>/status18</code> chalayein.",
                parse_mode='HTML',
            )
            return

        if BATCH_18_SESSION.get('active') and BATCH_18_SESSION.get('status') == 'collecting':
            current_count = len(BATCH_18_SESSION.get('files') or [])
            await update.message.reply_text(
                f"🔞 <b>Batch18 pehle se active hai!</b>\n"
                f"📦 Collected: <b>{current_count} / {MAX_BATCH18_FILES}</b>\n\n"
                f"👉 Aur files forward karein ya <code>/done18</code> se start karein.\n"
                f"🛑 Reset karne ke liye <code>/cancel18</code> chalayein.",
                parse_mode='HTML',
            )
            return

        batch_id = f"b18_{uuid.uuid4().hex[:12]}"
        collector = Batch18Collector(max_files=MAX_BATCH18_FILES)

        # Hold the session lock while creating the durable parent row. Incoming
        # file handlers wait on this same lock and cannot accept children until
        # the foreign-key target has committed successfully.
        BATCH_18_SESSION.update({
            'active': True,
            'status': 'starting',
            'batch_id': batch_id,
            'admin_id': user_id,
            'collector': collector,
            'files': collector.records,
            'movie_id': None,
            'movie_title': None,
            'file_count': 0,
            'year': '',
            'category': 'Adult',
            'language': '',
            'limit_notified': False,
            'cancel_requested': False,
            'progress': {'current_title_index': 0, 'total_titles': 0, 'current_title': ''},
        })

        start_error = ""
        try:
            created_batch_id = await run_interactive(
                _batch18_db_create_job,
                batch_id,
                user_id,
                MAX_BATCH18_FILES,
            )
        except Exception as exc:
            logger.exception("Batch18 parent checkpoint initialization raised batch_id=%s", batch_id)
            created_batch_id = None
            start_error = _sanitize_db_error(exc)

        if created_batch_id == batch_id:
            BATCH_18_SESSION['status'] = 'collecting'
            job_created = True
        else:
            _reset_batch18_session()

    if not job_created:
        reason = (start_error or _batch18_last_checkpoint_error or "").strip()
        reason_line = f"\n\n<i>Reason:</i> <code>{html_escape(reason)}</code>" if reason else ""
        await update.message.reply_text(
            "❌ Batch18 could not start because its database checkpoint was unavailable. "
            "No files were accepted; please try <code>/batch18</code> again in a moment."
            f"{reason_line}",
            parse_mode='HTML',
        )
        return

    keyboard = InlineKeyboardMarkup([[
        InlineKeyboardButton("❌ Cancel Batch18", callback_data="cancel_batch18")
    ]])

    await update.message.reply_text(
        f"🔞 <b>18+ Batch18 Auto-System ON!</b>\n"
        f"🆔 <b>Batch ID:</b> <code>{html_escape(batch_id)}</code>\n\n"
        f"📥 <b>1 se {MAX_BATCH18_FILES} tak valid 18+ files forward/upload karein</b> — chahe single movie/series ho ya multiple mixed titles!\n\n"
        f"✨ <b>Batch18 Smart Automation:</b>\n"
        f"• Batch18 ka apna smart parser + identity verification har title ko alag group karega\n"
        f"• Har title ke liye automatic separate Batch18 session + metadata + DB save + auto <code>/done18</code> post chalega\n"
        f"• Duplicate protection, anti-downgrade, retry &amp; DB checkpoints active hain\n\n"
        f"👉 Sab files bhejne ke baad <code>/done18</code> likhein.\n"
        f"📊 Status: <code>/status18</code> | 🔁 Retry failed: <code>/retry18</code> | 🛑 Stop: <code>/cancel18</code>",
        parse_mode='HTML',
        reply_markup=keyboard,
    )

# ============================================================================
# 🔞 BATCH18 MULTI-SOURCE EVIDENCE HELPERS (ISOLATED)
# ============================================================================

def batch18_parse_filename_evidence(raw_text: str) -> dict:
    """Smart deterministic parser for any adult movie, erotic film, JAV code, or OTT web series."""
    from services.batch18_metadata import parse_batch18_text

    parsed = parse_batch18_text(raw_text)
    return {
        'title': parsed['title'],
        'year': parsed['year'],
        'language': parsed['language'],
        'extra_info': parsed['extra_info'],
        'platform': parsed['platform'],
        'content_type': parsed['content_type'],
        'jav_code': parsed['jav_code'],
        'confidence': parsed['confidence'],
        'category': 'Adult',
        'raw': parsed['raw'],
    }


def _batch18_merge_source(source_names, source_name):
    if source_name and source_name not in source_names:
        source_names.append(source_name)


def _batch18_relevant_candidate(item: dict, title: str, year: str = '') -> bool:
    """Reject generic same-word search hits before they become metadata evidence."""
    blob = re.sub(r'[^a-z0-9]+', ' ', f"{item.get('title', '')} {item.get('snippet', '')}".lower()).strip()
    target = re.sub(r'[^a-z0-9]+', ' ', str(title or '').lower()).strip()
    if not target or not blob:
        return False
    if target in blob:
        return True
    tokens = [token for token in target.split() if len(token) > 2]
    if len(tokens) < 2:
        return False
    overlap = sum(1 for token in set(tokens) if re.search(rf'\b{re.escape(token)}\b', blob))
    required = max(2, int(round(len(set(tokens)) * 0.75)))
    if overlap < required:
        return False
    return not year or str(year) in blob or overlap == len(set(tokens))


async def _batch18_cse_search(query: str, image: bool = False) -> list:
    """Use configured Google CSE only as a search transport; never treat one hit as truth."""
    api_key = os.environ.get('GOOGLE_API_KEY')
    cx_id = os.environ.get('GOOGLE_CX_ID')
    if not api_key or not cx_id:
        logger.info('Batch18 source unavailable: Google CSE credentials missing')
        return []
    try:
        params = {'key': api_key, 'cx': cx_id, 'q': query, 'num': 10}
        if image:
            params['searchType'] = 'image'
        response = await run_async(requests.get, 'https://www.googleapis.com/customsearch/v1', params=params, timeout=12)
        data = response.json()
        return data.get('items', []) or []
    except Exception as exc:
        logger.warning('Batch18 CSE search failed type=%s', type(exc).__name__)
        return []


async def _batch18_html_search(query: str) -> list:
    """No-key fallback: parse public search-result HTML, not search snippets as facts."""
    encoded = quote(query)
    headers = {'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 Chrome/120 Safari/537.36'}
    results = []
    for engine, url in (
        ('Bing HTML', f'https://www.bing.com/search?q={encoded}'),
        ('DDG HTML', f'https://html.duckduckgo.com/html/?q={encoded}'),
    ):
        try:
            response = await run_async(requests.get, url, headers=headers, timeout=12)
            if response.status_code != 200:
                continue
            soup = BeautifulSoup(response.text, 'html.parser')
            selectors = ('li.b_algo', '.result')
            nodes = []
            for selector in selectors:
                nodes.extend(soup.select(selector))
            for node in nodes[:10]:
                anchor = node.select_one('h2 a, .result__a, a.result__url')
                if not anchor:
                    continue
                href = anchor.get('href', '')
                label = anchor.get_text(' ', strip=True)
                snippet_node = node.select_one('.b_caption p, .result__snippet')
                snippet = snippet_node.get_text(' ', strip=True) if snippet_node else node.get_text(' ', strip=True)
                if href and label:
                    results.append({'title': label, 'snippet': snippet[:600], 'link': href, 'pagemap': {}, 'engine': engine})
            if results:
                return results
        except Exception as exc:
            logger.info('Batch18 %s fallback failed: %s', engine, exc)
    return results


async def _batch18_youtube_search(title: str, year: str) -> list:
    """Prefer YouTube Data API when configured, otherwise search indexed YouTube pages."""
    key = os.environ.get('YOUTUBE_API_KEY')
    if key:
        try:
            response = await run_async(requests.get, 'https://www.googleapis.com/youtube/v3/search', params={
                'key': key, 'part': 'snippet', 'q': f'{title} {year} official trailer',
                'type': 'video', 'maxResults': 10,
            }, timeout=12)
            items = response.json().get('items', []) or []
            return [{'title': x.get('snippet', {}).get('title', ''),
                     'snippet': x.get('snippet', {}).get('description', ''),
                     'link': f"https://www.youtube.com/watch?v={x.get('id', {}).get('videoId', '')}",
                     'pagemap': {}} for x in items]
        except Exception as exc:
            logger.warning('Batch18 YouTube API failed: %s', exc)
    items = await _batch18_cse_search(f'site:youtube.com "{title}" {year} (trailer OR teaser OR "official")')
    return items or await _batch18_html_search(f'site:youtube.com "{title}" {year} (trailer OR teaser OR "official")')


async def _batch18_ocr_image(url: str) -> str:
    """Best-effort OCR from a public poster/thumbnail; optional dependency, never fatal."""
    if not url:
        return ''
    try:
        import pytesseract
        response = await run_async(requests.get, url, timeout=12, headers={'User-Agent': 'Mozilla/5.0'})
        if response.status_code != 200 or not response.content:
            return ''
        image = Image.open(BytesIO(response.content))
        return (await run_async(pytesseract.image_to_string, image))[:1000].strip()
    except Exception as exc:
        logger.info('Batch18 poster OCR unavailable/failed: %s', exc)
        return ''


async def _batch18_internal_history(title: str, year: str) -> list:
    """Look for prior locally stored series records; always return connection to the pool."""
    def _query_sync():
        hits = []
        conn = get_db_connection()
        if not conn:
            return hits
        try:
            with conn.cursor() as cur:
                cur.execute(
                    'SELECT id, title, year, poster_url, extra_info FROM movies WHERE title ILIKE %s LIMIT 10',
                    (f'%{title}%',),
                )
                for row in cur.fetchall() or []:
                    hits.append({
                        'id': row[0],
                        'title': row[1],
                        'year': row[2],
                        'poster': row[3],
                        'extra_info': row[4],
                    })
        except Exception as exc:
            logger.info('Batch18 internal history unavailable: %s', exc)
        finally:
            close_db_connection(conn)
        return hits

    return await run_async(_query_sync)


async def _batch18_public_evidence(title: str, year: str) -> dict:
    """Search promotional ecosystems and return evidence, not fabricated metadata."""
    sources, candidates, snippets, posters, ocr_text = [], [], [], [], []
    queries = [
        ('XPrimeHub', f'site:xprimehub.rest "{title}" {year}'),
        ('OTTGiri', f'site:ottgiri.com "{title}" {year}'),
        ('TrendDigit', f'site:trenddigit.com "{title}" {year}'),
        ('YouTube', f'site:youtube.com "{title}" {year} official trailer'),
        ('Ullu social', f'site:facebook.com/Ulluappnow "{title}"'),
        ('Atrangii social', f'site:youtube.com "{title}" "Atrangii Originals"'),
        ('OTT social', f'("{title}" OR "{title.replace(" ", "-")}") {year} (Ullu OR WOOW OR Atrangii OR KooKu OR "Rabbit Movies" OR MoodX OR PrimeShots) trailer'),
        ('KooKu / Rabbit / MoodX', f'"{title}" {year} ("KooKu" OR "Rabbit Movies" OR "MoodX") web series'),
        ('Instagram promo', f'site:instagram.com "{title}" {year}'),
        ('Archive trace', f'site:web.archive.org "{title}"'),
        ('News promo', f'"{title}" {year} cast release trailer web series'),
    ]
    for source_name, query in queries:
        items = await _batch18_cse_search(query, image=False)
        if not items:
            items = await _batch18_html_search(query)
            if items:
                source_name = f'{source_name} via web search'
        accepted_from_source = False
        for item in items[:10]:
            title_text = item.get('title', '')
            snippet = item.get('snippet', '')
            link = item.get('link', '')
            item = {'source': source_name, 'title': title_text, 'snippet': snippet, 'link': link}
            if not _batch18_relevant_candidate(item, title, year):
                continue
            candidates.append(item)
            accepted_from_source = True
            if snippet:
                snippets.append(snippet)
        if accepted_from_source:
            _batch18_merge_source(sources, source_name)
    # Direct archive lookup works even when the original OTT page is gone.
    try:
        archive_response = await run_async(requests.get, 'https://web.archive.org/cdx/search/cdx', params={
            'url': f'*{title.replace(" ", "*")}*', 'output': 'json', 'filter': 'statuscode:200',
            'fl': 'timestamp,original,statuscode,mimetype', 'collapse': 'urlkey', 'limit': 20,
        }, timeout=12)
        archive_rows = archive_response.json() if archive_response.status_code == 200 else []
        if isinstance(archive_rows, list) and len(archive_rows) > 1:
            _batch18_merge_source(sources, 'Internet Archive')
            for row in archive_rows[1:]:
                if len(row) >= 2:
                    candidates.append({'source': 'Internet Archive', 'title': title, 'snippet': f'Archived URL: {row[1]}', 'link': f'https://web.archive.org/web/{row[0]}/{row[1]}'})
    except Exception as exc:
        logger.info('Batch18 Internet Archive lookup unavailable: %s', exc)

    image_items = await _batch18_cse_search(f'"{title}" {year} poster thumbnail official', image=True)
    if image_items:
        _batch18_merge_source(sources, 'Poster/Image search')
    for item in image_items[:10]:
        image = item.get('link') or item.get('pagemap', {}).get('cse_image', [{}])[0].get('src')
        if image:
            posters.append(image)
    for poster in posters[:3]:
        text = await _batch18_ocr_image(poster)
        if text:
            ocr_text.append(text)
            candidates.append({'source': 'Poster OCR', 'title': title, 'snippet': text, 'link': poster})
            _batch18_merge_source(sources, 'Poster OCR')
    return {'sources': sources, 'candidates': candidates, 'snippets': snippets, 'posters': posters, 'ocr': ocr_text}


async def _batch18_source_pipeline(title: str, year: str) -> dict:
    has_cse = bool(os.environ.get('GOOGLE_API_KEY') and os.environ.get('GOOGLE_CX_ID'))
    if has_cse:
        evidence = await _batch18_public_evidence(title, year)
    else:
        evidence = {'sources': [], 'candidates': [], 'snippets': [], 'posters': [], 'ocr': []}
    if has_cse or os.environ.get('YOUTUBE_API_KEY'):
        yt = await _batch18_youtube_search(title, year)
        accepted_youtube = [x for x in yt[:10] if _batch18_relevant_candidate(x, title, year)]
        if accepted_youtube:
            _batch18_merge_source(evidence['sources'], 'YouTube')
            evidence['candidates'].extend(
                {'source': 'YouTube', 'title': x.get('title', ''), 'snippet': x.get('snippet', ''), 'link': x.get('link', '')}
                for x in accepted_youtube
            )
    history = await _batch18_internal_history(title, year)
    if history:
        _batch18_merge_source(evidence['sources'], 'Internal history')
    evidence['history'] = history
    evidence['source_count'] = len(evidence['sources'])
    evidence['candidate_count'] = len(evidence['candidates'])
    logger.info('Batch18 evidence sources=%s candidates=%s posters=%s ocr=%s history=%s', evidence['sources'] or ['none'], evidence['candidate_count'], len(evidence['posters']), len(evidence['ocr']), len(history))
    return evidence


async def _batch18_fetch_priority_web_sources(
    query_variants: list,
    movie_name: str,
    movie_year: str = "",
    platform_hint: str = "",
    content_type_hint: str = "",
) -> dict:
    """
    Priority #1 direct web catalog lookup for /batch18.
    Checks in strict order:
      1. https://xprimehub.rest/  (FIRST — outside card featured poster + structured details)
      2. https://ottgiri.com/     (featured poster + detail page OTT/cast/plot)
      3. https://www.trenddigit.com/ (web-series / movie / tvshow endpoints + detail metadata)
    """
    from services.batch18_metadata import (
        PRIORITY_WEB_SOURCES,
        parse_ottgiri_html,
        parse_trenddigit_html,
        parse_xprimehub_post,
        score_wp_catalog_candidate,
    )

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/html;q=0.9,*/*;q=0.8",
    }

    merged = {
        "matched": False,
        "primary_source": "",
        "sources": [],
        "title": "",
        "year": 0,
        "poster_url": None,
        "genre": "",
        "language": "",
        "cast": "",
        "plot": "",
        "platform": "",
        "content_type": "",
    }

    search_terms = [q for q in (query_variants or [movie_name]) if q and str(q).strip()][:2]
    if movie_name and movie_name not in search_terms:
        search_terms.insert(0, movie_name)
    is_movie_hint = "movie" in str(content_type_hint or "").lower()

    for src in PRIORITY_WEB_SOURCES:
        # Short-circuit once every key field is already populated (preserving XPrimeHub priority)
        if (
            merged["poster_url"]
            and merged["plot"]
            and len(merged["plot"]) >= 30
            and merged["cast"]
            and merged["year"] > 0
            and merged["genre"]
        ):
            break

        src_key = src["key"]
        src_label = src["label"]
        base_url = src["base_url"].rstrip("/")
        endpoints = list(src["endpoints"])
        if src_key == "trenddigit" and is_movie_hint:
            endpoints = [
                "/wp-json/wp/v2/movie",
                "/wp-json/wp/v2/web-series",
                "/wp-json/wp/v2/tvshow",
            ]

        best_post = None
        best_score = -100
        best_endpoint = ""

        for q_term in search_terms:
            for ep in endpoints:
                api_url = f"{base_url}{ep}"
                try:
                    resp = await run_async(
                        requests.get,
                        api_url,
                        params={"search": q_term, "_embed": "1", "per_page": 8},
                        headers=headers,
                        timeout=7,
                    )
                    if resp.status_code != 200:
                        continue
                    posts = resp.json()
                    if not isinstance(posts, list) or not posts:
                        continue
                    for post in posts:
                        sc = score_wp_catalog_candidate(
                            post,
                            movie_name,
                            query_year=movie_year,
                            platform_hint=platform_hint,
                            source_key=src_key,
                        )
                        if sc > best_score:
                            best_score = sc
                            best_post = post
                            best_endpoint = ep
                except Exception as exc:
                    logger.info("Batch18 priority source %s (%s) skipped: %s", src_label, ep, type(exc).__name__)
                if best_score >= 120:
                    break
            if best_score >= 110:
                break

        if not best_post or best_score < 75:
            continue

        parsed = {}
        try:
            if src_key == "xprimehub":
                parsed = parse_xprimehub_post(best_post, fallback_title=movie_name)
                # If WP _embedded lacked featuredmedia, fetch detail page for og:image fallback
                if not parsed.get("poster_url") and best_post.get("link"):
                    try:
                        page_resp = await run_async(requests.get, best_post["link"], headers=headers, timeout=7)
                        if page_resp.status_code == 200:
                            from services.batch18_metadata import extract_wp_featured_image
                            parsed["poster_url"] = extract_wp_featured_image(best_post, html_fallback=page_resp.text)
                    except Exception:
                        pass
            elif src_key == "ottgiri":
                page_html = ""
                if best_post.get("link"):
                    try:
                        page_resp = await run_async(requests.get, best_post["link"], headers=headers, timeout=7)
                        if page_resp.status_code == 200:
                            page_html = page_resp.text
                    except Exception:
                        page_html = ""
                parsed = parse_ottgiri_html(page_html, post=best_post, fallback_title=movie_name)
            elif src_key == "trenddigit":
                page_html = ""
                if best_post.get("link"):
                    try:
                        page_resp = await run_async(requests.get, best_post["link"], headers=headers, timeout=7)
                        if page_resp.status_code == 200:
                            page_html = page_resp.text
                    except Exception:
                        page_html = ""
                post_type_slug = best_endpoint.rstrip("/").split("/")[-1]
                parsed = parse_trenddigit_html(
                    page_html,
                    post=best_post,
                    fallback_title=movie_name,
                    post_type=post_type_slug,
                )
        except Exception as parse_exc:
            logger.warning("Batch18 priority source %s parse error: %s", src_label, parse_exc)
            continue

        if not parsed:
            continue

        merged["matched"] = True
        if not merged["primary_source"]:
            merged["primary_source"] = src_label
        if src_label not in merged["sources"]:
            merged["sources"].append(src_label)

        # Priority-first fill: XPrimeHub wins when present; OTTGiri / TrendDigit fill gaps
        if parsed.get("title") and not merged["title"]:
            merged["title"] = parsed["title"]
        if parsed.get("year") and int(parsed["year"]) > 0 and not merged["year"]:
            merged["year"] = int(parsed["year"])
        if parsed.get("poster_url") and not merged["poster_url"]:
            merged["poster_url"] = parsed["poster_url"]
        if parsed.get("genre") and not merged["genre"]:
            merged["genre"] = parsed["genre"]
        if parsed.get("language") and not merged["language"]:
            merged["language"] = parsed["language"]
        if parsed.get("cast") and not merged["cast"]:
            merged["cast"] = parsed["cast"]
        if parsed.get("plot") and (not merged["plot"] or len(merged["plot"]) < 30):
            merged["plot"] = parsed["plot"]
        if parsed.get("platform") and not merged["platform"]:
            merged["platform"] = parsed["platform"]
        if parsed.get("content_type") and not merged["content_type"]:
            merged["content_type"] = parsed["content_type"]

        logger.info(
            "✅ Batch18 Priority Source [%s] matched '%s' (score=%s, poster=%s, cast=%s, plot=%s)",
            src_label,
            parsed.get("title") or movie_name,
            best_score,
            "✅" if parsed.get("poster_url") else "❌",
            "✅" if parsed.get("cast") else "❌",
            "✅" if parsed.get("plot") else "❌",
        )

    return merged


# ============================================================================
# 🔞 ADULT METADATA COMBO ENGINE - Multi-Source Pipeline
# ============================================================================
async def fetch_adult_metadata_combo(
    movie_name: str,
    movie_year: str = "",
    movie_lang: str = "Hindi",
    raw_caption: str = "",
    raw_filename: str = "",
    content_type_hint: str = "",
    platform_hint: str = "",
    jav_code: str = "",
) -> dict:
    """
    Universal Multi-Source Adult / 18+ Metadata Engine:
    Works across Indian OTT web series (Ullu, ALTBalaji, Atrangii, PrimeShots,
    KooKu, Voovi, MoodX, Hunters, Rabbit Movies, RioPlus, Mirchi OTT, etc.),
    Indian adult films, Hollywood, Korean, European, Filipino (Vivamax), and Japanese releases.

    Pipeline (Strict Priority):
      0. Priority Direct Web Catalogs:
         0A. https://xprimehub.rest/  (CHECKED FIRST — outside card poster + full details)
         0B. https://ottgiri.com/
         0C. https://www.trenddigit.com/
      1. TMDB Deep Adult Search (BOTH movie + tv + query variants + full credits/genres/videos)
      1A. IMDb Suggestion API (multi-variant fuzzy match + instant TMDB cross-lookup by IMDb ID)
      1B. OMDb API (exact IMDb ID first, then title variants + year)
      1C. TVMaze API (for web series)
      2. Wikipedia EN + HI (covers BOTH films & web series)
      3. DuckDuckGo Instant Answer (fast fallback when still missing poster/plot)
      4. Google CSE (when configured — incl. KooKu, Rabbit Movies, MoodX, XPrimeHub, OTTGiri, TrendDigit)
      5. Universal AI Enrichment (Gemini key rotation + instant Groq llama-3.3-70b fallback)
    """
    from services.batch18_metadata import (
        build_batch18_search_queries,
        build_imdb_suggestion_url,
        build_universal_adult_ai_prompt,
        detect_ott_platform,
        pick_best_imdb_suggestion,
    )

    resolved_platform = platform_hint or detect_ott_platform(raw_caption, raw_filename, movie_name)
    resolved_content_type = "Web Series" if "series" in str(content_type_hint or "").lower() else "Movie"
    query_variants = build_batch18_search_queries(movie_name, resolved_platform, jav_code)

    result = {
        "title": movie_name,
        "year": int(movie_year) if str(movie_year).isdigit() else 0,
        "poster_url": None,
        "genre": "Adult, Romance, Drama",
        "imdb_id": None,
        "tmdb_id": None,
        "trailer_key": None,
        "rating": "18+",
        "plot": None,
        "cast": "",
        "category": "Adult",
        "content_type": resolved_content_type,
        "platform": resolved_platform,
        "source": "Filename/Caption",
        "evidence_sources": [],
        "identity_status": "Filename-confirmed",
    }

    logger.info(
        f"🔍 Batch18 smart search: '{movie_name}' ({movie_year or 'N/A'}) "
        f"type={resolved_content_type} platform={resolved_platform or '-'} variants={query_variants[:3]}"
    )
    evidence = await _batch18_source_pipeline(movie_name, movie_year)
    result["evidence_sources"] = evidence.get("sources", [])
    if evidence.get("history"):
        result["identity_status"] = "Internally corroborated"
    elif evidence.get("sources"):
        result["identity_status"] = "Public-trace corroborated"
    else:
        result["identity_status"] = "Filename-confirmed"

    # Score public trace candidates if any exist
    scored = []
    normalized_title = re.sub(r'[^a-z0-9]+', ' ', movie_name.lower()).strip()
    title_tokens = {token for token in normalized_title.split() if len(token) > 2}
    for item in evidence.get("candidates", []):
        blob = re.sub(r'[^a-z0-9]+', ' ', f"{item.get('title', '')} {item.get('snippet', '')}".lower())
        overlap = len(title_tokens.intersection(blob.split()))
        score = overlap * 10
        if normalized_title and normalized_title in blob:
            score += 30
        if str(movie_year) and str(movie_year) in blob:
            score += 10
        if any(tag in blob for tag in ('official trailer', 'ullu originals', 'atrangii originals', 'woow', 'kooku', 'primeshots', 'imdb', 'tmdb')):
            score += 15
        if item.get('source') in ('YouTube', 'Ullu social', 'Atrangii social', 'Internet Archive', 'Poster OCR'):
            score += 8
        scored.append((score, item))
    scored.sort(key=lambda pair: pair[0], reverse=True)
    if scored and scored[0][0] >= 35:
        best_score, best_item = scored[0]
        if best_item.get('snippet') and not result["plot"]:
            result["plot"] = best_item['snippet'][:500]
        result["source"] = best_item.get("source", "Public trace")
        result["identity_status"] = f"Evidence score {best_score}"
        result["evidence_sources"] = list(dict.fromkeys(result["evidence_sources"] + [best_item.get('source', 'Public trace')]))
    if not result["poster_url"] and evidence.get("posters"):
        result["poster_url"] = evidence["posters"][0]
    _batch18_merge_source(result["evidence_sources"], "Filename/Caption")

    # ─────────────────────────────────────────────
    # SOURCE 0 (PRIORITY #1): XPrimeHub → OTTGiri → TrendDigit
    # Always checked FIRST before TMDB/IMDb/OMDb/Wiki/AI.
    # ─────────────────────────────────────────────
    priority_web_verified = False
    try:
        pw_data = await _batch18_fetch_priority_web_sources(
            query_variants=query_variants,
            movie_name=movie_name,
            movie_year=movie_year,
            platform_hint=resolved_platform,
            content_type_hint=resolved_content_type,
        )
        if pw_data.get("matched"):
            priority_web_verified = True
            if pw_data.get("title"):
                result["title"] = pw_data["title"]
            if pw_data.get("year") and int(pw_data["year"]) > 0:
                result["year"] = int(pw_data["year"])
            if pw_data.get("poster_url"):
                result["poster_url"] = pw_data["poster_url"]
            if pw_data.get("genre"):
                result["genre"] = pw_data["genre"]
            if pw_data.get("language"):
                result["language"] = pw_data["language"]
            if pw_data.get("cast"):
                result["cast"] = pw_data["cast"]
            if pw_data.get("plot") and len(pw_data["plot"]) > 15:
                result["plot"] = pw_data["plot"]
            if pw_data.get("platform") and not result["platform"]:
                result["platform"] = pw_data["platform"]
            if pw_data.get("content_type") and not content_type_hint:
                result["content_type"] = pw_data["content_type"]
            for s_name in pw_data.get("sources") or []:
                _batch18_merge_source(result["evidence_sources"], s_name)
            result["source"] = "+".join(pw_data.get("sources") or [pw_data.get("primary_source") or "XPrimeHub"])
            result["identity_status"] = f"{pw_data.get('primary_source') or 'XPrimeHub'} verified"
    except Exception as pw_exc:
        logger.warning(f"⚠️ Batch18 priority web sources failed: {pw_exc}")

    # Helper to enrich from TMDB once we have an IMDb ID
    async def _enrich_tmdb_by_imdb(imdb_code: str) -> None:
        if not imdb_code or not TMDB_API_KEY:
            return
        try:
            find_data = await run_async(_tmdb_find_by_imdb_id, imdb_code, 8)
            candidates = (find_data.get("movie_results") or []) + (find_data.get("tv_results") or [])
            if not candidates:
                return
            picked = candidates[0]
            mtype = "tv" if picked in (find_data.get("tv_results") or []) else "movie"
            t_id = picked.get("id")
            if t_id and not result["tmdb_id"]:
                result["tmdb_id"] = t_id
            if picked.get("poster_path") and not result["poster_url"]:
                result["poster_url"] = f"https://image.tmdb.org/t/p/original{picked['poster_path']}"
            if picked.get("overview") and (not result["plot"] or len(result["plot"]) < 30):
                result["plot"] = picked["overview"]
            if mtype == "tv":
                result["content_type"] = "Web Series"
            elif mtype == "movie":
                result["content_type"] = "Movie"
            if t_id:
                det_url = (
                    f"https://api.themoviedb.org/3/{mtype}/{t_id}"
                    f"?api_key={TMDB_API_KEY}&append_to_response=credits,videos"
                )
                det = (await run_async(requests.get, det_url, timeout=8)).json()
                if det and not det.get("status_code"):
                    genres_list = [g.get("name") for g in (det.get("genres") or []) if g.get("name")]
                    if genres_list and result["genre"] in ("Adult, Romance, Drama", "Romance, Drama", "Adult", ""):
                        result["genre"] = ", ".join(genres_list[:4])
                    if det.get("overview") and (not result["plot"] or len(result["plot"]) < 30):
                        result["plot"] = det["overview"]
                    if not result["cast"]:
                        cast_items = (det.get("credits") or {}).get("cast") or []
                        if cast_items:
                            result["cast"] = ", ".join(c.get("name") for c in cast_items[:5] if c.get("name"))
                    if not result["trailer_key"]:
                        for vid in (det.get("videos") or {}).get("results") or []:
                            if vid.get("site") == "YouTube" and vid.get("key") and vid.get("type") in ("Trailer", "Teaser"):
                                result["trailer_key"] = vid["key"]
                                break
            _batch18_merge_source(result["evidence_sources"], "TMDB")
        except Exception as exc:
            logger.warning(f"⚠️ Batch18 TMDB-by-IMDb enrichment failed: {exc}")

    # ─────────────────────────────────────────────
    # SOURCE 1: TMDB Deep Adult Search (Movie + TV + Credits + Videos)
    # ─────────────────────────────────────────────
    try:
        tmdb_data = await run_async(
            fetch_movie_metadata,
            movie_name,
            movie_year,
            movie_lang,
            adult_mode=True,
            hint_category=resolved_content_type,
        )
        if tmdb_data:
            t_title, t_year, t_poster, t_genre, t_imdb, t_rating, t_plot, _t_cat = tmdb_data[:8]
            t_extra = tmdb_data[8] if len(tmdb_data) > 8 and isinstance(tmdb_data[8], dict) else {}

            year_ok = True
            if movie_year and str(movie_year).isdigit() and t_year and t_year > 0:
                if abs(int(movie_year) - t_year) > 3:
                    year_ok = False
                    logger.warning(
                        f"⛔ TMDB year mismatch REJECTED: caption={movie_year}, TMDB={t_year} for '{movie_name}'"
                    )

            if year_ok:
                if t_title and not priority_web_verified:
                    result["title"] = t_title
                if t_year and t_year > 0 and (not priority_web_verified or result["year"] == 0):
                    result["year"] = t_year
                if t_poster and not result["poster_url"]:
                    result["poster_url"] = t_poster
                if t_genre and t_genre not in ("Romance, Drama", "") and (
                    not priority_web_verified or result["genre"] in ("Adult, Romance, Drama", "Romance, Drama", "Adult", "")
                ):
                    result["genre"] = t_genre
                if t_imdb and not result["imdb_id"]:
                    result["imdb_id"] = t_imdb
                if t_rating and t_rating != "N/A" and result["rating"] == "18+":
                    result["rating"] = t_rating
                if t_plot and len(t_plot) > 20 and (not result["plot"] or len(result["plot"]) < 30):
                    result["plot"] = t_plot
                if t_extra.get("tmdb_id") and not result["tmdb_id"]:
                    result["tmdb_id"] = t_extra["tmdb_id"]
                if t_extra.get("cast") and not result["cast"]:
                    result["cast"] = t_extra["cast"]
                if t_extra.get("trailer_key") and not result["trailer_key"]:
                    result["trailer_key"] = t_extra["trailer_key"]
                if t_extra.get("content_type") and not priority_web_verified:
                    result["content_type"] = t_extra["content_type"]
                _batch18_merge_source(result["evidence_sources"], "TMDB")
                if not priority_web_verified:
                    result["source"] = "TMDB"
                    result["identity_status"] = "TMDB verified"
                elif "TMDB" not in result["source"]:
                    result["source"] = f"{result['source']}+TMDB"
                logger.info(
                    f"✅ Batch18 TMDB accepted: {result['title']} ({result['year']}) "
                    f"[{result['content_type']}] poster={'✅' if result['poster_url'] else '❌'}"
                )
    except Exception as e:
        logger.warning(f"⚠️ Batch18 TMDB failed: {e}")

    # ─────────────────────────────────────────────
    # SOURCE 1A: IMDb Suggestion API (Multi-Variant, Fast & Free)
    # ─────────────────────────────────────────────
    if not result["imdb_id"] or not result["poster_url"] or not result["cast"]:
        try:
            best_sug = None
            for q_variant in query_variants[:3]:
                imdb_sug_url = build_imdb_suggestion_url(q_variant)
                sug_resp = await run_async(
                    requests.get,
                    imdb_sug_url,
                    headers={"User-Agent": "Mozilla/5.0"},
                    timeout=6,
                )
                if sug_resp.status_code != 200:
                    continue
                sug_items = sug_resp.json().get("d") or []
                picked = pick_best_imdb_suggestion(
                    sug_items,
                    q_variant,
                    movie_year,
                    content_type_hint=result["content_type"],
                )
                if picked:
                    best_sug = picked
                    break
            if best_sug:
                if not result["imdb_id"]:
                    result["imdb_id"] = best_sug.get("id")
                img_url = (best_sug.get("i") or {}).get("imageUrl")
                if img_url and not result["poster_url"]:
                    result["poster_url"] = img_url
                if best_sug.get("s") and not result["cast"]:
                    result["cast"] = best_sug["s"]
                if best_sug.get("y") and result["year"] == 0:
                    result["year"] = int(best_sug["y"])
                qid = str(best_sug.get("qid") or "").lower()
                if qid in ("tvseries", "tvminiseries"):
                    result["content_type"] = "Web Series"
                elif qid in ("movie", "short", "video") and not content_type_hint:
                    result["content_type"] = "Movie"
                _batch18_merge_source(result["evidence_sources"], "IMDb")
                result["source"] = result["source"] + "+IMDb" if result["source"] not in ("Default", "Filename/Caption") else "IMDb"
                if result["identity_status"] == "Filename-confirmed":
                    result["identity_status"] = "IMDb verified"
                logger.info(f"✅ Batch18 IMDb Suggestion found: {best_sug.get('l')} ({best_sug.get('id')})")

                # If TMDB didn't match by title, cross-enrich via IMDb ID right away!
                if result["imdb_id"] and (not result["tmdb_id"] or not result["plot"] or not result["poster_url"]):
                    await _enrich_tmdb_by_imdb(result["imdb_id"])
        except Exception as e:
            logger.warning(f"⚠️ Batch18 IMDb Suggestion failed: {e}")

    # ─────────────────────────────────────────────
    # SOURCE 1B: OMDb API (IMDb ID exact first, then title variants)
    # ─────────────────────────────────────────────
    if (not result["poster_url"] or not result["plot"] or not result["cast"] or result["rating"] == "18+") and os.environ.get("OMDB_API_KEY"):
        try:
            omdb_data = {}
            if result["imdb_id"]:
                omdb_resp = await run_async(
                    requests.get,
                    "https://www.omdbapi.com/",
                    params={"apikey": os.environ["OMDB_API_KEY"], "i": result["imdb_id"], "plot": "full"},
                    timeout=8,
                )
                omdb_data = omdb_resp.json()
            if omdb_data.get("Response") != "True":
                for q_variant in query_variants[:2]:
                    omdb_params = {"apikey": os.environ["OMDB_API_KEY"], "t": q_variant, "plot": "full"}
                    if movie_year and str(movie_year).isdigit():
                        omdb_params["y"] = str(movie_year)
                    omdb_resp = await run_async(requests.get, "https://www.omdbapi.com/", params=omdb_params, timeout=8)
                    omdb_data = omdb_resp.json()
                    if omdb_data.get("Response") != "True" and "y" in omdb_params:
                        omdb_params.pop("y", None)
                        omdb_resp = await run_async(requests.get, "https://www.omdbapi.com/", params=omdb_params, timeout=8)
                        omdb_data = omdb_resp.json()
                    if omdb_data.get("Response") == "True":
                        break
            if omdb_data.get("Response") == "True":
                o_year = str(omdb_data.get("Year", ""))[:4]
                year_ok = not (movie_year and str(movie_year).isdigit() and o_year.isdigit() and abs(int(movie_year) - int(o_year)) > 3)
                if year_ok:
                    if not result["imdb_id"] and omdb_data.get("imdbID") not in (None, "", "N/A"):
                        result["imdb_id"] = omdb_data["imdbID"]
                    if not result["poster_url"] and omdb_data.get("Poster") not in (None, "", "N/A"):
                        result["poster_url"] = omdb_data["Poster"]
                    if (not result["plot"] or len(result["plot"]) < 30) and omdb_data.get("Plot") not in (None, "", "N/A"):
                        result["plot"] = omdb_data["Plot"][:450]
                    if not result["cast"] and omdb_data.get("Actors") not in (None, "", "N/A"):
                        result["cast"] = omdb_data["Actors"]
                    if omdb_data.get("imdbRating") not in (None, "", "N/A"):
                        result["rating"] = omdb_data["imdbRating"]
                    if omdb_data.get("Genre") not in (None, "", "N/A") and result["genre"] in ("Adult, Romance, Drama", "Romance, Drama", "Adult", ""):
                        result["genre"] = omdb_data["Genre"]
                    if omdb_data.get("Type") == "series":
                        result["content_type"] = "Web Series"
                    elif omdb_data.get("Type") == "movie":
                        result["content_type"] = "Movie"
                    _batch18_merge_source(result["evidence_sources"], "OMDb")
                    result["source"] = result["source"] + "+OMDb" if result["source"] not in ("Default", "Filename/Caption") else "OMDb"
                    if result["identity_status"] == "Filename-confirmed":
                        result["identity_status"] = "OMDb verified"
                    logger.info(f"✅ Batch18 OMDb found: {omdb_data.get('Title') or movie_name}")
        except Exception as e:
            logger.warning(f"⚠️ Batch18 OMDb failed: {e}")

    # ─────────────────────────────────────────────
    # SOURCE 1C: TVMaze fallback (Series only, with year check)
    # ─────────────────────────────────────────────
    if (not result["poster_url"] or not result["plot"]) and result["content_type"] == "Web Series":
        try:
            for q_variant in query_variants[:2]:
                tvm_resp = await run_async(requests.get, "https://api.tvmaze.com/search/shows", params={"q": q_variant}, timeout=6)
                if tvm_resp.status_code != 200:
                    continue
                matched_tvm = False
                for entry in (tvm_resp.json() or [])[:5]:
                    show = entry.get("show") or {}
                    s_name = re.sub(r"[^a-z0-9]+", " ", (show.get("name") or "").lower()).strip()
                    q_norm = re.sub(r"[^a-z0-9]+", " ", q_variant.lower()).strip()
                    if not s_name or not (q_norm == s_name or q_norm in s_name or s_name in q_norm):
                        continue
                    prem_year = str(show.get("premiered") or "")[:4]
                    if movie_year and str(movie_year).isdigit() and prem_year.isdigit() and abs(int(movie_year) - int(prem_year)) > 3:
                        continue
                    img = (show.get("image") or {}).get("original") or (show.get("image") or {}).get("medium")
                    summary = re.sub(r"<[^>]+>", "", show.get("summary") or "").strip()
                    if img and not result["poster_url"]:
                        result["poster_url"] = img
                    if summary and (not result["plot"] or len(result["plot"]) < 30):
                        result["plot"] = summary[:450]
                    if show.get("genres") and result["genre"] in ("Adult, Romance, Drama", "Romance, Drama", "Adult", ""):
                        result["genre"] = ", ".join(show["genres"][:4])
                    _batch18_merge_source(result["evidence_sources"], "TVMaze")
                    result["source"] = result["source"] + "+TVMaze" if result["source"] not in ("Default", "Filename/Caption") else "TVMaze"
                    matched_tvm = True
                    break
                if matched_tvm:
                    break
        except Exception as e:
            logger.warning(f"⚠️ Batch18 TVMaze failed: {e}")

    # ─────────────────────────────────────────────
    # SOURCE 2: Wikipedia Search API (EN + HI — supports BOTH Movies & Web Series)
    # ─────────────────────────────────────────────
    if not result["plot"] or not result["poster_url"]:
        try:
            wiki_headers = {"User-Agent": "FlimfyBoxBot/1.0"}
            wiki_queries = (
                [f"{movie_name} {movie_year} film", f"{movie_name} film", movie_name]
                if result["content_type"] == "Movie"
                else [f"{movie_name} web series", f"{movie_name} {movie_year}", movie_name]
            )
            wiki_titles = []
            for wq in wiki_queries:
                ws = await run_async(
                    requests.get,
                    "https://en.wikipedia.org/w/api.php",
                    params={"action": "opensearch", "search": wq.strip(), "limit": 4, "format": "json"},
                    headers=wiki_headers,
                    timeout=6,
                )
                if ws.status_code == 200:
                    payload = ws.json()
                    if isinstance(payload, list) and len(payload) > 1 and payload[1]:
                        wiki_titles = payload[1]
                        break
            target_low = re.sub(r"[^a-z0-9]+", " ", movie_name.lower()).strip()
            for wiki_title in wiki_titles:
                wt_low = re.sub(r"[^a-z0-9]+", " ", wiki_title.lower()).strip()
                if target_low not in wt_low and wt_low not in target_low:
                    continue
                wiki_url = f"https://en.wikipedia.org/api/rest_v1/page/summary/{quote(wiki_title)}"
                wiki_resp = await run_async(requests.get, wiki_url, headers=wiki_headers, timeout=6)
                if wiki_resp.status_code == 200:
                    wiki_data = wiki_resp.json()
                    wiki_plot = wiki_data.get("extract", "")
                    if movie_year and str(movie_year).isdigit():
                        found_years = re.findall(r"\b((?:19|20)\d{2})\b", wiki_plot)
                        if found_years and all(abs(int(movie_year) - int(fy)) > 4 for fy in found_years[:3]):
                            continue
                    wiki_thumb = (wiki_data.get("originalimage") or {}).get("source") or (wiki_data.get("thumbnail") or {}).get("source")
                    if wiki_plot and len(wiki_plot) > 30 and not result["plot"]:
                        result["plot"] = wiki_plot[:450]
                        result["source"] = result["source"] + "+Wiki" if result["source"] not in ("Default", "Filename/Caption") else "Wikipedia"
                    if wiki_thumb and not result["poster_url"]:
                        result["poster_url"] = wiki_thumb
                    _batch18_merge_source(result["evidence_sources"], "Wikipedia")
                    logger.info(f"✅ Batch18 Wikipedia data found for: {movie_name}")
                    break
        except Exception as e:
            logger.warning(f"⚠️ Batch18 Wikipedia failed: {e}")

    if not result["plot"]:
        try:
            wiki_hi_url = f"https://hi.wikipedia.org/api/rest_v1/page/summary/{quote(movie_name)}"
            wiki_resp = await run_async(requests.get, wiki_hi_url, headers={"User-Agent": "FlimfyBoxBot/1.0"}, timeout=5)
            if wiki_resp.status_code == 200:
                wiki_plot = wiki_resp.json().get("extract", "")
                if wiki_plot and len(wiki_plot) > 25:
                    result["plot"] = wiki_plot[:450]
                    _batch18_merge_source(result["evidence_sources"], "HiWiki")
                    result["source"] = result["source"] + "+HiWiki" if result["source"] not in ("Default", "Filename/Caption") else "HiWiki"
        except Exception:
            pass

    # ─────────────────────────────────────────────
    # SOURCE 3: DuckDuckGo Instant Answer (only if still missing poster AND no IMDb ID)
    # ─────────────────────────────────────────────
    if not result["poster_url"] and not result["imdb_id"]:
        try:
            ddg_suffix = "film" if result["content_type"] == "Movie" else "web series"
            ddg_query = quote(f"{movie_name} {movie_year} {ddg_suffix}".strip())
            ddg_url = f"https://api.duckduckgo.com/?q={ddg_query}&format=json&no_html=1&skip_disambig=1"
            ddg_resp = await run_async(requests.get, ddg_url, timeout=3, headers={"User-Agent": "Mozilla/5.0"})
            if ddg_resp.status_code == 200:
                ddg_data = ddg_resp.json()
                ddg_abstract = ddg_data.get("Abstract", "")
                ddg_image = ddg_data.get("Image", "")
                if ddg_abstract and len(ddg_abstract) > 30 and not result["plot"]:
                    result["plot"] = ddg_abstract[:450]
                    result["source"] = result["source"] + "+DDG" if result["source"] not in ("Default", "Filename/Caption") else "DuckDuckGo"
                if ddg_image and not result["poster_url"]:
                    result["poster_url"] = ddg_image if ddg_image.startswith("http") else f"https://duckduckgo.com{ddg_image}"
        except Exception as e:
            logger.warning(f"⚠️ Batch18 DuckDuckGo failed: {e}")

    # ─────────────────────────────────────────────
    # SOURCE 4: Google Custom Search (only when CSE credentials exist)
    # ─────────────────────────────────────────────
    if os.environ.get("GOOGLE_API_KEY") and os.environ.get("GOOGLE_CX_ID"):
        try:
            g_suffix = "movie cast plot" if result["content_type"] == "Movie" else "web series cast plot"
            google_data = await fetch_metadata_from_google(f"{movie_name} {movie_year} {g_suffix}".strip(), movie_year)
            if google_data:
                if not result["poster_url"] and google_data.get("poster"):
                    result["poster_url"] = google_data["poster"]
                if (not result["plot"] or len(result["plot"]) < 50) and len(google_data.get("plot", "")) > 30:
                    result["plot"] = google_data["plot"]
                _batch18_merge_source(result["evidence_sources"], "Google")
                result["source"] = result["source"] + "+Google" if result["source"] not in ("Default", "Filename/Caption") else "Google"
        except Exception as e:
            logger.warning(f"⚠️ Batch18 Google search failed: {e}")

        if not result["poster_url"]:
            try:
                poster_q = f"{movie_name} {movie_year} {resolved_platform or ''} official poster".strip()
                poster_data = await fetch_metadata_from_google(poster_q, movie_year)
                if poster_data and poster_data.get("poster"):
                    result["poster_url"] = poster_data["poster"]
            except Exception:
                pass

    # ─────────────────────────────────────────────
    # SOURCE 5: Universal AI Enrichment (Gemini + Fast Groq Fallback)
    # Only called when plot or cast is still missing.
    # ─────────────────────────────────────────────
    gemini_needed = not result["plot"] or len(result.get("plot") or "") < 40 or not result["cast"]
    if gemini_needed:
        import google.generativeai as genai

        api_keys = []
        std_key = os.environ.get("GEMINI_API_KEY")
        if std_key:
            api_keys.append(std_key)
        for i in range(1, 10):
            k = os.environ.get(f"GEMINI_API_KEY_{i}")
            if k:
                api_keys.append(k)

        evidence_context = "\n".join(
            f"- {c.get('source', 'Web')}: {c.get('title', '')} | {c.get('snippet', '')[:200]}"
            for c in evidence.get("candidates", [])[:5]
        ) or "No extra public snippets available."

        prompt = build_universal_adult_ai_prompt(
            movie_name=result["title"] or movie_name,
            movie_year=str(result["year"] or movie_year or ""),
            movie_lang=movie_lang,
            content_type=result["content_type"],
            platform=resolved_platform,
            evidence_context=evidence_context,
        )

        def _apply_ai_enrichment(g_data: dict, provider_label: str) -> None:
            if (not result["plot"] or len(result["plot"]) < 40) and len(str(g_data.get("plot") or "")) > 20:
                result["plot"] = str(g_data["plot"]).strip()[:500]
            if not result["cast"] and g_data.get("cast"):
                result["cast"] = str(g_data["cast"]).strip()[:300]
            if result["genre"] in ("Adult, Romance, Drama", "Romance, Drama", "Adult", "") and g_data.get("genre"):
                result["genre"] = str(g_data["genre"]).strip()[:120]
            if result["year"] == 0 and g_data.get("year"):
                try:
                    gy = int(str(g_data["year"])[:4])
                    if 1950 <= gy <= 2030:
                        result["year"] = gy
                except Exception:
                    pass
            if g_data.get("content_type") in ("Movie", "Web Series") and not result["tmdb_id"] and not result["imdb_id"]:
                result["content_type"] = g_data["content_type"]
            _batch18_merge_source(result["evidence_sources"], provider_label)
            result["source"] = (
                result["source"] + f"+{provider_label}"
                if result["source"] not in ("Default", "Filename/Caption")
                else provider_label
            )

        safety = {
            genai.types.HarmCategory.HARM_CATEGORY_SEXUALLY_EXPLICIT: genai.types.HarmBlockThreshold.BLOCK_NONE,
            genai.types.HarmCategory.HARM_CATEGORY_HARASSMENT: genai.types.HarmBlockThreshold.BLOCK_NONE,
        }

        ai_success = False
        for key_idx, api_key in enumerate(api_keys[:3]):
            try:
                genai.configure(api_key=api_key)
                model = genai.GenerativeModel("gemini-flash-latest")
                gemini_resp = await asyncio.wait_for(
                    run_async(model.generate_content, prompt, safety_settings=safety, request_options={"timeout": 8, "retry": None}),
                    timeout=9,
                )
                raw = re.sub(r"```json\s*|```\s*", "", (gemini_resp.text or "").strip()).strip()
                json_match = re.search(r"\{.*\}", raw, re.DOTALL)
                if json_match:
                    _apply_ai_enrichment(json.loads(json_match.group()), "Gemini AI")
                    logger.info(f"✅ Batch18 Gemini success with key #{key_idx + 1} for: {movie_name}")
                    ai_success = True
                    break
            except Exception as e:
                logger.warning(f"⚠️ Batch18 Gemini key #{key_idx + 1} skipped: {type(e).__name__}")
                continue

        if not ai_success:
            groq_keys = [k for k in (os.environ.get("GROQ_API_KEY"), os.environ.get("GROQ_API_KEY_1"), os.environ.get("GROQ_API_KEY_2")) if k]
            for gk in groq_keys:
                try:
                    groq_resp = await run_async(
                        requests.post,
                        "https://api.groq.com/openai/v1/chat/completions",
                        headers={"Authorization": f"Bearer {gk}", "Content-Type": "application/json"},
                        json={
                            "model": "llama-3.3-70b-versatile",
                            "messages": [{"role": "user", "content": prompt}],
                            "temperature": 0.2,
                            "max_tokens": 350,
                        },
                        timeout=10,
                    )
                    if groq_resp.status_code == 200:
                        raw = re.sub(r"```json\s*|```\s*", "", groq_resp.json()["choices"][0]["message"]["content"].strip()).strip()
                        json_match = re.search(r"\{.*\}", raw, re.DOTALL)
                        if json_match:
                            _apply_ai_enrichment(json.loads(json_match.group()), "Groq AI")
                            logger.info(f"✅ Batch18 Groq fallback success for: {movie_name}")
                            ai_success = True
                            break
                except Exception as ge:
                    logger.warning(f"⚠️ Batch18 Groq fallback failed: {type(ge).__name__}")

    # Final defaults
    if not result["plot"]:
        result["plot"] = ""
    if not result["genre"]:
        result["genre"] = "Adult"
    if not result["rating"]:
        result["rating"] = "18+"

    logger.info(
        f"📊 Batch18 Smart Combo Result for '{result['title']}' ({result['year'] or 'N/A'}): "
        f"type={result['content_type']} source={result['source']} "
        f"poster={'✅' if result['poster_url'] else '❌'} plot={'✅' if result['plot'] else '❌'} cast={'✅' if result['cast'] else '❌'}"
    )
    return result


async def _batch18_run_with_retry(coro_factory, label: str, max_attempts: int = 4):
    """Execute an async Telegram/DB/metadata operation with FloodWait & transient backoff."""
    from services.batch18_automation import compute_batch18_backoff, is_retryable_batch18_error

    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return await coro_factory()
        except RetryAfter as exc:
            last_exc = exc
            if attempt >= max_attempts:
                raise
            delay = compute_batch18_backoff(attempt, retry_after=getattr(exc, "retry_after", None))
            logger.warning("Batch18 FloodWait on %s (attempt %s/%s): sleeping %.1fs", label, attempt, max_attempts, delay)
            await asyncio.sleep(delay)
        except Exception as exc:
            last_exc = exc
            if attempt >= max_attempts or not is_retryable_batch18_error(exc):
                raise
            delay = compute_batch18_backoff(attempt)
            logger.warning(
                "Batch18 transient error on %s (%s, attempt %s/%s): retrying in %.1fs",
                label, type(exc).__name__, attempt, max_attempts, delay,
            )
            await asyncio.sleep(delay)
    raise last_exc


def _batch18_extract_forward_title(message) -> str:
    if getattr(message, "forward_origin", None) and getattr(message.forward_origin, "chat", None):
        return (getattr(message.forward_origin.chat, "title", "") or "").strip()
    if getattr(message, "forward_from_chat", None):
        return (getattr(message.forward_from_chat, "title", "") or "").strip()
    return ""


async def batch18_listener(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    🔞 18+ BATCH18 400-FILE COLLECTOR:
    Collects up to 400 valid adult files (single movie/series or mixed multi-titles),
    applies instant duplicate protection + Batch18 smart identity parsing + durable
    PostgreSQL checkpoints, and sends throttled live collection acknowledgements.
    """
    if not BATCH_18_SESSION.get('active'):
        return

    if update.effective_user.id != BATCH_18_SESSION.get('admin_id'):
        return

    # Strict isolation from normal /batch and /superbatch
    if BATCH_SESSION.get('active') or SUPER_BATCH_SESSION.get('active'):
        return

    message = update.effective_message
    if not message or not (message.document or message.video):
        return

    media = message.document or message.video
    media_type = "video" if message.video else "document"
    raw_caption = (message.caption or message.text or "").strip()
    raw_filename = (getattr(media, 'file_name', None) or "").strip()
    file_size = int(getattr(media, 'file_size', 0) or 0)
    file_id = getattr(media, 'file_id', None)
    file_unique_id = getattr(media, 'file_unique_id', None)
    forward_title = _batch18_extract_forward_title(message)
    source_chat_id = getattr(getattr(message, "chat", None), "id", None)
    source_message_id = getattr(message, "message_id", None)

    async with BATCH18_SESSION_LOCK:
        if not BATCH_18_SESSION.get('active'):
            return
        if BATCH_18_SESSION.get('status') != 'collecting':
            return

        collector = BATCH_18_SESSION.get('collector')
        if collector is None:
            from services.batch18_automation import Batch18Collector, MAX_BATCH18_FILES
            collector = Batch18Collector(max_files=MAX_BATCH18_FILES)
            BATCH_18_SESSION['collector'] = collector
            BATCH_18_SESSION['files'] = collector.records

        result = collector.add_file(
            file_id=file_id,
            file_unique_id=file_unique_id,
            file_name=raw_filename,
            file_size=file_size,
            caption=raw_caption,
            forward_title=forward_title,
            media_type=media_type,
            source_chat_id=source_chat_id,
            source_message_id=source_message_id,
            update_id=getattr(update, "update_id", None),
            message_obj=message,
        )
        batch_id = BATCH_18_SESSION.get('batch_id')
        already_limit_notified = BATCH_18_SESSION.get('limit_notified', False)
        if not result.accepted and result.reason == 'limit_reached':
            BATCH_18_SESSION['limit_notified'] = True
        elif result.accepted:
            BATCH_18_SESSION['file_count'] = result.count

    if not result.accepted:
        if result.reason == 'limit_reached':
            if not already_limit_notified:
                await message.reply_text(
                    f"🛑 <b>Batch18 400-File Limit Reached ({result.count}/{result.max_files})!</b>\n"
                    f"Ab <code>/done18</code> chalayein taaki sab titles auto-group aur post ho sakein.",
                    parse_mode='HTML',
                )
        elif result.reason == 'duplicate':
            if batch_id:
                await run_async(
                    _batch18_db_update_job,
                    batch_id,
                    duplicates_skipped=collector.duplicates_skipped,
                )
        elif result.reason == 'song_junk':
            if batch_id:
                await run_async(
                    _batch18_db_update_job,
                    batch_id,
                    junk_skipped=collector.junk_skipped,
                )
        return

    record = result.record
    if batch_id and record is not None:
        item_id = await run_async(_batch18_db_add_item, batch_id, record)
        if item_id:
            record["batch_item_id"] = item_id

    count = result.count
    max_files = result.max_files

    # Throttled acknowledgements prevent Telegram FloodWait during rapid 400-file forwards
    should_notify = (count == 1) or (count % 10 == 0) or (count == max_files)
    if should_notify and record is not None:
        safe_title = html_escape(record.get("detected_title") or "UNKNOWN")
        year_suffix = f" ({html_escape(record['detected_year'])})" if record.get("detected_year") else ""
        type_tag = html_escape(record.get("content_type") or "Movie")
        plat_tag = f" • {html_escape(record['platform'])}" if record.get("platform") else ""
        dupe_note = (
            f"\n♻️ Duplicates skipped: {collector.duplicates_skipped}"
            if collector.duplicates_skipped > 0 else ""
        )
        limit_note = (
            "\n\n✅ <b>400-file limit poori ho gayi!</b> Ab <code>/done18</code> likhein."
            if count >= max_files
            else "\n👉 Aur files bhejein ya <code>/done18</code> likhein."
        )
        try:
            await message.reply_text(
                f"🔞 <b>Batch18 Collected:</b> {count} / {max_files}\n"
                f"🎬 <b>Latest:</b> <code>{safe_title}</code>{year_suffix} ({type_tag}{plat_tag})"
                f"{dupe_note}{limit_note}",
                parse_mode='HTML',
            )
        except Exception as ack_exc:
            logger.warning("Batch18 collection ack skipped: %s", ack_exc)


async def _batch18_prepare_title_session(group: dict) -> dict:
    """
    Isolated per-title Batch18 sub-session (Phase 1):
    Runs Batch18's own smart adult identity extraction + AI tie-break when needed,
    fetches adult metadata via `fetch_adult_metadata_combo`, resolves trailer/poster/cast,
    and commits/upserts the Adult movie/series record in PostgreSQL.
    """
    from services.batch18_metadata import is_generic_channel_or_junk_title, parse_batch18_text

    rep = group["representative"]
    raw_caption = str(rep.get("caption") or "")
    raw_filename = str(rep.get("file_name") or "")
    forward_title = str(rep.get("forward_title") or "")
    reconciled = rep.get("reconciled") or {}

    movie_name = group.get("title") or "UNKNOWN"
    movie_year = group.get("year") or ""
    movie_lang = group.get("language") or "Hindi"
    movie_extra = str(rep.get("extra_info") or "")
    platform_hint = group.get("platform") or ""
    jav_code = group.get("jav_code") or ""
    evidence_category = group.get("content_type") or "Movie"

    if (
        group.get("needs_ai_reconcile")
        or movie_name == "UNKNOWN"
        or is_generic_channel_or_junk_title(movie_name)
    ):
        try:
            ai_data = await reconcile_evidence_with_gemini(
                reconciled.get("caption_parsed") or {},
                reconciled.get("filename_parsed") or {},
                caption_raw=raw_caption,
                filename_raw=raw_filename,
                forward_source={"title": forward_title, "available": bool(forward_title)},
            )
            ai_title_clean = parse_batch18_text(ai_data.get("title", "")).get("title", "")
            fn_parsed = reconciled.get("filename_parsed") or {}
            has_strong_local_title = (
                movie_name != "UNKNOWN"
                and not is_generic_channel_or_junk_title(movie_name)
                and int(fn_parsed.get("confidence") or 0) >= 75
            )
            if (
                ai_title_clean
                and ai_title_clean != "UNKNOWN"
                and not is_generic_channel_or_junk_title(ai_title_clean)
                and (
                    not has_strong_local_title
                    or ai_data.get("_source") == "gemini"
                )
            ):
                movie_name = ai_title_clean
            if not movie_year and ai_data.get("year"):
                movie_year = str(ai_data["year"]).strip()
            if ai_data.get("language") and movie_lang == "Hindi":
                movie_lang = ai_data["language"]
            if ai_data.get("extra_info") and not movie_extra:
                movie_extra = ai_data["extra_info"]
        except Exception as ai_exc:
            logger.warning("Batch18 AI tie-break skipped for '%s': %s", movie_name, type(ai_exc).__name__)

    if movie_name == "UNKNOWN" or len(movie_name.strip()) < 2:
        fallback_data = await fallback_extraction(raw_caption or raw_filename)
        movie_name = fallback_data.get("title", "UNKNOWN")
        if not movie_year:
            movie_year = str(fallback_data.get("year", "") or "")
        if fallback_data.get("language"):
            movie_lang = fallback_data["language"]

    if movie_name == "UNKNOWN" or len(movie_name.strip()) < 2:
        raise ValueError("Title could not be identified from filename/caption")

    logger.info(
        "Batch18 auto-session title='%s' year=%s type=%s platform=%s files=%d",
        movie_name,
        movie_year or "-",
        evidence_category,
        platform_hint or "-",
        group.get("file_count", 0),
    )

    combo = await _batch18_run_with_retry(
        lambda: fetch_adult_metadata_combo(
            movie_name,
            movie_year,
            movie_lang,
            raw_caption,
            raw_filename,
            content_type_hint=evidence_category,
            platform_hint=platform_hint,
            jav_code=jav_code,
        ),
        label=f"metadata:{movie_name}",
        max_attempts=3,
    )

    title = combo["title"]
    year = combo["year"]
    poster_url = combo["poster_url"]
    genre = combo["genre"]
    imdb_id = combo["imdb_id"]
    rating = combo["rating"]
    plot = combo["plot"]
    cast_str = combo["cast"]
    detected_content_type = combo.get("content_type") or evidence_category or "Movie"
    if evidence_category == "Web Series":
        detected_content_type = "Web Series"
    final_content_type = "Web Series" if "series" in str(detected_content_type).lower() else "Movie"

    trailer_key = combo.get("trailer_key") or await run_async(
        resolve_trailer_key, title, year, imdb_id, final_content_type, movie_name
    )
    trailer_key = normalize_trailer_key(trailer_key)
    poster_url = normalize_artwork_url(poster_url)

    if imdb_id and not cast_str:
        try:
            cast_str = await run_async(fetch_cast_from_imdb, imdb_id, 5)
        except Exception:
            pass

    tmdb_id = combo.get("tmdb_id") or await run_async(
        resolve_tmdb_id_from_imdb, imdb_id, final_content_type
    )

    def _upsert_adult_movie_db():
        conn = get_db_connection()
        if not conn:
            raise ConnectionError("Database connection failed while saving 18+ title")
        try:
            cur = conn.cursor()
            existing = None
            existing_id = _find_movie_by_provider_identity(cur, imdb_id, tmdb_id, final_content_type)
            if not existing_id:
                if year and int(year) > 0:
                    cur.execute(
                        "SELECT id FROM movies WHERE LOWER(TRIM(title)) = LOWER(TRIM(%s)) "
                        "AND year = %s AND LOWER(COALESCE(category, '')) = 'adult' LIMIT 1",
                        (title, int(year)),
                    )
                else:
                    cur.execute(
                        "SELECT id FROM movies WHERE LOWER(TRIM(title)) = LOWER(TRIM(%s)) "
                        "AND LOWER(COALESCE(category, '')) = 'adult' LIMIT 1",
                        (title,),
                    )
                row_match = cur.fetchone()
                if row_match:
                    existing_id = row_match[0]

            if existing_id:
                cur.execute("SELECT id, poster_url, year FROM movies WHERE id = %s", (existing_id,))
                existing = cur.fetchone()

            if existing:
                ex_id, ex_poster, ex_year = existing
                final_poster = poster_url or normalize_artwork_url(ex_poster)
                final_year = year if (year and int(year) > 0) else ex_year
                cur.execute(
                    """
                    UPDATE movies
                    SET imdb_id = COALESCE(%s, imdb_id),
                        tmdb_id = COALESCE(%s, tmdb_id),
                        poster_url = COALESCE(%s, NULLIF(NULLIF(poster_url, ''), 'N/A')),
                        year = COALESCE(NULLIF(%s, 0), year),
                        genre = COALESCE(NULLIF(%s, ''), genre),
                        rating = COALESCE(NULLIF(%s, ''), rating),
                        description = CASE WHEN COALESCE(LENGTH(description), 0) < 25 AND COALESCE(LENGTH(%s), 0) > 20 THEN %s ELSE description END,
                        "cast" = CASE WHEN COALESCE(TRIM("cast"), '') = '' AND COALESCE(TRIM(%s), '') <> '' THEN %s ELSE "cast" END,
                        category = %s,
                        content_type = %s,
                        trailer_key = COALESCE(%s, NULLIF(NULLIF(trailer_key, ''), 'NOT_FOUND')),
                        updated_at = NOW()
                    WHERE id = %s
                    RETURNING id
                    """,
                    (
                        imdb_id, tmdb_id, final_poster, final_year,
                        genre, rating, plot or "", plot or "", cast_str or "", cast_str or "",
                        "Adult", final_content_type, trailer_key, ex_id,
                    ),
                )
                mid = cur.fetchone()[0]
                logger.info("🔄 Batch18 auto-session updated existing 18+ title: %s (ID: %s)", title, mid)
            else:
                cur.execute(
                    """
                    INSERT INTO movies
                    (title, url, imdb_id, tmdb_id, poster_url, year, genre, rating,
                     description, category, content_type, language, extra_info, "cast", trailer_key)
                    VALUES (%s, '', %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (
                        title, imdb_id, tmdb_id, poster_url, year, genre, rating,
                        plot, "Adult", final_content_type, movie_lang, movie_extra, cast_str, trailer_key,
                    ),
                )
                mid = cur.fetchone()[0]
                logger.info("✅ Batch18 auto-session created new 18+ title: %s (ID: %s, type: %s)", title, mid, final_content_type)

            conn.commit()
            cur.close()
            return mid
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            close_db_connection(conn)

    movie_id = await _batch18_run_with_retry(
        lambda: run_async(_upsert_adult_movie_db),
        label=f"db_movie:{title}",
        max_attempts=3,
    )

    return {
        "movie_id": movie_id,
        "title": title,
        "year": str(year) if year else movie_year,
        "content_type": final_content_type,
        "language": movie_lang,
        "poster_url": poster_url,
        "source": combo.get("source", ""),
        "identity_status": combo.get("identity_status", "Unverified"),
    }


def _batch18_db_file_exists(movie_id: int, file_unique_id: Optional[str]) -> bool:
    if not file_unique_id:
        return False
    conn = get_db_connection()
    if not conn:
        return False
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM movie_files WHERE movie_id = %s AND file_unique_id = %s LIMIT 1",
                (movie_id, file_unique_id),
            )
            return cur.fetchone() is not None
    except Exception:
        return False
    finally:
        close_db_connection(conn)


async def _batch18_upload_and_save_file(
    context: ContextTypes.DEFAULT_TYPE,
    movie_id: int,
    movie_title: str,
    movie_lang: str,
    record: dict,
    group_key: str,
) -> dict:
    """
    Upload a single Batch18 file to storage channels with retry/backoff,
    enforce duplicate protection + anti-downgrade + auto-upgrade, and commit
    both `movie_files` and `batch18_job_items` checkpoints.
    """
    from services.batch18_metadata import reconcile_batch18_identity

    item_id = record.get("batch_item_id")
    file_name = str(record.get("file_name") or "File")
    file_size = int(record.get("file_size") or 0)
    file_size_str = get_readable_file_size(file_size)
    raw_caption = str(record.get("caption") or "")
    file_unique_id = record.get("file_unique_id")
    file_id = record.get("file_id")

    await run_async(
        _batch18_db_update_item,
        item_id,
        group_key=group_key,
        movie_id=movie_id,
        state="processing",
        stage="dedupe_check",
    )

    # Fast DB duplicate check BEFORE copying to storage channels
    already_in_db = await run_async(_batch18_db_file_exists, movie_id, file_unique_id)
    if already_in_db:
        await run_async(
            _batch18_db_update_item,
            item_id,
            state="duplicate",
            stage="completed",
            movie_id=movie_id,
        )
        return {"status": "duplicate", "upgraded_deleted": 0}

    # Quality / language / episode-part detection via Batch18 smart engine
    text_for_detection = strip_caption_junk(raw_caption) if raw_caption else file_name
    label = generate_quality_label(f"{text_for_detection} {file_name}", file_size_str, movie_lang)
    try:
        file_parsed = reconcile_batch18_identity(
            caption_raw=raw_caption,
            filename_raw=file_name,
            forward_title=str(record.get("forward_title") or ""),
        )
        f_lang = file_parsed.get("language") or movie_lang
        f_extra = file_parsed.get("extra_info") or ""
    except Exception:
        f_lang = movie_lang
        f_extra = ""

    # Pre-check anti-downgrade BEFORE copying to storage channels
    def _check_downgrade_sync():
        conn = get_db_connection()
        if not conn:
            return False, None
        try:
            return is_downgrade(movie_id, label, f_extra, conn)
        finally:
            close_db_connection(conn)

    rejected, existing_better = await run_async(_check_downgrade_sync)
    if rejected:
        logger.info("🛡️ Batch18 Auto: REJECTED '%s' for '%s' — DB already has '%s'", label, movie_title, existing_better)
        await run_async(
            _batch18_db_update_item,
            item_id,
            state="downgrade_blocked",
            stage="completed",
            movie_id=movie_id,
            error_detail=f"Better print exists: {existing_better}",
        )
        return {"status": "downgrade_blocked", "upgraded_deleted": 0}

    await run_async(_batch18_db_update_item, item_id, stage="storage_copying")

    channels = get_storage_channels()
    raw_existing_map = record.get("storage_map") or {}
    if isinstance(raw_existing_map, str):
        try:
            raw_existing_map = json.loads(raw_existing_map)
        except Exception:
            raw_existing_map = {}
    backup_map = {
        str(k): int(v)
        for k, v in (raw_existing_map.items() if isinstance(raw_existing_map, dict) else [])
        if k is not None and v is not None
    }
    message_obj = record.get("message")
    source_chat_id = record.get("source_chat_id")
    source_message_id = record.get("source_message_id")

    if channels:
        for chat_id in channels:
            if str(chat_id) in backup_map:
                # Already copied and checkpointed (e.g. Main DB succeeded before a retry) -> never repeat!
                continue

            async def _copy_to_channel(target_chat=chat_id):
                if message_obj is not None:
                    return await message_obj.copy(chat_id=target_chat)
                if source_chat_id and source_message_id:
                    return await context.bot.copy_message(
                        chat_id=target_chat,
                        from_chat_id=source_chat_id,
                        message_id=source_message_id,
                    )
                if file_id:
                    if record.get("media_type") == "video":
                        return await context.bot.send_video(chat_id=target_chat, video=file_id, caption=raw_caption or None)
                    return await context.bot.send_document(chat_id=target_chat, document=file_id, caption=raw_caption or None)
                raise ValueError("Missing Telegram file reference for storage copy")

            try:
                sent = await _batch18_run_with_retry(
                    _copy_to_channel,
                    label=f"copy:{movie_title}:{chat_id}",
                    max_attempts=4,
                )
                backup_map[str(chat_id)] = int(sent.message_id)
                record["storage_map"] = dict(backup_map)
                await run_async(
                    _batch18_db_update_item,
                    item_id,
                    stage="storage_copying",
                    storage_map=backup_map,
                )
                await asyncio.sleep(0.15)
            except Exception as copy_exc:
                logger.error("Batch18 storage copy failed for %s -> %s (continuing fallback): %s", movie_title, chat_id, copy_exc)

        if not backup_map:
            raise RuntimeError("Failed to copy file to any storage channel")

    main_url = ""
    if channels and backup_map:
        main_channel = next((cid for cid in channels if str(cid) in backup_map), None)
        if main_channel is not None:
            main_channel_str = str(main_channel)
            main_msg_id = backup_map[main_channel_str]
        else:
            main_channel_str, main_msg_id = next(iter(backup_map.items()))
        main_url = f"https://t.me/c/{main_channel_str.replace('-100', '')}/{main_msg_id}"

    await run_async(_batch18_db_update_item, item_id, stage="file_db_committing", storage_map=backup_map)

    def _save_file_db():
        conn = get_db_connection()
        if not conn:
            raise ConnectionError("Database connection failed while saving file")
        try:
            upsert_movie_file(
                conn,
                movie_id,
                label,
                file_size_str,
                main_url,
                json.dumps(backup_map),
                f_lang,
                f_extra,
                file_unique_id,
                file_id=file_id,
            )
            deleted = 0
            try:
                deleted, deleted_labels = auto_upgrade_delete(
                    movie_id, label, f_extra, conn, new_languages=f_lang
                )
                if deleted > 0:
                    logger.info("🔄 Batch18 Auto: %s old print(s) upgraded/deleted for '%s': %s", deleted, movie_title, deleted_labels)
            except Exception as ue:
                logger.warning("Batch18 auto_upgrade_delete warning: %s", ue)
            return deleted
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            close_db_connection(conn)

    upgraded_deleted = await _batch18_run_with_retry(
        lambda: run_async(_save_file_db),
        label=f"db_file:{movie_title}",
        max_attempts=3,
    )

    await run_async(
        _batch18_db_update_item,
        item_id,
        state="succeeded",
        stage="completed",
        movie_id=movie_id,
        error_class=None,
        error_detail=None,
    )
    return {"status": "saved", "upgraded_deleted": upgraded_deleted}


def _resolve_adult_channel_target():
    """Parse ADULT_CHANNEL_ID from env (supports numeric IDs, quoted values, or @username)."""
    raw = str(os.environ.get('ADULT_CHANNEL_ID') or '').strip().strip('"').strip("'").strip()
    if not raw:
        return None, "", "ADULT_CHANNEL_ID not configured"
    if raw.startswith("@"):
        return raw, raw, ""
    try:
        parsed_int = int(raw)
        return parsed_int, str(parsed_int), ""
    except ValueError:
        return None, raw, f"ADULT_CHANNEL_ID invalid ({raw})"


def _adult_channel_id_candidates(chat_target):
    """Return primary channel target plus -100 normalized fallback if numeric ID omitted -100."""
    candidates = [chat_target]
    if isinstance(chat_target, int):
        s = str(chat_target)
        digits = str(abs(chat_target))
        if not s.startswith("-100") and len(digits) >= 9:
            normalized = int(f"-100{digits}")
            if normalized not in candidates:
                candidates.append(normalized)
    return candidates


async def _batch18_publish_adult_post(
    context: ContextTypes.DEFAULT_TYPE,
    movie_id: int,
    movie_title: str,
) -> tuple[bool, str]:
    """
    Automatic per-title /done18 execution:
    Generates the landscape poster + HTML-escaped adult caption, sends to
    ADULT_CHANNEL_ID with FloodWait retry, and persists to `channel_posts` (`content_type="adult"`).
    """
    adult_channel_id, adult_channel_display, channel_err = _resolve_adult_channel_target()
    if channel_err or adult_channel_id is None:
        return False, channel_err or "ADULT_CHANNEL_ID not configured"

    def _fetch_post_data():
        conn = get_db_connection()
        if not conn:
            raise ConnectionError("Database unavailable while preparing 18+ post")
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT poster_url, year, genre, rating, language, description FROM movies WHERE id = %s",
                (movie_id,),
            )
            m_data = cur.fetchone()
            if not m_data:
                cur.close()
                return None, []
            cur.execute("SELECT quality FROM movie_files WHERE movie_id = %s", (movie_id,))
            qrows = cur.fetchall()
            cur.close()
            return m_data, qrows
        finally:
            close_db_connection(conn)

    m_data, qrows = await _batch18_run_with_retry(
        lambda: run_async(_fetch_post_data),
        label=f"post_fetch:{movie_title}",
        max_attempts=3,
    )
    if not m_data:
        return False, "Movie not found in DB"

    poster_url, year, genre, rating, language, description = m_data

    res_list = set()
    for r in qrows:
        if r and r[0]:
            match = re.search(r'(\d{3,4}p)', r[0])
            if match:
                res_list.add(match.group(1))
    sorted_res = sorted(list(res_list), key=lambda x: int(x.replace('p', '')), reverse=True)
    dynamic_res = " | ".join(sorted_res) if sorted_res else "1080p | 720p | 480p"

    raw_photo = poster_url if (poster_url and poster_url != 'N/A' and poster_url.startswith('http')) else None
    if raw_photo:
        photo_to_send = await make_landscape_poster(raw_photo)
    else:
        photo_to_send = DEFAULT_POSTER

    caption = build_cinema_channel_caption(
        title=movie_title or 'Unknown',
        year=year,
        genre=genre or 'Romance, Drama',
        language=language or 'Hindi',
        resolutions=sorted_res or dynamic_res,
        rating=rating,
        icon="🔞",
    )

    secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
    post_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
        [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)],
    ])

    candidate_targets = _adult_channel_id_candidates(adult_channel_id)
    last_exc = None
    sent = None
    posted_chat_id = adult_channel_id

    for target_chat in candidate_targets:
        async def _send_channel_photo(chat_target=target_chat):
            if hasattr(photo_to_send, 'seek'):
                photo_to_send.seek(0)
            return await context.bot.send_photo(
                chat_id=chat_target,
                photo=photo_to_send,
                caption=caption,
                parse_mode='HTML',
                reply_markup=post_keyboard,
            )

        try:
            sent = await _batch18_run_with_retry(
                _send_channel_photo,
                label=f"post_send:{movie_title}",
                max_attempts=4,
            )
            posted_chat_id = sent.chat.id if (sent and getattr(sent, "chat", None)) else target_chat
            last_exc = None
            break
        except Exception as exc:
            last_exc = exc
            if "chat not found" in str(exc).lower() and len(candidate_targets) > 1:
                continue
            break

    if last_exc is not None:
        logger.error(
            "Batch18 auto /done18 post failed for '%s' (ADULT_CHANNEL_ID=%s): %s",
            movie_title, adult_channel_display, last_exc,
        )
        err_text = str(last_exc)
        if "chat not found" in err_text.lower() or "forbidden" in err_text.lower():
            return (
                False,
                f"{type(last_exc).__name__}: {err_text[:60]} "
                f"(ADULT_CHANNEL_ID={adult_channel_display} — bot ko channel me Admin banayein ya Render env me sahi -100... ID set karein)",
            )
        return False, f"{type(last_exc).__name__}: {err_text[:100]}"

    if sent:
        await run_async(
            save_post_to_db,
            movie_id=movie_id,
            channel_id=posted_chat_id,
            message_id=sent.message_id,
            bot_username="FlimfyBoxBot",
            caption=caption,
            media_file_id=sent.photo[-1].file_id if sent.photo else None,
            media_type="photo",
            keyboard_data=post_keyboard.to_dict(),
            topic_id=None,
            content_type="adult",
        )
    return True, ""


async def _batch18_execute_pipeline(
    context: ContextTypes.DEFAULT_TYPE,
    status_msg,
    batch_id: str,
    admin_id: int,
    records: list,
    *,
    in_batch_duplicates: int = 0,
    junk_skipped: int = 0,
    is_retry: bool = False,
):
    """
    Master Batch18 400-file automation pipeline:
      1. Groups all collected files by movie/series title via Batch18's smart parser.
      2. Runs an isolated Batch18 session per title (smart identity + adult metadata + DB save).
      3. Uploads/saves each file in the title group with duplicate protection, anti-downgrade,
         auto-upgrade, retry/backoff, and durable checkpoints.
      4. Automatically executes /done18 channel posting for each completed title.
      5. Produces and sends the final HTML summary report.
    """
    from services.batch18_automation import (
        Batch18RunSummary,
        Batch18TitleOutcome,
        build_batch18_title_groups,
        format_batch18_final_report,
    )

    started_at = time.monotonic()
    groups = build_batch18_title_groups(records)
    total_titles = len(groups)

    await run_async(
        _batch18_db_update_job,
        batch_id,
        status='processing',
        collected_count=len(records),
        duplicates_skipped=in_batch_duplicates,
        junk_skipped=junk_skipped,
        titles_total=total_titles,
    )

    summary = Batch18RunSummary(
        batch_id=batch_id,
        is_retry=is_retry,
        collected_files=len(records),
        in_batch_duplicates=in_batch_duplicates,
        junk_skipped=junk_skipped,
    )
    failed_records = []

    async def _safe_edit_progress(text: str):
        try:
            await status_msg.edit_text(text, parse_mode='HTML')
        except Exception:
            pass

    await _safe_edit_progress(
        f"🔞 <b>Batch18 Automation Started!</b>\n"
        f"🆔 <code>{html_escape(batch_id)}</code>\n"
        f"📦 <b>Files:</b> {len(records)} • 🎬 <b>Titles Grouped:</b> {total_titles}\n"
        f"⏳ Har title ka separate Batch18 session + auto <code>/done18</code> chal raha hai..."
    )

    for idx, group in enumerate(groups, start=1):
        if BATCH_18_SESSION.get('cancel_requested'):
            logger.info("Batch18 pipeline stopped by admin cancel request before title %d/%d", idx, total_titles)
            break

        g_title = group["title"]
        g_year = group["year"]
        g_files = group["files"]
        g_key = group["group_key"]

        BATCH_18_SESSION['progress'] = {
            'current_title_index': idx,
            'total_titles': total_titles,
            'current_title': g_title,
        }

        await _safe_edit_progress(
            f"🔞 <b>Batch18 Processing Title {idx}/{total_titles}</b>\n"
            f"🎬 <code>{html_escape(g_title)}</code>"
            + (f" ({html_escape(g_year)})" if g_year else "")
            + f"\n📂 <b>Files in group:</b> {len(g_files)} • <b>Type:</b> {html_escape(group['content_type'])}\n"
            f"⏳ Smart identity + adult metadata fetch ho raha hai..."
        )

        outcome = Batch18TitleOutcome(
            title=g_title,
            year=g_year,
            content_type=group["content_type"],
            files_total=len(g_files),
        )

        # --- ISOLATED PER-TITLE BATCH18 SESSION ---
        try:
            session_info = await _batch18_prepare_title_session(group)
            movie_id = session_info["movie_id"]
            resolved_title = session_info["title"]
            resolved_year = session_info["year"]
            resolved_lang = session_info["language"]
            outcome.movie_id = movie_id
            outcome.title = resolved_title
            outcome.year = resolved_year
            outcome.content_type = session_info["content_type"]
            BATCH_18_SESSION['movie_id'] = movie_id
            BATCH_18_SESSION['movie_title'] = resolved_title
        except Exception as title_exc:
            err_text = f"{type(title_exc).__name__}: {str(title_exc)[:120]}"
            logger.error("Batch18 title session failed for '%s': %s", g_title, err_text)
            outcome.error = err_text
            outcome.files_failed = len(g_files)
            for rec in g_files:
                failed_records.append(rec)
                await run_async(
                    _batch18_db_update_item,
                    rec.get("batch_item_id"),
                    group_key=g_key,
                    state="failed",
                    stage="metadata_lookup",
                    error_class=type(title_exc).__name__,
                    error_detail=err_text,
                )
            summary.title_outcomes.append(outcome)
            continue

        # --- PER-FILE UPLOAD & DB SAVE WITHIN THIS TITLE SESSION ---
        for f_idx, rec in enumerate(g_files, start=1):
            try:
                file_res = await _batch18_upload_and_save_file(
                    context=context,
                    movie_id=movie_id,
                    movie_title=resolved_title,
                    movie_lang=resolved_lang,
                    record=rec,
                    group_key=g_key,
                )
                st = file_res.get("status")
                if st == "saved":
                    outcome.files_saved += 1
                    outcome.upgraded_deleted += int(file_res.get("upgraded_deleted", 0))
                elif st == "duplicate":
                    outcome.duplicates_skipped += 1
                elif st == "downgrade_blocked":
                    outcome.downgrades_blocked += 1
            except Exception as file_exc:
                err_text = f"{type(file_exc).__name__}: {str(file_exc)[:120]}"
                logger.error(
                    "Batch18 file %d/%d failed for '%s' (%s): %s",
                    f_idx, len(g_files), resolved_title, rec.get("file_name"), err_text,
                )
                outcome.files_failed += 1
                failed_records.append(rec)
                await run_async(
                    _batch18_db_update_item,
                    rec.get("batch_item_id"),
                    group_key=g_key,
                    movie_id=movie_id,
                    state="failed",
                    stage="storage_or_db",
                    error_class=type(file_exc).__name__,
                    error_detail=err_text,
                )

            if len(g_files) >= 6 and (f_idx % 5 == 0 or f_idx == len(g_files)):
                await _safe_edit_progress(
                    f"🔞 <b>Batch18 Title {idx}/{total_titles}:</b> <code>{html_escape(resolved_title)}</code>\n"
                    f"📤 <b>Files Processed:</b> {f_idx}/{len(g_files)} "
                    f"(✅ {outcome.files_saved} saved, ❌ {outcome.files_failed} failed)"
                )

        # --- AUTOMATIC /done18 EXECUTION FOR THIS TITLE ---
        if outcome.files_saved > 0:
            posted_ok, post_err = await _batch18_publish_adult_post(
                context=context,
                movie_id=movie_id,
                movie_title=resolved_title,
            )
            outcome.posted = posted_ok
            outcome.post_error = post_err
            if posted_ok:
                await asyncio.sleep(0.6)  # Gentle pacing between channel posts

        summary.title_outcomes.append(outcome)

    summary.duration_seconds = time.monotonic() - started_at
    final_status = (
        'cancelled'
        if BATCH_18_SESSION.get('cancel_requested')
        else ('completed_with_errors' if (summary.titles_failed > 0 or summary.files_failed > 0) else 'completed')
    )

    report_html = format_batch18_final_report(summary)

    await run_async(
        _batch18_db_update_job,
        batch_id,
        status=final_status,
        titles_total=summary.titles_total,
        titles_posted=summary.titles_posted,
        titles_failed=summary.titles_failed,
        files_saved=summary.files_saved,
        files_failed=summary.files_failed,
        summary={
            "titles_total": summary.titles_total,
            "titles_posted": summary.titles_posted,
            "titles_failed": summary.titles_failed,
            "files_saved": summary.files_saved,
            "files_failed": summary.files_failed,
            "in_batch_duplicates": summary.in_batch_duplicates,
            "db_duplicates_skipped": summary.db_duplicates_skipped,
            "downgrades_blocked": summary.downgrades_blocked,
            "upgraded_deleted": summary.upgraded_deleted,
            "duration_seconds": round(summary.duration_seconds, 1),
        },
        completed_at='now',
    )

    LAST_BATCH18_STATE.update({
        'batch_id': batch_id,
        'admin_id': admin_id,
        'failed_records': failed_records,
        'summary_text': report_html,
    })

    try:
        await status_msg.edit_text(report_html, parse_mode='HTML')
    except Exception:
        await context.bot.send_message(
            chat_id=status_msg.chat_id,
            text=report_html,
            parse_mode='HTML',
        )


# ============================================================================
# 🔞 18+ BATCH18 DONE (400-File Multi-Title & Single-Title Automation)
# ============================================================================

async def batch18_done(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Complete Batch18 collection, auto-group by title, run per-title sessions & auto /done18 posts."""
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        return

    async with BATCH18_SESSION_LOCK:
        if not BATCH_18_SESSION.get('active'):
            await update.message.reply_text("❌ कोई सक्रिय 18+ बैच नहीं है। शुरू करने के लिए /batch18 लिखें।")
            return

        if user_id != BATCH_18_SESSION.get('admin_id'):
            return

        if BATCH_18_SESSION.get('status') == 'processing':
            await update.message.reply_text(
                "⏳ <b>Batch18 pehle se process ho raha hai.</b> Live progress ke liye <code>/status18</code> dekhein.",
                parse_mode='HTML',
            )
            return

        collector = BATCH_18_SESSION.get('collector')
        records = list(collector.records) if collector else list(BATCH_18_SESSION.get('files') or [])
        in_batch_dupes = collector.duplicates_skipped if collector else 0
        junk_skipped = collector.junk_skipped if collector else 0
        batch_id = BATCH_18_SESSION.get('batch_id') or f"b18_{uuid.uuid4().hex[:12]}"

        if not records:
            _reset_batch18_session()
            await run_async(_batch18_db_update_job, batch_id, status='cancelled', completed_at='now')
            await update.message.reply_text("❌ कोई फ़ाइल नहीं मिली। 18+ बैच बंद कर दिया गया।")
            return

        BATCH_18_SESSION['status'] = 'processing'
        BATCH_18_SESSION['cancel_requested'] = False

    adult_channel_id, adult_channel_display, channel_err = _resolve_adult_channel_target()
    if channel_err or adult_channel_id is None:
        async with BATCH18_SESSION_LOCK:
            BATCH_18_SESSION['status'] = 'collecting'
        await update.message.reply_text(f"❌ {channel_err or '.env में ADULT_CHANNEL_ID सेट नहीं है।'}")
        return

    channel_warning = ""
    try:
        chat_ok = False
        for candidate_chat in _adult_channel_id_candidates(adult_channel_id):
            try:
                await context.bot.get_chat(candidate_chat)
                chat_ok = True
                break
            except Exception:
                continue
        if not chat_ok:
            channel_warning = (
                f"\n⚠️ <b>Warning:</b> Bot ko <code>ADULT_CHANNEL_ID={html_escape(adult_channel_display)}</code> "
                f"nahi mil raha (Chat not found). Files DB mein save hongi, par channel post ke liye bot ko "
                f"18+ channel mein <b>Admin (Post Messages)</b> banayein aur Render env mein sahi <code>-100...</code> ID verify karein."
            )
    except Exception:
        pass

    status_msg = await update.message.reply_text(
        f"🚀 <b>Batch18 Auto-Pipeline shuru ho raha hai...</b>\n"
        f"📦 Collected files: <b>{len(records)}</b>{channel_warning}",
        parse_mode='HTML',
    )

    async with BATCH18_PROCESS_LOCK:
        try:
            await _batch18_execute_pipeline(
                context=context,
                status_msg=status_msg,
                batch_id=batch_id,
                admin_id=user_id,
                records=records,
                in_batch_duplicates=in_batch_dupes,
                junk_skipped=junk_skipped,
                is_retry=False,
            )
        except Exception as exc:
            logger.error("Batch18 pipeline fatal error: %s\n%s", exc, traceback.format_exc())
            await run_async(_batch18_db_update_job, batch_id, status='failed', completed_at='now')
            try:
                await status_msg.edit_text(
                    f"❌ <b>Batch18 Error:</b> <code>{html_escape(str(exc)[:300])}</code>\n"
                    f"🔁 Retry ke liye <code>/retry18</code> chalayein.",
                    parse_mode='HTML',
                )
            except Exception:
                pass
        finally:
            async with BATCH18_SESSION_LOCK:
                _reset_batch18_session()


# ============================================================================
# 🔞 18+ BATCH18 STATUS, RETRY & CANCEL
# ============================================================================

async def batch18_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show live Batch18 session status + latest DB checkpoint."""
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        return

    if BATCH_18_SESSION.get('active'):
        status = BATCH_18_SESSION.get('status', 'collecting')
        batch_id = BATCH_18_SESSION.get('batch_id') or '-'
        collector = BATCH_18_SESSION.get('collector')
        collected = len(collector.records) if collector else len(BATCH_18_SESSION.get('files') or [])
        dupes = collector.duplicates_skipped if collector else 0
        if status == 'collecting':
            from services.batch18_automation import build_batch18_title_groups
            groups = build_batch18_title_groups(collector.records if collector else [])
            preview = "\n".join(
                f"• <b>{html_escape(g['title'])}</b>"
                + (f" ({html_escape(g['year'])})" if g['year'] else "")
                + f" — {g['file_count']} file(s) [{html_escape(g['content_type'])}]"
                for g in groups[:10]
            )
            extra_more = f"\n… +{len(groups) - 10} more title(s)" if len(groups) > 10 else ""
            await update.message.reply_text(
                f"📊 <b>Batch18 Live Status: COLLECTING</b>\n"
                f"🆔 <code>{html_escape(batch_id)}</code>\n"
                f"📥 <b>Files:</b> {collected} / {BATCH18_MAX_FILES} (♻️ {dupes} duplicates skipped)\n"
                f"🎬 <b>Detected Titles:</b> {len(groups)}\n\n"
                f"{preview or '<i>Abhi koi file nahi aayi.</i>'}{extra_more}\n\n"
                f"👉 Process karne ke liye <code>/done18</code> chalayein.",
                parse_mode='HTML',
            )
            return

        prog = BATCH_18_SESSION.get('progress') or {}
        await update.message.reply_text(
            f"⏳ <b>Batch18 Live Status: PROCESSING</b>\n"
            f"🆔 <code>{html_escape(batch_id)}</code>\n"
            f"🎬 <b>Current Title:</b> {prog.get('current_title_index', 0)}/{prog.get('total_titles', 0)} — "
            f"<code>{html_escape(str(prog.get('current_title') or '-'))}</code>",
            parse_mode='HTML',
        )
        return

    latest = await run_async(_batch18_db_get_latest_job, user_id)
    if not latest:
        await update.message.reply_text(
            "ℹ️ Koi active ya purana Batch18 run nahi mila. Shuru karne ke liye <code>/batch18</code> likhein.",
            parse_mode='HTML',
        )
        return

    retry_hint = (
        "\n\n🔁 Failed items retry karne ke liye <code>/retry18</code> chalayein."
        if (latest.get("files_failed") or 0) > 0 or (latest.get("titles_failed") or 0) > 0
        else ""
    )
    await update.message.reply_text(
        f"📊 <b>Last Batch18 Checkpoint</b>\n"
        f"🆔 <code>{html_escape(str(latest['id']))}</code>\n"
        f"📌 <b>Status:</b> {html_escape(str(latest['status']))}\n"
        f"📥 <b>Collected:</b> {latest['collected_count']} | ♻️ <b>Dupes:</b> {latest['duplicates_skipped']}\n"
        f"🎬 <b>Titles Posted:</b> {latest['titles_posted']} / {latest['titles_total']}\n"
        f"💾 <b>Files Saved:</b> {latest['files_saved']} | ❌ <b>Failed:</b> {latest['files_failed']}"
        f"{retry_hint}",
        parse_mode='HTML',
    )


async def batch18_retry_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Retry failed files/titles from the last Batch18 run (memory or PostgreSQL checkpoint)."""
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        return

    if BATCH_18_SESSION.get('active'):
        await update.message.reply_text(
            "❌ Abhi ek Batch18 active hai. Pehle use <code>/done18</code> ya <code>/cancel18</code> karein.",
            parse_mode='HTML',
        )
        return

    records = []
    source_batch_id = None
    if LAST_BATCH18_STATE.get('admin_id') == user_id and LAST_BATCH18_STATE.get('failed_records'):
        records = list(LAST_BATCH18_STATE['failed_records'])
        source_batch_id = LAST_BATCH18_STATE.get('batch_id')
    else:
        source_batch_id, records = await run_async(_batch18_db_get_failed_items, user_id)

    if not records:
        await update.message.reply_text("✅ Retry ke liye koi failed Batch18 item nahi mila.")
        return

    retry_batch_id = source_batch_id or f"b18_retry_{uuid.uuid4().hex[:10]}"

    async with BATCH18_SESSION_LOCK:
        BATCH_18_SESSION.update({
            'active': True,
            'status': 'processing',
            'batch_id': retry_batch_id,
            'admin_id': user_id,
            'files': records,
            'cancel_requested': False,
        })

    status_msg = await update.message.reply_text(
        f"🔁 <b>Batch18 Retry Started!</b>\n"
        f"🆔 <code>{html_escape(retry_batch_id)}</code>\n"
        f"📦 Retrying <b>{len(records)}</b> failed file(s)...",
        parse_mode='HTML',
    )

    async with BATCH18_PROCESS_LOCK:
        try:
            await _batch18_execute_pipeline(
                context=context,
                status_msg=status_msg,
                batch_id=retry_batch_id,
                admin_id=user_id,
                records=records,
                is_retry=True,
            )
        except Exception as exc:
            logger.error("Batch18 retry error: %s", exc)
            try:
                await status_msg.edit_text(
                    f"❌ <b>Batch18 Retry Error:</b> <code>{html_escape(str(exc)[:300])}</code>",
                    parse_mode='HTML',
                )
            except Exception:
                pass
        finally:
            async with BATCH18_SESSION_LOCK:
                _reset_batch18_session()


async def batch18_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Cancel active 18+ Batch18 session."""
    user_id = update.effective_user.id
    if user_id not in ADMIN_IDS:
        return

    if not BATCH_18_SESSION.get('active'):
        await update.message.reply_text("ℹ️ Koi active Batch18 session nahi chal raha.")
        return

    if user_id != BATCH_18_SESSION.get('admin_id'):
        return

    if BATCH_18_SESSION.get('status') == 'processing':
        BATCH_18_SESSION['cancel_requested'] = True
        await update.message.reply_text(
            "🛑 <b>Batch18 stop request mil gayi.</b> Current title complete hote hi pipeline ruk jayegi.",
            parse_mode='HTML',
        )
        return

    batch_id = BATCH_18_SESSION.get('batch_id')
    async with BATCH18_SESSION_LOCK:
        _reset_batch18_session()
    if batch_id:
        await run_async(_batch18_db_update_job, batch_id, status='cancelled', completed_at='now')
    await update.message.reply_text("🛑 18+ बैच रद्द कर दिया गया।")

async def admin_post_18(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Premium 18+ Post - Single Item (Fixed Crash)"""
    try:
        user_id = update.effective_user.id
        if not is_admin(user_id):
            return

        message = update.message
        replied_msg = message.reply_to_message

        media_msg    = None
        command_text = ""
        embed_link   = "" 

        if message.text and message.text.startswith('/post18'):
            command_text = message.text
            if replied_msg and (replied_msg.photo or replied_msg.video or replied_msg.document):
                media_msg = replied_msg
        elif message.caption and message.caption.startswith('/post18'):
            media_msg    = message
            command_text = message.caption

        if not command_text.startswith('/post18'): return

        status_msg = await message.reply_text("⏳ <b>Processing Premium Post...</b>", parse_mode='HTML')

        if "|" in command_text:
            parts        = command_text.split('|', 1)
            command_text = parts[0].strip()
            embed_link   = parts[1].strip()

        user_photo_id, user_video_id = None, None
        if media_msg:
            if media_msg.photo: user_photo_id = media_msg.photo[-1].file_id
            elif media_msg.video: user_video_id = media_msg.video.file_id
            elif media_msg.document:
                mime = getattr(media_msg.document, 'mime_type', '') or ''
                if "image" in mime: user_photo_id = media_msg.document.file_id
                else: user_video_id = media_msg.document.file_id

        raw_input = command_text.replace('/post18', '').strip()
        if ',' in raw_input:
            parts = raw_input.split(',', 1)
            query_text, custom_msg = parts[0].strip(), parts[1].strip()
        else:
            query_text, custom_msg = raw_input, ""

        if not query_text:
            await status_msg.edit_text("❌ Movie name missing!")
            return

        metadata = await run_async(fetch_movie_metadata, query_text)

        raw_title = query_text
        year_str, rating_str, genre_str = "", "", "Romance, Drama"
        imdb_poster = None

        if metadata:
            m_title, m_year, m_poster, m_genre, m_imdb, m_rating, m_plot, m_cat = metadata
            if m_title and m_title != "N/A": raw_title = m_title
            if m_year and str(m_year) != "0": year_str = str(m_year)
            if m_genre and m_genre != "N/A": genre_str = m_genre
            if m_rating and str(m_rating) != "N/A": rating_str = str(m_rating)
            if m_poster and m_poster != "N/A": imdb_poster = m_poster

        extra_watch_html = None
        if embed_link:
            short_link = await shorten_link(embed_link) # Naya GPLink integration
            extra_watch_html = f"📺 <b>Watch Online:</b> <a href='{html_escape(str(short_link), quote=True)}'>Click Here</a>"

        channel_caption = build_cinema_channel_caption(
            title=raw_title,
            year=year_str,
            genre=genre_str,
            language="Hindi",
            resolutions=["1080p", "720p"],
            rating=rating_str,
            quality_tag="18+ Premium",
            icon="🔞",
            note=custom_msg,
            extra_html=extra_watch_html,
        )

        target_channel = os.environ.get('ADULT_CHANNEL_ID')
        if not target_channel:
            await status_msg.edit_text("❌ ADULT_CHANNEL_ID missing!")
            return

        poster_final = user_photo_id or imdb_poster or DEFAULT_POSTER
        if user_photo_id:
            try:
                telegram_file = await context.bot.get_file(user_photo_id)
                poster_final = await make_landscape_poster(
                    bytes(await telegram_file.download_as_bytearray())
                )
            except Exception as exc:
                logger.warning("Uploaded poster processing failed: %s", exc)
        elif imdb_poster:
            poster_final = await make_landscape_poster(poster_final)
        sent_post = None

        try:
            if user_video_id:
                sent_post = await context.bot.send_video(chat_id=int(target_channel), video=user_video_id, caption=channel_caption, parse_mode='HTML')
            else:
                sent_post = await context.bot.send_photo(chat_id=int(target_channel), photo=poster_final, caption=channel_caption, parse_mode='HTML')
        except Exception as post_err:
            await status_msg.edit_text(f"❌ Post failed:\n<code>{post_err}</code>", parse_mode='HTML')
            return

        await status_msg.edit_text(f"✅ <b>Premium Post Done!</b>\n🎬 Movie: <b>{query_text}</b>", parse_mode='HTML')

    except Exception as e:
        logger.error(f"Post18 Critical Error: {e}")
        try: await message.reply_text(f"❌ Error: {e}")
        except: pass
# ==================== ADMIN COMMANDS ====================
async def add_movie(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Admin command to add a movie manually (Supports Unreleased)"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("Sorry Darling, sirf 𝑶𝒘𝒏𝒆𝒓 hi is command ka istemal kar sakte hain.")
        return

    conn = None
    try:
        parts = context.args
        if len(parts) < 2:
            await update.message.reply_text("Galat Format! Aise use karein:\n/addmovie MovieName Link/FileID/unreleased")
            return

        value = parts[-1]  # Last part is link/id/unreleased
        title = " ".join(parts[:-1]) # Rest is title

        logger.info(f"Adding movie: {title} with value: {value}")

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        # CASE 1: UNRELEASED MOVIE
        if value.strip().lower() == "unreleased":
            # is_unreleased = TRUE set karenge
            cur.execute(
                """
                INSERT INTO movies (title, url, file_id, is_unreleased) 
                VALUES (%s, %s, %s, %s) 
                """,
                (title.strip(), "", None, True)
            )
            message = f"✅ '{title}' ko successfully **Unreleased** mark kar diya gaya hai. (Cute message activate ho gaya ✨)"

        # CASE 2: TELEGRAM FILE ID
        elif any(value.startswith(prefix) for prefix in ["BQAC", "BAAC", "CAAC", "AQAC"]):
            cur.execute(
                """
                INSERT INTO movies (title, url, file_id, is_unreleased) 
                VALUES (%s, %s, %s, %s) 
                """,
                (title.strip(), "", value.strip(), False)
            )
            message = f"✅ '{title}' ko File ID ke sath add kar diya gaya hai."

        # CASE 3: URL LINK
        elif "http" in value or "." in value:
            normalized_url = value.strip()
            if not value.startswith(('http://', 'https://')):
                await update.message.reply_text("❌ Invalid URL format. URL must start with http:// or https://")
                return

            cur.execute(
                """
                INSERT INTO movies (title, url, file_id, is_unreleased) 
                VALUES (%s, %s, %s, %s) 
                """,
                (title.strip(), normalized_url, None, False)
            )
            message = f"✅ '{title}' ko URL ke sath add kar diya gaya hai."

        else:
            await update.message.reply_text("❌ Invalid format. Please provide valid File ID, URL, or type 'unreleased'.")
            return

        conn.commit()
        await update.message.reply_text(message)

        # Notify Users logic (Agar movie sach mein release hui hai to hi notify karein)
        if value.strip().lower() != "unreleased":
            cur.execute("SELECT id, title, url, file_id FROM movies WHERE title = %s", (title.strip(),))
            movie_found = cur.fetchone()

            if movie_found:
                movie_id, title, url, file_id = movie_found
                value_to_send = file_id if file_id else url

                num_notified = await notify_users_for_movie(context, title, value_to_send)
                # Group notification optional
                # await notify_in_group(context, title)
                await update.message.reply_text(f"📢 Notification: {num_notified} users notified.")

    except Exception as e:
        logger.error(f"Error in add_movie command: {e}")
        await update.message.reply_text(f"Ek error aaya: {e}")
    finally:
        if conn:
            close_db_connection(conn)

ASK_MOVIE, ASK_USER = range(20, 22) # Naye states

async def notify_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 1: Admin types /notify"""
    if update.effective_user.id not in ADMIN_IDS: return ConversationHandler.END
    
    await update.message.reply_text("🎬 <b>Smart Notify Started!</b>\n\n👉 सबसे पहले मुझे <b>Movie / Series</b> का नाम बताइए:", parse_mode='HTML')
    return ASK_MOVIE

async def notify_ask_movie(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 2: Admin gives Movie Name"""
    # Cancel command check
    if update.message.text == '/cancel':
        await update.message.reply_text("❌ Notify Cancelled.")
        return ConversationHandler.END
        
    context.user_data['notify_movie'] = update.message.text
    await update.message.reply_text("👤 <b>अब User का Username या User ID बताइए:</b>\n(जैसे @username या 123456789)", parse_mode='HTML')
    return ASK_USER

async def notify_ask_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 3: Admin gives Username/ID -> Bot sends Template using Multi-Bot"""
    if update.message.text == '/cancel':
        await update.message.reply_text("❌ Notify Cancelled.")
        return ConversationHandler.END

    user_input = update.message.text.replace('@', '').strip()
    movie_name = context.user_data.get('notify_movie', 'Movie')

    # Find user ID from DB
    conn = get_db_connection()
    if not conn:
        await update.message.reply_text("❌ DB Error!")
        return ConversationHandler.END

    try:
        cur = conn.cursor()
        if user_input.isdigit(): # ID di hai
            cur.execute("SELECT first_name, username FROM user_requests WHERE user_id = %s LIMIT 1", (int(user_input),))
            target_user_id = int(user_input)
            res = cur.fetchone()
            if res:
                first_name = res[0] or "User"
                username = res[1]
            else:
                first_name = "User"
                username = None
        else: # Username diya hai
            cur.execute("SELECT user_id, first_name, username FROM user_requests WHERE username ILIKE %s LIMIT 1", (user_input,))
            res = cur.fetchone()
            if not res:
                await update.message.reply_text(f"❌ '{user_input}' database me nahi mila. ID try karein.")
                return ConversationHandler.END
            target_user_id, first_name, username = res

        # 🎨 Beautiful Premium Template with Mention
        if username:
            user_mention_link = f"<a href='https://t.me/{username}'>{first_name}</a>"
        else:
            user_mention_link = f"<a href='tg://user?id={target_user_id}'>{first_name}</a>"
        msg = (
            f"<b>━━━━━ 🎉 𝗡𝗲𝘄 𝗨𝗽𝗱𝗮𝘁𝗲 𝗙𝗼𝗿 𝗨𝗼𝘂! ━━━━━</b>\n\n"
            f"✦ Hey {user_mention_link}!\n\n"
            f"◈ आपकी Requested File अब उपलब्ध है।\n\n"
            f"🎬 File: <b>{movie_name}</b>\n\n"
            f"इसे पाने के लिए अभी बॉट में मूवी का नाम टाइप करें और एन्जॉय करें! 😊\n\n"
            f"<b>━━━━━━━━━━━━━━━━━━━</b>\n"
            f"◈ Regards, <b>@{ADMIN_USERNAME}</b>"
        )

        # Multi-bot send function call karo
        success = await send_multi_bot_message(target_user_id, msg)

        if success:
            await update.message.reply_text(f"✅ <b>Perfect!</b> Notification successfully {first_name} ko bhej di gayi hai.", parse_mode='HTML')
        else:
            await update.message.reply_text("❌ <b>Fail!</b> User ne teeno bots ko block kar diya hai.", parse_mode='HTML')

    finally:
        close_db_connection(conn)

    return ConversationHandler.END

async def update_buttons_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_user.id not in ADMIN_IDS:
        return

    if len(context.args) < 2:
        await update.message.reply_text("Usage: /fixbuttons <old_bot_username> <new_bot_username>")
        return

    old_bot = context.args[0].lstrip("@")
    new_bot = context.args[1].lstrip("@")

    status_msg = await update.message.reply_text(
        "🚀 **Safe Update Mode On...**\nStarting to fix buttons slowly to avoid ban.",
        parse_mode='Markdown'
    )

    conn = get_db_connection()
    if not conn:
        await status_msg.edit_text("❌ DB connection failed.")
        return
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT movie_id, channel_id, message_id FROM channel_posts WHERE bot_username = %s",
                (old_bot,)
            )
            posts = cur.fetchall()
    finally:
        close_db_connection(conn)

    total = len(posts)
    success = 0

    for (m_id, ch_id, msg_id) in posts:
        try:
            # --- SECURE LINK FOR OLD POSTS UPDATE ---
            secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{m_id}"

            new_keyboard = InlineKeyboardMarkup([
                [InlineKeyboardButton("📥 Download Server 1", url=secure_url)],
                [InlineKeyboardButton("📢 Join Channel", url=FILMFYBOX_CHANNEL_URL)]
            ])
            await context.bot.edit_message_reply_markup(
                chat_id=ch_id,
                message_id=msg_id,
                reply_markup=new_keyboard
            )

            success += 1
            await asyncio.sleep(3)
            if success % 50 == 0:
                await asyncio.sleep(10)
                await status_msg.edit_text(f"☕ Break...\nUpdated: {success}/{total}")

        except RetryAfter as e:
            await asyncio.sleep(e.retry_after + 5)
            continue
        except TelegramError as e:
            if "Message to edit not found" in str(e):
                del_conn = get_db_connection()
                if del_conn:
                    try:
                        with del_conn.cursor() as del_cur:
                            del_cur.execute("DELETE FROM channel_posts WHERE channel_id = %s AND message_id = %s", (ch_id, msg_id))
                        del_conn.commit()
                    except Exception:
                        try:
                            del_conn.rollback()
                        except Exception:
                            pass
                    finally:
                        close_db_connection(del_conn)
            logger.error(f"Error editing {msg_id}: {e}")

    await status_msg.edit_text(f"✅ Updated {success}/{total} posts safely.", parse_mode='Markdown')

async def bulk_add_movies(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Add multiple movies at once"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("Sorry Darling, सिर्फ एडमिन ही इस कमांड का इस्तेमाल कर सकते हैं।")
        return

    try:
        full_text = update.message.text
        lines = full_text.split('\n')

        if len(lines) <= 1 and not context.args:
            await update.message.reply_text("""
गलत फॉर्मेट! ऐसे इस्तेमाल करें:

/bulkadd
Movie1 https://link1.com
Movie2 https://link2.com
Movie3 file_id_here
""")
            return

        success_count = 0
        failed_count = 0
        results = []

        for line in lines:
            line = line.strip()
            if not line or line.startswith('/bulkadd'):
                continue

            parts = line.split()
            if len(parts) < 2:
                failed_count += 1
                results.append(f"❌ Invalid line format: {line}")
                continue

            url_or_id = parts[-1]
            title = ' '.join(parts[:-1])

            conn = None
            try:
                conn = get_db_connection()
                if not conn:
                    failed_count += 1
                    results.append(f"❌ {title} - Database connection failed")
                    continue

                cur = conn.cursor()

                if any(url_or_id.startswith(prefix) for prefix in ["BQAC", "BAAC", "CAAC", "AQAC"]):
                    cur.execute(
                        "INSERT INTO movies (title, url, file_id) VALUES (%s, %s, %s)",
                        (title.strip(), "", url_or_id.strip())
                    )
                else:
                    normalized_url = normalize_url(url_or_id)
                    cur.execute(
                        "INSERT INTO movies (title, url, file_id) VALUES (%s, %s, NULL)",
                        (title.strip(), normalized_url.strip())
                    )

                conn.commit()
                cur.close()

                success_count += 1
                results.append(f"✅ {title}")
            except Exception as e:
                if conn:
                    try:
                        conn.rollback()
                    except Exception:
                        pass
                failed_count += 1
                results.append(f"❌ {title} - Error: {str(e)}")
            finally:
                close_db_connection(conn)

        result_message = f"""
📊 Bulk Add Results:

Successfully added: {success_count}
Failed: {failed_count}

Details:
""" + "\n".join(results[:10])

        if len(results) > 10:
            result_message += f"\n\n... और {len(results) - 10} more items"

        await update.message.reply_text(result_message)

    except Exception as e:
        logger.error(f"Error in bulk_add_movies: {e}")
        await update.message.reply_text(f"Bulk add में error: {e}")

async def add_alias(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Add an alias for an existing movie"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("Sorry Darling, सिर्फ एडमिन ही इस कमांड का इस्तेमाल कर सकते हैं।")
        return

    conn = None
    try:
        if not context.args or len(context.args) < 2:
            await update.message.reply_text("गलत फॉर्मेट! ऐसे इस्तेमाल करें:\n/addalias मूवी_का_असली_नाम alias_name")
            return

        parts = context.args
        alias = parts[-1]
        movie_title = " ".join(parts[:-1])

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        cur.execute("SELECT id FROM movies WHERE title = %s", (movie_title,))
        movie = cur.fetchone()

        if not movie:
            await update.message.reply_text(f"❌ '{movie_title}' डेटाबेस में नहीं मिली। पहले मूवी को add करें।")
            return

        movie_id = movie

        cur.execute(
            "INSERT INTO movie_aliases (movie_id, alias) VALUES (%s, %s) ON CONFLICT (movie_id, alias) DO NOTHING",
            (movie_id, alias.lower())
        )

        conn.commit()
        await update.message.reply_text(f"✅ Alias '{alias}' successfully added for '{movie_title}'")

    except Exception as e:
        logger.error(f"Error adding alias: {e}")
        await update.message.reply_text(f"Error: {e}")
    finally:
        if conn:
            close_db_connection(conn)

async def list_aliases(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """List all aliases for a movie"""
    conn = None
    try:
        if not context.args:
            await update.message.reply_text("कृपया मूवी का नाम दें:\n/aliases मूवी_का_नाम")
            return

        movie_title = " ".join(context.args)

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        cur.execute("""
            SELECT m.title, COALESCE(array_agg(ma.alias), '{}'::text[])
            FROM movies m
            LEFT JOIN movie_aliases ma ON m.id = ma.movie_id
            WHERE m.title = %s
            GROUP BY m.title
        """, (movie_title,))

        result = cur.fetchone()

        if not result:
            await update.message.reply_text(f"'{movie_title}' डेटाबेस में नहीं मिली।")
            return

        title, aliases = result
        aliases_list = "\n".join(f"- {alias}" for alias in aliases) if aliases else "कोई aliases नहीं हैं"

        await update.message.reply_text(f"🎬 **{title}**\n\n**Aliases:**\n{aliases_list}", parse_mode='Markdown')

    except Exception as e:
        logger.error(f"Error listing aliases: {e}")
        await update.message.reply_text(f"Error: {e}")
    finally:
        if conn:
            close_db_connection(conn)
async def bulk_add_aliases(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Add multiple aliases at once"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("Sorry Darling, सिर्फ एडमिन ही इस कमांड का इस्तेमाल कर सकते हैं।")
        return

    conn = None
    try:
        full_text = update.message.text
        lines = full_text.split('\n')

        if len(lines) <= 1 and not context.args:
            await update.message.reply_text("""
गलत फॉर्मेट! ऐसे इस्तेमाल करें:

/aliasbulk
Movie1: alias1, alias2, alias3
Movie2: alias4, alias5
""")
            return

        success_count = 0
        failed_count = 0

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        for line in lines:
            line = line.strip()
            if not line or line.startswith('/aliasbulk'):
                continue

            if ':' not in line:
                continue

            movie_title, aliases_str = line.split(':', 1)
            movie_title = movie_title.strip()
            aliases = [alias.strip() for alias in aliases_str.split(',') if alias.strip()]

            cur.execute("SELECT id FROM movies WHERE title = %s", (movie_title,))
            movie = cur.fetchone()

            if not movie:
                failed_count += len(aliases)
                continue

            movie_id = movie

            for alias in aliases:
                try:
                    cur.execute(
                        "INSERT INTO movie_aliases (movie_id, alias) VALUES (%s, %s) ON CONFLICT (movie_id, alias) DO NOTHING",
                        (movie_id, alias.lower())
                    )
                    success_count += 1
                except:
                    failed_count += 1

        conn.commit()

        await update.message.reply_text(f"""
📊 Alias Bulk Add Results:

Successfully added: {success_count}
Failed: {failed_count}
""")

    except Exception as e:
        logger.error(f"Error in bulk alias add: {e}")
        await update.message.reply_text(f"Error: {e}")
    finally:
        if conn:
            close_db_connection(conn)

async def notify_manually(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Manually notify users about a movie"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("Sorry Darling, सिर्फ एडमिन ही इस कमांड का इस्तेमाल कर सकते हैं।")
        return

    try:
        if not context.args:
            await update.message.reply_text("Usage: /notify <movie_title>")
            return

        movie_title = " ".join(context.args)

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return
        try:
            cur = conn.cursor()
            cur.execute("SELECT id, title, url, file_id FROM movies WHERE title ILIKE %s LIMIT 1", (f'%{movie_title}%',))
            movie_found = cur.fetchone()
            cur.close()
        finally:
            close_db_connection(conn)

        if movie_found:
            movie_id, title, url, file_id = movie_found
            value_to_send = file_id if file_id else url
            num_notified = await notify_users_for_movie(context, title, value_to_send)
            await notify_in_group(context, title)
            await update.message.reply_text(f"{num_notified} users को '{title}' के लिए notify किया गया है।")
        else:
            await update.message.reply_text(f"'{movie_title}' डेटाबेस में नहीं मिली।")
    except Exception as e:
        logger.error(f"Error in notify_manually: {e}")
        await update.message.reply_text(f"एक एरर आया: {e}")

async def notify_user_by_username(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Send text notification to specific user"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    try:
        if not context.args or len(context.args) < 2:
            await update.message.reply_text("Usage: /notifyuser @username Your message here")
            return

        target_username = context.args[0].replace('@', '')
        message_text = ' '.join(context.args[1:])

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT user_id, first_name FROM user_requests WHERE username ILIKE %s LIMIT 1",
            (target_username,)
        )
        user = cur.fetchone()

        if not user:
            await update.message.reply_text(f"❌ User `@{target_username}` not found in database.", parse_mode='Markdown')
            cur.close()
            close_db_connection(conn)
            return

        user_id, first_name = user

        await context.bot.send_message(
            chat_id=user_id,
            text=message_text
        )

        await update.message.reply_text(f"✅ Message sent to `@{target_username}` ({first_name})", parse_mode='Markdown')

        cur.close()
        close_db_connection(conn)

    except telegram.error.Forbidden:
        await update.message.reply_text(f"❌ User blocked the bot.")
    except Exception as e:
        logger.error(f"Error in notify_user_by_username: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

def _get_broadcast_recipient_ids():
    """Return known private Telegram users from every tracked user source."""
    conn = get_db_connection()
    if not conn:
        raise RuntimeError('Database connection unavailable')
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '10s'")
            cur.execute("""
                WITH recipients AS (
                    SELECT user_id FROM user_activity
                    UNION SELECT user_id FROM miniapp_users
                    UNION SELECT user_id FROM user_requests
                )
                SELECT DISTINCT user_id
                FROM recipients
                WHERE user_id > 0
                ORDER BY user_id
            """)
            rows = cur.fetchall()
        return sorted({int(row[0]) for row in rows if row and row[0] and int(row[0]) > 0})
    finally:
        close_db_connection(conn)


def _broadcast_is_html_parse_error(error):
    message = str(error).casefold()
    return any(marker in message for marker in (
        "can't parse entities", 'unsupported start tag', 'unexpected end tag',
    ))


async def _send_broadcast_to_user(bot, user_id, message_text, media_message=None):
    """Send text or supported caption media, retry rate limits, and tolerate bad HTML."""
    text = message_text
    parse_mode = 'HTML'
    plain_fallback = False

    media_method = None
    media_field = None
    if media_message:
        for attr, method_name, field_name in (
            ('photo', 'send_photo', 'photo'),
            ('video', 'send_video', 'video'),
            ('document', 'send_document', 'document'),
            ('animation', 'send_animation', 'animation'),
            ('audio', 'send_audio', 'audio'),
            ('voice', 'send_voice', 'voice'),
        ):
            media = getattr(media_message, attr, None)
            if media:
                media_method = getattr(bot, method_name)
                media_field = (field_name, media[-1].file_id if attr == 'photo' else media.file_id)
                break

    for attempt in range(3):
        try:
            if media_method:
                media_kwargs = {
                    'chat_id': user_id,
                    media_field[0]: media_field[1],
                    'caption': text or None,
                }
                if text:
                    media_kwargs['parse_mode'] = parse_mode
                await media_method(**media_kwargs)
            else:
                await bot.send_message(
                    chat_id=user_id,
                    text=text,
                    parse_mode=parse_mode,
                    disable_web_page_preview=True,
                )
            return plain_fallback
        except telegram.error.RetryAfter as error:
            if attempt >= 2:
                raise
            try:
                retry_after = error.retry_after
                delay = (
                    retry_after.total_seconds()
                    if isinstance(retry_after, timedelta)
                    else float(retry_after)
                )
                delay = max(1.0, delay)
            except (TypeError, ValueError):
                delay = 1.0
            await asyncio.sleep(delay + 0.25)
        except telegram.error.BadRequest as error:
            if parse_mode != 'HTML' or not _broadcast_is_html_parse_error(error):
                raise
            readable_text = BeautifulSoup(message_text, 'html.parser').get_text()
            text = readable_text if readable_text.strip() else message_text
            parse_mode = None
            plain_fallback = True
    raise RuntimeError('Broadcast send retry limit reached')


async def broadcast_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Broadcast an HTML message to registered private users with visible progress."""
    message = update.effective_message
    if not message:
        return
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        await message.reply_text("⛔ Admin only command.")
        return

    raw_text = message.text or message.caption or ''
    message_text = re.sub(r'^/broadcast(?:@\w+)?\s*', '', raw_text, count=1, flags=re.I).strip()
    media_message = message if any(getattr(message, media_type, None) for media_type in (
        'photo', 'video', 'document', 'animation', 'audio', 'voice',
    )) else None
    if not message_text and not media_message:
        await message.reply_text(
            "Usage: /broadcast <b>Message title</b>\n\nYour message here..."
        )
        return

    # Acknowledge before any database call so a slow connection cannot look like
    # the command was ignored. Recipient lookup runs outside the bot event loop.
    status_msg = await message.reply_text("📣 Broadcast received. Checking the recipient list…")
    try:
        all_users = await asyncio.wait_for(
            run_interactive(_get_broadcast_recipient_ids), timeout=15,
        )
    except Exception as error:
        logger.exception(
            'Broadcast recipient lookup failed for admin=%s (%s)',
            update.effective_user.id, type(error).__name__,
        )
        try:
            await status_msg.edit_text(
                "❌ Broadcast could not start because the recipient list could not be loaded. "
                "Please try again shortly."
            )
        except telegram.error.TelegramError:
            logger.warning('Could not update broadcast status after recipient lookup failed.')
        return

    if not all_users:
        await status_msg.edit_text("No registered users were found for the broadcast.")
        return

    success_count = 0
    failed_count = 0
    blocked_count = 0
    plain_fallback_count = 0
    total = len(all_users)
    await status_msg.edit_text(f"📤 Broadcast started for {total} users.\n⏳ Sending…")
    logger.info('Broadcast started by admin=%s recipients=%s', update.effective_user.id, total)

    for processed, user_id in enumerate(all_users, start=1):
        try:
            used_plain_fallback = await _send_broadcast_to_user(
                context.bot, user_id, message_text, media_message,
            )
            success_count += 1
            plain_fallback_count += int(used_plain_fallback)
        except telegram.error.Forbidden:
            failed_count += 1
            blocked_count += 1
        except Exception as error:
            failed_count += 1
            logger.warning(
                'Broadcast delivery failed for user_id=%s (%s): %s',
                user_id, type(error).__name__,
                re.sub(r'\s+', ' ', str(error))[:180],
            )

        if processed % 100 == 0 and processed < total:
            try:
                await status_msg.edit_text(
                    f"📤 Broadcast is running…\n"
                    f"✅ Sent: {success_count}/{total}\n"
                    f"❌ Failed: {failed_count}"
                )
            except telegram.error.TelegramError:
                logger.debug('Could not update broadcast progress message.')
        await asyncio.sleep(0.05)

    final_text = (
        "📊 Broadcast complete\n\n"
        f"✅ Sent: {success_count}\n"
        f"❌ Failed: {failed_count}\n"
        f"🚫 Blocked/unreachable: {blocked_count}\n"
        f"📝 Total: {total}"
    )
    if plain_fallback_count:
        final_text += f"\nℹ️ Sent as plain text due to invalid HTML: {plain_fallback_count}"
    try:
        await status_msg.edit_text(final_text)
    except telegram.error.TelegramError:
        logger.exception('Broadcast completed but its status message could not be edited.')
        try:
            await message.reply_text(final_text)
        except telegram.error.TelegramError:
            logger.exception('Could not send the final broadcast summary.')
    logger.info(
        'Broadcast finished admin=%s sent=%s failed=%s plain_fallback=%s total=%s',
        update.effective_user.id, success_count, failed_count, plain_fallback_count, total,
    )

async def schedule_notification(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Schedule a notification for later"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    try:
        if not context.args or len(context.args) < 3:
            await update.message.reply_text(
                "Usage: /schedulenotify <minutes> <@username> <message>\n"
                "Example: /schedulenotify 30 @john New movie arriving soon!"
            )
            return

        delay_minutes = int(context.args[0])
        target_username = context.args[1].replace('@', '')
        message_text = ' '.join(context.args[2:])

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT user_id, first_name FROM user_requests WHERE username ILIKE %s LIMIT 1",
            (target_username,)
        )
        user = cur.fetchone()

        if not user:
            await update.message.reply_text(f"❌ User `@{target_username}` not found.", parse_mode='Markdown')
            cur.close()
            close_db_connection(conn)
            return

        user_id, first_name = user

        async def send_scheduled_notification():
            await asyncio.sleep(delay_minutes * 60)
            try:
                await context.bot.send_message(
                    chat_id=user_id,
                    text=message_text
                )
                logger.info(f"Scheduled notification sent to {user_id}")
            except Exception as e:
                logger.error(f"Failed to send scheduled notification to {user_id}: {e}")

        asyncio.create_task(send_scheduled_notification())

        await update.message.reply_text(
            f"⏰ Notification scheduled!\n\n"
            f"To: `@{target_username}` ({first_name})\n"
            f"Delay: {delay_minutes} minutes\n"
            f"Message: {message_text[:50]}...",
            parse_mode='Markdown'
        )

        cur.close()
        close_db_connection(conn)

    except ValueError:
        await update.message.reply_text("❌ Invalid delay. Please provide number of minutes.")
    except Exception as e:
        logger.error(f"Error in schedule_notification: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def notify_user_with_media(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Notify user with media by replying to a message"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    try:
        if not update.message.reply_to_message:
            await update.message.reply_text(
                "❌ Please reply to a message (file/video/audio/photo) with:\n"
                "/notifyuserwithmedia @username Optional message"
            )
            return

        if not context.args:
            await update.message.reply_text(
                "Usage: /notifyuserwithmedia @username [optional message]\n"
                "Example: /notifyuserwithmedia @amit002 Here's your requested movie!"
            )
            return

        target_username = context.args[0].replace('@', '')
        optional_message = ' '.join(context.args[1:]) if len(context.args) > 1 else None

        replied_message = update.message.reply_to_message

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT user_id, first_name FROM user_requests WHERE username ILIKE %s LIMIT 1",
            (target_username,)
        )
        user = cur.fetchone()

        if not user:
            await update.message.reply_text(f"❌ User `@{target_username}` not found in database.", parse_mode='Markdown')
            cur.close()
            close_db_connection(conn)
            return

        user_id, first_name = user

        notification_header = ""
        if optional_message:
            notification_header = optional_message

        warning_msg = await context.bot.send_message(
            chat_id=user_id,
            text="ᯓ➤This file automatically❕️deletes after 2 minutes❕️so please forward it to another chat જ⁀➴",
            parse_mode='Markdown'
        )

        sent_msg = None
        media_type = "unknown"
        join_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("➡️ Join Channel", url="https://t.me/FlimfyBoxx")]])

        if replied_message.document:
            media_type = "file"
            sent_msg = await context.bot.send_document(
                chat_id=user_id,
                document=replied_message.document.file_id,
                caption=notification_header if notification_header else None,
                reply_markup=join_keyboard
            )
        elif replied_message.video:
            media_type = "video"
            sent_msg = await context.bot.send_video(
                chat_id=user_id,
                video=replied_message.video.file_id,
                caption=notification_header if notification_header else None,
                reply_markup=join_keyboard
            )
        elif replied_message.audio:
            media_type = "audio"
            sent_msg = await context.bot.send_audio(
                chat_id=user_id,
                audio=replied_message.audio.file_id,
                caption=notification_header if notification_header else None,
                reply_markup=join_keyboard
            )
        elif replied_message.photo:
            media_type = "photo"
            photo = replied_message.photo[-1]
            sent_msg = await context.bot.send_photo(
                chat_id=user_id,
                photo=photo.file_id,
                caption=notification_header if notification_header else None,
                reply_markup=join_keyboard
            )
        if sent_msg:
            try:
                conn = get_db_connection()
                cur = conn.cursor()
                # Hum save kar rahe hain ki is movie ka post is channel me is ID par hai
                cur.execute(
                    "INSERT INTO channel_posts (movie_id, channel_id, message_id, bot_username) VALUES (%s, %s, %s, %s)",
                    (movie_id, chat_id, sent_msg.message_id, "FlimfyBoxBot") # Current Main Bot Username
                )
                conn.commit()
                cur.close()
                close_db_connection(conn)
            except Exception as e:
                logger.error(f"Failed to save post ID: {e}")
        
        elif replied_message.text:
            media_type = "text"
            text_to_send = replied_message.text
            if optional_message:
                text_to_send = f"{optional_message}\n\n{text_to_send}"
            sent_msg = await context.bot.send_message(
                chat_id=user_id,
                text=text_to_send
            )
        else:
            await update.message.reply_text("❌ Unsupported media type.")
            cur.close()
            close_db_connection(conn)
            return

        if sent_msg and media_type != "text":
            asyncio.create_task(
                delete_messages_after_delay(
                    context,
                    user_id,
                    [sent_msg.message_id, warning_msg.message_id],
                    USER_FILE_DELETE_SECONDS
                )
            )

        confirmation = f"✅ **Notification Sent!**\n\n"
        confirmation += f"To: `@{target_username}` ({first_name})\n"
        confirmation += f"Media Type: {media_type.capitalize()}"

        await update.message.reply_text(confirmation, parse_mode='Markdown')

        cur.close()
        close_db_connection(conn)

    except telegram.error.Forbidden:
        await update.message.reply_text(f"❌ User blocked the bot.")
    except Exception as e:
        logger.error(f"Error in notify_user_with_media: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def broadcast_with_media(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Broadcast media to all users"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    replied_message = update.message.reply_to_message
    if not replied_message:
        await update.message.reply_text("❌ Please reply to a media message to broadcast it.")
        return

    try:
        optional_message = ' '.join(context.args) if context.args else None

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        cur.execute("SELECT DISTINCT user_id, first_name, username FROM user_requests")
        all_users = cur.fetchall()

        if not all_users:
            await update.message.reply_text("No users found in database.")
            cur.close()
            close_db_connection(conn)
            return

        status_msg = await update.message.reply_text(
            f"📤 Broadcasting media to {len(all_users)} users...\n⏳ Please wait..."
        )

        success_count = 0
        failed_count = 0
        join_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("➡️ Join Channel", url="https://t.me/FlimfyBoxx")]])

        for user_id, first_name, username in all_users:
            try:
                sent_msg = None
                text_msg = None
                if optional_message:
                    text_msg = await context.bot.send_message(
                        chat_id=user_id,
                        text=optional_message
                    )

                if replied_message.document:
                    sent_msg = await context.bot.send_document(
                        chat_id=user_id,
                        document=replied_message.document.file_id,
                        reply_markup=join_keyboard
                    )
                elif replied_message.video:
                    sent_msg = await context.bot.send_video(
                        chat_id=user_id,
                        video=replied_message.video.file_id,
                        reply_markup=join_keyboard
                    )
                elif replied_message.audio:
                    sent_msg = await context.bot.send_audio(
                        chat_id=user_id,
                        audio=replied_message.audio.file_id,
                        reply_markup=join_keyboard
                    )
                elif replied_message.photo:
                    photo = replied_message.photo[-1]
                    sent_msg = await context.bot.send_photo(
                        chat_id=user_id,
                        photo=photo.file_id,
                        reply_markup=join_keyboard
                    )

                if sent_msg:
                    # copy_message returns MessageId, not a full Message object.
                    is_file_message = any(
                        getattr(sent_msg, media_type, None)
                        for media_type in ('document', 'video', 'audio', 'photo')
                    )
                    track_user_message_for_deletion(
                        context, user_id, sent_msg, is_file=is_file_message
                    )
                if text_msg:
                    track_user_message_for_deletion(context, user_id, text_msg)

                success_count += 1
                await asyncio.sleep(0.1)

            except telegram.error.Forbidden:
                failed_count += 1
            except Exception as e:
                failed_count += 1
                logger.error(f"Failed broadcast to {user_id}: {e}")

        await status_msg.edit_text(
            f"📊 **Broadcast Complete**\n\n"
            f"✅ Sent: {success_count}\n"
            f"❌ Failed: {failed_count}\n"
            f"📝 Total: {len(all_users)}"
        )

        cur.close()
        close_db_connection(conn)

    except Exception as e:
        logger.error(f"Error in broadcast_with_media: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def quick_notify(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Quick notify - sends media to specific requesters"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    replied_message = update.message.reply_to_message
    if not replied_message:
        await update.message.reply_text("❌ Reply to a media message first!")
        return

    if not context.args:
        await update.message.reply_text("Usage: /qnotify <@username | MovieTitle>")
        return

    try:
        query = ' '.join(context.args)

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        target_users = []

        if query.startswith('@'):
            username = query.replace('@', '')
            cur.execute(
                "SELECT DISTINCT user_id, first_name, username FROM user_requests WHERE username ILIKE %s",
                (username,)
            )
            target_users = cur.fetchall()
        else:
            cur.execute(
                "SELECT DISTINCT user_id, first_name, username FROM user_requests WHERE movie_title ILIKE %s AND notified = FALSE",
                (f'%{query}%',)
            )
            target_users = cur.fetchall()

        if not target_users:
            await update.message.reply_text(f"❌ No users found for '{query}'")
            cur.close()
            close_db_connection(conn)
            return

        success_count = 0
        failed_count = 0
        join_keyboard = InlineKeyboardMarkup([[InlineKeyboardButton("➡️ Join Channel", url="https://t.me/FlimfyBoxx")]])

        for user_id, first_name, username in target_users:
            try:
                sent_msg = None
                caption = f"🎬 {query}" if not query.startswith('@') else None
                if replied_message.document:
                    sent_msg = await context.bot.send_document(
                        chat_id=user_id,
                        document=replied_message.document.file_id,
                        caption=caption,
                        reply_markup=join_keyboard
                    )
                elif replied_message.video:
                    sent_msg = await context.bot.send_video(
                        chat_id=user_id,
                        video=replied_message.video.file_id,
                        caption=caption,
                        reply_markup=join_keyboard
                    )

                # 🛡️ AUTO-DELETE: Copyright Protection — 2 minutes baad file delete
                if sent_msg:
                    track_message_for_deletion(
                        context, user_id, sent_msg.message_id, USER_FILE_DELETE_SECONDS
                    )

                success_count += 1

                if not query.startswith('@'):
                    cur.execute(
                        "UPDATE user_requests SET notified = TRUE WHERE user_id = %s AND movie_title ILIKE %s",
                        (user_id, f'%{query}%')
                    )
                    conn.commit()

                await asyncio.sleep(0.1)

            except Exception as e:
                failed_count += 1
                logger.error(f"Failed to send to {user_id}: {e}")

        await update.message.reply_text(
            f"✅ Sent to {success_count} user(s)\n"
            f"❌ Failed for {failed_count} user(s)\n"
            f"Query: {query}"
        )

        cur.close()
        close_db_connection(conn)

    except Exception as e:
        logger.error(f"Error in quick_notify: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def forward_to_user(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Forward message from channel to user"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    replied_message = update.message.reply_to_message
    if not replied_message:
        await update.message.reply_text("❌ Reply to a message first!")
        return

    if not context.args:
        await update.message.reply_text("Usage: /forwardto @username_or_userid")
        return

    try:
        target_username = context.args[0].replace('@', '')

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        cur.execute(
            "SELECT DISTINCT user_id, first_name FROM user_requests WHERE username ILIKE %s LIMIT 1",
            (target_username,)
        )
        user = cur.fetchone()

        if not user:
            await update.message.reply_text(f"❌ User `@{target_username}` not found.", parse_mode='Markdown')
            cur.close()
            close_db_connection(conn)
            return

        user_id, first_name = user

        await replied_message.forward(chat_id=user_id)

        await update.message.reply_text(f"✅ Forwarded to `@{target_username}` ({first_name})", parse_mode='Markdown')

        cur.close()
        close_db_connection(conn)

    except Exception as e:
        logger.error(f"Error in forward_to_user: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def get_user_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Get user information"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    if not context.args:
        await update.message.reply_text("Usage: /userinfo @username")
        return

    try:
        target_username = context.args[0].replace('@', '')

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()

        cur.execute("""
            SELECT
                user_id,
                username,
                first_name,
                COUNT(*) as total_requests,
                SUM(CASE WHEN notified = TRUE THEN 1 ELSE 0 END) as fulfilled,
                MAX(requested_at) as last_request
            FROM user_requests
            WHERE username ILIKE %s
            GROUP BY user_id, username, first_name
        """, (target_username,))

        user_info = cur.fetchone()

        if not user_info:
            await update.message.reply_text(f"❌ No data found for `@{target_username}`", parse_mode='Markdown')
            cur.close()
            close_db_connection(conn)
            return

        user_id, username, first_name, total, fulfilled, last_request = user_info
        fulfilled = fulfilled or 0

        cur.execute("""
            SELECT movie_title, requested_at, notified
            FROM user_requests
            WHERE user_id = %s
            ORDER BY requested_at DESC
            LIMIT 5
        """, (user_id,))
        recent_requests = cur.fetchall()

        username_str = f"`@{username}`" if username else "N/A"

        info_text = f"""
👤 **User Information**

**Basic Info:**
• Name: {first_name}
• Username: {username_str}
• User ID: `{user_id}`

**Statistics:**
• Total Requests: {total}
• Fulfilled: {fulfilled}
• Pending: {total - fulfilled}
• Last Request: {last_request.strftime('%Y-%m-%d %H:%M') if last_request else 'N/A'}

**Recent Requests:**
"""

        if recent_requests:
            for movie, req_time, notified in recent_requests:
                status = "✅" if notified else "⏳"
                info_text += f"{status} {movie} - {req_time.strftime('%m/%d %H:%M')}\n"
        else:
            info_text += "No recent requests."

        await update.message.reply_text(info_text, parse_mode='Markdown')

        cur.close()
        close_db_connection(conn)

    except Exception as e:
        logger.error(f"Error in get_user_info: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def list_all_users(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """List all bot users with Accurate Count from Activity Log"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    try:
        page = 1
        if context.args and context.args[0].isdigit():
            page = int(context.args[0])

        per_page = 10
        offset = (page - 1) * per_page

        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return
        try:
            cur = conn.cursor()

            # 1. ✅ REAL TOTAL COUNT (From user_activity table)
            # Ye un sabhi unique users ko ginega jinhone kabhi bhi bot use kiya hai
            cur.execute("SELECT COUNT(DISTINCT user_id) FROM user_activity")
            result = cur.fetchone()
            total_users = result[0] if result else 0

            # 2. GET LIST (From user_requests table because it has Names)
            # Note: List mein shayad kam log dikhein (sirf wo jinhone request kiya hai), 
            # lekin uppar Total Count sahi dikhega.
            cur.execute("""
                SELECT 
                    user_id, 
                    username, 
                    first_name, 
                    COUNT(*) as requests, 
                    MAX(requested_at) as last_seen
                FROM user_requests 
                GROUP BY user_id, username, first_name 
                ORDER BY MAX(requested_at) DESC 
                LIMIT %s OFFSET %s
            """, (per_page, offset))

            users = cur.fetchall()

            # Calculate pages based on the list available (user_requests)
            cur.execute("SELECT COUNT(DISTINCT user_id) FROM user_requests")
            listable_users = cur.fetchone()[0]
            cur.close()
        finally:
            close_db_connection(conn)

        total_pages = (listable_users + per_page - 1) // per_page if listable_users > 0 else 1

        users_text = f"👥 **Bot Users** (Page {page}/{total_pages})\n"
        users_text += f"📊 **Total Unique Users: {total_users}**\n\n"

        if not users:
            users_text += "No active requesters found on this page."
        else:
            for idx, (user_id, username, first_name, req_count, last_seen) in enumerate(users, start=offset+1):
                username_str = f"`@{username}`" if username else "N/A"
                safe_name = (first_name or "Unknown").replace("<", "&lt;").replace(">", "&gt;")
                
                users_text += f"{idx}. <b>{safe_name}</b> ({username_str})\n"
                users_text += f"   🆔 `{user_id}` | 📥 Reqs: {req_count}\n"
                users_text += f"   🕒 {last_seen.strftime('%Y-%m-%d %H:%M')}\n\n"

        if total_users > listable_users:
            users_text += f"\n⚠️ *Note:* {total_users - listable_users} users ne bot use kiya hai par koi Request nahi bheji (isliye list me naam nahi hai)."

        await update.message.reply_text(users_text, parse_mode='HTML')

    except Exception as e:
        logger.error(f"Error in list_all_users: {e}")
        await update.message.reply_text(f"❌ Error: {e}")

async def get_bot_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Get comprehensive bot statistics"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    conn = None
    cur = None

    try:
        conn = get_db_connection()
        if not conn:
            await update.message.reply_text("❌ Database connection failed.")
            return

        cur = conn.cursor()
        
        cur.execute("SELECT COUNT(*) FROM movies")
        total_movies = cur.fetchone()[0]
        
        cur.execute("SELECT COUNT(DISTINCT user_id) FROM user_requests")
        total_users = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM user_requests")
        total_requests = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM user_requests WHERE notified = TRUE")
        fulfilled = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM user_requests WHERE DATE(requested_at) = CURRENT_DATE")
        today_requests = cur.fetchone()[0]

        cur.execute("""
            SELECT first_name, username, COUNT(*) as req_count
            FROM user_requests
            GROUP BY user_id, first_name, username
            ORDER BY req_count DESC
            LIMIT 5
        """)
        top_users = cur.fetchall()

        fulfillment_rate = (fulfilled / total_requests * 100) if total_requests > 0 else 0

        stats_text = f"""
📊 **Bot Statistics**

**Database:**
• Movies: {total_movies}
• Users: {total_users}
• Total Requests: {total_requests}
• Fulfilled: {fulfilled}
• Pending: {total_requests - fulfilled}

**Activity:**
• Today's Requests: {today_requests}
• Fulfillment Rate: {fulfillment_rate:.1f}%

**Top Requesters:**
"""
        if top_users:
            for name, username, count in top_users:
                username_str = f"`@{username}`" if username else "N/A"
                stats_text += f"• {name} ({username_str}): {count} requests\n"
        else:
            stats_text += "No user data available."
            
        await update.message.reply_text(stats_text, parse_mode='Markdown')
        
    except Exception as e:
        logger.error(f"Error in get_bot_stats: {e}")
        await update.message.reply_text(f"❌ Error while fetching stats: {e}")
        
    finally:
        if cur: cur.close()
        if conn: close_db_connection(conn)

async def fix_missing_metadata(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    status = await update.message.reply_text("All catalogue metadata refresh has been queued. Existing verified data will stay available while it refreshes.")

    def schedule_refresh():
        conn = get_db_connection()
        if not conn:
            raise RuntimeError("Database unavailable")
        try:
            cur = conn.cursor()
            cur.execute("SET LOCAL statement_timeout = '10s'")
            cur.execute("""
                UPDATE movie_metadata_sync
                SET status = 'pending', next_attempt_at = CURRENT_TIMESTAMP,
                    lease_until = NULL, updated_at = CURRENT_TIMESTAMP
                WHERE status <> 'processing'
            """)
            scheduled = cur.rowcount
            cur.execute('SELECT COUNT(*) FROM movies')
            total = int(cur.fetchone()[0] or 0)
            conn.commit()
            return total, scheduled
        finally:
            close_db_connection(conn)

    try:
        total, scheduled = await run_async(schedule_refresh)
        await _safe_batch_status_edit(
            status,
            f"Queued a verified refresh across {total} catalogue entries. {scheduled} previously checked entries were scheduled again. The worker continues in the background; conflicting or unverified title/year/type identities are retained for review.",
        )
    except Exception as exc:
        logger.error("Metadata repair failed (%s)", type(exc).__name__)
        await _safe_batch_status_edit(status, "Metadata refresh could not be queued; retry when the database is available.")


async def metadata_refresh_status(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id):
        return
    conn = get_db_connection()
    if not conn:
        await update.message.reply_text('Database is temporarily unavailable.')
        return
    try:
        cur = conn.cursor()
        cur.execute("""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE s.status = 'success') AS refreshed,
                   COUNT(*) FILTER (WHERE s.status = 'processing') AS processing,
                   COUNT(*) FILTER (WHERE s.status = 'skipped') AS needs_review,
                   COUNT(*) FILTER (WHERE s.status = 'error') AS retrying,
                   COUNT(*) FILTER (WHERE s.movie_id IS NULL) AS waiting
            FROM movies m
            LEFT JOIN movie_metadata_sync s ON s.movie_id = m.id
        """)
        row = cur.fetchone() or (0, 0, 0, 0, 0, 0)
        cur.execute("""
            SELECT COUNT(*) FILTER (WHERE status = 'success'),
                   COUNT(*) FILTER (WHERE status = 'error'),
                   COALESCE(SUM(review_count) FILTER (WHERE status = 'success'), 0)
            FROM movie_provider_review_sync WHERE provider = 'tmdb'
        """)
        review_row = cur.fetchone() or (0, 0, 0)
        conn.commit()
        await update.message.reply_text(
            'Catalogue refresh status\n'
            f"Movies: {row[0]} | refreshed: {row[1]} | processing: {row[2]}\n"
            f"Waiting: {row[5]} | identity review: {row[3]} | retrying: {row[4]}\n"
            f"TMDb review cache: {review_row[0]} titles available, {review_row[1]} provider errors; "
            f"{int(review_row[2] or 0)} reported reviews.\n"
            'FlimfyBox member reviews remain in their existing review table. IMDb written reviews are not imported.'
        )
    except Exception as exc:
        conn.rollback()
        logger.warning('Metadata refresh status unavailable (%s)', type(exc).__name__)
        await update.message.reply_text('Metadata refresh status is temporarily unavailable.')
    finally:
        close_db_connection(conn)

async def restore_posts_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    /restore <new_channel_id> <content_type> [delay]

    Examples:
    /restore -100111111111 movies       -> Sirf movies restore
    /restore -100222222222 adult        -> Sirf 18+ restore
    /restore -100333333333 series 5     -> Series, 5 sec delay
    /restore -100444444444 anime 3      -> Anime, 3 sec delay
    /restore -100111111111 all 3        -> Sab kuch (careful!)
    """
    if update.effective_user.id not in ADMIN_IDS:
        return

    # --- Argument Check ---
    if len(context.args) < 2:
        await update.message.reply_text(
            "📋 <b>Restore Command Guide:</b>\n\n"
            "<code>/restore &lt;channel_id&gt; &lt;type&gt; [delay]</code>\n\n"
            "<b>Types Available:</b>\n"
            "🎬 <code>movies</code>  - Normal movies\n"
            "🔞 <code>adult</code>   - 18+ content\n"
            "📺 <code>series</code>  - Web series\n"
            "🎌 <code>anime</code>   - Anime\n"
            "📦 <code>all</code>     - Everything\n\n"
            "<b>Examples:</b>\n"
            "<code>/restore -100123456789 movies</code>\n"
            "<code>/restore -100987654321 adult 5</code>",
            parse_mode='HTML'
        )
        return

    # --- Parse Arguments ---
    try:
        new_channel_id = int(context.args[0])
    except ValueError:
        await update.message.reply_text(
            "❌ Channel ID galat hai!\n"
            "Sahi format: <code>-100XXXXXXXXXX</code>",
            parse_mode='HTML'
        )
        return

    content_type = context.args[1].lower().strip()

    # Valid types check
    valid_types = ['movies', 'adult', 'series', 'anime', 'all']
    if content_type not in valid_types:
        await update.message.reply_text(
            f"❌ Type galat hai: <code>{content_type}</code>\n\n"
            f"✅ Valid types: <code>{', '.join(valid_types)}</code>",
            parse_mode='HTML'
        )
        return

    # Delay (default 3 sec)
    delay = 3
    if len(context.args) > 2:
        try:
            delay = int(context.args[2])
            delay = max(2, min(delay, 30))  # 2 se 30 ke beech
        except ValueError:
            pass

    # --- Database Se Posts Nikalo ---
    conn = get_db_connection()
    if not conn:
        await update.message.reply_text("❌ Database error.")
        return

    cur = conn.cursor()

    if content_type == "all":
        cur.execute("""
            SELECT id, movie_id, caption, media_file_id,
                   media_type, keyboard_data, topic_id, content_type
            FROM channel_posts
            WHERE is_restored = FALSE OR is_restored IS NULL
            ORDER BY posted_at ASC
        """)
    else:
        cur.execute("""
            SELECT id, movie_id, caption, media_file_id,
                   media_type, keyboard_data, topic_id, content_type
            FROM channel_posts
            WHERE (is_restored = FALSE OR is_restored IS NULL)
              AND content_type = %s
            ORDER BY posted_at ASC
        """, (content_type,))

    posts = cur.fetchall()
    cur.close()
    close_db_connection(conn)

    if not posts:
        type_emoji = {
            'movies': '🎬', 'adult': '🔞',
            'series': '📺', 'anime': '🎌', 'all': '📦'
        }
        await update.message.reply_text(
            f"{type_emoji.get(content_type, '📦')} "
            f"<b>{content_type.upper()}</b> type ki koi bhi "
            f"post restore ke liye nahi mili.",
            parse_mode='HTML'
        )
        return

    total = len(posts)
    est_minutes = (total * delay) // 60

    status_msg = await update.message.reply_text(
        f"🔄 <b>Restore Starting...</b>\n\n"
        f"📦 Type: <code>{content_type.upper()}</code>\n"
        f"📊 Total Posts: <code>{total}</code>\n"
        f"⏱ Delay: <code>{delay}</code> seconds\n"
        f"⌛ Est. Time: ~<code>{est_minutes}</code> min\n\n"
        f"<i>Please wait, do not stop the bot...</i>",
        parse_mode='HTML'
    )

    success = 0
    failed  = 0
    skipped = 0

    bot_info = await context.bot.get_me()
    new_bot  = bot_info.username

    for idx, (post_id, movie_id, caption, media_file_id,
              media_type, keyboard_data_raw, topic_id, c_type) in enumerate(posts, 1):
        try:
            # 1. Keyboard Rebuild (Naye bot ke links ke saath)
            new_keyboard = None
            if keyboard_data_raw:
                try:
                    kd = (keyboard_data_raw
                          if isinstance(keyboard_data_raw, dict)
                          else json.loads(keyboard_data_raw))

                    rebuilt_rows = []
                    for row in kd.get("inline_keyboard", []):
                        new_row = []
                        for btn in row:
                            new_url = btn.get("url", "")
                            # Purane bot names replace karo
                            for old_b in [
                                "FlimfyBox_SearchBot",
                                "urmoviebot",
                                "FlimfyBoxBot"
                            ]:
                                if old_b in new_url:
                                    new_url = new_url.replace(old_b, new_bot)
                            new_row.append(
                                InlineKeyboardButton(btn["text"], url=new_url)
                            )
                        rebuilt_rows.append(new_row)

                    if rebuilt_rows:
                        new_keyboard = InlineKeyboardMarkup(rebuilt_rows)
                except Exception as kb_err:
                    logger.warning(f"Keyboard error post {post_id}: {kb_err}")

            # 2. Post Bhejo (auto-detect HTML vs legacy Markdown captions)
            sent = None
            extra = {}
            if topic_id and topic_id != 100:
                extra['message_thread_id'] = topic_id
            caption_str = caption or ""
            restore_parse_mode = (
                'HTML'
                if any(tag in caption_str for tag in ('<blockquote>', '<b>', '<i>', '<code>', '<a '))
                else 'Markdown'
            )

            if media_type == "photo" and media_file_id:
                sent = await safe_send(lambda: context.bot.send_photo(
                    chat_id      = new_channel_id,
                    photo        = media_file_id,
                    caption      = caption_str,
                    parse_mode   = restore_parse_mode,
                    reply_markup = new_keyboard,
                    **extra
                ))
            elif media_type == "video" and media_file_id:
                sent = await safe_send(lambda: context.bot.send_video(
                    chat_id      = new_channel_id,
                    video        = media_file_id,
                    caption      = caption_str,
                    parse_mode   = restore_parse_mode,
                    reply_markup = new_keyboard,
                    **extra
                ))
            elif caption_str:
                sent = await safe_send(lambda: context.bot.send_message(
                    chat_id      = new_channel_id,
                    text         = caption_str,
                    parse_mode   = restore_parse_mode,
                    reply_markup = new_keyboard,
                    **extra
                ))
            else:
                skipped += 1
                continue

            # 3. DB Update
            if sent:
                conn2 = get_db_connection()
                if conn2:
                    try:
                        cur2 = conn2.cursor()
                        cur2.execute("""
                            UPDATE channel_posts
                            SET is_restored  = TRUE,
                                restored_at  = NOW(),
                                channel_id   = %s,
                                message_id   = %s,
                                bot_username = %s
                            WHERE id = %s
                        """, (new_channel_id, sent.message_id, new_bot, post_id))
                        conn2.commit()
                        cur2.close()
                    except Exception as db_e:
                        logger.error(f"DB update error: {db_e}")
                    finally:
                        close_db_connection(conn2)
                success += 1

            # 4. Progress (Har 10 posts pe update)
            if idx % 10 == 0 or idx == total:
                try:
                    await status_msg.edit_text(
                        f"🔄 <b>Restoring {content_type.upper()}...</b>\n\n"
                        f"📊 Progress: <code>{idx}/{total}</code>\n"
                        f"✅ Success:  <code>{success}</code>\n"
                        f"❌ Failed:   <code>{failed}</code>\n"
                        f"⏭ Skipped:  <code>{skipped}</code>",
                        parse_mode='HTML'
                    )
                except Exception:
                    pass

            # 5. Delay (Telegram Flood se bachao)
            await asyncio.sleep(delay)

        except RetryAfter as e:
            wait = e.retry_after + 5
            logger.warning(f"Rate limited! Waiting {wait}s")
            try:
                await status_msg.edit_text(
                    f"⏸ <b>Telegram ne slow kiya!</b>\n"
                    f"Waiting <code>{wait}</code> seconds...\n"
                    f"Progress: <code>{idx}/{total}</code>",
                    parse_mode='HTML'
                )
            except Exception:
                pass
            await asyncio.sleep(wait)

        except telegram.error.Forbidden:
            await status_msg.edit_text(
                f"❌ <b>Bot ko channel mein admin access nahi!</b>\n\n"
                f"Steps:\n"
                f"1. Channel open karo\n"
                f"2. Bot ko Admin banao\n"
                f"3. Dobara /restore karo"
            )
            return

        except Exception as e:
            failed += 1
            logger.error(f"Restore failed post {post_id}: {e}")
            await asyncio.sleep(1)

    # Final Report
    type_emoji = {
        'movies': '🎬', 'adult': '🔞',
        'series': '📺', 'anime': '🎌', 'all': '📦'
    }
    await status_msg.edit_text(
        f"🎉 <b>Restore Complete!</b>\n\n"
        f"{type_emoji.get(content_type,'📦')} Type: "
        f"<code>{content_type.upper()}</code>\n"
        f"📦 Total:   <code>{total}</code>\n"
        f"✅ Success: <code>{success}</code>\n"
        f"❌ Failed:  <code>{failed}</code>\n"
        f"⏭ Skipped: <code>{skipped}</code>\n\n"
        f"📢 New Channel: <code>{new_channel_id}</code>\n"
        f"🤖 Bot: @{new_bot}",
        parse_mode='HTML'
    )

async def admin_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Show admin commands help"""
    if update.effective_user.id not in ADMIN_IDS:
        await update.message.reply_text("⛔ Admin only command.")
        return

    help_text = """
👑 **Admin Commands Guide**

**Media Notifications:**
• `/notifyuserwithmedia @user [msg]` - Reply to media + send to user
• `/qnotify <@user|MovieTitle>` - Quick notify (reply to media)
• `/forwardto @user` - Forward channel message (reply to msg)
• `/broadcastmedia [msg]` - Broadcast media to all (reply to media)

**Text Notifications:**
• `/notifyuser @user <msg>` - Send text message
• `/broadcast <msg>` - Text broadcast to all
• `/schedulenotify <min> @user <msg>` - Schedule notification

**User Management:**
• `/userinfo @username` - Get user stats
• `/listusers [page]` - List all users

**Movie Management:**
• `/addmovie <Title> <URL|FileID>` - Add movie
• `/bulkadd` - Bulk add movies (multi-line)
• `/addalias <Title> <alias>` - Add alias
• `/aliasbulk` - Bulk add aliases (multi-line)
• `/aliases <MovieTitle>` - List aliases
• `/notify <MovieTitle>` - Auto-notify requesters

**Stats & Help:**
• `/stats` - Bot statistics
• `/adminhelp` - This help message
"""

    await update.message.reply_text(help_text, parse_mode='Markdown')

# ==================== ERROR HANDLER ====================
async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    """Log errors and handle them gracefully"""
    logger.error(f"Exception while handling an update: {context.error}", exc_info=context.error)

    if isinstance(update, Update) and update.effective_message:
        try:
            if update.callback_query:
                await update.callback_query.answer(
                    "Something went wrong while opening this option. Please try again.",
                    show_alert=True
                )
                return

            # ✅ IMPROVED: Only send ReplyKeyboardMarkup in Private Chats to prevent Channel crashes
            is_private = update.effective_chat and update.effective_chat.type == "private"
            keyboard_markup = get_main_keyboard() if is_private else None

            error_msg = str(context.error)
            if "too many values to unpack" in error_msg:
                await update.effective_message.reply_text(
                    "❌ Error: Data format issue. Please try again.",
                    reply_markup=keyboard_markup
                )
            elif "unpacking" in error_msg:
                await update.effective_message.reply_text(
                    "❌ Error: Could not process your request. Please try again.",
                    reply_markup=keyboard_markup
                )
            else:
                error_message = await update.effective_message.reply_text(
                    "Sorry, something went wrong. Please try again later.",
                    reply_markup=keyboard_markup
                )
                if is_private:
                    track_user_message_for_deletion(
                        context,
                        update.effective_chat.id,
                        error_message
                    )
        except Exception as e:
            logger.error(f"Failed to send error message to user: {e}")

# ==================== FLASK APP (Premium Edition) ====================

from flask import Flask, jsonify, request, send_file
from flask_cors import CORS
import os
import logging
import json
import psycopg2
from datetime import datetime
import requests
from urllib.parse import quote
import random
import re
import secrets

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create Flask app
flask_app = Flask(__name__)
_web_app_origin = urlunparse(urlparse(WEB_APP_URL)._replace(path='', params='', query='', fragment=''))
_cors_origins = [
    origin.strip().rstrip('/')
    for origin in os.environ.get(
        'CORS_ALLOWED_ORIGINS',
        f'{_web_app_origin},http://localhost:3000,http://127.0.0.1:3000'
    ).split(',')
    if origin.strip()
]
CORS(flask_app, resources={r"/*": {"origins": _cors_origins}})

# ==================== DATABASE HELPERS (use existing functions) ====================
# Make sure these functions are already defined in your main code:
# get_db_connection(), close_db_connection(), store_user_request()
# We'll assume they are available.

from webapp_routes import register_webapp_routes

register_webapp_routes(
    flask_app,
    api_movies_cache=api_movies_cache,
    search_cache=search_cache,
    get_db_connection=get_web_db_connection,
    close_db_connection=close_db_connection,
    store_user_request=store_user_request,
    TMDB_API_KEY=TMDB_API_KEY,
    logger=logger
)

# Guaranteed dependency-free health endpoint. Register it only if the imported
# webapp route module has not already provided one.
def _miniapp_healthz():
    return jsonify({'status': 'ok', 'service': 'flimfybox-mini-app',
                    'revision': os.environ.get('RENDER_GIT_COMMIT', 'local')}), 200


def _miniapp_readyz():
    if _shutdown_requested.is_set() or not _startup_complete.is_set():
        return jsonify({'status': 'not_ready', 'service': 'flimfybox-mini-app'}), 503
    return jsonify({'status': 'ready', 'service': 'flimfybox-mini-app'}), 200

if not any(rule.rule == '/healthz' for rule in flask_app.url_map.iter_rules()):
    flask_app.add_url_rule(
        '/healthz', 'miniapp_healthz', _miniapp_healthz, methods=['GET', 'HEAD']
    )
if not any(rule.rule == '/readyz' for rule in flask_app.url_map.iter_rules()):
    flask_app.add_url_rule(
        '/readyz', 'miniapp_readyz', _miniapp_readyz, methods=['GET', 'HEAD']
    )

# ==================== RUN FLASK ====================

def run_flask():
    """Run and supervise the Mini App HTTP server without stopping Telegram polling."""
    port = int(os.environ.get('PORT', '10000'))
    restart_delay = max(3, int(os.environ.get('MINIAPP_RESTART_DELAY', '5')))

    while not _shutdown_requested.is_set():
        server_started = False
        try:
            try:
                from waitress import serve
                logger.info("🌐 Mini App HTTP server listening via Waitress on 0.0.0.0:%s", port)
                server_started = True
                serve(flask_app, host='0.0.0.0', port=port, threads=8)
            except ImportError:
                # Keep the service reachable if a deployment omitted waitress.
                logger.warning("⚠️ waitress unavailable; using Flask threaded fallback")
                server_started = True
                flask_app.run(
                    host='0.0.0.0',
                    port=port,
                    debug=False,
                    threaded=True,
                    use_reloader=False
                )

            # A serving function returning means the web server stopped without
            # taking down the Telegram bot. Restart it after a short backoff.
            logger.error("❌ Mini App HTTP server returned unexpectedly")
        except Exception:
            logger.exception("❌ Mini App HTTP server failed")

        if _shutdown_requested.is_set():
            break
        state = 'after start' if server_started else 'before start'
        logger.warning(
            "🔁 Mini App server supervisor restarting %s in %s seconds",
            state,
            restart_delay
        )
        time.sleep(restart_delay)
    logger.info("🛑 Mini App HTTP server supervisor stopped")


# Uncomment the following lines only if you want to run Flask standalone (not recommended inside main)
# if __name__ == '__main__':
#     run_flask()

# ==================== BATCH UPLOAD HANDLERS (OLD - TO BE REMOVED) ====================

# Note: Purane batch functions ko replace kar diya gaya hai naye multi-channel batch functions se
# Isliye ye functions delete kar diye gaye hain aur unki jagah naye functions upar add kiye gaye hain.

# ==================== NEW REQUEST SYSTEM (CONFIRMATION FLOW) ====================

async def start_request_flow(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 1: User clicks 'Request This Movie' -> Show Short & Stylish Guidelines"""
    query = update.callback_query
    await query.answer()

    # Failed search results can open the request confirmation directly in chat.
    # The regular `request_` entry point remains unchanged and still asks for a name.
    if query.data.startswith("request_prefill_"):
        movie_title = unquote(query.data[len("request_prefill_"):]).strip()
        if movie_title:
            context.user_data['temp_request_name'] = movie_title
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ Yes, Confirm", callback_data="confirm_yes"),
                InlineKeyboardButton("❌ No, Cancel", callback_data="confirm_no")
            ]])
            await query.edit_message_text(
                f"🔔 <b>Confirmation Required</b>\n\n"
                f"क्या आप <b>'{movie_title}'</b> को रिक्वेस्ट करना चाहते हैं?",
                reply_markup=keyboard,
                parse_mode='HTML'
            )
            return CONFIRMATION
    
    # --- NEW STYLISH & SHORT TEXT ---
    request_instruction_text = (
        "📝 𝗥𝗲𝗾𝘂𝗲𝘀𝘁 𝗥𝘂𝗹𝗲𝘀..!!\n\n"
        "बस मूवी/सीरीज़ का <b>असली नाम</b> लिखें।✔️\n\n"
        "फ़ालतू शब्द (Download, HD, Please) न लिखें।♻️\n\n"
        "<b><a href='https://www.google.com/'>𝗚𝗼𝗼𝗴𝗹𝗲</a></b> से सही स्पेलिंग चेक कर लें। ☜\n\n"
        "✐ᝰ𝗘𝘅𝗮𝗺𝗽𝗹𝗲\n\n"
        "सही है.!‼️    \n"
        "─────────────────────\n"
        "Animal ✔️ | Animal Movie Download ❌\n"
        "─────────────────────\n"
        "Mirzapur S03 ✔️ | Mirzapur New Season ❌\n"
        "─────────────────────\n\n"
        "👇 <b>अब नीचे मूवी का नाम भेजें:</b>"
    )
    
    # Message Edit karein
    await query.edit_message_text(
        text=request_instruction_text,
        parse_mode='HTML',
        disable_web_page_preview=True
    )
    
    # Is instruction message ko bhi delete list me daal dein (2 min baad)
    track_message_for_deletion(context, update.effective_chat.id, query.message.message_id, USER_TEXT_DELETE_SECONDS)
    
    # State change -> Ab Bot sirf Name ka wait karega
    return WAITING_FOR_NAME

async def handle_request_name_input(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 2: User sends name -> Bot asks for Confirmation (Not saved yet)"""
    user_name_input = update.message.text.strip()
    chat_id = update.effective_chat.id
    
    # User ka message delete karne ke liye (Clean Chat)
    track_message_for_deletion(context, chat_id, update.message.message_id, USER_TEXT_DELETE_SECONDS)

    # ✅ FIXED: Safety Check - Agar user ne koi Menu Button daba diya
    MENU_BUTTONS = ['🔍 Search Movies', '📂 Browse by Genre', '🙋 Request Movie', '📊 My Stats', '❓ Help']

    if user_name_input.startswith('/') or user_name_input in MENU_BUTTONS:
        msg = await update.message.reply_text("❌ **Request Process Cancelled.**")
        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        # Us button ka original function chala do
        await main_menu_or_search(update, context)
        return ConversationHandler.END

    # Name ko temporary memory me rakho
    context.user_data['temp_request_name'] = user_name_input
    
    # Confirmation Keyboard (Yes/No)
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Yes, Confirm", callback_data="confirm_yes"),
            InlineKeyboardButton("❌ No, Cancel", callback_data="confirm_no")
        ]
    ])
    
    msg = await update.message.reply_text(
        f"🔔 <b>Confirmation Required</b>\n\n"
        f"क्या आप <b>'{user_name_input}'</b> को रिक्वेस्ट करना चाहते हैं?\n\n"
        f"नाम सही है तो <b>Yes</b> दबाएं, नहीं तो <b>No</b> दबाकर दोबारा कोशिश करें।",
        reply_markup=keyboard,
        parse_mode='HTML'
    )
    
    # ⚡ Ye Confirmation message 60 seconds me delete ho jayega
    track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
    
    return CONFIRMATION

async def handle_confirmation_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Step 3: Handle Yes/No buttons"""
    query = update.callback_query
    await query.answer()
    chat_id = update.effective_chat.id
    
    choice = query.data
    user = query.from_user
    
    if choice == "confirm_no":
        await query.edit_message_text("❌ Request Cancelled. आप दोबारा सर्च या रिक्वेस्ट कर सकते हैं।")
        # Cancel message auto delete in 10 seconds
        track_message_for_deletion(context, chat_id, query.message.message_id, USER_TEXT_DELETE_SECONDS)
        context.user_data.pop('temp_request_name', None)
        return ConversationHandler.END
        
    elif choice == "confirm_yes":
        movie_title = context.user_data.get('temp_request_name')
        
        # --- FINAL SAVE TO DATABASE ---
        stored = await run_async(store_user_request,
            user.id,
            user.username,
            user.first_name,
            movie_title,
            query.message.chat.id if query.message.chat.type != "private" else None,
            query.message.message_id
        )
        
        if stored:
            # Notify Admin
            group_info = query.message.chat.title if query.message.chat.type != "private" else None
            await send_admin_notification(
                context, user, movie_title, group_info, request_id=stored
            )
            
            success_text = f"""
✅ <b>Request Sent to Admin!</b>

🎬 Movie: <b>{movie_title}</b>

📝 आपकी रिक्वेस्ट 𝑶𝒘𝒏𝒆𝒓 <b>@Ownermahi</b> / <b>@Ownermahi</b> को मिली गई है।
⏳ जैसे ही मूवी उपलब्ध होगी, वो खुद आपको यहाँ सूचित (Notify) कर देंगे।

<i>हमसे जुड़े रहने के लिए धन्यवाद! 🙏</i>
            """
            await query.edit_message_text(success_text, parse_mode='HTML')
        else:
            await query.edit_message_text("❌ Error: Request save नहीं हो पाई। शायद यह पहले से पेंडिंग है।")
            
        # ⚡ Success Message Auto Delete (60 Seconds)
        track_message_for_deletion(context, chat_id, query.message.message_id, USER_TEXT_DELETE_SECONDS)
            
        context.user_data.pop('temp_request_name', None)
        return ConversationHandler.END

async def timeout_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """2 Minute Timeout Handler"""
    if update.effective_message:
        msg = await update.effective_message.reply_text("⏳ <b>Session Expired:</b> रिक्वेस्ट का समय समाप्त हो गया।", parse_mode='HTML')
        track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)
    return ConversationHandler.END


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if not message:
        return
    keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton('🌐 Browse catalogue', web_app=WebAppInfo(url=WEB_APP_URL))],
    ])
    response = await message.reply_text(
        build_premium_help_message(),
        parse_mode='HTML',
        reply_markup=keyboard,
        disable_web_page_preview=True,
    )
    if update.effective_chat and update.effective_chat.type == 'private':
        track_user_message_for_deletion(context, update.effective_chat.id, response)


async def search_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = ' '.join(str(part) for part in (context.args or [])).strip()
    message = update.effective_message
    if not query:
        if message:
            await message.reply_text(
                "Send a title after the command, for example <code>/search Reacher</code>.\n"
                "You can also type the title directly in chat.",
                parse_mode='HTML',
                disable_web_page_preview=True,
            )
        return
    await main_menu_or_search(update, context, search_query=query)

async def main_menu_or_search(update: Update, context: ContextTypes.DEFAULT_TYPE, search_query: str = None):
    # 👇 SABSE PEHLE SAFEGUARD LAGAYEIN: Ignore channel posts or anonymous updates
    if not update.effective_user:
        return

    if SEARCH_TIMING_ENABLED:
        logger.info(
            'search_timing update_id=%s stage=update_received',
            getattr(update, 'update_id', None) or '-',
        )
        
    user_id = update.effective_user.id
    chat_id = update.effective_chat.id
    pre_search_query = str(search_query).strip() if search_query is not None else (
        update.message.text.strip()
        if update.message and update.message.text
        else ""
    )
    is_menu_query = pre_search_query in {
        '🔍 Search Movies', '📊 My Stats', '❓ Help', '🙋 Request Movie'
    }
    progress_message = None
    if pre_search_query and not is_menu_query:
        progress_message = await send_search_progress(
            update, context, pre_search_query
        )
        if progress_message:
            context.user_data['_search_progress_message'] = progress_message

    # 👇 VIP Payment UTR Check 👇 (Ab yeh safe hai kyunki channel filter ho chuka hai)
    if context.user_data and context.user_data.get('payment_step') == 'utr':
        await payment_utr_handler(update, context)
        return
        
    # === 1. FSub Check (Only in Private Chat) ===
    if update.effective_chat.type == "private":
        fsub_start = time.perf_counter() if SEARCH_TIMING_ENABLED else None
        check = await is_user_member(context, user_id)
        if fsub_start is not None:
            logger.info(
                "search_timing update_id=%s stage=fsub_check duration_ms=%d",
                getattr(update, 'update_id', None) or '-',
                int((time.perf_counter() - fsub_start) * 1000),
            )
        if not check['is_member']:
            if update.message and update.message.text:
                context.user_data['pending_search_query'] = pre_search_query

            msg = await update.message.reply_text(
                get_join_message(check['channel'], check['group']),
                reply_markup=get_join_keyboard(),
                parse_mode='Markdown'
            )
            track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
            await remove_search_progress(progress_message)
            context.user_data.pop('_search_progress_message', None)
            return
    # ============================================

    if not update.message or not update.message.text:
        return

    query_text = pre_search_query
    
    # === 2. Menu Button Logic ===
    if query_text == '🔍 Search Movies':
        msg = await update.message.reply_text("Great! Just type the name of the movie you want to search for.")
        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        return

    elif query_text == '🙋 Request Movie':
        web_app_url = WEB_APP_URL
        keyboard = InlineKeyboardMarkup([
            [InlineKeyboardButton("🌐 Open Request Portal", web_app=WebAppInfo(url=web_app_url))]
        ])
        msg = await update.message.reply_text(
            "👇 **स्मार्ट रिक्वेस्ट पोर्टल:**\n\nयहाँ मूवी का नाम सर्च करें। अगर स्पेलिंग गलत हुई, तो हमारा AI उसे सही कर देगा और आप सीधा रिक्वेस्ट भेज पाएंगे!", 
            reply_markup=keyboard, 
            parse_mode='Markdown'
        )
        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        return

    elif query_text == '📊 My Stats':
        stats = await run_interactive(_get_user_request_stats, user_id)
        if stats is None:
            stats_text = "📊 Stats are temporarily unavailable. Please try again."
        else:
            requested, fulfilled = stats
            stats_text = (
                f"📊 **Your Stats**\n\n📝 Total Requests: {requested}"
                f"\n✅ Fulfilled: {fulfilled}"
            )
        stats_msg = await update.message.reply_text(stats_text, parse_mode='Markdown')
        track_message_for_deletion(
            context, chat_id, stats_msg.message_id, USER_TEXT_DELETE_SECONDS
        )
        return

    elif query_text == '❓ Help':
        help_text = (
            "🤖 **How to use:**\n\n"
            "1. **Search:** Just type any movie name (e.g., 'Avengers').\n"
            "2. **Request:** If not found, use the Request button.\n"
            "3. **Download:** Click the buttons provided."
        )
        msg = await update.message.reply_text(help_text, parse_mode='Markdown')
        track_message_for_deletion(context, chat_id, msg.message_id, USER_TEXT_DELETE_SECONDS)
        return

    # === 3. If no button matched, Search for the Movie ===
    await search_movies(update, context, query_text=query_text)

# 👇👇👇 IS FUNCTION KO REPLACE KARO (Line ~1665) 👇👇👇

def _claim_global_chat_relay_messages(limit=10):
    """Claim queued Mini App messages so a slow Telegram call never blocks HTTP."""
    conn = get_background_db_connection()
    if not conn:
        return []
    try:
        cur = conn.cursor()
        cur.execute("""
            UPDATE global_chat_relay_outbox
            SET status = 'retry', locked_at = NULL, next_attempt_at = CURRENT_TIMESTAMP,
                updated_at = CURRENT_TIMESTAMP
            WHERE status = 'processing'
              AND locked_at < CURRENT_TIMESTAMP - INTERVAL '2 minutes'
        """)
        cur.execute("""
            WITH picked AS (
                SELECT message_id
                FROM global_chat_relay_outbox
                WHERE status IN ('pending', 'retry')
                  AND next_attempt_at <= CURRENT_TIMESTAMP
                ORDER BY message_id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
            )
            UPDATE global_chat_relay_outbox AS outbox
            SET status = 'processing', attempts = outbox.attempts + 1,
                locked_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
            FROM picked
            WHERE outbox.message_id = picked.message_id
            RETURNING outbox.message_id, outbox.attempts
        """, (limit,))
        claimed = cur.fetchall()
        if not claimed:
            conn.commit()
            cur.close()
            return []
        ids = [row[0] for row in claimed]
        attempts_by_id = {row[0]: row[1] for row in claimed}
        cur.execute("""
            SELECT message.id, message.username, message.first_name, message.message
            FROM global_chat_messages AS message
            WHERE message.id = ANY(%s)
            ORDER BY message.id
        """, (ids,))
        rows = [
            (row[0], attempts_by_id[row[0]], row[1] or '', row[2] or '', row[3])
            for row in cur.fetchall()
        ]
        conn.commit()
        cur.close()
        return rows
    except Exception:
        conn.rollback()
        logger.exception('Could not claim Global Chat relay messages')
        return []
    finally:
        close_db_connection(conn)


def _finish_global_chat_relay_message(message_id, telegram_message_id):
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError('Database connection unavailable while completing chat relay')
    try:
        cur = conn.cursor()
        cur.execute("""
            UPDATE global_chat_messages
            SET telegram_chat_id = %s, telegram_message_id = %s
            WHERE id = %s
        """, (GLOBAL_CHAT_GROUP_ID, telegram_message_id, message_id))
        cur.execute("""
            UPDATE global_chat_relay_outbox
            SET status = 'sent', locked_at = NULL, last_error = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE message_id = %s
        """, (message_id,))
        conn.commit()
        cur.close()
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


def _retry_global_chat_relay_message(message_id, attempts, error, delay_seconds=2, permanent=False):
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError('Database connection unavailable while rescheduling chat relay')
    try:
        cur = conn.cursor()
        error_text = str(error or 'Telegram delivery failed')[:1000]
        should_fail = permanent or attempts >= 12
        cur.execute("""
            UPDATE global_chat_relay_outbox
            SET status = %s,
                next_attempt_at = CURRENT_TIMESTAMP + make_interval(secs => %s),
                locked_at = NULL, last_error = %s, updated_at = CURRENT_TIMESTAMP
            WHERE message_id = %s
        """, ('failed' if should_fail else 'retry', max(1, int(delay_seconds)), error_text, message_id))
        conn.commit()
        cur.close()
        if should_fail:
            logger.error('Global Chat relay permanently failed for message %s: %s', message_id, error_text)
        else:
            logger.warning('Global Chat relay will retry message %s: %s', message_id, error_text)
    except Exception:
        conn.rollback()
        raise
    finally:
        close_db_connection(conn)


async def global_chat_relay_worker(application):
    """Reliably copy Mini App messages into the configured Telegram group."""
    if not GLOBAL_CHAT_GROUP_ID:
        logger.error('Global Chat relay worker stopped because its group ID is missing.')
        return
    logger.info('Global Chat relay worker started for group %s', GLOBAL_CHAT_GROUP_ID)
    loop = asyncio.get_running_loop()
    last_send_attempt = 0.0
    while not _shutdown_requested.is_set():
        try:
            messages = await run_async(_claim_global_chat_relay_messages, 10)
            if not messages:
                await asyncio.sleep(2)
                continue
            for message_id, attempts, username, first_name, body in messages:
                delay = 3.1 - (loop.time() - last_send_attempt)
                if delay > 0:
                    await asyncio.sleep(delay)
                last_send_attempt = loop.time()
                display_name = re.sub(r'\s+', ' ', first_name or username or 'Community member').strip()[:64]
                if username and first_name:
                    display_name = f'{display_name} (@{username[:32]})'
                try:
                    sent = await application.bot.send_message(
                        chat_id=GLOBAL_CHAT_GROUP_ID,
                        text=f'{display_name}: {body}',
                        read_timeout=15,
                        write_timeout=15,
                        connect_timeout=10,
                        pool_timeout=10,
                    )
                    await run_async(
                        _finish_global_chat_relay_message, message_id, sent.message_id
                    )
                except RetryAfter as error:
                    wait_time = error.retry_after
                    if hasattr(wait_time, 'total_seconds'):
                        wait_time = wait_time.total_seconds()
                    await run_async(
                        _retry_global_chat_relay_message,
                        message_id, attempts, error, max(2, int(wait_time) + 1), False,
                    )
                except TelegramError as error:
                    delay = min(300, 2 ** min(attempts, 8))
                    await run_async(
                        _retry_global_chat_relay_message,
                        message_id, attempts, error, delay, False,
                    )
                except Exception as error:
                    delay = min(300, 2 ** min(attempts, 8))
                    await run_async(
                        _retry_global_chat_relay_message,
                        message_id, attempts, error, delay, False,
                    )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception('Global Chat relay worker loop failed')
            await asyncio.sleep(2)


async def global_chat_group_listener(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Save messages sent directly in the linked Telegram group to the shared chat."""
    message = update.effective_message
    chat = update.effective_chat
    if (
        not message or not chat or chat.id != GLOBAL_CHAT_GROUP_ID
        or context.bot.token != GLOBAL_CHAT_RELAY_BOT_TOKEN
    ):
        return
    text = (message.text or '').strip()
    if not text or len(text) > 4096:
        return
    sender = update.effective_user
    sender_chat = message.sender_chat
    if sender:
        if sender.is_bot and sender.id == context.bot.id:
            return
        user_id = sender.id
        username = sender.username or ''
        first_name = sender.first_name or ('Bot' if sender.is_bot else 'Telegram member')
    elif sender_chat:
        user_id = -abs(sender_chat.id)
        username = sender_chat.username or ''
        first_name = sender_chat.title or 'Telegram chat'
    else:
        return

    def save_telegram_message():
        conn = get_background_db_connection()
        if not conn:
            raise RuntimeError('Database connection unavailable for Telegram chat message')
        try:
            cur = conn.cursor()
            cur.execute("""
                INSERT INTO miniapp_users (user_id, username, first_name, last_seen)
                VALUES (%s, %s, %s, CURRENT_TIMESTAMP)
                ON CONFLICT (user_id) DO UPDATE SET
                    username = EXCLUDED.username,
                    first_name = EXCLUDED.first_name,
                    last_seen = CURRENT_TIMESTAMP
            """, (user_id, username, first_name))
            cur.execute("""
                INSERT INTO global_chat_messages
                    (user_id, username, first_name, message, source,
                     telegram_chat_id, telegram_message_id)
                VALUES (%s, %s, %s, %s, 'telegram', %s, %s)
                ON CONFLICT (telegram_chat_id, telegram_message_id) DO NOTHING
            """, (user_id, username, first_name, text, chat.id, message.message_id))
            conn.commit()
            cur.close()
        except Exception:
            conn.rollback()
            raise
        finally:
            close_db_connection(conn)

    for attempt in range(3):
        try:
            await run_async(save_telegram_message)
            return
        except Exception:
            if attempt == 2:
                logger.exception(
                    'Could not sync Telegram Global Chat message %s from group %s after retries',
                    message.message_id, chat.id,
                )
            else:
                await asyncio.sleep(0.5 * (attempt + 1))

async def handle_group_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Handle messages in groups using FAST SQL Search.
    Agar movie database me hai to reply karega, nahi to chup rahega.
    """
    if update.effective_chat and update.effective_chat.id == GLOBAL_CHAT_GROUP_ID:
        return
    if not update.message or not update.message.text:
        return
    
    text = update.message.text.strip()
    
    # 1. Commands ignore karo
    if text.startswith('/'):
        return
    
    # 2. Bahut chote words ignore karo
    if len(text) < 2:
        return

    # 3. 🚀 FAST SEARCH CALL (Indexed SQL + alias lookup, no cache poisoning on DB error)
    movies, _db_error = await run_interactive(
        search_movies_catalog, text, limit=100, include_fuzzy=False
    )
    schedule_recommendation_event(
        user_id=update.effective_user.id if update.effective_user else None,
        event_type='group_search',
        source='group',
        metadata={'query': text[:200], 'chat_id': update.effective_chat.id},
    )

    if not movies:
        # 🤫 Agar movie nahi mili, to YAHIN RUK JAO.
        # Bot kuch reply nahi karega, group me shanti rahegi.
        return

    # 4. Results mil gaye, ab show karo
    chosen_movie = _select_single_search_result(text, movies)
    
    if chosen_movie:
        movie_id, title, url, file_id = chosen_movie[:4]
        schedule_recommendation_event(
            user_id=update.effective_user.id if update.effective_user else None,
            event_type='group_selection',
            source='group',
            movie_id=movie_id,
            metadata={'query': text[:200], 'title': title, 'chat_id': update.effective_chat.id},
        )
        # Exact match par qualities menu dikhao
        await process_movie_exact_match(update, context, movie_id, title)
        return

    context.user_data['search_results'] = movies
    context.user_data['search_query'] = text

    # 🔒 Group me user_id pass karo taaki sirf requester hi buttons click kar sake
    requester_id = update.effective_user.id
    keyboard = create_movie_selection_keyboard(movies, page=0, requester_id=requester_id)
    
    # Reply to user with premium header
    if len(movies) >= 100:
        result_summary = (
            f"✦ Showing the first <b>100</b> matches for '<b>{html_escape(text)}</b>'. "
            "Add more words to narrow your search."
        )
    else:
        result_summary = f"✦ Found <b>{len(movies)}</b> results for '<b>{html_escape(text)}</b>'"
    msg = await update.message.reply_text(
        f"<b>━━━━━━ 🎬 𝗦𝗲𝗮𝗿𝗰𝗵 𝗥𝗲𝘀𝘂𝗹𝘁𝘀 ━━━━━━</b>\n\n"
        f"{result_summary}\n\n"
        f"👇 <b>𝗦𝗲𝗹𝗲𝗰𝘁 𝗺𝗼𝘃𝗶𝗲:</b>",
        reply_markup=keyboard,
        parse_mode='HTML'
    )
    
    # Auto-delete (Optional - 2 min)
    track_message_for_deletion(context, update.effective_chat.id, msg.message_id, USER_TEXT_DELETE_SECONDS)

async def group_member_welcome(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Welcome new human members with a clickable display-name mention."""
    if not update.message or not update.message.new_chat_members:
        return
    if update.effective_chat.type not in ("group", "supergroup"):
        return

    for member in update.message.new_chat_members:
        if member.is_bot:
            continue

        first_name = html_escape((member.first_name or "there").strip())
        identity = f"<a href='tg://user?id={member.id}'>{first_name}</a>"
        group_name = html_escape(
            (update.effective_chat.title or "this group").strip()
        )
        app_button = InlineKeyboardMarkup([
            # Telegram Web App buttons are not valid in group chats. A normal
            # HTTPS URL opens the same Mini App safely from a group welcome.
            [InlineKeyboardButton("🎬 Open FlimfyBox", url=WEB_APP_URL)]
        ])
        welcome_text = (
            f"<b>Hey ♥️ {identity}, Welcome to {group_name}...</b>"
        )
        msg = await update.message.reply_text(
            welcome_text,
            parse_mode="HTML",
            reply_markup=app_button
        )
        track_user_message_for_deletion(context, update.effective_chat.id, msg)

async def web_app_data_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Mini App se aane wali movie ID ko receive karega aur movie bhejega"""
    if update.effective_message.web_app_data:
        received_data = update.effective_message.web_app_data.data
        chat_id = update.effective_chat.id
        
        if received_data.startswith("movie_"):
            movie_id = int(received_data.split("_")[1])
            
            # Loading message dikhayein
            status_msg = await context.bot.send_message(chat_id=chat_id, text="⏳ <b>Fetching your movie from Web App...</b>", parse_mode='HTML')
            
            # Movie bhejne wala purana function call karein
            await deliver_movie_on_start(update, context, movie_id)
            
            try:
                await status_msg.delete()
            except:
                pass

async def upcoming_reminder_worker(app: Application):
    """Process release and local-availability notifications independently."""
    try:
        bot_info = await app.bot.get_me()
        logger.info(f"📣 Upcoming reminder worker started for @{bot_info.username}")
    except Exception as exc:
        logger.error(f"Upcoming reminder worker startup failed: {exc}")
        return

    while True:
        try:
            # Every DB call completes and releases its pooled connection before
            # Telegram I/O or sleep. No synchronous SQL runs on the bot loop.
            rows = await run_async(_get_pending_upcoming_notifications)
            for notification_id, user_id, tmdb_id, title, release_date, release_requested, availability_requested, local_available in rows:
                try:
                    today = datetime.utcnow().date()
                    if release_requested and release_date and release_date <= today:
                        await safe_send(lambda: app.bot.send_message(
                            chat_id=int(user_id),
                            text=(
                                f"🔔 <b>{html_escape(title or 'This title')}</b> is now released!\n\n"
                                f"You can now rate this title.\n"
                                f"Download will be available separately."
                            ),
                            parse_mode='HTML'
                        ))
                        await run_async(_mark_upcoming_notification, notification_id, 'release')
                    if availability_requested and local_available:
                        await safe_send(lambda: app.bot.send_message(
                            chat_id=int(user_id),
                            text=(
                                f"📥 <b>{html_escape(title or 'This title')}</b> is now available for download!\n\n"
                                f"The download is now ready on FlimfyBox."
                            ),
                            parse_mode='HTML'
                        ))
                        await run_async(_mark_upcoming_notification, notification_id, 'availability')
                except Exception as exc:
                    logger.warning('Upcoming reminder processing failed for user_id=%s: %s', user_id, exc)
                await asyncio.sleep(0.2)

            watchlist_rows = await run_async(_claim_pending_watchlist_availability_notifications)
            for user_id, movie_id, title in watchlist_rows:
                try:
                    sent_message = await safe_send(lambda: app.bot.send_message(
                        chat_id=int(user_id),
                        text=(
                            f"📥 <b>{html_escape(title or 'This title')}</b> is now available on FlimfyBox!\n\n"
                            "You saved it to My List, so here is your update."
                        ),
                        parse_mode='HTML'
                    ))
                    if sent_message is None:
                        raise RuntimeError('Telegram did not confirm delivery')
                    await run_async(_mark_watchlist_availability_notified, user_id, movie_id)
                except Exception as exc:
                    logger.warning(
                        'My List availability notification failed for user_id=%s movie_id=%s: %s',
                        user_id, movie_id, exc
                    )
                    try:
                        await run_async(_retry_watchlist_availability_notification, user_id, movie_id, str(exc))
                    except Exception:
                        logger.exception(
                            'Could not schedule My List notification retry for user_id=%s movie_id=%s',
                            user_id, movie_id
                        )
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception('Upcoming reminder worker error: %s', exc)
        await asyncio.sleep(45)


def _get_pending_upcoming_notifications():
    conn = get_background_db_connection()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute("""
                SELECT id, user_id, tmdb_id, movie_title, release_date,
                       (release_notification_requested AND release_notified_at IS NULL),
                       (availability_notification_requested AND availability_notified_at IS NULL)
                FROM upcoming_notifications
                WHERE (release_notification_requested AND release_notified_at IS NULL
                       AND release_date <= CURRENT_DATE)
                   OR (availability_notification_requested AND availability_notified_at IS NULL)
                ORDER BY created_at ASC LIMIT 50
            """)
            rows = cur.fetchall()
            resolved = []
            for row in rows:
                normalized_id = str(row[2]).replace('tmdb_', '').strip()
                if not normalized_id.isdigit():
                    continue
                local_available = False
                if row[6]:
                    cur.execute("""
                        SELECT EXISTS(
                            SELECT 1 FROM movies m
                            LEFT JOIN movie_files mf ON mf.movie_id = m.id
                            WHERE (m.tmdb_id = %s OR (
                                m.tmdb_id IS NULL
                                AND REGEXP_REPLACE(LOWER(m.title), '[^a-z0-9]', '', 'g')
                                    = REGEXP_REPLACE(LOWER(%s), '[^a-z0-9]', '', 'g')
                            )) AND (
                                NULLIF(m.url, '') IS NOT NULL OR NULLIF(m.file_id, '') IS NOT NULL
                                OR NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL
                            )
                        )
                    """, (int(normalized_id), row[3]))
                    local_available = bool(cur.fetchone()[0])
                resolved.append(tuple(row) + (local_available,))
            return resolved
    finally:
        close_db_connection(conn)


def _mark_upcoming_notification(notification_id, stage):
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError('Notification state could not be saved')
    try:
        with conn.cursor() as cur:
            if stage == 'release':
                cur.execute("""
                    UPDATE upcoming_notifications
                    SET release_notified_at = CURRENT_TIMESTAMP,
                        notified_at = COALESCE(notified_at, CURRENT_TIMESTAMP)
                    WHERE id = %s AND release_notified_at IS NULL
                """, (notification_id,))
            elif stage == 'availability':
                cur.execute("""
                    UPDATE upcoming_notifications
                    SET availability_notified_at = CURRENT_TIMESTAMP
                    WHERE id = %s AND availability_notified_at IS NULL
                """, (notification_id,))
            else:
                raise ValueError('Unknown notification stage')
        conn.commit()
    finally:
        close_db_connection(conn)


def _claim_pending_watchlist_availability_notifications():
    """Lease available, opted-in My List entries so only one worker sends each alert."""
    conn = get_background_db_connection()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute("""
                WITH candidates AS (
                    SELECT w.user_id, w.movie_id
                    FROM user_watchlist w
                    JOIN movies m ON m.id = w.movie_id
                    WHERE w.availability_notification_requested
                      AND w.availability_notified_at IS NULL
                      AND w.availability_notification_next_attempt_at <= CURRENT_TIMESTAMP
                      AND (w.availability_notification_lease_until IS NULL
                           OR w.availability_notification_lease_until < CURRENT_TIMESTAMP)
                      AND (
                          NULLIF(m.url, '') IS NOT NULL OR NULLIF(m.file_id, '') IS NOT NULL
                          OR EXISTS (
                              SELECT 1 FROM movie_files mf
                              WHERE mf.movie_id = m.id
                                AND (NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL)
                          )
                      )
                    ORDER BY w.created_at ASC
                    FOR UPDATE OF w SKIP LOCKED
                    LIMIT 50
                )
                UPDATE user_watchlist w
                SET availability_notification_lease_until = CURRENT_TIMESTAMP + INTERVAL '5 minutes',
                    availability_notification_attempts = availability_notification_attempts + 1
                FROM candidates c
                JOIN movies m ON m.id = c.movie_id
                WHERE w.user_id = c.user_id AND w.movie_id = c.movie_id
                RETURNING w.user_id, w.movie_id, m.title
            """)
            rows = cur.fetchall()
        conn.commit()
        return rows
    finally:
        close_db_connection(conn)


def _mark_watchlist_availability_notified(user_id, movie_id):
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError('My List notification state could not be saved')
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE user_watchlist
                SET availability_notified_at = CURRENT_TIMESTAMP,
                    availability_notification_lease_until = NULL,
                    availability_notification_last_error = NULL
                WHERE user_id = %s AND movie_id = %s
                  AND availability_notification_requested
                  AND availability_notified_at IS NULL
            """, (user_id, movie_id))
        conn.commit()
    finally:
        close_db_connection(conn)


def _retry_watchlist_availability_notification(user_id, movie_id, error):
    """Back off repeatedly failing Telegram deliveries without blocking the batch."""
    conn = get_background_db_connection()
    if not conn:
        raise RuntimeError('My List notification retry state could not be saved')
    try:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE user_watchlist
                SET availability_notification_lease_until = NULL,
                    availability_notification_next_attempt_at = CURRENT_TIMESTAMP + CASE
                        WHEN availability_notification_attempts <= 1 THEN INTERVAL '1 minute'
                        WHEN availability_notification_attempts = 2 THEN INTERVAL '5 minutes'
                        WHEN availability_notification_attempts = 3 THEN INTERVAL '30 minutes'
                        ELSE INTERVAL '6 hours' END,
                    availability_notification_last_error = %s
                WHERE user_id = %s AND movie_id = %s
                  AND availability_notification_requested
                  AND availability_notified_at IS NULL
            """, (str(error)[:500], user_id, movie_id))
        conn.commit()
    finally:
        close_db_connection(conn)


def _get_due_delete_messages(bot_username):
    conn = get_background_db_connection()
    if not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT id, chat_id, message_id FROM auto_delete_queue "
                "WHERE bot_username = %s AND delete_at <= NOW() "
                "ORDER BY delete_at LIMIT 50",
                (bot_username,),
            )
            return cur.fetchall()
    finally:
        close_db_connection(conn)


def _remove_deleted_messages(row_ids):
    if not row_ids:
        return
    conn = get_background_db_connection()
    if not conn:
        return
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM auto_delete_queue WHERE id = ANY(%s)", (row_ids,))
        conn.commit()
    finally:
        close_db_connection(conn)


async def auto_delete_worker(app: Application):
    """
    Background worker jo har 5 second me DB check karega, 
    messages delete karega aur fir DB se bhi entry uda dega (Self-Cleaning).
    """
    try:
        bot_info = await app.bot.get_me()
        bot_username = bot_info.username
    except Exception as e:
        logger.error(f"Worker bot info error: {e}")
        return

    logger.info(f"🧹 Auto-Delete Worker Started for @{bot_username}")

    while True:
        try:
            # Release the DB connection before waiting on Telegram, and keep
            # all synchronous SQL off the event loop shared by every bot.
            rows = await run_async(_get_due_delete_messages, bot_username)
            deleted_ids = []
            for row_id, chat_id, msg_id in rows:
                try:
                    await app.bot.delete_message(chat_id=chat_id, message_id=msg_id)
                except telegram.error.BadRequest as exc:
                    if "not found" in str(exc).lower():
                        deleted_ids.append(row_id)
                    else:
                        logger.warning(
                            "Auto-delete retry needed for chat=%s message=%s: %s",
                            chat_id, msg_id, exc
                        )
                except Exception as exc:
                    logger.warning(
                        "Auto-delete retry needed for chat=%s message=%s: %s",
                        chat_id, msg_id, exc
                    )
                else:
                    deleted_ids.append(row_id)
            # One commit per page instead of one blocking commit per message.
            await run_async(_remove_deleted_messages, deleted_ids)
        except Exception as e:
            logger.error(f"Auto-delete worker error: {e}")
            
        # Har 5 second me database check karega
        await asyncio.sleep(5)


async def keep_miniapp_alive_worker():
    """Check the local server and, when configured, the public health URL."""
    port = int(os.environ.get('PORT', '10000'))
    local_url = f'http://127.0.0.1:{port}/healthz'
    configured_url = (os.environ.get('PUBLIC_URL') or WEB_APP_URL or '').strip()
    parsed_url = urlparse(configured_url)
    public_url = (
        f'{parsed_url.scheme}://{parsed_url.netloc}/healthz'
        if parsed_url.scheme and parsed_url.netloc else ''
    )
    targets = list(dict.fromkeys([local_url] + ([public_url] if public_url else [])))
    logger.info('💓 Mini App keep-alive worker started: %s', ', '.join(targets))

    timeout = aiohttp.ClientTimeout(total=15)
    headers = {'User-Agent': 'FlimfyBox-MiniApp-HealthCheck/1.0'}
    try:
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            while True:
                for health_url in targets:
                    try:
                        async with session.get(health_url, allow_redirects=False) as response:
                            if response.status != 200:
                                logger.warning('⚠️ Mini App health check %s returned HTTP %s', health_url, response.status)
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        logger.warning('⚠️ Mini App health check failed for %s: %s', health_url, exc)
                await asyncio.sleep(300)
    except asyncio.CancelledError:
        logger.info('🛑 Mini App keep-alive worker stopped')
        raise

# 👇 YAHAN SE COPY KARO AUR EXACTLY 'def register_handlers' KE THEEK UPAR PASTE KARO 👇

async def payment_photo_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Agar user screenshot stage par hai
    if context.user_data.get('payment_step') == 'screenshot':
        context.user_data['screenshot_id'] = update.message.photo[-1].file_id
        context.user_data['payment_step'] = 'utr'
        await update.message.reply_text(
            "✅ <b>Screenshot Received!</b>\n\n🔢 Ab <b>UTR ya Reference Number</b> type karke bhejein.", 
            parse_mode='HTML'
        )
        return True # Matlab photo handle ho gayi
    return False

async def payment_utr_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Agar user UTR stage par hai
    if context.user_data.get('payment_step') == 'utr':
        utr_number = update.message.text.strip()
        user = update.effective_user
        screenshot_id = context.user_data.get('screenshot_id')
        
        # Admin ko alert bhejna
        admin_id = int(os.environ.get('ADMIN_USER_ID', '123456789')) 
        admin_text = (
            f"🔔 <b>NEW PAYMENT PENDING</b>\n\n"
            f"👤 Name: {user.first_name}\n"
            f"🆔 ID: <code>{user.id}</code>\n"
            f"🔢 UTR: <code>{utr_number}</code>"
        )
        try:
            await context.bot.send_photo(chat_id=admin_id, photo=screenshot_id, caption=admin_text, parse_mode='HTML')
        except Exception as e:
            pass
            
        await update.message.reply_text(
            "⏳ <b>Verification Pending!</b>\n\n✅ Payment details admin ko bhej di gayi hai. Thodi der me VIP access mil jayega.", 
            parse_mode='HTML'
        )
        # Process complete, ab reset kar do
        context.user_data.pop('payment_step', None)
        context.user_data.pop('screenshot_id', None)
        return True
    return False


# ==================== 🛰️ DISTRIBUTED INBOX/STORAGE CHANNEL + DB QUEUE ENGINE ====================

def _get_normal_inbox_channels():
    from services.channel_ingest import parse_channel_id_set
    return parse_channel_id_set(
        os.environ.get("NORMAL_INBOX_CHANNEL_ID"),
        os.environ.get("NORMAL_INBOX_CHANNELS"),
    )


def _get_adult_inbox_channels():
    from services.channel_ingest import parse_channel_id_set
    return parse_channel_id_set(
        os.environ.get("ADULT_INBOX_CHANNEL_ID"),
        os.environ.get("ADULT_INBOX_CHANNELS"),
    )


def _is_ingest_worker_enabled() -> bool:
    raw = str(os.environ.get("INGEST_WORKER_ENABLED", "true")).strip().lower()
    return raw not in ("0", "false", "no", "off")


def _get_ingest_worker_modes():
    from services.channel_ingest import parse_worker_modes
    return parse_worker_modes(os.environ.get("INGEST_WORKER_MODES"))


def _get_ingest_repo(*, background: bool = False):
    from services.channel_ingest import ChannelIngestRepository
    conn_fn = get_background_db_connection if background else get_db_connection
    return ChannelIngestRepository(conn_fn, close_db_connection)


async def channel_inbox_listener(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """
    Passive zero-lock listener for Private Inbox / Storage Channels.
    Any bot that is Admin in NORMAL_INBOX_CHANNEL_ID or ADULT_INBOX_CHANNEL_ID
    idempotently records incoming videos/documents into PostgreSQL `channel_ingest_queue`.
    """
    msg = getattr(update, "channel_post", None)
    if not msg or not getattr(msg, "chat", None):
        return
    media = getattr(msg, "document", None) or getattr(msg, "video", None)
    if not media:
        return

    from services.channel_ingest import (
        compute_ingest_group_identity,
        is_ingest_junk_file,
        resolve_inbox_mode,
    )

    normal_ids = _get_normal_inbox_channels()
    adult_ids = _get_adult_inbox_channels()
    if not normal_ids and not adult_ids:
        return

    mode = resolve_inbox_mode(msg.chat.id, normal_ids, adult_ids)
    if not mode:
        return

    media_type = "video" if getattr(msg, "video", None) is not None and getattr(msg, "document", None) is None else "document"
    file_name = getattr(media, "file_name", None) or f"{media_type}_{msg.message_id}"
    file_size = int(getattr(media, "file_size", 0) or 0)
    file_unique_id = getattr(media, "file_unique_id", None)
    file_id = getattr(media, "file_id", None)
    mime_type = getattr(media, "mime_type", None) or ""
    caption = msg.caption or ""

    forward_title = ""
    forward_origin = getattr(msg, "forward_origin", None)
    if forward_origin is not None:
        origin_chat = getattr(forward_origin, "chat", None)
        if origin_chat is not None:
            forward_title = getattr(origin_chat, "title", "") or ""
    elif getattr(msg, "forward_from_chat", None) is not None:
        forward_title = getattr(msg.forward_from_chat, "title", "") or ""

    bot_username = getattr(getattr(context, "bot", None), "username", "") or ""
    is_junk = is_ingest_junk_file(mode, file_name, caption, mime_type)
    ident = compute_ingest_group_identity(
        mode,
        file_name,
        caption,
        forward_title=forward_title,
        fallback_id=f"{msg.chat.id}_{msg.message_id}",
    )

    enqueue_kwargs = dict(
        mode=mode,
        inbox_chat_id=msg.chat.id,
        inbox_message_id=msg.message_id,
        media_type=media_type,
        file_unique_id=file_unique_id,
        file_id=file_id,
        file_name=file_name,
        file_size=file_size,
        caption=caption,
        forward_title=forward_title,
        group_key=ident["group_key"],
        detected_title=ident["title"],
        detected_year=ident["year"],
        ingested_by_bot=bot_username,
        initial_state="skipped_junk" if is_junk else "pending",
        initial_stage="completed" if is_junk else "queued",
        error_detail="Filtered song/audio/promo junk" if is_junk else None,
    )

    repo = _get_ingest_repo(background=False)
    status = "error"
    inserted_id = None
    for attempt in range(3):
        if attempt == 2:
            # Final attempt: direct psycopg2 fallback so pool exhaustion cannot drop an inbox file
            from services.channel_ingest import ChannelIngestRepository

            def _direct_get():
                try:
                    return _open_batch18_direct_connection()
                except Exception:
                    return None

            def _direct_close(c):
                if c:
                    try:
                        c.close()
                    except Exception:
                        pass

            direct_repo = ChannelIngestRepository(_direct_get, _direct_close)
            status, inserted_id = await run_async(direct_repo.enqueue_channel_file_result, **enqueue_kwargs)
        else:
            status, inserted_id = await run_async(repo.enqueue_channel_file_result, **enqueue_kwargs)
        if status != "error":
            break
        await asyncio.sleep(0.35 * (attempt + 1))

    if status in ("inserted", "duplicate") and inserted_id is not None:
        logger.info(
            "📥 ChannelIngest queued id=%s status=%s mode=%s chat=%s msg=%s group=%s junk=%s",
            inserted_id,
            status,
            mode,
            msg.chat.id,
            msg.message_id,
            ident["group_key"],
            is_junk,
        )
    elif status == "error":
        logger.error(
            "❌ ChannelIngest FAILED to persist incoming file after 3 attempts (chat=%s msg=%s file=%s)",
            msg.chat.id,
            msg.message_id,
            file_name[:100],
        )
        try:
            bot_obj = getattr(context, "bot", None)
            if bot_obj and ADMIN_USER_ID:
                await bot_obj.send_message(
                    chat_id=ADMIN_USER_ID,
                    text=(
                        "⚠️ <b>ChannelIngest Enqueue Failed</b>\n"
                        f"Mode: <code>{html_escape(mode)}</code>\n"
                        f"Chat: <code>{msg.chat.id}</code> | Msg: <code>{msg.message_id}</code>\n"
                        f"File: <code>{html_escape(file_name[:120])}</code>\n"
                        "Database was unavailable after retries + direct fallback; please re-forward this file once DB recovers."
                    ),
                    parse_mode="HTML",
                )
        except Exception:
            pass


def _ingest_fetch_movie_record(movie_id: int):
    conn = get_background_db_connection() or get_db_connection()
    if not conn:
        return None
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, title, year, genre, rating, description,
                       category, language, poster_url, imdb_id
                FROM movies
                WHERE id = %s
                """,
                (int(movie_id),),
            )
            row = cur.fetchone()
            if not row:
                return None
            return {
                "movie_id": int(row[0]),
                "title": row[1] or "Unknown",
                "year": str(row[2] or ""),
                "genre": row[3] or "",
                "rating": row[4] or "N/A",
                "plot": row[5] or "",
                "category": row[6] or "Movies",
                "movie_lang": row[7] or "Hindi",
                "language": row[7] or "Hindi",
                "poster_url": row[8] or "",
                "imdb_id": row[9],
            }
    finally:
        close_db_connection(conn)


async def _ingest_publish_normal_post(
    bot,
    movie_info: dict,
    saved_labels: list,
    items: list,
):
    """Publish a Cinema Minimal Option 1 post to resolved Movies/Series/Anime target channels."""
    movie_id = int(movie_info["movie_id"])
    title = movie_info.get("title") or "Unknown"
    year = movie_info.get("year") or ""
    genre = movie_info.get("genre") or "Unknown"
    rating = movie_info.get("rating") or "N/A"
    category = movie_info.get("category") or "Movies"
    movie_lang = movie_info.get("movie_lang") or movie_info.get("language") or "Hindi"
    poster_url = movie_info.get("poster_url") or ""
    imdb_id = movie_info.get("imdb_id")

    target_channels, is_anime_target = _resolve_post_target_channels(
        category=category,
        genre=genre,
        language=movie_lang,
    )
    if not target_channels:
        logger.warning("⚠️ ChannelIngest post skipped for '%s': no target channel configured.", title)
        return False, [], "NormalChannelNotConfigured", f"No target channel configured for category={category}"

    if await asyncio.wait_for(
        run_async(is_movie_posted_recently, movie_id, days=7, channel_ids=target_channels),
        timeout=15,
    ):
        logger.info("⏭️ ChannelIngest skipping post for '%s' (already posted within 7 days).", title)
        return True, [], None, None

    raw_photo = poster_url if (poster_url and poster_url != "N/A" and str(poster_url).startswith("http")) else None
    if not raw_photo:
        logger.warning("⚠️ ChannelIngest post skipped for '%s': no valid poster URL.", title)
        return False, [], "MissingPoster", f"No valid poster URL for '{title}'"

    photo_to_send = await asyncio.wait_for(make_landscape_poster(raw_photo), timeout=20)
    res_set = set()
    for lbl in saved_labels:
        match = re.search(r"(\d{3,4}p)", str(lbl or ""), re.IGNORECASE)
        if match:
            res_set.add(match.group(1).lower())
    if not res_set:
        for item in items:
            match = re.search(r"(\d{3,4}p)", str(item.get("file_name") or ""), re.IGNORECASE)
            if match:
                res_set.add(match.group(1).lower())
    res_list = sorted(res_set, key=lambda x: int(x.replace("p", "")), reverse=True)
    dynamic_res = " | ".join(res_list) if res_list else "HD"

    caption = build_cinema_channel_caption(
        title=title,
        year=year,
        genre=genre,
        language=movie_lang,
        resolutions=res_list or dynamic_res,
        rating=rating,
    )
    secure_url = f"https://flimfybox-bot-yht0.onrender.com/watch/{movie_id}"
    post_keyboard = InlineKeyboardMarkup([
        [InlineKeyboardButton("📤 Click Here To Download 📤", url=secure_url)],
        [InlineKeyboardButton("Join Channel", url=FILMFYBOX_CHANNEL_URL)],
    ])
    post_content_type = (
        "anime" if is_anime_target
        else ("series" if "series" in str(category).lower() else "movies")
    )

    is_bytes = hasattr(photo_to_send, "read")
    uploaded_file_id = None
    posted_ids = []
    bot_username = getattr(bot, "username", None) or "FlimfyBoxBot"

    for chat_id_str in target_channels:
        chat_id = int(chat_id_str)
        sent_msg = None
        if uploaded_file_id:
            sent_msg = await asyncio.wait_for(
                bot.send_photo(
                    chat_id=chat_id,
                    photo=uploaded_file_id,
                    caption=caption,
                    parse_mode="HTML",
                    reply_markup=post_keyboard,
                ),
                timeout=35,
            )
        else:
            if is_bytes:
                photo_to_send.seek(0)
            sent_msg = await asyncio.wait_for(
                bot.send_photo(
                    chat_id=chat_id,
                    photo=photo_to_send,
                    caption=caption,
                    parse_mode="HTML",
                    reply_markup=post_keyboard,
                ),
                timeout=35,
            )
            if sent_msg and sent_msg.photo:
                uploaded_file_id = sent_msg.photo[-1].file_id

        if sent_msg:
            posted_ids.append(chat_id)
            ch_name = sent_msg.chat.title if sent_msg.chat else "Unknown"
            await asyncio.wait_for(
                run_async(
                    save_post_to_db,
                    movie_id,
                    chat_id,
                    sent_msg.message_id,
                    bot_username,
                    caption,
                    uploaded_file_id or poster_url,
                    "photo",
                    post_keyboard.to_dict(),
                    None,
                    post_content_type,
                    movie_name=title,
                    imdb_id=imdb_id,
                    tmdb_id=None,
                    channel_name=ch_name,
                ),
                timeout=20,
            )
            await asyncio.sleep(1.2)

    if not posted_ids:
        return False, [], "NormalPostEmpty", f"No target channel accepted the post for '{title}'"
    return True, posted_ids, None, None


class _ChannelIngestLeaseLostError(Exception):
    """Raised immediately when a worker loses its fenced lease_token."""


async def _process_channel_ingest_group(app, repo, worker_id: str, claimed: dict, *, lease_seconds: int = 180):
    """
    Crash-proof, lease-fenced, stage-checkpointed processor for one claimed title group.
    Preserves `movie_id` & partial `storage_map` across restarts/FloodWaits, aborts
    immediately if `renew_lease` or `checkpoint_item` returns False, applies zero-hop
    storage optimization, and never marks items completed if post-lock or posting fails.
    """
    from services.batch18_automation import build_batch18_title_groups
    from services.batch18_metadata import reconcile_batch18_identity
    from services.channel_ingest import (
        is_permanent_ingest_error,
        seed_zero_hop_storage_map,
    )

    mode = claimed["mode"]
    group_key = claimed["group_key"]
    lock_key = claimed["lock_key"]
    lease_token = claimed["lease_token"]
    items = claimed["items"]
    item_ids = [item["id"] for item in items]

    processed_count = 0
    failed_count = 0
    renew_interval = max(20, int(lease_seconds) // 3)
    stop_renew = asyncio.Event()
    lease_lost = asyncio.Event()

    def _assert_lease_alive():
        if lease_lost.is_set():
            raise _ChannelIngestLeaseLostError(f"Lease lost for {lock_key}")

    async def _fenced_checkpoint(item_id: int, **fields):
        _assert_lease_alive()
        ok = await run_async(repo.checkpoint_item, item_id, lease_token, **fields)
        if not ok:
            lease_lost.set()
            raise _ChannelIngestLeaseLostError(
                f"Fenced checkpoint rejected for item={item_id} lock={lock_key}"
            )

    async def _lease_renewer():
        while not stop_renew.is_set() and not _shutdown_requested.is_set() and not lease_lost.is_set():
            try:
                await asyncio.wait_for(stop_renew.wait(), timeout=renew_interval)
                break
            except asyncio.TimeoutError:
                renewed = await run_async(repo.renew_lease, item_ids, lock_key, lease_token, lease_seconds)
                if not renewed:
                    lease_lost.set()
                    logger.warning(
                        "⚠️ ChannelIngest lease renewal rejected (worker=%s lock=%s); aborting group.",
                        worker_id,
                        lock_key,
                    )
                    break

    renew_task = asyncio.create_task(_lease_renewer())
    try:
        # ── STAGE 1: RESOLVE OR REUSE CHECKPOINTED MOVIE IDENTITY ────────────
        _assert_lease_alive()
        movie_info = None
        existing_movie_id = next((it.get("movie_id") for it in items if it.get("movie_id")), None)
        if existing_movie_id:
            movie_info = await run_async(_ingest_fetch_movie_record, int(existing_movie_id))

        if not movie_info:
            try:
                if mode == "adult":
                    pseudo_records = [
                        {
                            "index": idx,
                            "file_name": it["file_name"],
                            "file_size": it["file_size"],
                            "caption": it["caption"],
                            "forward_title": it["forward_title"],
                            "file_unique_id": it["file_unique_id"],
                            "file_id": it["file_id"],
                            "media_type": it["media_type"],
                            "source_chat_id": it["inbox_chat_id"],
                            "source_message_id": it["inbox_message_id"],
                        }
                        for idx, it in enumerate(items, start=1)
                    ]
                    built_groups = build_batch18_title_groups(pseudo_records)
                    if not built_groups:
                        raise ValueError("Unable to construct Batch18 identity group")
                    movie_info = await _batch18_prepare_title_session(built_groups[0])
                else:
                    rep_item = max(
                        items,
                        key=lambda x: (len(x.get("caption") or ""), len(x.get("file_name") or "")),
                    )
                    cap_ev = await fallback_extraction(rep_item.get("caption") or "") if rep_item.get("caption") else {}
                    fn_ev = await fallback_extraction(rep_item.get("file_name") or "") if rep_item.get("file_name") else {}
                    rep_packet = {
                        "caption": rep_item.get("caption") or "",
                        "file_name": rep_item.get("file_name") or "",
                        "caption_evidence": cap_ev,
                        "filename_evidence": fn_ev,
                        "forward_source": {
                            "title": rep_item.get("forward_title") or "",
                            "available": bool(rep_item.get("forward_title")),
                        },
                    }
                    display_name = rep_item.get("detected_title") or group_key
                    movie_info = await _prepare_superbatch_movie(rep_packet, display_name)
                    if not movie_info or not movie_info.get("movie_id"):
                        raise ValueError("Movie identity unresolved")
            except _ChannelIngestLeaseLostError:
                raise
            except Exception as meta_exc:
                _assert_lease_alive()
                err_cls = type(meta_exc).__name__
                err_msg = _sanitize_db_error(meta_exc) or str(meta_exc)[:240]
                retry_after = getattr(meta_exc, "retry_after", None)
                if isinstance(retry_after, timedelta):
                    retry_after = retry_after.total_seconds()
                perm = is_permanent_ingest_error(meta_exc)
                for it in items:
                    await run_async(
                        repo.mark_item_retry_or_dlq,
                        it["id"],
                        lease_token,
                        attempts=it["attempts"],
                        max_attempts=it["max_attempts"],
                        error_class=err_cls,
                        error_detail=err_msg,
                        stage="metadata_lookup",
                        retry_after=retry_after,
                        force_dlq=perm,
                    )
                failed_count += len(items)
                return processed_count, failed_count

        movie_id = int(movie_info["movie_id"])
        movie_title = movie_info.get("title") or items[0].get("detected_title") or "Unknown"
        movie_lang = movie_info.get("movie_lang") or movie_info.get("language") or "Hindi"

        for it in items:
            if it.get("movie_id") != movie_id or it.get("stage") == "queued":
                await _fenced_checkpoint(
                    it["id"],
                    movie_id=movie_id,
                    stage="metadata_resolved",
                )
                it["movie_id"] = movie_id

        # ── STAGE 2: PER-FILE DEDUPE, ZERO-HOP STORAGE COPY & DB COMMIT ─────
        storage_channels = get_storage_channels()
        committed_items = []
        saved_labels = []

        for it in items:
            _assert_lease_alive()
            if _shutdown_requested.is_set():
                break

            # Already committed before an earlier crash -> skip straight to posting
            if it.get("stage") in ("file_db_committed", "posting", "completed") and it.get("movie_file_id"):
                committed_items.append(it)
                continue

            item_id = it["id"]
            file_name = it["file_name"] or "File"
            file_size_str = get_readable_file_size(it["file_size"])
            raw_caption = it["caption"] or ""
            file_unique_id = it["file_unique_id"]
            file_id = it["file_id"]

            try:
                if mode == "adult":
                    if file_unique_id and await run_async(_batch18_db_file_exists, movie_id, file_unique_id):
                        _assert_lease_alive()
                        ok_term = await run_async(
                            repo.mark_item_terminal,
                            item_id,
                            lease_token,
                            "duplicate",
                            movie_id=movie_id,
                        )
                        if not ok_term:
                            lease_lost.set()
                            raise _ChannelIngestLeaseLostError(f"Terminal update fenced for item={item_id}")
                        processed_count += 1
                        continue
                    text_for_det = strip_caption_junk(raw_caption) if raw_caption else file_name
                    label = generate_quality_label(f"{text_for_det} {file_name}", file_size_str, movie_lang)
                    rec_parsed = reconcile_batch18_identity(
                        caption_raw=raw_caption,
                        filename_raw=file_name,
                        forward_title=it.get("forward_title") or "",
                    )
                    f_lang = rec_parsed.get("language") or movie_lang
                    f_extra = rec_parsed.get("extra_info") or ""

                    def _check_adult_downgrade():
                        conn = get_background_db_connection() or get_db_connection()
                        if not conn:
                            return False, None
                        try:
                            return is_downgrade(movie_id, label, f_extra, conn)
                        finally:
                            close_db_connection(conn)

                    rejected, existing_better = await run_async(_check_adult_downgrade)
                    if rejected:
                        _assert_lease_alive()
                        ok_term = await run_async(
                            repo.mark_item_terminal,
                            item_id,
                            lease_token,
                            "downgrade_blocked",
                            movie_id=movie_id,
                            error_detail=f"Better print exists: {existing_better}",
                        )
                        if not ok_term:
                            lease_lost.set()
                            raise _ChannelIngestLeaseLostError(f"Terminal update fenced for item={item_id}")
                        processed_count += 1
                        continue
                else:
                    cap_data = await fallback_extraction(raw_caption) if raw_caption else {}
                    fn_data = await fallback_extraction(file_name) if file_name else {}
                    cap_clean = strip_caption_junk(raw_caption) if raw_caption else ""
                    cap_label = generate_quality_label(cap_clean, file_size_str, movie_lang) if cap_clean else ""
                    fn_label = generate_quality_label(file_name, file_size_str, movie_lang) if file_name else ""
                    label = _merge_quality_labels(cap_label, fn_label)
                    f_lang = _merge_csv_values(cap_data.get("language"), fn_data.get("language")) or movie_lang
                    f_extra = _merge_extra_info(cap_data.get("extra_info"), fn_data.get("extra_info"))

                    existing_file, rejected, existing_better = await run_async(
                        _precheck_batch_file, movie_id, file_unique_id, file_id, label, f_extra
                    )
                    if existing_file:
                        _assert_lease_alive()
                        ok_term = await run_async(
                            repo.mark_item_terminal,
                            item_id,
                            lease_token,
                            "duplicate",
                            movie_id=movie_id,
                            movie_file_id=existing_file[0],
                        )
                        if not ok_term:
                            lease_lost.set()
                            raise _ChannelIngestLeaseLostError(f"Terminal update fenced for item={item_id}")
                        processed_count += 1
                        continue
                    if rejected:
                        _assert_lease_alive()
                        ok_term = await run_async(
                            repo.mark_item_terminal,
                            item_id,
                            lease_token,
                            "downgrade_blocked",
                            movie_id=movie_id,
                            error_detail=f"Better print exists: {existing_better}",
                        )
                        if not ok_term:
                            lease_lost.set()
                            raise _ChannelIngestLeaseLostError(f"Terminal update fenced for item={item_id}")
                        processed_count += 1
                        continue

                # Zero-hop + resume-safe storage replication with automatic Main DB -> Backup DB failover
                storage_map, missing_channels, used_zero_hop = seed_zero_hop_storage_map(
                    it["inbox_chat_id"],
                    it["inbox_message_id"],
                    storage_channels,
                    it.get("storage_map"),
                )
                it["storage_map"] = dict(storage_map)
                if used_zero_hop:
                    await _fenced_checkpoint(
                        item_id,
                        stage="storage_copying",
                        storage_map=storage_map,
                    )

                primary_channel = storage_channels[0] if storage_channels else None
                shutdown_interrupted = False
                failed_channels = []
                for target_chat in missing_channels:
                    _assert_lease_alive()
                    if _shutdown_requested.is_set():
                        shutdown_interrupted = True
                        break
                    try:
                        sent = await asyncio.wait_for(
                            app.bot.copy_message(
                                chat_id=target_chat,
                                from_chat_id=it["inbox_chat_id"],
                                message_id=it["inbox_message_id"],
                            ),
                            timeout=35,
                        )
                        storage_map[str(target_chat)] = int(sent.message_id)
                        it["storage_map"] = dict(storage_map)
                        await _fenced_checkpoint(
                            item_id,
                            stage="storage_copying",
                            storage_map=storage_map,
                        )
                        await asyncio.sleep(0.25)
                    except _ChannelIngestLeaseLostError:
                        raise
                    except RetryAfter as flood_exc:
                        delay_val = flood_exc.retry_after
                        if isinstance(delay_val, timedelta):
                            delay_val = delay_val.total_seconds()
                        failed_channels.append((target_chat, flood_exc, float(delay_val)))
                        logger.warning(
                            "⚠️ ChannelIngest storage copy FloodWait for chat=%s (retry_after=%ss); trying remaining fallback channels.",
                            target_chat,
                            delay_val,
                        )
                        continue
                    except Exception as copy_exc:
                        failed_channels.append((target_chat, copy_exc, None))
                        logger.warning(
                            "⚠️ ChannelIngest storage copy failed for chat=%s (%s); trying remaining fallback channels.",
                            target_chat,
                            type(copy_exc).__name__,
                        )
                        continue

                if shutdown_interrupted:
                    continue

                if storage_channels and not storage_map:
                    # Every configured storage channel (Main DB + all Backups) failed -> retry/DLQ
                    flood_fail = next(((c, e, d) for c, e, d in failed_channels if d is not None), None)
                    first_chat, first_exc, first_delay = flood_fail or (
                        failed_channels[0] if failed_channels else (None, RuntimeError("No storage channel accepted the file"), None)
                    )
                    err_cls = type(first_exc).__name__
                    err_msg = _sanitize_db_error(first_exc) or str(first_exc)[:240]
                    all_permanent = bool(failed_channels) and all(
                        is_permanent_ingest_error(e) for _, e, _ in failed_channels
                    )
                    await run_async(
                        repo.mark_item_retry_or_dlq,
                        item_id,
                        lease_token,
                        attempts=it["attempts"],
                        max_attempts=it["max_attempts"],
                        error_class=err_cls,
                        error_detail=f"All storage channels failed (last={first_chat}): {err_msg}",
                        stage="storage_copying",
                        retry_after=first_delay,
                        force_dlq=all_permanent,
                    )
                    failed_count += 1
                    continue

                # If Main DB already succeeded & is checkpointed, and a Backup DB hit a temporary error,
                # defer only the missing Backup DB channel while attempts remain so Main DB is NEVER repeated!
                if (
                    primary_channel is not None
                    and str(primary_channel) in storage_map
                    and failed_channels
                    and int(it.get("attempts", 1)) < int(it.get("max_attempts", 6))
                ):
                    temp_backup_failures = [
                        (c, e, d)
                        for c, e, d in failed_channels
                        if c != primary_channel
                        and (
                            d is not None
                            or type(e).__name__ in ("TimedOut", "NetworkError", "TimeoutError", "ConnectionError")
                            or not is_permanent_ingest_error(e)
                        )
                    ]
                    if temp_backup_failures:
                        b_chat, b_exc, b_delay = next(
                            ((c, e, d) for c, e, d in temp_backup_failures if d is not None),
                            temp_backup_failures[0],
                        )
                        await run_async(
                            repo.mark_item_retry_or_dlq,
                            item_id,
                            lease_token,
                            attempts=it["attempts"],
                            max_attempts=it["max_attempts"],
                            error_class=type(b_exc).__name__,
                            error_detail=f"Main DB checkpointed; retrying temporary Backup DB failure on {b_chat}",
                            stage="storage_copying",
                            retry_after=b_delay,
                        )
                        failed_count += 1
                        continue

                _assert_lease_alive()
                main_channel = next((cid for cid in storage_channels if str(cid) in storage_map), it["inbox_chat_id"])
                main_msg_id = storage_map.get(str(main_channel)) or it["inbox_message_id"]
                main_url = f"https://t.me/c/{str(main_channel).replace('-100', '')}/{main_msg_id}"

                movie_file_id, _deleted = await run_async(
                    _commit_batch_file,
                    movie_id,
                    label,
                    file_size_str,
                    main_url,
                    json.dumps(storage_map),
                    f_lang,
                    f_extra,
                    file_unique_id,
                    file_id,
                )
                await _fenced_checkpoint(
                    item_id,
                    stage="file_db_committed",
                    movie_id=movie_id,
                    movie_file_id=movie_file_id,
                    storage_map=storage_map,
                )
                it["stage"] = "file_db_committed"
                it["movie_file_id"] = movie_file_id
                it["storage_map"] = storage_map
                committed_items.append(it)
                saved_labels.append(label)
            except _ChannelIngestLeaseLostError:
                raise
            except Exception as item_exc:
                _assert_lease_alive()
                err_cls = type(item_exc).__name__
                err_msg = _sanitize_db_error(item_exc) or str(item_exc)[:240]
                retry_after = getattr(item_exc, "retry_after", None)
                if isinstance(retry_after, timedelta):
                    retry_after = retry_after.total_seconds()
                await run_async(
                    repo.mark_item_retry_or_dlq,
                    item_id,
                    lease_token,
                    attempts=it["attempts"],
                    max_attempts=it["max_attempts"],
                    error_class=err_cls,
                    error_detail=err_msg,
                    stage=it.get("stage") or "storage_copying",
                    retry_after=retry_after,
                    force_dlq=is_permanent_ingest_error(item_exc),
                )
                failed_count += 1

        # ── STAGE 3: DISTRIBUTED AT-MOST-ONCE PUBLIC CHANNEL POST ────────────
        if committed_items and not _shutdown_requested.is_set():
            _assert_lease_alive()
            posted_channel_ids = []
            post_lock_token = await run_async(repo.acquire_post_lock, mode, movie_id, worker_id, 120)
            if not post_lock_token:
                # Never mark completed when the post lock could not be acquired;
                # reschedule cleanly at stage='file_db_committed' so storage/DB work is reused.
                logger.warning(
                    "⏳ ChannelIngest post lock unavailable for %s movie_id=%s; deferring post retry.",
                    mode,
                    movie_id,
                )
                for it in committed_items:
                    await run_async(
                        repo.mark_item_retry_or_dlq,
                        it["id"],
                        lease_token,
                        attempts=it["attempts"],
                        max_attempts=it["max_attempts"],
                        error_class="PostLockUnavailable",
                        error_detail="Another worker holds the channel post lock; retrying post shortly",
                        stage="file_db_committed",
                        retry_after=30.0,
                    )
                failed_count += len(committed_items)
                return processed_count, failed_count

            post_failed_reason = None
            post_retry_after = None
            try:
                _assert_lease_alive()
                if mode == "adult":
                    adult_ch_id, _, ch_err = _resolve_adult_channel_target()
                    if ch_err or adult_ch_id is None:
                        post_failed_reason = ("AdultChannelNotConfigured", ch_err or "ADULT_CHANNEL_ID not configured")
                    else:
                        already_posted = bool(
                            await run_async(is_movie_posted_recently, movie_id, days=7, channel_ids=[adult_ch_id])
                        )
                        if not already_posted:
                            bot_ctx = types.SimpleNamespace(bot=app.bot)
                            ok_post, post_err = await _batch18_publish_adult_post(bot_ctx, movie_id, movie_title)
                            if ok_post:
                                posted_channel_ids = [adult_ch_id]
                            else:
                                post_failed_reason = ("AdultPostFailed", post_err or "Adult channel post failed")
                else:
                    ok_post, posted_channel_ids, post_err_cls, post_err_msg = await _ingest_publish_normal_post(
                        app.bot, movie_info, saved_labels, committed_items
                    )
                    if not ok_post:
                        post_failed_reason = (
                            post_err_cls or "NormalPostFailed",
                            post_err_msg or "Normal channel post failed",
                        )
            except _ChannelIngestLeaseLostError:
                raise
            except Exception as post_exc:
                err_cls = type(post_exc).__name__
                err_msg = _sanitize_db_error(post_exc) or str(post_exc)[:240]
                post_failed_reason = (err_cls, err_msg)
                retry_val = getattr(post_exc, "retry_after", None)
                if isinstance(retry_val, timedelta):
                    retry_val = retry_val.total_seconds()
                post_retry_after = float(retry_val) if retry_val else None
                logger.warning("ChannelIngest channel post failed for '%s': %s", movie_title, err_msg)
            finally:
                await run_async(repo.release_post_lock, mode, movie_id, post_lock_token)

            if post_failed_reason is not None:
                err_cls, err_msg = post_failed_reason
                for it in committed_items:
                    await run_async(
                        repo.mark_item_retry_or_dlq,
                        it["id"],
                        lease_token,
                        attempts=it["attempts"],
                        max_attempts=it["max_attempts"],
                        error_class=err_cls,
                        error_detail=err_msg,
                        stage="file_db_committed",
                        retry_after=post_retry_after,
                    )
                failed_count += len(committed_items)
                return processed_count, failed_count

            _assert_lease_alive()
            for it in committed_items:
                ok_done = await run_async(
                    repo.mark_item_terminal,
                    it["id"],
                    lease_token,
                    "completed",
                    stage="completed",
                    movie_id=movie_id,
                    movie_file_id=it.get("movie_file_id"),
                    storage_map=it.get("storage_map"),
                    posted_channel_ids=posted_channel_ids,
                )
                if ok_done:
                    processed_count += 1
                else:
                    lease_lost.set()
                    break

        return processed_count, failed_count
    except _ChannelIngestLeaseLostError as lease_exc:
        logger.warning("🛑 ChannelIngest aborted cleanly after lease loss: %s", lease_exc)
        return processed_count, failed_count
    finally:
        stop_renew.set()
        renew_task.cancel()
        try:
            await renew_task
        except (asyncio.CancelledError, Exception):
            pass
        if not lease_lost.is_set():
            await run_async(
                repo.release_group_lease,
                item_ids,
                lock_key,
                lease_token,
                requeue_unfinished=True,
            )


async def channel_ingest_worker(app):
    """
    Distributed multi-bot background worker.
    Multiple Render bots sharing the same repo + PostgreSQL DB cooperatively drain
    `channel_ingest_queue` with `FOR UPDATE SKIP LOCKED`, automatic crash recovery,
    zero-hop storage, and FloodWait failover.
    """
    if not _is_ingest_worker_enabled():
        logger.info("⏸️ ChannelIngest worker disabled via INGEST_WORKER_ENABLED=false")
        return

    bot_username = getattr(getattr(app, "bot", None), "username", None) or "bot"
    bot_id = getattr(getattr(app, "bot", None), "id", None)
    worker_id = f"bot_{bot_id or bot_username}_{os.getpid()}_{uuid.uuid4().hex[:6]}"
    modes = _get_ingest_worker_modes()
    debounce_seconds = _env_int_clamped("INGEST_DEBOUNCE_SECONDS", 90, 0, 3600)
    poll_interval = _env_int_clamped("INGEST_POLL_INTERVAL_SECONDS", 12, 3, 120)
    lease_seconds = _env_int_clamped("INGEST_LEASE_SECONDS", 180, 60, 900)
    repo = _get_ingest_repo(background=True)

    logger.info(
        "🛰️ ChannelIngest worker started worker_id=%s bot=@%s modes=%s debounce=%ss lease=%ss",
        worker_id,
        bot_username,
        ",".join(modes),
        debounce_seconds,
        lease_seconds,
    )

    try:
        # Brief staggered boot delay so multiple bots don't collide on startup
        await asyncio.sleep(random.uniform(2.0, 5.0))
        while not _shutdown_requested.is_set():
            normal_ids = _get_normal_inbox_channels()
            adult_ids = _get_adult_inbox_channels()
            if not normal_ids and not adult_ids:
                await asyncio.sleep(60)
                continue

            try:
                await run_async(
                    repo.upsert_worker_heartbeat,
                    worker_id=worker_id,
                    bot_username=bot_username,
                    bot_id=bot_id,
                    modes=modes,
                    status="polling",
                    current_group="",
                )
                reclaimed = await run_async(repo.reclaim_expired_leases)
                if reclaimed:
                    logger.warning("♻️ ChannelIngest reclaimed %s expired lease(s) from crashed worker(s)", reclaimed)

                claimed = await run_async(
                    repo.claim_next_ready_group,
                    worker_id=worker_id,
                    modes=modes,
                    debounce_seconds=debounce_seconds,
                    lease_seconds=lease_seconds,
                )
                if not claimed:
                    await run_async(
                        repo.upsert_worker_heartbeat,
                        worker_id=worker_id,
                        bot_username=bot_username,
                        bot_id=bot_id,
                        modes=modes,
                        status="idle",
                        current_group="",
                    )
                    await asyncio.sleep(poll_interval + random.uniform(0.5, 2.5))
                    continue

                group_label = f"{claimed['mode']}:{claimed['group_key']}"
                await run_async(
                    repo.upsert_worker_heartbeat,
                    worker_id=worker_id,
                    bot_username=bot_username,
                    bot_id=bot_id,
                    modes=modes,
                    status="processing",
                    current_group=group_label,
                )
                proc_delta, fail_delta = await _process_channel_ingest_group(
                    app, repo, worker_id, claimed, lease_seconds=lease_seconds
                )
                await run_async(
                    repo.upsert_worker_heartbeat,
                    worker_id=worker_id,
                    bot_username=bot_username,
                    bot_id=bot_id,
                    modes=modes,
                    status="idle",
                    current_group="",
                    processed_delta=proc_delta,
                    failed_delta=fail_delta,
                )
            except asyncio.CancelledError:
                raise
            except Exception as loop_exc:
                logger.warning("ChannelIngest worker cycle error (%s): %s", worker_id, loop_exc)
                await asyncio.sleep(min(poll_interval * 2, 30))
    except asyncio.CancelledError:
        logger.info("🛑 ChannelIngest worker stopped cleanly (%s)", worker_id)
        raise


async def ingest_status_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Admin live dashboard for the Distributed Inbox/Storage Channel Queue & Bot Fleet."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    from services.channel_ingest import format_ingest_dashboard_html

    repo = _get_ingest_repo(background=False)
    snapshot = await run_interactive(repo.get_dashboard_snapshot)
    report = format_ingest_dashboard_html(
        snapshot,
        normal_channels=sorted(_get_normal_inbox_channels()),
        adult_channels=sorted(_get_adult_inbox_channels()),
        storage_channels=get_storage_channels(),
    )
    await update.message.reply_text(report, parse_mode="HTML")


async def ingest_retry_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Admin DLQ replay: /ingestretry [all | normal | adult | <item_id>]."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    arg = (context.args[0].strip().lower() if context.args else "all")
    item_id = int(arg) if arg.isdigit() else None
    mode = arg if arg in ("normal", "adult") else None

    repo = _get_ingest_repo(background=False)
    count = await run_interactive(repo.retry_dead_letters, item_id=item_id, mode=mode)
    await update.message.reply_text(
        f"🔁 <b>ChannelIngest Replay:</b> <b>{count}</b> item(s) re-queued for immediate processing.",
        parse_mode="HTML",
    )


async def ingest_flush_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Force-flush debounce timers so all queued files process immediately."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    repo = _get_ingest_repo(background=False)
    count = await run_interactive(repo.flush_pending_debounce)
    await update.message.reply_text(
        f"⚡ <b>Debounce Flushed:</b> <b>{count}</b> queued item(s) marked ready immediately.",
        parse_mode="HTML",
    )


async def ingest_pause_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Pause distributed queue processing fleet-wide (passive capture continues safely)."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    repo = _get_ingest_repo(background=False)
    ok = await run_interactive(repo.set_paused, True, f"admin:{update.effective_user.id}")
    msg = (
        "⏸️ <b>ChannelIngest PAUSED fleet-wide.</b>\n"
        "Incoming Inbox files are still captured safely into DB; resume anytime with <code>/ingestresume</code>."
        if ok else "❌ Could not update pause lock in DB."
    )
    await update.message.reply_text(msg, parse_mode="HTML")


async def ingest_resume_command(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Resume distributed queue processing across all bots."""
    if not update.effective_user or update.effective_user.id not in ADMIN_IDS:
        return
    repo = _get_ingest_repo(background=False)
    ok = await run_interactive(repo.set_paused, False, f"admin:{update.effective_user.id}")
    msg = (
        "▶️ <b>ChannelIngest RESUMED fleet-wide.</b> All live bots will resume draining queued files."
        if ok else "❌ Could not clear pause lock in DB."
    )
    await update.message.reply_text(msg, parse_mode="HTML")


# ==================== MULTI-BOT SETUP (REPLACES OLD MAIN) ====================

def register_handlers(application: Application):
    """
    यह फंक्शन हर बॉट पर लॉजिक (Handlers) सेट करेगा।
    ताकि तीनों बॉट्स सेम काम करें।
    """
    broadcast_caption_filter = filters.CaptionRegex(
        r'(?i)^/broadcast(?:@\w+)?(?:\s|$)'
    )
    # -----------------------------------------------------------
    # 1. NEW REQUEST SYSTEM HANDLER (With 2 Min Timeout)
    # -----------------------------------------------------------
    # नोट: ConversationHandler को हर बार नया बनाना जरूरी है
    request_conv_handler = ConversationHandler(
        entry_points=[CallbackQueryHandler(start_request_flow, pattern="^request_")],
        states={
            WAITING_FOR_NAME: [
                MessageHandler(filters.TEXT & ~filters.COMMAND, handle_request_name_input)
            ],
            CONFIRMATION: [
                CallbackQueryHandler(handle_confirmation_callback, pattern="^confirm_")
            ]
        },
        fallbacks=[
            CommandHandler('cancel', cancel),
            CommandHandler('start', start)
        ],
        conversation_timeout=120,
    )
    application.add_handler(request_conv_handler)

    notify_conv_handler = ConversationHandler(
        entry_points=[CommandHandler("notify", notify_start)],
        states={
            ASK_MOVIE: [MessageHandler(filters.TEXT & ~filters.COMMAND, notify_ask_movie)],
            ASK_USER: [MessageHandler(filters.TEXT & ~filters.COMMAND, notify_ask_user)]
        },
        fallbacks=[CommandHandler('cancel', notify_ask_user)], # Dummy fallback to catch /cancel
        conversation_timeout=120
    )
    application.add_handler(notify_conv_handler)
    
    # -----------------------------------------------------------
    # 2. GLOBAL HANDLERS
    # -----------------------------------------------------------

    # 👇 YAHAN PAR 'application' LIKHNA HAI 'app' KI JAGAH 👇
    
    
    
    application.add_handler(CommandHandler('start', start))
    application.add_handler(CommandHandler('help', help_command))
    application.add_handler(CommandHandler('search', search_command, filters=filters.ChatType.PRIVATE))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE, main_menu_or_search))
    
    # Button Callback
    application.add_handler(CallbackQueryHandler(button_callback))

    # -----------------------------------------------------------
    # 3. ADMIN & BATCH COMMANDS
    # -----------------------------------------------------------
    application.add_handler(CommandHandler("addmovie", add_movie))
    application.add_handler(CommandHandler("bulkadd", bulk_add_movies))
    application.add_handler(CommandHandler("addalias", add_alias))
    application.add_handler(CommandHandler("aliases", list_aliases))
    application.add_handler(CommandHandler("aliasbulk", bulk_add_aliases))
    # Add handler to collect media groups in private chats for post_query albums
    application.add_handler(MessageHandler(
        (filters.PHOTO | filters.VIDEO) & filters.ChatType.PRIVATE & ~broadcast_caption_filter,
        global_album_cacher,
    ), group=-2)
    application.add_handler(MessageHandler(
        (filters.PHOTO | filters.VIDEO) & filters.ChatType.PRIVATE & ~broadcast_caption_filter,
        collect_post_query_album,
    ), group=-1)
    application.add_handler(MessageHandler((filters.PHOTO | filters.VIDEO) & filters.CaptionRegex(r'^/post_query'), admin_post_query))
    application.add_handler(MessageHandler(filters.TEXT & filters.Regex(r'^/post_query'), admin_post_query_text))
    application.add_handler(MessageHandler(filters.Regex(r'^/post18'), admin_post_18))
    application.add_handler(CommandHandler("fixbuttons", update_buttons_command))
    application.add_handler(CommandHandler("restore", restore_posts_command))

    # 🚀 NEW: Add this line to catch the poster image
    application.add_handler(MessageHandler(
        filters.PHOTO & filters.ChatType.PRIVATE & ~broadcast_caption_filter,
        handle_admin_poster,
    ), group=0)

    # 🚀 SUPER BATCH COMMANDS
    # ✅ superbatch_listener HATA DIYA — ab pm_file_listener hi "muh" hai
    # Jab SUPER_BATCH_SESSION active ho, pm_file_listener (group=2) khud files collect karta hai
    application.add_handler(CommandHandler("superbatch", superbatch_start))
    application.add_handler(CommandHandler("superdone", superbatch_done))
    
    
    # ==========================================
    # 🔞 18+ BATCH18 400-FILE AUTOMATION HANDLERS
    # ==========================================
    application.add_handler(CommandHandler("batch18", batch18_start))
    application.add_handler(CommandHandler("done18", batch18_done))
    application.add_handler(CommandHandler("status18", batch18_status_command))
    application.add_handler(CommandHandler("retry18", batch18_retry_command))
    application.add_handler(CommandHandler("cancel18", batch18_cancel))

    
    # ✅ FIX: group=1 — Accept both forwarded AND direct document/video uploads when /batch18 is active
    application.add_handler(MessageHandler(
        filters.ChatType.PRIVATE & (filters.Document.ALL | filters.VIDEO) & ~broadcast_caption_filter,
        batch18_listener,
    ), group=1)
    
    # Batch Commands
    application.add_handler(CommandHandler("batch", batch_add_command))
    application.add_handler(CommandHandler("done", batch_done_command))
    application.add_handler(CommandHandler("cancelbatch", cancel_batch_command))
    application.add_handler(CommandHandler("batchcancel", cancel_batch_command))
    application.add_handler(CommandHandler("batchid", batch_id_command))
    application.add_handler(CommandHandler("batchstatus", batch_status_command))
    application.add_handler(CommandHandler("batchresolve", batch_resolve_command))
    application.add_handler(CommandHandler("batchretry", batch_retry_command))
    application.add_handler(CommandHandler("fixdata", fix_missing_metadata))
    application.add_handler(CommandHandler("metadatastatus", metadata_refresh_status))
    application.add_handler(CommandHandler("post", post_to_topic_command))
    
    # ✅ FIX: group=2 — Sirf PM (Private Chat) mein hi pm_file_listener chalega
    # Channel ya group se koi bhi message yahan nahi aayega
    application.add_handler(MessageHandler(
        filters.ChatType.PRIVATE &
        (filters.Document.ALL | filters.VIDEO | filters.PHOTO | (filters.TEXT & ~filters.COMMAND)) &
        ~broadcast_caption_filter,
        pm_file_listener
    ), group=2)

    # Broadcast captions are not recognized by CommandHandler. Handle them
    # explicitly after excluding them from the generic media listeners above.
    application.add_handler(MessageHandler(
        filters.CAPTION & broadcast_caption_filter,
        broadcast_message,
    ))

    # 🛰️ DISTRIBUTED INBOX/STORAGE CHANNEL QUEUE (PASSIVE LISTENER + ADMIN OPS)
    application.add_handler(CommandHandler("ingeststatus", ingest_status_command))
    application.add_handler(CommandHandler("ingestretry", ingest_retry_command))
    application.add_handler(CommandHandler("ingestflush", ingest_flush_command))
    application.add_handler(CommandHandler("ingestpause", ingest_pause_command))
    application.add_handler(CommandHandler("ingestresume", ingest_resume_command))
    application.add_handler(
        MessageHandler(
            filters.UpdateType.CHANNEL_POST & (filters.Document.ALL | filters.VIDEO),
            channel_inbox_listener,
        ),
        group=3,
    )

    # The dedicated bridge group is saved as chat history, not sent through
    # the movie-search handler. A later handler group also captures commands.
    application.add_handler(
        MessageHandler(filters.TEXT & filters.ChatType.GROUPS, global_chat_group_listener),
        group=4,
    )

    # -----------------------------------------------------------
    # 4. GENRE & GROUP HANDLERS
    # -----------------------------------------------------------
    application.add_handler(CommandHandler("genres", show_genre_selection))
    application.add_handler(
        MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, group_member_welcome)
    )
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND & filters.ChatType.GROUPS, handle_group_message))

    application.add_handler(MessageHandler(filters.StatusUpdate.WEB_APP_DATA, web_app_data_handler))
      
    # -----------------------------------------------------------
    # 5. NOTIFICATION & STATS
    # -----------------------------------------------------------
    application.add_handler(CommandHandler("notifyuser", notify_user_by_username))
    application.add_handler(CommandHandler("broadcast", broadcast_message))
    application.add_handler(CommandHandler("schedulenotify", schedule_notification))
    application.add_handler(CommandHandler("notifyuserwithmedia", notify_user_with_media))
    application.add_handler(CommandHandler("qnotify", quick_notify))
    application.add_handler(CommandHandler("forwardto", forward_to_user))
    application.add_handler(CommandHandler("broadcastmedia", broadcast_with_media))

    application.add_handler(CommandHandler("userinfo", get_user_info))
    application.add_handler(CommandHandler("listusers", list_all_users))
    application.add_handler(CommandHandler("adminhelp", admin_help))
    application.add_handler(CommandHandler("stats", get_bot_stats))

    # Error Handler
    application.add_error_handler(error_handler)


def _probe_startup_http(url, trust_env, token_to_redact=None):
    """Return a credential-safe summary of an outbound HTTPS probe."""
    session = requests.Session()
    session.trust_env = trust_env
    try:
        response = session.get(
            url,
            timeout=(3, 5),
            allow_redirects=False,
        )
        try:
            payload = response.json()
        except ValueError:
            payload = None
        useful_headers = {}
        for name in ("Server", "Via", "CF-Ray"):
            value = response.headers.get(name)
            if value:
                if token_to_redact:
                    value = value.replace(token_to_redact, "[REDACTED]")
                useful_headers[name] = value[:100]
        api_ok = payload.get("ok") if isinstance(payload, dict) else None
        return (
            f"HTTP {response.status_code}; api_ok={api_ok}; "
            f"headers={useful_headers or 'none'}"
        )
    except requests.exceptions.RequestException as error:
        # Avoid printing exception text: it can contain proxy credentials or
        # the Telegram token embedded in the request URL.
        return f"{type(error).__name__}"
    finally:
        session.close()


async def _log_startup_network_diagnostics(token):
    """Compare Telegram and generic HTTPS with/without environment proxies."""
    proxy_variables = (
        "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
        "http_proxy", "https_proxy", "all_proxy",
    )
    configured_proxies = [name for name in proxy_variables if os.environ.get(name)]
    logger.warning(
        "Telegram startup diagnostic: proxy environment variables set=%s",
        ",".join(configured_proxies) or "none",
    )

    telegram_url = f"https://api.telegram.org/bot{token}/getMe"
    google_url = "https://www.google.com/generate_204"
    probe_specs = (
        ("Telegram (environment settings)", telegram_url, True),
        ("Telegram (direct, environment ignored)", telegram_url, False),
        ("HTTPS (environment settings)", google_url, True),
        ("HTTPS (direct, environment ignored)", google_url, False),
    )
    results = await asyncio.gather(
        *(
            asyncio.to_thread(_probe_startup_http, url, trust_env, token)
            for _, url, trust_env in probe_specs
        )
    )
    for (label, _, _), result in zip(probe_specs, results):
        logger.warning("Telegram startup diagnostic %s: %s", label, result)


async def _initialize_bot_with_retries(application, bot_number):
    """Retry the startup getMe handshake when Telegram returns a transient network error."""
    attempt = 0
    while not _shutdown_requested.is_set():
        attempt += 1
        try:
            await application.initialize()
            return True
        except NetworkError as error:
            delay_seconds = min(2 ** min(attempt, 6), 60)
            if attempt == 1:
                await _log_startup_network_diagnostics(application.bot.token)
            # PTB wraps the underlying HTTP transport failure in NetworkError.
            # Keep the useful reason in Render logs, but never risk emitting
            # the bot token if a transport error includes a request URL.
            bot_token = getattr(getattr(application, "bot", None), "token", "")
            safe_error = str(error)
            if bot_token:
                safe_error = safe_error.replace(bot_token, "[REDACTED]")
            safe_error = safe_error[:240] or "No error details provided"
            cause = error.__cause__
            cause_summary = ""
            if cause is not None:
                safe_cause = str(cause)
                if bot_token:
                    safe_cause = safe_cause.replace(bot_token, "[REDACTED]")
                cause_summary = f"; cause={type(cause).__name__}: {safe_cause[:240]}"
            logger.warning(
                "Telegram startup handshake failed for Bot %s (%s, attempt %s): %s%s; retrying in %ss.",
                bot_number,
                type(error).__name__,
                attempt,
                safe_error,
                cause_summary,
                delay_seconds,
            )
            shutdown_requested = await asyncio.to_thread(
                _shutdown_requested.wait,
                delay_seconds,
            )
            if shutdown_requested:
                return False
    return False


async def main():
    """Main function to run MULTIPLE bots concurrently"""
    logger.info("🚀 Starting Multi-Bot System...")
    stop_signal = asyncio.Event()

    def request_shutdown(signum, _frame):
        logger.info("🛑 Shutdown signal received: %s", signal.Signals(signum).name)
        _shutdown_requested.set()
        stop_signal.set()

    for signum in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(signum, request_shutdown)
        except (OSError, ValueError):
            logger.warning("Signal handler unavailable for %s", signum)

    # =================================================================
    # 1. Flask Server FIRST (Render timeout se bachao)
    # =================================================================
    flask_thread        = threading.Thread(target=run_flask)
    flask_thread.daemon = True
    flask_thread.start()
    logger.info("🌐 Flask server started.")

    # =================================================================
    # 2. Database Setup
    # =================================================================
    try:
        run_migrations(DATABASE_URL)
    except Exception as e:
        logger.exception("❌ Database migrations failed; startup aborted: %s", e)
        _shutdown_requested.set()
        close_db_pool()
        return

    # 3. Get Tokens from ENV
    # =================================================================
    tokens = [
        os.environ.get("TELEGRAM_BOT_TOKEN"),  # Bot 1
        os.environ.get("BOT_TOKEN_2"),          # Bot 2
        os.environ.get("BOT_TOKEN_3"),          # Bot 3
        os.environ.get("BOT_TOKEN_4"),          # Bot 4
    ]

    # Khali tokens filter karo aur duplicate hatao
    tokens = list(set([t for t in tokens if t]))

    if not tokens:
        logger.error("❌ No tokens found! Check Environment Variables.")
        _shutdown_requested.set()
        close_db_pool()
        return

    # =================================================================
    # 4. Initialize & Start All Bots
    # =================================================================
    apps = []
    logger.info(f"🤖 Found {len(tokens)} tokens. Initializing bots...")

    worker_tasks = []
    for i, token in enumerate(tokens):
        if _shutdown_requested.is_set():
            break
        startup_stage = "application initialization / Telegram getMe"
        try:
            logger.info(f"🔹 Initializing Bot {i+1}...")

            app = (
                Application.builder()
                .token(token)
                # A slow file/metadata operation must not hold every other
                # user's update in the polling queue.
                .concurrent_updates(BatchAwareUpdateProcessor(32))
                .read_timeout(30)
                .write_timeout(30)
                .build()
            )

            register_handlers(app)

            if not await _initialize_bot_with_retries(app, i + 1):
                break
            startup_stage = "bot command menu setup"
            try:
                await asyncio.wait_for(
                    app.bot.set_my_commands(PUBLIC_BOT_COMMANDS),
                    timeout=5,
                )
            except Exception as error:
                logger.warning('Bot command menu setup skipped for bot %s (%s)', i + 1, type(error).__name__)
            startup_stage = "application start"
            await app.start()
            startup_stage = "interrupted batch recovery"
            await _recover_interrupted_batches(app)
            startup_stage = "Telegram polling startup"
            await app.updater.start_polling(drop_pending_updates=False)
            worker_tasks.append(asyncio.create_task(auto_delete_worker(app)))
            worker_tasks.append(asyncio.create_task(_batch_recovery_loop(app)))
            worker_tasks.append(asyncio.create_task(channel_ingest_worker(app)))
            apps.append(app)

            startup_stage = "bot identity verification"
            bot_info = await app.bot.get_me()
            logger.info(f"✅ Bot {i+1} Started: @{bot_info.username}")

        except Exception as e:
            safe_error = str(e).replace(str(token), "[REDACTED]")[:240]
            logger.error(
                "❌ Failed to start Bot %s during %s: %s: %s",
                i + 1,
                startup_stage,
                type(e).__name__,
                safe_error,
            )

    if not apps:
        logger.error("❌ No bots could be started.")
        _shutdown_requested.set()
        close_db_pool()
        return

    # Keep the Mini App route warm independently of Telegram updates. This is
    # intentionally one task for the process, not one per bot token.
    if apps:
        worker_tasks.append(asyncio.create_task(upcoming_reminder_worker(apps[0])))
        worker_tasks.append(asyncio.create_task(_batch_lease_heartbeat_loop()))
        relay_app = next(
            (app for app in apps if app.bot.token == GLOBAL_CHAT_RELAY_BOT_TOKEN),
            None,
        )
        if relay_app and GLOBAL_CHAT_GROUP_ID:
            worker_tasks.append(asyncio.create_task(global_chat_relay_worker(relay_app)))
        else:
            logger.error(
                'Global Chat relay is not running: its bot token is not among the configured bots '
                'or GLOBAL_CHAT_GROUP_ID is invalid.'
            )
    worker_tasks.append(asyncio.create_task(keep_miniapp_alive_worker()))
    worker_tasks.append(asyncio.create_task(_refresh_movie_metadata_worker()))
    _startup_complete.set()
    logger.info("✅ Startup complete; service is ready.")

    # =================================================================
    # 5. Keep Script Alive
    # =================================================================
    await stop_signal.wait()

    _startup_complete.clear()
    _shutdown_requested.set()
    logger.info("🛑 Graceful shutdown started.")
    for task in worker_tasks:
        task.cancel()
    if worker_tasks:
        try:
            await asyncio.wait_for(
                asyncio.gather(*worker_tasks, return_exceptions=True),
                timeout=10
            )
        except asyncio.TimeoutError:
            logger.error("❌ Background workers did not stop within 10 seconds.")

    for app in apps:
        try:
            await asyncio.wait_for(app.updater.stop(), timeout=10)
            await asyncio.wait_for(app.stop(), timeout=10)
            await asyncio.wait_for(app.shutdown(), timeout=10)
        except Exception as e:
            logger.error(f"Cleanup error: {e}")
    close_db_pool()
    logger.info("✅ Graceful shutdown complete.")


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        logger.error(f"Critical Error: {e}")
