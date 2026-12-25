"""Versioned PostgreSQL schema migrations for FlimfyBox."""

import logging
import os
from typing import Callable, Iterable, Tuple

import psycopg2

logger = logging.getLogger(__name__)

Migration = Tuple[int, Callable]


def _migration_1(conn):
    with conn.cursor() as cur:
        cur.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movies (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL UNIQUE,
                url TEXT NOT NULL DEFAULT '',
                file_id TEXT,
                is_unreleased BOOLEAN DEFAULT FALSE,
                imdb_id TEXT,
                poster_url TEXT,
                year INTEGER DEFAULT 0,
                genre TEXT,
                rating TEXT,
                description TEXT,
                category TEXT,
                seasons_data JSONB DEFAULT '{}'::jsonb
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS temp_links (
                token VARCHAR(50) PRIMARY KEY,
                movie_id INTEGER,
                movie_file_id INTEGER,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS miniapp_users (
                user_id BIGINT PRIMARY KEY,
                username TEXT,
                first_name TEXT,
                last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_watchlist (
                user_id BIGINT NOT NULL REFERENCES miniapp_users(user_id) ON DELETE CASCADE,
                movie_id INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (user_id, movie_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_ratings (
                id BIGSERIAL PRIMARY KEY,
                movie_id INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL REFERENCES miniapp_users(user_id) ON DELETE CASCADE,
                rating INTEGER NOT NULL CHECK (rating BETWEEN 1 AND 5),
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (movie_id, user_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_recommendation_events (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES miniapp_users(user_id) ON DELETE CASCADE,
                movie_id INTEGER REFERENCES movies(id) ON DELETE CASCADE,
                event_type TEXT NOT NULL,
                source TEXT NOT NULL,
                metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS global_chat_messages (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL REFERENCES miniapp_users(user_id) ON DELETE CASCADE,
                username TEXT,
                first_name TEXT,
                message TEXT NOT NULL CHECK (char_length(message) BETWEEN 1 AND 500),
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS auto_delete_queue (
                id SERIAL PRIMARY KEY,
                bot_username TEXT NOT NULL,
                chat_id BIGINT NOT NULL,
                message_id BIGINT NOT NULL,
                delete_at TIMESTAMP NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_files (
                id SERIAL PRIMARY KEY,
                movie_id INTEGER REFERENCES movies(id) ON DELETE CASCADE,
                quality TEXT NOT NULL,
                url TEXT,
                file_id TEXT,
                file_size TEXT,
                backup_map JSONB DEFAULT '{}'::jsonb,
                UNIQUE(movie_id, quality)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS sync_info (
                id SERIAL PRIMARY KEY,
                last_sync TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_requests (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                username TEXT,
                first_name TEXT,
                movie_title TEXT NOT NULL,
                requested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                notified BOOLEAN DEFAULT FALSE,
                group_id BIGINT,
                message_id BIGINT,
                priority BOOLEAN NOT NULL DEFAULT FALSE
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_aliases (
                id SERIAL PRIMARY KEY,
                movie_id INTEGER REFERENCES movies(id) ON DELETE CASCADE,
                alias TEXT NOT NULL,
                UNIQUE(movie_id, alias)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS channel_posts (
                id SERIAL PRIMARY KEY,
                movie_id INTEGER,
                channel_id BIGINT NOT NULL,
                message_id BIGINT NOT NULL,
                bot_username TEXT,
                posted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(channel_id, message_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_activity (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                username TEXT,
                first_name TEXT,
                chat_id BIGINT,
                chat_type TEXT,
                last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(user_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS trending_history (
                tmdb_id INTEGER PRIMARY KEY,
                title TEXT NOT NULL,
                media_type TEXT DEFAULT 'movie',
                popularity REAL DEFAULT 0,
                vote_average REAL DEFAULT 0,
                alerted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                posted_by TEXT DEFAULT NULL,
                status TEXT DEFAULT 'alerted',
                imdb_id TEXT DEFAULT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS trending_meta (
                id INTEGER PRIMARY KEY,
                last_check TIMESTAMP,
                locked_by TEXT DEFAULT NULL,
                lock_time TIMESTAMP DEFAULT NULL
            )
        """)


def _migration_2(conn):
    statements = (
        "ALTER TABLE temp_links ADD COLUMN IF NOT EXISTS movie_file_id INTEGER",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS imdb_id TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS poster_url TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS backdrop_poster_url TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS year INTEGER DEFAULT 0",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS genre TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS rating TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS description TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS category TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS content_type TEXT DEFAULT 'Movie'",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS language TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS extra_info TEXT",
        'ALTER TABLE movies ADD COLUMN IF NOT EXISTS "cast" TEXT',
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS trailer_key TEXT",
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS seasons_data JSONB DEFAULT '{}'::jsonb",
        "ALTER TABLE user_activity ADD COLUMN IF NOT EXISTS last_seen TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
        "ALTER TABLE user_activity ADD COLUMN IF NOT EXISTS chat_id BIGINT",
        "ALTER TABLE user_activity ADD COLUMN IF NOT EXISTS chat_type TEXT",
        "ALTER TABLE movie_files ADD COLUMN IF NOT EXISTS languages TEXT DEFAULT ''",
        "ALTER TABLE movie_files ADD COLUMN IF NOT EXISTS extra_info TEXT DEFAULT ''",
        "ALTER TABLE movie_files ADD COLUMN IF NOT EXISTS file_unique_id TEXT",
        "ALTER TABLE user_requests ADD COLUMN IF NOT EXISTS priority BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS caption TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS media_file_id TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS media_type TEXT DEFAULT 'photo'",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS keyboard_data TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS topic_id INTEGER",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS content_type TEXT DEFAULT 'movies'",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS is_restored BOOLEAN DEFAULT FALSE",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS restored_at TIMESTAMP",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS movie_name TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS imdb_id TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS tmdb_id TEXT",
        "ALTER TABLE channel_posts ADD COLUMN IF NOT EXISTS channel_name TEXT",
    )
    with conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def _migration_3(conn):
    statements = (
        """UPDATE movies
           SET content_type = CASE
               WHEN LOWER(COALESCE(content_type, '')) IN ('web series', 'tv series')
                   OR COALESCE(seasons_data, '{}'::jsonb) <> '{}'::jsonb
                   OR LOWER(COALESCE(category, '')) IN ('web series', 'tv series', 'tv show')
                   THEN 'Web Series'
               WHEN LOWER(CONCAT_WS(' ', category, genre, title)) ~ '(anime|animation|cartoon|manga)'
                   THEN 'Anime'
               ELSE 'Movie'
           END
           WHERE content_type IS NULL OR BTRIM(content_type) = ''""",
        "CREATE INDEX IF NOT EXISTS idx_movie_ratings_movie_id ON movie_ratings(movie_id)",
        "CREATE INDEX IF NOT EXISTS idx_movie_ratings_user_id ON movie_ratings(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_movies_content_type ON movies(content_type)",
        "CREATE INDEX IF NOT EXISTS idx_global_chat_created_at ON global_chat_messages(created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_delete_at ON auto_delete_queue (bot_username, delete_at)",
        "CREATE INDEX IF NOT EXISTS idx_movies_title ON movies (title)",
        "CREATE INDEX IF NOT EXISTS idx_movies_title_trgm ON movies USING gin (title gin_trgm_ops)",
        "CREATE INDEX IF NOT EXISTS idx_movies_title_norm_trgm ON movies USING gin (regexp_replace(LOWER(title), '[^a-z0-9]', '', 'g') gin_trgm_ops)",
        "CREATE INDEX IF NOT EXISTS idx_movies_imdb_id ON movies (imdb_id)",
        "CREATE INDEX IF NOT EXISTS idx_movies_year ON movies (year)",
        "CREATE INDEX IF NOT EXISTS idx_user_requests_movie_title ON user_requests (movie_title)",
        "CREATE INDEX IF NOT EXISTS idx_user_requests_user_id ON user_requests (user_id)",
        "CREATE INDEX IF NOT EXISTS idx_user_requests_priority ON user_requests (priority, requested_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_movie_aliases_alias ON movie_aliases (alias)",
        "CREATE INDEX IF NOT EXISTS idx_movie_aliases_alias_norm_trgm ON movie_aliases USING gin (regexp_replace(LOWER(alias), '[^a-z0-9]', '', 'g') gin_trgm_ops)",
        "CREATE INDEX IF NOT EXISTS idx_movie_files_movie_id ON movie_files (movie_id)",
        "CREATE INDEX IF NOT EXISTS idx_channel_posts_movie_id ON channel_posts (movie_id)",
        "CREATE INDEX IF NOT EXISTS idx_recommendation_events_user_created ON user_recommendation_events(user_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_recommendation_events_movie_type ON user_recommendation_events(movie_id, event_type)",
        "CREATE INDEX IF NOT EXISTS idx_recommendation_events_type_created ON user_recommendation_events(event_type, created_at DESC)",
    )
    with conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)
        cur.execute("""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'user_requests_unique_constraint') THEN
                    ALTER TABLE user_requests
                    ADD CONSTRAINT user_requests_unique_constraint UNIQUE (user_id, movie_title);
                END IF;
            END $$;
        """)
        cur.execute("""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'channel_posts_unique_idx') THEN
                    ALTER TABLE channel_posts ADD CONSTRAINT channel_posts_unique_idx UNIQUE (channel_id, message_id);
                END IF;
            END $$;
        """)
        cur.execute("""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'movies_title_unique') THEN
                    ALTER TABLE movies ADD CONSTRAINT movies_title_unique UNIQUE (title);
                END IF;
            END $$;
        """)
        cur.execute("""
            DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'movies_title_key') THEN
                    ALTER TABLE movies ADD CONSTRAINT movies_title_key UNIQUE (title);
                END IF;
            END $$;
        """)


def _migration_4(conn):
    with conn.cursor() as cur:
        cur.execute("ALTER TABLE movie_files DROP CONSTRAINT IF EXISTS movie_files_movie_id_quality_key")
        cur.execute("ALTER TABLE movie_files DROP CONSTRAINT IF EXISTS movie_files_unique_size")
        cur.execute("""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conname = 'movie_files_file_unique_id_key'
                ) THEN
                    ALTER TABLE movie_files
                    ADD CONSTRAINT movie_files_file_unique_id_key UNIQUE (file_unique_id);
                END IF;
            END $$;
        """)
        cur.execute("INSERT INTO trending_meta (id, last_check) VALUES (1, '2000-01-01') ON CONFLICT (id) DO NOTHING")


def _migration_5(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS user_upcoming_reminders (
                id SERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                tmdb_id TEXT NOT NULL,
                title TEXT NOT NULL,
                reminder_state TEXT NOT NULL DEFAULT 'set',
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (user_id, tmdb_id)
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_user_upcoming_reminders_user_id ON user_upcoming_reminders(user_id)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_user_upcoming_reminders_tmdb_id ON user_upcoming_reminders(tmdb_id)")


def _migration_6(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS upcoming_notifications (
                id BIGSERIAL PRIMARY KEY,
                user_id BIGINT NOT NULL,
                tmdb_id TEXT NOT NULL,
                movie_title TEXT NOT NULL,
                release_date DATE NOT NULL,
                notified_at TIMESTAMP NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (user_id, tmdb_id)
            )
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_upcoming_notifications_release_date ON upcoming_notifications(release_date)")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_upcoming_notifications_user_id ON upcoming_notifications(user_id)")


def _migration_7(conn):
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE movies
            SET content_type = CASE
                WHEN LOWER(COALESCE(content_type, '')) IN ('web series', 'tv series')
                    OR COALESCE(seasons_data, '{}'::jsonb) <> '{}'::jsonb
                    OR LOWER(COALESCE(category, '')) IN ('web series', 'tv series', 'tv show')
                    THEN 'Web Series'
                WHEN LOWER(CONCAT_WS(' ', category, genre, title)) ~ '(anime|animation|cartoon|manga)'
                    THEN 'Anime'
                ELSE 'Movie'
            END
            WHERE content_type IS NULL OR BTRIM(content_type) = ''
        """)


def _migration_8(conn):
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE upcoming_notifications
                ADD COLUMN IF NOT EXISTS release_notification_requested BOOLEAN NOT NULL DEFAULT TRUE,
                ADD COLUMN IF NOT EXISTS availability_notification_requested BOOLEAN NOT NULL DEFAULT FALSE,
                ADD COLUMN IF NOT EXISTS release_notified_at TIMESTAMP NULL,
                ADD COLUMN IF NOT EXISTS availability_notified_at TIMESTAMP NULL
        """)
        cur.execute("""
            UPDATE upcoming_notifications
            SET release_notified_at = notified_at
            WHERE release_notified_at IS NULL AND notified_at IS NOT NULL
        """)


def _migration_9(conn):
    """Allow duplicate display titles while keeping provider identities unique."""
    with conn.cursor() as cur:
        cur.execute("ALTER TABLE movies ADD COLUMN IF NOT EXISTS tmdb_id BIGINT")
        cur.execute("""
            DO $$
            BEGIN
                IF EXISTS (
                    SELECT 1
                    FROM pg_constraint
                    WHERE conname = 'movies_title_key'
                ) THEN
                    ALTER TABLE movies DROP CONSTRAINT movies_title_key;
                END IF;
                IF EXISTS (
                    SELECT 1
                    FROM pg_constraint
                    WHERE conname = 'movies_title_unique'
                ) THEN
                    ALTER TABLE movies DROP CONSTRAINT movies_title_unique;
                END IF;
            END
            $$;
        """)
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS movies_imdb_id_unique_idx
            ON movies (imdb_id)
            WHERE imdb_id IS NOT NULL AND BTRIM(imdb_id) <> ''
        """)
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS movies_tmdb_id_unique_idx
            ON movies (tmdb_id)
            WHERE tmdb_id IS NOT NULL
        """)
        cur.execute("CREATE INDEX IF NOT EXISTS idx_movies_tmdb_id ON movies (tmdb_id)")


def _migration_10(conn):
    """Make the Telegram file ID a database-enforced fallback identity."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS movie_files_file_id_unique_idx
            ON movie_files (file_id)
            WHERE file_id IS NOT NULL
        """)


def _migration_11(conn):
    """Ensure the movie_files Telegram file ID unique index exists."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS movie_files_file_id_unique_idx
            ON movie_files (file_id)
            WHERE file_id IS NOT NULL
        """)


def _migration_12(conn):
    """Persist accepted batch work and its recoverable per-file progress."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS ingestion_batches (
                id TEXT PRIMARY KEY,
                admin_id BIGINT NOT NULL,
                bot_id BIGINT,
                kind TEXT NOT NULL CHECK (kind IN ('movie', 'super')),
                status TEXT NOT NULL DEFAULT 'collecting'
                    CHECK (status IN (
                        'collecting', 'processing', 'completed',
                        'completed_with_errors', 'failed'
                    )),
                start_update_id BIGINT,
                closing_update_id BIGINT,
                movie_id BIGINT,
                movie_metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
                lease_owner TEXT,
                lease_until TIMESTAMPTZ,
                last_progress_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMPTZ
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS ingestion_batch_items (
                id BIGSERIAL PRIMARY KEY,
                batch_id TEXT NOT NULL REFERENCES ingestion_batches(id) ON DELETE CASCADE,
                update_id BIGINT NOT NULL,
                source_chat_id BIGINT NOT NULL,
                source_message_id BIGINT NOT NULL,
                media_type TEXT NOT NULL CHECK (media_type IN ('document', 'video')),
                file_id TEXT,
                file_unique_id TEXT,
                file_name TEXT NOT NULL DEFAULT '',
                file_size BIGINT NOT NULL DEFAULT 0,
                caption TEXT NOT NULL DEFAULT '',
                evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
                state TEXT NOT NULL DEFAULT 'pending'
                    CHECK (state IN (
                        'pending', 'processing', 'succeeded',
                        'skipped', 'failed', 'unrecoverable'
                    )),
                stage TEXT NOT NULL DEFAULT 'accepted'
                    CHECK (stage IN (
                        'accepted', 'identity_reconciliation', 'metadata_lookup',
                        'movie_db_committed', 'storage_copying',
                        'storage_copied', 'file_db_committed',
                        'posting', 'completed'
                    )),
                attempts INTEGER NOT NULL DEFAULT 0,
                lease_owner TEXT,
                lease_until TIMESTAMPTZ,
                retry_after_at TIMESTAMPTZ,
                movie_id BIGINT,
                movie_file_id BIGINT,
                storage_map JSONB NOT NULL DEFAULT '{}'::jsonb,
                storage_pending_chat BIGINT,
                error_class TEXT,
                error_detail TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (batch_id, update_id)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_ingestion_batches_recovery
            ON ingestion_batches (status, lease_until)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_ingestion_batch_items_recovery
            ON ingestion_batch_items (batch_id, state, stage, update_id)
        """)


def _migration_13(conn):
    """Index one- and two-character autocomplete without a catalogue scan."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_movies_title_prefix
            ON movies (LOWER(title) text_pattern_ops)
        """)


def _migration_14(conn):
    """Index the punctuation-insensitive title expression used by autocomplete."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_movies_title_norm_prefix
            ON movies (
                regexp_replace(LOWER(title), '[^a-z0-9]', '', 'g') text_pattern_ops
            )
        """)


def _migration_15(conn):
    """Store one editable, first-party FlimfyBox review per member and title."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_reviews (
                id BIGSERIAL PRIMARY KEY,
                movie_id INTEGER NOT NULL REFERENCES movies(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL REFERENCES miniapp_users(user_id) ON DELETE CASCADE,
                review TEXT NOT NULL CHECK (char_length(btrim(review)) BETWEEN 20 AND 800),
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (movie_id, user_id)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_movie_reviews_movie_updated
            ON movie_reviews (movie_id, updated_at DESC, id DESC)
        """)


def _migration_16(conn):
    """Bridge Mini App Global Chat messages with a Telegram group."""
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'miniapp'
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD COLUMN IF NOT EXISTS telegram_chat_id BIGINT
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD COLUMN IF NOT EXISTS telegram_message_id BIGINT
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD COLUMN IF NOT EXISTS client_message_id UUID
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            DROP CONSTRAINT IF EXISTS global_chat_messages_message_check
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD CONSTRAINT global_chat_messages_message_length_check
            CHECK (char_length(message) BETWEEN 1 AND 4096)
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD CONSTRAINT global_chat_messages_telegram_message_unique
            UNIQUE (telegram_chat_id, telegram_message_id)
        """)
        cur.execute("""
            ALTER TABLE global_chat_messages
            ADD CONSTRAINT global_chat_messages_client_message_unique
            UNIQUE (user_id, client_message_id)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_global_chat_user_created
            ON global_chat_messages (user_id, created_at DESC, id DESC)
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS global_chat_relay_outbox (
                message_id BIGINT PRIMARY KEY
                    REFERENCES global_chat_messages(id) ON DELETE CASCADE,
                status TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'retry', 'sent', 'failed')),
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                locked_at TIMESTAMPTZ,
                last_error TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_global_chat_relay_due
            ON global_chat_relay_outbox (status, next_attempt_at, message_id)
        """)


def _migration_17(conn):
    """Track opt-in availability alerts for titles saved to My List."""
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE user_watchlist
                ADD COLUMN IF NOT EXISTS availability_notification_requested BOOLEAN NOT NULL DEFAULT FALSE,
                ADD COLUMN IF NOT EXISTS availability_notified_at TIMESTAMP NULL,
                ADD COLUMN IF NOT EXISTS availability_notification_attempts INTEGER NOT NULL DEFAULT 0,
                ADD COLUMN IF NOT EXISTS availability_notification_next_attempt_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                ADD COLUMN IF NOT EXISTS availability_notification_lease_until TIMESTAMP NULL,
                ADD COLUMN IF NOT EXISTS availability_notification_last_error TEXT NULL
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_watchlist_availability_due
            ON user_watchlist (availability_notification_next_attempt_at, created_at)
            WHERE availability_notification_requested
              AND availability_notified_at IS NULL
        """)


def _migration_18(conn):
    """Store Telegram profile photos for Global Chat participants."""
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE miniapp_users
            ADD COLUMN IF NOT EXISTS photo_url TEXT
        """)


def _migration_19(conn):
    """Persist priority status for requests boosted by Watch Streak rewards."""
    with conn.cursor() as cur:
        cur.execute("""
            ALTER TABLE user_requests
            ADD COLUMN IF NOT EXISTS priority BOOLEAN NOT NULL DEFAULT FALSE
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_user_requests_priority
            ON user_requests (priority, requested_at DESC)
        """)


def _migration_20(conn):
    """Persist provider snapshots, review cache status, and resumable metadata refreshes."""
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_provider_metadata_cache (
                provider TEXT NOT NULL CHECK (provider IN ('tmdb', 'imdb')),
                provider_item_id VARCHAR(32) NOT NULL,
                media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'tv')),
                payload JSONB NOT NULL,
                fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (provider, provider_item_id, media_type)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_provider_ratings_cache (
                provider TEXT NOT NULL CHECK (provider IN ('tmdb', 'imdb')),
                provider_item_id VARCHAR(32) NOT NULL,
                media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'tv')),
                score NUMERIC(4, 2) NOT NULL CHECK (score >= 0 AND score <= 10),
                votes TEXT,
                via TEXT NOT NULL,
                fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (provider, provider_item_id, media_type)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_provider_reviews_cache (
                provider TEXT NOT NULL CHECK (provider IN ('tmdb')),
                provider_item_id VARCHAR(32) NOT NULL,
                media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'tv')),
                review_id VARCHAR(100) NOT NULL,
                author TEXT NOT NULL,
                content TEXT NOT NULL,
                rating NUMERIC(4, 2),
                review_url TEXT NOT NULL DEFAULT '',
                provider_created_at TIMESTAMPTZ,
                fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (provider, provider_item_id, media_type, review_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_provider_review_sync (
                provider TEXT NOT NULL CHECK (provider IN ('tmdb')),
                provider_item_id VARCHAR(32) NOT NULL,
                media_type TEXT NOT NULL CHECK (media_type IN ('movie', 'tv')),
                status TEXT NOT NULL CHECK (status IN ('success', 'error')),
                review_count INTEGER NOT NULL DEFAULT 0 CHECK (review_count >= 0),
                fetched_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                last_success_at TIMESTAMPTZ,
                last_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMPTZ NOT NULL,
                last_error TEXT,
                PRIMARY KEY (provider, provider_item_id, media_type)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS movie_metadata_sync (
                movie_id INTEGER PRIMARY KEY REFERENCES movies(id) ON DELETE CASCADE,
                status TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'success', 'skipped', 'error')),
                attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
                next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                lease_until TIMESTAMPTZ,
                last_checked_at TIMESTAMPTZ,
                last_success_at TIMESTAMPTZ,
                last_error TEXT,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_movie_metadata_sync_due
            ON movie_metadata_sync (next_attempt_at, lease_until, movie_id)
        """)
        for table_name in (
            "movie_provider_metadata_cache",
            "movie_provider_ratings_cache",
            "movie_provider_reviews_cache",
            "movie_provider_review_sync",
            "movie_metadata_sync",
        ):
            cur.execute(f"ALTER TABLE {table_name} ENABLE ROW LEVEL SECURITY")
        cur.execute("""
            INSERT INTO movie_metadata_sync
                (movie_id, status, attempts, next_attempt_at, updated_at)
            SELECT id, 'pending', 0, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            FROM movies
            ON CONFLICT (movie_id) DO NOTHING
        """)


def _migration_21(conn):
    """Enable RLS across all audited public tables and revoke direct anon/authenticated grants."""
    from services.rls_audit import build_rls_remediation_statements

    with conn.cursor() as cur:
        for statement in build_rls_remediation_statements():
            cur.execute(statement)


def _migration_22(conn):
    """Create dedicated durable checkpoint tables for Batch18 400-file automation (isolated from SuperBatch)."""
    from services.rls_audit import build_rls_remediation_statements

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
                error_class TEXT,
                error_detail TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (batch_id, item_index)
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_batch18_jobs_admin_created
            ON batch18_jobs (admin_id, created_at DESC)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_batch18_job_items_batch_state
            ON batch18_job_items (batch_id, state, item_index)
        """)
        for statement in build_rls_remediation_statements(("batch18_jobs", "batch18_job_items")):
            cur.execute(statement)


def _migration_23(conn):
    """Add batch_mode column to t2t_channels tables so channels marked batch18 use /batch18."""
    from services.rls_audit import validate_table_identifier

    with conn.cursor() as cur:
        for table_name in ("t2t_channels", "t2t_channels_test"):
            safe_table = validate_table_identifier(table_name)
            cur.execute("SELECT to_regclass(%s)", (f"public.{safe_table}",))
            row = cur.fetchone()
            if not row or row[0] is None:
                continue
            cur.execute(
                f"ALTER TABLE public.{safe_table} "
                "ADD COLUMN IF NOT EXISTS batch_mode text NULL DEFAULT 'normal'::text"
            )
            constraint_name = f"{safe_table}_batch_mode_check"
            cur.execute(
                "SELECT 1 FROM pg_constraint WHERE conname = %s",
                (constraint_name,),
            )
            if cur.fetchone() is None:
                cur.execute(
                    f"ALTER TABLE public.{safe_table} "
                    f"ADD CONSTRAINT {constraint_name} "
                    "CHECK (batch_mode = ANY (ARRAY['normal'::text, 'batch18'::text]))"
                )


def _migration_24(conn):
    """Create distributed Inbox/Storage Channel ingestion queue, locks, and worker fleet tables."""
    from services.rls_audit import build_rls_remediation_statements

    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS channel_ingest_queue (
                id BIGSERIAL PRIMARY KEY,
                mode TEXT NOT NULL CHECK (mode IN ('normal', 'adult')),
                inbox_chat_id BIGINT NOT NULL,
                inbox_message_id BIGINT NOT NULL,
                media_type TEXT NOT NULL DEFAULT 'document',
                file_unique_id TEXT,
                file_id TEXT,
                file_name TEXT NOT NULL DEFAULT '',
                file_size BIGINT NOT NULL DEFAULT 0,
                caption TEXT NOT NULL DEFAULT '',
                forward_title TEXT NOT NULL DEFAULT '',
                group_key TEXT NOT NULL DEFAULT '',
                detected_title TEXT NOT NULL DEFAULT '',
                detected_year TEXT NOT NULL DEFAULT '',
                state TEXT NOT NULL DEFAULT 'pending'
                    CHECK (state IN (
                        'pending', 'claimed', 'retry_wait', 'completed',
                        'duplicate', 'downgrade_blocked', 'skipped_junk',
                        'dead_letter', 'cancelled'
                    )),
                stage TEXT NOT NULL DEFAULT 'queued',
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL DEFAULT 6,
                next_retry_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                movie_id BIGINT,
                movie_file_id BIGINT,
                storage_map JSONB NOT NULL DEFAULT '{}'::jsonb,
                posted_channel_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
                leased_by TEXT,
                lease_token TEXT,
                lease_expires_at TIMESTAMPTZ,
                error_class TEXT,
                error_detail TEXT,
                ingested_by_bot TEXT,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                completed_at TIMESTAMPTZ,
                UNIQUE (inbox_chat_id, inbox_message_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS channel_ingest_locks (
                lock_key TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                lease_token TEXT NOT NULL,
                acquired_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMPTZ NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS channel_ingest_workers (
                worker_id TEXT PRIMARY KEY,
                bot_username TEXT NOT NULL DEFAULT '',
                bot_id BIGINT,
                modes TEXT NOT NULL DEFAULT 'normal,adult',
                status TEXT NOT NULL DEFAULT 'idle',
                current_group TEXT NOT NULL DEFAULT '',
                processed_count INTEGER NOT NULL DEFAULT 0,
                failed_count INTEGER NOT NULL DEFAULT 0,
                last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_channel_ingest_queue_ready
            ON channel_ingest_queue (mode, state, next_retry_at, group_key, created_at)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_channel_ingest_queue_lease
            ON channel_ingest_queue (state, lease_expires_at)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_channel_ingest_queue_file_uid
            ON channel_ingest_queue (file_unique_id)
            WHERE file_unique_id IS NOT NULL
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_channel_ingest_locks_expires
            ON channel_ingest_locks (expires_at)
        """)
        for statement in build_rls_remediation_statements(
            ("channel_ingest_queue", "channel_ingest_locks", "channel_ingest_workers")
        ):
            cur.execute(statement)


def _migration_25(conn):
    """Add durable storage_map JSONB checkpoint column to batch18_job_items."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.batch18_job_items')")
        row = cur.fetchone()
        if row and row[0] is not None:
            cur.execute("""
                ALTER TABLE batch18_job_items
                ADD COLUMN IF NOT EXISTS storage_map JSONB NOT NULL DEFAULT '{}'::jsonb
            """)


def _migration_26(conn):
    """Add independent archival, metadata, and publish tracking columns to channel_ingest_queue."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.channel_ingest_queue')")
        row = cur.fetchone()
        if row and row[0] is not None:
            cur.execute("""
                ALTER TABLE channel_ingest_queue
                    ADD COLUMN IF NOT EXISTS storage_status TEXT NOT NULL DEFAULT 'pending',
                    ADD COLUMN IF NOT EXISTS main_storage_status TEXT NOT NULL DEFAULT 'pending',
                    ADD COLUMN IF NOT EXISTS backup_storage_status TEXT NOT NULL DEFAULT 'pending',
                    ADD COLUMN IF NOT EXISTS metadata_status TEXT NOT NULL DEFAULT 'pending',
                    ADD COLUMN IF NOT EXISTS publish_status TEXT NOT NULL DEFAULT 'pending',
                    ADD COLUMN IF NOT EXISTS storage_attempts INTEGER NOT NULL DEFAULT 0,
                    ADD COLUMN IF NOT EXISTS metadata_attempts INTEGER NOT NULL DEFAULT 0,
                    ADD COLUMN IF NOT EXISTS metadata_error_class TEXT,
                    ADD COLUMN IF NOT EXISTS metadata_error_detail TEXT
            """)
            cur.execute("""
                UPDATE channel_ingest_queue
                SET storage_status = CASE
                        WHEN COALESCE(stage, '') LIKE 'storage_review_required:%'
                          OR COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                            THEN 'storage_review_required'
                        WHEN jsonb_typeof(storage_map) = 'object'
                          AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) >= 2
                            THEN 'fully_archived'
                        WHEN jsonb_typeof(storage_map) = 'object'
                          AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) = 1
                            THEN CASE
                                WHEN COALESCE(error_class, '') = 'PrimaryStorageUnavailable'
                                    THEN 'backup_saved'
                                ELSE 'main_saved'
                            END
                        WHEN state = 'completed' THEN 'fully_archived'
                        WHEN state = 'retry_wait' AND COALESCE(stage, '') = 'storage_copying' THEN 'storage_retry'
                        WHEN state = 'dead_letter' AND COALESCE(stage, '') = 'storage_copying' THEN 'storage_failed'
                        ELSE storage_status
                    END,
                    main_storage_status = CASE
                        WHEN COALESCE(stage, '') LIKE 'storage_review_required:%'
                          OR COALESCE(stage, '') LIKE 'storage_copy_pending:%'
                            THEN CASE
                                WHEN jsonb_typeof(storage_map) = 'object'
                                  AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) >= 1
                                    THEN 'saved'
                                ELSE 'review_required'
                            END
                        WHEN COALESCE(error_class, '') = 'PrimaryStorageUnavailable' THEN 'failed'
                        WHEN state = 'completed'
                          OR (jsonb_typeof(storage_map) = 'object'
                              AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) >= 1)
                            THEN 'saved'
                        ELSE main_storage_status
                    END,
                    backup_storage_status = CASE
                        WHEN jsonb_typeof(storage_map) = 'object'
                          AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) >= 2
                            THEN 'saved'
                        WHEN COALESCE(error_class, '') = 'PrimaryStorageUnavailable'
                          AND jsonb_typeof(storage_map) = 'object'
                          AND (SELECT COUNT(*) FROM jsonb_object_keys(storage_map)) >= 1
                            THEN 'saved'
                        WHEN COALESCE(error_class, '') = 'BackupChannelPermanentError' THEN 'failed'
                        ELSE backup_storage_status
                    END,
                    metadata_status = CASE
                        WHEN movie_id IS NOT NULL THEN 'resolved'
                        WHEN COALESCE(error_class, '') = 'AmbiguousMovieIdentity'
                          OR COALESCE(stage, '') = 'metadata_review_required'
                            THEN 'review_required'
                        WHEN COALESCE(stage, '') IN ('metadata_lookup', 'metadata_pending')
                          AND state = 'dead_letter'
                            THEN 'failed'
                        WHEN COALESCE(stage, '') IN ('metadata_lookup', 'metadata_pending')
                          AND state = 'retry_wait'
                            THEN 'retry_wait'
                        ELSE metadata_status
                    END,
                    publish_status = CASE
                        WHEN state = 'completed' THEN 'posted'
                        WHEN state IN ('duplicate', 'downgrade_blocked', 'skipped_junk', 'cancelled') THEN 'skipped'
                        WHEN COALESCE(stage, '') = 'file_db_committed'
                          AND state IN ('retry_wait', 'dead_letter')
                            THEN 'failed'
                        ELSE publish_status
                    END
                WHERE storage_status = 'pending'
                  AND metadata_status = 'pending'
                  AND publish_status = 'pending'
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_channel_ingest_queue_storage_meta
                ON channel_ingest_queue (storage_status, metadata_status, state)
            """)


def _migration_27(conn):
    """Separate Unrated (18+ OTT) titles via movies.content_tier and isolate Explicit videos in adult_videos."""
    from services.rls_audit import build_rls_remediation_statements

    with conn.cursor() as cur:
        # 1. Explicit 3-tier tagging on movies (standard vs unrated 18+ OTT)
        cur.execute("""
            ALTER TABLE movies
            ADD COLUMN IF NOT EXISTS content_tier TEXT NOT NULL DEFAULT 'standard'
        """)
        cur.execute("""
            DO $$
            BEGIN
                IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint WHERE conname = 'movies_content_tier_check'
                ) THEN
                    ALTER TABLE movies
                    ADD CONSTRAINT movies_content_tier_check
                    CHECK (content_tier IN ('standard', 'unrated', 'explicit'));
                END IF;
            END
            $$;
        """)
        cur.execute("""
            UPDATE movies
            SET content_tier = 'unrated'
            WHERE content_tier = 'standard'
              AND (
                  LOWER(COALESCE(category, '')) IN ('adult', 'unrated', '18+', 'erotic', 'adult ott')
                  OR LOWER(COALESCE(category, '')) LIKE '%adult%'
                  OR LOWER(COALESCE(category, '')) LIKE '%unrated%'
              )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_movies_content_tier
            ON movies (content_tier, id DESC)
        """)

        # 2. Dedicated isolated table for Explicit Adult Videos (never mixed into standard movies/search)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS adult_videos (
                id SERIAL PRIMARY KEY,
                title TEXT NOT NULL,
                duration_seconds INTEGER NOT NULL DEFAULT 0,
                file_size TEXT NOT NULL DEFAULT '',
                quality TEXT NOT NULL DEFAULT '',
                tags TEXT NOT NULL DEFAULT '',
                category TEXT NOT NULL DEFAULT 'General',
                language TEXT NOT NULL DEFAULT '',
                thumbnail_file_id TEXT,
                storage_url TEXT NOT NULL DEFAULT '',
                file_id TEXT,
                file_unique_id TEXT UNIQUE,
                backup_map JSONB NOT NULL DEFAULT '{}'::jsonb,
                views INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_adult_videos_created_at
            ON adult_videos (created_at DESC, id DESC)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_adult_videos_views
            ON adult_videos (views DESC, id DESC)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_adult_videos_title_trgm
            ON adult_videos USING gin (title gin_trgm_ops)
        """)
        cur.execute("""
            CREATE INDEX IF NOT EXISTS idx_adult_videos_tags_trgm
            ON adult_videos USING gin (tags gin_trgm_ops)
        """)

        # 3. Allow one-time secure temp_links to deliver isolated adult_videos to Telegram PM
        cur.execute("""
            ALTER TABLE temp_links
            ADD COLUMN IF NOT EXISTS adult_video_id INTEGER REFERENCES adult_videos(id) ON DELETE CASCADE
        """)

        # 4. Extend channel_ingest_queue.mode to support 'explicit' alongside 'normal' and 'adult'
        cur.execute("SELECT to_regclass('public.channel_ingest_queue')")
        queue_row = cur.fetchone()
        if queue_row and queue_row[0] is not None:
            cur.execute("""
                ALTER TABLE channel_ingest_queue
                DROP CONSTRAINT IF EXISTS channel_ingest_queue_mode_check
            """)
            cur.execute("""
                ALTER TABLE channel_ingest_queue
                ADD CONSTRAINT channel_ingest_queue_mode_check
                CHECK (mode IN ('normal', 'adult', 'explicit'))
            """)

        for statement in build_rls_remediation_statements(("adult_videos",)):
            cur.execute(statement)


def _migration_28(conn):
    """Add rich metadata columns (poster_url, backdrop_url, description, performers, studio, year) to adult_videos."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.adult_videos')")
        row = cur.fetchone()
        if row and row[0] is not None:
            cur.execute("""
                ALTER TABLE adult_videos
                    ADD COLUMN IF NOT EXISTS poster_url TEXT NOT NULL DEFAULT '',
                    ADD COLUMN IF NOT EXISTS backdrop_url TEXT NOT NULL DEFAULT '',
                    ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '',
                    ADD COLUMN IF NOT EXISTS performers TEXT NOT NULL DEFAULT '',
                    ADD COLUMN IF NOT EXISTS studio TEXT NOT NULL DEFAULT '',
                    ADD COLUMN IF NOT EXISTS year INTEGER
            """)


def _migration_29(conn):
    """Add tmdb_id, imdb_id, and status tracking columns + indexes to user_requests."""
    with conn.cursor() as cur:
        cur.execute("SELECT to_regclass('public.user_requests')")
        row = cur.fetchone()
        if row and row[0] is not None:
            cur.execute("""
                ALTER TABLE public.user_requests
                    ADD COLUMN IF NOT EXISTS tmdb_id BIGINT,
                    ADD COLUMN IF NOT EXISTS imdb_id TEXT,
                    ADD COLUMN IF NOT EXISTS status TEXT NOT NULL DEFAULT 'pending'
            """)
            cur.execute("""
                DO $$
                BEGIN
                  IF NOT EXISTS (
                    SELECT 1 FROM pg_constraint
                    WHERE conname = 'user_requests_status_check'
                      AND conrelid = 'public.user_requests'::regclass
                  ) THEN
                    ALTER TABLE public.user_requests
                      ADD CONSTRAINT user_requests_status_check
                      CHECK (status IN ('pending', 'fulfilled', 'rejected', 'upcoming'));
                  END IF;
                END $$;
            """)
            cur.execute("""
                UPDATE public.user_requests
                SET status = 'fulfilled'
                WHERE notified = TRUE AND status = 'pending'
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_user_requests_status_requested_at
                ON public.user_requests (status, requested_at DESC)
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_user_requests_tmdb_id
                ON public.user_requests (tmdb_id)
                WHERE tmdb_id IS NOT NULL
            """)
            cur.execute("""
                CREATE INDEX IF NOT EXISTS idx_user_requests_imdb_id_lower
                ON public.user_requests (LOWER(imdb_id))
                WHERE imdb_id IS NOT NULL AND imdb_id <> ''
            """)


MIGRATIONS: Tuple[Migration, ...] = (
    (1, _migration_1),
    (2, _migration_2),
    (3, _migration_3),
    (4, _migration_4),
    (5, _migration_5),
    (6, _migration_6),
    (7, _migration_7),
    (8, _migration_8),
    (9, _migration_9),
    (10, _migration_10),
    (11, _migration_11),
    (12, _migration_12),
    (13, _migration_13),
    (14, _migration_14),
    (15, _migration_15),
    (16, _migration_16),
    (17, _migration_17),
    (18, _migration_18),
    (19, _migration_19),
    (20, _migration_20),
    (21, _migration_21),
    (22, _migration_22),
    (23, _migration_23),
    (24, _migration_24),
    (25, _migration_25),
    (26, _migration_26),
    (27, _migration_27),
    (28, _migration_28),
    (29, _migration_29),
)


def run_migrations(database_url: str) -> None:
    if not database_url:
        raise ValueError("DATABASE_URL is not set.")
    versions = [version for version, _ in MIGRATIONS]
    if len(versions) != len(set(versions)):
        raise ValueError("Duplicate migration version detected.")
    conn = psycopg2.connect(database_url)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS schema_migrations (
                    version INTEGER PRIMARY KEY,
                    applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
            """)
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("SELECT version FROM schema_migrations")
            applied = {row[0] for row in cur.fetchall()}
        for version, migration in sorted(MIGRATIONS, key=lambda item: item[0]):
            if version in applied:
                continue
            try:
                migration(conn)
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO schema_migrations (version) VALUES (%s)",
                        (version,),
                    )
                conn.commit()
                logger.info("Applied database migration %s", version)
            except Exception:
                conn.rollback()
                raise
    finally:
        conn.close()
