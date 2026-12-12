import crypto from 'node:crypto';
import { Pool } from 'pg';
import type { CatalogMovie, MovieFile } from './catalog.ts';
import { resolveDataMode } from './contracts.ts';
import type { DataMode } from './contracts.ts';
import { logEvent } from './logger.ts';
import type { AppUser, ChatMessage } from './store.ts';

let pool: Pool | null = null;
let dbConnected = false;
let lastDbError: string | null = null;
let hasContentTierColumn = false;
let hasAdultVideosTable = false;
let hasAdultVideosRichColumns = false;

function getDatabaseUrl(): string {
  if (String(process.env.APP_DATA_MODE || '').trim().toLowerCase() === 'demo') {
    return '';
  }
  const usePooler = String(process.env.USE_POOLER || 'true').toLowerCase() !== 'false';
  const poolerUrl = (process.env.DATABASE_POOLER_URL || '').trim();
  const directUrl = (process.env.DATABASE_URL || '').trim();
  return (usePooler ? poolerUrl || directUrl : directUrl || poolerUrl);
}

export function initDatabasePool(): Pool | null {
  const connectionString = getDatabaseUrl();
  if (!connectionString) {
    dbConnected = false;
    lastDbError = null;
    logEvent('info', 'db_pool_skipped', { mode: 'demo' });
    return null;
  }
  if (pool) return pool;

  const requiresSsl =
    connectionString.includes('supabase.com') ||
    connectionString.includes('sslmode=require') ||
    process.env.DB_SSL === 'true';

  pool = new Pool({
    connectionString,
    max: Number(process.env.NODE_DB_POOL_MAX || '10'),
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
    query_timeout: 6_000,
    keepAlive: true,
    ssl: requiresSsl ? { rejectUnauthorized: false } : undefined,
  });

  pool.on('error', (err) => {
    lastDbError = err.message;
    logEvent('warn', 'db_pool_idle_client_error', { error: err });
  });

  return pool;
}

async function probeThreeTierSchema(activePool: Pool): Promise<{
  hasContentTier: boolean;
  hasAdultVideos: boolean;
  hasAdultVideosRich: boolean;
}> {
  const [colRes, tblRes, richRes] = await Promise.all([
    activePool.query(
      `SELECT 1 FROM information_schema.columns
       WHERE table_schema = 'public' AND table_name = 'movies' AND column_name = 'content_tier'
       LIMIT 1`,
    ),
    activePool.query(
      `SELECT 1 FROM information_schema.tables
       WHERE table_schema = 'public' AND table_name = 'adult_videos'
       LIMIT 1`,
    ),
    activePool.query(
      `SELECT 1 FROM information_schema.columns
       WHERE table_schema = 'public' AND table_name = 'adult_videos' AND column_name = 'poster_url'
       LIMIT 1`,
    ),
  ]);
  return {
    hasContentTier: (colRes.rowCount || 0) > 0,
    hasAdultVideos: (tblRes.rowCount || 0) > 0,
    hasAdultVideosRich: (richRes.rowCount || 0) > 0,
  };
}

async function ensureThreeTierSchema(activePool: Pool): Promise<void> {
  try {
    const initial = await probeThreeTierSchema(activePool);
    hasContentTierColumn = initial.hasContentTier;
    hasAdultVideosTable = initial.hasAdultVideos;
    hasAdultVideosRichColumns = initial.hasAdultVideosRich;
    if (hasContentTierColumn && hasAdultVideosTable && hasAdultVideosRichColumns) {
      return;
    }

    // Attempt idempotent DDL matching Python migrations 27 & 28 so the Node server
    // works even if started before the Python bot runs run_migrations().
    if (!hasContentTierColumn) {
      await activePool.query(
        "ALTER TABLE movies ADD COLUMN IF NOT EXISTS content_tier TEXT NOT NULL DEFAULT 'standard'",
      );
      await activePool.query(`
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
      `);
      await activePool.query(`
        UPDATE movies
        SET content_tier = 'unrated'
        WHERE content_tier = 'standard'
          AND (
            LOWER(COALESCE(category, '')) IN ('adult', 'unrated', '18+', 'erotic', 'adult ott')
            OR LOWER(COALESCE(category, '')) LIKE '%adult%'
            OR LOWER(COALESCE(category, '')) LIKE '%unrated%'
          )
      `);
      await activePool.query(
        'CREATE INDEX IF NOT EXISTS idx_movies_content_tier ON movies (content_tier, id DESC)',
      );
    }

    if (!hasAdultVideosTable) {
      await activePool.query(`
        CREATE TABLE IF NOT EXISTS adult_videos (
          id SERIAL PRIMARY KEY,
          title TEXT NOT NULL,
          poster_url TEXT NOT NULL DEFAULT '',
          backdrop_url TEXT NOT NULL DEFAULT '',
          description TEXT NOT NULL DEFAULT '',
          performers TEXT NOT NULL DEFAULT '',
          studio TEXT NOT NULL DEFAULT '',
          year INTEGER,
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
      `);
      await activePool.query(
        'CREATE INDEX IF NOT EXISTS idx_adult_videos_created_at ON adult_videos (created_at DESC, id DESC)',
      );
      await activePool.query(
        'CREATE INDEX IF NOT EXISTS idx_adult_videos_views ON adult_videos (views DESC, id DESC)',
      );
      await activePool.query(
        'ALTER TABLE temp_links ADD COLUMN IF NOT EXISTS adult_video_id INTEGER REFERENCES adult_videos(id) ON DELETE CASCADE',
      );
      try {
        await activePool.query('ALTER TABLE adult_videos ENABLE ROW LEVEL SECURITY');
      } catch {
        // Ignore if role cannot alter RLS; Python migration 27 enforces full RLS remediation.
      }
    } else if (!hasAdultVideosRichColumns) {
      await activePool.query(`
        ALTER TABLE adult_videos
          ADD COLUMN IF NOT EXISTS poster_url TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS backdrop_url TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS performers TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS studio TEXT NOT NULL DEFAULT '',
          ADD COLUMN IF NOT EXISTS year INTEGER
      `);
    }

    const verified = await probeThreeTierSchema(activePool);
    hasContentTierColumn = verified.hasContentTier;
    hasAdultVideosTable = verified.hasAdultVideos;
    hasAdultVideosRichColumns = verified.hasAdultVideosRich;
    logEvent('info', 'db_three_tier_schema_ready', {
      has_content_tier: hasContentTierColumn,
      has_adult_videos: hasAdultVideosTable,
      has_adult_videos_rich: hasAdultVideosRichColumns,
    });
  } catch (err) {
    // Re-probe so we know exact schema capabilities and safely fall back if DDL is disallowed.
    try {
      const probed = await probeThreeTierSchema(activePool);
      hasContentTierColumn = probed.hasContentTier;
      hasAdultVideosTable = probed.hasAdultVideos;
      hasAdultVideosRichColumns = probed.hasAdultVideosRich;
    } catch {
      hasContentTierColumn = false;
      hasAdultVideosTable = false;
      hasAdultVideosRichColumns = false;
    }
    logEvent('warn', 'db_three_tier_schema_bootstrap_fallback', {
      error: err,
      has_content_tier: hasContentTierColumn,
      has_adult_videos: hasAdultVideosTable,
      has_adult_videos_rich: hasAdultVideosRichColumns,
    });
  }
}

export async function verifyDatabaseConnection(): Promise<boolean> {
  const activePool = initDatabasePool();
  if (!activePool) return false;
  try {
    await activePool.query('SELECT 1');
    dbConnected = true;
    lastDbError = null;
    await ensureThreeTierSchema(activePool);
    logEvent('info', 'db_connected', { mode: getActiveDataMode() });
    return true;
  } catch (err) {
    dbConnected = false;
    lastDbError = err instanceof Error ? err.message : String(err);
    logEvent('warn', 'db_connect_failed', { error: err, fallback: 'in_memory' });
    return false;
  }
}

export function isDatabaseActive(): boolean {
  return Boolean(pool && dbConnected);
}

export function getActiveDataMode(): DataMode {
  return resolveDataMode(isDatabaseActive());
}

export function getDatabaseStatus(): {
  connected: boolean;
  configured: boolean;
  data_mode: DataMode;
  last_error: string | null;
} {
  return {
    connected: dbConnected,
    configured: Boolean(getDatabaseUrl()),
    data_mode: getActiveDataMode(),
    last_error: lastDbError,
  };
}

// ---------- Shared Download Token Storage (Python <-> Node temp_links) ----------

export interface DownloadTokenResult {
  token: string;
  storage: 'postgres' | 'memory';
  expires_in_seconds: number;
}

export async function verifyMovieAndFileInDb(
  movieId: number,
  movieFileId: number | null,
): Promise<{ movieExists: boolean; fileExists: boolean } | null> {
  if (!isDatabaseActive() || !pool) return null;
  const movieRes = await pool.query('SELECT id FROM movies WHERE id = $1 LIMIT 1', [movieId]);
  if (movieRes.rowCount === 0) {
    return { movieExists: false, fileExists: false };
  }
  if (movieFileId === null) {
    return { movieExists: true, fileExists: true };
  }
  const fileRes = await pool.query(
    'SELECT id FROM movie_files WHERE id = $1 AND movie_id = $2 LIMIT 1',
    [movieFileId, movieId],
  );
  return { movieExists: true, fileExists: (fileRes.rowCount || 0) > 0 };
}

/**
 * Inserts a short-lived `tmp_<hex>` download token into PostgreSQL `temp_links`
 * so the Python Telegram bot `/start tmp_...` handler resolves and delivers
 * the exact movie/file seamlessly.
 */
export async function persistDownloadTokenInDb(
  movieId: number,
  movieFileId: number | null,
): Promise<DownloadTokenResult | null> {
  if (!isDatabaseActive() || !pool) return null;
  const token = `tmp_${crypto.randomBytes(8).toString('hex')}`;
  await pool.query("DELETE FROM temp_links WHERE created_at < NOW() - INTERVAL '10 minutes'");
  await pool.query(
    'INSERT INTO temp_links (token, movie_id, movie_file_id, created_at) VALUES ($1, $2, $3, NOW())',
    [token, movieId, movieFileId],
  );
  return {
    token,
    storage: 'postgres',
    expires_in_seconds: 600,
  };
}

export async function verifyExplicitVideoInDb(videoId: number): Promise<boolean | null> {
  if (!isDatabaseActive() || !pool) return null;
  if (!hasAdultVideosTable) return false;
  const res = await pool.query('SELECT id FROM adult_videos WHERE id = $1 LIMIT 1', [videoId]);
  return (res.rowCount || 0) > 0;
}

export async function persistExplicitDownloadTokenInDb(
  videoId: number,
): Promise<DownloadTokenResult | null> {
  if (!isDatabaseActive() || !pool || !hasAdultVideosTable) return null;
  const token = `tmp_${crypto.randomBytes(8).toString('hex')}`;
  await pool.query("DELETE FROM temp_links WHERE created_at < NOW() - INTERVAL '10 minutes'");
  await pool.query(
    'INSERT INTO temp_links (token, movie_id, movie_file_id, adult_video_id, created_at) VALUES ($1, NULL, NULL, $2, NOW())',
    [token, videoId],
  );
  return {
    token,
    storage: 'postgres',
    expires_in_seconds: 600,
  };
}

// ---------- PostgreSQL Catalog Read Helpers ----------

const UNRATED_CATEGORIES_SQL =
  "('adult', 'unrated', '18+', '18+ ott', 'adult/18+', 'erotic', 'adult ott')";

function getStandardCatalogFilterSql(alias = 'm'): string {
  const categoryExclusion = `LOWER(COALESCE(${alias}.category, '')) NOT IN ${UNRATED_CATEGORIES_SQL}`;
  if (!hasContentTierColumn) {
    return categoryExclusion;
  }
  return `(COALESCE(${alias}.content_tier, 'standard') = 'standard' AND ${categoryExclusion})`;
}

function getUnratedCatalogFilterSql(alias = 'm'): string {
  const categoryInclusion = `LOWER(COALESCE(${alias}.category, '')) IN ${UNRATED_CATEGORIES_SQL}`;
  if (!hasContentTierColumn) {
    return categoryInclusion;
  }
  return `(COALESCE(${alias}.content_tier, 'standard') = 'unrated' OR ${categoryInclusion})`;
}

function isMissingContentTierError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err || '');
  return msg.toLowerCase().includes('content_tier');
}

export interface ExplicitVideoItem {
  id: number;
  title: string;
  poster_url: string;
  backdrop_url: string;
  description: string;
  performers: string;
  studio: string;
  year: number | null;
  duration_seconds: number;
  duration_label: string;
  file_size: string;
  quality: string;
  tags: string;
  tag_list: string[];
  category: string;
  language: string;
  views: number;
  created_at: string | null;
}

function sanitizeImageUrl(raw: unknown): string {
  const value = String(raw || '').trim();
  if (!value || value === 'N/A') return '';
  if (/^https?:\/\//i.test(value) || value.startsWith('/static/')) {
    return value;
  }
  return '';
}

function formatDurationSeconds(totalSeconds: number): string {
  const sec = Math.max(0, Math.floor(Number(totalSeconds) || 0));
  if (sec <= 0) return '';
  const hours = Math.floor(sec / 3600);
  const mins = Math.floor((sec % 3600) / 60);
  const rem = sec % 60;
  if (hours > 0) {
    return `${hours}:${String(mins).padStart(2, '0')}:${String(rem).padStart(2, '0')}`;
  }
  return `${String(mins).padStart(2, '0')}:${String(rem).padStart(2, '0')}`;
}

function normalizeSeasonsData(
  raw: unknown,
): Record<string, Array<{ ep: number; title: string }>> {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {};
  const result: Record<string, Array<{ ep: number; title: string }>> = {};
  for (const [seasonKey, episodes] of Object.entries(raw as Record<string, unknown>)) {
    if (!Array.isArray(episodes)) continue;
    result[seasonKey] = episodes.map((item, idx) => {
      if (item && typeof item === 'object') {
        const rec = item as Record<string, unknown>;
        return {
          ep: Number(rec.ep ?? rec.episode_number ?? idx + 1) || idx + 1,
          title: String(rec.title ?? rec.name ?? `Episode ${idx + 1}`),
        };
      }
      return { ep: idx + 1, title: String(item ?? `Episode ${idx + 1}`) };
    });
  }
  return result;
}

function mapMovieRowToCatalogMovie(
  row: Record<string, unknown>,
  files: MovieFile[],
  isAvailable: boolean,
): CatalogMovie {
  const poster = String(row.poster_url || '');
  const backdrop = String(row.backdrop_poster_url || poster || '');
  const rawType = String(row.content_type || 'Movie').toLowerCase();
  const contentType: 'Movie' | 'Web Series' =
    rawType.includes('series') || rawType.includes('tv') || rawType.includes('show')
      ? 'Web Series'
      : 'Movie';
  const numericRating = Number.parseFloat(String(row.rating || '0'));

  return {
    id: Number(row.id),
    tmdb_id: row.tmdb_id ? Number(row.tmdb_id) : 0,
    imdb_id: row.imdb_id ? String(row.imdb_id) : '',
    title: String(row.title || 'Untitled'),
    year: Number(row.year || 0),
    image: poster && poster !== 'N/A' ? poster : '/static/miniapp/poster-placeholder.svg',
    backdrop: backdrop && backdrop !== 'N/A' ? backdrop : '/static/miniapp/poster-placeholder.svg',
    rating: String(row.rating || 'N/A'),
    tmdb_rating: Number.isFinite(numericRating) ? numericRating : 0,
    tmdb_votes: 0,
    imdb_votes: '',
    genre: String(row.genre || 'Drama'),
    category: String(row.category || 'Movies'),
    language: String(row.language || 'Hindi'),
    content_type: contentType,
    description: String(row.description || ''),
    cast: String(row.cast_list || ''),
    trailer_key: row.trailer_key ? String(row.trailer_key) : null,
    seasons_data: normalizeSeasonsData(row.seasons_data),
    files,
    created_at: row.created_at ? new Date(String(row.created_at)).toISOString() : new Date().toISOString(),
    is_available: isAvailable,
    is_unreleased: Boolean(row.is_unreleased),
    audience_reviews: [],
  };
}

export async function fetchCatalogMovieFromDb(movieId: number): Promise<CatalogMovie | null> {
  if (!isDatabaseActive() || !pool) return null;
  const sql = `
    SELECT m.id, m.tmdb_id, m.imdb_id, m.title, m.year, m.poster_url, m.backdrop_poster_url,
           m.rating, m.genre, m.category, m.language, m.content_type, m.description,
           m."cast" AS cast_list, m.trailer_key, m.seasons_data, m.created_at,
           m.is_unreleased,
           (COALESCE(NULLIF(m.url, ''), NULLIF(m.file_id, '')) IS NOT NULL) AS has_root_file,
           COALESCE(
             (
               SELECT json_agg(
                 json_build_object(
                   'id', mf.id,
                   'quality', COALESCE(mf.quality, 'HD'),
                   'file_size', COALESCE(mf.file_size, ''),
                   'extra_info', COALESCE(mf.extra_info, '')
                 )
                 ORDER BY mf.id ASC
               )
               FROM movie_files mf
               WHERE mf.movie_id = m.id
                 AND (NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL)
             ),
             '[]'::json
           ) AS files_json
    FROM movies m
    WHERE m.id = $1
    LIMIT 1
  `;

  let lastErr: unknown = null;
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const res = await pool.query(sql, [movieId]);
      if (res.rowCount === 0) return null;
      const row = res.rows[0] as Record<string, unknown>;
      const rawFiles = Array.isArray(row.files_json) ? (row.files_json as Array<Record<string, unknown>>) : [];
      const files: MovieFile[] = rawFiles.map((f) => ({
        id: Number(f.id),
        quality: String(f.quality || 'HD'),
        size: String(f.file_size || ''),
        extra_info: String(f.extra_info || ''),
      }));
      const isAvailable = Boolean(row.has_root_file) || files.length > 0;
      return mapMovieRowToCatalogMovie(row, files, isAvailable);
    } catch (err) {
      lastErr = err;
      if (attempt === 0) {
        logEvent('warn', 'db_movie_detail_retry', { movie_id: movieId, error: err });
        continue;
      }
    }
  }
  throw lastErr;
}

export async function fetchCatalogPageFromDb(options: {
  page: number;
  limit: number;
  search?: string;
  category?: string;
  availability?: string;
}): Promise<{ movies: CatalogMovie[]; total: number } | null> {
  if (!isDatabaseActive() || !pool) return null;

  const buildQuery = () => {
    const conditions: string[] = [getStandardCatalogFilterSql('m')];
    const params: unknown[] = [];

    if (options.search) {
      params.push(`%${options.search}%`);
      conditions.push(`m.title ILIKE $${params.length}`);
    }
    if (options.category && options.category.toLowerCase() !== 'all') {
      params.push(options.category);
      conditions.push(`LOWER(COALESCE(m.category, '')) = LOWER($${params.length})`);
    }
    if (options.availability === 'available') {
      conditions.push('EXISTS (SELECT 1 FROM movie_files mf WHERE mf.movie_id = m.id)');
    } else if (options.availability === 'unavailable') {
      conditions.push('NOT EXISTS (SELECT 1 FROM movie_files mf WHERE mf.movie_id = m.id)');
    }

    const whereSql = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
    const offset = (options.page - 1) * options.limit;
    params.push(options.limit + 1, offset);

    const sql = `SELECT m.id, m.tmdb_id, m.imdb_id, m.title, m.year, m.poster_url, m.backdrop_poster_url,
                m.rating, m.genre, m.category, m.language, m.content_type, m.description,
                m."cast" AS cast_list, m.trailer_key, m.seasons_data, m.created_at,
                m.is_unreleased,
                EXISTS (SELECT 1 FROM movie_files mf WHERE mf.movie_id = m.id) AS has_files
         FROM movies m
         ${whereSql}
         ORDER BY m.id DESC
         LIMIT $${params.length - 1} OFFSET $${params.length}`;
    return { sql, params, offset };
  };

  for (let attempt = 0; attempt < 2; attempt += 1) {
    const { sql, params, offset } = buildQuery();
    try {
      const listRes = await pool.query(sql, params);
      const hasMore = listRes.rows.length > options.limit;
      const pageRows = hasMore ? listRes.rows.slice(0, options.limit) : listRes.rows;
      const movies: CatalogMovie[] = pageRows.map((row: Record<string, unknown>) =>
        mapMovieRowToCatalogMovie(row, [], Boolean(row.has_files)),
      );

      return {
        movies,
        total: offset + movies.length + (hasMore ? 1 : 0),
      };
    } catch (err) {
      if (isMissingContentTierError(err)) {
        hasContentTierColumn = false;
      }
      if (attempt === 0) {
        logEvent('warn', 'db_catalog_page_retry', { error: err, page: options.page, limit: options.limit });
        continue;
      }
      logEvent('warn', 'db_catalog_page_failed', { error: err, page: options.page, limit: options.limit });
      return null;
    }
  }
  return null;
}

export async function searchCatalogInDb(options: {
  query: string;
  normalizedQuery: string;
  autocomplete: boolean;
  limit: number;
}): Promise<CatalogMovie[] | null> {
  if (!isDatabaseActive() || !pool) return null;
  const { query, normalizedQuery, autocomplete, limit } = options;
  const params = autocomplete
    ? [`${normalizedQuery}%`, limit]
    : [`%${query}%`, `%${query.replace(/\s+/g, '%')}%`, normalizedQuery, `%${normalizedQuery}%`, limit];

  for (let attempt = 0; attempt < 2; attempt += 1) {
    const standardFilter = getStandardCatalogFilterSql('m');
    const sql = autocomplete
      ? `SELECT m.id, m.tmdb_id, m.imdb_id, m.title, m.year, m.poster_url, m.backdrop_poster_url,
                m.rating, m.genre, m.category, m.language, m.content_type, m.description,
                m."cast" AS cast_list, m.trailer_key, m.seasons_data, m.created_at,
                m.is_unreleased,
                (
                  COALESCE(NULLIF(m.url, ''), NULLIF(m.file_id, '')) IS NOT NULL
                  OR EXISTS (
                    SELECT 1 FROM movie_files mf
                    WHERE mf.movie_id = m.id
                      AND (NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL)
                  )
                ) AS has_files
         FROM movies m
         WHERE ${standardFilter}
           AND regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g') LIKE $1
         ORDER BY m.year DESC NULLS LAST, LOWER(m.title), m.id DESC
         LIMIT $2`
      : `SELECT m.id, m.tmdb_id, m.imdb_id, m.title, m.year, m.poster_url, m.backdrop_poster_url,
                m.rating, m.genre, m.category, m.language, m.content_type, m.description,
                m."cast" AS cast_list, m.trailer_key, m.seasons_data, m.created_at,
                m.is_unreleased,
                (
                  COALESCE(NULLIF(m.url, ''), NULLIF(m.file_id, '')) IS NOT NULL
                  OR EXISTS (
                    SELECT 1 FROM movie_files mf
                    WHERE mf.movie_id = m.id
                      AND (NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL)
                  )
                ) AS has_files
         FROM movies m
         WHERE ${standardFilter}
           AND (
             m.title ILIKE $1
             OR m.title ILIKE $2
             OR ($3 <> '' AND regexp_replace(LOWER(m.title), '[^a-z0-9]', '', 'g') LIKE $4)
           )
         ORDER BY m.year DESC NULLS LAST, m.id DESC
         LIMIT $5`;

    try {
      const res = await pool.query(sql, params);
      return res.rows.map((row: Record<string, unknown>) =>
        mapMovieRowToCatalogMovie(row, [], Boolean(row.has_files)),
      );
    } catch (err) {
      if (attempt === 0 && isMissingContentTierError(err)) {
        hasContentTierColumn = false;
        continue;
      }
      logEvent('warn', 'db_catalog_search_failed', { error: err });
      return null;
    }
  }
  return null;
}

const KNOWN_UNRATED_PLATFORMS: ReadonlyArray<readonly [string, string]> = [
  ['ullu', 'Ullu'],
  ['atrangii', 'Atrangii'],
  ['primeshots', 'PrimeShots'],
  ['woow', 'WOOW'],
  ['9redmovies', '9RedMovies'],
  ['mastram', 'Mastram'],
  ['rabbit', 'Rabbit'],
  ['kooku', 'Kooku'],
  ['moodx', 'MoodX'],
  ['voovi', 'Voovi'],
  ['altbalaji', 'ALTBalaji'],
  ['besharams', 'Besharams'],
  ['hunters', 'Hunters'],
  ['nuefliks', 'Nuefliks'],
  ['hotshots', 'HotShots'],
  ['primeplay', 'PrimePlay'],
  ['hitprime', 'HitPrime'],
  ['boommovies', 'BoomMovies'],
  ['fliz', 'Fliz'],
  ['jalva', 'Jalva'],
  ['kangan', 'Kangan'],
  ['hulchul', 'Hulchul'],
  ['chikooflix', 'Chikooflix'],
  ['balloons', 'Balloons'],
  ['neonx', 'NeonX'],
  ['kahaniplay', 'Kahani Play'],
  ['jugnu', 'Jugnu'],
  ['xprime', 'XPrime'],
];

const UNRATED_PLATFORM_CANONICAL: Record<string, string> = {
  ...Object.fromEntries(KNOWN_UNRATED_PLATFORMS),
  altt: 'ALTBalaji',
  rabbitmovies: 'Rabbit',
  rabbitapp: 'Rabbit',
  primeshot: 'PrimeShots',
  hotshot: 'HotShots',
  woowott: 'WOOW',
  '9red': '9RedMovies',
  flizmovies: 'Fliz',
  kanganapp: 'Kangan',
  primeplayapp: 'PrimePlay',
  moodxvip: 'MoodX',
};

const OTT_DESC_REGEX =
  /(?:released\s+on\s+(?:the\s+)?|streaming\s+on\s+(?:the\s+)?|available\s+on\s+(?:the\s+)?)([A-Za-z0-9][A-Za-z0-9 .+\-&]{1,28}?)\s+OTT(?:\s+platform)?/i;

export function canonicalizeOttPlatform(rawName: string): string {
  const cleaned = String(rawName || '')
    .replace(/\s+/g, ' ')
    .replace(/^[\s\-:|,.]+|[\s\-:|,.]+$/g, '');
  if (!cleaned) return '';
  const slug = cleaned.toLowerCase().replace(/[^a-z0-9]/g, '');
  if (!slug || ['ott', 'platform', 'adult', 'unrated', 'webseries', 'movie', 'hindi'].includes(slug)) {
    return '';
  }
  return UNRATED_PLATFORM_CANONICAL[slug] || cleaned.slice(0, 32);
}

export function extractUnratedOttPlatform(
  description = '',
  extraInfo = '',
  genre = '',
  title = '',
): string {
  const descText = String(description || '');
  const match = descText.match(OTT_DESC_REGEX);
  if (match && match[1]) {
    const canon = canonicalizeOttPlatform(match[1]);
    if (canon) return canon;
  }
  const combined = `${extraInfo || ''} ${descText} ${genre || ''} ${title || ''}`;
  const normalized = combined.toLowerCase().replace(/[^a-z0-9]+/g, ' ');
  const compact = combined.toLowerCase().replace(/[^a-z0-9]/g, '');
  for (const [slug, label] of KNOWN_UNRATED_PLATFORMS) {
    if (slug.length <= 4) {
      if (new RegExp(`\\b${slug}\\b`).test(normalized)) {
        return label;
      }
    } else if (compact.includes(slug)) {
      return label;
    }
  }
  return '';
}

const UNRATED_TV_SQL =
  "(LOWER(COALESCE(m.content_type, '')) IN ('web series', 'tv series') OR LOWER(COALESCE(m.category, '')) = 'web series' OR (m.seasons_data IS NOT NULL AND m.seasons_data <> '{}'::jsonb))";

export async function fetchUnratedPlatformsFromDb(
  type: 'all' | 'movies' | 'tv' = 'all',
): Promise<{ platforms: string[]; counts: Record<string, number> } | null> {
  if (!isDatabaseActive() || !pool) return null;

  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const conditions: string[] = [getUnratedCatalogFilterSql('m')];
      if (type === 'tv') {
        conditions.push(UNRATED_TV_SQL);
      } else if (type === 'movies') {
        conditions.push(`NOT ${UNRATED_TV_SQL}`);
      }
      const sql = `
        SELECT m.title, COALESCE(m.extra_info, '') AS extra_info,
               COALESCE(m.genre, '') AS genre, COALESCE(m.description, '') AS description
        FROM movies m
        WHERE ${conditions.join(' AND ')}
      `;
      const res = await pool.query(sql);
      const counts: Record<string, number> = {};
      for (const row of res.rows as Array<Record<string, unknown>>) {
        const platform = extractUnratedOttPlatform(
          String(row.description || ''),
          String(row.extra_info || ''),
          String(row.genre || ''),
          String(row.title || ''),
        );
        if (platform) {
          counts[platform] = (counts[platform] || 0) + 1;
        }
      }
      const platforms = Object.entries(counts)
        .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
        .map(([label]) => label);
      return { platforms, counts };
    } catch (err) {
      if (attempt === 0 && isMissingContentTierError(err)) {
        hasContentTierColumn = false;
        continue;
      }
      logEvent('warn', 'db_unrated_platforms_failed', { error: err });
      return null;
    }
  }
  return null;
}

export async function fetchUnratedPageFromDb(options: {
  page: number;
  limit: number;
  platform?: string;
  type?: 'all' | 'movies' | 'tv';
  search?: string;
}): Promise<{
  items: Array<CatalogMovie & { extra_info: string; content_tier: string; ott_platform: string }>;
  hasMore: boolean;
} | null> {
  if (!isDatabaseActive() || !pool) return null;

  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const conditions: string[] = [getUnratedCatalogFilterSql('m')];
      const params: unknown[] = [];

      if (options.platform && options.platform.toLowerCase() !== 'all') {
        const rawPlat = options.platform.trim();
        const compactPlat = rawPlat.toLowerCase().replace(/[^a-z0-9]/g, '');
        params.push(`%${rawPlat}%`);
        const pIdx = params.length;
        params.push(`%${compactPlat || rawPlat.toLowerCase()}%`);
        const pNormIdx = params.length;
        conditions.push(
          `(
            COALESCE(m.extra_info, '') ILIKE $${pIdx}
            OR COALESCE(m.genre, '') ILIKE $${pIdx}
            OR COALESCE(m.title, '') ILIKE $${pIdx}
            OR COALESCE(m.description, '') ILIKE $${pIdx}
            OR regexp_replace(LOWER(COALESCE(m.description, '') || ' ' || COALESCE(m.extra_info, '')), '[^a-z0-9]', '', 'g') LIKE $${pNormIdx}
            OR EXISTS (
              SELECT 1 FROM movie_files mf
              WHERE mf.movie_id = m.id
                AND (
                  COALESCE(mf.extra_info, '') ILIKE $${pIdx}
                  OR regexp_replace(LOWER(COALESCE(mf.extra_info, '')), '[^a-z0-9]', '', 'g') LIKE $${pNormIdx}
                )
            )
          )`,
        );
      }
      if (options.search) {
        params.push(`%${options.search}%`);
        const qIdx = params.length;
        conditions.push(
          `(m.title ILIKE $${qIdx} OR COALESCE(m.extra_info, '') ILIKE $${qIdx} OR COALESCE(m.genre, '') ILIKE $${qIdx} OR COALESCE(m.description, '') ILIKE $${qIdx})`,
        );
      }
      if (options.type === 'tv') {
        conditions.push(UNRATED_TV_SQL);
      } else if (options.type === 'movies') {
        conditions.push(`NOT ${UNRATED_TV_SQL}`);
      }

      const offset = (options.page - 1) * options.limit;
      params.push(options.limit + 1, offset);

      const sql = `
        SELECT m.id, m.tmdb_id, m.imdb_id, m.title, m.year, m.poster_url, m.backdrop_poster_url,
               m.rating, m.genre, m.category, m.language, m.content_type, m.description,
               m."cast" AS cast_list, m.trailer_key, m.seasons_data, m.created_at,
               m.is_unreleased, COALESCE(m.extra_info, '') AS extra_info,
               (
                 COALESCE(NULLIF(m.url, ''), NULLIF(m.file_id, '')) IS NOT NULL
                 OR EXISTS (
                   SELECT 1 FROM movie_files mf
                   WHERE mf.movie_id = m.id
                     AND (NULLIF(mf.url, '') IS NOT NULL OR NULLIF(mf.file_id, '') IS NOT NULL)
                 )
               ) AS has_files
        FROM movies m
        WHERE ${conditions.join(' AND ')}
        ORDER BY m.updated_at DESC NULLS LAST, m.id DESC
        LIMIT $${params.length - 1} OFFSET $${params.length}
      `;
      const res = await pool.query(sql, params);
      const hasMore = res.rows.length > options.limit;
      const rows = hasMore ? res.rows.slice(0, options.limit) : res.rows;
      const items = rows.map((row: Record<string, unknown>) => {
        const extraInfo = String(row.extra_info || '');
        const ottPlatform = extractUnratedOttPlatform(
          String(row.description || ''),
          extraInfo,
          String(row.genre || ''),
          String(row.title || ''),
        );
        return {
          ...mapMovieRowToCatalogMovie(row, [], Boolean(row.has_files)),
          extra_info: extraInfo,
          content_tier: 'unrated',
          ott_platform: ottPlatform,
        };
      });
      return { items, hasMore };
    } catch (err) {
      if (attempt === 0 && isMissingContentTierError(err)) {
        hasContentTierColumn = false;
        continue;
      }
      logEvent('warn', 'db_unrated_page_failed', { error: err });
      return null;
    }
  }
  return null;
}

export async function fetchExplicitTagsFromDb(): Promise<{
  tags: string[];
  counts: Record<string, number>;
} | null> {
  if (!isDatabaseActive() || !pool) return null;
  if (!hasAdultVideosTable) return { tags: [], counts: {} };
  try {
    const studioCol = hasAdultVideosRichColumns ? "COALESCE(studio, '') AS studio," : "'' AS studio,";
    const res = await pool.query(
      `SELECT COALESCE(tags, '') AS tags, COALESCE(language, '') AS language,
              COALESCE(category, '') AS category, ${studioCol}
              COALESCE(quality, '') AS quality
       FROM adult_videos`,
    );
    const counts: Record<string, number> = {};
    const canonicalByLower = new Map<string, string>();
    const addToken = (raw: string) => {
      const cleaned = raw.replace(/\s+/g, ' ').trim();
      if (!cleaned || cleaned.length > 32) return;
      const key = cleaned.toLowerCase();
      if (['general', 'other', 'unknown', 'n/a', 'none'].includes(key)) return;
      const label = canonicalByLower.get(key) || cleaned;
      if (!canonicalByLower.has(key)) canonicalByLower.set(key, label);
      counts[label] = (counts[label] || 0) + 1;
    };

    for (const row of res.rows as Array<Record<string, unknown>>) {
      const rowSeen = new Set<string>();
      const pushUnique = (raw: string) => {
        const cleaned = raw.replace(/\s+/g, ' ').trim();
        const key = cleaned.toLowerCase();
        if (!cleaned || rowSeen.has(key)) return;
        rowSeen.add(key);
        addToken(cleaned);
      };
      for (const part of String(row.tags || '').split(/[,/|]+/)) pushUnique(part);
      for (const part of String(row.language || '').split(/[,/|]+/)) pushUnique(part);
      if (row.studio) pushUnique(String(row.studio));
      if (row.category) pushUnique(String(row.category));
    }

    const tags = Object.entries(counts)
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .map(([label]) => label);
    return { tags, counts };
  } catch (err) {
    logEvent('warn', 'db_explicit_tags_failed', { error: err });
    return null;
  }
}

export async function fetchExplicitVideosFromDb(options: {
  page: number;
  limit: number;
  tag?: string;
  search?: string;
  sort?: 'latest' | 'popular';
}): Promise<{ items: ExplicitVideoItem[]; hasMore: boolean } | null> {
  if (!isDatabaseActive() || !pool) return null;
  if (!hasAdultVideosTable) {
    return { items: [], hasMore: false };
  }

  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const conditions: string[] = [];
      const params: unknown[] = [];

      if (options.tag && options.tag.toLowerCase() !== 'all') {
        params.push(`%${options.tag}%`);
        const tIdx = params.length;
        if (hasAdultVideosRichColumns) {
          conditions.push(
            `(COALESCE(tags, '') ILIKE $${tIdx} OR COALESCE(language, '') ILIKE $${tIdx} OR COALESCE(category, '') ILIKE $${tIdx} OR COALESCE(studio, '') ILIKE $${tIdx} OR COALESCE(quality, '') ILIKE $${tIdx})`,
          );
        } else {
          conditions.push(
            `(COALESCE(tags, '') ILIKE $${tIdx} OR COALESCE(language, '') ILIKE $${tIdx} OR COALESCE(category, '') ILIKE $${tIdx} OR COALESCE(quality, '') ILIKE $${tIdx})`,
          );
        }
      }
      if (options.search) {
        params.push(`%${options.search}%`);
        const qIdx = params.length;
        if (hasAdultVideosRichColumns) {
          conditions.push(
            `(title ILIKE $${qIdx} OR COALESCE(tags, '') ILIKE $${qIdx} OR COALESCE(performers, '') ILIKE $${qIdx} OR COALESCE(studio, '') ILIKE $${qIdx} OR COALESCE(description, '') ILIKE $${qIdx} OR COALESCE(language, '') ILIKE $${qIdx})`,
          );
        } else {
          conditions.push(`(title ILIKE $${qIdx} OR COALESCE(tags, '') ILIKE $${qIdx} OR COALESCE(language, '') ILIKE $${qIdx})`);
        }
      }
      const whereSql = conditions.length ? `WHERE ${conditions.join(' AND ')}` : '';
      const orderSql =
        options.sort === 'popular'
          ? 'ORDER BY COALESCE(views, 0) DESC, id DESC'
          : 'ORDER BY created_at DESC NULLS LAST, id DESC';
      const offset = (options.page - 1) * options.limit;
      params.push(options.limit + 1, offset);

      const richColsSql = hasAdultVideosRichColumns
        ? "COALESCE(poster_url, '') AS poster_url, COALESCE(backdrop_url, '') AS backdrop_url, COALESCE(description, '') AS description, COALESCE(performers, '') AS performers, COALESCE(studio, '') AS studio, year,"
        : "'' AS poster_url, '' AS backdrop_url, '' AS description, '' AS performers, '' AS studio, NULL::integer AS year,";

      const sql = `
        SELECT id, title, ${richColsSql}
               duration_seconds, file_size, quality, tags,
               category, language, views, created_at
        FROM adult_videos
        ${whereSql}
        ${orderSql}
        LIMIT $${params.length - 1} OFFSET $${params.length}
      `;
      const res = await pool.query(sql, params);
      const hasMore = res.rows.length > options.limit;
      const rows = hasMore ? res.rows.slice(0, options.limit) : res.rows;
      const items: ExplicitVideoItem[] = rows.map((row: Record<string, unknown>) => {
        const tagsStr = String(row.tags || '').trim();
        const dur = Number(row.duration_seconds || 0);
        const posterUrl = sanitizeImageUrl(row.poster_url);
        const backdropUrl = sanitizeImageUrl(row.backdrop_url) || posterUrl;
        const yearNum = row.year !== null && row.year !== undefined && Number(row.year) > 0 ? Number(row.year) : null;
        return {
          id: Number(row.id),
          title: String(row.title || 'Explicit Video'),
          poster_url: posterUrl,
          backdrop_url: backdropUrl,
          description: String(row.description || '').trim(),
          performers: String(row.performers || '').trim(),
          studio: String(row.studio || '').trim(),
          year: yearNum,
          duration_seconds: dur,
          duration_label: formatDurationSeconds(dur),
          file_size: String(row.file_size || '').trim(),
          quality: String(row.quality || 'HD').trim(),
          tags: tagsStr,
          tag_list: tagsStr ? tagsStr.split(',').map((t) => t.trim()).filter(Boolean) : [],
          category: String(row.category || 'Explicit').trim(),
          language: String(row.language || '').trim(),
          views: Number(row.views || 0),
          created_at: row.created_at ? new Date(String(row.created_at)).toISOString() : null,
        };
      });
      return { items, hasMore };
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err || '');
      if (attempt === 0 && msg.toLowerCase().includes('poster_url')) {
        hasAdultVideosRichColumns = false;
        continue;
      }
      if (msg.toLowerCase().includes('adult_videos')) {
        hasAdultVideosTable = false;
        return { items: [], hasMore: false };
      }
      logEvent('warn', 'db_explicit_videos_failed', { error: err });
      return null;
    }
  }
  return null;
}

// ---------- PostgreSQL Global Chat Storage ----------

export async function ensureMiniappUserInDb(user: AppUser): Promise<void> {
  if (!isDatabaseActive() || !pool || user.id === 0) return;
  await pool.query(
    `INSERT INTO miniapp_users (user_id, username, first_name, photo_url, last_seen)
     VALUES ($1, $2, $3, $4, NOW())
     ON CONFLICT (user_id) DO UPDATE
       SET username = COALESCE(NULLIF(EXCLUDED.username, ''), miniapp_users.username),
           first_name = COALESCE(NULLIF(EXCLUDED.first_name, ''), miniapp_users.first_name),
           photo_url = COALESCE(NULLIF(EXCLUDED.photo_url, ''), miniapp_users.photo_url),
           last_seen = NOW()`,
    [user.id, user.username || '', user.first_name || 'Member', user.photo_url || ''],
  );
}

export async function fetchGlobalChatFromDb(afterId: number | null): Promise<ChatMessage[] | null> {
  if (!isDatabaseActive() || !pool) return null;
  const query =
    afterId !== null && Number.isFinite(afterId) && afterId >= 0
      ? {
          text: `SELECT g.id, g.user_id, g.username, g.first_name, g.message, g.created_at,
                        COALESCE(g.source, 'miniapp') AS source,
                        COALESCE(g.client_message_id::text, '') AS client_id,
                        CASE
                          WHEN COALESCE(g.source, 'miniapp') = 'telegram' OR g.telegram_message_id IS NOT NULL THEN 'sent'
                          ELSE 'pending'
                        END AS relay_status,
                        COALESCE(mu.photo_url, '') AS photo_url
                 FROM global_chat_messages g
                 LEFT JOIN miniapp_users mu ON mu.user_id = g.user_id
                 WHERE g.id > $1
                 ORDER BY g.id ASC
                 LIMIT 100`,
          values: [afterId],
        }
      : {
          text: `SELECT recent.id, recent.user_id, recent.username, recent.first_name,
                        recent.message, recent.created_at,
                        COALESCE(recent.source, 'miniapp') AS source,
                        COALESCE(recent.client_message_id::text, '') AS client_id,
                        CASE
                          WHEN COALESCE(recent.source, 'miniapp') = 'telegram' OR recent.telegram_message_id IS NOT NULL THEN 'sent'
                          ELSE 'pending'
                        END AS relay_status,
                        COALESCE(mu.photo_url, '') AS photo_url
                 FROM (
                   SELECT * FROM global_chat_messages ORDER BY id DESC LIMIT 80
                 ) recent
                 LEFT JOIN miniapp_users mu ON mu.user_id = recent.user_id
                 ORDER BY recent.id ASC`,
          values: [],
        };

  const res = await pool.query(query.text, query.values);
  return res.rows.map((r: Record<string, unknown>) => ({
    id: Number(r.id),
    user_id: Number(r.user_id),
    username: String(r.username || ''),
    first_name: String(r.first_name || 'Community member'),
    message: String(r.message || ''),
    created_at: r.created_at ? new Date(String(r.created_at)).toISOString() : new Date().toISOString(),
    source: r.source === 'telegram' ? 'telegram' : 'miniapp',
    client_id: String(r.client_id || ''),
    relay_status: r.relay_status === 'pending' ? 'pending' : 'sent',
    photo_url: String(r.photo_url || ''),
  }));
}

export async function insertGlobalChatInDb(params: {
  user: AppUser;
  message: string;
  clientId: string;
  relayStatus: 'sent' | 'pending';
  telegramChatId: string | null;
  telegramMessageId: number | null;
}): Promise<ChatMessage | null> {
  if (!isDatabaseActive() || !pool) return null;
  await ensureMiniappUserInDb(params.user);

  const existing = await pool.query(
    `SELECT id, user_id, username, first_name, message, created_at,
            COALESCE(source, 'miniapp') AS source,
            COALESCE(client_message_id::text, '') AS client_id,
            CASE WHEN telegram_message_id IS NOT NULL THEN 'sent' ELSE 'pending' END AS relay_status
     FROM global_chat_messages
     WHERE user_id = $1 AND client_message_id = $2::uuid
     LIMIT 1`,
    [params.user.id, params.clientId],
  );
  if ((existing.rowCount || 0) > 0) {
    const r = existing.rows[0] as Record<string, unknown>;
    return {
      id: Number(r.id),
      user_id: Number(r.user_id),
      username: String(r.username || ''),
      first_name: String(r.first_name || 'Member'),
      message: String(r.message || ''),
      created_at: new Date(String(r.created_at)).toISOString(),
      source: r.source === 'telegram' ? 'telegram' : 'miniapp',
      client_id: String(r.client_id || ''),
      relay_status: r.relay_status === 'pending' ? 'pending' : 'sent',
      photo_url: params.user.photo_url || '',
    };
  }

  const inserted = await pool.query(
    `INSERT INTO global_chat_messages
       (user_id, username, first_name, message, source, client_message_id, telegram_chat_id, telegram_message_id)
     VALUES ($1, $2, $3, $4, 'miniapp', $5::uuid, $6, $7)
     RETURNING id, created_at`,
    [
      params.user.id,
      params.user.username || '',
      params.user.first_name || 'Member',
      params.message.slice(0, 3800),
      params.clientId,
      params.telegramChatId ? Number(params.telegramChatId) : null,
      params.telegramMessageId,
    ],
  );

  const row = inserted.rows[0] as { id: string | number; created_at: string };
  return {
    id: Number(row.id),
    user_id: params.user.id,
    username: params.user.username || '',
    first_name: params.user.first_name || 'Member',
    message: params.message,
    created_at: new Date(row.created_at).toISOString(),
    source: 'miniapp',
    client_id: params.clientId,
    relay_status: params.relayStatus,
    photo_url: params.user.photo_url || '',
  };
}
