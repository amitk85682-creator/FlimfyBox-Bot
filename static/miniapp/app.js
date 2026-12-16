document.body.classList.add('app-booting');
const tg = window.Telegram?.WebApp || {
            expand() {}, ready() {}, close() {}, openLink(url) { window.open(url, '_blank'); },
            BackButton: { show() {}, hide() {}, onClick() {}, offClick() {} },
            HapticFeedback: { notificationOccurred() {}, impactOccurred() {} }, initDataUnsafe: {}, initData: ''
        };
        tg.expand();
        if (
            typeof tg.requestFullscreen === 'function'
            && (typeof tg.isVersionAtLeast !== 'function' || tg.isVersionAtLeast('8.0'))
        ) {
            try {
                const fullscreenRequest = tg.requestFullscreen();
                if (fullscreenRequest && typeof fullscreenRequest.catch === 'function') {
                    fullscreenRequest.catch(() => {});
                }
            } catch (error) {
                console.debug('Telegram fullscreen is not available in this client:', error);
            }
        }
        tg.ready();
        async function fetchWithTimeout(url, options = {}, timeoutMs = 12000) {
            const controller = new AbortController();
            const externalSignal = options.signal;
            let timedOut = false;
            const abort = () => controller.abort();
            if (externalSignal?.aborted) controller.abort();
            externalSignal?.addEventListener('abort', abort, { once: true });
            const timer = setTimeout(() => { timedOut = true; controller.abort(); }, timeoutMs);
            try {
                return await fetch(url, { ...options, signal: controller.signal });
            } catch (error) {
                if (timedOut) throw new Error('The connection is taking too long. Please try again.');
                throw error;
            } finally {
                clearTimeout(timer);
                externalSignal?.removeEventListener('abort', abort);
            }
        }

        function artworkUrl(value, size = 'w342') {
            const raw = String(value || '');
            if (!raw || !/^(https?:\/\/|\/)/i.test(raw)) return POSTER_PLACEHOLDER;
            return raw.replace(/^(https:\/\/image\.tmdb\.org\/t\/p\/)(original|w\d+)/, `$1${size}`);
        }

        function syncSafeArea() {
            const inset = (tg.safeAreaInset?.top || 0) + (tg.contentSafeAreaInset?.top || 0);
            document.documentElement.style.setProperty('--tg-safe-top', `${inset}px`);
        }
        syncSafeArea();
        if (typeof tg.onEvent === 'function') {
            tg.onEvent('safeAreaChanged', syncSafeArea);
            tg.onEvent('contentSafeAreaChanged', syncSafeArea);
        }
        const BOT_USERNAME = "FlimfyBoxBot"; // change if needed

        // State
        let allMovies = [];
        let tmdbMoviesMap = {};
        let activeMovie = null;
        let activeDetailsMovieId = null;
        const movieDetailsCache = new Map();
        const movieDetailsCacheTtlMs = 30000;
        let savedMovieIds = new Set();
        let myListToggleInFlight = false;
        let myListRequestId = 0;
        let detailsRequestId = 0;
        let heroTimer = null;
        let heroItems = [];
        let heroIndex = 0;
        let newReleaseRequestId = 0;
        let trendingRequestId = 0;
        let upcomingRequestId = 0;
        let genreCatalog = null;
        let genreCatalogType = null;
        let genreCatalogRequestId = 0;
        let genreDetailRequestId = 0;
        let genreDetailMovies = [];
        let genreDetailVisibleCount = 24;
        let genreDetailActiveId = null;
        let browseType = 'all';
        let browseRequestId = 0;
        let moodPickRequestId = 0;
        let moodPickController = null;
        let currentMoodPick = null;
        let moodPickExcludedIds = [];
        const moodReaderSelections = { mood: 'any', language: 'any', availability: 'available' };
        let dailyPickRequestId = 0;
        let dailyPickController = null;
        let watchStreakLoaded = false;
        let watchStreakRequestId = 0;
        let watchStreakController = null;
        let watchStreakCheckinPending = false;
        let priorityRequestTickets = 0;
        let catalogueAvailability = 'available';
        let catalogueRequestId = 0;
        let catalogueController = null;
        let globalChatTimer = null;
        let globalChatCursor = 0;
        let globalChatHasLoaded = false;
        let globalChatLoading = false;
        let globalChatSessionId = 0;
        let globalChatPollController = null;
        const globalChatMessageNodes = new Map();
        let detailsController = null;
        let searchController = null;
        let browseController = null;
        let genreController = null;
        let initialHomePending = 0;
        let initialHomeTimeout = null;
        let telegramBackButtonHandler = null;
        const HOME_CATALOGUE_CACHE_KEY = 'flimfybox-home-catalogue-v5';
        const HOME_CATALOGUE_CACHE_TTL = 60 * 1000;

        function parseMiniAppEpisodeMetadata(value) {
            const text = String(value || '').toUpperCase();
            const seasonMatch = text.match(/\bS(?:EASON)?\s*0*(\d+)(?=\b|E|EP|P|\s|$)/);
            const rangeMatch = text.match(
                /\b(?:S\s*0*\d+\s*)?(?:E(?:PISODE)?|EP)\s*0*(\d+)\s*(?:[-~]\s*(?:E(?:PISODE)?|EP)?\s*0*(\d+))\b/
            );
            const singleMatch = rangeMatch ? null : text.match(
                /\b(?:S\s*0*\d+\s*)?(?:E(?:PISODE)?|EP)\s*0*(\d+)\b/
            );
            const episodeStart = rangeMatch
                ? parseInt(rangeMatch[1], 10)
                : (singleMatch ? parseInt(singleMatch[1], 10) : null);
            const episodeEnd = rangeMatch ? parseInt(rangeMatch[2], 10) : null;
            const season = seasonMatch
                ? parseInt(seasonMatch[1], 10)
                : (episodeStart !== null ? 1 : null);
            return { season, episodeStart, episodeEnd };
        }

        function formatMiniAppQuality(value) {
            return String(value || '')
                .replace(/\([^)]*\)/g, ' ')
                .replace(/\[[^\]]*(?:GB|MB|KB)\s*\]/gi, ' ')
                .replace(/\bS(?:EASON)?\s*0*\d+\s*(?:E(?:PISODE)?|EP)?\s*0*\d*(?:\s*[-~]\s*(?:E(?:PISODE)?|EP)?\s*0*\d+)?\b/gi, ' ')
                .replace(/\b(?:E(?:PISODE)?|EP)\s*0*\d+(?:\s*[-~]\s*(?:E(?:PISODE)?|EP)?\s*0*\d+)?\b/gi, ' ')
                .replace(/\b(?:COMPLETE|COMBINED|COMBIND)\b/gi, ' ')
                .replace(/\s+/g, ' ')
                .trim();
        }

        function syncTelegramBackButton() {
            const backButton = tg.BackButton;
            if (!backButton || typeof backButton.show !== 'function') return;
            if (telegramBackButtonHandler && typeof backButton.offClick === 'function') {
                backButton.offClick(telegramBackButtonHandler);
            }
            telegramBackButtonHandler = () => {
                const detailsPage = document.getElementById('detailsPage');
                const genreDetailPage = document.getElementById('genreDetailPage');
                if (detailsPage?.classList.contains('open')) {
                    window.closeDetails();
                } else if (genreDetailPage?.classList.contains('open')) {
                    window.closeGenreDetail();
                } else if (!document.body.classList.contains('screen-home')) {
                    window.showHome();
                } else {
                    tg.close();
                }
            };
            if (typeof backButton.onClick === 'function') backButton.onClick(telegramBackButtonHandler);
            backButton.show();
        }

        function readHomeCatalogueCache(availability = catalogueAvailability) {
            const storageKey = `${HOME_CATALOGUE_CACHE_KEY}-${availability}`;
            try {
                const cached = JSON.parse(localStorage.getItem(storageKey) || 'null');
                if (!cached || !Array.isArray(cached.movies) || !cached.savedAt) return null;
                return {
                    movies: cached.movies,
                    hasMore: cached.hasMore !== false,
                    fresh: Date.now() - cached.savedAt < HOME_CATALOGUE_CACHE_TTL
                };
            } catch (_error) {
                localStorage.removeItem(storageKey);
                return null;
            }
        }

        function writeHomeCatalogueCache(movies, hasMore, availability = catalogueAvailability) {
            try {
                localStorage.setItem(`${HOME_CATALOGUE_CACHE_KEY}-${availability}`, JSON.stringify({
                    movies,
                    hasMore: hasMore !== false,
                    savedAt: Date.now()
                }));
            } catch (error) {
                console.warn('Home catalogue cache could not be saved:', error);
            }
        }

        const HOME_SECTION_MAX_STALE_MS = 15 * 60 * 1000;
        const homeSectionRefreshCallbacks = new Map();

        async function loadHomeSection(url, cacheKey, onRefresh = null) {
            const storageKey = `flimfybox-home-section-${cacheKey}-v5`;
            if (typeof onRefresh === 'function') {
                homeSectionRefreshCallbacks.set(storageKey, onRefresh);
            } else {
                homeSectionRefreshCallbacks.delete(storageKey);
            }
            let cached = null;
            try {
                cached = JSON.parse(localStorage.getItem(storageKey) || 'null');
                if (cached && cached.savedAt && cached.data) {
                    const ageMs = Date.now() - cached.savedAt;
                    const isFresh = ageMs < HOME_CATALOGUE_CACHE_TTL;
                    if (isFresh) {
                        return cached.data;
                    }
                    if (ageMs < HOME_SECTION_MAX_STALE_MS) {
                        // Stale-while-refresh: render recent cache immediately,
                        // then live-update the section once fresh data arrives.
                        refreshHomeSection(url, cacheKey, storageKey);
                        return cached.data;
                    }
                    // Cache is too old (> 15 min): fetch fresh first, falling
                    // back to stale data only if the network request fails.
                    try {
                        return await fetchHomeSection(url, cacheKey, storageKey);
                    } catch (error) {
                        console.warn(`Home section fresh fetch failed (${cacheKey}), using stale fallback:`, error);
                        return cached.data;
                    }
                }
            } catch (_error) {
                localStorage.removeItem(storageKey);
            }

            return fetchHomeSection(url, cacheKey, storageKey);
        }

        async function refreshHomeSection(url, cacheKey, storageKey) {
            try {
                const freshData = await fetchHomeSection(url, cacheKey, storageKey);
                const onRefresh = homeSectionRefreshCallbacks.get(storageKey);
                if (typeof onRefresh === 'function') {
                    onRefresh(freshData);
                }
            } catch (error) {
                console.warn(`Home section refresh failed (${cacheKey}):`, error);
            }
        }

        async function fetchHomeSection(url, cacheKey, storageKey) {
            const response = await fetchWithTimeout(url, {}, 18000);
            const data = await response.json();
            if (!response.ok || data.status === 'error') {
                throw new Error(data.message || 'Could not load home section');
            }
            try {
                localStorage.setItem(storageKey, JSON.stringify({ data, savedAt: Date.now() }));
            } catch (error) {
                console.warn(`Home section cache could not be saved (${cacheKey}):`, error);
            }
            return data;
        }

        function startInitialHomeLoading() {
            // Never block the Home shell behind a full-page loader. Cached
            // catalogue data renders immediately; network refreshes continue
            // in the background.
            initialHomePending = 0;
            document.body.classList.remove('app-booting');
            const screen = document.getElementById('appLoadingScreen');
            if (screen) screen.classList.add('is-complete');
            if (initialHomeTimeout) clearTimeout(initialHomeTimeout);
            initialHomeTimeout = null;
        }

        function completeInitialHomeLoadingStep() {
            if (initialHomePending <= 0) return;
            initialHomePending -= 1;
            if (initialHomePending > 0) return;
            if (initialHomeTimeout) {
                clearTimeout(initialHomeTimeout);
                initialHomeTimeout = null;
            }
            document.body.classList.remove('app-booting');
            const screen = document.getElementById('appLoadingScreen');
            if (screen) screen.classList.add('is-complete');
        }

        const CANONICAL_GENRE_TAXONOMY = [
            { id: 'action', label: 'Action', group: 'Action & Adventure', description: 'Fast, explosive, and high-stakes viewing.' },
            { id: 'adventure', label: 'Adventure', group: 'Action & Adventure', description: 'Quest-driven stories and faraway journeys.' },
            { id: 'animation', label: 'Animation', group: 'Animation & Anime', description: 'Bold visual storytelling and inventive worlds.' },
            { id: 'anime', label: 'Anime', group: 'Animation & Anime', description: 'Anime, manga-inspired worlds and beloved fandoms.' },
            { id: 'biography', label: 'Biography', group: 'Drama & Documentary', description: 'Real-life stories with emotional depth and context.' },
            { id: 'comedy', label: 'Comedy', group: 'Comedy', description: 'Light, witty, and crowd-pleasing entertainment.' },
            { id: 'crime', label: 'Crime', group: 'Crime & Mystery', description: 'Sharp investigations, pressure, and power plays.' },
            { id: 'documentary', label: 'Documentary', group: 'Documentary & Reality', description: 'Truth, culture, and world-expanding nonfiction.' },
            { id: 'drama', label: 'Drama', group: 'Drama', description: 'Character-first stories with emotional weight.' },
            { id: 'erotic', label: 'Erotic', group: 'Adult / Mature', description: 'Mature, romantic, and explicit content.' },
            { id: 'family', label: 'Family', group: 'Family & Feel-Good', description: 'Warm and accessible storytelling for every age.' },
            { id: 'fantasy', label: 'Fantasy', group: 'Sci‑Fi & Fantasy', description: 'Magic, myth, and imaginative wonder.' },
            { id: 'history', label: 'History', group: 'Drama & Documentary', description: 'Historic eras, legacies, and major turning points.' },
            { id: 'horror', label: 'Horror', group: 'Horror', description: 'Suspense, dread, and fear-driven cinema.' },
            { id: 'music', label: 'Music', group: 'Music & Culture', description: 'Performance, rhythm, and creative energy.' },
            { id: 'mystery', label: 'Mystery', group: 'Crime & Mystery', description: 'Clues, tension, and cinematic intrigue.' },
            { id: 'reality', label: 'Reality', group: 'Documentary & Reality', description: 'Authentic, unscripted, and high-interest stories.' },
            { id: 'romance', label: 'Romance', group: 'Romance', description: 'Emotional connection, chemistry, and longing.' },
            { id: 'scifi', label: 'Sci‑Fi', group: 'Sci‑Fi & Fantasy', description: 'Future worlds, tech, and speculative fiction.' },
            { id: 'short', label: 'Short', group: 'Short-form', description: 'Compact, sharp, and instantly watchable stories.' },
            { id: 'sport', label: 'Sport', group: 'Sport & Lifestyle', description: 'Competition, ambition, and underdog energy.' },
            { id: 'thriller', label: 'Thriller', group: 'Thriller', description: 'Tension, danger, and edge-of-the-seat suspense.' },
            { id: 'war', label: 'War', group: 'Action & Adventure', description: 'Conflict, endurance, and high-stakes battlefields.' },
            { id: 'western', label: 'Western', group: 'Classic & Cinematic', description: 'Dust, law, and frontier storytelling.' },
            { id: 'musical', label: 'Musical', group: 'Music & Culture', description: 'Songs, emotion, and performance-led stories.' },
            { id: 'cyberpunk', label: 'Cyberpunk', group: 'Sci‑Fi & Fantasy', description: 'Neon futures, corporate tension, and dystopian energy.' },
            { id: 'dystopian', label: 'Dystopian', group: 'Sci‑Fi & Fantasy', description: 'Oppressive worlds and fragile resistance.' },
            { id: 'space-opera', label: 'Space Opera', group: 'Sci‑Fi & Fantasy', description: 'Epic cosmic scale and heroic journeys.' },
            { id: 'psychological-horror', label: 'Psychological Horror', group: 'Horror', description: 'Fear driven by the mind, guilt, and dread.' },
            { id: 'supernatural-horror', label: 'Supernatural Horror', group: 'Horror', description: 'Hauntings, curses, and unknown forces.' },
            { id: 'political-drama', label: 'Political Drama', group: 'Drama', description: 'Power, consequence, and high-pressure choices.' },
            { id: 'historical-drama', label: 'Historical Drama', group: 'Drama', description: 'Large-scale narratives shaped by eras and events.' },
            { id: 'romantic-comedy', label: 'Romantic Comedy', group: 'Comedy', description: 'Warm chemistry and easygoing fun.' },
            { id: 'dark-comedy', label: 'Dark Comedy', group: 'Comedy', description: 'Humor built on chaos, irony, and edge.' },
            { id: 'detective', label: 'Detective', group: 'Crime & Mystery', description: 'Clues, suspects, and moral puzzles.' },
            { id: 'procedural', label: 'Procedural', group: 'Crime & Mystery', description: 'Case-by-case tension and investigative structure.' },
            { id: 'heist', label: 'Heist', group: 'Action & Adventure', description: 'Strategy, stealing, and adrenaline.' },
            { id: 'survival', label: 'Survival', group: 'Action & Adventure', description: 'Danger, resilience, and impossible odds.' },
            { id: 'superhero', label: 'Superhero', group: 'Action & Adventure', description: 'Legend, power, and larger-than-life conflict.' },
            { id: 'spy', label: 'Spy', group: 'Action & Adventure', description: 'Espionage, stealth, and geopolitical thrill.' },
            { id: 'anime-genre', label: 'Anime', group: 'Animation & Anime', description: 'Animated storytelling with massive cultural reach.' },
            { id: 'isekai', label: 'Isekai', group: 'Animation & Anime', description: 'Reborn into a new world and adventure unfolds.' },
            { id: 'shonen', label: 'Shonen', group: 'Animation & Anime', description: 'High energy, ambition, and action-driven arcs.' },
            { id: 'shojo', label: 'Shojo', group: 'Animation & Anime', description: 'Romance, emotion, and beautifully layered character arcs.' },
            { id: 'seinen', label: 'Seinen', group: 'Animation & Anime', description: 'Mature tone and layered themes.' },
            { id: 'kaiju', label: 'Kaiju', group: 'Animation & Anime', description: 'Monster-scale spectacle and destruction.' },
            { id: 'zombie', label: 'Zombie', group: 'Horror', description: 'Apocalypse, panic, and survival instincts.' },
            { id: 'vampire', label: 'Vampire', group: 'Horror', description: 'Dark romance, bloodlust, and nightfall.' }
        ];

        const CANONICAL_GENRE_MAP = Object.fromEntries(CANONICAL_GENRE_TAXONOMY.map(genre => [genre.id, genre]));
        const GENRE_GROUP_ORDER = ['Action & Adventure', 'Crime & Mystery', 'Sci‑Fi & Fantasy', 'Horror', 'Drama', 'Comedy', 'Animation & Anime', 'Documentary & Reality', 'Music & Culture', 'Romance', 'Family & Feel-Good', 'Sport & Lifestyle', 'Short-form', 'Classic & Cinematic', 'Adult / Mature'];
        const MOBILE_FEATURED_GENRE_ORDER = ['action', 'comedy', 'drama', 'horror', 'animation', 'thriller', 'romance', 'scifi', 'crime', 'fantasy'];
        const GENRE_VISUAL_PALETTE = {
            'Action & Adventure': { from: '#f97316', to: '#7c2d12', glow: 'rgba(249, 115, 22, .38)' },
            'Crime & Mystery': { from: '#38bdf8', to: '#0f172a', glow: 'rgba(59, 130, 246, .28)' },
            'Sci‑Fi & Fantasy': { from: '#8b5cf6', to: '#0f172a', glow: 'rgba(139, 92, 246, .35)' },
            'Horror': { from: '#ef4444', to: '#111827', glow: 'rgba(239, 68, 68, .35)' },
            'Drama': { from: '#f59e0b', to: '#3f3f46', glow: 'rgba(245, 158, 11, .25)' },
            'Comedy': { from: '#f472b6', to: '#4c1d95', glow: 'rgba(244, 114, 182, .28)' },
            'Animation & Anime': { from: '#22c55e', to: '#0f766e', glow: 'rgba(34, 197, 94, .24)' },
            'Documentary & Reality': { from: '#a78bfa', to: '#1e293b', glow: 'rgba(167, 139, 250, .24)' },
            'Music & Culture': { from: '#fb7185', to: '#312e81', glow: 'rgba(251, 113, 133, .24)' },
            'Romance': { from: '#f472b6', to: '#7c2d12', glow: 'rgba(244, 114, 182, .25)' },
            'Family & Feel-Good': { from: '#34d399', to: '#14532d', glow: 'rgba(52, 211, 153, .22)' },
            'Sport & Lifestyle': { from: '#14b8a6', to: '#0f172a', glow: 'rgba(20, 184, 166, .24)' },
            'Short-form': { from: '#38bdf8', to: '#1d4ed8', glow: 'rgba(56, 189, 248, .22)' },
            'Classic & Cinematic': { from: '#c084fc', to: '#312e81', glow: 'rgba(192, 132, 252, .24)' },
            'Adult / Mature': { from: '#f87171', to: '#3f3f46', glow: 'rgba(248, 113, 113, .2)' }
        };
        const POSTER_PLACEHOLDER = '/static/miniapp/poster-placeholder.svg';
        const IMAGE_FALLBACK_GRADIENT = 'linear-gradient(135deg, #1b2037, #080a12)';
        // Stable curated poster assignment. These fixed, recognizable movie
        // key-art URLs never read catalogue movies, counts, or API results.
        const GENRE_ARTWORK = {
            action: 'https://upload.wikimedia.org/wikipedia/en/6/6e/Mad_Max_Fury_Road.jpg',
            adventure: 'https://upload.wikimedia.org/wikipedia/en/e/e7/Jurassic_Park_poster.jpg',
            animation: 'https://upload.wikimedia.org/wikipedia/en/1/13/Toy_Story.jpg',
            anime: 'https://upload.wikimedia.org/wikipedia/en/d/db/Spirited_Away_Japanese_poster.png',
            'anime-genre': 'https://m.media-amazon.com/images/M/MV5BMjI1ODZkYTgtYTY3Yy00ZTJkLWFkOTgtZDUyYWM4MzQwNjk0XkEyXkFqcGc@._V1_.jpg',
            biography: 'https://upload.wikimedia.org/wikipedia/en/9/9f/Bohemian_Rhapsody.png',
            comedy: 'https://upload.wikimedia.org/wikipedia/en/b/b9/Hangoverposter09.jpg',
            crime: 'https://upload.wikimedia.org/wikipedia/en/1/1c/Godfather_ver1.jpg',
            documentary: 'https://upload.wikimedia.org/wikipedia/en/9/9c/Free_Solo.png',
            drama: 'https://upload.wikimedia.org/wikipedia/en/b/b8/A_Beautiful_Mind_Poster.jpg',
            erotic: 'https://upload.wikimedia.org/wikipedia/en/5/5e/50ShadesofGreyCoverArt.jpg',
            family: 'https://m.media-amazon.com/images/M/MV5BMTAxOTMwOTkwNDZeQTJeQWpwZ15BbWU4MDEyMTI1NjMx._V1_.jpg',
            fantasy: 'https://upload.wikimedia.org/wikipedia/en/f/fb/Lord_Rings_Fellowship_Ring.jpg',
            history: 'https://upload.wikimedia.org/wikipedia/en/3/38/Schindler%27s_List_movie.jpg',
            horror: 'https://upload.wikimedia.org/wikipedia/en/7/7b/Exorcist_ver2.jpg',
            music: 'https://m.media-amazon.com/images/M/MV5BMDFjOWFkYzktYzhhMC00NmYyLTkwY2EtYjViMDhmNzg0OGFkXkEyXkFqcGc@._V1_.jpg',
            mystery: 'https://upload.wikimedia.org/wikipedia/en/1/1f/Knives_Out_poster.jpeg',
            reality: 'https://upload.wikimedia.org/wikipedia/en/c/cd/Trumanshow.jpg',
            romance: 'https://upload.wikimedia.org/wikipedia/en/8/86/Posternotebook.jpg',
            scifi: 'https://upload.wikimedia.org/wikipedia/en/b/b4/Spider-Man-_Across_the_Spider-Verse_poster.jpg',
            short: 'https://upload.wikimedia.org/wikipedia/en/8/89/Le_ballon_rouge_%281956%29.png',
            sport: 'https://upload.wikimedia.org/wikipedia/en/1/18/Rocky_poster.jpg',
            thriller: 'https://m.media-amazon.com/images/M/MV5BMTk0MDQ3MzAzOV5BMl5BanBnXkFtZTgwNzU1NzE3MjE@._V1_.jpg',
            war: 'https://m.media-amazon.com/images/M/MV5BYzkxZjg2NDQtMGVjMy00NWZkLTk0ZDEtZWE3NDYwYjAyMTg1XkEyXkFqcGc@._V1_.jpg',
            western: 'https://upload.wikimedia.org/wikipedia/en/4/45/Good_the_bad_and_the_ugly_poster.jpg',
            musical: 'https://m.media-amazon.com/images/M/MV5BMDllYjliOTUtMDJjZC00ODIzLWJmNGMtOWI2NzQxMjA2NzdlXkEyXkFqcGc@._V1_.jpg',
            cyberpunk: 'https://m.media-amazon.com/images/M/MV5BOWQ4YTBmNTQtMDYxMC00NGFjLTkwOGQtNzdhNmY1Nzc1MzUxXkEyXkFqcGc@._V1_.jpg',
            dystopian: 'https://m.media-amazon.com/images/M/MV5BMWI1OGM4YjQtNmIxNi00YmE2LWJkNTAtY2Q0YjU4NTI5NWQyXkEyXkFqcGc@._V1_.jpg',
            'space-opera': 'https://m.media-amazon.com/images/M/MV5BYjRkYzAzNjktZmRhMy00NjRiLWE0OTMtYmRmMTE5NDkzY2NlXkEyXkFqcGc@._V1_.jpg',
            'psychological-horror': 'https://m.media-amazon.com/images/M/MV5BNzY2NzI4OTE5MF5BMl5BanBnXkFtZTcwMjMyNDY4Mw@@._V1_.jpg',
            'supernatural-horror': 'https://m.media-amazon.com/images/M/MV5BMTM3NjA1NDMyMV5BMl5BanBnXkFtZTcwMDQzNDMzOQ@@._V1_.jpg',
            'political-drama': 'https://m.media-amazon.com/images/M/MV5BZGQzMzcwMDYtMmNjNS00YzZlLTg2MjUtNTE0MThlNTFjMDQ0XkEyXkFqcGc@._V1_.jpg',
            'historical-drama': 'https://m.media-amazon.com/images/M/MV5BYWQ4YmNjYjEtOWE1Zi00Y2U4LWI4NTAtMTU0MjkxNWQ1ZmJiXkEyXkFqcGc@._V1_.jpg',
            'romantic-comedy': 'https://m.media-amazon.com/images/M/MV5BMTYxNDMyOTAxN15BMl5BanBnXkFtZTgwMDg1ODYzNTM@._V1_.jpg',
            'dark-comedy': 'https://m.media-amazon.com/images/M/MV5BMzM5NjUxOTEyMl5BMl5BanBnXkFtZTgwNjEyMDM0MDE@._V1_.jpg',
            detective: 'https://m.media-amazon.com/images/M/MV5BMTg0NjEwNjUxM15BMl5BanBnXkFtZTcwMzk0MjQ5Mg@@._V1_.jpg',
            procedural: 'https://m.media-amazon.com/images/M/MV5BNDFkMTRkZmQtM2I0NC00NjJjLWJlMDctNTNiZWYxYzhjZDZiXkEyXkFqcGc@._V1_.jpg',
            heist: 'https://m.media-amazon.com/images/M/MV5BMmNhZDkxYTgtMDM3ZC00NTQ3LWFjZTUtNzc1Y2QyNWZjNDRmXkEyXkFqcGc@._V1_.jpg',
            survival: 'https://m.media-amazon.com/images/M/MV5BYTgwNmQzZDctMjNmOS00OTExLTkwM2UtNzJmOTJhODFjOTdlXkEyXkFqcGc@._V1_.jpg',
            superhero: 'https://upload.wikimedia.org/wikipedia/en/1/1c/The_Dark_Knight_%282008_film%29.jpg',
            spy: 'https://m.media-amazon.com/images/M/MV5BMWQ1ZDM4NDktMWY0NC00MjcxLWJlMDMtNmE2MGVhYzRjMWQ0XkEyXkFqcGc@._V1_.jpg',
            isekai: 'https://m.media-amazon.com/images/M/MV5BN2NhYzU2NDEtYzI1NS00MjgzLThjZGUtOTYxNGJkZjZmNDdjXkEyXkFqcGc@._V1_.jpg',
            shonen: 'https://m.media-amazon.com/images/M/MV5BMTA5MTc1M2EtZWQ2Ni00ZmU2LTg3MzQtOTliMjE4OGM0ZWFiXkEyXkFqcGc@._V1_.jpg',
            shojo: 'https://m.media-amazon.com/images/M/MV5BZTEyZDhlNDctMGMyNy00YTczLTgyMjktNGRjMDI2MzM0YTU5XkEyXkFqcGc@._V1_.jpg',
            seinen: 'https://m.media-amazon.com/images/M/MV5BNzljMjA3MTQtMjM1OS00OGJjLWJiYzctZDRiMTk1NWI5YzQ5XkEyXkFqcGc@._V1_.jpg',
            kaiju: 'https://m.media-amazon.com/images/M/MV5BODE2NTdmMmYtY2U1OS00MjExLWIwNjQtYjQ5NTA0ZDZmZjZiXkEyXkFqcGc@._V1_.jpg',
            zombie: 'https://m.media-amazon.com/images/M/MV5BODA3OTM4NWQtMjU1OS00NzA2LTlhZDAtYjU2YjM5MWUxNTdiXkEyXkFqcGc@._V1_.jpg',
            vampire: 'https://m.media-amazon.com/images/M/MV5BNjY4NDlkMzctMzRmZC00YWZjLTg3MGItZTI2M2NkZjg3YTIxXkEyXkFqcGc@._V1_.jpg'
        };

        function getGenreVisualPalette(groupName) {
            return GENRE_VISUAL_PALETTE[groupName] || { from: '#8b7bff', to: '#0f172a', glow: 'rgba(139, 123, 255, .24)' };
        }

        const GENRE_ALIASES = {
            action: ['action', 'martial arts', 'martial-arts', 'superhero', 'spy', 'heist', 'survival', 'war action', 'war-action', 'battle'],
            adventure: ['adventure', 'quest', 'expedition', 'journey'],
            animation: ['animation', 'animated', 'cartoons', 'cartoon'],
            anime: ['anime', 'anime genre', 'isekai', 'shonen', 'shojo', 'seinen', 'kaiju'],
            biography: ['biography', 'bio'],
            comedy: ['comedy', 'dark comedy', 'romantic comedy', 'sitcom', 'sketch comedy', 'action comedy', 'comdey', 'conedy', 'omedy', 'comedy drama', 'comedy. drama'],
            crime: ['crime', 'cime', 'gangster', 'detective', 'procedural', 'heist'],
            documentary: ['documentary', 'docudrama', 'real life', 'reality documentary'],
            drama: ['drama', 'dram', 'drame', 'family drama', 'political drama', 'medical drama', 'legal drama', 'historical drama', 'coming-of-age', 'teen drama'],
            erotic: ['erotic', 'adult', 'hot', 'unrated', '18+'],
            family: ['family', 'kids', 'children'],
            fantasy: ['fantasy', 'myth', 'dark fantasy'],
            history: ['history', 'histry', 'historical', 'period'],
            horror: ['horror', 'psychological horror', 'supernatural horror', 'slasher', 'monster', 'zombie', 'vampire', 'haunting'],
            music: ['music', 'musical'],
            mystery: ['mystery', 'investigation', 'whodunit', 'detective'],
            reality: ['reality', 'reality show', 'reality-tv', 'reality tv', 'tv shows', 'talk show', 'game show', 'talk-show', 'game-show', 'sitcom', 'reality-series'],
            romance: ['romance', 'romantic', 'love story', 'love-story'],
            scifi: ['sci-fi', 'sci fi', 'science fiction', 'science-fiction', 'cyberpunk', 'dystopian', 'time travel', 'space opera', 'mecha'],
            short: ['short', 'short film'],
            sport: ['sport', 'sports', 'wrestling'],
            thriller: ['thriller', 'suspense', 'psychological', 'crime thriller'],
            war: ['war', 'war action thriller'],
            western: ['western', 'frontier'],
            musical: ['musical', 'song'],
            cyberpunk: ['cyberpunk'],
            dystopian: ['dystopian'],
            'space-opera': ['space opera', 'space-opera'],
            'psychological-horror': ['psychological horror', 'psychological-horror'],
            'supernatural-horror': ['supernatural horror', 'supernatural-horror'],
            'political-drama': ['political drama', 'political-drama'],
            'historical-drama': ['historical drama', 'historical-drama'],
            'romantic-comedy': ['romantic comedy', 'romantic-comedy'],
            'dark-comedy': ['dark comedy', 'dark-comedy'],
            detective: ['detective'],
            procedural: ['procedural'],
            heist: ['heist'],
            survival: ['survival'],
            superhero: ['superhero'],
            spy: ['spy', 'espionage'],
            'isekai': ['isekai'],
            shonen: ['shonen'],
            shojo: ['shojo'],
            seinen: ['seinen'],
            kaiju: ['kaiju'],
            zombie: ['zombie'],
            vampire: ['vampire']
        };

        const KNOWN_GENRE_GARBAGE = new Set([
            '', 'n/a', 'na', 'a', 'n', 'unknown', 'quality : bluray', 'quality : hdcam', 'quality : hdrip',
            'quality : hdtc', 'quality : hdts', 'quality : web-dl', 'bluray', 'hdcam', 'hdrip', 'hdtc', 'hdts',
            'web-dl', 'dubbed', 'random', 'kids', 'adult', 'hot', 'unrated', 'political', 'social', 'devotional',
            'survival', 'spy', 'turkish', 'john putch', 'simran choudhary', 'nandu vijay krishna', 'stars: chammak chandra',
            'cime', 'comdey', 'conedy', 'omedy', 'com�dieetthriller', 'reality tv', 'reality-tv', 'talk-show', 'talk show', 'game-show',
            'game show', 'tv-shows', 'tv shows', 'tv reality show', 'reality'
        ]);

        function normalizeGenreText(rawText) {
            if (!rawText || typeof rawText !== 'string') return [];
            const tokens = rawText.split(/[,&/|]/).map(part => part.trim()).filter(Boolean);
            const canonical = new Set();
            tokens.forEach(token => {
                let value = token
                    .replace(/[–—]/g, '-')
                    .replace(/[\u2018\u2019]/g, "'")
                    .replace(/\s+/g, ' ')
                    .trim()
                    .toLowerCase();
                value = value.replace(/\.+/g, ' ').replace(/[^a-z0-9\s-]/g, ' ');
                value = value.replace(/\s+/g, ' ').trim();
                if (!value || KNOWN_GENRE_GARBAGE.has(value)) return;
                const matched = Object.keys(GENRE_ALIASES).find(key => GENRE_ALIASES[key].includes(value));
                if (matched) {
                    canonical.add(matched);
                    return;
                }
                if (value.includes('science fiction') || value.includes('sci fi')) {
                    canonical.add('scifi');
                    return;
                }
                if (value.includes('dark comedy')) {
                    canonical.add('dark-comedy');
                    return;
                }
                if (value.includes('political drama')) {
                    canonical.add('political-drama');
                    return;
                }
                if (value.includes('historical drama')) {
                    canonical.add('historical-drama');
                    return;
                }
                if (value.includes('romantic comedy')) {
                    canonical.add('romantic-comedy');
                    return;
                }
                if (value.includes('supernatural horror')) {
                    canonical.add('supernatural-horror');
                    return;
                }
                if (value.includes('psychological horror')) {
                    canonical.add('psychological-horror');
                    return;
                }
                if (value.includes('space opera')) {
                    canonical.add('space-opera');
                    return;
                }
                if (value.includes('cyberpunk')) {
                    canonical.add('cyberpunk');
                }
            });
            return Array.from(canonical);
        }

        function findGenreById(genreId) {
            return CANONICAL_GENRE_TAXONOMY.find(genre => genre.id === genreId) || CANONICAL_GENRE_TAXONOMY[0];
        }

        async function loadGenreCatalog(force = false) {
            const requestedType = browseType;
            if (genreCatalog && genreCatalogType === requestedType && !force) return genreCatalog;
            const requestId = ++genreCatalogRequestId;
            const response = await fetchWithTimeout(`/api/genres?type=${encodeURIComponent(requestedType)}`);
            const data = await response.json();
            if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not load genres');
            if (requestId !== genreCatalogRequestId || requestedType !== browseType) return null;
            genreCatalog = Object.fromEntries((data.genres || []).map(genre => [genre.id, genre]));
            genreCatalogType = requestedType;
            return genreCatalog;
        }

        async function loadBrowseCollections() {
            const requestId = ++browseRequestId;
            if (browseController) browseController.abort();
            browseController = new AbortController();
            const signal = browseController.signal;
            const container = document.getElementById('browseCollections');
            container.innerHTML = '<div class="genre-loading"><div class="loader"></div><span>Curating decade collections…</span></div>';
            try {
                const data = await apiRequest(`/api/browse?type=${encodeURIComponent(browseType)}`, { signal });
                if (requestId !== browseRequestId) return;
                const collectionCaption = browseType === 'tv'
                    ? 'Web series & TV shows'
                    : browseType === 'movies'
                        ? 'Movies only'
                        : 'Movies, series & TV';
                container.innerHTML = (data.collections || []).filter(collection => collection.movies.length).map(collection => `
                    <section class="browse-collection movie-row">
                        <div class="row-header"><div class="row-header-left">${collection.label}</div><span class="row-caption">${collectionCaption}</span></div>
                        <div class="horizontal-scroll">${renderCards(collection.movies, 'card', false)}</div>
                    </section>
                `).join('');
            } catch (error) {
                if (isAbortError(error)) return;
                if (requestId === browseRequestId) container.innerHTML = `<div class="empty-search-state">${error.message}</div>`;
            }
        }

        window.setBrowseType = async function(type) {
            if (!['all', 'movies', 'tv'].includes(type) || type === browseType && genreCatalogType === type) return;
            browseType = type;
            cancelMoodReaderRequest();
            currentMoodPick = null;
            moodPickExcludedIds = [];
            document.getElementById('surpriseRecommendation')?.setAttribute('hidden', '');
            genreCatalog = null;
            genreCatalogType = null;
            genreCatalogRequestId++;
            genreDetailVisibleCount = 24;
            document.querySelectorAll('[data-browse-type]').forEach(button => {
                button.classList.toggle('active', button.dataset.browseType === browseType);
            });
            document.getElementById('browseCollections').innerHTML = '';
            renderExploreScreen();
            await loadBrowseCollections();
            if (document.getElementById('genreDetailPage')?.classList.contains('open') && genreDetailActiveId) {
                await window.openGenreDetail(genreDetailActiveId);
            }
        };

        window.toggleMoodReader = function() {
            const panel = document.getElementById('moodReader');
            const button = document.getElementById('moodReaderToggle');
            if (!panel || !button) return;
            panel.hidden = !panel.hidden;
            button.setAttribute('aria-expanded', String(!panel.hidden));
            if (!panel.hidden) panel.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
        };

        function cancelMoodReaderRequest() {
            moodPickRequestId += 1;
            if (moodPickController) moodPickController.abort();
            moodPickController = null;
            const submit = document.getElementById('moodReaderSubmit');
            if (submit) {
                submit.disabled = false;
                submit.removeAttribute('aria-busy');
            }
        }

        window.setMoodReaderChoice = function(groupName, value, button) {
            if (!Object.prototype.hasOwnProperty.call(moodReaderSelections, groupName) || !button) return;
            if (moodReaderSelections[groupName] === value) return;
            moodReaderSelections[groupName] = value;
            button.closest(`[data-mood-group="${groupName}"]`)?.querySelectorAll('[data-mood-value]').forEach(option => {
                const selected = option === button;
                option.setAttribute('aria-pressed', String(selected));
                option.classList.toggle('is-selected', selected);
            });
            cancelMoodReaderRequest();
            currentMoodPick = null;
            moodPickExcludedIds = [];
            document.getElementById('surpriseRecommendation')?.setAttribute('hidden', '');
        };

        window.surpriseMe = async function(skipCurrent = false) {
            const result = document.getElementById('surpriseResult');
            const recommendation = document.getElementById('surpriseRecommendation');
            const explanation = document.getElementById('moodPickExplanation');
            const feedback = document.getElementById('moodPickFeedback');
            const submit = document.getElementById('moodReaderSubmit');
            if (!result || !recommendation || !submit) return;
            if (moodPickController) moodPickController.abort();
            const requestId = ++moodPickRequestId;
            const controller = new AbortController();
            moodPickController = controller;
            if (skipCurrent && currentMoodPick) {
                trackRecommendationEvent('mood_pick_skipped', currentMoodPick.id, {
                    mood: moodReaderSelections.mood,
                    language: moodReaderSelections.language,
                    browse_type: browseType
                });
                moodPickExcludedIds.push(String(currentMoodPick.id));
                moodPickExcludedIds = moodPickExcludedIds.slice(-8);
            }
            currentMoodPick = null;
            recommendation.hidden = false;
            if (feedback) {
                feedback.hidden = true;
                feedback.querySelectorAll('button').forEach(button => { button.disabled = false; });
            }
            if (explanation) explanation.textContent = '';
            submit.disabled = true;
            submit.setAttribute('aria-busy', 'true');
            result.innerHTML = '<div class="mood-reader-loading"><span class="mood-reader-loading-mark"><i class="fas fa-sparkles" aria-hidden="true"></i></span><strong>Finding a match for your mood…</strong><span>Searching the FlimfyBox catalogue</span></div>';
            try {
                const params = new URLSearchParams({
                    type: browseType,
                    mood: moodReaderSelections.mood,
                    language: moodReaderSelections.language,
                    availability: moodReaderSelections.availability,
                    exclude: moodPickExcludedIds.join(',')
                });
                const response = await fetchWithTimeout(
                    `/api/browse/surprise?${params.toString()}`,
                    { headers: telegramAuthHeaders(), signal: controller.signal },
                    16000
                );
                const data = await response.json();
                if (requestId !== moodPickRequestId) return;
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not find a pick.');
                if (!data.movie) {
                    result.innerHTML = `<div class="surprise-empty"><i class="fas fa-face-meh" aria-hidden="true"></i><strong>No matching titles found</strong><span>${escapeHtml(data.message || 'Try changing the language or availability filter.')}</span></div>`;
                    return;
                }
                const movie = data.movie;
                currentMoodPick = movie;
                const metadata = {
                    mood: moodReaderSelections.mood,
                    language: moodReaderSelections.language,
                    availability: moodReaderSelections.availability,
                    browse_type: browseType,
                    mood_match: Boolean(data.mood_match),
                    personalized: Boolean(data.personalized)
                };
                trackRecommendationEvent('surprise_impression', movie.id, metadata);
                if (!allMovies.some(item => String(item.id) === String(movie.id))) allMovies.push(movie);
                result.innerHTML = renderCards([movie], 'grid-card', false);
                if (explanation) {
                    const moodLabels = {
                        fun: 'comedy', mind: 'mind-bending', action: 'action',
                        heart: 'heartfelt', anime: 'anime', any: 'surprise'
                    };
                    let reason = data.mood_match && moodReaderSelections.mood !== 'any'
                        ? `Matched your ${moodLabels[moodReaderSelections.mood]} mood.`
                        : moodReaderSelections.mood !== 'any'
                            ? 'No exact mood match, so this is the closest pick.'
                            : 'A fresh pick from your Browse filters.';
                    if (data.personalized) reason += ' Your FlimfyBox activity helped shape this pick.';
                    else reason += ' Picks get more personal as you use FlimfyBox.';
                    if (Array.isArray(data.matched_genres) && data.matched_genres.length) {
                        reason += ` Genres: ${data.matched_genres.slice(0, 2).join(', ')}.`;
                    }
                    explanation.textContent = reason;
                }
                if (feedback) feedback.hidden = false;
                const card = result.querySelector('.grid-card, .card');
                if (card) {
                    card.addEventListener('click', () => {
                        trackRecommendationEvent('surprise_click', movie.id, metadata);
                    }, { once: true });
                }
            } catch (error) {
                if (requestId !== moodPickRequestId) return;
                result.innerHTML = `<div class="surprise-empty"><i class="fas fa-cloud-arrow-down" aria-hidden="true"></i><strong>Your pick could not load</strong><span>${escapeHtml(error.message || 'Check your connection and try again.')}</span><button type="button" onclick="surpriseMe()">Try again</button></div>`;
            } finally {
                if (requestId === moodPickRequestId) {
                    if (moodPickController === controller) moodPickController = null;
                    submit.disabled = false;
                    submit.removeAttribute('aria-busy');
                }
            }
        };

        window.handleMoodReaderFeedback = function(feedback) {
            if (!currentMoodPick) return;
            if (feedback === 'skip') {
                window.surpriseMe(true);
                return;
            }
            if (feedback !== 'liked') return;
            trackRecommendationEvent('mood_pick_liked', currentMoodPick.id, {
                mood: moodReaderSelections.mood,
                language: moodReaderSelections.language,
                availability: moodReaderSelections.availability,
                browse_type: browseType
            });
            const buttons = document.querySelectorAll('.mood-pick-feedback button');
            buttons.forEach(button => { button.disabled = true; });
            const liked = document.querySelector('.mood-pick-liked');
            if (liked) liked.innerHTML = '<i class="fas fa-check" aria-hidden="true"></i> Got it ✨';
            showToast('I’ll use this for your next pick');
        };

        // Utility
        function showToast(msg) {
            const t = document.getElementById('toast');
            t.innerText = msg;
            t.classList.add('show');
            setTimeout(() => t.classList.remove('show'), 2500);
        }

        function scrollRow(elementId, amount) {
            const el = document.getElementById(elementId);
            if (el) el.scrollBy({ left: amount, behavior: 'smooth' });
        }

        function telegramAuthHeaders() {
            return tg.initData ? { 'X-Telegram-Init-Data': tg.initData } : {};
        }

        function isAbortError(error) {
            return error && error.name === 'AbortError';
        }

        async function apiRequest(url, options = {}) {
            const method = String(options.method || 'GET').toUpperCase();
            const isSafeGet = method === 'GET' || method === 'HEAD';
            const mergedHeaders = {
                Accept: 'application/json',
                ...(options.headers || {}),
            };
            const maxAttempts = isSafeGet ? 2 : 1;

            for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
                let response;
                try {
                    response = await fetchWithTimeout(url, { ...options, headers: mergedHeaders });
                } catch (fetchError) {
                    if (isAbortError(fetchError) || options.signal?.aborted) {
                        throw fetchError;
                    }
                    if (attempt < maxAttempts) {
                        await new Promise(resolve => setTimeout(resolve, 400));
                        continue;
                    }
                    throw fetchError;
                }
                let data;
                try {
                    data = await response.json();
                } catch (parseError) {
                    if (isAbortError(parseError) || options.signal?.aborted) {
                        throw parseError;
                    }
                    if (attempt < maxAttempts) {
                        await new Promise(resolve => setTimeout(resolve, 400));
                        continue;
                    }
                    throw new Error(response.ok ? 'The server returned an invalid response.' : 'The server is temporarily unavailable.');
                }
                if (!response.ok || (data && data.status === 'error')) {
                    if (attempt < maxAttempts && response.status >= 500) {
                        await new Promise(resolve => setTimeout(resolve, 400));
                        continue;
                    }
                    throw new Error(data?.message || 'The request could not be completed.');
                }
                return data;
            }
        }

        function guestChatToken() {
            const storageKey = 'flimfybox-chat-guest-token';
            let token = localStorage.getItem(storageKey);
            if (!token) {
                token = `${createGlobalChatUuid()}-${createGlobalChatUuid()}`;
                localStorage.setItem(storageKey, token);
            }
            return token;
        }

        function createGlobalChatUuid() {
            if (typeof crypto.randomUUID === 'function') return crypto.randomUUID();
            return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, character => {
                const value = Math.random() * 16 | 0;
                return (character === 'x' ? value : (value & 0x3 | 0x8)).toString(16);
            });
        }

        function globalChatHeaders() {
            return {
                ...telegramAuthHeaders(),
                'X-Guest-Token': guestChatToken()
            };
        }

        async function refreshMyListButton(movieId, button) {
            if (!tg.initData || !button) return;
            try {
                const response = await fetchWithTimeout(`/api/my-list/${encodeURIComponent(movieId)}/status`, {
                    headers: telegramAuthHeaders()
                });
                const data = await response.json();
                if (!response.ok || data.status !== 'success') return;
                if (String(activeMovie?.id) !== String(movieId)) return;
                if (data.saved) {
                    savedMovieIds.add(String(movieId));
                    button.innerHTML = '<i class="fas fa-check"></i>';
                } else {
                    savedMovieIds.delete(String(movieId));
                    button.innerHTML = '<i class="fas fa-plus"></i>';
                }
            } catch (error) {
                console.warn('Could not refresh My List state:', error);
            }
        }

        function trackRecommendationEvent(eventType, movieId = null, metadata = {}) {
            if (!tg.initData) return;
            fetchWithTimeout('/api/recommendation-events', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                body: JSON.stringify({ event_type: eventType, movie_id: movieId, metadata })
            }).catch(error => console.warn('Recommendation event was not recorded:', error));
        }

        function setActiveNav(index) {
            document.querySelectorAll('[data-nav]').forEach(item => {
                item.classList.toggle('active', Number(item.dataset.nav) === index);
                item.setAttribute('aria-current', Number(item.dataset.nav) === index ? 'page' : 'false');
            });
            const title = document.getElementById('pageTitle');
            if (title) title.textContent = ['Discover', 'Search', 'Browse', 'My watchlist'][index] || 'Discover';
            document.querySelectorAll('.nav-item').forEach((item, itemIndex) => {
                item.classList.toggle('active', itemIndex === index);
                item.setAttribute('aria-current', itemIndex === index ? 'page' : 'false');
            });
        }

        window.scrollToCollection = function(id) {
            showHome();
            const row = document.getElementById(id);
            if (row && row.style.display !== 'none') row.scrollIntoView({ behavior: 'smooth', block: 'start' });
            else { showExplore(); if (id === 'rowAnime') openGenreDetail('anime'); }
        };

        window.openMorePanel = function() {
            document.getElementById('morePanel').classList.add('open');
            document.querySelectorAll('.nav-item').forEach(item => item.classList.remove('active'));
        };

        window.closeMorePanel = function() {
            document.getElementById('morePanel').classList.remove('open');
        };

        window.closeInfoModal = function() {
            document.getElementById('infoModal').classList.remove('open');
            document.getElementById('infoModal').classList.remove('chat-modal');
            stopGlobalChatSession();
        };

        function stopGlobalChatSession() {
            globalChatSessionId += 1;
            if (globalChatTimer) clearInterval(globalChatTimer);
            globalChatTimer = null;
            globalChatPollController?.abort();
            globalChatPollController = null;
            globalChatLoading = false;
        }

        function setupMotionEffects() {
            if (!('IntersectionObserver' in window)) return;
            const observer = new IntersectionObserver(entries => {
                entries.forEach(entry => {
                    if (entry.isIntersecting) {
                        entry.target.classList.add('is-revealed');
                        observer.unobserve(entry.target);
                    }
                });
            }, { threshold: 0.12, rootMargin: '0px 0px -30px' });
            const observeRows = () => document.querySelectorAll('.movie-row:not(.is-revealed)').forEach(row => {
                observer.observe(row);
                row.querySelectorAll('.card').forEach(card => card.classList.add('is-revealed'));
            });
            observeRows();
            new MutationObserver(observeRows).observe(document.getElementById('mainContent'), { childList: true, subtree: true });
        }

        window.showInfoPanel = function(title, body, icon = 'circle-info', actions = '') {
            closeMorePanel();
            if (title !== 'Global Chat') stopGlobalChatSession();
            document.getElementById('infoModalTitle').textContent = title;
            document.getElementById('infoModalBody').innerHTML = body;
            document.getElementById('infoModalIcon').innerHTML = `<i class="fas fa-${icon}"></i>`;
            document.getElementById('infoModalActions').innerHTML = actions || '<button type="button" class="primary-action" onclick="closeInfoModal()">Done</button>';
            document.getElementById('infoModal').classList.add('open');
        };

        window.showTvSeries = function() {
            closeMorePanel();
            showExplore();
            window.setBrowseType('tv');
        };

        window.showUpcoming = function() {
            closeMorePanel();
            showHome();
            const row = document.getElementById('rowUpcoming');
            if (row) {
                row.scrollIntoView({ behavior: 'smooth', block: 'center' });
                document.getElementById('upcomingScroll')?.focus({ preventScroll: true });
            }
        };

        window.showGlobalChat = function() {
            closeMorePanel();
            stopGlobalChatSession();
            globalChatCursor = 0;
            globalChatHasLoaded = false;
            globalChatLoading = false;
            globalChatMessageNodes.clear();
            showInfoPanel('Global Chat', `
                <div class="chat-shell">
                    <header class="chat-room-header">
                        <div class="chat-room-icon"><i class="fas fa-comments"></i></div>
                        <div class="chat-room-title">
                            <strong>FlimfyBox Chat</strong>
                            <span><i class="chat-connection-dot"></i><span id="chatConnectionLabel">Connecting…</span></span>
                        </div>
                        <div class="chat-room-sync"><i class="fab fa-telegram"></i><span>Telegram group</span></div>
                    </header>
                    <div class="chat-messages" aria-live="polite" aria-relevant="additions text" role="log">
                        <div class="chat-loading"><span class="chat-loading-orbit"><i class="fas fa-comment-dots"></i></span><strong>Loading chat…</strong><span>Just a moment.</span></div>
                    </div>
                    <button class="chat-jump-bottom" type="button" onclick="scrollGlobalChatToBottom()"><i class="fas fa-arrow-down"></i> New messages</button>
                    <form class="chat-composer" onsubmit="sendGlobalChat(event)">
                        <div class="chat-input-wrap">
                            <textarea class="chat-input" maxlength="3800" rows="1" autocomplete="off" placeholder="Write a message…" aria-label="Write a message"></textarea>
                            <span class="chat-counter" aria-live="polite">0 / 3800</span>
                        </div>
                        <button class="chat-send" type="submit" aria-label="Send message" disabled><i class="fas fa-paper-plane"></i></button>
                    </form>
                    <div class="chat-footnote"><i class="fas fa-arrows-left-right"></i> Messages are shared with the linked Telegram group.</div>
                </div>
            `, 'comment', '');
            document.getElementById('infoModal').classList.add('chat-modal');
            const input = document.querySelector('.chat-input');
            const send = document.querySelector('.chat-send');
            const counter = document.querySelector('.chat-counter');
            const resizeInput = () => {
                if (!input) return;
                input.style.height = 'auto';
                input.style.height = `${Math.min(input.scrollHeight, 120)}px`;
                if (send) send.disabled = !input.value.trim();
                if (counter) {
                    counter.textContent = `${input.value.length} / 3800`;
                    counter.classList.toggle('is-near-limit', input.value.length > 3600);
                }
            };
            input?.addEventListener('input', resizeInput);
            input?.addEventListener('keydown', event => {
                if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) {
                    event.preventDefault();
                    if (input.value.trim()) input.form?.requestSubmit();
                }
            });
            const messageList = document.querySelector('.chat-messages');
            messageList?.addEventListener('scroll', () => {
                const nearBottom = messageList.scrollHeight - messageList.scrollTop - messageList.clientHeight < 84;
                document.querySelector('.chat-jump-bottom')?.classList.toggle('is-visible', !nearBottom);
            }, { passive: true });
            resizeInput();
            loadGlobalChat();
            globalChatTimer = setInterval(loadGlobalChat, 2500);
            setTimeout(() => input?.focus({ preventScroll: true }), 180);
        };

        window.loadGlobalChat = function() {
            if (globalChatLoading || !document.getElementById('infoModal')?.classList.contains('chat-modal')) return;
            globalChatLoading = true;
            const sessionId = globalChatSessionId;
            const pollController = new AbortController();
            globalChatPollController = pollController;
            const url = globalChatHasLoaded
                ? `/api/global-chat?after_id=${encodeURIComponent(globalChatCursor)}`
                : '/api/global-chat';
            fetchWithTimeout(url, { headers: globalChatHeaders(), signal: pollController.signal })
                .then(response => response.json().then(data => ({ ok: response.ok, data })))
                .then(({ ok, data }) => {
                    if (sessionId !== globalChatSessionId) return;
                    if (!ok) throw new Error(data.message || 'Could not load Global Chat.');
                    const messages = document.querySelector('.chat-messages');
                    if (!messages) return;
                    setGlobalChatConnection(true);
                    const incoming = data.messages || [];
                    const isInitialLoad = !globalChatHasLoaded;
                    const wasAtBottom = !globalChatHasLoaded
                        || messages.scrollHeight - messages.scrollTop - messages.clientHeight < 84;
                    if (!globalChatHasLoaded) {
                        const outgoingNodes = [...messages.querySelectorAll('.chat-message[data-client-id]')];
                        messages.innerHTML = '';
                        globalChatMessageNodes.clear();
                        incoming.forEach(item => upsertGlobalChatMessage(item));
                        outgoingNodes.forEach(node => {
                            const key = `client:${node.dataset.clientId}`;
                            if (!globalChatMessageNodes.has(key)) {
                                appendGlobalChatDayDivider(messages, node.dataset.day, node.dataset.dayLabel);
                                messages.appendChild(node);
                                globalChatMessageNodes.set(key, node);
                            }
                        });
                    } else {
                        incoming.forEach(item => upsertGlobalChatMessage(item));
                    }
                    if (!incoming.length && !globalChatHasLoaded && !messages.querySelector('.chat-message')) {
                        showGlobalChatEmptyState(messages);
                    }
                    (data.relay_updates || []).forEach(item => updateGlobalChatDelivery(item.id, item.relay_status));
                    if (isInitialLoad) {
                        globalChatCursor = incoming.reduce((cursor, item) => {
                            const id = Number(item.id);
                            return Number.isFinite(id) ? Math.max(cursor, id) : cursor;
                        }, 0);
                    }
                    globalChatHasLoaded = true;
                    if (wasAtBottom || incoming.some(item => item.is_mine)) scrollGlobalChatToBottom(false);
                    else if (incoming.length) document.querySelector('.chat-jump-bottom')?.classList.add('is-visible');
                })
                .catch(error => {
                    if (sessionId !== globalChatSessionId || error.name === 'AbortError') return;
                    setGlobalChatConnection(false);
                    if (!globalChatHasLoaded) {
                        const messages = document.querySelector('.chat-messages');
                        if (messages) messages.innerHTML = `<div class="chat-empty chat-error"><span class="chat-empty-icon"><i class="fas fa-cloud-arrow-down"></i></span><strong>Chat could not be loaded</strong><span>${escapeHtml(error.message)}</span><button type="button" onclick="loadGlobalChat()">Try again</button></div>`;
                    }
                })
                .finally(() => {
                    if (sessionId === globalChatSessionId) {
                        globalChatLoading = false;
                        if (globalChatPollController === pollController) globalChatPollController = null;
                    }
                });
        };

        window.sendGlobalChat = function(event) {
            event.preventDefault();
            const form = event.currentTarget;
            const input = form.querySelector('.chat-input');
            const message = input.value.trim();
            if (!message) return;
            const clientId = createGlobalChatUuid();
            const telegramUser = tg.initDataUnsafe?.user || {};
            const optimistic = {
                id: `local-${clientId}`, client_id: clientId, is_mine: true,
                first_name: telegramUser.first_name || 'You',
                username: telegramUser.username || '', photo_url: telegramUser.photo_url || '',
                message, created_at: new Date().toISOString(),
                source: 'miniapp', relay_status: 'pending'
            };
            upsertGlobalChatMessage(optimistic);
            input.value = '';
            input.style.height = 'auto';
            document.querySelector('.chat-counter').textContent = '0 / 3800';
            form.querySelector('.chat-send').disabled = true;
            scrollGlobalChatToBottom(false);
            postGlobalChatMessage(message, clientId);
        };

        async function postGlobalChatMessage(message, clientId) {
            const node = globalChatMessageNodes.get(`client:${clientId}`);
            updateGlobalChatDelivery(node?.dataset.messageId, 'processing');
            try {
                const response = await fetchWithTimeout('/api/global-chat', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', ...globalChatHeaders() },
                    body: JSON.stringify({ message, client_id: clientId })
                });
                const data = await response.json();
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Message could not be sent.');
                if (data.message) upsertGlobalChatMessage(data.message);
                setGlobalChatConnection(true);
                const input = document.querySelector('.chat-input');
                if (input && document.activeElement !== input) input.focus({ preventScroll: true });
            } catch (error) {
                updateGlobalChatDelivery(node?.dataset.messageId, 'failed');
                showToast(error.message || 'Message could not be sent. Use the retry button.');
            }
        }

        window.retryGlobalChatMessage = function(button) {
            const node = button.closest('.chat-message');
            if (!node) return;
            const clientId = node.dataset.clientId;
            const message = node.dataset.message || '';
            if (!clientId || !message) return;
            updateGlobalChatDelivery(node.dataset.messageId, 'processing');
            postGlobalChatMessage(message, clientId);
        };

        function upsertGlobalChatMessage(item) {
            const messages = document.querySelector('.chat-messages');
            if (!messages || !item) return;
            messages.querySelector('.chat-empty')?.remove();
            const key = item.client_id ? `client:${item.client_id}` : `id:${item.id}`;
            let article = globalChatMessageNodes.get(key);
            const displayName = item.first_name || 'Community member';
            const username = String(item.username || '').trim().replace(/^@/, '');
            const handle = username ? `@${username}` : '';
            const author = handle || displayName;
            const photoUrl = globalChatAvatarUrl(item.photo_url);
            const time = item.created_at
                ? new Date(item.created_at).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
                : '';
            const createdAt = item.created_at ? new Date(item.created_at) : new Date();
            const dayKey = Number.isNaN(createdAt.getTime()) ? '' : createdAt.toLocaleDateString();
            const dayLabel = Number.isNaN(createdAt.getTime()) ? '' : formatGlobalChatDay(createdAt);
            const text = escapeHtml(item.message).replace(/\r?\n/g, '<br>');
            const isMine = Boolean(item.is_mine);
            const initial = escapeHtml(author.trim().slice(0, 1).toUpperCase() || '•');
            const avatar = `<span class="chat-avatar" role="img" aria-label="Profile photo for ${escapeHtml(author)}"><span class="chat-avatar-fallback" aria-hidden="true">${initial}</span>${photoUrl ? `<img src="${escapeHtml(photoUrl)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.hidden=true">` : ''}</span>`;
            const markup = `
                ${isMine ? '' : avatar}
                <div class="chat-message-body">
                    <div class="chat-message-author"><span class="chat-author-name">${escapeHtml(displayName)}</span>${handle ? `<span class="chat-author-handle">${escapeHtml(handle)}</span>` : ''}</div>
                    <div class="chat-bubble"><div class="chat-text">${text}</div>
                        <div class="chat-bubble-meta"><time>${escapeHtml(time)}</time>${isMine ? `<span class="chat-delivery" aria-live="polite"></span>` : ''}</div>
                    </div>
                </div>${isMine ? avatar : ''}`;
            if (!article) {
                article = document.createElement('article');
                article.className = `chat-message ${isMine ? 'chat-message--mine' : 'chat-message--other'}`;
                article.dataset.key = key;
                appendGlobalChatDayDivider(messages, dayKey, dayLabel);
                messages.appendChild(article);
                globalChatMessageNodes.set(key, article);
            }
            article.dataset.messageId = String(item.id || '');
            article.dataset.day = dayKey;
            article.dataset.dayLabel = dayLabel;
            if (item.client_id) article.dataset.clientId = item.client_id;
            article.dataset.message = item.message;
            article.classList.toggle('chat-message--mine', isMine);
            article.classList.toggle('chat-message--other', !isMine);
            article.innerHTML = markup;
            trimGlobalChatHistory(messages);
            if (isMine) updateGlobalChatDelivery(item.id, item.relay_status || 'sent');
            const numericId = Number(item.id);
            if (Number.isFinite(numericId)) globalChatCursor = Math.max(globalChatCursor, numericId);
        }

        function formatGlobalChatDay(date) {
            const today = new Date();
            if (date.toDateString() === today.toDateString()) return 'TODAY';
            const yesterday = new Date(today);
            yesterday.setDate(today.getDate() - 1);
            if (date.toDateString() === yesterday.toDateString()) return 'YESTERDAY';
            return date.toLocaleDateString(undefined, { day: 'numeric', month: 'short', year: 'numeric' }).toUpperCase();
        }

        function appendGlobalChatDayDivider(messages, dayKey, label) {
            if (!dayKey || !label) return;
            const existing = messages.querySelectorAll('.chat-message');
            const prior = existing[existing.length - 1];
            if (prior?.dataset.day === dayKey) return;
            const divider = document.createElement('div');
            divider.className = 'chat-day-divider';
            divider.dataset.day = dayKey;
            divider.innerHTML = `<span>${escapeHtml(label)}</span>`;
            messages.appendChild(divider);
        }

        function trimGlobalChatHistory(messages) {
            while (messages.querySelectorAll('.chat-message').length > 250) {
                const oldest = messages.querySelector('.chat-message');
                if (!oldest || oldest.dataset.messageId?.startsWith('local-')) break;
                globalChatMessageNodes.delete(oldest.dataset.key);
                const previousDivider = oldest.previousElementSibling?.classList.contains('chat-day-divider')
                    ? oldest.previousElementSibling
                    : null;
                oldest.remove();
                previousDivider?.remove();
            }
        }

        function updateGlobalChatDelivery(messageId, status) {
            if (messageId === undefined || messageId === null) return;
            let node = null;
            for (const candidate of globalChatMessageNodes.values()) {
                if (String(candidate.dataset.messageId) === String(messageId)) { node = candidate; break; }
            }
            if (!node) return;
            const delivery = node.querySelector('.chat-delivery');
            if (!delivery) return;
            const states = {
                pending: ['fa-clock', 'Sending to group'],
                processing: ['fa-clock', 'Sending to group'],
                retry: ['fa-clock', 'Waiting to sync'],
                sent: ['fa-check-double', 'Delivered to group'],
                failed: ['fa-circle-exclamation', 'Could not sync to group']
            };
            const [icon, label] = states[status] || states.pending;
            delivery.className = `chat-delivery chat-delivery--${status}`;
            delivery.innerHTML = status === 'failed'
                ? `<button type="button" class="chat-retry" onclick="retryGlobalChatMessage(this)" aria-label="Retry message sync"><i class="fas fa-rotate-right"></i></button><i class="fas ${icon}" title="${label}"></i>`
                : `<i class="fas ${icon}" title="${label}"></i><span class="sr-only">${label}</span>`;
        }

        function showGlobalChatEmptyState(messages) {
            messages.innerHTML = `<div class="chat-empty"><span class="chat-empty-icon"><i class="fas fa-comments"></i></span><strong>No messages yet</strong><span>Start the conversation.</span></div>`;
        }

        function globalChatAvatarUrl(value) {
            const raw = String(value || '').trim();
            if (!raw) return '';
            try {
                const parsed = new URL(raw);
                return parsed.protocol === 'https:' ? parsed.href : '';
            } catch (_error) {
                return '';
            }
        }

        function setGlobalChatConnection(connected) {
            const label = document.getElementById('chatConnectionLabel');
            const dot = document.querySelector('.chat-connection-dot');
            if (label) label.textContent = connected ? 'Chat connected' : 'Reconnecting…';
            dot?.classList.toggle('is-offline', !connected);
        }

        window.scrollGlobalChatToBottom = function(hideButton = true) {
            const messages = document.querySelector('.chat-messages');
            if (messages) messages.scrollTo({ top: messages.scrollHeight, behavior: 'smooth' });
            if (hideButton) document.querySelector('.chat-jump-bottom')?.classList.remove('is-visible');
        };

        function escapeHtml(value) {
            return String(value || '').replace(/[&<>"']/g, char => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[char]));
        }

        function applyCalmMotionPreference(enabled) {
            document.body.classList.toggle('calm-motion', Boolean(enabled));
        }
        applyCalmMotionPreference(localStorage.getItem('flimfybox-calm-motion') === 'on');

        window.toggleCalmMotionPreference = function(enabled) {
            localStorage.setItem('flimfybox-calm-motion', enabled ? 'on' : 'off');
            applyCalmMotionPreference(enabled);
            showToast(enabled ? 'Calm motion enabled' : 'Full cinematic motion enabled');
        };

        function formatThemeLabel(pref) {
            if (pref === 'glass') return 'Frosted Glass';
            if (pref === 'light') return 'Light Gallery';
            if (pref === 'system') return 'Auto System';
            return 'Dark Obsidian';
        }

        window.selectThemeFromSettings = function(choice) {
            FlimfyUI.applyTheme(choice);
            const pref = FlimfyUI.themePreference(choice);
            const label = formatThemeLabel(pref);
            const modeEl = document.getElementById('settingsActiveThemeLabel');
            if (modeEl) modeEl.textContent = label;
            showToast(`Theme switched to ${label}`);
        };

        window.clearWatchHistoryFromSettings = function() {
            localStorage.removeItem('flimfybox_recently_viewed');
            if (typeof renderRecentlyViewed === 'function') renderRecentlyViewed();
            renderSettingsDashboard();
            showToast('Watch history cleared');
        };

        window.clearSearchHistoryFromSettings = function() {
            localStorage.removeItem('flimfybox_recent_searches');
            renderSettingsDashboard();
            showToast('Recent searches cleared');
        };

        window.resetDisplayPreferences = function() {
            localStorage.setItem('flimfybox-autoplay', 'on');
            localStorage.setItem('flimfybox-compact', 'off');
            localStorage.setItem('flimfybox-calm-motion', 'off');
            document.body.classList.remove('compact-cards', 'calm-motion');
            FlimfyUI.applyTheme('dark');
            renderSettingsDashboard();
            showToast('Display preferences reset to defaults');
        };

        window.openDmcaFromSettings = function() {
            showInfoPanel(
                'DMCA & Copyright',
                '<p>If you believe content violates your copyright, send the title, source URL and proof of ownership to the FlimfyBox administrator.</p><p class="info-note">Requests are reviewed and handled as quickly as possible.</p>',
                'circle-info'
            );
        };

        function getDashboardProfile() {
            const tgUser = window.Telegram?.WebApp?.initDataUnsafe?.user;
            if (tgUser && (tgUser.first_name || tgUser.username)) {
                const fullName = [tgUser.first_name, tgUser.last_name].filter(Boolean).join(' ').trim() || tgUser.username;
                const handle = tgUser.username ? `@${tgUser.username}` : 'Telegram Member';
                const initials = fullName.split(/\s+/).map(s => s[0]).join('').slice(0, 2).toUpperCase() || 'FB';
                return { name: fullName, handle, initials, avatar: tgUser.photo_url || '', isTelegram: true };
            }
            return { name: 'FlimfyBox Cinema', handle: 'Personal Screening Room', initials: 'FB', avatar: '', isTelegram: false };
        }

        function renderSettingsDashboard() {
            const root = document.getElementById('settingsDashboardRoot');
            if (!root) return;

            const autoplay = localStorage.getItem('flimfybox-autoplay') !== 'off';
            const compact = localStorage.getItem('flimfybox-compact') === 'on';
            const calmMotion = localStorage.getItem('flimfybox-calm-motion') === 'on';
            const explicitEnabled = isExplicitModeEnabled();
            const explicitBlur = isExplicitBlurEnabled();
            const theme = FlimfyUI.themePreference(document.documentElement.dataset.themePreference);
            const themeLabel = formatThemeLabel(theme);

            const profile = getDashboardProfile();
            const savedCount = (typeof savedMovieIds !== 'undefined' && savedMovieIds instanceof Set) ? savedMovieIds.size : 0;
            const recentItems = getRecentlyViewed();
            const recentSearchCount = getRecentSearches().length;
            const catalogCount = Array.isArray(allMovies) ? allMovies.length : 0;

            const recentStripHtml = recentItems.length
                ? `<div class="settings-recent-strip">${recentItems.slice(0, 4).map(item => {
                    const payload = encodeURIComponent(JSON.stringify(item)).replace(/'/g, '%27');
                    return `<button type="button" class="settings-recent-tile" data-movie="${payload}" onclick="openCardDetails(JSON.parse(decodeURIComponent(this.dataset.movie)), this.dataset.tmdb === 'true')" data-tmdb="${item.source === 'tmdb'}">
                        <img src="${escapeHtml(artworkUrl(item.image, 'w185'))}" alt="${escapeHtml(item.title)}" loading="lazy" referrerpolicy="no-referrer" onerror="this.onerror=null;this.src='${POSTER_PLACEHOLDER}'">
                        <span>${escapeHtml(item.title)}</span>
                    </button>`;
                }).join('')}</div>`
                : `<div class="settings-empty-strip"><i class="fas fa-film" aria-hidden="true"></i><span>Movies and series you open will appear here for quick resume.</span></div>`;

            root.innerHTML = `
                <section class="settings-dash-hero">
                    <div class="settings-profile-block">
                        <div class="settings-avatar" aria-hidden="true">
                            ${profile.avatar ? `<img src="${escapeHtml(profile.avatar)}" alt="" referrerpolicy="no-referrer">` : `<span>${escapeHtml(profile.initials)}</span>`}
                        </div>
                        <div class="settings-hero-copy">
                            <span class="settings-kicker">CONTROL CENTER</span>
                            <h1>Settings Dashboard</h1>
                            <p>${escapeHtml(profile.name)} · ${escapeHtml(profile.handle)}</p>
                        </div>
                    </div>
                    <div class="settings-hero-actions">
                        <button type="button" class="settings-pill-btn settings-pill-btn--primary" onclick="showHome()">
                            <i class="fas fa-house" aria-hidden="true"></i><span>Back to Home</span>
                        </button>
                        <button type="button" class="settings-pill-btn" onclick="showGlobalChat()">
                            <i class="far fa-comments" aria-hidden="true"></i><span>Community</span>
                        </button>
                        <button type="button" class="settings-pill-btn" onclick="showCredits()">
                            <i class="fas fa-award" aria-hidden="true"></i><span>Credits</span>
                        </button>
                    </div>
                </section>

                <section class="settings-kpi-grid" aria-label="Your activity summary">
                    <button type="button" class="settings-kpi-card" onclick="showMyList()">
                        <span class="settings-kpi-icon"><i class="far fa-heart" aria-hidden="true"></i></span>
                        <div class="settings-kpi-copy">
                            <strong>${savedCount}</strong>
                            <span>Watchlist</span>
                        </div>
                        <i class="fas fa-arrow-right settings-kpi-arrow" aria-hidden="true"></i>
                    </button>
                    <div class="settings-kpi-card">
                        <span class="settings-kpi-icon"><i class="fas fa-clock-rotate-left" aria-hidden="true"></i></span>
                        <div class="settings-kpi-copy">
                            <strong>${recentItems.length}</strong>
                            <span>Viewed</span>
                        </div>
                    </div>
                    <div class="settings-kpi-card">
                        <span class="settings-kpi-icon"><i class="fas fa-${explicitEnabled ? 'lock-open' : 'shield-halved'}" aria-hidden="true"></i></span>
                        <div class="settings-kpi-copy">
                            <strong>${explicitEnabled ? 'Open' : 'Locked'}</strong>
                            <span>18+ Vault</span>
                        </div>
                    </div>
                    <div class="settings-kpi-card">
                        <span class="settings-kpi-icon"><i class="fas fa-clapperboard" aria-hidden="true"></i></span>
                        <div class="settings-kpi-copy">
                            <strong>${catalogCount || 'Live'}</strong>
                            <span id="settingsActiveThemeLabel">${escapeHtml(themeLabel)}</span>
                        </div>
                    </div>
                </section>

                <div class="settings-bento-grid">
                    <section class="settings-card settings-card--wide" aria-labelledby="settingsHeadingAppearance">
                        <div class="settings-card-head">
                            <div>
                                <span class="settings-card-kicker">DISPLAY &amp; CINEMA</span>
                                <h2 id="settingsHeadingAppearance">Appearance &amp; Atmosphere</h2>
                            </div>
                            <span class="settings-card-badge"><i class="fas fa-palette" aria-hidden="true"></i> Live sync</span>
                        </div>

                        <div class="settings-theme-grid" role="group" aria-label="Choose visual theme">
                            ${[
                                ['dark', 'moon', 'Dark Obsidian', 'Warm charcoal & mint', 'is-dark'],
                                ['light', 'sun', 'Light Gallery', 'Crisp daylight surfaces', 'is-light'],
                                ['glass', 'droplet', 'Frosted Glass', 'Soft translucent blur', 'is-glass'],
                                ['system', 'desktop', 'Auto System', 'Matches your device', 'is-system']
                            ].map(([value, icon, title, desc, cls]) => `
                                <button type="button" class="settings-theme-card ${theme === value ? 'selected' : ''}" data-theme-choice="${value}" aria-pressed="${theme === value}" onclick="selectThemeFromSettings('${value}')">
                                    <span class="settings-theme-preview ${cls}" aria-hidden="true">
                                        <span class="stp-bar"></span>
                                        <span class="stp-hero"></span>
                                        <span class="stp-dots"><i></i><i></i><i></i></span>
                                    </span>
                                    <span class="settings-theme-meta">
                                        <strong><i class="fas fa-${icon}" aria-hidden="true"></i> ${title}</strong>
                                        <small>${desc}</small>
                                    </span>
                                </button>
                            `).join('')}
                        </div>

                        <div class="settings-switch-list">
                            <label class="settings-switch-row">
                                <span class="settings-switch-copy">
                                    <strong>Auto-rotate featured spotlight</strong>
                                    <small>Cycle through highlighted movies and series automatically on Home.</small>
                                </span>
                                <input class="settings-switch-input" id="settingsAutoplay" type="checkbox" ${autoplay ? 'checked' : ''} onchange="localStorage.setItem('flimfybox-autoplay', this.checked ? 'on' : 'off'); showToast('Spotlight rotation updated')">
                            </label>
                            <label class="settings-switch-row">
                                <span class="settings-switch-copy">
                                    <strong>Compact poster grid</strong>
                                    <small>Fit more titles per row across Browse, Search, and Collection pages.</small>
                                </span>
                                <input class="settings-switch-input" id="settingsCompact" type="checkbox" ${compact ? 'checked' : ''} onchange="localStorage.setItem('flimfybox-compact', this.checked ? 'on' : 'off'); document.body.classList.toggle('compact-cards', this.checked); showToast('Grid density updated')">
                            </label>
                            <label class="settings-switch-row">
                                <span class="settings-switch-copy">
                                    <strong>Calm motion mode</strong>
                                    <small>Soften 3D card tilt and ambient hover transitions for gentler browsing.</small>
                                </span>
                                <input class="settings-switch-input" id="settingsCalmMotion" type="checkbox" ${calmMotion ? 'checked' : ''} onchange="toggleCalmMotionPreference(this.checked)">
                            </label>
                        </div>
                    </section>

                    <section class="settings-card settings-card--vault" aria-labelledby="settingsHeadingPrivacy">
                        <div class="settings-card-head">
                            <div>
                                <span class="settings-card-kicker">ADULT &amp; PRIVACY (18+)</span>
                                <h2 id="settingsHeadingPrivacy">Private Vault &amp; Unrated</h2>
                            </div>
                            <span class="settings-card-badge ${explicitEnabled ? 'is-unlocked' : ''}">
                                <i class="fas fa-${explicitEnabled ? 'lock-open' : 'shield-halved'}" aria-hidden="true"></i>
                                ${explicitEnabled ? 'Unlocked' : 'Hidden'}
                            </span>
                        </div>

                        <div class="settings-switch-list">
                            <label class="settings-switch-row">
                                <span class="settings-switch-copy">
                                    <strong>Explicit Mode (18+ Vault)</strong>
                                    <small>Stays completely hidden from Home, Browse, and Search.</small>
                                </span>
                                <input class="settings-switch-input" id="settingsExplicitMode" type="checkbox" ${explicitEnabled ? 'checked' : ''} onchange="handleExplicitModeToggle(this.checked)">
                            </label>
                            <label class="settings-switch-row">
                                <span class="settings-switch-copy">
                                    <strong>Safe Blur Preview</strong>
                                    <small>Blur sensitive thumbnails until you explicitly tap to reveal.</small>
                                </span>
                                <input class="settings-switch-input" id="settingsExplicitBlur" type="checkbox" ${explicitBlur ? 'checked' : ''} onchange="setExplicitBlurPreference(this.checked)">
                            </label>
                        </div>

                        <div class="settings-vault-actions">
                            <button type="button" class="settings-tier-btn" onclick="showUnrated()">
                                <i class="fas fa-fire-flame-curved" aria-hidden="true"></i><span>Open Unrated (18+ OTT)</span>
                            </button>
                            ${explicitEnabled ? `
                                <button type="button" class="settings-tier-btn settings-tier-btn--vault" onclick="showExplicit()">
                                    <i class="fas fa-lock-open" aria-hidden="true"></i><span>Open Private Vault</span>
                                </button>
                                <button type="button" class="settings-tier-btn settings-tier-btn--danger" onclick="lockExplicitVault()">
                                    <i class="fas fa-lock" aria-hidden="true"></i><span>Lock Vault Now</span>
                                </button>
                            ` : ''}
                        </div>
                        <p class="settings-card-note">Private Vault is strictly accessible only from this dashboard after 18+ confirmation.</p>
                    </section>

                    <section class="settings-card" aria-labelledby="settingsHeadingHistory">
                        <div class="settings-card-head">
                            <div>
                                <span class="settings-card-kicker">STORAGE &amp; RESUME</span>
                                <h2 id="settingsHeadingHistory">History &amp; Local Data</h2>
                            </div>
                            <span class="settings-card-badge">${recentSearchCount} searches</span>
                        </div>

                        ${recentStripHtml}

                        <div class="settings-data-actions">
                            <button type="button" class="settings-action-row" onclick="clearWatchHistoryFromSettings()">
                                <span><i class="fas fa-clock-rotate-left" aria-hidden="true"></i> Clear watch history</span>
                                <small>${recentItems.length} item${recentItems.length === 1 ? '' : 's'}</small>
                            </button>
                            <button type="button" class="settings-action-row" onclick="clearSearchHistoryFromSettings()">
                                <span><i class="fas fa-magnifying-glass" aria-hidden="true"></i> Clear recent searches</span>
                                <small>${recentSearchCount} saved</small>
                            </button>
                            <button type="button" class="settings-action-row" onclick="resetDisplayPreferences()">
                                <span><i class="fas fa-rotate-left" aria-hidden="true"></i> Reset display defaults</span>
                                <small>Theme &amp; layout</small>
                            </button>
                        </div>
                    </section>

                    <section class="settings-card" aria-labelledby="settingsHeadingShortcuts">
                        <div class="settings-card-head">
                            <div>
                                <span class="settings-card-kicker">WORKSPACE &amp; INFO</span>
                                <h2 id="settingsHeadingShortcuts">Quick Access &amp; Legal</h2>
                            </div>
                        </div>

                        <div class="settings-data-actions">
                            <button type="button" class="settings-action-row" onclick="showMyList()">
                                <span><i class="far fa-bookmark" aria-hidden="true"></i> Open My Watchlist</span>
                                <i class="fas fa-chevron-right" aria-hidden="true"></i>
                            </button>
                            <button type="button" class="settings-action-row" onclick="showUpcoming()">
                                <span><i class="far fa-calendar-check" aria-hidden="true"></i> Coming Soon Calendar</span>
                                <i class="fas fa-chevron-right" aria-hidden="true"></i>
                            </button>
                            <button type="button" class="settings-action-row" onclick="showGlobalChat()">
                                <span><i class="far fa-comments" aria-hidden="true"></i> Global Community Chat</span>
                                <i class="fas fa-chevron-right" aria-hidden="true"></i>
                            </button>
                            <button type="button" class="settings-action-row" onclick="openDmcaFromSettings()">
                                <span><i class="fas fa-scale-balanced" aria-hidden="true"></i> DMCA &amp; Copyright Policy</span>
                                <i class="fas fa-chevron-right" aria-hidden="true"></i>
                            </button>
                            <button type="button" class="settings-action-row" onclick="showCredits()">
                                <span><i class="fas fa-circle-info" aria-hidden="true"></i> About FlimfyBox &amp; TMDb Credits</span>
                                <i class="fas fa-chevron-right" aria-hidden="true"></i>
                            </button>
                        </div>
                    </section>
                </div>
            `;
        }

        window.showSettings = function() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-settings');
            const settingsEl = document.getElementById('settingsContent');
            if (settingsEl) settingsEl.style.display = 'block';
            document.querySelectorAll('.sidebar-link').forEach(el => {
                el.classList.toggle('active', el.dataset.sidebarRoute === 'settings');
            });
            document.querySelectorAll('.header-nav [data-nav], .bottom-nav .nav-item').forEach(el => el.classList.remove('active'));
            renderSettingsDashboard();
            window.scrollTo({ top: 0, behavior: 'auto' });
        };

        window.showCredits = function() {
            showInfoPanel('About & Credits', `
                <div class="credits-source-card">
                    <a class="credits-tmdb-logo-link" href="https://www.themoviedb.org" target="_blank" rel="noopener noreferrer" aria-label="Visit TMDb">
                        <img class="credits-tmdb-logo" src="https://www.themoviedb.org/assets/2/v4/logos/primary-green.svg" alt="TMDb">
                    </a>
                    <div><strong>Movie and TV data</strong><p>TMDb provides catalogue details, audience ratings, artwork and public review excerpts shown in FlimfyBox.</p></div>
                </div>
                <p class="credits-disclaimer">This product uses the TMDB API but is not endorsed or certified by TMDB.</p>
                <p class="info-note">TMDb audience reviews and scores are labeled by their source. FlimfyBox member ratings and reviews are shown separately.</p>
            `, 'circle-info', '<button type="button" class="primary-action" onclick="closeInfoModal()">Done</button>');
        };

        document.addEventListener('keydown', event => {
            if (event.key === 'Escape') {
                closeExplicitDetail();
                closeInfoModal();
            }
        });
        document.body.classList.toggle('compact-cards', localStorage.getItem('flimfybox-compact') === 'on');

        function hideAllPrimaryScreens() {
            document.body.classList.remove('screen-home', 'screen-explore', 'screen-search', 'screen-list', 'screen-unrated', 'screen-explicit', 'screen-settings');
            ['mainContent', 'myListContent', 'searchResultsContent', 'exploreContent', 'unratedContent', 'explicitContent', 'settingsContent'].forEach(id => {
                const el = document.getElementById(id);
                if (el) el.style.display = 'none';
            });
            document.getElementById('genreDetailPage')?.classList.remove('open');
            document.getElementById('searchDropdown')?.classList.remove('active');
        }

        window.showHome = function() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-home');
            document.getElementById('mainContent').style.display = '';

            setActiveNav(0);
            window.scrollTo({ top: 0, behavior: 'smooth' });
        };

        window.showExplore = function() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-explore');
            document.getElementById('exploreContent').style.display = 'block';
            setActiveNav(2);
            renderExploreScreen();
            loadBrowseCollections();
            window.scrollTo({ top: 0, behavior: 'smooth' });
        };

        window.showSearch = function() {
            closeMorePanel();
            closeInfoModal();
            showHome();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-search');
            setActiveNav(1);
            document.getElementById('searchResultsContent').style.display = 'block';
            renderSearchDiscovery();
            if (document.getElementById('searchInput').value.trim()) runTitleSearch(document.getElementById('searchInput').value);
            setTimeout(() => document.getElementById('searchInput').focus(), 120);
        };

        function renderSearchDiscovery() {
            document.querySelector('.search-discover-state').hidden = false;
            document.getElementById('searchHeader').textContent = 'Find your next favourite';
            document.getElementById('searchGrid').innerHTML = '';
            const dropdown = document.getElementById('searchDropdown');
            const recent = getRecentSearches();
            dropdown.innerHTML = recent.length
                ? `<div class="search-empty-state"><strong>Recent searches</strong><div class="search-recent">${recent.map(item => `
                    <button class="search-recent-chip" type="button" data-recent-search="${escapeHtml(item)}">
                        <i class="fas fa-clock-rotate-left"></i>${escapeHtml(item)}
                    </button>`).join('')}</div></div>`
                : '<div class="search-empty-state"><strong>Search your catalogue</strong><span>Try a title, genre, or keyword.</span></div>';
            dropdown.querySelectorAll('[data-recent-search]').forEach(button => {
                button.addEventListener('click', () => {
                    const input = document.getElementById('searchInput');
                    input.value = button.dataset.recentSearch || '';
                    input.dispatchEvent(new Event('input', { bubbles: true }));
                });
            });
            dropdown.classList.add('active');
        }

        window.showMyList = async function() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-list');
            const requestId = ++myListRequestId;
            const grid = document.getElementById('myListGrid');
            document.getElementById('myListContent').style.display = 'block';
            setActiveNav(3);
            grid.innerHTML = '<div class="loader" style="grid-column:1/-1">Loading your saved titles…</div>';
            try {
                const response = await fetchWithTimeout('/api/my-list', { headers: telegramAuthHeaders() });
                const data = await response.json();
                if (requestId !== myListRequestId) return;
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not load My List');
                (data.movies || []).forEach(movie => {
                    if (!allMovies.some(existing => String(existing.id) === String(movie.id))) allMovies.push(movie);
                });
                savedMovieIds = new Set((data.movies || []).map(movie => String(movie.id)));
                grid.innerHTML = data.movies?.length
                    ? renderCards(data.movies, 'grid-card', false)
                    : '<div class="empty-my-list">Your list is empty.<br><span>Save a title with the + button.</span></div>';
            } catch (error) {
                if (requestId !== myListRequestId) return;
                grid.innerHTML = `<div class="empty-my-list">${escapeHtml(error.message)}<br><button class="btn-request" onclick="showMyList()">Try again</button></div>`;
            }
        };

        window.toggleCurrentMyList = async function() {
            const movieId = String(activeDetailsMovieId || '');
            const mutationMovieId = String(movieId || '');
            if (!movieId || !activeMovie || activeMovie.source === 'tmdb' || String(movieId).startsWith('tmdb_')) {
                showToast('Only available titles can be saved right now.');
                return;
            }
            if (myListToggleInFlight) return;
            myListToggleInFlight = true;
            const button = document.getElementById('detailMyListButton');
            if (button) button.disabled = true;
            try {
                // Snapshot the details-page movie. The home carousel changes in
                // the background, so never read a mutable global after await.
                const statusResponse = await fetchWithTimeout(`/api/my-list/${encodeURIComponent(mutationMovieId)}/status`, {
                    headers: telegramAuthHeaders()
                });
                const statusData = await statusResponse.json();
                if (!statusResponse.ok || statusData.status !== 'success') {
                    throw new Error(statusData.message || 'Could not check My List');
                }
                const isSaved = Boolean(statusData.saved);
                if (isSaved) savedMovieIds.add(movieId);
                else savedMovieIds.delete(movieId);
                const response = await fetchWithTimeout(isSaved ? `/api/my-list/${movieId}` : '/api/my-list', {
                    method: isSaved ? 'DELETE' : 'POST',
                    headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                    body: JSON.stringify({ movie_id: movieId })
                });
                const data = await response.json();
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not save title');
                if (String(data.movie_id) !== mutationMovieId || String(activeDetailsMovieId) !== mutationMovieId) {
                    throw new Error('The selected title changed. Please try again.');
                }
                const saved = Boolean(data.saved);
                if (!saved) {
                    savedMovieIds.delete(movieId);
                    if (button) button.innerHTML = '<i class="fas fa-plus"></i>';
                    trackRecommendationEvent('watchlist_remove', movieId);
                    showToast('Removed from My List');
                } else {
                    savedMovieIds.add(movieId);
                    if (button) button.innerHTML = '<i class="fas fa-check"></i>';
                    trackRecommendationEvent('watchlist_add', movieId);
                    showToast('Saved to My List');
                }
                refreshWatchlistAvailabilityButton(movieId);
            } catch (error) {
                showToast(error.message || 'Could not save title');
            } finally {
                myListToggleInFlight = false;
                if (button) button.disabled = false;
            }
        };

        // Pagination State
        let currentPage = 1;
        let isFetching = false;
        let hasMoreMovies = true;
        let catalogueRetryPending = false;
        let failedCataloguePage = null;

        function updateCatalogueAvailabilityUI() {
            document.querySelectorAll('[data-catalogue-availability]').forEach(button => {
                const selected = button.dataset.catalogueAvailability === catalogueAvailability;
                button.classList.toggle('active', selected);
                button.setAttribute('aria-pressed', String(selected));
            });
            const caption = document.getElementById('catalogueAvailabilityCaption');
            if (caption) caption.textContent = catalogueAvailability === 'available'
                ? 'Files you can open now'
                : 'Titles waiting for a FlimfyBox file';
        }

        function matchesCatalogueAvailability(movie) {
            const isAvailable = movie?.is_available === true || movie?.availability_state === 'available';
            const isRequestable = movie?.is_available === false
                || ['unavailable', 'upcoming'].includes(movie?.availability_state)
                || movie?.source === 'tmdb';
            return catalogueAvailability === 'available' ? isAvailable : isRequestable;
        }

        window.setCatalogueAvailability = function(availability) {
            if (!['available', 'request'].includes(availability) || availability === catalogueAvailability) return;
            catalogueAvailability = availability;
            catalogueRequestId += 1;
            catalogueController?.abort();
            catalogueController = null;
            isFetching = false;
            currentPage = 1;
            hasMoreMovies = true;
            catalogueRetryPending = false;
            failedCataloguePage = null;
            updateCatalogueAvailabilityUI();
            document.getElementById('catalogueRetry')?.remove();
            document.getElementById('scrollLoader')?.remove();
            document.getElementById('moreGrid').innerHTML = '<div class="catalogue-loading" role="status"><span></span><span></span><span></span><span></span><span></span><small>Loading titles…</small></div>';
            return loadMovies(1);
        };

        window.retryCatalogue = function() {
            catalogueRetryPending = false;
            loadMovies(failedCataloguePage || currentPage);
        };

        // Load movies from API with Infinite Scroll support
        async function loadMovies(page = 1) {
            if (isFetching || (page > 1 && !hasMoreMovies) || catalogueRetryPending) return;
            isFetching = true;
            const requestId = ++catalogueRequestId;
            const availability = catalogueAvailability;
            const controller = new AbortController();
            catalogueController = controller;
            document.getElementById('catalogueRetry')?.remove();
            const cachedHome = page === 1 ? readHomeCatalogueCache(availability) : null;

            try {
                if (cachedHome) {
                    allMovies = cachedHome.movies;
                    hasMoreMovies = cachedHome.hasMore;
                    renderHome(allMovies);
                    currentPage = 2;
                    completeInitialHomeLoadingStep();
                    if (cachedHome.fresh) {
                        return;
                    }
                }

                // Agar page 1 se zyada hai, toh neeche ek loading spinner dikhao
                if (page > 1) {
                    document.getElementById('moreGrid').insertAdjacentHTML('beforeend', '<div id="scrollLoader" style="grid-column: 1 / -1; text-align: center; padding: 20px;"><div class="loader" style="width:30px;height:30px;border-width:3px;margin:0 auto;"></div></div>');
                }

                const data = await apiRequest(`/api/movies?page=${page}&limit=40&availability=${encodeURIComponent(availability)}`, { signal: controller.signal });
                if (requestId !== catalogueRequestId || availability !== catalogueAvailability) return;
                
                // Naya data aate hi loader hata do
                if (page > 1) {
                    const loader = document.getElementById('scrollLoader');
                    if (loader) loader.remove();
                }

                if (data.status === 'success') {
                    const returnedMovies = Array.isArray(data.movies) ? data.movies : [];
                    const newMovies = returnedMovies
                        .filter(matchesCatalogueAvailability);
                    hasMoreMovies = data.has_more !== false && newMovies.length > 0;
                    
                    if (page === 1) {
                        // Pehli baar: Pura UI setup karo
                        allMovies = newMovies;
                        writeHomeCatalogueCache(newMovies, hasMoreMovies, availability);
                        renderHome(allMovies); 
                        completeInitialHomeLoadingStep();
                    } else {
                        // Scrolling par: Purani movies mein nayi jod do
                        allMovies = [...allMovies, ...newMovies]; 
                        const newCardsHTML = renderCards(newMovies, 'grid-card', false);
                        document.getElementById('moreGrid').insertAdjacentHTML('beforeend', newCardsHTML);
                    }
                    currentPage = page + 1;
                    failedCataloguePage = null;
                }
            } catch (e) {
                if (isAbortError(e) || requestId !== catalogueRequestId) return;
                console.error('Fetch failed', e);
                document.getElementById('scrollLoader')?.remove();
                catalogueRetryPending = true;
                failedCataloguePage = page;
                document.getElementById('moreGrid').insertAdjacentHTML('beforeend', '<div id="catalogueRetry" class="empty-search-state">We could not load more titles.<br><span>Check your connection and try again.</span><button class="btn-request" onclick="retryCatalogue()">Try again</button></div>');
                if (page === 1) completeInitialHomeLoadingStep();
            } finally {
                if (requestId === catalogueRequestId) {
                    isFetching = false;
                    if (catalogueController === controller) catalogueController = null;
                }
            }
        }

        // 🔥 NAYA: Infinite Scroll Listener
        window.addEventListener('scroll', () => {
            // Agar user page ke bottom se 600px upar hai, toh advance mein next page load kar lo
            if (window.innerHeight + window.scrollY >= document.body.offsetHeight - 600) {
                // Check karo ki normal page open hai (Search result open na ho)
                if (document.body.classList.contains('screen-home') && !document.getElementById('detailsPage').classList.contains('open')) {
                    loadMovies(currentPage);
                }
            }
        });

        function renderExploreScreen() {
            if (!genreCatalog) {
                document.getElementById('exploreBody').innerHTML = '<div class="genre-loading"><div class="loader"></div><span>Mapping the real catalogue…</span></div>';
                loadGenreCatalog().then(() => {
                    if (genreCatalog && genreCatalogType === browseType) renderExploreScreen();
                }).catch(error => {
                    document.getElementById('exploreBody').innerHTML = `<div class="empty-search-state">${error.message}</div>`;
                });
                return;
            }

            const query = (document.getElementById('genreSearchInput')?.value || '').trim().toLowerCase();
            const visibleGenres = CANONICAL_GENRE_TAXONOMY.filter(genre => {
                const catalogueGenre = genreCatalog[genre.id];
                // A selected media type should never show empty genre tiles.
                if (browseType !== 'all' && (!catalogueGenre || catalogueGenre.count < 1)) return false;
                const match = genre.label.toLowerCase().includes(query) || genre.group.toLowerCase().includes(query) || genre.description.toLowerCase().includes(query);
                const subqueryMatch = Object.keys(GENRE_ALIASES).some(aliasKey => {
                    const aliasList = GENRE_ALIASES[aliasKey] || [];
                    return aliasList.some(alias => alias.toLowerCase().includes(query));
                });
                return !query || match || subqueryMatch;
            });

            const isCompactBrowse = window.matchMedia('(max-width: 699px)').matches;
            const orderedGenres = isCompactBrowse
                ? visibleGenres
                    .filter(genre => MOBILE_FEATURED_GENRE_ORDER.includes(genre.id))
                    .sort((a, b) => MOBILE_FEATURED_GENRE_ORDER.indexOf(a.id) - MOBILE_FEATURED_GENRE_ORDER.indexOf(b.id))
                : visibleGenres;
            const grouped = isCompactBrowse
                ? [{ groupName: '', items: orderedGenres }]
                : GENRE_GROUP_ORDER.map(groupName => {
                const items = visibleGenres.filter(genre => genre.group === groupName);
                return { groupName, items };
            }).filter(section => section.items.length);

            const body = document.getElementById('exploreBody');
            if (!grouped.length) {
                body.innerHTML = '<div class="empty-search-state" style="margin:20px;">No genres match your search.</div>';
                return;
            }

            body.innerHTML = grouped.map(section => {
                const cards = section.items.map(genre => {
                    const catalogueGenre = genreCatalog[genre.id] || {};
                    const count = catalogueGenre.count || 0;
                    // Browse tiles use curated, stable artwork. Catalogue posters
                    // belong to the genre detail results and must not replace these.
                    const posters = [GENRE_ARTWORK[genre.id]];
                    const palette = getGenreVisualPalette(genre.group);
                    return `
                        <button class="genre-card genre-${genre.id} ${count === 0 ? 'empty' : ''}" type="button" data-genre-id="${escapeHtml(genre.id)}" data-genre-group="${escapeHtml(genre.group)}" style="--genre-from: ${palette.from}; --genre-to: ${palette.to}; --genre-glow: ${palette.glow};">
                            <span class="genre-card-posters poster-count-${Math.min(posters.length, 3)}" aria-hidden="true">
                                ${posters.slice(0, 3).map((poster, index) => `<img class="genre-card-poster genre-card-poster-${index + 1}" src="${escapeHtml(poster)}" alt="" loading="lazy" decoding="async" onerror="this.onerror=null; this.src='${POSTER_PLACEHOLDER}'; this.classList.add('image-fallback')">`).join('')}
                            </span>
                            <div class="genre-card-meta">
                                <span>${count} ${count === 1 ? 'title' : 'titles'}</span>
                                <span>${escapeHtml(genre.group)}</span>
                            </div>
                            <div class="genre-card-name">${escapeHtml(genre.label)}</div>
                        </button>
                    `;
                }).join('');
                return `
                    <section class="genre-section">
                        ${section.groupName ? `<div class="genre-section-title">${section.groupName}</div>` : ''}
                        <div class="genre-card-grid">${cards}</div>
                    </section>
                `;
            }).join('');
        }

        window.openGenreDetail = async function(genreId) {
            const requestId = ++genreDetailRequestId;
            if (genreController) genreController.abort();
            genreController = new AbortController();
            const genre = findGenreById(genreId);
            genreDetailActiveId = genreId;
            genreDetailVisibleCount = 24;
            genreDetailMovies = [];
            let data;
            try {
                await loadGenreCatalog();
                data = await apiRequest(
                    `/api/genre/${encodeURIComponent(genreId)}?type=${encodeURIComponent(browseType)}`,
                    { signal: genreController.signal }
                );
            } catch (error) {
                if (isAbortError(error)) return;
                showToast(error.message || 'Could not load this genre');
                return;
            }
            if (requestId !== genreDetailRequestId) return;
            genreDetailMovies = data.movies || [];
            const count = data.genre?.count || 0;
            const hero = document.getElementById('genreDetailHero');
            const title = document.getElementById('genreDetailTitle');
            const meta = document.getElementById('genreDetailMeta');
            const summary = document.getElementById('genreDetailSummary');
            const grid = document.getElementById('genreDetailGrid');

            title.innerText = genre.label;
            meta.innerText = `${count} ${count === 1 ? 'title' : 'titles'} in the catalogue`;
            summary.innerHTML = `
                <div class="genre-detail-summary-inner">
                    <div class="genre-detail-kicker">${genre.group}</div>
                    <p>${genre.description}</p>
                    <div class="genre-detail-actions">
                    <button class="btn-request" type="button" onclick="showHome();">Browse all</button>
                    ${count === 0 ? `<button class="btn-request btn-sm-outline" type="button" data-action="request-genre-title" data-request-title="${escapeHtml(genre.label)}">Request title</button>` : ''}
                    </div>
                </div>
            `;

            hero.dataset.genre = genreId;
            hero.style.backgroundImage = `url("${GENRE_ARTWORK[genreId]}"), linear-gradient(135deg, ${getGenreVisualPalette(genre.group).from}, ${getGenreVisualPalette(genre.group).to})`;
            hero.style.backgroundSize = 'cover';
            hero.style.backgroundPosition = 'center';
            renderGenreDetailResults(genre, count);

            document.getElementById('exploreContent').style.display = 'none';
            document.getElementById('genreDetailPage').classList.add('open');
            window.scrollTo({ top: 0, behavior: 'smooth' });
        };

        function renderGenreDetailResults(genre, count) {
            const grid = document.getElementById('genreDetailGrid');
            const visibleMovies = genreDetailMovies.slice(0, genreDetailVisibleCount);
            const hasMore = visibleMovies.length < genreDetailMovies.length;
            grid.innerHTML = `
                <div class="genre-catalogue-heading">
                    <div>
                        <span class="genre-catalogue-kicker">Catalogue</span>
                        <h3>${genre.label} titles</h3>
                    </div>
                    <span class="genre-catalogue-count">${count} ${count === 1 ? 'title' : 'titles'}</span>
                </div>
                ${visibleMovies.length
                    ? renderCards(visibleMovies, 'grid-card', false)
                    : '<div class="empty-search-state genre-empty" style="grid-column:1/-1;">Nothing here yet.<br><span>This canonical genre has no titles in the real catalogue.</span></div>'}
                ${hasMore ? `<button class="btn-request genre-load-more" type="button" onclick="loadMoreGenreResults()">Load more</button>` : ''}
            `;
        }

        window.loadMoreGenreResults = function() {
            if (!genreDetailMovies.length || genreDetailVisibleCount >= genreDetailMovies.length) return;
            genreDetailVisibleCount += 24;
            const genre = findGenreById(genreDetailActiveId);
            if (genre) renderGenreDetailResults(genre, genreDetailMovies.length);
        };

        window.closeGenreDetail = function() {
            document.getElementById('genreDetailPage').classList.remove('open');
            document.getElementById('exploreContent').style.display = 'block';
            genreDetailActiveId = null;
            genreDetailMovies = [];
            genreDetailVisibleCount = 24;
            renderExploreScreen();
            document.querySelectorAll('[data-browse-type]').forEach(button => button.classList.toggle('active', button.dataset.browseType === browseType));
            loadBrowseCollections();
        };

        function renderHeroProgress(total, activeIndex) {
            const dots = Array.from({ length: total }, (_, i) =>
                `<button type="button" class="hero-progress-dot ${i === activeIndex ? 'active' : ''}" aria-label="Featured title ${i + 1} of ${total}" aria-pressed="${i === activeIndex ? 'true' : 'false'}" onclick="goToHeroSlide(${i})"><span></span></button>`
            ).join('');
            document.getElementById('heroSlider').insertAdjacentHTML('beforeend', `<div class="hero-progress" role="group" aria-label="Featured title slides">${dots}</div>`);
        }

        function goToHeroSlide(index) {
            if (!heroItems.length) return;
            showHeroSlide(index);
            if (heroTimer) {
                clearInterval(heroTimer);
                heroTimer = setInterval(() => stepHero(1, false), 6500);
            }
        }
        window.goToHeroSlide = goToHeroSlide;

        function showHeroSlide(index) {
            if (!heroItems.length) return;
            heroIndex = (index + heroItems.length) % heroItems.length;
            const movie = heroItems[heroIndex];
            const heroSlider = document.getElementById('heroSlider');
            const openHeroDetails = () => {
                if (!allMovies.some(item => String(item.id) === String(movie.id))) {
                    allMovies.push(movie);
                }
                openDetails(String(movie.id), false);
            };
            const heroListButton = heroSlider.querySelector('.round-button');
            if (heroListButton) {
                heroListButton.onclick = () => {
                    activeMovie = movie;
                    activeDetailsMovieId = String(movie.id);
                    toggleCurrentMyList();
                };
            }
            const heroArtwork = movie.backdrop || movie.image;
            const heroArt = document.getElementById('heroArt');
            const heroArtPrev = document.getElementById('heroArtPrev');
            const artwork = heroArtwork
                ? `url("${artworkUrl(heroArtwork, 'w1280')}"), ${IMAGE_FALLBACK_GRADIENT}`
                : IMAGE_FALLBACK_GRADIENT;
            const slideId = String(movie.id);
            heroSlider.dataset.slideId = slideId;
            const commitBackdrop = () => {
                if (heroSlider.dataset.slideId !== slideId) return;
                if (heroArtPrev && heroArt.style.backgroundImage) {
                    heroArtPrev.style.backgroundImage = heroArt.style.backgroundImage;
                }
                heroSlider.style.backgroundImage = heroArt.style.backgroundImage || artwork;
                heroArt.classList.remove('is-kenburns');
                heroArt.style.opacity = '0';
                heroArt.style.backgroundImage = artwork;
                requestAnimationFrame(() => requestAnimationFrame(() => {
                    heroArt.style.opacity = '1';
                    heroArt.classList.add('is-kenburns');
                }));
            };
            const preload = new Image();
            preload.onload = commitBackdrop;
            preload.onerror = commitBackdrop;
            preload.src = artworkUrl(heroArtwork, 'w1280');
            const copy = heroSlider.querySelector('.hero-info');
            copy.classList.remove('changing');
            requestAnimationFrame(() => copy.classList.add('changing'));
            document.getElementById('heroTitle').innerText = movie.title;
            const heroTypeLabel = window.FlimfyCinema?.isSeriesItem(movie) ? 'TV Series' : (movie.category || 'Film');
            document.getElementById('heroMeta').innerText = [
                movie.year,
                heroTypeLabel,
                movie.language
            ].filter(Boolean).join(' · ');
            document.getElementById('heroDescription').textContent = movie.description || movie.overview || `${movie.genre || movie.category || 'Something new'} for your next movie night. Open this title for its story and available files.`;
            document.querySelector('#heroSlider .eyebrow').innerText = window.FlimfyCinema?.isSeriesItem(movie) ? 'FEATURED SERIES' : 'TRENDING NOW';
            document.getElementById('heroWatch').onclick = openHeroDetails;
            document.getElementById('heroInfo').onclick = openHeroDetails;
            document.getElementById('heroWatch').disabled = false;
            document.getElementById('heroInfo').disabled = false;
            heroSlider.querySelectorAll('.hero-progress-dot').forEach((dot, dotIndex) => {
                const isActive = dotIndex === heroIndex;
                dot.classList.toggle('active', isActive);
                dot.setAttribute('aria-pressed', String(isActive));
            });
            const position = document.getElementById('heroPosition');
            if (position) position.textContent = `${heroIndex + 1} / ${heroItems.length}`;
            const heroPosterImg = document.getElementById('heroPosterImg');
            if (heroPosterImg) {
                const posterSrc = artworkUrl(movie.image || movie.backdrop, 'w500');
                heroPosterImg.src = posterSrc;
                heroPosterImg.alt = `${movie.title || 'Featured'} poster`;
                heroPosterImg.onclick = openHeroDetails;
            }
            const heroPosterMeta = document.getElementById('heroPosterMeta');
            if (heroPosterMeta) {
                heroPosterMeta.textContent = [movie.rating && movie.rating !== 'N/A' ? `★ ${movie.rating}` : '', movie.year || ''].filter(Boolean).join(' · ') || 'Featured';
            }
            const heroPayload = { movie, index: heroIndex, total: heroItems.length, items: heroItems };
            window.__flimfyHeroState = heroPayload;
            window.dispatchEvent(new CustomEvent('flimfy:hero-change', { detail: heroPayload }));
        }

        function stepHero(direction, manual = true) {
            if (!manual && (document.hidden || !document.body.classList.contains('screen-home')
                || document.querySelector('.details-page.open, .info-modal.open')
                || document.getElementById('heroSlider').matches(':hover, :focus-within')
                || window.matchMedia('(prefers-reduced-motion: reduce)').matches
                || localStorage.getItem('flimfybox-autoplay') === 'off')) return;
            if (!heroItems.length) return;
            showHeroSlide(heroIndex + direction);
            if (heroTimer) {
                clearInterval(heroTimer);
                heroTimer = setInterval(() => stepHero(1, false), 6500);
            }
        }
        window.stepHero = stepHero;

        function getRecentSearches() {
            try {
                const items = JSON.parse(localStorage.getItem('flimfybox_recent_searches') || '[]');
                return Array.isArray(items) ? items.slice(0, 6) : [];
            } catch (error) {
                return [];
            }
        }

        function saveRecentSearches(items) {
            localStorage.setItem('flimfybox_recent_searches', JSON.stringify(items.slice(0, 6)));
        }

        function addRecentSearch(term) {
            const value = term.trim();
            if (!value) return;
            const list = getRecentSearches().filter(item => item.toLowerCase() !== value.toLowerCase());
            list.unshift(value);
            saveRecentSearches(list);
        }

        function getRecentlyViewed() {
            try {
                const items = JSON.parse(localStorage.getItem('flimfybox_recently_viewed') || '[]');
                return Array.isArray(items) ? items : [];
            } catch (error) {
                return [];
            }
        }

        function saveRecentlyViewed(items) {
            localStorage.setItem('flimfybox_recently_viewed', JSON.stringify(items.slice(0, 8)));
        }

        function addRecentlyViewed(movie) {
            if (!movie || !movie.title) return;
            const items = getRecentlyViewed().filter(item => String(item.id) !== String(movie.id));
            items.unshift({
                id: movie.id,
                title: movie.title,
                image: movie.image,
                year: movie.year,
                category: movie.category,
                genre: movie.genre,
                source: movie.source || 'local',
                is_available: movie.is_available,
                availability_state: movie.availability_state
            });
            saveRecentlyViewed(items);
        }

        function ensureHomeSectionRow(rowId, title, icon, caption) {
            let row = document.getElementById(rowId);
            if (row) return row;

            const mainContent = document.getElementById('mainContent');
            if (!mainContent) return null;

            const anchor = document.getElementById('rowHollywood') || document.getElementById('rowBollywood') || document.getElementById('rowAnime') || document.getElementById('rowActualNewReleases') || document.getElementById('rowTrending');
            const fallback = document.createElement('div');
            fallback.className = 'movie-row';
            fallback.id = rowId;
            fallback.innerHTML = `
                <div class="row-header">
                    <div class="row-header-left"><i class="fas fa-${icon}"></i> ${title}</div>
                    <span class="row-caption">${caption}</span>
                </div>
                <div class="horizontal-scroll" id="${rowId === 'rowUpcoming' ? 'upcomingScroll' : rowId + 'Scroll'}"></div>
            `;

            if (anchor) {
                mainContent.insertBefore(fallback, anchor);
            } else {
                mainContent.appendChild(fallback);
            }

            return fallback;
        }

        async function loadDailyPicks() {
            const row = document.getElementById('rowDailyPicks');
            const scroll = document.getElementById('dailyPicksScroll');
            const dateLabel = document.getElementById('dailyPicksDate');
            if (!row || !scroll) return;
            if (dailyPickController) dailyPickController.abort();
            const requestId = ++dailyPickRequestId;
            const controller = new AbortController();
            dailyPickController = controller;
            row.style.display = '';
            scroll.innerHTML = '<div class="daily-picks-loading" role="status"><span class="daily-picks-shimmer"></span><span>Loading today’s picks…</span></div>';
            try {
                const response = await fetchWithTimeout('/api/home/daily-picks', {
                    headers: telegramAuthHeaders(), signal: controller.signal
                });
                const data = await response.json();
                if (requestId !== dailyPickRequestId) return;
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Today’s picks could not load.');
                const picks = (Array.isArray(data.movies) ? data.movies : [])
                    .filter(movie => movie && movie.is_available === true && !movie.is_unreleased)
                    .slice(0, 3);
                if (!picks.length) {
                    scroll.innerHTML = '<div class="daily-picks-empty" role="status"><strong>No picks available today</strong><span>Check back in a little while.</span><button type="button" onclick="retryDailyPicks()">Try again</button></div>';
                } else {
                    picks.forEach(movie => {
                        if (!allMovies.some(item => String(item.id) === String(movie.id))) allMovies.push(movie);
                    });
                    scroll.innerHTML = renderCards(picks, 'card', false);
                    scroll.querySelectorAll('.card').forEach((card, index) => {
                        const movie = picks[index];
                        if (movie) card.addEventListener('click', () => {
                            trackRecommendationEvent('daily_pick_click', movie.id, { pick_date: data.date || '' });
                        }, { once: true });
                    });
                }
                if (dateLabel) {
                    const label = data.date_label || data.date || 'Fresh today';
                    dateLabel.textContent = data.personalized ? 'Picked for you' : `Today · ${label}`;
                }
            } catch (error) {
                if (requestId !== dailyPickRequestId) return;
                scroll.innerHTML = `<div class="daily-picks-empty" role="status"><strong>Today’s picks could not load</strong><span>${escapeHtml(error.message || 'Check your connection and try again.')}</span><button type="button" onclick="retryDailyPicks()">Try again</button></div>`;
                if (dateLabel) dateLabel.textContent = 'Try again';
            } finally {
                if (requestId === dailyPickRequestId && dailyPickController === controller) dailyPickController = null;
            }
        }

        window.retryDailyPicks = function() {
            loadDailyPicks();
        };

        function updatePriorityTicketDisplay(value) {
            const parsed = Number(value);
            if (!Number.isFinite(parsed)) return;
            priorityRequestTickets = Math.max(0, Math.floor(parsed));
            const reward = document.getElementById('watchStreakReward');
            const count = document.getElementById('watchStreakTickets');
            const hint = document.getElementById('watchStreakRewardHint');
            if (reward) reward.dataset.ready = priorityRequestTickets > 0 ? 'true' : 'false';
            if (count) {
                count.textContent = String(priorityRequestTickets);
                count.setAttribute('aria-label', `${priorityRequestTickets} priority request tickets ready`);
            }
            if (hint) {
                hint.textContent = priorityRequestTickets > 0
                    ? 'Your next new Mini App request gets a PRIORITY tag.'
                    : 'Earn 1 every 7 days in a row. Tickets stay until used.';
            }
        }

        function renderWatchStreak(data, celebrate = false) {
            const card = document.getElementById('watchStreakCard');
            if (!card) return;
            const streak = Math.max(0, Number(data.current_streak) || 0);
            const best = Math.max(0, Number(data.best_streak) || 0);
            const checkedIn = data.checked_in_today === true;
            const heading = document.getElementById('watchStreakHeading');
            const message = document.getElementById('watchStreakMessage');
            const count = document.getElementById('watchStreakCount');
            const bestLabel = document.getElementById('watchStreakBest');
            const button = document.getElementById('watchStreakCheckin');
            const progressLabel = document.getElementById('watchStreakProgressLabel');
            const progressBar = document.getElementById('watchStreakProgressBar');
            const progressTrack = progressBar?.parentElement;
            const badges = document.getElementById('watchStreakBadges');
            const week = document.getElementById('watchStreakWeek');

            if (heading) {
                heading.textContent = checkedIn
                    ? 'You’re checked in today'
                    : (streak ? 'Keep your streak alive' : 'Start your streak today');
            }
            if (message) {
                message.textContent = checkedIn
                    ? `You’re on a ${streak}-day streak. Come back tomorrow to keep it going.`
                    : (streak
                        ? `Check in today to keep your ${streak}-day streak going.`
                        : 'Check in once a day to build your streak and earn request boosts.');
            }
            if (count) count.textContent = String(streak);
            if (bestLabel) {
                bestLabel.textContent = `Best ${best} · ${Math.max(0, Number(data.total_checkins) || 0)} visits`;
            }
            updatePriorityTicketDisplay(data.priority_tickets);
            if (button) {
                button.disabled = checkedIn || watchStreakCheckinPending;
                button.dataset.checked = checkedIn ? 'true' : 'false';
                button.innerHTML = checkedIn
                    ? '<i class="fas fa-check" aria-hidden="true"></i><span>Checked in</span>'
                    : (watchStreakCheckinPending
                        ? '<i class="fas fa-spinner fa-spin" aria-hidden="true"></i><span>Checking in…</span>'
                        : '<i class="fas fa-bolt" aria-hidden="true"></i><span>Check in today</span>');
            }

            const next = data.next_milestone;
            const nextDays = Math.max(1, Number(next?.days) || 3);
            const progress = Math.min(100, Math.round(streak / nextDays * 100));
            const remaining = Math.max(0, nextDays - streak);
            if (progressLabel) {
                progressLabel.textContent = next
                    ? `${remaining} ${remaining === 1 ? 'check-in' : 'check-ins'} to ${next.name}`
                    : 'All streak badges earned';
            }
            if (progressBar) progressBar.style.width = `${progress}%`;
            if (progressTrack) progressTrack.setAttribute('aria-valuenow', String(progress));

            if (badges) {
                const earned = Array.isArray(data.badges) ? data.badges : [];
                badges.innerHTML = earned.map(badge => `
                    <span class="watch-streak-badge ${badge.unlocked ? 'is-earned' : ''}" role="listitem" aria-label="${escapeHtml(badge.name)}, ${badge.unlocked ? 'earned' : 'locked'}">
                        <i class="fas ${badge.unlocked ? 'fa-award' : 'fa-lock'}" aria-hidden="true"></i>
                        <span>${escapeHtml(badge.name)}</span><span>${Number(badge.days) || 0}d</span>
                    </span>`).join('');
            }
            if (week) {
                week.innerHTML = (Array.isArray(data.week) ? data.week : []).map(day => `
                    <span class="watch-streak-day ${day.done ? 'is-done' : ''} ${day.is_today ? 'is-today' : ''}" role="listitem" aria-label="${escapeHtml(day.label)}${day.done ? ', checked in' : ', not checked in'}">
                        <span>${escapeHtml(day.label)}</span><span class="watch-streak-day-dot" aria-hidden="true"></span>
                    </span>`).join('');
            }
            card.hidden = false;

            if (celebrate && data.new_checkin) {
                const unlocked = (Array.isArray(data.badges) ? data.badges : [])
                    .find(badge => badge.newly_unlocked);
                if (unlocked) {
                    card.classList.remove('is-celebrating');
                    void card.offsetWidth;
                    card.classList.add('is-celebrating');
                    showToast(data.ticket_earned
                        ? `${Math.max(1, Number(data.tickets_earned_count) || 1)} priority request ticket${Number(data.tickets_earned_count) === 1 ? '' : 's'} earned!`
                        : `Badge unlocked: ${unlocked.name}!`);
                    try { tg.HapticFeedback.notificationOccurred('success'); } catch (_error) {}
                    setTimeout(() => card.classList.remove('is-celebrating'), 650);
                } else if (data.ticket_earned) {
                    const earnedCount = Math.max(1, Number(data.tickets_earned_count) || 1);
                    showToast(`${earnedCount} priority request ticket${earnedCount === 1 ? '' : 's'} earned!`);
                    try { tg.HapticFeedback.notificationOccurred('success'); } catch (_error) {}
                } else if (data.new_checkin) {
                    showToast('Daily check-in saved. See you tomorrow!');
                    try { tg.HapticFeedback.notificationOccurred('success'); } catch (_error) {}
                }
            }
        }

        async function loadWatchStreak() {
            const card = document.getElementById('watchStreakCard');
            if (!card || watchStreakLoaded || watchStreakCheckinPending) return;
            if (watchStreakController) watchStreakController.abort();
            const requestId = ++watchStreakRequestId;
            const controller = new AbortController();
            watchStreakController = controller;
            try {
                const response = await fetchWithTimeout('/api/home/daily-checkin', {
                    method: 'GET',
                    headers: telegramAuthHeaders(),
                    signal: controller.signal
                });
                const data = await response.json();
                if (requestId !== watchStreakRequestId) return;
                if (response.status === 401) {
                    watchStreakLoaded = true;
                    card.hidden = true;
                    return;
                }
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not load your streak.');
                renderWatchStreak(data);
                watchStreakLoaded = true;
            } catch (error) {
                if (requestId !== watchStreakRequestId) return;
                console.warn('Daily streak is temporarily unavailable:', error);
                card.hidden = true;
            } finally {
                if (requestId === watchStreakRequestId && watchStreakController === controller) watchStreakController = null;
            }
        }

        window.checkInToday = async function() {
            const button = document.getElementById('watchStreakCheckin');
            if (!button || button.disabled || watchStreakCheckinPending) return;
            watchStreakCheckinPending = true;
            button.disabled = true;
            button.innerHTML = '<i class="fas fa-spinner fa-spin" aria-hidden="true"></i><span>Checking in…</span>';
            if (watchStreakController) watchStreakController.abort();
            const requestId = ++watchStreakRequestId;
            const controller = new AbortController();
            watchStreakController = controller;
            try {
                const response = await fetchWithTimeout('/api/home/daily-checkin', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                    body: JSON.stringify({}),
                    signal: controller.signal
                });
                const data = await response.json();
                if (requestId !== watchStreakRequestId) return;
                if (response.status === 401) throw new Error('Open FlimfyBox inside Telegram to check in.');
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not save your check-in. Try again.');
                renderWatchStreak(data, true);
                watchStreakLoaded = true;
            } catch (error) {
                if (requestId !== watchStreakRequestId) return;
                console.warn('Daily check-in failed:', error);
                showToast(error.message || 'Check-in failed. Please try again.');
                button.disabled = false;
                button.innerHTML = '<i class="fas fa-bolt" aria-hidden="true"></i><span>Try check-in again</span>';
            } finally {
                if (requestId === watchStreakRequestId) watchStreakCheckinPending = false;
                if (requestId === watchStreakRequestId && watchStreakController === controller) watchStreakController = null;
            }
        };

        function renderHome(movies) {
            if (heroTimer) {
                clearInterval(heroTimer);
                heroTimer = null;
            }

            const recentViewed = getRecentlyViewed().filter(matchesCatalogueAvailability);
            const recentScroll = document.getElementById('recentScroll');
            const recentRow = document.getElementById('rowRecent');
            if (recentViewed.length) {
                recentScroll.innerHTML = renderCards(recentViewed, 'card', false);
                recentRow.style.display = '';
            } else {
                recentRow.style.display = 'none';
                recentScroll.innerHTML = '';
            }

            const upcomingRow = ensureHomeSectionRow('rowUpcoming', 'Upcoming', 'calendar-plus', 'Coming soon');
            const upcomingScroll = upcomingRow ? upcomingRow.querySelector('#upcomingScroll') : document.getElementById('upcomingScroll');
            if (upcomingRow && upcomingScroll) {
                const requestId = ++upcomingRequestId;
                upcomingRow.style.display = '';
                upcomingScroll.innerHTML = '<div class="loader">Loading upcoming…</div>';
                loadHomeSection('/api/upcoming?limit=18', 'upcoming')
                    .then(data => {
                        if (requestId !== upcomingRequestId) return;
                        if (data.status !== 'success') throw new Error(data.message || 'Could not load upcoming');
                        const upcoming = (Array.isArray(data.movies) ? data.movies : [])
                            .map(movie => ({ ...movie, source: 'tmdb' }))
                            .filter(movie => FlimfyUI.futureRelease(movie));
                        upcoming.forEach(item => {
                            if (item && item.id) {
                                tmdbMoviesMap[item.id] = { ...item, source: 'tmdb', id: item.id };
                            }
                        });
                        const partialNotice = data.partial
                            ? '<div class="upcoming-partial-note" role="status">Some release data is temporarily unavailable. This list may be incomplete.</div>'
                            : '';
                        const emptyState = data.partial
                            ? '<div class="search-empty-state">Upcoming titles are temporarily unavailable.<br><span>Please check again shortly.</span></div>'
                            : '<div class="search-empty-state">No upcoming titles right now.<br><span>Check back soon.</span></div>';
                        upcomingScroll.innerHTML = partialNotice + (upcoming.length
                            ? renderCards(upcoming, 'card', true)
                            : emptyState);
                        upcomingRow.style.display = '';
                    })
                    .catch(error => {
                        if (requestId !== upcomingRequestId) return;
                        console.error('Upcoming load failed:', error);
                        upcomingScroll.innerHTML = '<div class="search-empty-state">Upcoming is temporarily unavailable.</div>';
                        upcomingRow.style.display = '';
                    });
            }

            loadWatchStreak();

            const catalogueRows = [
                {
                    row: 'rowHollywood',
                    target: 'hollywoodScroll',
                    matches: movie => {
                        const category = String(movie.category || '').toLowerCase();
                        const contentType = String(movie.content_type || '').toLowerCase();
                        const language = String(movie.language || '').toLowerCase();
                        const genre = String(movie.genre || '').toLowerCase();
                        if (/(anime|korean|japan|chinese)/.test(`${category} ${contentType} ${genre}`)) return false;
                        return /(^|[^a-z])hollywood([^a-z]|$)/.test(category)
                            || (
                                ['english', 'english movie', 'english movies', 'movie', 'movies', 'film', 'films'].includes(category)
                                && /(^|[^a-z])english([^a-z]|$)/.test(language)
                            );
                    }
                },
                {
                    row: 'rowBollywood',
                    target: 'bollywoodScroll',
                    matches: movie => {
                        const category = String(movie.category || '').toLowerCase();
                        const contentType = String(movie.content_type || '').toLowerCase();
                        const language = String(movie.language || '').toLowerCase();
                        const genre = String(movie.genre || '').toLowerCase();
                        if (/anime|korean|japan|chinese/.test(`${category} ${contentType} ${genre}`)) return false;
                        return /(^|[^a-z])(bollywood|hindi)([^a-z]|$)/.test(category)
                            || /(^|[^a-z])hindi([^a-z]|$)/.test(language);
                    }
                },
                {
                    row: 'rowAnime',
                    target: 'animeScroll',
                    matches: movie => /(^|[^a-z])anime([^a-z]|$)/.test(
                        `${movie.category || ''} ${movie.content_type || ''} ${movie.genre || ''}`.toLowerCase()
                    )
                }
            ];
            catalogueRows.forEach(({ row, target, matches }) => {
                const items = movies.filter(movie => matchesCatalogueAvailability(movie) && matches(movie)).slice(0, 12);
                const rowElement = document.getElementById(row);
                document.getElementById(target).innerHTML = items.length
                    ? renderCards(items, 'card', false)
                    : '';
                rowElement.style.display = items.length ? '' : 'none';
            });

            // These rows must not depend on the first paginated catalogue page.
            // Load their own bounded collections so older titles are visible
            // immediately without forcing users to scroll through the entire
            // catalogue first.
            loadHomeSection('/api/home/catalogue-rows', 'catalogue-rows')
                .then(data => {
                    if (data.status !== 'success') throw new Error(data.message || 'Could not load catalogue rows');
                    const collections = data.collections || {};
                    [
                        ['rowHollywood', 'hollywoodScroll', collections.hollywood],
                        ['rowBollywood', 'bollywoodScroll', collections.bollywood],
                        ['rowAnime', 'animeScroll', collections.anime]
                    ].forEach(([row, target, items]) => {
                        const list = (Array.isArray(items) ? items : []).filter(matchesCatalogueAvailability);
                        document.getElementById(target).innerHTML = list.length
                            ? renderCards(list, 'card', false)
                            : '';
                        document.getElementById(row).style.display = list.length ? '' : 'none';
                    });
                })
                .catch(error => console.error('Catalogue rows load failed:', error));

            const unratedRow = document.getElementById('rowUnrated');
            const unratedScroll = document.getElementById('unratedScroll');
            if (unratedRow && unratedScroll) {
                const applyUnratedHomeData = (data) => {
                    if (!data || data.status !== 'success') return;
                    const items = Array.isArray(data.items) ? data.items : [];
                    items.forEach(movie => {
                        if (!allMovies.some(existing => String(existing.id) === String(movie.id))) {
                            allMovies.push(movie);
                        }
                    });
                    const visible = items.filter(matchesCatalogueAvailability).slice(0, 12);
                    unratedScroll.innerHTML = visible.length
                        ? renderCards(visible, 'card', false)
                        : '';
                    unratedRow.style.display = visible.length ? '' : 'none';
                };
                loadHomeSection('/api/unrated?page=1&limit=14&include_platforms=0', 'unrated-home-row', applyUnratedHomeData)
                    .then(applyUnratedHomeData)
                    .catch(error => console.warn('Unrated home row load deferred:', error));
            }

            const requestId = ++newReleaseRequestId;
            loadHomeSection('/api/home/new-releases', 'new-releases')
                .then(data => {
                    if (requestId !== newReleaseRequestId) return;
                    if (data.status !== 'success') throw new Error(data.message || 'Could not load new releases');
                    const newReleases = (data.movies || []).filter(matchesCatalogueAvailability);
                    const newReleasesRow = document.getElementById('rowActualNewReleases');
                    const newReleasesCaption = newReleasesRow.querySelector('.row-caption');
                    if (newReleasesCaption) {
                        const releaseWindow = Number(data.window_days) || 60;
                        newReleasesCaption.innerText = `Released in the last ${releaseWindow} days`;
                    }
                    document.getElementById('actualNewReleasesScroll').innerHTML = newReleases.length
                        ? renderCards(newReleases, 'card', false)
                        : '<div class="search-empty-state">No qualifying new releases right now.<br><span>Recently added catalogue titles are shown below.</span></div>';
                    newReleasesRow.style.display = '';
                })
                .catch(error => {
                    console.error('New release load failed:', error);
                    const fallbackRow = document.getElementById('rowActualNewReleases');
                    const fallbackCaption = fallbackRow?.querySelector('.row-caption');
                    if (fallbackCaption) fallbackCaption.innerText = 'Released in the last 60 days';
                    document.getElementById('actualNewReleasesScroll').innerHTML = '<div class="search-empty-state">No qualifying new releases right now.<br><span>Recently added catalogue titles are shown below.</span></div>';
                })
                .finally(completeInitialHomeLoadingStep);

            const trendingRequest = ++trendingRequestId;
            const applyTrendingData = (data, isLiveRefresh = false) => {
                if (trendingRequest !== trendingRequestId) return;
                if (data.status !== 'success') throw new Error(data.message || 'Could not load trending titles');
                const trending = (Array.isArray(data.results) ? data.results : []).filter(matchesCatalogueAvailability);
                const trendingRow = document.getElementById('rowTrending');
                document.getElementById('trendingScroll').innerHTML = trending.length
                    ? renderCards(trending.slice(0, 12), 'card', false)
                    : '';
                trendingRow.style.display = trending.length ? '' : 'none';
                const heroSlider = document.getElementById('heroSlider');
                const nextHeroItems = trending.slice(0, Number(data.hero_limit || 10))
                    .filter((movie, index, items) => items.findIndex(item => String(item.id) === String(movie.id)) === index);
                if (!nextHeroItems.length) {
                    if (!isLiveRefresh) showCatalogueHeroFallback(movies);
                    return;
                }
                const prevSignature = heroItems.map(item => String(item.id)).join(',');
                const nextSignature = nextHeroItems.map(item => String(item.id)).join(',');
                if (isLiveRefresh && prevSignature === nextSignature) {
                    return;
                }
                heroItems = nextHeroItems;
                heroSlider.classList.remove('is-loading');
                heroIndex = 0;
                heroSlider.querySelector('.hero-progress')?.remove();
                renderHeroProgress(heroItems.length, heroIndex);
                showHeroSlide(heroIndex);
                if (heroTimer) {
                    clearInterval(heroTimer);
                    heroTimer = null;
                }
                heroTimer = setInterval(() => stepHero(1, false), 6500);
            };
            loadHomeSection('/api/home/trending?source=day', 'trending', freshData => {
                try {
                    applyTrendingData(freshData, true);
                } catch (error) {
                    console.warn('Trending live refresh apply failed:', error);
                }
            })
                .then(data => applyTrendingData(data, false))
                .catch(error => {
                    console.error('Trending load failed:', error);
                    if (trendingRequest !== trendingRequestId) return;
                    showCatalogueHeroFallback(movies);
                })
                .finally(completeInitialHomeLoadingStep);

            const moreGrid = document.getElementById('moreGrid');
            moreGrid.innerHTML = movies.length
                ? renderCards(movies, 'grid-card', false)
                : (catalogueAvailability === 'available'
                    ? '<div class="catalogue-empty"><i class="fas fa-film" aria-hidden="true"></i><strong>No available titles are listed yet</strong><span>Try the Request tab to browse titles without a file.</span></div>'
                    : '<div class="catalogue-empty"><i class="fas fa-circle-check" aria-hidden="true"></i><strong>No titles are waiting for a file</strong><span>There are no unavailable titles in this list right now.</span></div>');
        }

        function showCatalogueHeroFallback(movies) {
            heroItems = movies.slice(0, 5);
            const heroSlider = document.getElementById('heroSlider');
            heroSlider.classList.remove('is-loading');
            heroSlider.querySelector('.hero-progress')?.remove();
            if (heroItems.length) {
                heroIndex = 0;
                renderHeroProgress(heroItems.length, 0);
                showHeroSlide(0);
                document.querySelector('#heroSlider .eyebrow').textContent = 'FROM THE CATALOGUE';
            } else {
                document.getElementById('heroTitle').textContent = 'Your next story is on its way';
                document.getElementById('heroMeta').textContent = 'New titles will appear here';
                document.getElementById('heroDescription').textContent = 'Search for a title or explore the collections below.';
                document.getElementById('heroWatch').disabled = true;
                document.getElementById('heroInfo').disabled = true;
            }
        }

        window.openCardDetails = function(movie, isTMDB) {
            if (isTMDB) tmdbMoviesMap[movie.id] = movie;
            if (!isTMDB && !allMovies.some(item => String(item.id) === String(movie.id))) {
                allMovies.push(movie);
            }
            openDetails(String(movie.id), isTMDB);
        };

        function renderCards(movies, cardClass = 'card', forceTMDB = false) {
            if (!movies.length) return '<div class="search-empty-state">No titles to show right now.<br><span>Check back soon.</span></div>';
            return movies.map(m => {
                const isTMDB = forceTMDB || m.source === 'tmdb';
                const available = m.is_available === true || m.availability_state === 'available';
                const unavailable = m.is_available === false || ['unavailable', 'upcoming'].includes(m.availability_state) || isTMDB;
                const upcoming = FlimfyUI.futureRelease(m);
                const badge = available
                    ? '<span class="card-badge available"><i class="fas fa-circle-check" aria-hidden="true"></i> Available</span>'
                    : unavailable
                        ? `<span class="card-badge request"><i class="fas fa-${upcoming ? 'calendar' : 'bell'}" aria-hidden="true"></i> ${upcoming ? 'Coming soon' : 'Request'}</span>`
                        : '<span class="card-badge unknown" title="Availability has not been confirmed">Checking</span>';
                const ratingNum = parseFloat(m.rating);
                const hasRating = Number.isFinite(ratingNum) && ratingNum > 0;
                const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem(m));
                const hoverMeta = [
                    hasRating ? `★ ${ratingNum.toFixed(1)}` : '',
                    isSeries ? 'Series' : (m.year && String(m.year) !== '0' ? String(m.year) : '')
                ].filter(Boolean).join(' · ');
                const hoverSnippet = String(m.description || m.overview || '').replace(/\s+/g, ' ').trim();
                const hoverSubtitle = hoverSnippet
                    ? (hoverSnippet.length > 84 ? `${hoverSnippet.slice(0, 81).trim()}…` : hoverSnippet)
                    : [m.genre || m.category, m.language].filter(Boolean).join(' · ');
                const payload = encodeURIComponent(JSON.stringify(m)).replace(/'/g, '%27');
                return `<button type="button" class="${cardClass}" aria-label="Open ${escapeHtml(m.title)}"
                    data-movie="${payload}" data-tmdb="${isTMDB}"
                    onclick="openCardDetails(JSON.parse(decodeURIComponent(this.dataset.movie)), this.dataset.tmdb === 'true')">
                    <span class="card-poster-wrap">
                        <img src="${escapeHtml(artworkUrl(m.image))}" alt="${escapeHtml(m.title)} poster" class="card-img" loading="lazy" decoding="async" width="342" height="513"
                            onload="this.classList.add('is-loaded')"
                            onerror="this.onerror=null; this.src='${POSTER_PLACEHOLDER}'; this.classList.add('image-fallback','is-loaded')">
                        <span class="card-hover-veil" aria-hidden="true">
                            <span class="card-hover-copy">
                                <strong class="card-hover-title">${escapeHtml(m.title)}</strong>
                                ${hoverSubtitle ? `<span class="card-hover-desc">${escapeHtml(hoverSubtitle)}</span>` : ''}
                                <span class="card-hover-meta-row">
                                    ${hoverMeta ? `<span class="card-hover-score">${escapeHtml(hoverMeta)}</span>` : '<span></span>'}
                                    <span class="card-hover-cue"><i class="fas fa-arrow-up-right-from-square"></i></span>
                                </span>
                                <span class="card-hover-watch"><i class="fas fa-play"></i> Watch</span>
                            </span>
                        </span>
                    </span>
                    <div class="card-title">${escapeHtml(m.title)}</div>
                    <div class="card-meta"><span>${escapeHtml(FlimfyUI.identityLabel(m))}</span>${badge}</div>
                </button>`;
            }).join('');
        }

// Hybrid Search: prefixes while typing; broader discovery only on explicit submit.
let searchTimeout;
let searchRequestId = 0;
let highlightedSearchIndex = -1;
const searchResultCache = new Map();

document.getElementById('genreSearchInput')?.addEventListener('input', () => renderExploreScreen());

function setSearchExpanded(expanded) {
    document.getElementById('searchInput').setAttribute('aria-expanded', String(expanded));
    document.getElementById('searchDropdown').classList.toggle('active', expanded);
    if (!expanded) document.getElementById('searchInput').removeAttribute('aria-activedescendant');
}

function rememberSearchResults(results) {
    results.forEach(movie => {
        if (movie.source === 'tmdb') tmdbMoviesMap[movie.id] = movie;
        else if (!allMovies.some(item => String(item.id) === String(movie.id))) allMovies.push(movie);
    });
}

function renderSearchMatches(query, results, { pending = false, committed = false, failed = false } = {}) {
    const dropdown = document.getElementById('searchDropdown');
    const onSearchPage = document.body.classList.contains('screen-search');
    rememberSearchResults(results);
    const status = pending ? 'Matching titles…' : failed ? 'Could not refresh matches. Try again.' :
        results.length ? `${results.length} matching title${results.length === 1 ? '' : 's'}` :
        committed ? 'No matching titles found.' : 'No titles start with this yet. Keep typing or search all titles.';
    dropdown.innerHTML = `<div class="search-dropdown-label" role="status">${escapeHtml(status)}</div>` + results.slice(0, 8).map((movie, index) => {
        const prefix = FlimfyUI.searchKey(movie.title).startsWith(FlimfyUI.searchKey(query));
        const title = prefix
            ? `<mark>${escapeHtml(movie.title.slice(0, query.length))}</mark>${escapeHtml(movie.title.slice(query.length))}`
            : escapeHtml(movie.title);
        return `<button type="button" class="search-item" id="search-option-${index}" role="option" aria-selected="false" data-result-id="${escapeHtml(movie.id)}">
            <img src="${escapeHtml(artworkUrl(movie.image, 'w185'))}" alt="" loading="lazy" onerror="this.onerror=null;this.src='${POSTER_PLACEHOLDER}'">
            <span class="search-item-info"><span class="search-item-title">${title}</span>
            <span class="search-item-meta"><span>${escapeHtml(FlimfyUI.identityLabel(movie))}</span><span>${movie.is_available === true ? 'Available' : FlimfyUI.availabilityLabel(movie)}</span></span></span>
            <i class="fas fa-arrow-up-right-from-square" aria-hidden="true"></i></button>`;
    }).join('') + `<button class="search-all" type="button">Search all titles for “${escapeHtml(query)}” <span aria-hidden="true">↗</span></button>`;
    dropdown.querySelectorAll('[data-result-id]').forEach(button => {
        button.addEventListener('click', () => {
            const movie = results.find(item => String(item.id) === button.dataset.resultId);
            if (!movie) return;
            addRecentSearch(movie.title);
            setSearchExpanded(false);
            openCardDetails(movie, movie.source === 'tmdb');
        });
    });
    dropdown.querySelector('.search-all').addEventListener('click', () => triggerSearchAgain());
    highlightedSearchIndex = -1;
    document.getElementById('searchInput').removeAttribute('aria-activedescendant');
    setSearchExpanded(!onSearchPage && document.activeElement === document.getElementById('searchInput'));
    if (onSearchPage) {
        document.querySelector('.search-discover-state').hidden = true;
        document.getElementById('searchHeader').textContent = committed ? `Results for “${query}”` : `Titles starting with “${query}”`;
        const grid = document.getElementById('searchGrid');
        grid.innerHTML = results.length ? renderCards(results, 'grid-card') :
            `<div class="search-empty-state" role="status"><strong>${escapeHtml(status)}</strong>${pending ? '' : committed && !failed
                ? '<span>Can’t find it? Send a title request.</span><button class="btn-request" type="button" data-request-search>Request this title</button>'
                : '<button class="btn-request" type="button" data-search-retry>Search all titles</button>'}</div>`;
        grid.querySelector('[data-search-retry]')?.addEventListener('click', () => triggerSearchAgain());
        grid.querySelector('[data-request-search]')?.addEventListener('click', () => requestMovie(query));
    }
}

async function runTitleSearch(query, committed = false) {
    clearTimeout(searchTimeout);
    const currentId = ++searchRequestId;
    if (searchController) searchController.abort();
    const q = query.trim();
    document.getElementById('clearSearchBtn').style.display = q ? 'block' : 'none';
    if (!q) {
        renderSearchDiscovery();
        document.getElementById('searchInput').setAttribute('aria-expanded', 'true');
        return;
    }
    const key = `${committed ? 'full' : 'prefix'}:${FlimfyUI.searchKey(q)}`;
    const cached = searchResultCache.get(key);
    const immediate = cached?.results || FlimfyUI.prefixMatches(allMovies, q);
    if (committed) addRecentSearch(q);
    renderSearchMatches(q, immediate, { pending: !cached, committed });
    if (cached && Date.now() - cached.time < 120000) return;
    const execute = async () => {
        searchController = new AbortController();
        const signal = searchController.signal;
        try {
            const response = await fetchWithTimeout(`/api/search?q=${encodeURIComponent(q)}${committed ? '' : '&autocomplete=1'}`, { signal }, committed ? 8000 : 5000);
            const data = await response.json();
            if (currentId !== searchRequestId || signal.aborted) return;
            if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Search failed');
            const raw = Array.isArray(data.results) ? data.results : [];
            const results = committed ? raw : FlimfyUI.prefixMatches(raw, q);
            searchResultCache.set(key, { results, time: Date.now() });
            if (searchResultCache.size > 80) searchResultCache.delete(searchResultCache.keys().next().value);
            renderSearchMatches(q, results, { committed });
        } catch (error) {
            if (isAbortError(error) || currentId !== searchRequestId) return;
            renderSearchMatches(q, immediate, { committed, failed: true });
        }
    };
    if (committed) await execute();
    else searchTimeout = setTimeout(execute, 140);
}

window.triggerSearchAgain = function() {
    const input = document.getElementById('searchInput');
    if (!input.value.trim()) { input.focus(); return; }
    if (!document.body.classList.contains('screen-search')) {
        closeDetails(); closeMorePanel(); closeInfoModal();
        document.body.classList.remove('screen-home', 'screen-explore', 'screen-list');
        document.body.classList.add('screen-search');
        setActiveNav(1);
        ['mainContent', 'exploreContent', 'myListContent'].forEach(id => document.getElementById(id).style.display = 'none');
        document.getElementById('genreDetailPage').classList.remove('open');
        document.getElementById('searchResultsContent').style.display = 'block';
    }
    runTitleSearch(input.value, true);
    input.blur();
};

window.clearSearchInput = function() {
    const input = document.getElementById('searchInput');
    input.value = '';
    runTitleSearch('');
    input.focus();
};

document.getElementById('searchInput').addEventListener('input', event => runTitleSearch(event.target.value));
document.getElementById('searchInput').addEventListener('focus', event => {
    if (event.target.value.trim()) runTitleSearch(event.target.value);
    else if (document.body.classList.contains('screen-search')) renderSearchDiscovery();
});
document.getElementById('searchInput').addEventListener('keydown', event => {
    const dropdown = document.getElementById('searchDropdown');
    const options = dropdown.classList.contains('active') ? Array.from(dropdown.querySelectorAll('[role="option"]')) : [];
    if (['ArrowDown', 'ArrowUp'].includes(event.key) && options.length) {
        event.preventDefault();
        highlightedSearchIndex = highlightedSearchIndex < 0
            ? (event.key === 'ArrowDown' ? 0 : options.length - 1)
            : (highlightedSearchIndex + (event.key === 'ArrowDown' ? 1 : -1) + options.length) % options.length;
        options.forEach((option, i) => option.setAttribute('aria-selected', String(i === highlightedSearchIndex)));
        const active = options[highlightedSearchIndex];
        event.target.setAttribute('aria-activedescendant', active.id);
        active.scrollIntoView({ block: 'nearest' });
    } else if (event.key === 'Enter') {
        event.preventDefault();
        if (highlightedSearchIndex >= 0 && options[highlightedSearchIndex]) options[highlightedSearchIndex].click();
        else triggerSearchAgain();
    } else if (event.key === 'Escape') {
        setSearchExpanded(false);
    }
});


// Hide dropdown if clicked outside
document.addEventListener('click', (e) => {
    const genreAction = e.target.closest('[data-action="request-genre-title"]');
    if (genreAction) {
        requestMovie(genreAction.dataset.requestTitle || '');
        return;
    }
    const genreCard = e.target.closest('[data-genre-id]');
    if (genreCard) {
        openGenreDetail(genreCard.dataset.genreId);
        return;
    }
    const dropdown = document.getElementById('searchDropdown');
    const container = document.querySelector('.search-section');
    if (!container.contains(e.target)) {
        setSearchExpanded(false);
    }
});
document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
        setSearchExpanded(false);
        closeTrailer();
        closeWebPlayer();
    }
});
        window.shareCurrentMovie = async function() {
            if (!activeMovie) {
                showToast('Open a movie first');
                return;
            }

            const title = String(activeMovie.title || 'this movie').trim();
            const movieId = activeMovie.id;
            const shareUrl = movieId
                ? `${window.location.origin}/webapp?movie=${encodeURIComponent(movieId)}`
                : window.location.href;
            const shareText = `Watch ${title} on FlimfyBox 🎬`;

            try {
                if (navigator.share) {
                    await navigator.share({ title: `${title} · FlimfyBox`, text: shareText, url: shareUrl });
                    return;
                }
            } catch (error) {
                if (error && error.name === 'AbortError') return;
            }

            const telegramShareUrl = `https://t.me/share/url?url=${encodeURIComponent(shareUrl)}&text=${encodeURIComponent(shareText)}`;
            try {
                if (tg && typeof tg.openTelegramLink === 'function') {
                    tg.openTelegramLink(telegramShareUrl);
                    return;
                }
            } catch (_error) {
                // Fall through to clipboard for browsers and older Telegram clients.
            }

            try {
                await navigator.clipboard.writeText(`${shareText}\n${shareUrl}`);
                showToast('Share link copied');
            } catch (_error) {
                showToast('Copy the movie link from your browser');
            }
        };

        // Details
        function resolutionRank(value) {
            const text = String(value || '').toLowerCase();
            if (/\b(?:2160p|4k|uhd)\b/.test(text)) return 4;
            if (/\b1440p\b/.test(text)) return 3;
            if (/\b1080p\b/.test(text)) return 2;
            if (/\b720p\b/.test(text)) return 1;
            if (/\b(?:480p|360p)\b/.test(text)) return 0;
            return -1;
        }
        function sortMovieFilesForDisplay(files) {
            return (Array.isArray(files) ? files : []).slice().sort((left, right) => {
                const qualityOrder = resolutionRank(right?.quality) - resolutionRank(left?.quality);
                if (qualityOrder) return qualityOrder;
                const labelOrder = String(right?.quality || '').localeCompare(String(left?.quality || ''), undefined, { numeric: true });
                return labelOrder || Number(left?.id || 0) - Number(right?.id || 0);
            });
        }
        function renderMovieDownloadOptions(movieId, files) {
            const sortedFiles = sortMovieFilesForDisplay(files).filter(file =>
                Number.isSafeInteger(Number(movieId)) && Number(movieId) > 0
                && Number.isSafeInteger(Number(file?.id)) && Number(file.id) > 0
            );
            if (!sortedFiles.length) {
                return '<div class="download-empty"><i class="fas fa-folder-open"></i><span>No downloadable versions are listed yet.</span></div>';
            }
            const highestRank = Math.max(...sortedFiles.map(file => resolutionRank(file.quality)));
            let html = `<div class="download-panel-heading">
                <span class="section-kicker">YOUR WATCH OPTIONS</span>
                <h2>Choose a version</h2>
                <p>${sortedFiles.length} available ${sortedFiles.length === 1 ? 'file' : 'files'} · pick the quality that works best for you</p>
            </div><div class="download-file-list">`;
            sortedFiles.forEach(file => {
                const quality = formatMiniAppQuality(file.quality) || 'Available file';
                const extraInfo = String(file.extra_info || '').trim();
                const fileMeta = extraInfo || 'Available in catalogue';
                const size = String(file.size || '').trim();
                const isBest = highestRank >= 0 && resolutionRank(file.quality) === highestRank;
                html += `<button class="download-option" type="button" aria-label="Download ${escapeHtml(quality)} version" onclick="downloadMovie(${Number(movieId)}, ${Number(file.id)})">
                    <span class="download-option-quality"><i class="fas fa-film"></i><span>${escapeHtml(quality)}</span>${isBest ? '<span class="download-best-tag">BEST AVAILABLE</span>' : ''}</span>
                    <span class="download-option-meta">${escapeHtml(fileMeta)}${size ? ` <span class="download-file-size">${escapeHtml(size)}</span>` : ''}</span>
                    <span class="download-option-action"><span>Get file</span><i class="fas fa-arrow-down"></i></span>
                </button>`;
            });
            return html + '</div>';
        }
        function setMovieDetailsMeta(movie, seasonCount = 0) {
            const cinema = window.FlimfyCinema;
            const isSeries = seasonCount > 0 || Boolean(cinema?.isSeriesItem(movie));
            const detailsPage = document.getElementById('detailsPage');
            if (detailsPage) detailsPage.dataset.mediaMode = isSeries ? 'series' : 'movie';

            const meta = cinema
                ? cinema.buildDetailMetadataItems(movie, isSeries, seasonCount)
                : {
                    kicker: isSeries ? 'TV SERIES' : 'FEATURE FILM',
                    year: movie.year || 'Year unavailable',
                    durationOrSeasons: '',
                    certification: '',
                    genres: movie.genre || 'Genre unavailable',
                    language: movie.language || 'Audio details below',
                    rating: '',
                    primaryCtaLabel: isSeries ? 'Browse episodes' : 'Watch & Download',
                    shareAriaLabel: isSeries ? 'Share series' : 'Share movie'
                };

            const kickerNode = document.getElementById('dpTypeKicker');
            if (kickerNode) kickerNode.textContent = meta.kicker;

            const storyKicker = document.getElementById('dpStoryKicker');
            if (storyKicker) storyKicker.textContent = isSeries ? 'SERIES PREMISE' : 'THE STORY';

            const certNode = document.getElementById('dpCertification');
            if (certNode) {
                certNode.textContent = meta.certification;
                certNode.hidden = !meta.certification;
            }

            const scoreNode = document.getElementById('dpInlineScore');
            if (scoreNode) {
                scoreNode.innerHTML = meta.rating ? `<i class="fas fa-star" aria-hidden="true"></i> ${escapeHtml(meta.rating)}` : '';
                scoreNode.hidden = !meta.rating;
            }

            const year = movie.year || String(movie.release_date || movie.first_air_date || '').slice(0, 4);
            const yearNode = document.getElementById('dpYear');
            if (yearNode) yearNode.textContent = year && String(year) !== '0' ? String(year) : 'Year unavailable';

            const durationWrap = document.getElementById('dpDurationWrap');
            const durationNode = document.getElementById('dpDuration');
            if (durationWrap && durationNode) {
                durationNode.textContent = meta.durationOrSeasons;
                durationWrap.hidden = !meta.durationOrSeasons;
            }

            document.getElementById('dpGenre').textContent = meta.genres
                || movie.genre
                || (window.FlimfyUI ? FlimfyUI.contentLabel(movie) : '')
                || 'Genre unavailable';
            document.getElementById('dpLanguage').textContent = movie.language || 'Audio details below';

            const ctaLabel = document.getElementById('dpPrimaryCtaLabel');
            if (ctaLabel) ctaLabel.textContent = meta.primaryCtaLabel;
            const ctaIcon = document.getElementById('dpPrimaryCtaIcon');
            if (ctaIcon) ctaIcon.className = isSeries ? 'fas fa-layer-group' : 'fas fa-download';
            const shareBtn = document.getElementById('detailShareButton');
            if (shareBtn) shareBtn.setAttribute('aria-label', meta.shareAriaLabel);
        }

        function applyDetailSynopsis(rawText) {
            const descNode = document.getElementById('dpDesc');
            const toggleBtn = document.getElementById('dpDescToggle');
            const teaserNode = document.getElementById('dpVisionTeaser');
            const state = window.FlimfyCinema
                ? window.FlimfyCinema.getSynopsisState(rawText)
                : { text: String(rawText || '').trim() || 'Story details are not available yet.', canToggle: false };
            if (descNode) {
                descNode.innerText = state.text;
                descNode.classList.toggle('is-clamped', state.canToggle);
            }
            if (toggleBtn) {
                toggleBtn.hidden = !state.canToggle;
                toggleBtn.textContent = 'Read full synopsis';
                toggleBtn.setAttribute('aria-expanded', 'false');
            }
            if (teaserNode) {
                const clean = String(rawText || '').replace(/\s+/g, ' ').trim();
                const isPlaceholder = !clean || /^(details and availability are loading|no description available|story details are not available)/i.test(clean);
                if (!isPlaceholder) {
                    teaserNode.textContent = clean;
                    teaserNode.hidden = false;
                }
            }
        }

        window.toggleDetailSynopsis = function() {
            const descNode = document.getElementById('dpDesc');
            const toggleBtn = document.getElementById('dpDescToggle');
            if (!descNode || !toggleBtn) return;
            const expanding = descNode.classList.contains('is-clamped');
            descNode.classList.toggle('is-clamped', !expanding);
            toggleBtn.textContent = expanding ? 'Show less' : 'Read full synopsis';
            toggleBtn.setAttribute('aria-expanded', String(expanding));
        };

        function renderDetailCastAndCrew(movie) {
            const wrap = document.getElementById('castSectionWrap');
            const container = document.getElementById('castSection');
            if (!container) return;
            if (typeof window.__flimfyRenderTopCast === 'function') {
                if (wrap) wrap.hidden = false;
                window.__flimfyRenderTopCast(movie);
                return;
            }
            const credits = window.FlimfyCinema
                ? window.FlimfyCinema.parseCredits(movie?.cast, movie?.director)
                : [];
            if (!credits.length) {
                container.innerHTML = '<p class="cast-empty-state">Cast &amp; crew details are not available for this title yet.</p>';
                if (wrap) wrap.hidden = false;
                return;
            }
            container.innerHTML = credits.map(person => `
                <article class="credit-card" data-tone="${escapeHtml(person.tone)}">
                    <span class="credit-avatar" aria-hidden="true">${escapeHtml(person.initials)}</span>
                    <div class="credit-copy">
                        <strong class="credit-name">${escapeHtml(person.name)}</strong>
                        <span class="credit-role">${escapeHtml(person.role)}</span>
                    </div>
                </article>
            `).join('');
            if (wrap) wrap.hidden = false;
        }

        function renderDetailSimilarTitles(movie) {
            const section = document.getElementById('similarSection');
            const grid = document.getElementById('similarGrid');
            const kicker = document.getElementById('similarKicker');
            const heading = document.getElementById('similarHeading');
            if (!section || !grid || !window.FlimfyCinema) return;
            const pool = [
                ...allMovies,
                ...Object.values(tmdbMoviesMap || {})
            ];
            const isSeries = window.FlimfyCinema.isSeriesItem(movie);
            const similar = window.FlimfyCinema.selectSimilarTitles(movie, pool, 10);
            if (!similar.length) {
                grid.innerHTML = '';
                section.hidden = true;
                return;
            }
            if (kicker) kicker.textContent = isSeries ? 'MORE SERIES LIKE THIS' : 'MORE FILMS LIKE THIS';
            if (heading) heading.textContent = isSeries ? 'Similar Series' : 'Similar Movies';
            grid.innerHTML = renderCards(similar, 'card', false);
            section.hidden = false;
        }
        const DETAIL_CACHE_PREFIX = 'flimfybox:detail:v2:';
        const DETAIL_CACHE_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
        const DETAIL_RATING_FRESH_MS = 5 * 60 * 1000;
        const DETAIL_REVIEWS_FRESH_MS = 60 * 1000;
        function readDetailCache(key, freshForMs) {
            try {
                if (typeof localStorage === 'undefined') return null;
                const stored = JSON.parse(localStorage.getItem(DETAIL_CACHE_PREFIX + key) || 'null');
                const savedAt = Number(stored?.savedAt);
                if (!stored?.value || !Number.isFinite(savedAt)) return null;
                const age = Math.max(0, Date.now() - savedAt);
                if (age > DETAIL_CACHE_RETENTION_MS) {
                    localStorage.removeItem(DETAIL_CACHE_PREFIX + key);
                    return null;
                }
                const storedFreshFor = Number.isFinite(Number(stored.freshForMs))
                    ? Number(stored.freshForMs) : freshForMs;
                return { value: stored.value, isFresh: age < storedFreshFor, savedAt };
            } catch (_error) {
                return null;
            }
        }
        function writeDetailCache(key, value, freshForMs) {
            try {
                if (typeof localStorage === 'undefined') return;
                localStorage.setItem(DETAIL_CACHE_PREFIX + key, JSON.stringify({
                    savedAt: Date.now(),
                    freshForMs: Math.max(0, Number(freshForMs) || 0),
                    value
                }));
            } catch (_error) {
                // Storage may be disabled or full; the network path remains authoritative.
            }
        }
        function hasProviderRating(payload) {
            return Boolean(window.FlimfyVerdict?.summarize(payload || {}).score !== null);
        }
        function detailMediaType(movie) {
            const typeHint = [movie?.media_type, movie?.content_type, movie?.category]
                .filter(Boolean).join(' ').toLowerCase();
            return /\b(tv|series|web\s*series)\b/.test(typeHint) ? 'tv' : 'movie';
        }
        function mergeRatingCache(previous, incoming) {
            const merged = { ...(previous || {}), ...(incoming || {}) };
            let retainedStaleScore = false;
            for (const provider of ['imdb', 'tmdb']) {
                const fresh = incoming?.[provider];
                const saved = previous?.[provider];
                if ((!fresh || fresh.score === null || fresh.score === undefined)
                    && saved && saved.score !== null && saved.score !== undefined) {
                    merged[provider] = saved;
                    retainedStaleScore = true;
                }
            }
            if (retainedStaleScore) merged.cache_status = 'stale_cached';
            return merged;
        }
        function ratingDetailCacheKey(movie) {
            const id = String(movie?.id || '').trim();
            const tmdbId = String(movie?.tmdb_id || '').trim();
            const imdbId = String(movie?.imdb_id || '').trim();
            return `rating:${id}:${tmdbId}:${imdbId}:${detailMediaType(movie)}`;
        }
        function reviewDetailCacheKey(movie, source) {
            return `reviews:${String(movie?.id || '').trim()}:${String(movie?.tmdb_id || '').trim()}:${detailMediaType(movie)}:${source}`;
        }
        function backgroundDetailRefreshDelay(attempt) {
            return Math.min(1200 * (2 ** Math.max(0, attempt)), 6000) + Math.floor(Math.random() * 400);
        }
        function loadMovieRatingSources(movie, isTMDB, requestId, signal, refreshAttempt = 0, forceRefresh = false) {
            const meterContainer = document.getElementById('flimfyVerdict');
            if (!window.FlimfyVerdict) return;
            const cacheKey = ratingDetailCacheKey(movie);
            const cached = readDetailCache(cacheKey, DETAIL_RATING_FRESH_MS);
            const savedRating = cached && hasProviderRating(cached.value) ? cached.value : null;
            if (savedRating) {
                window.FlimfyVerdict.render(meterContainer, null, {
                    ...savedRating,
                    cache_status: cached.isFresh ? 'fresh' : 'stale_cached'
                });
                if (!forceRefresh && cached.isFresh) return Promise.resolve(savedRating);
            } else if (refreshAttempt === 0) {
                window.FlimfyVerdict.renderLoading(meterContainer);
            }
            const endpoint = window.FlimfyVerdict.endpointFor(movie, isTMDB);
            if (!endpoint) {
                if (!savedRating) window.FlimfyVerdict.renderUnavailable(meterContainer);
                return Promise.resolve(null);
            }
            return fetchWithTimeout(endpoint, { signal }, 4500)
                .then(async response => {
                    const data = await response.json();
                    if (!response.ok || data.status !== 'success') {
                        throw new Error(data.message || 'Ratings are temporarily unavailable');
                    }
                    return data;
                })
                .then(data => {
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movie.id)) return;
                    const merged = mergeRatingCache(savedRating, data);
                    if (hasProviderRating(merged)) {
                        const cacheFreshFor = data.cache_status === 'fresh' ? DETAIL_RATING_FRESH_MS : 0;
                        writeDetailCache(cacheKey, merged, cacheFreshFor);
                        window.FlimfyVerdict.render(meterContainer, null, merged);
                    } else if (savedRating) {
                        window.FlimfyVerdict.render(meterContainer, null, {
                            ...savedRating, cache_status: 'stale_cached'
                        });
                    } else {
                        window.FlimfyVerdict.render(meterContainer, null, data);
                    }
                    if (['refreshing', 'stale'].includes(data.cache_status) && refreshAttempt < 2) {
                        window.setTimeout(() => {
                            if (requestId !== detailsRequestId || signal?.aborted) return;
                            loadMovieRatingSources(movie, isTMDB, requestId, signal, refreshAttempt + 1, true);
                        }, backgroundDetailRefreshDelay(refreshAttempt));
                    }
                })
                .catch(error => {
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movie.id) || isAbortError(error)) return;
                    if (savedRating) {
                        window.FlimfyVerdict.render(meterContainer, null, {
                            ...savedRating, cache_status: 'stale_cached'
                        });
                    } else if (refreshAttempt === 0) {
                        window.FlimfyVerdict.renderUnavailable(meterContainer);
                    }
                });
        }
        function bindFlimfyReviewForm(container, movieId, movie, requestId, signal) {
            const form = container?.querySelector('.flimfy-review-form');
            if (!form) return;
            const input = form.querySelector('.flimfy-review-input');
            const status = form.querySelector('.flimfy-review-status');
            const submit = form.querySelector('.flimfy-review-submit');
            form.addEventListener('submit', async event => {
                event.preventDefault();
                if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movie.id)) return;
                const review = String(input?.value || '').trim();
                if (review.length < 20 || review.length > 800) {
                    if (status) status.textContent = 'Write between 20 and 800 characters.';
                    return;
                }
                if (submit) submit.disabled = true;
                if (status) status.textContent = 'Saving your review…';
                try {
                    const response = await fetchWithTimeout(`/api/movie/${encodeURIComponent(movieId)}/reviews`, {
                        method: 'POST',
                        signal,
                        headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                        body: JSON.stringify({ review })
                    });
                    const data = await response.json();
                    if (!response.ok || data.status !== 'success') {
                        throw new Error(data.message || 'Could not save your review.');
                    }
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movie.id)) return;
                    showToast('✓ FlimfyBox review saved');
                    loadFlimfyCommunityReviews(movie, requestId, signal, 0, null, true);
                } catch (error) {
                    if (requestId !== detailsRequestId || isAbortError(error)) return;
                    if (status) status.textContent = error.message || 'Could not save your review.';
                    if (submit) submit.disabled = false;
                }
            });
        }
        function loadFlimfyCommunityReviews(movie, requestId, signal, refreshAttempt = 0, refreshOnly = null, forceRefresh = false) {
            const container = document.getElementById('flimfyReviews');
            if (!container || !window.FlimfyVerdict) return;
            const rawId = String(movie?.id || '').trim();
            const movieId = rawId;
            const isCatalogued = /^\d+$/.test(movieId) && movie.source !== 'tmdb';
            const tmdbId = String(movie?.tmdb_id || rawId.replace(/^tmdb_/, '')).trim();
            const mediaType = detailMediaType(movie);
            const isExternalTitle = movie?.source === 'tmdb' || /^tmdb_\d+$/.test(rawId);
            const audienceEndpoint = isExternalTitle && /^\d+$/.test(tmdbId)
                ? `/api/tmdb/${mediaType}/${encodeURIComponent(tmdbId)}/audience-reviews`
                : isCatalogued
                    ? `/api/movie/${encodeURIComponent(movieId)}/audience-reviews`
                    : null;
            const flimfyCacheKey = reviewDetailCacheKey(movie, 'flimfybox');
            const tmdbCacheKey = reviewDetailCacheKey(movie, 'tmdb');
            const savedFlimfy = readDetailCache(flimfyCacheKey, DETAIL_REVIEWS_FRESH_MS);
            const savedTmdb = readDetailCache(tmdbCacheKey, DETAIL_REVIEWS_FRESH_MS);
            const state = {
                flimfy: savedFlimfy?.value || null,
                tmdb: savedTmdb?.value || null,
                flimfyLoading: false,
                tmdbLoading: false,
                flimfyUnavailable: false,
                tmdbUnavailable: false
            };
            if (!isCatalogued) state.flimfy = { status: 'success', reviews: [], review_count: 0, can_review: false };
            if (!audienceEndpoint) state.tmdb = { status: 'success', reviews: [], review_count: 0, linked: false };

            const requestReviewPayload = (endpoint, headers = {}, timeoutMs = 4000) => fetchWithTimeout(endpoint, { signal, headers }, timeoutMs)
                .then(async response => {
                    const data = await response.json();
                    if (!response.ok || data.status !== 'success') {
                        throw new Error(data.message || 'Community reviews are temporarily unavailable.');
                    }
                    return data;
                });
            const isCurrent = () => requestId === detailsRequestId
                && String(activeMovie?.id) === rawId && !signal?.aborted;
            const renderState = () => {
                if (!isCurrent()) return;
                const hasCachedOrReturnedFeed = Boolean(state.flimfy || state.tmdb);
                const anyLoading = state.flimfyLoading || state.tmdbLoading;
                if (!hasCachedOrReturnedFeed && anyLoading) {
                    window.FlimfyVerdict.renderReviews(container, { status: 'loading' });
                    return;
                }
                if (!hasCachedOrReturnedFeed && state.flimfyUnavailable && state.tmdbUnavailable) {
                    window.FlimfyVerdict.renderReviews(container, { status: 'unavailable' });
                    return;
                }
                const flimfy = state.flimfy;
                const tmdb = state.tmdb;
                window.FlimfyVerdict.renderReviews(container, {
                    status: 'success',
                    reviews: flimfy?.reviews || [],
                    review_count: flimfy?.review_count ?? 0,
                    user_review: flimfy?.user_review || '',
                    can_review: Boolean(flimfy?.can_review),
                    is_catalogued: isCatalogued,
                    is_upcoming: Boolean(movie?.is_upcoming || flimfy?.is_upcoming),
                    tmdb_reviews: tmdb?.reviews || [],
                    tmdb_review_count: tmdb?.review_count ?? 0,
                    tmdb_cache_status: tmdb?.cache_status
                        || (state.tmdbUnavailable ? 'unavailable' : state.tmdbLoading ? 'refreshing' : 'fresh'),
                    tmdb_linked: tmdb ? tmdb.linked !== false : Boolean(audienceEndpoint),
                    tmdb_unavailable: state.tmdbUnavailable,
                    flimfy_unavailable: state.flimfyUnavailable,
                    tmdb_loading: state.tmdbLoading,
                    flimfy_loading: state.flimfyLoading
                });
                if (isCatalogued && flimfy?.can_review !== undefined) {
                    bindFlimfyReviewForm(container, movieId, movie, requestId, signal);
                }
                if (flimfy) {
                    syncInlinePlayStoreReviewMeta(movieId, flimfy);
                    if (!window.__flimfyMemberReviewsByMovie) window.__flimfyMemberReviewsByMovie = {};
                    window.__flimfyMemberReviewsByMovie[String(movieId)] = Array.isArray(flimfy.reviews) ? flimfy.reviews : [];
                    window.dispatchEvent(new CustomEvent('flimfy:member-reviews-loaded', {
                        detail: { movieId: String(movieId), movie, reviews: flimfy.reviews || [] }
                    }));
                }
            };
            const persistFlimfyReviews = data => {
                const value = {
                    status: 'success',
                    reviews: Array.isArray(data.reviews) ? data.reviews : [],
                    review_count: Number.isFinite(Number(data.review_count)) ? Number(data.review_count) : 0,
                    is_upcoming: Boolean(data.is_upcoming)
                };
                writeDetailCache(flimfyCacheKey, value, DETAIL_REVIEWS_FRESH_MS);
            };
            const acceptSource = (source, data) => {
                if (!isCurrent()) return;
                if (source === 'flimfybox') {
                    state.flimfy = data;
                    state.flimfyLoading = false;
                    state.flimfyUnavailable = false;
                    persistFlimfyReviews(data);
                } else {
                    state.tmdbLoading = false;
                    state.tmdbUnavailable = false;
                    state.tmdb = data;
                    if (data.linked !== false && data.cache_status === 'fresh') {
                        writeDetailCache(tmdbCacheKey, {
                            status: 'success', source: 'TMDb', linked: true,
                            reviews: Array.isArray(data.reviews) ? data.reviews : [],
                            review_count: Number.isFinite(Number(data.review_count)) ? Number(data.review_count) : 0,
                            cache_status: 'fresh'
                        }, DETAIL_REVIEWS_FRESH_MS);
                    }
                }
                renderState();
                if (source === 'tmdb' && data.cache_status === 'stale' && refreshAttempt < 2) {
                    window.setTimeout(() => {
                        if (!isCurrent()) return;
                        loadFlimfyCommunityReviews(movie, requestId, signal, refreshAttempt + 1, 'tmdb');
                    }, backgroundDetailRefreshDelay(refreshAttempt));
                }
            };
            const rejectSource = source => {
                if (!isCurrent()) return;
                if (source === 'flimfybox') {
                    state.flimfyLoading = false;
                    state.flimfyUnavailable = true;
                } else {
                    state.tmdbLoading = false;
                    state.tmdbUnavailable = true;
                }
                renderState();
            };

            const skipFlimfy = refreshOnly === 'tmdb'
                || (!forceRefresh && savedFlimfy?.isFresh && isCatalogued
                    && typeof savedFlimfy.value?.can_review === 'boolean');
            if (isCatalogued && !skipFlimfy) {
                state.flimfyLoading = true;
                requestReviewPayload(`/api/movie/${encodeURIComponent(movieId)}/reviews`, telegramAuthHeaders(), 3500)
                    .then(data => acceptSource('flimfybox', data))
                    .catch(() => rejectSource('flimfybox'));
            }
            const skipTmdb = refreshOnly === 'flimfy'
                || (!forceRefresh && savedTmdb?.isFresh && Boolean(audienceEndpoint));
            if (audienceEndpoint && !skipTmdb) {
                state.tmdbLoading = true;
                requestReviewPayload(audienceEndpoint, {}, 4000)
                    .then(data => acceptSource('tmdb', data))
                    .catch(() => rejectSource('tmdb'));
            } else if (audienceEndpoint && savedTmdb?.value) {
                state.tmdb = {
                    ...savedTmdb.value,
                    cache_status: savedTmdb.isFresh ? 'fresh' : 'stale_cached'
                };
            }
            renderState();
        }
        window.retryCurrentDetailSources = function(kind = 'all') {
            const movie = activeMovie;
            const detailsPage = document.getElementById('detailsPage');
            if (!movie || !detailsPage?.classList.contains('open')) return;
            const requestId = detailsRequestId;
            const signal = detailsController?.signal;
            if (signal?.aborted) return;
            const isTMDB = movie.source === 'tmdb' || /^tmdb_\d+$/.test(String(movie.id || ''));
            if (kind === 'all' || kind === 'ratings') {
                loadMovieRatingSources(movie, isTMDB, requestId, signal, 0, true);
            }
            if (kind === 'all' || kind === 'reviews') {
                loadFlimfyCommunityReviews(movie, requestId, signal, 0, null, true);
            }
            if (kind === 'all' || kind === 'personal') {
                if (isTMDB) {
                    renderUnavailableCommunityRating(movie.title || 'this title');
                } else if (movie.is_upcoming) {
                    renderLockedCommunityRating(movie.title || 'this title');
                } else {
                    renderCommunityRating(movie.id, movie.title || 'this title', requestId, signal);
                }
            }
        };
        const DETAIL_TAB_ORDER = ['download', 'rating', 'cast', 'reviews'];

        window.switchDetailTab = function(tabName, options = {}) {
            const normalized = DETAIL_TAB_ORDER.includes(tabName) ? tabName : 'download';
            if (typeof document.querySelectorAll !== 'function') return normalized;
            const tabs = Array.from(document.querySelectorAll('#detailTabList [data-detail-tab]'));
            const panels = Array.from(document.querySelectorAll('#detailTabsShell [data-detail-panel]'));
            tabs.forEach(tab => {
                const isActive = tab.getAttribute('data-detail-tab') === normalized;
                tab.setAttribute('aria-selected', String(isActive));
                tab.tabIndex = isActive ? 0 : -1;
                if (tab.classList) tab.classList.toggle('is-active', isActive);
                if (isActive && options.focusTab && typeof tab.focus === 'function') {
                    tab.focus();
                }
            });
            panels.forEach(panel => {
                const isActive = panel.getAttribute('data-detail-panel') === normalized;
                panel.hidden = !isActive;
                if (panel.classList) panel.classList.toggle('is-active', isActive);
            });
            if ((normalized === 'rating' || normalized === 'reviews') && typeof window.__flimfyStartDetailEnhancements === 'function') {
                window.__flimfyStartDetailEnhancements();
            }
            return normalized;
        };

        window.handleDetailTabKeydown = function(event) {
            if (!event) return;
            const activeTab = event.target?.closest?.('[data-detail-tab]');
            if (!activeTab) return;
            const current = activeTab.getAttribute('data-detail-tab');
            const currentIndex = DETAIL_TAB_ORDER.indexOf(current);
            if (currentIndex < 0) return;
            let nextIndex = null;
            if (event.key === 'ArrowRight') nextIndex = (currentIndex + 1) % DETAIL_TAB_ORDER.length;
            else if (event.key === 'ArrowLeft') nextIndex = (currentIndex - 1 + DETAIL_TAB_ORDER.length) % DETAIL_TAB_ORDER.length;
            else if (event.key === 'Home') nextIndex = 0;
            else if (event.key === 'End') nextIndex = DETAIL_TAB_ORDER.length - 1;
            if (nextIndex === null) return;
            event.preventDefault();
            window.switchDetailTab(DETAIL_TAB_ORDER[nextIndex], { focusTab: true });
        };

        window.scrollToDetailDownloads = function() {
            if (typeof window.switchDetailTab === 'function') {
                window.switchDetailTab('download');
            }
            const target = document.getElementById('dpLinks');
            if (!target) return;
            target.scrollIntoView({ behavior: 'smooth', block: 'start' });
        };
        window.scrollToCommunityRating = function() {
            if (typeof window.switchDetailTab === 'function') {
                window.switchDetailTab('rating');
            }
            const target = document.getElementById('communityRating');
            if (!target) return;
            target.scrollIntoView({ behavior: 'smooth', block: 'start' });
        };

        window.openDetails = function(id, isTMDB) {
            const movie = isTMDB ? tmdbMoviesMap[id] : allMovies.find(m => m.id == id);
            if (!movie) return;
            if (!isTMDB) trackRecommendationEvent('miniapp_open_details', movie.id);
            activeMovie = movie;
            activeDetailsMovieId = isTMDB ? String(id) : String(movie.id);
            addRecentlyViewed(movie);
            const requestId = ++detailsRequestId;
            if (detailsController) detailsController.abort();
            detailsController = new AbortController();
            const myListButton = document.getElementById('detailMyListButton');
            if (myListButton) {
                myListButton.innerHTML = savedMovieIds.has(String(movie.id))
                    ? '<i class="fas fa-check"></i>' : '<i class="fas fa-plus"></i>';
                refreshMyListButton(movie.id, myListButton);
            }
            const detailsPage = document.getElementById('detailsPage');
            const detailsBackdrop = document.getElementById('dpBackdrop');
            const detailsPoster = document.getElementById('dpFloatPoster');
            const detailsTitle = document.getElementById('dpTitle');
            const detailsDescription = document.getElementById('dpDesc');
            setMovieDetailsMeta(movie);
            window.switchDetailTab('download');
            detailsPage.scrollTop = 0;
            document.getElementById('searchDropdown').classList.remove('active');
            const detailsArtwork = movie.backdrop || movie.image;
            detailsBackdrop.style.backgroundImage = detailsArtwork
                ? `url("${artworkUrl(detailsArtwork, 'w1280')}"), ${IMAGE_FALLBACK_GRADIENT}`
                : IMAGE_FALLBACK_GRADIENT;
            detailsPoster.src = artworkUrl(movie.image);
            detailsPoster.onerror = () => {
                detailsPoster.onerror = null;
                detailsPoster.src = POSTER_PLACEHOLDER;
            };
            detailsTitle.innerText = movie.title || 'Loading details…';
            applyDetailSynopsis(movie.description || 'Details and availability are loading…');
            renderDetailCastAndCrew(movie);
            renderDetailSimilarTitles(movie);
            document.getElementById('dpTrailerBtn').innerHTML = '';
            if (isTMDB || movie.source === 'tmdb') {
                renderUnavailableCommunityRating(movie.title || 'this title');
            } else if (movie.is_upcoming) {
                renderLockedCommunityRating(movie.title || 'this title');
            } else {
                window.FlimfyVerdict?.renderLoading(
                    document.getElementById('flimfyVerdict'),
                    document.getElementById('flimfyReviews')
                );
                document.getElementById('communityRating').innerHTML = '<p class="community-rating-summary">Loading your rating…</p>';
            }
            document.getElementById('dpSeasons').innerHTML = '';
            document.getElementById('dpLinks').innerHTML = '<div class="dl-heading">Loading available files…</div>';
            detailsPage.classList.add('open', 'is-loading');
            window.__flimfyActiveDetailMovie = movie;
            window.dispatchEvent(new CustomEvent('flimfy:details-open', { detail: { movie, initial: true } }));
            // The card already contains the title, poster, year, rating and genre.
            // Show that immediately while files/cast finish loading in the background.
            detailsPage.classList.remove('is-loading');
            if (isTMDB || movie.is_upcoming || movie.is_available === false) {
                const backdropImg = movie.backdrop || movie.image;
                document.getElementById('dpBackdrop').style.backgroundImage = backdropImg
                    ? `url("${artworkUrl(backdropImg, 'w1280')}"), ${IMAGE_FALLBACK_GRADIENT}`
                    : IMAGE_FALLBACK_GRADIENT;
                document.getElementById('dpFloatPoster').src = artworkUrl(movie.image);
                document.getElementById('dpTitle').innerText = movie.title;
                window.dispatchEvent(new CustomEvent('flimfy:details-open', { detail: { movie, initial: false } }));
                setMovieDetailsMeta(movie);
                applyDetailSynopsis(movie.description || 'No description available.');
                renderDetailCastAndCrew(movie);
                renderDetailSimilarTitles(movie);
                // Only show "upcoming" UI if the movie is genuinely pre-release.
                // A TMDB result that has already released should show the Request flow.
                const isGenuinelyUpcoming = FlimfyUI.futureRelease(movie);
                if (isGenuinelyUpcoming) {
                    renderUpcomingActions(movie);
                } else {
                    renderUnavailableAction(movie, isTMDB || movie.source === 'tmdb');
                }
                loadMovieRatingSources(movie, isTMDB, requestId, detailsController.signal);
                loadFlimfyCommunityReviews(movie, requestId, detailsController.signal);
                if (!isTMDB && movie.source !== 'tmdb' && !movie.is_upcoming) {
                    renderCommunityRating(movie.id, movie.title || 'this title', requestId, detailsController.signal);
                }
                if (isTMDB || movie.source === 'tmdb') {
                    const mediaType = movie.media_type === 'tv' ? 'tv' : 'movie';
                    const rawTmdbId = String(movie.tmdb_id || movie.id || '')
                        .replace(/^tmdb_(?:movie|tv)_/, '')
                        .replace(/^tmdb_/, '');
                    if (/^\d+$/.test(rawTmdbId)) {
                        const tmdbCacheKey = `tmdb:${mediaType}:${rawTmdbId}`;
                        const cachedTmdbEntry = movieDetailsCache.get(tmdbCacheKey);
                        const cachedTmdb = cachedTmdbEntry
                            && Date.now() - cachedTmdbEntry.cachedAt < movieDetailsCacheTtlMs
                            ? cachedTmdbEntry.movie
                            : null;
                        const applyTmdbEnrichment = enriched => {
                            if (!enriched || requestId !== detailsRequestId || String(activeDetailsMovieId) !== String(id)) return;
                            const merged = {
                                ...movie,
                                ...enriched,
                                id: movie.id,
                                source: 'tmdb',
                                is_available: false,
                            };
                            activeMovie = merged;
                            tmdbMoviesMap[id] = merged;
                            setMovieDetailsMeta(merged);
                            const richBackdrop = merged.backdrop || merged.image;
                            if (richBackdrop) {
                                document.getElementById('dpBackdrop').style.backgroundImage =
                                    `url("${artworkUrl(richBackdrop, 'w1280')}"), ${IMAGE_FALLBACK_GRADIENT}`;
                            }
                            if (merged.image) {
                                document.getElementById('dpFloatPoster').src = artworkUrl(merged.image);
                            }
                            if (merged.title) {
                                document.getElementById('dpTitle').innerText = merged.title;
                            }
                            window.__flimfyActiveDetailMovie = merged;
                            window.dispatchEvent(new CustomEvent('flimfy:details-open', { detail: { movie: merged, initial: false } }));
                            applyDetailSynopsis(merged.description || 'No description available.');
                            renderDetailCastAndCrew(merged);
                            const nowUpcoming = FlimfyUI.futureRelease(merged);
                            if (nowUpcoming !== isGenuinelyUpcoming || (nowUpcoming && merged.release_date !== movie.release_date)) {
                                if (nowUpcoming) {
                                    renderUpcomingActions(merged);
                                } else {
                                    renderUnavailableAction(merged, true);
                                }
                            }
                        };
                        if (cachedTmdb) {
                            applyTmdbEnrichment(cachedTmdb);
                        } else {
                            fetchWithTimeout(
                                `/api/tmdb/${mediaType}/${encodeURIComponent(rawTmdbId)}/details`,
                                { signal: detailsController.signal },
                                12000,
                            )
                                .then(res => res.json().then(data => ({ ok: res.ok, data })))
                                .then(({ ok, data }) => {
                                    if (!ok || data?.status !== 'success' || !data.movie) return;
                                    movieDetailsCache.set(tmdbCacheKey, { movie: data.movie, cachedAt: Date.now() });
                                    applyTmdbEnrichment(data.movie);
                                })
                                .catch(error => {
                                    if (!isAbortError(error)) {
                                        console.debug('TMDb detail enrichment skipped:', error);
                                    }
                                });
                        }
                    }
                }
                detailsPage.classList.remove('is-loading');
                return;
            }

            const cachedDetailsEntry = movieDetailsCache.get(String(id));
            const cachedDetails = cachedDetailsEntry
                && Date.now() - cachedDetailsEntry.cachedAt < movieDetailsCacheTtlMs
                ? cachedDetailsEntry.movie
                : null;
            if (!cachedDetails && cachedDetailsEntry) movieDetailsCache.delete(String(id));
            const fetchLocalMovieDetails = async (attempt = 0) => {
                try {
                    const res = await fetchWithTimeout(`/api/movie/${id}`, { signal: detailsController.signal }, 14000);
                    let data;
                    try {
                        data = await res.json();
                    } catch (_error) {
                        throw new Error('Details are temporarily unavailable.');
                    }
                    if (!res.ok || data.status !== 'success') {
                        const err = new Error(data.message || 'Details are temporarily unavailable.');
                        err.retryable = res.status >= 500;
                        throw err;
                    }
                    return data;
                } catch (err) {
                    if (attempt === 0 && !isAbortError(err) && !detailsController.signal.aborted) {
                        const isTimeoutOrServer = err?.retryable || /taking too long|failed to fetch|network/i.test(String(err?.message || ''));
                        if (isTimeoutOrServer) {
                            return fetchLocalMovieDetails(1);
                        }
                    }
                    throw err;
                }
            };
            const detailsRequest = cachedDetails
                ? Promise.resolve({ status: 'success', movie: cachedDetails })
                : fetchLocalMovieDetails();

            let detailEnhancementsStarted = false;
            let detailEnhancementsTimer = null;
            const startDetailEnhancements = () => {
                if (detailEnhancementsTimer) {
                    clearTimeout(detailEnhancementsTimer);
                    detailEnhancementsTimer = null;
                }
                if (detailEnhancementsStarted || requestId !== detailsRequestId || detailsController.signal.aborted) return;
                detailEnhancementsStarted = true;
                renderCommunityRating(movie.id, movie.title || 'this title', requestId, detailsController.signal);
                loadMovieRatingSources(movie, isTMDB, requestId, detailsController.signal);
                loadFlimfyCommunityReviews(movie, requestId, detailsController.signal);
            };
            window.__flimfyStartDetailEnhancements = startDetailEnhancements;
            detailsController.signal.addEventListener('abort', () => {
                if (detailEnhancementsTimer) {
                    clearTimeout(detailEnhancementsTimer);
                    detailEnhancementsTimer = null;
                }
            }, { once: true });

            detailsRequest
                .then(data => {
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(id)) return;
                    // Defer secondary Rating/Reviews tab fetches slightly so Download tab
                    // & files render without Waitress/DB contention; tab switch triggers immediately.
                    detailEnhancementsTimer = setTimeout(startDetailEnhancements, 800);
                    if (data.status === 'success') {
                        const m = data.movie;
                        movieDetailsCache.set(String(id), { movie: m, cachedAt: Date.now() });
                        activeMovie = { ...movie, ...m, source: 'local' };
                        setMovieDetailsMeta(activeMovie);
                        addRecentlyViewed(activeMovie);
                        const backdropUrl = m.backdrop ? m.backdrop : m.image;
                        document.getElementById('dpBackdrop').style.backgroundImage = backdropUrl
                            ? `url("${artworkUrl(backdropUrl, 'w1280')}"), ${IMAGE_FALLBACK_GRADIENT}`
                            : IMAGE_FALLBACK_GRADIENT;
                        document.getElementById('dpFloatPoster').src = artworkUrl(m.image);
                        document.getElementById('dpTitle').innerText = m.title;
                        window.__flimfyActiveDetailMovie = activeMovie;
                        window.dispatchEvent(new CustomEvent('flimfy:details-open', { detail: { movie: activeMovie, initial: false } }));
                        applyDetailSynopsis(m.description || 'Story details are not available yet.');
                        renderDetailCastAndCrew(activeMovie);
                        renderDetailSimilarTitles(activeMovie);
                        document.getElementById('dpTrailerBtn').innerHTML = '';
                        if (m.is_upcoming) {
                            renderLockedCommunityRating(m.title || movie.title || 'this title');
                            loadFlimfyCommunityReviews(m, requestId, detailsController.signal);
                        }

                        const seasonsContainer = document.getElementById('dpSeasons');
                        const linksContainer = document.getElementById('dpLinks');
                        seasonsContainer.innerHTML = '';
                        linksContainer.innerHTML = '';

                        if (m.is_upcoming) {
                            renderUpcomingActions(m);
                        } else if (m.files && m.files.length) {
                            let hasSeasons = false;
                            const seasonsMap = {};
                            const movieFiles = [];

                            m.files.forEach(f => {
                                const info = `${f.extra_info || ''} ${f.quality || ''}`;
                                const { season: s, episodeStart: e, episodeEnd } =
                                    parseMiniAppEpisodeMetadata(info);
                                if (s !== null) {
                                    hasSeasons = true;
                                    if (!seasonsMap[s]) seasonsMap[s] = { episodes: {} };
                                    const sortEp = e !== null ? e : 0;
                                    const isCompleteSeason = e === null;
                                    const rangeLabel = episodeEnd !== null
                                        ? `${String(e).padStart(2, '0')}-${String(episodeEnd).padStart(2, '0')}`
                                        : '';
                                    const episodeLabel = isCompleteSeason
                                        ? 'Complete Season'
                                        : (episodeEnd !== null
                                            ? `Episode ${rangeLabel} Combined`
                                            : `Episode ${String(e).padStart(2, '0')}`);
                                    if (!seasonsMap[s].episodes[sortEp]) {
                                        seasonsMap[s].episodes[sortEp] = {
                                            title: episodeLabel,
                                            episodeStart: e,
                                            episodeEnd,
                                            isCompleteSeason,
                                            qualities: []
                                        };
                                    }
                                    seasonsMap[s].episodes[sortEp].qualities.push(f);
                                } else {
                                    movieFiles.push(f);
                                }
                            });

                            if (hasSeasons) {
                                const seasonNumbers = Object.keys(seasonsMap).map(Number).sort((a, b) => a - b);
                                setMovieDetailsMeta(activeMovie, seasonNumbers.length);
                                let seasonsHtml = `<div class="seasons-bar-head"><span class="section-kicker">EPISODE GUIDE</span><span class="seasons-count-label">${seasonNumbers.length} ${seasonNumbers.length === 1 ? 'Season' : 'Seasons'}</span></div><div class="season-scroll-wrapper"><div class="season-pill-container" id="seasonPillContainer">`;
                                seasonNumbers.forEach(sn => {
                                    seasonsHtml += `<button type="button" class="season-pill" data-season="${sn}" aria-pressed="false" onclick="selectSeason(${m.id}, ${sn})">Season ${sn}</button>`;
                                });
                                seasonsHtml += `</div></div>`;
                                seasonsContainer.innerHTML = seasonsHtml;
                                window.currentMovieSeasons = seasonsMap;
                                selectSeason(m.id, seasonNumbers[0]);
                            } else {
                                linksContainer.innerHTML = renderMovieDownloadOptions(m.id, movieFiles);
                            }
                        } else if (m.is_available) {
                            linksContainer.innerHTML = '<div class="download-panel-heading"><span class="section-kicker">YOUR WATCH OPTIONS</span><h2>Available file</h2><p>One file is ready in the catalogue.</p></div><button class="download-option" type="button" onclick="downloadMovie(' + Number(m.id) + ')"><span class="download-option-quality"><i class="fas fa-film"></i><span>Open available file</span></span><span class="download-option-action"><span>Get file</span><i class="fas fa-arrow-down"></i></span></button>';
                        } else {
                            renderUnavailableAction(activeMovie, false);
                        }
                        detailsPage.classList.remove('is-loading');
                    }
                })
                .catch(error => {
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(id)) return;
                    if (isAbortError(error)) return;
                    console.warn('Details load failed:', error);
                    startDetailEnhancements();
                    const knownDescription = String(movie.description || '').trim();
                    detailsDescription.innerText = knownDescription && knownDescription !== 'No description available.'
                        ? knownDescription
                        : 'The story details could not be refreshed. The title information above is still available.';
                    const seasonsContainer = document.getElementById('dpSeasons');
                    seasonsContainer.replaceChildren();
                    document.getElementById('dpLinks').innerHTML = '<div class="detail-load-error" role="status"><p>Movie versions could not be loaded just now.</p><button class="detail-retry-button" type="button" onclick="retryActiveDetails()"><i class="fas fa-rotate-right"></i> Retry details</button></div>';
                    detailsPage.classList.remove('is-loading');
                });
        };
        window.retryActiveDetails = function() {
            if (!activeMovie) return;
            openDetails(String(activeMovie.id), false);
        };
        function renderUpcomingActions(movie) {
            const actionContainer = document.getElementById('dpTrailerBtn');
            const linksContainer = document.getElementById('dpLinks');
            if (!actionContainer) return;
            const tmdbId = String(movie.tmdb_id || movie.id || '').replace(/^tmdb_/, '');
            const releaseDate = movie.release_date || '';
            const renderNotificationButton = (stage, enabled) => {
                const availableStage = stage === 'availability';
                const label = availableStage
                    ? (enabled ? 'Download notification set' : 'Notify when available for download')
                    : (enabled ? 'Notification Set' : 'Notify when released');
                const icon = enabled ? 'fa-check' : 'fa-bell';
                return `<button class="btn-request upcoming-notify-button" type="button" data-stage="${stage}" data-tmdb-id="${escapeHtml(tmdbId)}" data-release-date="${escapeHtml(releaseDate)}" data-title="${escapeHtml(movie.title || '')}" onclick="toggleUpcomingNotification(this)">
                    <i class="fas ${icon}"></i> <span>${label}</span>
                </button>`;
            };
            const localMovieId = Number(movie.id);
            const canAlertFromMyList = movie.source !== 'tmdb'
                && Number.isInteger(localMovieId) && localMovieId > 0
                && !String(movie.id).startsWith('tmdb_');
            actionContainer.innerHTML = renderNotificationButton('release', false)
                + (canAlertFromMyList ? `<button class="btn-request upcoming-notify-button watchlist-alert-button" type="button" data-movie-id="${localMovieId}" data-enabled="false" aria-pressed="false" onclick="toggleWatchlistAvailabilityNotification(this)">
                    <i class="fas fa-bell"></i> <span>Save &amp; notify me when ready</span>
                </button>` : '');
            if (canAlertFromMyList) refreshWatchlistAvailabilityButton(localMovieId);
            if (linksContainer) {
                linksContainer.innerHTML = releaseDate
                    ? `<div class="pre-release-note"><i class="fas fa-calendar"></i> Expected release: ${escapeHtml(releaseDate)}</div>`
                    : '<div class="pre-release-note"><i class="fas fa-calendar"></i> Release date is not available yet.</div>';
            }
            const button = actionContainer.querySelector('.upcoming-notify-button');
            if (!button || !tmdbId || !releaseDate) return;
            fetchWithTimeout(`/api/upcoming/reminder?tmdb_id=${encodeURIComponent(tmdbId)}&release_date=${encodeURIComponent(releaseDate)}&title=${encodeURIComponent(movie.title || '')}`, {
                headers: telegramAuthHeaders()
            })
                .then(response => response.json().then(data => ({ ok: response.ok, data })))
                .then(({ ok, data }) => {
                    if (!ok || data.status !== 'success') throw new Error(data.message || 'Notification status unavailable');
                    const stage = data.availability_state === 'upcoming' ? 'release' : 'availability';
                    button.dataset.stage = stage;
                    setUpcomingNotificationButton(
                        button,
                        stage === 'release'
                            ? Boolean(data.release_notification_set)
                            : Boolean(data.availability_notification_set),
                    );
                })
                .catch(error => console.warn('Upcoming notification status unavailable:', error));
        }
        function renderUnavailableAction(movie, remoteTitle = false) {
            const actionContainer = document.getElementById('dpTrailerBtn');
            const linksContainer = document.getElementById('dpLinks');
            
            const tmdbId = String(movie.tmdb_id || movie.id || '').replace(/^tmdb_/, '');
            const releaseDate = movie.release_date || '';
            
            const renderNotificationButton = (stage, enabled) => {
                const availableStage = stage === 'availability';
                const label = availableStage
                    ? (enabled ? 'Download notification set' : 'Notify when available for download')
                    : (enabled ? 'Notification Set' : 'Notify when released');
                const icon = enabled ? 'fa-check' : 'fa-bell';
                return `<button class="btn-request upcoming-notify-button" style="margin-top: 10px;" type="button" data-stage="${stage}" data-tmdb-id="${escapeHtml(tmdbId)}" data-release-date="${escapeHtml(releaseDate)}" data-title="${escapeHtml(movie.title || '')}" onclick="toggleUpcomingNotification(this)">
                    <i class="fas ${icon}"></i> <span>${label}</span>
                </button>`;
            };

            if (actionContainer) {
                const requestBtnHtml = `<button class="btn-request" type="button" data-request-title="${escapeHtml(movie.title || '')}" onclick="requestSilent(this.dataset.requestTitle)">
                    <i class="fas fa-paper-plane"></i> Request ${escapeHtml(movie.title || 'this title')}
                </button>`;

                const localMovieId = Number(movie.id);
                const isLocalMovie = !remoteTitle && movie.source !== 'tmdb'
                    && Number.isInteger(localMovieId) && localMovieId > 0
                    && !String(movie.id).startsWith('tmdb_');
                if (isLocalMovie) {
                    actionContainer.innerHTML = requestBtnHtml + `<button class="btn-request upcoming-notify-button watchlist-alert-button" type="button" data-movie-id="${localMovieId}" data-enabled="false" aria-pressed="false" onclick="toggleWatchlistAvailabilityNotification(this)">
                        <i class="fas fa-bell"></i> <span>Save &amp; notify me</span>
                    </button>`;
                    refreshWatchlistAvailabilityButton(localMovieId);
                } else {
                    actionContainer.innerHTML = requestBtnHtml + renderNotificationButton('availability', false);
                    const button = actionContainer.querySelector('.upcoming-notify-button');
                    if (button && tmdbId) {
                        fetchWithTimeout(`/api/upcoming/reminder?tmdb_id=${encodeURIComponent(tmdbId)}&release_date=${encodeURIComponent(releaseDate)}&title=${encodeURIComponent(movie.title || '')}`, {
                            headers: telegramAuthHeaders()
                        })
                            .then(response => response.json().then(data => ({ ok: response.ok, data })))
                            .then(({ ok, data }) => {
                                if (!ok || data.status !== 'success') throw new Error(data.message || 'Notification status unavailable');
                                setUpcomingNotificationButton(button, Boolean(data.availability_notification_set));
                            })
                            .catch(error => console.warn('Upcoming notification status unavailable:', error));
                    }
                }
            }
            if (linksContainer) {
                linksContainer.innerHTML = '<div class="pre-release-note"><i class="fas fa-circle-info"></i> This title is currently unavailable on FlimfyBox.</div>';
            }
        }
        function setWatchlistAvailabilityButton(button, state = {}) {
            if (!button) return;
            const enabled = Boolean(state.requested);
            button.dataset.enabled = String(enabled);
            button.dataset.available = String(Boolean(state.available));
            button.disabled = false;
            button.classList.toggle('is-enabled', enabled || Boolean(state.available));
            button.setAttribute('aria-pressed', String(enabled));
            if (state.available) {
                button.innerHTML = '<i class="fas fa-circle-check"></i> <span>Available now · open title</span>';
                return;
            }
            const label = enabled ? 'Alert is on' : (state.saved ? 'Notify me when ready' : 'Save & notify me');
            button.innerHTML = enabled
                ? `<i class="fas fa-check"></i> <span>${label}</span>`
                : `<i class="fas fa-bell"></i> <span>${label}</span>`;
        }
        function reopenAvailableMovie(movieId) {
            const normalizedId = String(movieId);
            const cachedMovie = allMovies.find(movie => String(movie.id) === normalizedId);
            if (cachedMovie) cachedMovie.is_available = true;
            if (activeMovie && String(activeMovie.id) === normalizedId) activeMovie.is_available = true;
            openDetails(normalizedId, false);
        }
        function refreshWatchlistAvailabilityButton(movieId) {
            const button = document.querySelector(`.watchlist-alert-button[data-movie-id="${Number(movieId)}"]`);
            if (!button) return;
            fetchWithTimeout(`/api/my-list/${encodeURIComponent(movieId)}/availability-notification`, {
                headers: telegramAuthHeaders()
            })
                .then(response => response.json().then(data => ({ ok: response.ok, data })))
                .then(({ ok, data }) => {
                    if (!ok || data.status !== 'success') throw new Error(data.message || 'Notification status unavailable');
                    setWatchlistAvailabilityButton(button, data);
                })
                .catch(error => console.warn('My List notification status unavailable:', error));
        }
        window.toggleWatchlistAvailabilityNotification = async function(button) {
            if (!button || button.disabled) return;
            const movieId = String(button.dataset.movieId || '');
            if (!movieId) return;
            if (button.dataset.available === 'true') {
                reopenAvailableMovie(movieId);
                return;
            }
            const enabled = button.dataset.enabled !== 'true';
            button.disabled = true;
            try {
                const response = await fetchWithTimeout(`/api/my-list/${encodeURIComponent(movieId)}/availability-notification`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                    body: JSON.stringify({ enabled })
                });
                const data = await response.json();
                if (!response.ok || data.status !== 'success') throw new Error(data.message || 'Could not update notification');
                if (data.already_available) {
                    showToast('This title is already available. Refreshing details…');
                    reopenAvailableMovie(movieId);
                    return;
                }
                if (data.saved) {
                    savedMovieIds.add(movieId);
                    const listButton = document.getElementById('detailMyListButton');
                    if (listButton) listButton.innerHTML = '<i class="fas fa-check"></i>';
                }
                setWatchlistAvailabilityButton(button, data);
                showToast(data.requested ? '✓ We’ll message you when it is ready' : 'Availability alert turned off');
            } catch (error) {
                button.disabled = false;
                showToast(error.message || 'Could not update notification');
            }
        };
        function setUpcomingNotificationButton(button, enabled) {
            if (!button) return;
            button.classList.toggle('is-enabled', enabled);
            const availableStage = button.dataset.stage === 'availability';
            const label = availableStage
                ? (enabled ? 'Download notification set' : 'Notify when available for download')
                : (enabled ? 'Notification Set' : 'Notify when released');
            button.innerHTML = enabled
                ? `<i class="fas fa-check"></i> <span>${label}</span>`
                : `<i class="fas fa-bell"></i> <span>${label}</span>`;
        }
        window.toggleUpcomingNotification = function(button) {
            if (!button || button.disabled) return;
            button.disabled = true;
            const body = {
                tmdb_id: button.dataset.tmdbId,
                stage: button.dataset.stage || 'release',
                title: button.dataset.title,
                release_date: button.dataset.releaseDate
            };
            fetchWithTimeout('/api/upcoming/reminder', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                body: JSON.stringify(body)
            })
                .then(response => response.json().then(data => ({ ok: response.ok, data })))
                .then(({ ok, data }) => {
                    if (!ok || data.status !== 'success') throw new Error(data.message || 'Could not enable notification');
                    setUpcomingNotificationButton(button, true);
                    showToast(data.already_enabled ? '✓ Notification already set' : '✓ Notification set');
                })
                .catch(error => showToast(error.message))
                .finally(() => { button.disabled = false; });
        };
        function renderUnavailableCommunityRating(title) {
            const container = document.getElementById('communityRating');
            if (!container) return;
            container.dataset.selectedRating = '';
            container.dataset.submitting = 'false';
            container.dataset.canRate = 'false';
            container.innerHTML = `
                <div class="community-rating-heading"><strong class="community-rating-title">Your rating</strong></div>
                <p class="community-rating-note">Ratings are available for titles in the FlimfyBox catalogue.</p>
            `;
        }
        function renderLockedCommunityRating(title) {
            const container = document.getElementById('communityRating');
            if (!container) return;
            container.dataset.selectedRating = '';
            container.dataset.submitting = 'false';
            container.dataset.canRate = 'false';
            container.innerHTML = `
                <div class="community-rating-heading"><strong class="community-rating-title">Your rating</strong><span class="community-rating-locked-copy">Available after release</span></div>
                <p class="community-rating-note">You can rate ${escapeHtml(title)} after it is released.</p>
            `;
        }
        const PLAYSTORE_STAR_LABELS = ['', 'Poor', 'Fair', 'Good', 'Great', 'Masterpiece'];

        function syncInlinePlayStoreReviewMeta(movieId, flimfyData) {
                const container = document.getElementById('communityRating');
                if (!container || String(container.dataset.movieId || '') !== String(movieId)) return;
                const canReview = Boolean(flimfyData?.can_review);
                const existingReview = String(flimfyData?.user_review || '');
                container.dataset.canReview = canReview ? 'true' : 'false';
                container.dataset.userReview = existingReview;
                const label = container.querySelector('.playstore-review-label');
                const input = container.querySelector('#flimfyInlineReviewInput');
                const submitBtn = container.querySelector('.playstore-post-review-btn');
                const readonlyNote = container.querySelector('.playstore-review-readonly');
                const fieldsWrap = container.querySelector('.playstore-review-fields');
                if (label) label.textContent = existingReview ? 'Update your review' : 'Write a review';
                if (submitBtn) submitBtn.textContent = existingReview ? 'Update review' : 'Post review';
                if (input && !input.value && existingReview) {
                    input.value = existingReview;
                }
                if (fieldsWrap) fieldsWrap.hidden = !canReview;
                if (readonlyNote) readonlyNote.hidden = canReview;
        }

        function updatePlayStoreDrawerVisibility(container, shouldShow, selectedStar) {
                const drawer = container?.querySelector('.playstore-review-drawer');
                if (!drawer) return;
                const starVal = Number(selectedStar || container.dataset.selectedRating || 0);
                const show = Boolean(shouldShow && starVal > 0);
                drawer.hidden = !show;
                drawer.classList.toggle('is-open', show);
                const badge = drawer.querySelector('.playstore-review-star-badge');
                if (badge && starVal > 0) {
                    const word = PLAYSTORE_STAR_LABELS[starVal] || '';
                    badge.textContent = word ? `${starVal} / 5 · ${word}` : `${starVal} / 5`;
                }
        }

        async function submitPlayStoreRatingAndReview(movieId, container, requestId, signal) {
                if (container.dataset.submitting === 'true') return;
                const value = Number(container.dataset.selectedRating || 0);
                const input = container.querySelector('#flimfyInlineReviewInput');
                const status = container.querySelector('#flimfyInlineReviewStatus');
                const postBtn = container.querySelector('.playstore-post-review-btn');
                const saveOnlyBtn = container.querySelector('.community-rating-submit');
                const review = String(input?.value || '').trim();

                if (!value) {
                    if (status) status.textContent = 'Tap a star rating first.';
                    return;
                }
                if (review.length < 20 || review.length > 800) {
                    if (status) status.textContent = 'Write between 20 and 800 characters, or tap "Save rating only".';
                    input?.focus();
                    return;
                }

                container.dataset.submitting = 'true';
                container.querySelectorAll('.community-rating-star').forEach(b => { b.disabled = true; });
                if (postBtn) postBtn.disabled = true;
                if (saveOnlyBtn) saveOnlyBtn.disabled = true;
                if (status) status.textContent = 'Posting your rating and review…';

                try {
                    const headers = { 'Content-Type': 'application/json', ...telegramAuthHeaders() };
                    const ratingRes = await fetchWithTimeout(`/api/movie/${encodeURIComponent(movieId)}/rating`, {
                        method: 'POST',
                        signal,
                        headers,
                        body: JSON.stringify({ rating: value })
                    });
                    const ratingData = await ratingRes.json();
                    if (!ratingRes.ok || ratingData.status !== 'success') {
                        throw new Error(ratingData.message || 'Could not save your rating.');
                    }
                    const reviewRes = await fetchWithTimeout(`/api/movie/${encodeURIComponent(movieId)}/reviews`, {
                        method: 'POST',
                        signal,
                        headers,
                        body: JSON.stringify({ review })
                    });
                    const reviewData = await reviewRes.json();
                    if (!reviewRes.ok || reviewData.status !== 'success') {
                        throw new Error(reviewData.message || 'Could not post your review.');
                    }
                    if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movieId)) return;
                    trackRecommendationEvent('rating_submitted', movieId, { rating: value });
                    updateCommunityRating(container, ratingData, false);
                    container.dataset.userReview = review;
                    if (status) status.textContent = '✓ Your rating and review are live.';
                    showToast('✓ Rating & review posted');
                    if (activeMovie) {
                        loadFlimfyCommunityReviews(activeMovie, requestId, signal, 0, null, true);
                    }
                } catch (error) {
                    if (requestId !== detailsRequestId || isAbortError(error)) return;
                    if (status) status.textContent = error.message || 'Could not post your review.';
                    container.querySelectorAll('.community-rating-star').forEach(b => { b.disabled = container.dataset.canRate !== 'true'; });
                } finally {
                    container.dataset.submitting = 'false';
                    if (postBtn) postBtn.disabled = false;
                    if (saveOnlyBtn) saveOnlyBtn.disabled = container.dataset.canRate !== 'true' || !container.dataset.selectedRating;
                }
        }

        window.renderCommunityRating = function(movieId, title, requestId = detailsRequestId, signal = detailsController?.signal) {
                const container = document.getElementById('communityRating');
                if (!container) return;
                container.dataset.movieId = String(movieId);
                container.dataset.selectedRating = '';
                container.dataset.canReview = 'true';
                container.dataset.userReview = '';
                container.innerHTML = `
                    <div class="community-rating-heading">
                        <strong class="community-rating-title">Your rating</strong>
                        <span class="community-rating-note">Tap a star to rate &amp; review</span>
                    </div>
                    <div class="community-rating-stars" role="group" aria-label="Your rating out of five"></div>
                    <form class="flimfy-review-form playstore-review-drawer" hidden>
                        <div class="playstore-review-head">
                            <label class="playstore-review-label" for="flimfyInlineReviewInput">Write a review</label>
                            <span class="playstore-review-star-badge" aria-live="polite"></span>
                        </div>
                        <div class="playstore-review-fields">
                            <textarea class="flimfy-review-input" id="flimfyInlineReviewInput" name="review" rows="4" maxlength="800" placeholder="What stayed with you after watching?" aria-describedby="flimfyInlineReviewHelp flimfyInlineReviewStatus"></textarea>
                            <p class="flimfy-review-help" id="flimfyInlineReviewHelp">20–800 characters. Your first name is shown with your review.</p>
                            <p class="flimfy-review-status" id="flimfyInlineReviewStatus" aria-live="polite"></p>
                            <div class="playstore-review-actions">
                                <button type="submit" class="flimfy-review-submit playstore-post-review-btn">Post review</button>
                                <button type="button" class="community-rating-submit playstore-save-stars-btn" disabled>Save rating only <i class="fas fa-arrow-right"></i></button>
                            </div>
                        </div>
                        <div class="playstore-review-readonly" hidden>
                            <p class="flimfy-review-readonly">Open FlimfyBox in Telegram to post or update your review.</p>
                            <button type="button" class="community-rating-submit playstore-save-stars-only-btn" disabled>Save my rating <i class="fas fa-arrow-right"></i></button>
                        </div>
                    </form>
                    <div class="community-rating-summary" aria-live="polite">Loading rating controls…</div>
                `;
                const stars = container.querySelector('.community-rating-stars');
                for (let value = 1; value <= 5; value += 1) {
                    const button = document.createElement('button');
                    button.type = 'button';
                    button.className = 'community-rating-star';
                    button.dataset.rating = String(value);
                    button.setAttribute('aria-label', `Rate ${value} out of 5`);
                    button.setAttribute('aria-pressed', 'false');
                    button.textContent = '☆';
                    button.addEventListener('mouseenter', () => previewCommunityStars(container, value));
                    button.addEventListener('mouseleave', () => previewCommunityStars(container, Number(container.dataset.selectedRating || 0)));
                    button.addEventListener('click', () => selectCommunityRating(value, container));
                    stars.appendChild(button);
                }
                const drawerForm = container.querySelector('.playstore-review-drawer');
                drawerForm?.addEventListener('submit', (event) => {
                    event.preventDefault();
                    submitPlayStoreRatingAndReview(movieId, container, requestId, signal);
                });
                container.querySelectorAll('.community-rating-submit').forEach((btn) => {
                    btn.addEventListener('click', () => submitCommunityRating(movieId, container));
                });
                return fetchWithTimeout(`/api/movie/${encodeURIComponent(movieId)}/rating`, {
                    signal,
                    headers: telegramAuthHeaders()
                }, 3500)
                    .then(response => response.json().then(data => ({ ok: response.ok, data })))
                    .then(({ ok, data }) => {
                        if (!ok || data.status !== 'success') throw new Error(data.message || 'Rating unavailable');
                        if (requestId !== detailsRequestId || String(activeMovie?.id) !== String(movieId)) return;
                        updateCommunityRating(container, data, false);
                    })
                    .catch(error => {
                        if (requestId !== detailsRequestId || isAbortError(error)) return;
                        const summary = container.querySelector('.community-rating-summary');
                        if (summary) {
                            summary.textContent = 'Your rating could not be loaded. Try again.';
                            if (!container.querySelector('.community-rating-retry')) {
                                const retry = document.createElement('button');
                                retry.type = 'button';
                                retry.className = 'community-rating-retry';
                                retry.innerHTML = '<i class="fas fa-rotate-right" aria-hidden="true"></i> Retry rating';
                                retry.addEventListener('click', () => window.retryCurrentDetailSources('personal'));
                                summary.after(retry);
                            }
                        }
                    });
        };
        function previewCommunityStars(container, value) {
                container.querySelectorAll('.community-rating-star').forEach((button) => {
                    const selected = Number(button.dataset.rating) <= value;
                    button.classList.toggle('preview', selected);
                    button.textContent = selected ? '★' : '☆';
                });
        }
        function selectCommunityRating(value, container) {
                container.dataset.selectedRating = String(value);
                previewCommunityStars(container, value);
                container.querySelectorAll('.community-rating-star').forEach(button => {
                    button.classList.toggle('selected', Number(button.dataset.rating) <= value);
                    button.setAttribute('aria-pressed', Number(button.dataset.rating) === value ? 'true' : 'false');
                });
                container.querySelectorAll('.community-rating-submit').forEach((submit) => {
                    submit.disabled = container.dataset.canRate !== 'true';
                    submit.innerHTML = `${container.dataset.hasRating === 'true' ? 'Update rating only' : 'Save rating only'} <i class="fas fa-arrow-right"></i>`;
                });
                const status = container.querySelector('#flimfyInlineReviewStatus');
                if (status) status.textContent = '';
                updatePlayStoreDrawerVisibility(container, true, value);
                const summary = container.querySelector('.community-rating-summary');
                if (summary) summary.textContent = `You selected ${value} / 5 — write a quick review above or tap Save rating only.`;
        }
        function updateCommunityRating(container, data, keepDrawerOpen = false) {
                const own = data.user_rating;
                const canRate = Boolean(data.can_rate);
                container.dataset.canRate = canRate ? 'true' : 'false';
                container.dataset.hasRating = own ? 'true' : 'false';
                container.querySelectorAll('.community-rating-star').forEach((button) => {
                    const selected = own && Number(button.dataset.rating) <= own;
                    button.classList.toggle('selected', Boolean(selected));
                    button.classList.remove('preview');
                    button.textContent = selected ? '★' : '☆';
                    button.setAttribute('aria-pressed', own && Number(button.dataset.rating) === Number(own) ? 'true' : 'false');
                    button.disabled = !canRate;
                });
                container.dataset.selectedRating = data.user_rating ? String(data.user_rating) : '';
                container.querySelectorAll('.community-rating-submit').forEach((submit) => {
                    submit.disabled = !canRate || !data.user_rating;
                    submit.innerHTML = `${data.user_rating ? 'Update rating only' : 'Save rating only'} <i class="fas fa-arrow-right"></i>`;
                });
                updatePlayStoreDrawerVisibility(container, keepDrawerOpen, data.user_rating);
                const summary = container.querySelector('.community-rating-summary');
                if (summary) {
                    const count = Number(data.count) || 0;
                    const countCopy = count ? `${count} member rating${count === 1 ? '' : 's'}` : 'No member ratings yet';
                    const ownCopy = own ? ` · Your rating: ${own}/5` : '';
                    const accessCopy = canRate ? '' : ' · Open FlimfyBox in Telegram to rate';
                    summary.textContent = `${countCopy}${ownCopy}${accessCopy}`;
                }
                const meter = document.getElementById('flimfyVerdict');
                if (meter && String(container.dataset.movieId || '') === String(activeMovie?.id || '')) {
                    window.FlimfyVerdict?.setCommunityRating(meter, data);
                }
        }
        function submitCommunityRating(movieId, container) {
                if (container.dataset.submitting === 'true') return;
                const value = Number(container.dataset.selectedRating || 0);
                if (!value) {
                    const summary = container.querySelector('.community-rating-summary');
                    if (summary) summary.textContent = 'Select a star first.';
                    return;
                }
                container.dataset.submitting = 'true';
                container.querySelectorAll('.community-rating-star').forEach(button => { button.disabled = true; });
                container.querySelectorAll('.community-rating-submit').forEach((submit) => { submit.disabled = true; });
                const summary = container.querySelector('.community-rating-summary');
                if (summary) summary.textContent = 'Saving your rating…';
                return fetchWithTimeout(`/api/movie/${encodeURIComponent(movieId)}/rating`, {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json',
                        ...telegramAuthHeaders()
                    },
                    body: JSON.stringify({ rating: value })
                }).then(response => response.json().then(data => ({ ok: response.ok, data })))
                    .then(({ ok, data }) => {
                        if (!ok || data.status !== 'success') throw new Error(data.message || 'Could not save rating');
                        if (String(container.dataset.movieId || '') !== String(movieId)
                            || String(activeMovie?.id || '') !== String(movieId)) return;
                        trackRecommendationEvent('rating_submitted', movieId, { rating: value });
                        updateCommunityRating(container, data, false);
                        showToast('✓ Rating saved');
                    })
                    .catch(error => {
                        if (String(container.dataset.movieId || '') !== String(movieId)
                            || String(activeMovie?.id || '') !== String(movieId)) return;
                        const summary = container.querySelector('.community-rating-summary');
                        if (summary) summary.textContent = error.message;
                        container.querySelectorAll('.community-rating-star').forEach(button => { button.disabled = container.dataset.canRate !== 'true'; });
                        container.querySelectorAll('.community-rating-submit').forEach((submit) => {
                            submit.disabled = container.dataset.canRate !== 'true' || !container.dataset.selectedRating;
                        });
                    })
                    .finally(() => { container.dataset.submitting = 'false'; });
        }
        function normalizeTrailerKey(value) {
            const raw = String(value || '').trim();
            if (!raw) return '';
            const match = raw.match(
                /(?:youtube\.com\/(?:watch\?v=|embed\/|shorts\/)|youtu\.be\/)([A-Za-z0-9_-]{11})(?:[?&#/]|$)/
            );
            const key = match ? match[1] : raw;
            return /^[A-Za-z0-9_-]{11}$/.test(key) && key.toLowerCase() !== 'not_found' ? key : '';
        }

        window.playCurrentTrailer = async function() {
            if (!activeMovie) return;
            const trailerKey = normalizeTrailerKey(activeMovie.trailer_key);
            if (trailerKey) {
                playTrailer(trailerKey);
                return;
            }
            const movieId = activeMovie.id;
            const isRemoteTmdb = activeMovie.source === 'tmdb' || String(movieId || '').startsWith('tmdb_');
            const rawTmdbId = String(activeMovie.tmdb_id || movieId || '')
                .replace(/^tmdb_(?:movie|tv)_/, '')
                .replace(/^tmdb_/, '');
            if (!movieId || (isRemoteTmdb && !/^\d+$/.test(rawTmdbId))) {
                showToast('Trailer is not available for this title');
                return;
            }
            const detailUrl = isRemoteTmdb
                ? `/api/tmdb/${activeMovie.media_type === 'tv' ? 'tv' : 'movie'}/${encodeURIComponent(rawTmdbId)}/details`
                : `/api/movie/${encodeURIComponent(movieId)}`;
            const button = document.querySelector('.detail-play');
            if (button) {
                button.disabled = true;
                button.classList.add('is-loading');
            }
            try {
                const response = await fetchWithTimeout(detailUrl);
                const data = await response.json();
                if (String(activeMovie?.id) !== String(movieId)) return;
                const details = data && data.status === 'success' ? data.movie : null;
                activeMovie = details ? { ...activeMovie, ...details, id: activeMovie.id } : activeMovie;
                const fetchedKey = normalizeTrailerKey(details?.trailer_key);
                if (fetchedKey) {
                    playTrailer(fetchedKey);
                    return;
                }
            } catch (error) {
                console.error('Trailer lookup failed:', error);
            } finally {
                if (button) {
                    button.disabled = false;
                    button.classList.remove('is-loading');
                }
            }
            showToast('Trailer is not available for this title');
        };


        window.selectSeason = function(movieId, seasonNum) {
            // Update Active Pill
            document.querySelectorAll('.season-pill').forEach(el => {
                const selected = parseInt(el.getAttribute('data-season')) === seasonNum;
                el.setAttribute('aria-pressed', String(selected));
                if (selected) {
                    el.classList.add('active');
                    // Scroll into view
                    el.scrollIntoView({ behavior: 'smooth', block: 'nearest', inline: 'center' });
                } else {
                    el.classList.remove('active');
                }
            });

            const seasonData = window.currentMovieSeasons[seasonNum];
            const linksContainer = document.getElementById('dpLinks');
            
            if (!seasonData || Object.keys(seasonData.episodes).length === 0) {
                linksContainer.innerHTML = `<div class="empty-season">No episodes available for this season yet.</div>`;
                return;
            }

            const epNumbers = Object.keys(seasonData.episodes).map(Number).sort((a, b) => a - b);
            const episodeCount = Object.values(seasonData.episodes).reduce((count, ep) => {
                if (ep.isCompleteSeason) return count;
                if (ep.episodeEnd !== null && ep.episodeEnd !== undefined) {
                    return count + ep.episodeEnd - ep.episodeStart + 1;
                }
                return count + 1;
            }, 0);
            const seasonSummary = episodeCount
                ? `${episodeCount} EPISODES`
                : 'COMPLETE SEASON';
            const placeholderArt = typeof POSTER_PLACEHOLDER !== 'undefined' ? POSTER_PLACEHOLDER : '/static/miniapp/poster-placeholder.svg';
            const rawThumb = (typeof activeMovie !== 'undefined' && (activeMovie?.backdrop || activeMovie?.image)) || placeholderArt;
            const fallbackThumb = typeof artworkUrl === 'function' ? artworkUrl(rawThumb, 'w780') : rawThumb;
            let html = `<div class="dl-heading">SEASON ${seasonNum} • ${seasonSummary}</div><div class="episodes-list">`;
            
            epNumbers.forEach(epNum => {
                const ep = seasonData.episodes[epNum];
                const isCompleteSeason = Boolean(ep.isCompleteSeason);
                const isEpisodeRange = ep.episodeEnd !== null && ep.episodeEnd !== undefined;
                const epDisplayNum = isCompleteSeason
                    ? '—'
                    : (isEpisodeRange
                        ? `${String(ep.episodeStart).padStart(2, '0')}-${String(ep.episodeEnd).padStart(2, '0')}`
                        : String(ep.episodeStart ?? epNum).padStart(2, '0'));
                const displayMeta = window.FlimfyCinema
                    ? window.FlimfyCinema.buildEpisodeDisplayMeta(ep, seasonNum, epDisplayNum, fallbackThumb)
                    : {
                        badgeCode: isCompleteSeason ? `S${String(seasonNum).padStart(2, '0')} · FULL` : `S${String(seasonNum).padStart(2, '0')} · E${epDisplayNum}`,
                        title: isCompleteSeason ? 'Complete Season' : (isEpisodeRange ? `Episode ${epDisplayNum} Combined` : `Episode ${epDisplayNum}`),
                        subtitle: `${(ep.qualities || []).length} ready`,
                        thumbUrl: fallbackThumb
                    };
                html += `
                <article class="episode-card">
                    <div class="ep-thumb" aria-hidden="true">
                        <img src="${escapeHtml(displayMeta.thumbUrl)}" alt="" loading="lazy" decoding="async" referrerpolicy="no-referrer"
                            onerror="this.onerror=null; this.src='${placeholderArt}'; this.classList.add('image-fallback')">
                        <span class="ep-thumb-code">${escapeHtml(displayMeta.badgeCode)}</span>
                    </div>
                    <div class="ep-body">
                        <div class="ep-header">
                            ${isCompleteSeason
                                ? '<div class="ep-title">Complete Season</div>'
                                : (isEpisodeRange
                                    ? `<div class="ep-title">Episode ${epDisplayNum} Combined</div>`
                                    : `<div class="ep-number-group">
                                        <span class="ep-number-label">EP</span>
                                        <span class="ep-number">${epDisplayNum}</span>
                                        <span class="ep-title">${escapeHtml(displayMeta.title)}</span>
                                    </div>`)}
                            <span class="ep-subtitle">${escapeHtml(displayMeta.subtitle)}</span>
                        </div>
                        <div class="ep-qualities">`;
                
                sortMovieFilesForDisplay(ep.qualities).forEach(q => {
                    const qualityLabel = escapeHtml(formatMiniAppQuality(q.quality) || 'Download');
                    const fileSize = escapeHtml(q.size || '');
                    html += `
                            <button type="button" class="ep-dl-btn" onclick="downloadMovie(${movieId}, ${q.id})">
                                <span class="ep-qtext"><i class="fas fa-play-circle" aria-hidden="true"></i> ${qualityLabel}${fileSize ? ` <span class="ep-size">${fileSize}</span>` : ''}</span>
                                <span class="ep-action"><span>Download</span><i class="fas fa-download" aria-hidden="true"></i></span>
                            </button>
                    `;
                });
                
                html += `</div></div></article>`;
            });
            html += `</div>`;
            
            linksContainer.innerHTML = html;
            if (typeof window.dispatchEvent === 'function' && typeof CustomEvent === 'function') {
                window.dispatchEvent(new CustomEvent('flimfy:season-change', { detail: { movieId, seasonNum } }));
            }
        };

        window.closeDetails = function() {
            document.getElementById('detailsPage').classList.remove('open');
            window.__flimfyActiveDetailMovie = null;
            window.dispatchEvent(new CustomEvent('flimfy:details-close'));
            if (detailsController) detailsController.abort();
            detailsRequestId++;
            closeTrailer();
            closeWebPlayer();
        };

        window.playTrailer = function(key) {
            document.getElementById('trailerIframe').src = `https://www.youtube.com/embed/${key}?autoplay=1&rel=0`;
            document.getElementById('trailerModal').classList.add('active');
        };

        window.closeTrailer = function() {
            document.getElementById('trailerIframe').src = '';
            document.getElementById('trailerModal').classList.remove('active');
        };

        // In-App Web Player Modal Logic
        let playerRequestId = 0;
        window.openWebPlayer = function(tmdbId) {
            const requestId = ++playerRequestId;
            document.getElementById('searchDropdown').classList.remove('active');
            const modal = document.getElementById('webPlayerModal');
            const iframeCont = document.getElementById('wpIframeContainer');
            const titleEl = document.getElementById('wpTitle');
            
            modal.classList.add('active');
            titleEl.innerText = 'Loading Player...';
            iframeCont.innerHTML = '<div class="wp-loader"><div class="loader"></div>Fetching Secure Stream...</div>';
            
            // Background async call to fetch IMDb ID
            fetchWithTimeout(`/api/imdb_id/${tmdbId}`)
                .then(res => res.json())
                .then(data => {
                    if (requestId !== playerRequestId || !modal.classList.contains('active')) return;
                    if (data.status === 'success' && data.imdb_id) {
                        titleEl.innerText = 'Secure Player · Premium Stream';
                        // streamimdb.ru requires IMDb ID for playing
                        iframeCont.innerHTML = `<iframe src="https://streamimdb.ru/embed/movie/${data.imdb_id}" allowfullscreen allow="autoplay"></iframe>`;
                    } else {
                        titleEl.innerText = 'Error loading stream';
                        iframeCont.innerHTML = '<div style="color:white;text-align:center;">❌ Could not find streaming source. Try Requesting the movie instead.</div>';
                    }
                })
                .catch(e => {
                    if (requestId !== playerRequestId) return;
                    titleEl.innerText = 'Network Error';
                    iframeCont.innerHTML = '<div style="color:white;text-align:center;">❌ Network error while loading player.</div>';
                });
        };

        window.closeWebPlayer = function() {
            playerRequestId++;
            document.getElementById('webPlayerModal').classList.remove('active');
            document.getElementById('wpIframeContainer').innerHTML = ''; // Stop video playback
        };

        const pendingRequests = new Set();
        window.requestMovie = async function(title) {
            const key = String(title || '').trim();
            if (!key || pendingRequests.has(key)) return;
            pendingRequests.add(key);
            showToast('⏳ Requesting...');
            try {
            const response = await fetchWithTimeout('/api/request', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                    ...telegramAuthHeaders()
                },
                body: JSON.stringify({title: key})
            });
            const d = await response.json();
                if (response.ok && d.status === 'success') {
                    tg.HapticFeedback.notificationOccurred('success');
                    updatePriorityTicketDisplay(d.priority_tickets);
                    showToast(d.priority_ticket_used
                        ? (d.admin_notified === false
                            ? 'Priority request saved, but our team alert failed.'
                            : '⚡ Priority request sent. Streak ticket used.')
                        : (d.guest
                            ? '✅ Request saved. Open in Telegram for a DM.'
                            : (d.priority_request
                                ? '✅ Your request is marked priority.'
                                : (d.admin_notified === false
                                    ? 'Request saved, but our team alert failed.'
                                    : '✅ Request sent!'))));
                }
                else throw new Error(d.message || 'Could not send the request. Please try again.');
            } catch (error) {
                showToast(error.message || 'Could not send the request. Please try again.');
            } finally {
                pendingRequests.delete(key);
            }
        };

        // 🔥 NAYA: Silent Request (Jab TMDB aur Google dono fail ho jayein)
        window.requestSilent = function(title) {
            return requestMovie(title);
        };

        // 🛡️ NAYA: Anti-Bot Middleware Par Bhejne Wala Function
        window.downloadBot = function(id) {
            tg.HapticFeedback.impactOccurred('heavy');
            // Seedha Bot ki jagah pehle Secure verification page par bhejenge
            tg.openLink(`${window.location.origin}/watch/${id}`);
        };

        window.downloadMovie = function(id, fileId = null) {
            const trigger = document.activeElement?.closest?.('.download-option, .ep-dl-btn');
            if (trigger) {
                trigger.classList.add('is-launching');
                window.setTimeout(() => trigger.classList.remove('is-launching'), 500);
            }
            tg.HapticFeedback.impactOccurred('heavy');
            trackRecommendationEvent('miniapp_download', id, { file_id: fileId });
            const filePath = fileId ? `/file/${fileId}` : '';
            tg.openLink(`${window.location.origin}/watch/${id}${filePath}`);
        };

        // =========================================================================
        // TIER 2 (UNRATED 18+ OTT) & TIER 3 (OPT-IN EXPLICIT 18+ VAULT)
        // =========================================================================
        let pendingAgeGateCallback = null;
        const unratedState = {
            page: 1,
            type: 'all',
            platform: 'all',
            query: '',
            hasMore: false,
            loading: false,
            platformsLoaded: false,
            items: [],
            requestId: 0,
        };
        const explicitState = {
            page: 1,
            tag: 'all',
            sort: 'latest',
            query: '',
            hasMore: false,
            loading: false,
            tagsLoaded: false,
            items: [],
            requestId: 0,
        };

        function isAge18Confirmed() {
            return localStorage.getItem('flimfy_age_18_confirmed') === '1';
        }

        function isExplicitModeEnabled() {
            return localStorage.getItem('flimfy_explicit_enabled') === '1' && isAge18Confirmed();
        }

        function isExplicitBlurEnabled() {
            return localStorage.getItem('flimfy_explicit_blur') !== '0';
        }

        function syncAdultUiPreferences() {
            const blurBtn = document.getElementById('explicitBlurToggleBtn');
            const blurOn = isExplicitBlurEnabled();
            if (blurBtn) {
                blurBtn.setAttribute('aria-pressed', String(blurOn));
                blurBtn.classList.toggle('is-active', blurOn);
                blurBtn.innerHTML = blurOn
                    ? '<i class="fas fa-eye-slash" aria-hidden="true"></i><span>Safe Blur: ON</span>'
                    : '<i class="fas fa-eye" aria-hidden="true"></i><span>Safe Blur: OFF</span>';
            }
            document.querySelectorAll('.explicit-poster-frame').forEach(el => {
                el.classList.toggle('is-blurred', blurOn);
            });
            const detailHero = document.getElementById('explicitDetailHero');
            const detailPosterWrap = document.getElementById('explicitDetailPosterWrap');
            const detailBlurBtn = document.getElementById('explicitDetailBlurBtn');
            const detailBlurHint = document.getElementById('explicitDetailBlurHint');
            if (detailHero) detailHero.classList.toggle('is-blurred', blurOn);
            if (detailPosterWrap) detailPosterWrap.classList.toggle('is-blurred', blurOn);
            if (detailBlurBtn) {
                detailBlurBtn.classList.toggle('is-active', blurOn);
                detailBlurBtn.innerHTML = blurOn
                    ? '<i class="fas fa-eye-slash" aria-hidden="true"></i><span>Blur: ON</span>'
                    : '<i class="fas fa-eye" aria-hidden="true"></i><span>Blur: OFF</span>';
            }
            if (detailBlurHint) {
                detailBlurHint.innerHTML = blurOn
                    ? '<i class="fas fa-eye-slash" aria-hidden="true"></i> Tap to reveal'
                    : '<i class="fas fa-eye" aria-hidden="true"></i> Tap to blur';
            }
        }

        function promptAgeGate18(title, description, onConfirm) {
            pendingAgeGateCallback = onConfirm;
            showInfoPanel(
                title,
                `<p>${escapeHtml(description)}</p><p class="info-note">By continuing, you confirm that you are 18 years or older and choose to view mature content on this device.</p>`,
                'shield-halved',
                `<button type="button" class="secondary-action" onclick="cancelAgeGate18()">Go Back</button>
                 <button type="button" class="primary-action" onclick="confirmAgeGate18()">I am 18+ · Continue</button>`
            );
        }

        window.cancelAgeGate18 = function() {
            pendingAgeGateCallback = null;
            closeInfoModal();
            syncAdultUiPreferences();
        };

        window.confirmAgeGate18 = function() {
            localStorage.setItem('flimfy_age_18_confirmed', '1');
            const cb = pendingAgeGateCallback;
            pendingAgeGateCallback = null;
            closeInfoModal();
            syncAdultUiPreferences();
            if (typeof cb === 'function') cb();
        };

        window.handleExplicitModeToggle = function(enabled) {
            if (!enabled) {
                localStorage.setItem('flimfy_explicit_enabled', '0');
                syncAdultUiPreferences();
                showToast('Private Vault hidden');
                if (document.body.classList.contains('screen-explicit')) {
                    showHome();
                } else {
                    showSettings();
                }
                return;
            }
            if (!isAge18Confirmed()) {
                promptAgeGate18(
                    '18+ Age Confirmation',
                    'Private Vault stays completely hidden from Home, Browse, Search, and More. You can open it only from inside Settings.',
                    () => {
                        localStorage.setItem('flimfy_explicit_enabled', '1');
                        syncAdultUiPreferences();
                        showToast('Private Vault unlocked inside Settings');
                        showSettings();
                    }
                );
                return;
            }
            localStorage.setItem('flimfy_explicit_enabled', '1');
            syncAdultUiPreferences();
            showToast('Private Vault unlocked inside Settings');
            showSettings();
        };

        window.setExplicitBlurPreference = function(enabled) {
            localStorage.setItem('flimfy_explicit_blur', enabled ? '1' : '0');
            syncAdultUiPreferences();
            showToast(enabled ? 'Safe Blur enabled' : 'Safe Blur turned off');
        };

        window.toggleExplicitBlur = function() {
            setExplicitBlurPreference(!isExplicitBlurEnabled());
        };

        window.lockExplicitVault = function() {
            localStorage.setItem('flimfy_explicit_enabled', '0');
            localStorage.setItem('flimfy_explicit_blur', '1');
            syncAdultUiPreferences();
            showToast('Explicit Vault locked & hidden');
            showHome();
        };

        // --- TIER 2: UNRATED (18+ OTT) ---
        function openUnratedScreen() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-unrated');
            const el = document.getElementById('unratedContent');
            if (el) el.style.display = 'block';
            document.querySelectorAll('.nav-item, [data-nav]').forEach(item => {
                item.classList.remove('active');
                item.setAttribute('aria-current', 'false');
            });
            const pageTitle = document.getElementById('pageTitle');
            if (pageTitle) pageTitle.textContent = '18+ Unrated';
            window.scrollTo({ top: 0, behavior: 'smooth' });
            loadUnratedCatalogue(true);
        }

        window.showUnrated = function() {
            openUnratedScreen();
        };

        function renderUnratedPlatformButtons(platforms, counts) {
            const bar = document.getElementById('unratedPlatformBar');
            if (!bar) return;
            const list = ['all', ...(Array.isArray(platforms) ? platforms : [])];
            const countMap = counts && typeof counts === 'object' ? counts : {};
            bar.innerHTML = list.map(platform => {
                const isAll = platform === 'all';
                const active = unratedState.platform.toLowerCase() === platform.toLowerCase();
                const cnt = !isAll && Number(countMap[platform]) > 0 ? ` (${Number(countMap[platform])})` : '';
                return `<button type="button" class="tier-filter-btn ${active ? 'is-active' : ''}" aria-pressed="${active}" data-platform="${escapeHtml(platform)}" onclick="setUnratedPlatform(this.dataset.platform)">${isAll ? 'All OTT' : `${escapeHtml(platform)}${cnt}`}</button>`;
            }).join('');
        }

        window.resetUnratedFilters = function() {
            unratedState.type = 'all';
            unratedState.platform = 'all';
            unratedState.query = '';
            const searchEl = document.getElementById('unratedSearchInput');
            if (searchEl) searchEl.value = '';
            document.querySelectorAll('[data-unrated-type]').forEach(btn => {
                btn.classList.toggle('active', btn.dataset.unratedType === 'all');
            });
            loadUnratedCatalogue(true);
        };

        window.setUnratedType = function(type) {
            unratedState.type = type;
            unratedState.platform = 'all';
            document.querySelectorAll('[data-unrated-type]').forEach(btn => {
                btn.classList.toggle('active', btn.dataset.unratedType === type);
            });
            loadUnratedCatalogue(true);
        };

        window.setUnratedPlatform = function(platform) {
            unratedState.platform = platform || 'all';
            document.querySelectorAll('#unratedPlatformBar .tier-filter-btn').forEach(btn => {
                const active = (btn.dataset.platform || '').toLowerCase() === unratedState.platform.toLowerCase();
                btn.classList.toggle('is-active', active);
                btn.setAttribute('aria-pressed', String(active));
            });
            loadUnratedCatalogue(true);
        };

        window.loadMoreUnrated = function() {
            if (unratedState.loading || !unratedState.hasMore) return;
            unratedState.page += 1;
            loadUnratedCatalogue(false);
        };

        async function loadUnratedCatalogue(reset = true) {
            const grid = document.getElementById('unratedGrid');
            const loadMoreBtn = document.getElementById('unratedLoadMore');
            if (!grid) return;
            if (reset) {
                unratedState.page = 1;
                unratedState.items = [];
                grid.innerHTML = '<div class="loader" style="grid-column:1/-1">Loading Unrated OTT archive…</div>';
            }
            unratedState.loading = true;
            const reqId = ++unratedState.requestId;
            if (loadMoreBtn) loadMoreBtn.hidden = true;

            try {
                const params = new URLSearchParams({
                    page: String(unratedState.page),
                    limit: '24',
                    type: unratedState.type,
                    platform: unratedState.platform,
                });
                if (unratedState.query) params.set('q', unratedState.query);

                const response = await fetchWithTimeout(`/api/unrated?${params.toString()}`);
                const data = await response.json();
                if (reqId !== unratedState.requestId) return;
                if (!response.ok || data.status !== 'success') {
                    throw new Error(data.message || 'Could not load Unrated archive');
                }
                if (Array.isArray(data.platforms)) {
                    unratedState.platformsLoaded = true;
                    renderUnratedPlatformButtons(data.platforms, data.platform_counts || {});
                }
                const incoming = Array.isArray(data.items) ? data.items : [];
                incoming.forEach(movie => {
                    if (!allMovies.some(existing => String(existing.id) === String(movie.id))) {
                        allMovies.push(movie);
                    }
                });
                unratedState.items = reset ? incoming : [...unratedState.items, ...incoming];
                unratedState.hasMore = Boolean(data.has_more);

                if (!unratedState.items.length) {
                    const hasActiveFilter =
                        unratedState.type !== 'all' ||
                        unratedState.platform !== 'all' ||
                        Boolean(unratedState.query);
                    const resetBtn = hasActiveFilter
                        ? '<br><button type="button" class="btn-request" style="margin-top:10px" onclick="resetUnratedFilters()">Show All Unrated</button>'
                        : '';
                    grid.innerHTML = `<div class="empty-my-list">No Unrated titles matched.<br><span>Try another OTT platform or switch back to All.</span>${resetBtn}</div>`;
                } else {
                    grid.innerHTML = renderCards(unratedState.items, 'grid-card', false);
                }
                if (loadMoreBtn) loadMoreBtn.hidden = !unratedState.hasMore;
            } catch (error) {
                if (reqId !== unratedState.requestId) return;
                grid.innerHTML = `<div class="empty-my-list">${escapeHtml(error.message)}<br><button class="btn-request" onclick="loadUnratedCatalogue(true)">Try again</button></div>`;
            } finally {
                if (reqId === unratedState.requestId) unratedState.loading = false;
            }
        }

        // --- TIER 3: ISOLATED EXPLICIT VIDEOS (OPT-IN 18+ VAULT) ---
        function openExplicitScreen() {
            closeDetails();
            closeMorePanel();
            closeInfoModal();
            hideAllPrimaryScreens();
            document.body.classList.add('screen-explicit');
            const el = document.getElementById('explicitContent');
            if (el) el.style.display = 'block';
            document.querySelectorAll('.nav-item, [data-nav]').forEach(item => {
                item.classList.remove('active');
                item.setAttribute('aria-current', 'false');
            });
            const pageTitle = document.getElementById('pageTitle');
            if (pageTitle) pageTitle.textContent = 'Explicit (18+)';
            syncAdultUiPreferences();
            window.scrollTo({ top: 0, behavior: 'smooth' });
            loadExplicitVideos(true);
        }

        window.showExplicit = function() {
            if (!isExplicitModeEnabled()) {
                promptAgeGate18(
                    'Unlock Explicit Vault (18+)',
                    'This private section is opt-in only and completely isolated from your main library. Clips are sent privately to your Telegram PM and auto-delete in 2 minutes.',
                    () => {
                        localStorage.setItem('flimfy_explicit_enabled', '1');
                        syncAdultUiPreferences();
                        openExplicitScreen();
                    }
                );
                return;
            }
            openExplicitScreen();
        };

        function renderExplicitTagButtons(tags, counts) {
            const bar = document.getElementById('explicitTagBar');
            if (!bar) return;
            const list = ['all', ...(Array.isArray(tags) ? tags : [])];
            const countMap = counts && typeof counts === 'object' ? counts : {};
            bar.innerHTML = list.map(tag => {
                const isAll = tag === 'all';
                const active = explicitState.tag.toLowerCase() === tag.toLowerCase();
                const cnt = !isAll && Number(countMap[tag]) > 0 ? ` (${Number(countMap[tag])})` : '';
                return `<button type="button" class="tier-filter-btn ${active ? 'is-active' : ''}" aria-pressed="${active}" data-tag="${escapeHtml(tag)}" onclick="setExplicitTag(this.dataset.tag)">${isAll ? 'All Tags' : `${escapeHtml(tag)}${cnt}`}</button>`;
            }).join('');
        }

        window.resetExplicitFilters = function() {
            explicitState.tag = 'all';
            explicitState.query = '';
            const searchEl = document.getElementById('explicitSearchInput');
            if (searchEl) searchEl.value = '';
            loadExplicitVideos(true);
        };

        window.setExplicitTag = function(tag) {
            explicitState.tag = tag || 'all';
            document.querySelectorAll('#explicitTagBar .tier-filter-btn').forEach(btn => {
                const active = (btn.dataset.tag || '').toLowerCase() === explicitState.tag.toLowerCase();
                btn.classList.toggle('is-active', active);
                btn.setAttribute('aria-pressed', String(active));
            });
            loadExplicitVideos(true);
        };

        window.setExplicitSort = function(sort) {
            explicitState.sort = sort === 'popular' ? 'popular' : 'latest';
            document.querySelectorAll('[data-explicit-sort]').forEach(btn => {
                btn.classList.toggle('active', btn.dataset.explicitSort === explicitState.sort);
            });
            loadExplicitVideos(true);
        };

        window.loadMoreExplicit = function() {
            if (explicitState.loading || !explicitState.hasMore) return;
            explicitState.page += 1;
            loadExplicitVideos(false);
        };

        function renderExplicitCards(items) {
            const blurOn = isExplicitBlurEnabled();
            return items.map((video, idx) => {
                const rawPoster = video.poster_url || video.backdrop_url || '';
                const safePoster = /^https?:\/\/|^\/static\//i.test(rawPoster) ? rawPoster : '';
                const metaLine = [
                    video.year ? String(video.year) : '',
                    video.quality || 'HD',
                    video.file_size || '',
                ].filter(Boolean).join(' · ');
                const subLine = [
                    video.studio || '',
                    video.language || '',
                    video.views ? `${video.views} views` : '',
                ].filter(Boolean).join(' · ');
                const safeTitle = escapeHtml(video.title || 'Explicit Clip');
                return `
                    <article class="explicit-poster-card" style="--vault-idx:${Math.min(idx, 12)}" tabindex="0" role="button" aria-label="${safeTitle}" onclick="triggerExplicitCardTap(${Number(video.id)}, this)" onkeydown="if(event.key==='Enter'||event.key===' '){event.preventDefault();triggerExplicitCardTap(${Number(video.id)}, this);}">
                        <div class="explicit-poster-frame ${blurOn ? 'is-blurred' : ''} ${safePoster ? 'has-poster' : ''}">
                            ${safePoster
                                ? `<img class="explicit-poster-img" src="${escapeHtml(safePoster)}" alt="${safeTitle}" referrerpolicy="no-referrer" loading="lazy" decoding="async" onerror="this.parentElement.classList.remove('has-poster');this.remove();">`
                                : ''}
                            <div class="explicit-poster-fallback" aria-hidden="true">
                                <span class="explicit-fallback-mark"><i class="fas fa-play"></i></span>
                            </div>
                            <div class="explicit-poster-vignette" aria-hidden="true"></div>
                            <span class="explicit-poster-blur-veil" aria-hidden="true"><i class="fas fa-eye-slash"></i></span>
                            ${video.duration_label ? `<span class="explicit-duration-stamp">${escapeHtml(video.duration_label)}</span>` : ''}
                            <span class="explicit-poster-tap-ring" aria-hidden="true"><i class="fas fa-play"></i></span>
                        </div>
                        <div class="explicit-poster-meta">
                            <h3 class="explicit-poster-title">${safeTitle}</h3>
                            ${metaLine ? `<p class="explicit-poster-sub">${escapeHtml(metaLine)}</p>` : ''}
                            ${subLine ? `<p class="explicit-poster-foot">${escapeHtml(subLine)}</p>` : ''}
                        </div>
                    </article>
                `;
            }).join('');
        }

        let activeExplicitDetailId = null;

        window.triggerExplicitCardTap = function(videoId, cardEl) {
            tg.HapticFeedback?.impactOccurred?.('medium');
            if (cardEl) {
                cardEl.classList.remove('is-bobbling');
                void cardEl.offsetWidth;
                cardEl.classList.add('is-bobbling');
                setTimeout(() => cardEl.classList.remove('is-bobbling'), 460);
            }
            setTimeout(() => {
                openExplicitDetail(videoId);
            }, 130);
        };

        window.openExplicitDetail = function(videoId) {
            const video = explicitState.items.find(item => Number(item.id) === Number(videoId));
            const modal = document.getElementById('explicitDetailModal');
            if (!video || !modal) return;
            activeExplicitDetailId = Number(video.id);

            const rawPoster = video.poster_url || video.backdrop_url || '';
            const safePoster = /^https?:\/\/|^\/static\//i.test(rawPoster) ? rawPoster : '';
            const heroBg = document.getElementById('explicitDetailHeroBg');
            const posterImg = document.getElementById('explicitDetailPosterImg');
            const posterFallback = document.getElementById('explicitDetailPosterFallback');
            const titleEl = document.getElementById('explicitDetailTitle');
            const metaEl = document.getElementById('explicitDetailMeta');
            const performersEl = document.getElementById('explicitDetailPerformers');
            const descEl = document.getElementById('explicitDetailDesc');
            const tagsEl = document.getElementById('explicitDetailTags');
            const sendBtn = document.getElementById('explicitDetailSendBtn');

            if (heroBg) {
                heroBg.style.backgroundImage = safePoster ? `url("${safePoster.replace(/"/g, '\\"')}")` : '';
            }
            if (posterImg && posterFallback) {
                if (safePoster) {
                    posterImg.src = safePoster;
                    posterImg.alt = video.title || 'Explicit clip poster';
                    posterImg.hidden = false;
                    posterFallback.hidden = true;
                    posterImg.onerror = () => {
                        posterImg.hidden = true;
                        posterFallback.hidden = false;
                    };
                } else {
                    posterImg.src = '';
                    posterImg.hidden = true;
                    posterFallback.hidden = false;
                }
            }

            if (titleEl) titleEl.textContent = video.title || 'Explicit Clip';
            if (metaEl) {
                const parts = [
                    video.studio || '',
                    video.year ? String(video.year) : '',
                    video.quality || 'HD',
                    video.duration_label || '',
                    video.file_size || '',
                    video.language || '',
                    video.views ? `${video.views} views` : '',
                ].filter(Boolean);
                metaEl.textContent = parts.join(' · ');
            }
            if (performersEl) {
                const perf = String(video.performers || '').trim();
                performersEl.textContent = perf ? `Featuring: ${perf}` : '';
                performersEl.hidden = !perf;
            }
            if (descEl) {
                const desc = String(video.description || '').trim();
                descEl.textContent = desc;
                descEl.hidden = !desc;
            }
            if (tagsEl) {
                const tags = Array.isArray(video.tag_list) ? video.tag_list.filter(Boolean) : [];
                tagsEl.innerHTML = tags.map(t => `<span class="explicit-detail-tag">${escapeHtml(t)}</span>`).join('');
                tagsEl.hidden = tags.length === 0;
            }
            if (sendBtn) {
                sendBtn.disabled = false;
                sendBtn.innerHTML = '<i class="fab fa-telegram-plane" aria-hidden="true"></i><span>Send to Bot PM</span>';
                sendBtn.onclick = () => {
                    sendBtn.classList.remove('is-bobbling');
                    void sendBtn.offsetWidth;
                    sendBtn.classList.add('is-bobbling');
                    setTimeout(() => sendBtn.classList.remove('is-bobbling'), 460);
                    requestExplicitVideoLink(Number(video.id), sendBtn);
                };
            }

            syncAdultUiPreferences();
            modal.hidden = false;
            requestAnimationFrame(() => {
                modal.classList.add('is-open');
            });
            document.body.classList.add('explicit-detail-open');
        };

        window.closeExplicitDetail = function() {
            const modal = document.getElementById('explicitDetailModal');
            if (!modal || modal.hidden) return;
            modal.classList.remove('is-open');
            document.body.classList.remove('explicit-detail-open');
            activeExplicitDetailId = null;
            setTimeout(() => {
                if (!modal.classList.contains('is-open')) {
                    modal.hidden = true;
                }
            }, 240);
        };

        async function loadExplicitVideos(reset = true) {
            const grid = document.getElementById('explicitGrid');
            const loadMoreBtn = document.getElementById('explicitLoadMore');
            if (!grid) return;
            if (reset) {
                explicitState.page = 1;
                explicitState.items = [];
                grid.innerHTML = '<div class="loader" style="grid-column:1/-1">Loading private vault…</div>';
            }
            explicitState.loading = true;
            const reqId = ++explicitState.requestId;
            if (loadMoreBtn) loadMoreBtn.hidden = true;

            try {
                const params = new URLSearchParams({
                    age_confirmed: '1',
                    page: String(explicitState.page),
                    limit: '24',
                    tag: explicitState.tag,
                    sort: explicitState.sort,
                });
                if (explicitState.query) params.set('q', explicitState.query);

                const response = await fetchWithTimeout(`/api/explicit?${params.toString()}`);
                const data = await response.json();
                if (reqId !== explicitState.requestId) return;
                if (!response.ok || data.status !== 'success') {
                    throw new Error(data.message || 'Could not load Explicit Vault');
                }
                if (Array.isArray(data.available_tags)) {
                    explicitState.tagsLoaded = true;
                    renderExplicitTagButtons(data.available_tags, data.tag_counts || {});
                }
                const incoming = Array.isArray(data.items) ? data.items : [];
                explicitState.items = reset ? incoming : [...explicitState.items, ...incoming];
                explicitState.hasMore = Boolean(data.has_more);

                if (!explicitState.items.length) {
                    const hasFilter = explicitState.tag !== 'all' || Boolean(explicitState.query);
                    const resetBtn = hasFilter
                        ? '<br><button type="button" class="btn-request" style="margin-top:10px" onclick="resetExplicitFilters()">Show All Clips</button>'
                        : '';
                    grid.innerHTML = hasFilter
                        ? `<div class="empty-my-list">No clips matched this filter.<br><span>Try another tag or view all clips.</span>${resetBtn}</div>`
                        : '<div class="empty-my-list">No clips in the vault yet.<br><span>Forward clips to your Explicit Inbox channel to index them here privately.</span></div>';
                } else {
                    grid.innerHTML = renderExplicitCards(explicitState.items);
                }
                if (loadMoreBtn) loadMoreBtn.hidden = !explicitState.hasMore;
            } catch (error) {
                if (reqId !== explicitState.requestId) return;
                grid.innerHTML = `<div class="empty-my-list">${escapeHtml(error.message)}<br><button class="btn-request" onclick="loadExplicitVideos(true)">Try again</button></div>`;
            } finally {
                if (reqId === explicitState.requestId) explicitState.loading = false;
            }
        }

        function normalizeTelegramBotDeepLink(rawUrl) {
            const url = String(rawUrl || '').trim();
            if (!url) return '';
            if (/^https:\/\/t\.me\//i.test(url)) return url;
            const tgResolveMatch = url.match(/^tg:\/\/resolve\?(.+)$/i);
            if (tgResolveMatch) {
                const sp = new URLSearchParams(tgResolveMatch[1]);
                const domain = String(sp.get('domain') || '').replace(/^@/, '').trim();
                const start = String(sp.get('start') || '').trim();
                if (domain && start) {
                    return `https://t.me/${encodeURIComponent(domain)}?start=${encodeURIComponent(start)}`;
                }
                if (domain) {
                    return `https://t.me/${encodeURIComponent(domain)}`;
                }
            }
            return url;
        }

        window.requestExplicitVideoLink = async function(videoId, buttonEl) {
            const numericId = Number(videoId);
            if (!Number.isInteger(numericId) || numericId <= 0) return;
            if (buttonEl && buttonEl.disabled) return;
            const originalHtml = buttonEl ? buttonEl.innerHTML : '';
            if (buttonEl) {
                buttonEl.disabled = true;
                buttonEl.innerHTML = '<i class="fas fa-spinner fa-spin" aria-hidden="true"></i><span>Preparing private link…</span>';
            }
            tg.HapticFeedback?.impactOccurred?.('medium');
            try {
                const response = await fetchWithTimeout(`/api/explicit/${encodeURIComponent(numericId)}/gen_link`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', ...telegramAuthHeaders() },
                });
                const data = await response.json();
                if (!response.ok || !data.url) {
                    throw new Error(data.message || 'Could not generate private link');
                }
                const tmeUrl = normalizeTelegramBotDeepLink(data.url);
                if (!tmeUrl) {
                    throw new Error('Could not build Telegram bot link');
                }
                if (tg && typeof tg.openTelegramLink === 'function' && /^https:\/\/t\.me\//i.test(tmeUrl)) {
                    tg.openTelegramLink(tmeUrl);
                } else {
                    window.location.href = tmeUrl;
                }
                showToast('Opening bot PM…');
            } catch (error) {
                showToast(error.message || 'Could not open video in Bot PM');
            } finally {
                if (buttonEl) {
                    buttonEl.disabled = false;
                    buttonEl.innerHTML = originalHtml;
                }
            }
        };

        let unratedSearchTimer = null;
        document.getElementById('unratedSearchInput')?.addEventListener('input', event => {
            clearTimeout(unratedSearchTimer);
            unratedSearchTimer = setTimeout(() => {
                unratedState.query = event.target.value.trim();
                loadUnratedCatalogue(true);
            }, 300);
        });

        let explicitSearchTimer = null;
        document.getElementById('explicitSearchInput')?.addEventListener('input', event => {
            clearTimeout(explicitSearchTimer);
            explicitSearchTimer = setTimeout(() => {
                explicitState.query = event.target.value.trim();
                loadExplicitVideos(true);
            }, 300);
        });

        // Start
        syncAdultUiPreferences();
        syncTelegramBackButton();
        setupMotionEffects();
        startInitialHomeLoading();
        // Load this independent section without waiting for the full catalogue API.
        loadDailyPicks();
        loadMovies();
        
        // 🪄 NAYA JUGAD: URL se query nikal kar auto-search karna
        setTimeout(() => {
            const urlParams = new URLSearchParams(window.location.search);
            const reqQuery = urlParams.get('req');
            const sharedMovieId = urlParams.get('movie');
            
            if (reqQuery) {
                const searchInput = document.getElementById('searchInput');
                searchInput.value = reqQuery;
                showToast("🔍 Finding correct spelling...");
                // Search ko trigger karo
                searchInput.dispatchEvent(new Event('input', { bubbles: true }));
            }
            if (sharedMovieId) {
                const cachedMovie = allMovies.find(movie => String(movie.id) === String(sharedMovieId));
                if (cachedMovie) {
                    openDetails(String(sharedMovieId), false);
                } else {
                    fetchWithTimeout(`/api/movie/${encodeURIComponent(sharedMovieId)}`)
                        .then(response => response.ok ? response.json() : null)
                        .then(data => {
                            if (!data || data.status !== 'success' || !data.movie) return;
                            const sharedMovie = { ...data.movie, source: 'local' };
                            allMovies = [sharedMovie, ...allMovies.filter(movie => String(movie.id) !== String(sharedMovieId))];
                            openDetails(String(sharedMovieId), false);
                        })
                        .catch(() => showToast('This movie is temporarily unavailable'));
                }
            }
        }, 500); // Thoda ruk kar karenge taaki app load ho jaye
