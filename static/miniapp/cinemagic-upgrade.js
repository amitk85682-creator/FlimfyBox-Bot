/* ============================================================================
   FlimfyBox Premium Plus Layer (JS)
   - Personalized Greeting + Quick Chips
   - Instant Discovery Hub (Surprise Me + Browse by Provider + Collage Genres)
   - Movie Detail Glass Info Card (Logo PNG, Ends HH:MM, Budget/Revenue, Tags, Franchise, Directors, Trailer Bg)
   - Shorts Vertical Trailer Feed
   - Preferences Drawer (Image Logos, Auto-Play Trailers, Snow, Reduce Motion, Spoiler-Free)
   ============================================================================ */
(function () {
  "use strict";

  const PREFS_KEY = "flimfybox_premium_prefs_v1";
  const DEFAULT_PREFS = {
    imageLogos: true,
    autoTrailer: false,
    snow: true,
    reduceMotion: false,
    spoilerFree: false,
  };

  function loadPrefs() {
    try {
      return Object.assign({}, DEFAULT_PREFS, JSON.parse(localStorage.getItem(PREFS_KEY) || "{}"));
    } catch (_) {
      return Object.assign({}, DEFAULT_PREFS);
    }
  }
  function savePrefs(p) {
    try { localStorage.setItem(PREFS_KEY, JSON.stringify(p)); } catch (_) {}
    applyPrefsToBody(p);
  }
  function applyPrefsToBody(p) {
    document.body.classList.toggle("fx-no-snow", !p.snow);
    document.body.classList.toggle("fx-reduce-motion", !!p.reduceMotion);
    document.body.classList.toggle("fx-spoiler-free", !!p.spoilerFree);
  }

  function esc(v) {
    return String(v || "").replace(/[&<>"']/g, (c) => (
      { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]
    ));
  }

  function getUserFirstName() {
    try {
      const tg = window.Telegram && window.Telegram.WebApp;
      const fn = tg && tg.initDataUnsafe && tg.initDataUnsafe.user && tg.initDataUnsafe.user.first_name;
      if (fn) return String(fn).replace(/\s+/g, " ").trim();
    } catch (_) {}
    return "there";
  }

  function fmtMoney(n) {
    const v = Number(n || 0);
    if (!v || v <= 0) return "";
    if (v >= 1e9) return "$" + (v / 1e9).toFixed(2) + "B";
    if (v >= 1e6) return "$" + (v / 1e6).toFixed(1) + "M";
    return "$" + v.toLocaleString("en-US");
  }

  function fmtRuntimeAndEnd(mins) {
    const m = Number(mins || 0);
    if (!m || m <= 0) return null;
    const h = Math.floor(m / 60);
    const rem = m % 60;
    const dur = h > 0 ? `${h}h ${rem}m` : `${rem}m`;
    const end = new Date(Date.now() + m * 60000);
    const endStr = end.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
    return { dur, endStr };
  }

  /* ---- 1. Seasonal Snowfall ---- */
  function initSnow() {
    const month = new Date().getMonth(); // 11 = Dec, 0 = Jan
    if (month !== 11 && month !== 0) return;
    if (document.getElementById("fxSnowLayer")) return;
    const layer = document.createElement("div");
    layer.id = "fxSnowLayer";
    const count = window.innerWidth < 700 ? 18 : 34;
    for (let i = 0; i < count; i++) {
      const f = document.createElement("span");
      f.className = "fx-flake";
      const size = (2 + Math.random() * 4).toFixed(1);
      f.style.width = `${size}px`;
      f.style.height = `${size}px`;
      f.style.left = `${(Math.random() * 100).toFixed(2)}%`;
      f.style.setProperty("--drift", `${(Math.random() * 70 - 35).toFixed(0)}px`);
      f.style.animationDuration = `${(9 + Math.random() * 11).toFixed(1)}s`;
      f.style.animationDelay = `${(-Math.random() * 14).toFixed(1)}s`;
      layer.appendChild(f);
    }
    document.body.appendChild(layer);
  }

  /* ---- 2. Personalized Greeting Bar ---- */
  function injectHomeWelcome() {
    if (document.getElementById("fxHomeWelcome")) return;
    const main = document.getElementById("mainContent");
    const hero = document.getElementById("heroSlider");
    if (!main || !hero) return;

    const wrap = document.createElement("section");
    wrap.id = "fxHomeWelcome";
    wrap.className = "fx-home-welcome";
    const name = esc(getUserFirstName());
    wrap.innerHTML = `
      <h1 class="fx-home-welcome-title">What are we watching today, <span>${name}</span>?</h1>
      <button type="button" class="fx-welcome-search-pill" id="fxQuickSearchBtn">
        <i class="fas fa-magnifying-glass"></i>
        <span>Search movies, TV shows, anime or cast...</span>
      </button>
      <div class="fx-welcome-chips">
        <button type="button" class="fx-chip is-active" data-fx-chip="all">All</button>
        <button type="button" class="fx-chip" data-fx-chip="movies"><i class="fas fa-film"></i> Movies</button>
        <button type="button" class="fx-chip" data-fx-chip="series"><i class="fas fa-tv"></i> Series</button>
        <button type="button" class="fx-chip" data-fx-chip="upcoming"><i class="far fa-calendar-check"></i> Upcoming</button>
        <button type="button" class="fx-chip" data-fx-chip="shorts"><i class="fas fa-play"></i> Shorts</button>
        <button type="button" class="fx-chip" data-fx-chip="prefs"><i class="fas fa-sliders"></i> Display</button>
      </div>
    `;
    main.insertBefore(wrap, hero);

    wrap.querySelector("#fxQuickSearchBtn").addEventListener("click", () => {
      if (typeof window.showSearch === "function") window.showSearch();
      else if (typeof window.toggleDesktopSearch === "function") window.toggleDesktopSearch();
      const inp = document.getElementById("searchInput");
      if (inp) setTimeout(() => inp.focus(), 80);
    });

    wrap.querySelectorAll("[data-fx-chip]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const key = btn.getAttribute("data-fx-chip");
        if (key === "all" && typeof window.showHome === "function") window.showHome();
        else if (key === "movies") {
          const el = document.getElementById("rowHollywood") || document.getElementById("catalogueLibrary");
          if (el) el.scrollIntoView({ behavior: "smooth" });
        } else if (key === "series" && typeof window.showTvSeries === "function") window.showTvSeries();
        else if (key === "upcoming" && typeof window.showUpcoming === "function") window.showUpcoming();
        else if (key === "shorts") openShortsOverlay();
        else if (key === "prefs") openPrefsOverlay();
      });
    });
  }

  /* ---- 3. Instant Discovery Hub (Surprise Me + Providers + Collage Genres) ---- */
  const GENRES = [
    { name: "Action",    query: "Action",    bg: "linear-gradient(135deg,#2a1218,#101420)" },
    { name: "Comedy",    query: "Comedy",    bg: "linear-gradient(135deg,#2f2410,#101420)" },
    { name: "Drama",     query: "Drama",     bg: "linear-gradient(135deg,#18233a,#101420)" },
    { name: "Horror",    query: "Horror",    bg: "linear-gradient(135deg,#241016,#0d0e14)" },
    { name: "Sci-Fi",    query: "Sci-Fi",    bg: "linear-gradient(135deg,#102533,#0e111b)" },
    { name: "Romance",   query: "Romance",   bg: "linear-gradient(135deg,#311428,#101420)" },
    { name: "Animation", query: "Animation", bg: "linear-gradient(135deg,#132c2a,#101420)" },
    { name: "Thriller",  query: "Thriller",  bg: "linear-gradient(135deg,#1e1830,#0f1119)" },
    { name: "Fantasy",   query: "Fantasy",   bg: "linear-gradient(135deg,#21173a,#0f121e)" },
    { name: "Mystery",   query: "Mystery",   bg: "linear-gradient(135deg,#18202c,#0d1018)" },
  ];

  function injectDiscoveryHub() {
    if (document.getElementById("fxDiscoveryHub")) return;
    const rowsRoot = document.querySelector(".content-rows") || document.getElementById("rowTrending")?.parentElement;
    if (!rowsRoot) return;

    const hub = document.createElement("section");
    hub.id = "fxDiscoveryHub";
    hub.className = "fx-discovery-hub";
    hub.innerHTML = `
      <div class="fx-discovery-top">
        <div class="fx-glass-panel">
          <span class="fx-panel-kicker">Instant Discovery</span>
          <h3 class="fx-panel-title">Can't Decide What to Watch?</h3>
          <button type="button" class="fx-surprise-btn" id="fxSurpriseBtn">
            <i class="fas fa-bolt"></i> Surprise Me
          </button>
        </div>
        <div class="fx-glass-panel">
          <span class="fx-panel-kicker">Streaming Catalogs</span>
          <h3 class="fx-panel-title">Browse by Provider</h3>
          <div class="fx-provider-strip">
            <button type="button" class="fx-provider-card" data-provider="netflix">NETFLIX</button>
            <button type="button" class="fx-provider-card" data-provider="prime">prime video</button>
            <button type="button" class="fx-provider-card" data-provider="disney">Disney+</button>
            <button type="button" class="fx-provider-card" data-provider="apple"><i class="fab fa-apple"></i>&nbsp;tv+</button>
            <button type="button" class="fx-provider-card" data-provider="max">max</button>
            <button type="button" class="fx-provider-card" data-provider="hulu">hulu</button>
          </div>
        </div>
      </div>
      <div>
        <div class="fx-genre-head">
          <h3>Browse by Genre</h3>
          <span>Choose a mood and jump straight in</span>
        </div>
        <div class="fx-genre-grid" id="fxGenreGrid">
          ${GENRES.map((g) => `
            <button type="button" class="fx-genre-card" data-genre="${esc(g.query)}" style="--g-bg:${g.bg}">
              <div class="fx-genre-mosaic" data-mosaic="${esc(g.query)}"></div>
              <div class="fx-genre-scrim"></div>
              <div class="fx-genre-label">
                <strong>${esc(g.name)}</strong>
                <small>Explore &rarr;</small>
              </div>
            </button>
          `).join("")}
        </div>
      </div>
    `;
    const rowTrending = document.getElementById("rowTrending");
    if (rowTrending && rowTrending.parentElement === rowsRoot) {
      rowTrending.insertAdjacentElement("afterend", hub);
    } else {
      rowsRoot.prepend(hub);
    }

    hub.querySelector("#fxSurpriseBtn").addEventListener("click", () => {
      if (typeof window.surpriseMe === "function") {
        if (typeof window.showExplore === "function") window.showExplore();
        setTimeout(() => window.surpriseMe(), 120);
      } else {
        openShortsOverlay();
      }
    });

    hub.querySelectorAll("[data-provider]").forEach((btn) => {
      btn.addEventListener("click", () => openProviderOverlay(btn.getAttribute("data-provider")));
    });

    hub.querySelectorAll("[data-genre]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const g = btn.getAttribute("data-genre");
        if (typeof window.showExplore === "function") window.showExplore();
        setTimeout(() => {
          const inp = document.getElementById("genreSearchInput");
          if (inp) {
            inp.value = g;
            inp.dispatchEvent(new Event("input", { bubbles: true }));
          }
        }, 120);
      });
    });

    populateGenreMosaics();
  }

  function populateGenreMosaics() {
    fetch("/api/movies?limit=60&page=1")
      .then((r) => r.json())
      .then((data) => {
        const movies = (data && data.movies) || [];
        if (!movies.length) return;
        document.querySelectorAll("[data-mosaic]").forEach((box) => {
          const g = box.getAttribute("data-mosaic").toLowerCase();
          let picks = movies.filter((m) => String(m.genre || "").toLowerCase().includes(g) && m.image);
          if (picks.length < 3) {
            const extra = movies.filter((m) => m.image && !picks.includes(m));
            picks = picks.concat(extra);
          }
          box.innerHTML = picks.slice(0, 3).map((m) => `<img src="${esc(m.image)}" alt="" loading="lazy" referrerpolicy="no-referrer">`).join("");
        });
      })
      .catch(() => {});
  }

  /* ---- 4. Provider Catalog Overlay ---- */
  function openProviderOverlay(providerKey) {
    closeOverlay("fxProviderOverlay");
    const ov = document.createElement("div");
    ov.id = "fxProviderOverlay";
    ov.className = "fx-overlay";
    ov.innerHTML = `
      <div class="fx-overlay-head">
        <h2>Loading ${esc(providerKey.toUpperCase())}...</h2>
        <button type="button" class="fx-overlay-close" aria-label="Close"><i class="fas fa-xmark"></i></button>
      </div>
      <div class="fx-provider-grid"><div style="color:#fff;opacity:.7;padding:20px;">Fetching streaming catalog...</div></div>
    `;
    attachOverlay(ov);

    fetch(`/api/provider/${encodeURIComponent(providerKey)}?type=movie`)
      .then((r) => r.json())
      .then((data) => {
        ov.querySelector("h2").textContent = `${data.provider || providerKey} · Popular Now`;
        const grid = ov.querySelector(".fx-provider-grid");
        const items = data.items || [];
        if (!items.length) {
          grid.innerHTML = `<div style="color:#fff;opacity:.7;padding:20px;">No titles found right now.</div>`;
          return;
        }
        grid.innerHTML = items.map((it) => `
          <div class="fx-prov-item" data-title="${esc(it.title)}">
            <img src="${esc(it.image)}" alt="${esc(it.title)}" loading="lazy" referrerpolicy="no-referrer">
            <div>
              <strong>${esc(it.title)}</strong>
              <small>${it.year ? esc(it.year) + " · " : ""}★ ${esc(it.rating || "N/A")}</small>
            </div>
          </div>
        `).join("");
        grid.querySelectorAll(".fx-prov-item").forEach((card) => {
          card.addEventListener("click", () => {
            const title = card.getAttribute("data-title");
            closeOverlay("fxProviderOverlay");
            triggerTitleSearch(title);
          });
        });
      })
      .catch(() => {
        ov.querySelector(".fx-provider-grid").innerHTML = `<div style="color:#fff;opacity:.7;padding:20px;">Could not load provider catalog.</div>`;
      });
  }

  function triggerTitleSearch(title) {
    if (!title) return;
    if (typeof window.showSearch === "function") window.showSearch();
    const inp = document.getElementById("searchInput");
    if (inp) {
      inp.value = title;
      inp.dispatchEvent(new Event("input", { bubbles: true }));
      if (typeof window.triggerSearchAgain === "function") window.triggerSearchAgain();
    }
  }

  /* ---- 5. Vertical Shorts Trailer Feed ---- */
  function openShortsOverlay() {
    closeOverlay("fxShortsOverlay");
    const ov = document.createElement("div");
    ov.id = "fxShortsOverlay";
    ov.className = "fx-overlay";
    ov.innerHTML = `
      <div class="fx-overlay-head">
        <h2><i class="fas fa-play" style="color:#7da4ff;margin-right:8px;"></i>Shorts · Trailers</h2>
        <button type="button" class="fx-overlay-close" aria-label="Close"><i class="fas fa-xmark"></i></button>
      </div>
      <div class="fx-shorts-feed"><div style="color:#fff;opacity:.7;padding:40px;">Loading trending trailers...</div></div>
    `;
    attachOverlay(ov);

    fetch("/api/shorts")
      .then((r) => r.json())
      .then((data) => {
        const feed = ov.querySelector(".fx-shorts-feed");
        const items = data.items || [];
        if (!items.length) {
          feed.innerHTML = `<div style="color:#fff;opacity:.7;padding:40px;">No trailers available right now.</div>`;
          return;
        }
        feed.innerHTML = items.map((it) => `
          <div class="fx-short-slide">
            <div class="fx-short-card">
              <div class="fx-short-video-wrap">
                <iframe loading="lazy" src="https://www.youtube.com/embed/${encodeURIComponent(it.trailer_key)}?rel=0&modestbranding=1" title="${esc(it.title)}" allow="autoplay; encrypted-media; picture-in-picture" allowfullscreen></iframe>
              </div>
              <div class="fx-short-body">
                <h3>${esc(it.title)}</h3>
                <div class="fx-short-meta">
                  <span>★ ${esc(it.rating)}</span>
                  <span>${esc(it.year)}</span>
                  <span>${it.media_type === "tv" ? "Series" : "Movie"}</span>
                </div>
                <p>${esc(it.overview || "Watch the official trailer and search it free on FlimfyBox.")}</p>
                <div class="fx-short-actions">
                  <button type="button" class="fx-primary" data-short-search="${esc(it.title)}"><i class="fas fa-download"></i> Find &amp; Download</button>
                  <button type="button" data-short-share="${esc(it.title)}"><i class="fas fa-share-nodes"></i> Share</button>
                </div>
              </div>
            </div>
          </div>
        `).join("");
        feed.querySelectorAll("[data-short-search]").forEach((btn) => {
          btn.addEventListener("click", () => {
            closeOverlay("fxShortsOverlay");
            triggerTitleSearch(btn.getAttribute("data-short-search"));
          });
        });
        feed.querySelectorAll("[data-short-share]").forEach((btn) => {
          btn.addEventListener("click", () => {
            const t = btn.getAttribute("data-short-share");
            try {
              if (navigator.share) navigator.share({ title: t, text: `Check out ${t} on FlimfyBox!` });
            } catch (_) {}
          });
        });
      })
      .catch(() => {
        ov.querySelector(".fx-shorts-feed").innerHTML = `<div style="color:#fff;opacity:.7;padding:40px;">Could not load trailers.</div>`;
      });
  }

  /* ---- 6. Preferences Overlay ---- */
  function openPrefsOverlay() {
    closeOverlay("fxPrefsOverlay");
    const prefs = loadPrefs();
    const ov = document.createElement("div");
    ov.id = "fxPrefsOverlay";
    ov.className = "fx-overlay";
    const rows = [
      ["imageLogos", "Use Image Logos", "Show official movie & series logo artwork on detail pages"],
      ["autoTrailer", "Auto-Play Detail Trailer", "Play muted YouTube trailer behind the detail hero when available"],
      ["snow", "Seasonal Snowfall", "Subtle falling snow effect in December & January"],
      ["spoilerFree", "Spoiler-Free Mode", "Blur synopsis on detail pages until you tap to reveal"],
      ["reduceMotion", "Reduce Motion", "Minimize animations and transitions for smoother battery life"],
    ];
    ov.innerHTML = `
      <div class="fx-overlay-head">
        <h2><i class="fas fa-sliders" style="color:#7da4ff;margin-right:8px;"></i>Display Preferences</h2>
        <button type="button" class="fx-overlay-close" aria-label="Close"><i class="fas fa-xmark"></i></button>
      </div>
      <div class="fx-prefs-list">
        ${rows.map(([key, title, desc]) => `
          <div class="fx-pref-row">
            <div><strong>${esc(title)}</strong><small>${esc(desc)}</small></div>
            <label class="fx-toggle">
              <input type="checkbox" data-pref="${key}" ${prefs[key] ? "checked" : ""}>
              <span></span>
            </label>
          </div>
        `).join("")}
      </div>
    `;
    attachOverlay(ov);
    ov.querySelectorAll("[data-pref]").forEach((inp) => {
      inp.addEventListener("change", () => {
        const next = loadPrefs();
        next[inp.getAttribute("data-pref")] = !!inp.checked;
        savePrefs(next);
      });
    });
  }

  function lockBodyScroll(locked) {
    document.documentElement.classList.toggle("fx-overlay-open", !!locked);
    document.body.classList.toggle("fx-overlay-open", !!locked);
  }

  function closeOverlay(id) {
    const old = document.getElementById(id);
    if (old) old.remove();
    if (!document.querySelector(".fx-overlay")) lockBodyScroll(false);
  }

  function attachOverlay(ov) {
    document.body.appendChild(ov);
    lockBodyScroll(true);
    const closeBtn = ov.querySelector(".fx-overlay-close");
    if (closeBtn) {
      closeBtn.addEventListener("click", () => {
        ov.remove();
        if (!document.querySelector(".fx-overlay")) lockBodyScroll(false);
      });
    }
  }

  /* ---- 7. Detail Page Glass Info Card + Logo + Budget + Franchise + Directors ---- */
  let _lastEnrichedTitle = "";
  let _detailObserver = null;

  function watchDetailModal() {
    const dpTitle = document.getElementById("dpTitle");
    if (!dpTitle || _detailObserver) return;
    _detailObserver = new MutationObserver(() => {
      const raw = (dpTitle.textContent || "").trim();
      if (!raw || raw === "Title" || raw === _lastEnrichedTitle) return;
      _lastEnrichedTitle = raw;
      setTimeout(() => enrichDetailModal(raw), 180);
    });
    _detailObserver.observe(dpTitle, { childList: true, characterData: true, subtree: true });

    // Hide Shorts FAB while detail modal is open so it never covers download rows
    const syncDetailOpen = () => {
      const dm = document.getElementById("detailPage") || document.getElementById("detailsModal") || document.querySelector(".detail-page");
      const open = dm ? (dm.classList.contains("open") || dm.classList.contains("is-open") || getComputedStyle(dm).display !== "none") : false;
      document.body.classList.toggle("fx-detail-open", open && document.body.classList.contains("modal-open") || (open && dm && dm.style.display === "block"));
    };
    const bodyMo = new MutationObserver(syncDetailOpen);
    bodyMo.observe(document.body, { attributes: true, attributeFilter: ["class"] });
    const dmEl = document.getElementById("detailPage") || document.getElementById("detailsModal") || document.querySelector(".detail-page");
    if (dmEl) bodyMo.observe(dmEl, { attributes: true, attributeFilter: ["class", "style"] });

    // Spoiler-free tap-to-reveal
    ["dpDesc", "dpVisionTeaser"].forEach((id) => {
      const el = document.getElementById(id);
      if (el) {
        el.addEventListener("click", () => el.classList.toggle("fx-revealed"));
      }
    });
  }

  async function enrichDetailModal(titleText) {
    const prefs = loadPrefs();
    // Try reading active TMDb id from global state exposed by app.js or search API fallback
    let tmdbId = null;
    let mediaType = "movie";
    try {
      const cm = window.currentMovie || window.selectedMovie || null;
      if (cm && cm.tmdb_id) {
        tmdbId = Number(cm.tmdb_id);
        mediaType = /series|tv|show|anime/i.test(String(cm.content_type || cm.media_type || "")) ? "tv" : "movie";
      }
    } catch (_) {}

    if (!tmdbId) {
      try {
        const sr = await fetch(`/api/search?q=${encodeURIComponent(titleText)}`).then((r) => r.json());
        const first = ((sr && (sr.results || sr.movies)) || [])[0];
        if (first && first.tmdb_id) {
          tmdbId = Number(first.tmdb_id);
          mediaType = /series|tv|show/i.test(String(first.content_type || first.media_type || "")) ? "tv" : "movie";
        }
      } catch (_) {}
    }
    if (!tmdbId) return;

    let extras = null;
    try {
      const resp = await fetch(`/api/title-extras/${mediaType}/${tmdbId}`);
      if (resp.ok) extras = await resp.json();
    } catch (_) {}
    if (!extras || extras.status !== "success") return;

    // 1. Official Movie Logo PNG
    if (prefs.imageLogos && extras.logo_url) {
      const wrap = document.getElementById("dpTitleLogoWrap");
      const img = document.getElementById("dpTitleLogo");
      const h1 = document.getElementById("dpTitle");
      if (wrap && img && h1) {
        img.src = extras.logo_url;
        img.alt = extras.title || titleText;
        wrap.hidden = false;
        h1.style.display = "none";
      }
    }

    // 2. Certification pill
    if (extras.certification) {
      const certEl = document.getElementById("dpCertification");
      if (certEl) {
        certEl.textContent = extras.certification;
        certEl.hidden = false;
      }
    }

    // 3. Glass Info Card (Runtime + Ends HH:MM, Budget, Revenue, Country, Tags, Franchise, Directors)
    const oldCard = document.getElementById("fxDetailGlassCard");
    if (oldCard) oldCard.remove();
    const actionsRow = document.querySelector(".detail-actions");
    if (actionsRow) {
      const rt = fmtRuntimeAndEnd(extras.runtime_minutes);
      const metaItems = [];
      if (rt) metaItems.push(["Runtime", `<strong class="fx-ends-time">${esc(rt.dur)} · Ends ${esc(rt.endStr)}</strong>`]);
      if (extras.certification) metaItems.push(["Rating", `<strong>${esc(extras.certification)}</strong>`]);
      if (extras.language) metaItems.push(["Language", `<strong>${esc(extras.language)}</strong>`]);
      if (extras.release_date) metaItems.push(["Release Date", `<strong>${esc(extras.release_date)}</strong>`]);
      if (extras.country) metaItems.push(["Country", `<strong>${esc(extras.country)}</strong>`]);
      if (extras.budget > 0) metaItems.push(["Budget", `<strong>${esc(fmtMoney(extras.budget))}</strong>`]);
      if (extras.revenue > 0) metaItems.push(["Revenue", `<strong>${esc(fmtMoney(extras.revenue))}</strong>`]);

      const card = document.createElement("div");
      card.id = "fxDetailGlassCard";
      card.className = "fx-detail-glass-card";
      card.innerHTML = `
        <div class="fx-detail-meta-grid">
          ${metaItems.map(([k, v]) => `<div class="fx-meta-item"><span>${esc(k)}</span>${v}</div>`).join("")}
        </div>
        ${(extras.directors && extras.directors.length) ? `
          <div class="fx-directors-strip">
            ${extras.directors.map((d) => `
              <div class="fx-person-chip">
                ${d.photo ? `<img src="${esc(d.photo)}" alt="${esc(d.name)}" referrerpolicy="no-referrer">` : ""}
                <div><strong>${esc(d.name)}</strong><small>${esc(d.role || "Director")}</small></div>
              </div>
            `).join("")}
          </div>
        ` : ""}
        ${(extras.tags && extras.tags.length) ? `
          <div class="fx-detail-tags">
            ${extras.tags.map((t) => `<span class="fx-tag">${esc(t)}</span>`).join("")}
          </div>
        ` : ""}
        ${extras.collection ? `
          <div class="fx-franchise-bar">
            <div><small>Franchise</small><strong>${esc(extras.collection.name)}</strong></div>
            <button type="button" id="fxExploreFranchise">Explore &rarr;</button>
          </div>
        ` : ""}
      `;
      actionsRow.insertAdjacentElement("afterend", card);

      const fBtn = card.querySelector("#fxExploreFranchise");
      if (fBtn && extras.collection) {
        fBtn.addEventListener("click", () => {
          if (typeof window.closeDetails === "function") window.closeDetails();
          const q = extras.collection.name.replace(/\s+Collection$/i, "").trim();
          triggerTitleSearch(q);
        });
      }
    }

    // 4. Optional Auto-Play Muted Background Trailer
    const trailerHost = document.getElementById("dpAmbientTrailerHost");
    if (trailerHost) {
      trailerHost.innerHTML = "";
      if (prefs.autoTrailer && extras.trailer_key) {
        trailerHost.innerHTML = `<iframe src="https://www.youtube.com/embed/${encodeURIComponent(extras.trailer_key)}?autoplay=1&mute=1&controls=0&loop=1&playlist=${encodeURIComponent(extras.trailer_key)}&modestbranding=1" style="width:100%;height:100%;border:0;opacity:0.42;pointer-events:none;" allow="autoplay; encrypted-media"></iframe>`;
      }
    }
  }

  /* ---- 8. Sidebar Shorts Link + Floating Shorts Pill ---- */
  function injectShortsEntry() {
    if (!document.getElementById("fxFabShorts")) {
      const fab = document.createElement("button");
      fab.id = "fxFabShorts";
      fab.type = "button";
      fab.className = "fx-fab-shorts";
      fab.innerHTML = `<i class="fas fa-play"></i> Shorts`;
      fab.addEventListener("click", openShortsOverlay);
      document.body.appendChild(fab);
    }

    const sidebarNav = document.querySelector(".desktop-sidebar .sidebar-nav");
    if (sidebarNav && !sidebarNav.querySelector("[data-fx-sidebar-shorts]")) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "sidebar-link";
      btn.setAttribute("data-fx-sidebar-shorts", "1");
      btn.innerHTML = `<i class="fas fa-clapperboard" aria-hidden="true"></i><span>Shorts</span>`;
      btn.addEventListener("click", openShortsOverlay);
      sidebarNav.appendChild(btn);
    }
  }

  function boot() {
    applyPrefsToBody(loadPrefs());
    initSnow();
    injectHomeWelcome();
    injectDiscoveryHub();
    injectShortsEntry();
    watchDetailModal();
  }

  window.FlimfyPremium = {
    openShorts: openShortsOverlay,
    openPrefs: openPrefsOverlay,
    openProvider: openProviderOverlay,
  };

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => setTimeout(boot, 120));
  } else {
    setTimeout(boot, 120);
  }
})();
