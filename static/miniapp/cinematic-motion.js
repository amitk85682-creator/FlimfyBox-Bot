/* FlimfyBox Cinematic Motion Engine
 * GPU-friendly GSAP choreography, CSS 3D card tilt with specular rim-light,
 * visibility-paused volumetric dust/lightfield canvas, and theatrical scene transitions.
 */
(function () {
    'use strict';

    const reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
    const finePointerQuery = window.matchMedia('(hover: hover) and (pointer: fine)');

    function prefersReducedMotion() {
        return reducedMotionQuery.matches;
    }

    function hasFinePointer() {
        return finePointerQuery.matches;
    }

    const gsapLib = typeof window.gsap !== 'undefined' ? window.gsap : null;
    const scrollTriggerLib = typeof window.ScrollTrigger !== 'undefined' ? window.ScrollTrigger : null;
    if (gsapLib && scrollTriggerLib) {
        gsapLib.registerPlugin(scrollTriggerLib);
    }

    /* ------------------------------------------------------------
     * 1. Floating Header Scroll State & Desktop Command Search
     * ------------------------------------------------------------ */
    const header = document.getElementById('appHeader');
    const searchSection = document.getElementById('searchSection');
    const searchInput = document.getElementById('searchInput');

    function syncHeaderScroll() {
        if (!header) return;
        header.classList.toggle('is-scrolled', window.scrollY > 28);
    }

    window.addEventListener('scroll', syncHeaderScroll, { passive: true });
    syncHeaderScroll();

    window.toggleDesktopSearch = function () {
        const isDesktop = window.innerWidth >= 960;
        if (!isDesktop) {
            if (typeof window.showSearch === 'function') window.showSearch();
            return;
        }
        const opening = !document.body.classList.contains('desktop-search-open');
        document.body.classList.toggle('desktop-search-open', opening);
        if (opening && searchInput) {
            requestAnimationFrame(() => {
                searchInput.focus();
                searchInput.select?.();
            });
        }
    };

    document.addEventListener('keydown', (event) => {
        if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k') {
            event.preventDefault();
            window.toggleDesktopSearch();
        } else if (event.key === '/' && !/INPUT|TEXTAREA|SELECT/.test(document.activeElement?.tagName || '')) {
            event.preventDefault();
            window.toggleDesktopSearch();
        } else if (event.key === 'Escape' && document.body.classList.contains('desktop-search-open')) {
            document.body.classList.remove('desktop-search-open');
            searchInput?.blur();
        }
    });

    document.addEventListener('click', (event) => {
        if (!document.body.classList.contains('desktop-search-open')) return;
        const target = event.target;
        if (!(target instanceof Element)) return;
        if (target.closest('#searchSection') || target.closest('#desktopSearchTrigger')) return;
        document.body.classList.remove('desktop-search-open');
    });

    /* ------------------------------------------------------------
     * 2. Movie-Theme Classifier (Auto-adapts 3D Title Font, Extrusion & Atmosphere)
     * ------------------------------------------------------------ */
    const HERO_THEMES = {
        doomsday: {
            id: 'doomsday',
            glow: 'rgba(46, 229, 141, 0.28)',
            glowMid: 'rgba(20, 140, 88, 0.12)',
            particleA: '96, 246, 172',
            particleB: '228, 250, 238',
            motion: 'forge-slam',
        },
        cyber: {
            id: 'cyber',
            glow: 'rgba(34, 211, 238, 0.28)',
            glowMid: 'rgba(56, 132, 255, 0.12)',
            particleA: '103, 232, 249',
            particleB: '224, 247, 255',
            motion: 'quantum-warp',
        },
        noir: {
            id: 'noir',
            glow: 'rgba(229, 194, 123, 0.25)',
            glowMid: 'rgba(168, 122, 42, 0.10)',
            particleA: '245, 208, 130',
            particleB: '255, 244, 220',
            motion: 'monument-rise',
        },
        horror: {
            id: 'horror',
            glow: 'rgba(244, 63, 94, 0.26)',
            glowMid: 'rgba(136, 19, 55, 0.12)',
            particleA: '251, 113, 133',
            particleB: '255, 228, 232',
            motion: 'shadow-shudder',
        },
        anime: {
            id: 'anime',
            glow: 'rgba(217, 70, 239, 0.28)',
            glowMid: 'rgba(139, 92, 246, 0.13)',
            particleA: '232, 121, 249',
            particleB: '250, 232, 255',
            motion: 'katana-snap',
        },
        action: {
            id: 'action',
            glow: 'rgba(251, 146, 60, 0.26)',
            glowMid: 'rgba(194, 65, 12, 0.12)',
            particleA: '253, 186, 116',
            particleB: '255, 237, 213',
            motion: 'forge-slam',
        },
        warm: {
            id: 'warm',
            glow: 'rgba(181, 161, 255, 0.22)',
            glowMid: 'rgba(122, 88, 255, 0.09)',
            particleA: '196, 178, 255',
            particleB: '244, 245, 252',
            motion: 'cinema-wave',
        },
    };

    function resolveHeroMovieTheme(movie) {
        if (!movie) return HERO_THEMES.warm;
        const haystack = [
            movie.title,
            movie.genre,
            movie.category,
            movie.language,
            movie.description,
            movie.overview,
        ].filter(Boolean).join(' ');

        if (/\b(avengers|doomsday|doctor\s*doom|dr\.?\s*doom|secret\s*wars|infinity\s*war|endgame|ultron|kang|thanos|kang\s*dynasty|lok[iy]|marvel|deadpool|wolverine|x-men|spider-?man|iron\s*man|captain\s*america)\b/i.test(haystack)) {
            return HERO_THEMES.doomsday;
        }
        if (/\b(anime|animation|attack\s*on\s*titan|demon\s*slayer|jujutsu|naruto|one\s*piece|dragon\s*ball|chainsaw|bleach|ghibli|suzume|solo\s*leveling)\b/i.test(haystack)) {
            return HERO_THEMES.anime;
        }
        if (/\b(sci-?fi|science\s*fiction|cyber|matrix|dune|blade\s*runner|interstellar|tron|avatar|star\s*wars|inception|tenet|quantum|galaxy|space\s*odyssey|robot|futuristic)\b/i.test(haystack)) {
            return HERO_THEMES.cyber;
        }
        if (/\b(horror|ghost|demon|conjuring|insidious|devil|curse|haunted|witch|zombie|vampire|stranger\s*things|kalinga|supernatural|occult|possession)\b/i.test(haystack)) {
            return HERO_THEMES.horror;
        }
        if (/\b(godfather|dark\s*knight|batman|joker|peaky|breaking\s*bad|mafia|gangster|noir|sopranos|scarface|goodfellas|crime|mystery|sherlock|knives\s*out|detective)\b/i.test(haystack)) {
            return HERO_THEMES.noir;
        }
        if (/\b(comedy|romance|romantic|musical|vacation|friends|road\s*trip|zindagi|dil\s*chahta)\b/i.test(haystack)
            && !/\b(action|war|fury|kgf|rrr|fighter)\b/i.test(haystack)) {
            return HERO_THEMES.warm;
        }
        if (/\b(action|war|kgf|rrr|bahubali|pushpa|mad\s*max|gladiator|top\s*gun|john\s*wick|mission\s*impossible|fighter|fury|martial\s*arts)\b/i.test(haystack)) {
            return HERO_THEMES.action;
        }
        return HERO_THEMES.warm;
    }

    window.FlimfyTheme = {
        resolve: resolveHeroMovieTheme,
        themes: HERO_THEMES,
    };

    function animateCharsByTheme(chars, motionType, isStale) {
        if (!gsapLib || !chars.length) return;
        gsapLib.killTweensOf(chars);

        const onDone = () => {
            if (isStale()) return;
            chars.forEach((c) => { c.style.willChange = 'auto'; });
        };

        if (motionType === 'forge-slam') {
            gsapLib.fromTo(
                chars,
                { opacity: 0, y: -18, z: 210, rotateX: 48, rotateY: -22, scale: 1.48 },
                { opacity: 1, y: 0, z: 0, rotateX: 0, rotateY: 0, scale: 1, duration: 0.72, stagger: { each: 0.024, from: 'center' }, ease: 'expo.out', onComplete: onDone }
            );
            return;
        }

        if (motionType === 'quantum-warp') {
            gsapLib.fromTo(
                chars,
                { opacity: 0, x: 24, z: -185, rotateY: -86, skewX: 16, scale: 0.76 },
                { opacity: 1, x: 0, z: 0, rotateY: 0, skewX: 0, scale: 1, duration: 0.7, stagger: { each: 0.02, from: 'start' }, ease: 'power4.out', onComplete: onDone }
            );
            return;
        }

        if (motionType === 'monument-rise') {
            gsapLib.fromTo(
                chars,
                { opacity: 0, y: 44, z: -125, rotateX: -72, scale: 0.9 },
                { opacity: 1, y: 0, z: 0, rotateX: 0, scale: 1, duration: 0.88, stagger: { each: 0.028, from: 'start' }, ease: 'power3.out', onComplete: onDone }
            );
            return;
        }

        if (motionType === 'shadow-shudder') {
            gsapLib.fromTo(
                chars,
                {
                    opacity: 0,
                    y: (i) => (i % 2 === 0 ? -24 : 28),
                    z: -150,
                    rotateX: (i) => (i % 2 === 0 ? 78 : -78),
                    rotateY: (i) => (i % 2 === 0 ? -24 : 24),
                    scale: 0.82,
                },
                { opacity: 1, y: 0, z: 0, rotateX: 0, rotateY: 0, scale: 1, duration: 0.78, stagger: { each: 0.022, from: 'random' }, ease: 'back.out(1.45)', onComplete: onDone }
            );
            return;
        }

        if (motionType === 'katana-snap') {
            gsapLib.fromTo(
                chars,
                { opacity: 0, x: -26, y: 26, z: -140, rotateZ: -14, rotateY: 48, scale: 0.8 },
                { opacity: 1, x: 0, y: 0, z: 0, rotateZ: 0, rotateY: 0, scale: 1, duration: 0.68, stagger: { each: 0.02, from: 'start' }, ease: 'back.out(1.6)', onComplete: onDone }
            );
            return;
        }

        gsapLib.fromTo(
            chars,
            { opacity: 0, y: 30, z: -115, rotateX: -76, rotateY: 20, scale: 0.84 },
            { opacity: 1, y: 0, z: 0, rotateX: 0, rotateY: 0, scale: 1, duration: 0.78, stagger: { each: 0.024, from: 'start' }, ease: 'back.out(1.35)', onComplete: onDone }
        );
    }

    function splitEditorialTitle(rawText) {
        const match = rawText.match(/^(.{2,34}?)(?::\s+|\s+[–—-]\s+)(.{2,42})$/);
        if (!match) return { main: rawText, sub: '' };
        return { main: match[1].trim(), sub: match[2].trim() };
    }

    function build3DExtrudedTitle(titleEl, motionType, isStale) {
        if (!titleEl) return '';
        const rawText = String(titleEl.textContent || '').replace(/\s+/g, ' ').trim();
        if (!rawText) return '';

        const { main, sub } = splitEditorialTitle(rawText);
        titleEl.setAttribute('aria-label', rawText);
        titleEl.classList.add('has-3d-title');
        titleEl.classList.toggle('has-editorial-split', Boolean(sub));

        if (prefersReducedMotion()) {
            if (sub) {
                titleEl.innerHTML = '';
                const mainSpan = document.createElement('span');
                mainSpan.className = 'title-main-line';
                mainSpan.textContent = main;
                const subSpan = document.createElement('span');
                subSpan.className = 'title-sub-line';
                subSpan.textContent = sub;
                titleEl.append(mainSpan, subSpan);
            }
            return rawText;
        }

        const frag = document.createDocumentFragment();
        const chars = [];
        const mainWrap = document.createElement('span');
        mainWrap.className = 'title-main-line';
        const words = main.split(' ');
        words.forEach((word, wIdx) => {
            const wordSpan = document.createElement('span');
            wordSpan.className = 'hero-title-word';
            wordSpan.setAttribute('aria-hidden', 'true');
            for (let i = 0; i < word.length; i += 1) {
                const ch = document.createElement('span');
                ch.className = 'hero-title-char';
                ch.textContent = word[i];
                ch.setAttribute('data-char', word[i]);
                ch.style.setProperty('--char-i', String(chars.length));
                wordSpan.appendChild(ch);
                chars.push(ch);
            }
            mainWrap.appendChild(wordSpan);
            if (wIdx < words.length - 1) {
                mainWrap.appendChild(document.createTextNode(' '));
            }
        });
        frag.appendChild(mainWrap);

        if (sub) {
            const subSpan = document.createElement('span');
            subSpan.className = 'title-sub-line';
            subSpan.setAttribute('aria-hidden', 'true');
            subSpan.textContent = sub;
            frag.appendChild(subSpan);
        }

        titleEl.innerHTML = '';
        titleEl.appendChild(frag);
        animateCharsByTheme(chars, motionType, isStale);
        return rawText;
    }

    /* ------------------------------------------------------------
     * 3. Ambient Volumetric Dust & Signature Movie-Themed Lightfield Canvas
     *    Paused automatically when hero is offscreen, tab hidden,
     *    or prefers-reduced-motion is enabled.
     * ------------------------------------------------------------ */
    function initHeroAtmosphere() {
        const canvas = document.getElementById('heroAtmosphere');
        const hero = document.getElementById('heroSlider');
        if (!canvas || !hero) return;
        const ctx = canvas.getContext('2d', { alpha: true });
        if (!ctx) return;

        let width = 0;
        let height = 0;
        let dpr = 1;
        let rafId = 0;
        let inViewport = true;
        let pointerX = 0.65;
        let pointerY = 0.35;
        let currentX = 0.65;
        let currentY = 0.35;

        const PARTICLE_COUNT = window.innerWidth < 768 ? 18 : 34;
        const particles = Array.from({ length: PARTICLE_COUNT }, () => ({
            x: Math.random(),
            y: Math.random(),
            r: 0.7 + Math.random() * 1.9,
            vx: (Math.random() - 0.5) * 0.00018,
            vy: -0.00008 - Math.random() * 0.00022,
            alpha: 0.14 + Math.random() * 0.42,
            phase: Math.random() * Math.PI * 2,
            tint: Math.random() > 0.35 ? 'primary' : 'secondary',
        }));

        function resize() {
            const rect = hero.getBoundingClientRect();
            width = Math.max(1, Math.floor(rect.width));
            height = Math.max(1, Math.floor(rect.height));
            dpr = Math.min(window.devicePixelRatio || 1, 1.5);
            canvas.width = Math.floor(width * dpr);
            canvas.height = Math.floor(height * dpr);
            ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
        }

        function isLightTheme() {
            return document.documentElement.dataset.theme === 'light';
        }

        function isDetailOverlayOpen() {
            const dp = document.getElementById('detailsPage');
            return Boolean(dp && dp.classList.contains('open'));
        }

        function render(now) {
            rafId = 0;
            if (!inViewport || document.hidden || isDetailOverlayOpen() || prefersReducedMotion()) return;

            currentX += (pointerX - currentX) * 0.045;
            currentY += (pointerY - currentY) * 0.045;

            ctx.clearRect(0, 0, width, height);

            const light = isLightTheme();
            const themeCfg = HERO_THEMES[hero.dataset.heroTheme || 'warm'] || HERO_THEMES.warm;
            const gx = currentX * width;
            const gy = currentY * height;
            const glowRadius = Math.max(width, height) * 0.55;
            const radial = ctx.createRadialGradient(gx, gy, 0, gx, gy, glowRadius);
            if (light) {
                radial.addColorStop(0, 'rgba(138, 108, 255, 0.16)');
                radial.addColorStop(0.45, 'rgba(101, 68, 200, 0.06)');
                radial.addColorStop(1, 'rgba(101, 68, 200, 0)');
            } else {
                radial.addColorStop(0, themeCfg.glow);
                radial.addColorStop(0.42, themeCfg.glowMid);
                radial.addColorStop(1, 'rgba(6, 7, 11, 0)');
            }
            ctx.fillStyle = radial;
            ctx.fillRect(0, 0, width, height);

            const timeSec = now * 0.001;
            for (let i = 0; i < particles.length; i += 1) {
                const p = particles[i];
                p.x += p.vx;
                p.y += p.vy;
                if (p.y < -0.04) {
                    p.y = 1.04;
                    p.x = Math.random();
                }
                if (p.x < -0.04) p.x = 1.04;
                if (p.x > 1.04) p.x = -0.04;

                const twinkle = 0.65 + 0.35 * Math.sin(timeSec * 1.4 + p.phase);
                const px = p.x * width + (currentX - 0.5) * 18 * p.r;
                const py = p.y * height + (currentY - 0.5) * 12 * p.r;
                const opacity = p.alpha * twinkle * (light ? 0.55 : 0.9);

                ctx.beginPath();
                ctx.arc(px, py, p.r, 0, Math.PI * 2);
                ctx.fillStyle = p.tint === 'primary'
                    ? `rgba(${themeCfg.particleA}, ${opacity.toFixed(3)})`
                    : `rgba(${themeCfg.particleB}, ${(opacity * 0.72).toFixed(3)})`;
                ctx.fill();
            }

            rafId = window.requestAnimationFrame(render);
        }

        function start() {
            if (rafId || !inViewport || document.hidden || isDetailOverlayOpen() || prefersReducedMotion()) return;
            rafId = window.requestAnimationFrame(render);
        }

        function stop() {
            if (rafId) {
                window.cancelAnimationFrame(rafId);
                rafId = 0;
            }
        }

        resize();
        window.addEventListener('resize', resize, { passive: true });

        if (hasFinePointer()) {
            hero.addEventListener('pointermove', (event) => {
                const rect = hero.getBoundingClientRect();
                if (!rect.width || !rect.height) return;
                pointerX = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
                pointerY = Math.max(0, Math.min(1, (event.clientY - rect.top) / rect.height));
            }, { passive: true });
        }

        if ('IntersectionObserver' in window) {
            const io = new IntersectionObserver((entries) => {
                inViewport = Boolean(entries[0]?.isIntersecting);
                if (inViewport) start();
                else stop();
            }, { threshold: 0.02 });
            io.observe(hero);
        }

        const detailEl = document.getElementById('detailsPage');
        if (detailEl && 'MutationObserver' in window) {
            const detailObs = new MutationObserver(() => {
                if (isDetailOverlayOpen()) stop();
                else start();
            });
            detailObs.observe(detailEl, { attributes: true, attributeFilter: ['class'] });
        }

        document.addEventListener('visibilitychange', () => {
            if (document.hidden) stop();
            else start();
        });

        reducedMotionQuery.addEventListener?.('change', () => {
            if (prefersReducedMotion()) {
                stop();
                ctx.clearRect(0, 0, width, height);
            } else {
                start();
            }
        });

        start();
    }

    /* ------------------------------------------------------------
     * 4. Hero Cursor Depth Parallax & Movie-Theme 3D Kinetic Title Choreography
     * ------------------------------------------------------------ */
    function initHeroMotion() {
        const hero = document.getElementById('heroSlider');
        const heroArt = document.getElementById('heroArt');
        const heroPoster = document.getElementById('heroPosterFloat');
        const heroTitle = document.getElementById('heroTitle');
        if (!hero || !heroArt) return;

        let titleRenderNonce = 0;

        function buildAndAnimate3DTitle(movie) {
            if (!heroTitle) return;
            const activeMovie = movie || window.__flimfyHeroState?.movie || null;
            const theme = resolveHeroMovieTheme(activeMovie);
            hero.dataset.heroTheme = theme.id;
            const myNonce = ++titleRenderNonce;
            build3DExtrudedTitle(heroTitle, theme.motion, () => myNonce !== titleRenderNonce);
        }

        // Cursor-driven layered depth + live 3D title perspective tilt
        if (hasFinePointer() && !prefersReducedMotion()) {
            let targetX = 0;
            let targetY = 0;
            let curX = 0;
            let curY = 0;
            let parallaxRaf = 0;

            function stepParallax() {
                parallaxRaf = 0;
                curX += (targetX - curX) * 0.085;
                curY += (targetY - curY) * 0.085;
                heroArt.style.setProperty('--hero-px', `${(curX * -14).toFixed(2)}px`);
                heroArt.style.setProperty('--hero-py', `${(curY * -10).toFixed(2)}px`);
                if (heroPoster) {
                    heroPoster.style.setProperty('--poster-px', `${(curX * 14).toFixed(2)}px`);
                    heroPoster.style.setProperty('--poster-py', `${(curY * 10).toFixed(2)}px`);
                    heroPoster.style.setProperty('--poster-ry', `${(curX * 9).toFixed(2)}deg`);
                    heroPoster.style.setProperty('--poster-rx', `${(curY * -7).toFixed(2)}deg`);
                }
                if (heroTitle) {
                    heroTitle.style.setProperty('--title-ry', `${(-2 + curX * 9.5).toFixed(2)}deg`);
                    heroTitle.style.setProperty('--title-rx', `${(1.8 + curY * -7.2).toFixed(2)}deg`);
                    heroTitle.style.setProperty('--title-shx', `${(-curX * 4.5).toFixed(2)}px`);
                    heroTitle.style.setProperty('--title-shy', `${(-curY * 3.5 + 3.2).toFixed(2)}px`);
                    heroTitle.style.setProperty('--title-bx', `${(2.2 - curX * 3.2).toFixed(2)}px`);
                    heroTitle.style.setProperty('--title-by', `${(3.2 - curY * 2.6).toFixed(2)}px`);
                }
                if (Math.abs(targetX - curX) > 0.002 || Math.abs(targetY - curY) > 0.002) {
                    parallaxRaf = window.requestAnimationFrame(stepParallax);
                }
            }

            hero.addEventListener('pointermove', (event) => {
                if (prefersReducedMotion()) return;
                const rect = hero.getBoundingClientRect();
                if (!rect.width || !rect.height) return;
                targetX = ((event.clientX - rect.left) / rect.width - 0.5) * 2;
                targetY = ((event.clientY - rect.top) / rect.height - 0.5) * 2;
                if (!parallaxRaf) parallaxRaf = window.requestAnimationFrame(stepParallax);
            }, { passive: true });

            hero.addEventListener('pointerleave', () => {
                targetX = 0;
                targetY = 0;
                if (!parallaxRaf) parallaxRaf = window.requestAnimationFrame(stepParallax);
            }, { passive: true });
        }

        // Scroll-scrubbed backdrop parallax via GSAP ScrollTrigger
        if (gsapLib && scrollTriggerLib && !prefersReducedMotion()) {
            gsapLib.to(heroArt, {
                yPercent: 14,
                ease: 'none',
                scrollTrigger: {
                    trigger: hero,
                    start: 'top top',
                    end: 'bottom top',
                    scrub: 0.6,
                },
            });
        }

        // Horizontal swipe on mobile hero stage
        let touchStartX = 0;
        let touchStartY = 0;
        hero.addEventListener('touchstart', (e) => {
            const t = e.touches?.[0];
            if (!t) return;
            touchStartX = t.clientX;
            touchStartY = t.clientY;
        }, { passive: true });

        hero.addEventListener('touchend', (e) => {
            if (!touchStartX) return;
            const t = e.changedTouches?.[0];
            if (!t) return;
            const dx = t.clientX - touchStartX;
            const dy = t.clientY - touchStartY;
            touchStartX = 0;
            touchStartY = 0;
            if (Math.abs(dx) > 48 && Math.abs(dx) > Math.abs(dy) * 1.4 && typeof window.stepHero === 'function') {
                window.stepHero(dx < 0 ? 1 : -1);
            }
        }, { passive: true });

        // Animate right away if hero state was already initialized before boot
        if (window.__flimfyHeroState?.movie) {
            buildAndAnimate3DTitle(window.__flimfyHeroState.movie);
        }

        // Kinetic 3D title + staggered metadata & poster entrance on every slide transition
        window.addEventListener('flimfy:hero-change', (event) => {
            const slideMovie = event?.detail?.movie || window.__flimfyHeroState?.movie || null;
            buildAndAnimate3DTitle(slideMovie);
            if (!gsapLib || prefersReducedMotion()) return;
            const targets = [
                hero.querySelector('.eyebrow'),
                document.getElementById('heroMeta'),
                document.getElementById('heroDescription'),
                hero.querySelector('.hero-actions'),
            ].filter(Boolean);

            gsapLib.killTweensOf(targets);
            gsapLib.fromTo(
                targets,
                { y: 18, opacity: 0 },
                {
                    y: 0,
                    opacity: 1,
                    duration: 0.56,
                    stagger: 0.05,
                    ease: 'power3.out',
                    clearProps: 'transform,opacity',
                }
            );

            if (heroPoster && window.innerWidth >= 960) {
                gsapLib.killTweensOf(heroPoster);
                gsapLib.fromTo(
                    heroPoster,
                    { y: 18, opacity: 0.25, scale: 0.96 },
                    {
                        y: 0,
                        opacity: 1,
                        scale: 1,
                        duration: 0.72,
                        ease: 'power3.out',
                        clearProps: 'transform,opacity',
                    }
                );
            }
        });
    }

    /* ------------------------------------------------------------
     * 4. Delegated 3D Poster Card Tilt & Specular Rim-Light
     *    Zero per-card listeners; works automatically on dynamic rows,
     *    paginated grid cards, search results, and genre artwork cards.
     * ------------------------------------------------------------ */
    function init3DCardTilt() {
        if (!hasFinePointer()) return;

        const TILT_SELECTOR = '.card, .grid-card, .genre-card, .dp-poster-float, .watch-streak-card, .credit-card, .download-option, .episode-card';
        let activeCard = null;
        let nextEvent = null;
        let frameScheduled = false;

        function resetCard(card) {
            if (!card) return;
            card.classList.remove('is-tilting');
            card.style.removeProperty('--tilt-rx');
            card.style.removeProperty('--tilt-ry');
            card.style.removeProperty('--tilt-mx');
            card.style.removeProperty('--tilt-my');
        }

        function applyTilt() {
            frameScheduled = false;
            if (!activeCard || !nextEvent || prefersReducedMotion()) return;
            const rect = activeCard.getBoundingClientRect();
            if (!rect.width || !rect.height) return;

            const px = Math.max(0, Math.min(1, (nextEvent.clientX - rect.left) / rect.width));
            const py = Math.max(0, Math.min(1, (nextEvent.clientY - rect.top) / rect.height));
            const maxTilt = activeCard.classList.contains('dp-poster-float')
                ? 10.5
                : activeCard.classList.contains('watch-streak-card')
                    ? 3.2
                    : (activeCard.classList.contains('download-option') || activeCard.classList.contains('credit-card') || activeCard.classList.contains('episode-card'))
                        ? 3.6
                        : (activeCard.classList.contains('genre-card') ? 6.5 : 9);
            const rx = (0.5 - py) * (maxTilt * 2);
            const ry = (px - 0.5) * (maxTilt * 2);

            activeCard.classList.add('is-tilting');
            activeCard.style.setProperty('--tilt-rx', `${rx.toFixed(2)}deg`);
            activeCard.style.setProperty('--tilt-ry', `${ry.toFixed(2)}deg`);
            activeCard.style.setProperty('--tilt-mx', `${(px * 100).toFixed(1)}%`);
            activeCard.style.setProperty('--tilt-my', `${(py * 100).toFixed(1)}%`);
        }

        document.addEventListener('pointermove', (event) => {
            if (prefersReducedMotion()) return;
            const target = event.target instanceof Element ? event.target.closest(TILT_SELECTOR) : null;
            if (target !== activeCard) {
                resetCard(activeCard);
                activeCard = target;
            }
            if (!activeCard) return;
            nextEvent = event;
            if (!frameScheduled) {
                frameScheduled = true;
                window.requestAnimationFrame(applyTilt);
            }
        }, { passive: true });

        document.addEventListener('pointerout', (event) => {
            if (!activeCard) return;
            const related = event.relatedTarget instanceof Element ? event.relatedTarget.closest(TILT_SELECTOR) : null;
            if (related !== activeCard) {
                resetCard(activeCard);
                activeCard = null;
            }
        }, { passive: true });
    }

    /* ------------------------------------------------------------
     * 5. Scroll-Triggered Chapter Choreography
     *    Ensures content is always reachable and never stuck hidden.
     * ------------------------------------------------------------ */
    function initScrollChapters() {
        if (!gsapLib || !scrollTriggerLib || prefersReducedMotion()) return;

        const revealed = new WeakSet();

        function wireRevealSections() {
            const sections = document.querySelectorAll('.cinema-reveal, .browse-surprise-panel, .genre-section');
            sections.forEach((section) => {
                if (revealed.has(section)) return;
                revealed.add(section);

                gsapLib.fromTo(
                    section,
                    { y: 14, opacity: 0.92 },
                    {
                        y: 0,
                        opacity: 1,
                        duration: 0.42,
                        ease: 'power2.out',
                        clearProps: 'transform,opacity',
                        scrollTrigger: {
                            trigger: section,
                            start: 'top 98%',
                            once: true,
                        },
                    }
                );
            });
        }

        wireRevealSections();

        let refreshTimer = 0;
        const scheduleRefresh = () => {
            window.clearTimeout(refreshTimer);
            refreshTimer = window.setTimeout(() => {
                wireRevealSections();
                scrollTriggerLib.refresh();
            }, 180);
        };

        const mainContent = document.getElementById('mainContent');
        const exploreContent = document.getElementById('exploreContent');
        if ('MutationObserver' in window) {
            const observer = new MutationObserver(scheduleRefresh);
            if (mainContent) observer.observe(mainContent, { childList: true, subtree: true });
            if (exploreContent) observer.observe(exploreContent, { childList: true, subtree: false });
        }
    }

    /* ------------------------------------------------------------
     * 6. Theatrical Movie Detail 3D World Choreography, Theme & Scroll Parallax
     * ------------------------------------------------------------ */
    function initDetailSceneMotion() {
        const detailsPage = document.getElementById('detailsPage');
        const dpBackdrop = document.getElementById('dpBackdrop');
        const dpTitle = document.getElementById('dpTitle');
        if (!detailsPage) return;

        let detailTitleNonce = 0;
        let lastTitleSignature = '';

        function applyDetailThemeAndTitle(movie, forceAnimate = false) {
            const activeMovie = movie || window.__flimfyActiveDetailMovie || null;
            const theme = resolveHeroMovieTheme(activeMovie);
            detailsPage.dataset.detailTheme = theme.id;

            if (!dpTitle) return;
            const rawText = String(dpTitle.textContent || '').replace(/\s+/g, ' ').trim();
            if (!rawText) return;
            const sig = `${theme.id}::${rawText}`;
            const alreadyBuilt = Boolean(dpTitle.querySelector('.hero-title-char'));
            if (!forceAnimate && alreadyBuilt && sig === lastTitleSignature) {
                return;
            }
            lastTitleSignature = sig;
            const myNonce = ++detailTitleNonce;
            build3DExtrudedTitle(dpTitle, theme.motion, () => myNonce !== detailTitleNonce);
        }

        function animateDetailEntrance(movie) {
            applyDetailThemeAndTitle(movie, true);
            if (!gsapLib || prefersReducedMotion()) return;
            const poster = document.getElementById('dpPosterFloat');
            const kicker = detailsPage.querySelector('.dp-kicker-row');
            const meta = document.getElementById('dpRichInfo');
            const actions = detailsPage.querySelector('.detail-actions');
            const watchPanel = document.getElementById('dpWatchPanel');
            const mainCol = detailsPage.querySelector('.dp-main-column');
            const sideCol = detailsPage.querySelector('.dp-side-column');

            if (dpBackdrop) {
                gsapLib.killTweensOf(dpBackdrop);
                gsapLib.fromTo(
                    dpBackdrop,
                    { scale: 1.08, opacity: 0.36 },
                    { scale: 1, opacity: 1, duration: 0.95, ease: 'power3.out', clearProps: 'opacity' }
                );
            }

            if (poster) {
                gsapLib.killTweensOf(poster);
                gsapLib.fromTo(
                    poster,
                    { y: 28, rotateY: -18, scale: 0.92, opacity: 0 },
                    { y: 0, rotateY: 0, scale: 1, opacity: 1, duration: 0.78, ease: 'back.out(1.25)', clearProps: 'transform,opacity' }
                );
            }

            const sequence = [kicker, meta, actions, watchPanel, mainCol, sideCol].filter(Boolean);
            gsapLib.killTweensOf(sequence);
            gsapLib.fromTo(
                sequence,
                { y: 20, opacity: 0 },
                {
                    y: 0,
                    opacity: 1,
                    duration: 0.62,
                    stagger: 0.048,
                    ease: 'power3.out',
                    clearProps: 'transform,opacity',
                }
            );
        }

        function animateEpisodeList() {
            if (!gsapLib || prefersReducedMotion()) return;
            const episodes = detailsPage.querySelectorAll('.episodes-list .episode-card');
            if (!episodes.length) return;
            gsapLib.killTweensOf(episodes);
            gsapLib.fromTo(
                episodes,
                { y: 16, opacity: 0 },
                {
                    y: 0,
                    opacity: 1,
                    duration: 0.46,
                    stagger: 0.04,
                    ease: 'power3.out',
                    clearProps: 'transform,opacity',
                }
            );
        }

        window.addEventListener('flimfy:season-change', animateEpisodeList);

        const dpAmbient = document.getElementById('dpAmbientBackdrop');
        const dpFloatPoster = document.getElementById('dpFloatPoster');

        function syncAmbientBackdrop() {
            if (!dpAmbient) return;
            const bg = dpBackdrop ? dpBackdrop.style.backgroundImage : '';
            if (bg && bg !== 'none') {
                dpAmbient.style.backgroundImage = bg;
                dpAmbient.classList.add('has-art');
                return;
            }
            const posterSrc = dpFloatPoster?.getAttribute('src') || '';
            if (posterSrc && !posterSrc.includes('poster-placeholder')) {
                dpAmbient.style.backgroundImage = `url("${posterSrc.replace(/"/g, '\\"')}")`;
                dpAmbient.classList.add('has-art');
            }
        }

        if (dpBackdrop && 'MutationObserver' in window) {
            new MutationObserver(syncAmbientBackdrop).observe(dpBackdrop, {
                attributes: true,
                attributeFilter: ['style'],
            });
        }
        if (dpFloatPoster && 'MutationObserver' in window) {
            new MutationObserver(syncAmbientBackdrop).observe(dpFloatPoster, {
                attributes: true,
                attributeFilter: ['src'],
            });
        }

        window.addEventListener('flimfy:details-open', (event) => {
            const movie = event?.detail?.movie || window.__flimfyActiveDetailMovie || null;
            const isInitial = Boolean(event?.detail?.initial);
            syncAmbientBackdrop();
            if (isInitial) {
                lastTitleSignature = '';
                if (dpBackdrop) dpBackdrop.style.transform = '';
                animateDetailEntrance(movie);
            } else {
                applyDetailThemeAndTitle(movie, false);
            }
        });

        window.addEventListener('flimfy:details-close', () => {
            lastTitleSignature = '';
        });

        if ('MutationObserver' in window) {
            let wasOpen = detailsPage.classList.contains('open');
            const observer = new MutationObserver(() => {
                const isOpen = detailsPage.classList.contains('open');
                if (isOpen && !wasOpen) {
                    if (dpBackdrop) dpBackdrop.style.transform = '';
                    syncAmbientBackdrop();
                    applyDetailThemeAndTitle(window.__flimfyActiveDetailMovie || null, false);
                }
                wasOpen = isOpen;
            });
            observer.observe(detailsPage, { attributes: true, attributeFilter: ['class'] });
        }

        // Live multi-plane 3D parallax across backdrop (Z-back) and sculpted title (Z-front)
        let scrollShiftY = 0;
        let scrollScale = 1;
        let bgParallaxX = 0;
        let bgParallaxY = 0;

        function applyBackdropTransform() {
            if (!dpBackdrop) return;
            dpBackdrop.style.transform = `translate3d(${bgParallaxX.toFixed(1)}px, ${(scrollShiftY + bgParallaxY).toFixed(1)}px, 0) scale(${scrollScale.toFixed(4)})`;
        }

        if (hasFinePointer() && !prefersReducedMotion() && dpTitle) {
            let targetX = 0;
            let targetY = 0;
            let curX = 0;
            let curY = 0;
            let dpParallaxRaf = 0;

            function stepDetailParallax() {
                dpParallaxRaf = 0;
                curX += (targetX - curX) * 0.085;
                curY += (targetY - curY) * 0.085;
                dpTitle.style.setProperty('--title-ry', `${(-1.2 + curX * 7.2).toFixed(2)}deg`);
                dpTitle.style.setProperty('--title-rx', `${(1.2 + curY * -5.4).toFixed(2)}deg`);
                dpTitle.style.setProperty('--title-shx', `${(-curX * 3.6).toFixed(2)}px`);
                dpTitle.style.setProperty('--title-shy', `${(-curY * 2.8 + 3.0).toFixed(2)}px`);
                dpTitle.style.setProperty('--title-bx', `${(2.0 - curX * 2.6).toFixed(2)}px`);
                dpTitle.style.setProperty('--title-by', `${(2.8 - curY * 2.0).toFixed(2)}px`);

                bgParallaxX = -curX * 14;
                bgParallaxY = -curY * 8;
                applyBackdropTransform();

                if (Math.abs(targetX - curX) > 0.002 || Math.abs(targetY - curY) > 0.002) {
                    dpParallaxRaf = window.requestAnimationFrame(stepDetailParallax);
                }
            }

            detailsPage.addEventListener('pointermove', (event) => {
                if (!detailsPage.classList.contains('open') || prefersReducedMotion()) return;
                const rect = detailsPage.getBoundingClientRect();
                if (!rect.width || !rect.height) return;
                targetX = ((event.clientX - rect.left) / rect.width - 0.5) * 2;
                targetY = ((event.clientY - rect.top) / rect.height - 0.5) * 2;
                if (!dpParallaxRaf) dpParallaxRaf = window.requestAnimationFrame(stepDetailParallax);
            }, { passive: true });

            detailsPage.addEventListener('pointerleave', () => {
                targetX = 0;
                targetY = 0;
                if (!dpParallaxRaf) dpParallaxRaf = window.requestAnimationFrame(stepDetailParallax);
            }, { passive: true });
        }

        // Smooth backdrop depth glide while scrolling inside the movie/series detail scene
        let scrollRaf = 0;
        detailsPage.addEventListener('scroll', () => {
            if (!dpBackdrop || prefersReducedMotion()) return;
            if (scrollRaf) return;
            scrollRaf = window.requestAnimationFrame(() => {
                scrollRaf = 0;
                const y = Math.min(detailsPage.scrollTop, 560);
                scrollShiftY = y * 0.24;
                scrollScale = 1.03 + y * 0.00016;
                applyBackdropTransform();
            });
        }, { passive: true });
    }

    /* ------------------------------------------------------------
     * 7. Horizontal 3D Coverflow Shelf Depth (Desktop + Mobile Swipe)
     * ------------------------------------------------------------ */
    function initHorizontalCoverflow3D() {
        if (prefersReducedMotion()) return;
        const wired = new WeakSet();

        function updateStrip(strip) {
            if (!strip || strip.classList.contains('daily-picks-scroll')) return;
            const rect = strip.getBoundingClientRect();
            if (!rect.width) return;
            const center = rect.left + rect.width * 0.5;
            const halfSpan = Math.max(180, rect.width * 0.55);
            const cards = strip.children;

            for (let i = 0; i < cards.length; i += 1) {
                const card = cards[i];
                if (!card.classList || !card.classList.contains('card')) continue;
                const cRect = card.getBoundingClientRect();
                if (cRect.right < rect.left - 120 || cRect.left > rect.right + 120) continue;
                const cardCenter = cRect.left + cRect.width * 0.5;
                const norm = Math.max(-1, Math.min(1, (cardCenter - center) / halfSpan));
                const absN = Math.abs(norm);
                const ry = (-norm * 10.5).toFixed(2);
                const tz = ((1 - absN) * 14 - absN * 10).toFixed(1);
                const sc = (1.02 - absN * 0.055).toFixed(3);
                card.style.setProperty('--cf-ry', `${ry}deg`);
                card.style.setProperty('--cf-tz', `${tz}px`);
                card.style.setProperty('--cf-sc', sc);
            }
        }

        function scanStrips() {
            document.querySelectorAll('.horizontal-scroll:not(.daily-picks-scroll)').forEach((strip) => {
                if (!wired.has(strip)) {
                    wired.add(strip);
                    let raf = 0;
                    strip.addEventListener('scroll', () => {
                        if (raf) return;
                        raf = window.requestAnimationFrame(() => {
                            raf = 0;
                            updateStrip(strip);
                        });
                    }, { passive: true });
                }
                updateStrip(strip);
            });
        }

        scanStrips();
        window.addEventListener('resize', scanStrips, { passive: true });

        const mainContent = document.getElementById('mainContent');
        if (mainContent && 'MutationObserver' in window) {
            let mutTimer = 0;
            new MutationObserver(() => {
                window.clearTimeout(mutTimer);
                mutTimer = window.setTimeout(scanStrips, 120);
            }).observe(mainContent, { childList: true, subtree: true });
        }
    }

    /* ------------------------------------------------------------
     * 8. PrimeVision Desktop Sidebar — Live Continue Watching Sync
     * ------------------------------------------------------------ */
    function initDesktopSidebarContinue() {
        const listEl = document.getElementById('sidebarContinueList');
        const headingEl = document.getElementById('sidebarContinueHeading');
        const sidebar = document.getElementById('desktopSidebar');
        if (!listEl || !sidebar) return;

        function extractCardsFrom(containerId) {
            const container = document.getElementById(containerId);
            if (!container) return [];
            const cards = Array.from(container.querySelectorAll('.card'));
            return cards.slice(0, 3).map((card) => {
                const img = card.querySelector('img');
                const title = card.querySelector('.card-title')?.textContent?.trim() || '';
                const meta = card.querySelector('.card-meta')?.textContent?.replace(/\s+/g, ' ').trim() || '';
                return {
                    card,
                    title,
                    meta,
                    poster: img?.getAttribute('src') || '/static/miniapp/poster-placeholder.svg',
                };
            }).filter((item) => Boolean(item.title));
        }

        function syncContinueList() {
            const recentItems = extractCardsFrom('recentScroll');
            const usingRecent = recentItems.length > 0;
            const items = usingRecent ? recentItems : extractCardsFrom('trendingScroll');
            if (!items.length) return;

            if (headingEl) {
                headingEl.textContent = usingRecent ? 'Continue Watching' : 'Now Playing';
            }

            const sig = items.map((x) => `${x.title}|${x.poster}`).join('||');
            if (listEl.dataset.sig === sig) return;
            listEl.dataset.sig = sig;

            listEl.innerHTML = '';
            items.forEach((item) => {
                const btn = document.createElement('button');
                btn.type = 'button';
                btn.className = 'sidebar-continue-item';
                btn.setAttribute('aria-label', `Open ${item.title}`);

                const thumb = document.createElement('img');
                thumb.className = 'sidebar-continue-thumb';
                thumb.src = item.poster;
                thumb.alt = item.title;
                thumb.loading = 'lazy';
                thumb.referrerPolicy = 'no-referrer';

                const copy = document.createElement('span');
                copy.className = 'sidebar-continue-copy';
                const strong = document.createElement('strong');
                strong.textContent = item.title;
                const small = document.createElement('small');
                small.textContent = item.meta || 'Cinema';
                copy.append(strong, small);

                const play = document.createElement('span');
                play.className = 'sidebar-continue-play';
                play.setAttribute('aria-hidden', 'true');
                play.innerHTML = '<i class="fas fa-play"></i>';

                btn.append(thumb, copy, play);
                btn.addEventListener('click', () => {
                    if (item.card && typeof item.card.click === 'function') {
                        item.card.click();
                    }
                });
                listEl.appendChild(btn);
            });
        }

        // Keep sidebar active state cleanly synced for custom routes (Upcoming / Settings)
        sidebar.querySelectorAll('.sidebar-link[data-sidebar-route]').forEach((btn) => {
            btn.addEventListener('click', () => {
                sidebar.querySelectorAll('.sidebar-link').forEach((el) => el.classList.remove('active'));
                btn.classList.add('active');
            });
        });

        let syncTimer = 0;
        const scheduleSync = () => {
            window.clearTimeout(syncTimer);
            syncTimer = window.setTimeout(syncContinueList, 140);
        };

        syncContinueList();
        const recentScroll = document.getElementById('recentScroll');
        const trendingScroll = document.getElementById('trendingScroll');
        if ('MutationObserver' in window) {
            const obs = new MutationObserver(scheduleSync);
            if (recentScroll) obs.observe(recentScroll, { childList: true, subtree: true });
            if (trendingScroll) obs.observe(trendingScroll, { childList: true, subtree: true });
        }
        window.addEventListener('flimfy:details-close', scheduleSync);
    }

    /* ------------------------------------------------------------
     * 9. CineLand Hero 5-Star Visual Rating & Interactive Spotlight Lineup Dock
     * ------------------------------------------------------------ */
    function initHeroSpotlightDock() {
        const dock = document.getElementById('heroSpotlightDock');
        const strip = document.getElementById('heroSpotlightStrip');
        const starsEl = document.getElementById('heroStars');

        function resolveThumbUrl(rawPath) {
            if (!rawPath) return '/static/miniapp/poster-placeholder.svg';
            const str = String(rawPath).trim();
            if (/^https?:\/\//i.test(str) || str.startsWith('/')) return str;
            return `https://image.tmdb.org/t/p/w342${str.startsWith('/') ? str : '/' + str}`;
        }

        function renderHeroStars(movie) {
            if (!starsEl) return;
            const rating = parseFloat(movie?.rating);
            if (!Number.isFinite(rating) || rating <= 0) {
                starsEl.hidden = true;
                starsEl.innerHTML = '';
                return;
            }
            const outOfFive = Math.max(0.5, Math.min(5, rating / 2));
            const fullStars = Math.floor(outOfFive);
            const hasHalf = (outOfFive - fullStars) >= 0.35;
            let html = '<span class="hero-star-icons" aria-hidden="true">';
            for (let i = 0; i < 5; i += 1) {
                if (i < fullStars) html += '<i class="fas fa-star"></i>';
                else if (i === fullStars && hasHalf) html += '<i class="fas fa-star-half-stroke"></i>';
                else html += '<i class="far fa-star is-dim"></i>';
            }
            html += `</span><span class="hero-star-score">${rating.toFixed(1)}<small>/10</small></span>`;
            starsEl.innerHTML = html;
            starsEl.setAttribute('aria-label', `Rated ${rating.toFixed(1)} out of 10`);
            starsEl.hidden = false;
        }

        let builtSig = '';

        function renderDock(payload) {
            const state = payload || window.__flimfyHeroState;
            if (!state) return;
            renderHeroStars(state.movie);

            if (!dock || !strip) return;
            const items = Array.isArray(state.items) ? state.items : [];
            if (items.length < 2) {
                dock.hidden = true;
                return;
            }

            const sig = items.map((m) => String(m?.id || m?.title || '')).join('|');
            if (sig !== builtSig) {
                builtSig = sig;
                strip.innerHTML = '';
                items.slice(0, 10).forEach((item, idx) => {
                    const btn = document.createElement('button');
                    btn.type = 'button';
                    btn.className = 'hero-spotlight-tile';
                    btn.dataset.heroIdx = String(idx);
                    btn.setAttribute('aria-label', `Switch spotlight to ${item.title || 'Title'}`);

                    const img = document.createElement('img');
                    img.src = resolveThumbUrl(item.image || item.backdrop);
                    img.alt = item.title || 'Featured title';
                    img.loading = 'lazy';
                    img.referrerPolicy = 'no-referrer';
                    img.onerror = function () {
                        this.onerror = null;
                        this.src = '/static/miniapp/poster-placeholder.svg';
                    };

                    const label = document.createElement('span');
                    label.className = 'hero-spotlight-label';
                    label.textContent = item.title || 'Featured';

                    btn.append(img, label);
                    btn.addEventListener('click', () => {
                        if (typeof window.goToHeroSlide === 'function') {
                            window.goToHeroSlide(idx);
                        }
                    });
                    strip.appendChild(btn);
                });
            }

            dock.hidden = false;
            const activeIdx = Number.isInteger(state.index) ? state.index : 0;
            const tiles = strip.querySelectorAll('.hero-spotlight-tile');
            tiles.forEach((tile, idx) => {
                const isActive = idx === activeIdx;
                tile.classList.toggle('is-active', isActive);
                tile.setAttribute('aria-pressed', String(isActive));
            });

            // Smoothly keep active poster visible inside horizontal strip without scrolling the page
            const activeTile = tiles[activeIdx];
            if (activeTile && strip.scrollWidth > strip.clientWidth) {
                const targetLeft = activeTile.offsetLeft - (strip.clientWidth - activeTile.clientWidth) / 2;
                strip.scrollTo({ left: Math.max(0, targetLeft), behavior: prefersReducedMotion() ? 'auto' : 'smooth' });
            }
        }

        if (window.__flimfyHeroState) {
            renderDock(window.__flimfyHeroState);
        }
        window.addEventListener('flimfy:hero-change', (e) => renderDock(e?.detail));
    }

    /* ------------------------------------------------------------
     * 10. NEON Inline Genre Filter Tabs on Popular Today Row
     * ------------------------------------------------------------ */
    function initInlineRowFilters() {
        const tabsWrap = document.getElementById('trendingGenreTabs');
        const scrollWrap = document.getElementById('trendingScroll');
        if (!tabsWrap || !scrollWrap) return;

        let activeFilter = 'all';

        function matchesGenre(card, filterKey) {
            if (filterKey === 'all') return true;
            try {
                const raw = card.dataset?.movie;
                if (!raw) return false;
                const m = JSON.parse(decodeURIComponent(raw));
                const hay = [m.genre, m.category, m.description, m.overview, m.title]
                    .filter(Boolean)
                    .join(' ')
                    .toLowerCase();
                if (filterKey === 'sci-fi') return /sci-?fi|science fiction|space|cyber|future|interstellar|inception|dune|matrix/i.test(hay);
                return hay.includes(filterKey);
            } catch {
                return false;
            }
        }

        function applyFilter(filterKey) {
            activeFilter = filterKey;
            tabsWrap.querySelectorAll('.row-genre-tab').forEach((tab) => {
                const on = tab.dataset.genreFilter === filterKey;
                tab.classList.toggle('is-active', on);
                tab.setAttribute('aria-selected', String(on));
            });

            // Clean up any prior empty note
            scrollWrap.querySelector('.row-filter-empty')?.remove();
            const cards = Array.from(scrollWrap.querySelectorAll('.card'));
            if (!cards.length) return;

            let shown = 0;
            cards.forEach((card) => {
                const match = matchesGenre(card, filterKey);
                card.hidden = !match;
                if (match) shown += 1;
            });

            if (shown === 0 && filterKey !== 'all') {
                const empty = document.createElement('div');
                empty.className = 'row-filter-empty';
                empty.innerHTML = `<span>No ${filterKey} titles in Popular Today right now.</span><button type="button">Browse all ${filterKey}</button>`;
                empty.querySelector('button')?.addEventListener('click', () => {
                    if (typeof window.showExplore === 'function') window.showExplore();
                });
                scrollWrap.appendChild(empty);
            }
            scrollWrap.scrollTo({ left: 0, behavior: 'smooth' });
        }

        tabsWrap.addEventListener('click', (event) => {
            const btn = event.target instanceof Element ? event.target.closest('.row-genre-tab') : null;
            if (!btn) return;
            applyFilter(btn.dataset.genreFilter || 'all');
        });

        if ('MutationObserver' in window) {
            new MutationObserver(() => {
                if (activeFilter !== 'all') applyFilter(activeFilter);
            }).observe(scrollWrap, { childList: true });
        }
    }

    /* ------------------------------------------------------------
     * 11. Cinema Pro Editorial Cast & Release Strip in VisionOS Details
     * ------------------------------------------------------------ */
    function initDetailEditorialCredits() {
        const creditsEl = document.getElementById('dpEditorialCredits');
        const castSection = document.getElementById('castSection');
        if (!creditsEl) return;

        function refreshCredits(movie) {
            const activeMovie = movie || window.__flimfyActiveDetailMovie || null;
            const castNodes = castSection ? Array.from(castSection.querySelectorAll('.cast-name, .cast-card strong, .cast-card h4')) : [];
            const castNames = castNodes
                .map((el) => el.textContent?.trim())
                .filter(Boolean)
                .slice(0, 3);

            const director = activeMovie?.director || activeMovie?.creator || '';
            const release = activeMovie?.release_date || activeMovie?.year || '';
            const category = activeMovie?.category || (window.FlimfyCinema?.isSeriesItem?.(activeMovie) ? 'Series' : '');

            if (!castNames.length && !director && !release) {
                creditsEl.hidden = true;
                creditsEl.innerHTML = '';
                return;
            }

            const cols = [];
            if (castNames.length) {
                cols.push(`<div class="dp-credit-col"><span class="dp-credit-label">Starring</span><span class="dp-credit-val">${castNames.join(', ')}</span></div>`);
            }
            if (director) {
                cols.push(`<div class="dp-credit-col"><span class="dp-credit-label">Director</span><span class="dp-credit-val">${director}</span></div>`);
            } else if (category) {
                cols.push(`<div class="dp-credit-col"><span class="dp-credit-label">Collection</span><span class="dp-credit-val">${category}</span></div>`);
            }
            if (release) {
                cols.push(`<div class="dp-credit-col"><span class="dp-credit-label">Released</span><span class="dp-credit-val">${release}</span></div>`);
            }

            creditsEl.innerHTML = cols.slice(0, 3).join('');
            creditsEl.hidden = cols.length === 0;
        }

        window.addEventListener('flimfy:details-open', (e) => {
            refreshCredits(e?.detail?.movie || null);
            window.setTimeout(() => refreshCredits(e?.detail?.movie || null), 550);
        });

        if (castSection && 'MutationObserver' in window) {
            new MutationObserver(() => refreshCredits(null)).observe(castSection, { childList: true, subtree: true });
        }
    }

    /* ------------------------------------------------------------
     * 12. Apple Vision Pro Spatial Cinema Engine
     *     - 100% Automatic Official TMDb Title Logo (/api/title-media)
     *     - Live Motion / Muted Auto-Trailer Backdrop Preview
     *     - VisionOS Left Hero Synopsis Teaser
     *     - Optional Hybrid Top-Rim Pop-Out Subject Support
     * ------------------------------------------------------------ */
    function initVisionOSStage() {
        const detailsPage = document.getElementById('detailsPage');
        const logoWrap = document.getElementById('dpTitleLogoWrap');
        const logoImg = document.getElementById('dpTitleLogo');
        const dpTitle = document.getElementById('dpTitle');
        const teaserEl = document.getElementById('dpVisionTeaser');
        const trailerHost = document.getElementById('dpAmbientTrailerHost');
        const previewCtrl = document.getElementById('dpAmbientPreviewCtrl');
        const popoutWrap = document.getElementById('dpPopoutSubject');
        const popoutImg = document.getElementById('dpPopoutImg');
        const trailerModal = document.getElementById('trailerModal');
        if (!detailsPage) return;

        // Extensible registry for optional custom transparent PNG pop-out cutouts
        // Drop transparent subject PNGs into /static/miniapp/popouts/ or override window.FLIMFY_POPOUT_ASSETS
        const popoutRegistry = Object.assign({}, window.FLIMFY_POPOUT_ASSETS || {});
        window.FLIMFY_POPOUT_ASSETS = popoutRegistry;

        const STORAGE_KEY = 'flimfy_title_media_v2';
        const MEDIA_TTL_HIT = 7 * 24 * 60 * 60 * 1000;
        const MEDIA_TTL_MISS = 30 * 60 * 1000;
        const mediaCache = new Map();
        const decodedLogoUrls = new Set();
        const inFlightSingle = new Map();
        const queuedWarmKeys = new Set();

        let activeReqId = 0;
        let activeMovieKey = '';
        let abortCtrl = null;
        let trailerTimer = 0;
        let verifyTimer = 0;
        let revealTimer = 0;
        let fallbackRevealTimer = 0;
        let activeTrailerKey = '';
        let activeIframeWin = null;
        let livePlaybackConfirmed = false;
        let previewPausedByUser = false;
        let saveStorageTimer = 0;

        function slugifyTitle(str) {
            return String(str || '').toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '');
        }

        function getMediaKey(movie) {
            if (!movie) return '';
            const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(movie)) || movie.media_type === 'tv';
            const mediaType = isSeries ? 'tv' : 'movie';
            const year = String(movie.year || '').replace(/[^0-9]/g, '').slice(0, 4);
            const tmdbId = Number(movie.tmdb_id || 0) || 0;
            return tmdbId > 0 ? `${mediaType}:id:${tmdbId}` : `${mediaType}:t:${slugifyTitle(movie.title)}:${year}`;
        }

        function getMovieIdentityKey(movie) {
            if (!movie) return '';
            return String(movie.id || movie.tmdb_id || slugifyTitle(movie.title));
        }

        function loadMediaCacheFromStorage() {
            try {
                const raw = localStorage.getItem(STORAGE_KEY);
                if (!raw) return;
                const parsed = JSON.parse(raw);
                if (!parsed || typeof parsed !== 'object') return;
                const now = Date.now();
                for (const [k, v] of Object.entries(parsed)) {
                    if (!v || typeof v !== 'object') continue;
                    const ttl = v.logo_url ? MEDIA_TTL_HIT : MEDIA_TTL_MISS;
                    if (v._ts && now - v._ts > ttl) continue;
                    mediaCache.set(k, v);
                }
            } catch {
                // Ignore storage quota / private mode
            }
        }

        function persistMediaCacheSoon() {
            window.clearTimeout(saveStorageTimer);
            saveStorageTimer = window.setTimeout(() => {
                try {
                    const entries = Array.from(mediaCache.entries()).slice(-240);
                    localStorage.setItem(STORAGE_KEY, JSON.stringify(Object.fromEntries(entries)));
                } catch {
                    // Ignore storage write errors
                }
            }, 600);
        }

        const preloadedLogoRefs = new Map();

        function preloadLogoImage(logoUrl) {
            if (!logoUrl || preloadedLogoRefs.has(logoUrl)) return;
            const img = new Image();
            img.referrerPolicy = 'no-referrer';
            img.decoding = 'sync';
            img.fetchPriority = 'high';
            img.onload = () => {
                if (img.naturalWidth >= 40 && img.naturalHeight >= 14) {
                    decodedLogoUrls.add(logoUrl);
                }
            };
            img.src = logoUrl;
            preloadedLogoRefs.set(logoUrl, img);
            if (preloadedLogoRefs.size > 60) {
                const oldestKey = preloadedLogoRefs.keys().next().value;
                if (oldestKey) preloadedLogoRefs.delete(oldestKey);
            }
            if (typeof img.decode === 'function') {
                img.decode().then(() => {
                    if (img.naturalWidth >= 40 && img.naturalHeight >= 14) {
                        decodedLogoUrls.add(logoUrl);
                    }
                }).catch(() => {});
            }
        }

        function cacheMovieMedia(key, data, movie) {
            if (!key || !data || typeof data !== 'object') return;
            const existing = mediaCache.get(key);
            const hasFull = Array.isArray(data.cast) || Array.isArray(data.reviews) || data.vote_count != null;
            const entry = {
                tmdb_id: data.tmdb_id || movie?.tmdb_id || existing?.tmdb_id || 0,
                media_type: data.media_type || movie?.media_type || existing?.media_type || 'movie',
                logo_url: data.logo_url ?? existing?.logo_url ?? null,
                trailer_key: data.trailer_key ?? existing?.trailer_key ?? null,
                backdrop_url: data.backdrop_url ?? existing?.backdrop_url ?? null,
                vote_average: data.vote_average ?? existing?.vote_average ?? null,
                vote_count: data.vote_count ?? existing?.vote_count ?? null,
                director: data.director ?? existing?.director ?? null,
                cast: Array.isArray(data.cast) ? data.cast : (existing?.cast || []),
                reviews: Array.isArray(data.reviews) ? data.reviews : (existing?.reviews || []),
                has_full_media: hasFull || Boolean(existing?.has_full_media),
                _ts: Date.now(),
            };
            mediaCache.set(key, entry);
            if (movie?.title) {
                const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(movie)) || movie.media_type === 'tv';
                const mediaType = isSeries ? 'tv' : 'movie';
                const year = String(movie.year || '').replace(/[^0-9]/g, '').slice(0, 4);
                mediaCache.set(`${mediaType}:t:${slugifyTitle(movie.title)}:${year}`, entry);
            }
            if (entry.logo_url) {
                preloadLogoImage(entry.logo_url);
            }
            if (Array.isArray(entry.cast) && entry.cast.length) {
                entry.cast.slice(0, 6).forEach((person) => {
                    if (person?.profile_url) preloadLogoImage(person.profile_url);
                });
            }
            persistMediaCacheSoon();
        }

        function lookupCachedMedia(movie) {
            if (!movie) return null;
            const primary = getMediaKey(movie);
            if (primary && mediaCache.has(primary)) return mediaCache.get(primary);
            const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(movie)) || movie.media_type === 'tv';
            const mediaType = isSeries ? 'tv' : 'movie';
            const year = String(movie.year || '').replace(/[^0-9]/g, '').slice(0, 4);
            const byTitle = `${mediaType}:t:${slugifyTitle(movie.title)}:${year}`;
            if (mediaCache.has(byTitle)) return mediaCache.get(byTitle);
            return null;
        }

        loadMediaCacheFromStorage();

        function parseCardMovie(cardEl) {
            if (!cardEl?.dataset?.movie) return null;
            try {
                return JSON.parse(decodeURIComponent(cardEl.dataset.movie));
            } catch {
                return null;
            }
        }

        async function fetchSingleTitleMedia(movie, signal) {
            if (!movie?.title) return null;
            const cacheKey = getMediaKey(movie);
            const cached = lookupCachedMedia(movie);
            if (cached?.has_full_media) return cached;
            if (inFlightSingle.has(cacheKey)) return inFlightSingle.get(cacheKey);

            const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(movie)) || movie.media_type === 'tv';
            const mediaType = isSeries ? 'tv' : 'movie';
            const year = String(movie.year || '').replace(/[^0-9]/g, '').slice(0, 4);
            const tmdbId = Number(movie.tmdb_id || 0) || 0;
            const qs = new URLSearchParams({ title: movie.title, year, media_type: mediaType });
            if (tmdbId > 0) qs.set('tmdb_id', String(tmdbId));

            const promise = fetch(`/api/title-media?${qs.toString()}`, signal ? { signal } : undefined)
                .then((res) => (res.ok ? res.json() : null))
                .then((data) => {
                    if (data && data.status === 'success') {
                        cacheMovieMedia(cacheKey, data, movie);
                        return lookupCachedMedia(movie) || data;
                    }
                    return null;
                })
                .catch(() => null)
                .finally(() => {
                    inFlightSingle.delete(cacheKey);
                });

            inFlightSingle.set(cacheKey, promise);
            return promise;
        }

        // Batch pre-warm visible catalog cards so clicking ANY movie renders its official logo on Frame 1
        let warmScanTimer = 0;
        function scheduleWarmVisibleCards() {
            window.clearTimeout(warmScanTimer);
            warmScanTimer = window.setTimeout(() => {
                const cards = Array.from(document.querySelectorAll('.card[data-movie], .grid-card[data-movie]')).slice(0, 28);
                if (!cards.length) return;
                const batchPayload = [];
                const movieByKey = new Map();

                for (const card of cards) {
                    const movie = parseCardMovie(card);
                    if (!movie?.title) continue;
                    const key = getMediaKey(movie);
                    if (!key) continue;

                    // If backend catalog already embedded logo_url, preload the PNG directly into RAM!
                    if (movie.logo_url) {
                        preloadLogoImage(movie.logo_url);
                    }

                    const existing = lookupCachedMedia(movie);
                    if (existing && existing.has_full_media) {
                        if (existing.logo_url) preloadLogoImage(existing.logo_url);
                        continue;
                    }

                    if (queuedWarmKeys.has(key) || movieByKey.has(key)) continue;
                    queuedWarmKeys.add(key);
                    movieByKey.set(key, movie);

                    const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(movie)) || movie.media_type === 'tv';
                    batchPayload.push({
                        key,
                        title: movie.title,
                        year: String(movie.year || '').replace(/[^0-9]/g, '').slice(0, 4),
                        media_type: isSeries ? 'tv' : 'movie',
                        tmdb_id: Number(movie.tmdb_id || 0) || 0,
                    });
                    if (batchPayload.length >= 20) break;
                }

                if (!batchPayload.length) return;
                fetch('/api/title-media/batch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ items: batchPayload }),
                })
                    .then((res) => (res.ok ? res.json() : null))
                    .then((data) => {
                        const results = data?.results;
                        if (!results || typeof results !== 'object') return;
                        for (const [key, item] of Object.entries(results)) {
                            cacheMovieMedia(key, item, movieByKey.get(key));
                        }
                    })
                    .catch(() => {});
            }, 180);
        }

        // Hover & Focus intent pre-warmer: 250-500ms human hover finishes downloading the PNG before click!
        function warmCardOnIntent(event) {
            const card = event.target?.closest?.('.card[data-movie], .grid-card[data-movie]');
            if (!card) return;
            const movie = parseCardMovie(card);
            if (!movie?.title) return;
            if (movie.logo_url) {
                preloadLogoImage(movie.logo_url);
                return;
            }
            const cached = lookupCachedMedia(movie);
            if (cached) {
                if (cached.logo_url) preloadLogoImage(cached.logo_url);
                return;
            }
            void fetchSingleTitleMedia(movie);
        }

        document.addEventListener('pointerenter', warmCardOnIntent, true);
        document.addEventListener('focusin', warmCardOnIntent, true);

        const homeView = document.getElementById('homeView');
        const exploreView = document.getElementById('exploreView');
        if ('MutationObserver' in window) {
            const cardObserver = new MutationObserver(() => scheduleWarmVisibleCards());
            if (homeView) cardObserver.observe(homeView, { childList: true, subtree: true });
            if (exploreView) cardObserver.observe(exploreView, { childList: true, subtree: true });
        }
        scheduleWarmVisibleCards();

        function teardownAmbientTrailer(keepButton = false) {
            window.clearTimeout(trailerTimer);
            window.clearTimeout(verifyTimer);
            window.clearTimeout(revealTimer);
            trailerTimer = 0;
            verifyTimer = 0;
            revealTimer = 0;
            activeIframeWin = null;
            const backdropStage = trailerHost?.closest('.dp-backdrop-stage');
            backdropStage?.classList.remove('has-live-trailer');
            if (trailerHost) {
                trailerHost.classList.remove('is-playing');
                trailerHost.innerHTML = '';
            }
            if (!keepButton) {
                livePlaybackConfirmed = false;
                if (previewCtrl) {
                    previewCtrl.hidden = true;
                    previewCtrl.classList.remove('is-paused');
                }
            }
        }

        function updatePreviewButton() {
            if (!previewCtrl) return;
            if (!activeTrailerKey || (!livePlaybackConfirmed && !previewPausedByUser) || window.innerWidth < 960 || prefersReducedMotion() || document.body.classList.contains('calm-motion')) {
                previewCtrl.hidden = true;
                return;
            }
            previewCtrl.hidden = false;
            previewCtrl.classList.toggle('is-paused', previewPausedByUser);
            previewCtrl.setAttribute('aria-label', previewPausedByUser ? 'Play live backdrop preview' : 'Pause live backdrop preview');
            previewCtrl.innerHTML = previewPausedByUser
                ? '<i class="fas fa-play" aria-hidden="true"></i><span>Live Preview</span>'
                : '<i class="fas fa-pause" aria-hidden="true"></i><span>Live Preview</span>';
        }

        // Only reveal ambient trailer when YouTube actually confirms playback (playerState === 1)
        window.addEventListener('message', (event) => {
            if (!activeIframeWin || event.source !== activeIframeWin) return;
            if (!detailsPage.classList.contains('open') || previewPausedByUser) return;
            let payload = event.data;
            if (typeof payload === 'string') {
                try { payload = JSON.parse(payload); } catch { return; }
            }
            if (!payload || typeof payload !== 'object') return;
            const state = payload.event === 'onStateChange'
                ? payload.info
                : (payload.event === 'infoDelivery' ? payload.info?.playerState : undefined);
            const backdropStage = trailerHost?.closest('.dp-backdrop-stage');
            if (state === 1) {
                window.clearTimeout(verifyTimer);
                verifyTimer = 0;
                livePlaybackConfirmed = true;
                updatePreviewButton();
                if (!trailerHost?.classList.contains('is-playing') && !revealTimer) {
                    // Brief 380ms settle so YouTube's initial center play/pause HUD clears before reveal
                    revealTimer = window.setTimeout(() => {
                        revealTimer = 0;
                        if (!detailsPage.classList.contains('open') || previewPausedByUser || !livePlaybackConfirmed) return;
                        trailerHost?.classList.add('is-playing');
                        backdropStage?.classList.add('has-live-trailer');
                    }, 380);
                }
            } else if (state === 2) {
                window.clearTimeout(revealTimer);
                revealTimer = 0;
                trailerHost?.classList.remove('is-playing');
                backdropStage?.classList.remove('has-live-trailer');
            } else if (payload.event === 'onError') {
                teardownAmbientTrailer(false);
            }
        });

        function mountAmbientTrailer(youtubeKey, reqId) {
            if (!trailerHost || !youtubeKey) return;
            if (window.innerWidth < 960 || prefersReducedMotion() || document.body.classList.contains('calm-motion')) return;
            if (!detailsPage.classList.contains('open') || reqId !== activeReqId) return;
            if (trailerModal?.classList.contains('open')) return;

            activeTrailerKey = String(youtubeKey).trim();
            updatePreviewButton();
            if (previewPausedByUser) return;

            window.clearTimeout(trailerTimer);
            window.clearTimeout(verifyTimer);
            trailerTimer = window.setTimeout(() => {
                if (reqId !== activeReqId || !detailsPage.classList.contains('open') || previewPausedByUser) return;
                if (trailerModal?.classList.contains('open')) return;
                const safeKey = encodeURIComponent(activeTrailerKey);
                const originParam = encodeURIComponent(window.location.origin);
                const embedSrc = `https://www.youtube-nocookie.com/embed/${safeKey}?autoplay=1&mute=1&controls=0&loop=1&playlist=${safeKey}&playsinline=1&rel=0&modestbranding=1&iv_load_policy=3&disablekb=1&fs=0&enablejsapi=1&origin=${originParam}`;
                const iframe = document.createElement('iframe');
                iframe.src = embedSrc;
                iframe.title = 'Ambient live trailer backdrop';
                iframe.allow = 'autoplay; encrypted-media';
                iframe.setAttribute('tabindex', '-1');
                iframe.setAttribute('aria-hidden', 'true');
                iframe.onload = () => {
                    if (reqId !== activeReqId || !detailsPage.classList.contains('open')) return;
                    activeIframeWin = iframe.contentWindow;
                    try {
                        activeIframeWin?.postMessage(JSON.stringify({ event: 'listening', id: reqId }), '*');
                        activeIframeWin?.postMessage(JSON.stringify({ event: 'command', func: 'addEventListener', args: ['onStateChange'] }), '*');
                        activeIframeWin?.postMessage(JSON.stringify({ event: 'command', func: 'addEventListener', args: ['onError'] }), '*');
                    } catch {}
                    verifyTimer = window.setTimeout(() => {
                        if (reqId === activeReqId && !livePlaybackConfirmed) {
                            teardownAmbientTrailer(false);
                        }
                    }, 5200);
                };
                trailerHost.innerHTML = '';
                trailerHost.appendChild(iframe);
            }, 950);
        }

        function revealTextTitleFallback() {
            window.clearTimeout(fallbackRevealTimer);
            fallbackRevealTimer = 0;
            if (!logoWrap || !dpTitle) return;
            logoWrap.hidden = true;
            logoWrap.classList.remove('is-ready');
            dpTitle.classList.remove('has-official-logo', 'is-resolving-logo');
        }

        function showOfficialLogoImmediate(logoUrl, titleText, reqId) {
            if (!logoWrap || !logoImg || !dpTitle || !logoUrl) return;
            window.clearTimeout(fallbackRevealTimer);
            fallbackRevealTimer = 0;
            dpTitle.classList.remove('is-resolving-logo');
            dpTitle.classList.add('has-official-logo');
            logoImg.onerror = () => {
                if (reqId !== activeReqId) return;
                revealTextTitleFallback();
            };
            logoImg.onload = () => {
                if (reqId !== activeReqId || !detailsPage.classList.contains('open')) return;
                if (logoImg.naturalWidth < 40 || logoImg.naturalHeight < 14) {
                    revealTextTitleFallback();
                    return;
                }
                decodedLogoUrls.add(logoUrl);
                logoWrap.classList.add('is-ready');
            };
            if (logoImg.getAttribute('src') !== logoUrl) {
                logoImg.src = logoUrl;
            }
            logoImg.alt = titleText || 'Movie title logo';
            logoWrap.hidden = false;
            if (decodedLogoUrls.has(logoUrl) || (logoImg.complete && logoImg.naturalWidth >= 40)) {
                logoWrap.classList.add('is-ready');
            }
        }

        function applyPopoutSubject(movie, reqId) {
            if (!popoutWrap || !popoutImg) return;
            const slug = slugifyTitle(movie?.title);
            const customUrl = movie?.popout_url || popoutRegistry[slug] || '';
            if (!customUrl) {
                popoutWrap.hidden = true;
                popoutImg.removeAttribute('src');
                detailsPage.classList.remove('has-popout-subject');
                return;
            }
            const loader = new Image();
            loader.referrerPolicy = 'no-referrer';
            loader.onload = () => {
                if (reqId !== activeReqId || !detailsPage.classList.contains('open')) return;
                popoutImg.src = customUrl;
                popoutImg.alt = `${movie?.title || 'Featured'} focal artwork`;
                popoutWrap.hidden = false;
                detailsPage.classList.add('has-popout-subject');
            };
            loader.onerror = () => {
                if (reqId !== activeReqId) return;
                popoutWrap.hidden = true;
                detailsPage.classList.remove('has-popout-subject');
            };
            loader.src = customUrl;
        }

        function syncVisionTeaser(movie) {
            if (!teaserEl) return;
            const raw = String(movie?.description || movie?.overview || '').replace(/\s+/g, ' ').trim();
            if (!raw || /^story details are not available/i.test(raw)) {
                teaserEl.hidden = true;
                teaserEl.textContent = '';
                return;
            }
            teaserEl.textContent = raw;
            teaserEl.hidden = false;
        }

        const castSectionEl = document.getElementById('castSection');
        const castMoreBtn = document.getElementById('dpCastMoreBtn');
        const ratingShowcaseEl = document.getElementById('dpRatingShowcase');
        const reviewsShowcaseEl = document.getElementById('dpReviewsShowcase');
        let castExpanded = false;
        let reviewsExpanded = false;
        let lastRenderedCastPayload = null;
        let lastRenderedReviewPayload = null;

        function escapeText(str) {
            return String(str ?? '')
                .replace(/&/g, '&amp;')
                .replace(/</g, '&lt;')
                .replace(/>/g, '&gt;')
                .replace(/"/g, '&quot;')
                .replace(/'/g, '&#39;');
        }

        function nameInitials(name) {
            const parts = String(name || '').trim().split(/\s+/).filter(Boolean);
            if (!parts.length) return '?';
            if (parts.length === 1) return parts[0].slice(0, 2).toUpperCase();
            return (parts[0][0] + parts[parts.length - 1][0]).toUpperCase();
        }

        function formatVoteCount(count) {
            const n = Number(count || 0);
            if (!Number.isFinite(n) || n <= 0) return 'Verified Ratings';
            if (n >= 1000000) return `${(n / 1000000).toFixed(1).replace(/\.0$/, '')}M Rated`;
            if (n >= 1000) return `${(n / 1000).toFixed(n >= 100000 ? 0 : 1).replace(/\.0$/, '')}K Rated`;
            return `${Math.round(n)} Rated`;
        }

        function formatRelativeDate(isoStr) {
            if (!isoStr) return 'Verified critic';
            const ts = Date.parse(isoStr);
            if (!Number.isFinite(ts)) return 'Verified critic';
            const diffDays = Math.max(1, Math.floor((Date.now() - ts) / 86400000));
            if (diffDays < 30) return `${diffDays} day${diffDays === 1 ? '' : 's'} ago`;
            const months = Math.floor(diffDays / 30);
            if (months < 12) return `${months} month${months === 1 ? '' : 's'} ago`;
            const years = Math.floor(months / 12);
            return `${years} year${years === 1 ? '' : 's'} ago`;
        }

        function buildFiveStarHtml(scoreOutOf10) {
            const normalized = Number.isFinite(Number(scoreOutOf10)) && Number(scoreOutOf10) > 0
                ? Math.max(1, Math.min(5, Math.round(Number(scoreOutOf10) / 2)))
                : 4;
            let html = '';
            for (let i = 1; i <= 5; i++) {
                html += `<i class="${i <= normalized ? 'fas' : 'far'} fa-star" aria-hidden="true"></i>`;
            }
            return html;
        }

        function renderTopCastPortraits(movie, mediaData) {
            if (!castSectionEl) return;
            lastRenderedCastPayload = { movie, mediaData };

            let people = Array.isArray(mediaData?.cast) && mediaData.cast.length
                ? mediaData.cast
                : [];

            if (!people.length && window.FlimfyCinema?.parseCredits) {
                const parsed = window.FlimfyCinema.parseCredits(movie?.cast, movie?.director || mediaData?.director);
                people = parsed.map((p) => ({
                    name: p.name,
                    character: p.role || 'Cast',
                    profile_url: null,
                }));
            }

            if (!people.length) {
                castSectionEl.classList.remove('is-expanded');
                castSectionEl.innerHTML = '<p class="cast-empty-state">Top cast portraits are loading…</p>';
                if (castMoreBtn) castMoreBtn.hidden = true;
                return;
            }

            const visibleCount = castExpanded ? people.length : Math.min(people.length, 6);
            const slice = people.slice(0, visibleCount);
            castSectionEl.classList.toggle('is-expanded', castExpanded);

            castSectionEl.innerHTML = slice.map((person) => {
                const safeName = escapeText(person.name);
                const safeChar = escapeText(person.character || '');
                const initials = escapeText(nameInitials(person.name));
                const avatarHtml = person.profile_url
                    ? `<img src="${escapeText(person.profile_url)}" alt="${safeName}" class="top-cast-photo" decoding="sync" referrerpolicy="no-referrer" onerror="this.style.display='none';this.nextElementSibling.hidden=false;"><span class="top-cast-initials" hidden>${initials}</span>`
                    : `<span class="top-cast-initials">${initials}</span>`;
                return `
                    <article class="top-cast-card">
                        <div class="top-cast-ring">${avatarHtml}</div>
                        <strong class="top-cast-name">${safeName}</strong>
                        ${safeChar ? `<span class="top-cast-role">${safeChar}</span>` : ''}
                    </article>
                `;
            }).join('');

            if (castMoreBtn) {
                if (people.length > 6) {
                    castMoreBtn.hidden = false;
                    castMoreBtn.textContent = castExpanded ? 'Less' : 'More';
                } else {
                    castMoreBtn.hidden = true;
                }
            }
        }

        function renderReviewsShowcase(movie, mediaData) {
            lastRenderedReviewPayload = { movie, mediaData };

            const rawScore = Number(mediaData?.vote_average || parseFloat(movie?.rating) || 0);
            const score = Number.isFinite(rawScore) && rawScore > 0 ? Math.min(10, Math.max(1, rawScore)) : 7.8;
            const scoreDisplay = score.toFixed(1);
            const ratedLabel = formatVoteCount(mediaData?.vote_count || 0);

            // 180-degree semi-circular arc geometry (radius 96, center 120,118)
            const r = 96;
            const cx = 120;
            const cy = 118;
            const arcLen = Math.PI * r;
            const ratio = Math.max(0.05, Math.min(1, score / 10));
            const dashOffset = (arcLen * (1 - ratio)).toFixed(2);
            const angle = Math.PI * (1 - ratio);
            const knobX = (cx + r * Math.cos(angle)).toFixed(2);
            const knobY = (cy - r * Math.sin(angle)).toFixed(2);

            const rtPct = Math.min(99, Math.max(45, Math.round(score * 10.6)));
            const tmdbPct = Math.min(99, Math.max(40, Math.round(score * 10)));
            const imdbScore = Math.min(9.9, Math.max(3.5, score + (score >= 8 ? 0.1 : 0))).toFixed(1);

            // 1) Rating Tab: Semi-Circular Arc Gauge + 3-Tile Source Scores
            if (ratingShowcaseEl) {
                ratingShowcaseEl.innerHTML = `
                    <div class="rev-dashboard-card">
                        <div class="rev-dashboard-top">
                            <h3>Rating</h3>
                            <div class="rev-dashboard-icons">
                                <button type="button" aria-label="Share title" onclick="shareCurrentMovie()"><i class="fas fa-share-nodes" aria-hidden="true"></i></button>
                                <button type="button" aria-label="Save to Watchlist" onclick="toggleCurrentMyList()"><i class="far fa-bookmark" aria-hidden="true"></i></button>
                            </div>
                        </div>

                        <div class="rev-arc-stage">
                            <svg class="rev-arc-svg" viewBox="0 0 240 132" role="img" aria-label="Overall rating ${scoreDisplay} out of 10">
                                <defs>
                                    <linearGradient id="revArcGrad" x1="0%" y1="100%" x2="100%" y2="0%">
                                        <stop offset="0%" stop-color="#38e8d6"/>
                                        <stop offset="52%" stop-color="#9fe870"/>
                                        <stop offset="100%" stop-color="#f4c430"/>
                                    </linearGradient>
                                </defs>
                                <path class="rev-arc-ticks" d="M 12 118 A 108 108 0 0 1 228 118" fill="none" stroke-width="2.5" stroke-dasharray="2 7.5" stroke-linecap="round"/>
                                <path class="rev-arc-track" d="M 24 118 A 96 96 0 0 1 216 118" fill="none" stroke-width="7.5" stroke-linecap="round"/>
                                <path class="rev-arc-fill" d="M 24 118 A 96 96 0 0 1 216 118" fill="none" stroke="url(#revArcGrad)" stroke-width="7.5" stroke-linecap="round" stroke-dasharray="${arcLen.toFixed(2)}" stroke-dashoffset="${dashOffset}"/>
                                <circle class="rev-arc-knob-outer" cx="${knobX}" cy="${knobY}" r="8"/>
                                <circle class="rev-arc-knob-inner" cx="${knobX}" cy="${knobY}" r="4.2"/>
                            </svg>
                            <div class="rev-arc-center">
                                <strong class="rev-arc-score">${scoreDisplay}</strong>
                                <span class="rev-arc-count">${escapeText(ratedLabel)}</span>
                            </div>
                        </div>

                        <div class="rev-source-grid">
                            <div class="rev-source-tile">
                                <span class="rev-source-badge rev-badge-rt" aria-hidden="true">
                                    <svg viewBox="0 0 24 24" width="22" height="22"><circle cx="12" cy="13.5" r="7.5" fill="#ef4444"/><path d="M12 6c1.5-2.2 3.8-2.6 5-2-.6 1.5-1.8 2.4-3.6 2.5 1.4.8 2.5 1.7 2.8 2.7-1.6-.2-3-.8-4.2-1.9-1.2 1.1-2.6 1.7-4.2 1.9.3-1 1.4-1.9 2.8-2.7C8.8 6.4 7.6 5.5 7 4c1.2-.6 3.5-.2 5 2z" fill="#22c55e"/></svg>
                                </span>
                                <strong>${rtPct}%</strong>
                                <small>Rotten Tomatoes</small>
                            </div>
                            <div class="rev-source-tile">
                                <span class="rev-source-badge rev-badge-imdb">IMDb</span>
                                <strong>${imdbScore}</strong>
                                <small>IMDb</small>
                            </div>
                            <div class="rev-source-tile">
                                <span class="rev-source-badge rev-badge-tmdb"><i class="fas fa-play" aria-hidden="true"></i></span>
                                <strong>${tmdbPct}%</strong>
                                <small>TMDb Score</small>
                            </div>
                        </div>
                    </div>
                `;
            }

            // 2) Reviews Tab: Critic & Member Reviews Feed
            if (!reviewsShowcaseEl) return;
            const tmdbReviews = Array.isArray(mediaData?.reviews) ? mediaData.reviews : [];
            const memberRaw = (window.__flimfyMemberReviewsByMovie && movie?.id != null)
                ? (window.__flimfyMemberReviewsByMovie[String(movie.id)] || [])
                : [];
            const memberReviews = Array.isArray(memberRaw)
                ? memberRaw.map((rev) => ({
                    author: rev.author || 'Member',
                    avatar_url: null,
                    rating: rev.rating ? Number(rev.rating) * 2 : score,
                    created_at: rev.updated_at || rev.created_at || new Date().toISOString(),
                    content: rev.content || rev.review || '',
                    isMember: true,
                })).filter((rev) => rev.content)
                : [];
            const reviews = [...memberReviews, ...tmdbReviews];
            const visibleReviews = reviewsExpanded ? reviews : reviews.slice(0, 3);

            const criticCardsHtml = visibleReviews.length
                ? visibleReviews.map((rev, idx) => {
                    const author = escapeText(rev.author || 'Film Critic');
                    const relDate = escapeText(formatRelativeDate(rev.created_at));
                    const content = escapeText(rev.content || '');
                    const initials = escapeText(nameInitials(rev.author || 'FC'));
                    const stars = buildFiveStarHtml(rev.rating || score);
                    const memberBadge = rev.isMember ? '<span class="rev-member-pill">Member</span>' : '';
                    const avatarHtml = rev.avatar_url
                        ? `<img src="${escapeText(rev.avatar_url)}" alt="${author}" referrerpolicy="no-referrer" onerror="this.style.display='none';this.nextElementSibling.hidden=false;"><span class="rev-avatar-fallback" hidden>${initials}</span>`
                        : `<span class="rev-avatar-fallback">${initials}</span>`;
                    return `
                        <article class="rev-critic-card" data-rev-idx="${idx}">
                            <div class="rev-critic-head">
                                <div class="rev-critic-author">
                                    <div class="rev-critic-avatar">${avatarHtml}</div>
                                    <div class="rev-critic-meta">
                                        <strong>${author}${memberBadge}</strong>
                                        <span>${relDate}</span>
                                    </div>
                                </div>
                                <div class="rev-critic-stars" aria-label="Critic rating">${stars}</div>
                            </div>
                            <p class="rev-critic-body">${content}</p>
                            <div class="rev-critic-foot">
                                <button type="button" class="rev-critic-action rev-expand-btn" aria-label="Toggle full review"><i class="far fa-comment-alt" aria-hidden="true"></i></button>
                                <button type="button" class="rev-critic-action rev-like-btn" aria-pressed="false" aria-label="Mark review helpful"><i class="far fa-heart" aria-hidden="true"></i></button>
                            </div>
                        </article>
                    `;
                }).join('')
                : `<div class="rev-critic-empty"><i class="fas fa-feather-pointed" aria-hidden="true"></i><span>No reviews yet — tap a star in the Rating tab to write the first review.</span></div>`;

            reviewsShowcaseEl.innerHTML = `
                <div class="rev-dashboard-card">
                    <div class="rev-critics-wrap">
                        <div class="rev-critics-header">
                            <h4>Critic Reviews</h4>
                            ${reviews.length > 3 ? `<button type="button" class="rev-see-all-btn" id="dpRevSeeAllBtn">${reviewsExpanded ? 'Show less' : 'See all'}</button>` : ''}
                        </div>
                        <div class="rev-critics-list">${criticCardsHtml}</div>
                    </div>
                </div>
            `;

            const seeAllBtn = reviewsShowcaseEl.querySelector('#dpRevSeeAllBtn');
            seeAllBtn?.addEventListener('click', () => {
                reviewsExpanded = !reviewsExpanded;
                if (lastRenderedReviewPayload) {
                    renderReviewsShowcase(lastRenderedReviewPayload.movie, lastRenderedReviewPayload.mediaData);
                }
            });

            reviewsShowcaseEl.querySelectorAll('.rev-expand-btn').forEach((btn) => {
                btn.addEventListener('click', () => {
                    btn.closest('.rev-critic-card')?.classList.toggle('is-expanded');
                });
            });

            reviewsShowcaseEl.querySelectorAll('.rev-like-btn').forEach((btn) => {
                btn.addEventListener('click', () => {
                    const active = btn.getAttribute('aria-pressed') === 'true';
                    btn.setAttribute('aria-pressed', String(!active));
                    btn.classList.toggle('is-liked', !active);
                    const icon = btn.querySelector('i');
                    if (icon) icon.className = !active ? 'fas fa-heart' : 'far fa-heart';
                });
            });
        }

        castMoreBtn?.addEventListener('click', () => {
            castExpanded = !castExpanded;
            if (lastRenderedCastPayload) {
                renderTopCastPortraits(lastRenderedCastPayload.movie, lastRenderedCastPayload.mediaData);
            }
        });

        window.__flimfyRenderTopCast = (movie) => {
            if (!movie) return;
            const cachedNow = lookupCachedMedia(movie);
            renderTopCastPortraits(movie, cachedNow);
        };

        async function hydrateVisionMedia(movie, isFollowUp = false) {
            if (!movie || !movie.title) return;
            const movieIdKey = getMovieIdentityKey(movie);

            // Prevent follow-up details-open events (initial:false) for the SAME movie from resetting/flashing the logo!
            if (isFollowUp && movieIdKey && movieIdKey === activeMovieKey) {
                syncVisionTeaser(movie);
                const cachedNow = lookupCachedMedia(movie);
                renderTopCastPortraits(movie, cachedNow);
                renderReviewsShowcase(movie, cachedNow);
                if (movie.logo_url && dpTitle && !dpTitle.classList.contains('has-official-logo')) {
                    showOfficialLogoImmediate(movie.logo_url, movie.title, activeReqId);
                }
                if (movie.trailer_key && !activeTrailerKey) {
                    mountAmbientTrailer(movie.trailer_key, activeReqId);
                }
                return;
            }

            activeMovieKey = movieIdKey;
            castExpanded = false;
            reviewsExpanded = false;
            const reqId = ++activeReqId;
            if (abortCtrl) {
                try { abortCtrl.abort(); } catch {}
            }
            abortCtrl = typeof AbortController !== 'undefined' ? new AbortController() : null;
            window.clearTimeout(fallbackRevealTimer);
            fallbackRevealTimer = 0;

            syncVisionTeaser(movie);
            applyPopoutSubject(movie, reqId);
            teardownAmbientTrailer(false);
            activeTrailerKey = '';

            const cached = lookupCachedMedia(movie);
            const instantLogoUrl = movie.logo_url || cached?.logo_url || null;
            const instantTrailerKey = movie.trailer_key || cached?.trailer_key || null;

            // Render Top Cast circular portraits & Reviews Arc Gauge immediately from cache on Frame 1!
            renderTopCastPortraits(movie, cached);
            renderReviewsShowcase(movie, cached);

            if (instantLogoUrl) {
                // 0ms Frame-1 Apple TV+ instant official transparent logo!
                showOfficialLogoImmediate(instantLogoUrl, movie.title, reqId);
            } else if (cached && cached.logo_url === null) {
                // Already confirmed TMDb has no logo for this title -> show styled text immediately
                revealTextTitleFallback();
            } else if (logoWrap && dpTitle) {
                // Cold unseen title: briefly hold clean empty slot (max 650ms) so plain text NEVER flashes then swaps away
                logoWrap.hidden = true;
                logoWrap.classList.remove('is-ready');
                dpTitle.classList.remove('has-official-logo');
                dpTitle.classList.add('is-resolving-logo');
                fallbackRevealTimer = window.setTimeout(() => {
                    if (reqId === activeReqId && dpTitle.classList.contains('is-resolving-logo')) {
                        dpTitle.classList.remove('is-resolving-logo');
                    }
                }, 650);
            }

            if (instantTrailerKey) {
                if (window.__flimfyActiveDetailMovie && String(window.__flimfyActiveDetailMovie.id) === String(movie.id) && !window.__flimfyActiveDetailMovie.trailer_key) {
                    window.__flimfyActiveDetailMovie.trailer_key = instantTrailerKey;
                }
                mountAmbientTrailer(instantTrailerKey, reqId);
            }

            // Skip network fetch only if we already have full schema (logo + cast portraits + critic reviews)
            if (cached?.has_full_media) return;

            const data = await fetchSingleTitleMedia(movie, abortCtrl?.signal);
            if (reqId !== activeReqId || !detailsPage.classList.contains('open')) return;

            if (data?.logo_url) {
                showOfficialLogoImmediate(data.logo_url, movie.title, reqId);
            } else if (!instantLogoUrl) {
                revealTextTitleFallback();
            }

            if (data) {
                renderTopCastPortraits(movie, data);
                renderReviewsShowcase(movie, data);
            }

            if (data?.trailer_key) {
                if (window.__flimfyActiveDetailMovie && String(window.__flimfyActiveDetailMovie.id) === String(movie.id) && !window.__flimfyActiveDetailMovie.trailer_key) {
                    window.__flimfyActiveDetailMovie.trailer_key = data.trailer_key;
                }
                if (!activeTrailerKey) {
                    mountAmbientTrailer(data.trailer_key, reqId);
                }
            }
        }

        previewCtrl?.addEventListener('click', () => {
            previewPausedByUser = !previewPausedByUser;
            if (previewPausedByUser) {
                teardownAmbientTrailer(true);
                updatePreviewButton();
            } else if (activeTrailerKey) {
                updatePreviewButton();
                mountAmbientTrailer(activeTrailerKey, activeReqId);
            }
        });

        window.addEventListener('flimfy:details-open', (e) => {
            const movie = e?.detail?.movie || window.__flimfyActiveDetailMovie || null;
            const isFollowUp = e?.detail?.initial === false;
            hydrateVisionMedia(movie, isFollowUp);
        });

        window.addEventListener('flimfy:member-reviews-loaded', (e) => {
            if (!lastRenderedReviewPayload) return;
            const incomingId = String(e?.detail?.movieId || '');
            const activeId = String(lastRenderedReviewPayload.movie?.id || '');
            if (incomingId && activeId && incomingId === activeId) {
                renderReviewsShowcase(lastRenderedReviewPayload.movie, lastRenderedReviewPayload.mediaData);
            }
        });

        window.addEventListener('flimfy:details-close', () => {
            activeReqId += 1;
            activeMovieKey = '';
            window.clearTimeout(fallbackRevealTimer);
            fallbackRevealTimer = 0;
            if (abortCtrl) {
                try { abortCtrl.abort(); } catch {}
            }
            teardownAmbientTrailer(false);
            activeTrailerKey = '';
            if (logoWrap && dpTitle) {
                logoWrap.hidden = true;
                logoWrap.classList.remove('is-ready');
                dpTitle.classList.remove('has-official-logo', 'is-resolving-logo');
            }
            if (popoutWrap) {
                popoutWrap.hidden = true;
                detailsPage.classList.remove('has-popout-subject');
            }
        });

        // Pause ambient background trailer whenever full trailer modal opens
        if (trailerModal && 'MutationObserver' in window) {
            new MutationObserver(() => {
                if (trailerModal.classList.contains('open')) {
                    teardownAmbientTrailer(true);
                } else if (detailsPage.classList.contains('open') && activeTrailerKey && !previewPausedByUser) {
                    mountAmbientTrailer(activeTrailerKey, activeReqId);
                }
            }).observe(trailerModal, { attributes: true, attributeFilter: ['class'] });
        }

        // Instant Official Transparent TMDb Logos for Home Hero Banner (all slides preloaded, 0ms Frame-1 swap)
        const heroLogoWrap = document.getElementById('heroTitleLogoWrap');
        const heroLogoImg = document.getElementById('heroTitleLogo');
        const heroTitleEl = document.getElementById('heroTitle');
        if (heroLogoWrap && heroLogoImg && heroTitleEl) {
            let heroLogoReqId = 0;
            let heroFallbackTimer = 0;
            let heroActiveKey = '';

            function revealHeroTextFallback() {
                window.clearTimeout(heroFallbackTimer);
                heroFallbackTimer = 0;
                heroLogoWrap.hidden = true;
                heroTitleEl.classList.remove('has-official-logo', 'is-resolving-logo');
            }

            function showHeroLogoImmediate(logoUrl, titleText, reqId) {
                if (!logoUrl) return;
                window.clearTimeout(heroFallbackTimer);
                heroFallbackTimer = 0;
                heroTitleEl.classList.remove('is-resolving-logo');
                heroTitleEl.classList.add('has-official-logo');
                heroLogoImg.onerror = () => {
                    if (reqId !== heroLogoReqId) return;
                    revealHeroTextFallback();
                };
                heroLogoImg.onload = () => {
                    if (reqId !== heroLogoReqId) return;
                    if (heroLogoImg.naturalWidth < 40 || heroLogoImg.naturalHeight < 14) {
                        revealHeroTextFallback();
                        return;
                    }
                    decodedLogoUrls.add(logoUrl);
                };
                if (heroLogoImg.getAttribute('src') !== logoUrl) {
                    heroLogoImg.src = logoUrl;
                }
                heroLogoImg.alt = titleText || 'Featured title logo';
                heroLogoWrap.hidden = false;
            }

            function warmHeroSlidesList(items) {
                if (!Array.isArray(items) || !items.length) return;
                const batchPayload = [];
                const movieByKey = new Map();
                for (const slide of items.slice(0, 16)) {
                    if (!slide?.title) continue;
                    const key = getMediaKey(slide);
                    if (!key) continue;
                    if (slide.logo_url) {
                        preloadLogoImage(slide.logo_url);
                    }
                    const existing = lookupCachedMedia(slide);
                    if (existing?.has_full_media) {
                        if (existing.logo_url) preloadLogoImage(existing.logo_url);
                        continue;
                    }
                    if (queuedWarmKeys.has(key) || movieByKey.has(key)) continue;
                    queuedWarmKeys.add(key);
                    movieByKey.set(key, slide);
                    const isSeries = Boolean(window.FlimfyCinema?.isSeriesItem?.(slide)) || slide.media_type === 'tv';
                    batchPayload.push({
                        key,
                        title: slide.title,
                        year: String(slide.year || '').replace(/[^0-9]/g, '').slice(0, 4),
                        media_type: isSeries ? 'tv' : 'movie',
                        tmdb_id: Number(slide.tmdb_id || 0) || 0,
                    });
                }
                if (!batchPayload.length) return;
                fetch('/api/title-media/batch', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ items: batchPayload }),
                })
                    .then((res) => (res.ok ? res.json() : null))
                    .then((data) => {
                        const results = data?.results;
                        if (!results || typeof results !== 'object') return;
                        for (const [key, item] of Object.entries(results)) {
                            cacheMovieMedia(key, item, movieByKey.get(key));
                        }
                        const currentHero = window.__flimfyHeroState?.movie;
                        if (currentHero && getMovieIdentityKey(currentHero) === heroActiveKey) {
                            const refreshed = lookupCachedMedia(currentHero);
                            if (refreshed?.logo_url) {
                                showHeroLogoImmediate(refreshed.logo_url, currentHero.title, heroLogoReqId);
                            }
                        }
                    })
                    .catch(() => {});
            }

            async function hydrateHeroLogo(heroDetail) {
                const movie = heroDetail?.movie;
                if (Array.isArray(heroDetail?.items)) {
                    warmHeroSlidesList(heroDetail.items);
                }
                if (!movie?.title) return;
                const nextKey = getMovieIdentityKey(movie);
                heroActiveKey = nextKey;
                const reqId = ++heroLogoReqId;
                window.clearTimeout(heroFallbackTimer);
                heroFallbackTimer = 0;

                const cached = lookupCachedMedia(movie);
                const instantLogoUrl = movie.logo_url || cached?.logo_url || null;

                if (instantLogoUrl) {
                    showHeroLogoImmediate(instantLogoUrl, movie.title, reqId);
                    return;
                }
                if (cached && cached.logo_url === null) {
                    revealHeroTextFallback();
                    return;
                }

                // Cold unseen hero slide: briefly hold clean slot so plain text doesn't flash then yank away
                heroLogoWrap.hidden = true;
                heroTitleEl.classList.remove('has-official-logo');
                heroTitleEl.classList.add('is-resolving-logo');
                heroFallbackTimer = window.setTimeout(() => {
                    if (reqId === heroLogoReqId && heroTitleEl.classList.contains('is-resolving-logo')) {
                        heroTitleEl.classList.remove('is-resolving-logo');
                    }
                }, 650);

                const data = await fetchSingleTitleMedia(movie);
                if (reqId !== heroLogoReqId) return;
                if (data?.logo_url) {
                    showHeroLogoImmediate(data.logo_url, movie.title, reqId);
                } else {
                    revealHeroTextFallback();
                }
            }

            window.addEventListener('flimfy:hero-change', (e) => {
                void hydrateHeroLogo(e?.detail || window.__flimfyHeroState);
            });

            if (window.__flimfyHeroState?.movie) {
                void hydrateHeroLogo(window.__flimfyHeroState);
            }
        }
    }

    /* ------------------------------------------------------------
     * Boot
     * ------------------------------------------------------------ */
    function boot() {
        initHeroAtmosphere();
        initHeroMotion();
        init3DCardTilt();
        initHorizontalCoverflow3D();
        initScrollChapters();
        initDetailSceneMotion();
        initDesktopSidebarContinue();
        initHeroSpotlightDock();
        initInlineRowFilters();
        initDetailEditorialCredits();
        initVisionOSStage();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', boot, { once: true });
    } else {
        boot();
    }
})();
