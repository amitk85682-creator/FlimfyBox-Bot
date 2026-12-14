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

        function animateCharsByTheme(chars, motionType, nonce) {
            if (!gsapLib || !chars.length) return;
            gsapLib.killTweensOf(chars);

            const onDone = () => {
                if (nonce !== titleRenderNonce) return;
                chars.forEach((c) => { c.style.willChange = 'auto'; });
            };

            if (motionType === 'forge-slam') {
                // Heavy blockbuster slam from Z foreground outward from center
                gsapLib.fromTo(
                    chars,
                    {
                        opacity: 0,
                        y: -18,
                        z: 210,
                        rotateX: 48,
                        rotateY: -22,
                        scale: 1.48,
                    },
                    {
                        opacity: 1,
                        y: 0,
                        z: 0,
                        rotateX: 0,
                        rotateY: 0,
                        scale: 1,
                        duration: 0.72,
                        stagger: { each: 0.024, from: 'center' },
                        ease: 'expo.out',
                        onComplete: onDone,
                    }
                );
                return;
            }

            if (motionType === 'quantum-warp') {
                // Sharp cyber Z-slice twist convergence
                gsapLib.fromTo(
                    chars,
                    {
                        opacity: 0,
                        x: 24,
                        z: -185,
                        rotateY: -86,
                        skewX: 16,
                        scale: 0.76,
                    },
                    {
                        opacity: 1,
                        x: 0,
                        z: 0,
                        rotateY: 0,
                        skewX: 0,
                        scale: 1,
                        duration: 0.7,
                        stagger: { each: 0.02, from: 'start' },
                        ease: 'power4.out',
                        onComplete: onDone,
                    }
                );
                return;
            }

            if (motionType === 'monument-rise') {
                // Architectural gilded obsidian rise
                gsapLib.fromTo(
                    chars,
                    {
                        opacity: 0,
                        y: 44,
                        z: -125,
                        rotateX: -72,
                        scale: 0.9,
                    },
                    {
                        opacity: 1,
                        y: 0,
                        z: 0,
                        rotateX: 0,
                        scale: 1,
                        duration: 0.88,
                        stagger: { each: 0.028, from: 'start' },
                        ease: 'power3.out',
                        onComplete: onDone,
                    }
                );
                return;
            }

            if (motionType === 'shadow-shudder') {
                // Alternating eerie axial emergence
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
                    {
                        opacity: 1,
                        y: 0,
                        z: 0,
                        rotateX: 0,
                        rotateY: 0,
                        scale: 1,
                        duration: 0.78,
                        stagger: { each: 0.022, from: 'random' },
                        ease: 'back.out(1.45)',
                        onComplete: onDone,
                    }
                );
                return;
            }

            if (motionType === 'katana-snap') {
                // Dynamic diagonal anime slash entrance
                gsapLib.fromTo(
                    chars,
                    {
                        opacity: 0,
                        x: -26,
                        y: 26,
                        z: -140,
                        rotateZ: -14,
                        rotateY: 48,
                        scale: 0.8,
                    },
                    {
                        opacity: 1,
                        x: 0,
                        y: 0,
                        z: 0,
                        rotateZ: 0,
                        rotateY: 0,
                        scale: 1,
                        duration: 0.68,
                        stagger: { each: 0.02, from: 'start' },
                        ease: 'back.out(1.6)',
                        onComplete: onDone,
                    }
                );
                return;
            }

            // Default warm cinema wave
            gsapLib.fromTo(
                chars,
                {
                    opacity: 0,
                    y: 30,
                    z: -115,
                    rotateX: -76,
                    rotateY: 20,
                    scale: 0.84,
                },
                {
                    opacity: 1,
                    y: 0,
                    z: 0,
                    rotateX: 0,
                    rotateY: 0,
                    scale: 1,
                    duration: 0.78,
                    stagger: { each: 0.024, from: 'start' },
                    ease: 'back.out(1.35)',
                    onComplete: onDone,
                }
            );
        }

        function buildAndAnimate3DTitle(movie) {
            if (!heroTitle) return;
            const activeMovie = movie || window.__flimfyHeroState?.movie || null;
            const theme = resolveHeroMovieTheme(activeMovie);
            hero.dataset.heroTheme = theme.id;

            const rawText = String(heroTitle.textContent || '').replace(/\s+/g, ' ').trim();
            if (!rawText) return;
            const myNonce = ++titleRenderNonce;

            heroTitle.setAttribute('aria-label', rawText);
            heroTitle.classList.add('has-3d-title');

            if (prefersReducedMotion()) {
                return;
            }

            // Build word-safe extruded 3D character spans (never breaks mid-word)
            const frag = document.createDocumentFragment();
            const chars = [];
            const words = rawText.split(' ');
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
                frag.appendChild(wordSpan);
                if (wIdx < words.length - 1) {
                    frag.appendChild(document.createTextNode(' '));
                }
            });

            heroTitle.innerHTML = '';
            heroTitle.appendChild(frag);

            animateCharsByTheme(chars, theme.motion, myNonce);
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

        const TILT_SELECTOR = '.card, .grid-card, .genre-card, .dp-poster-float, .watch-streak-card';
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
            const maxTilt = activeCard.classList.contains('watch-streak-card')
                ? 3.2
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
     * 6. Theatrical Movie Detail Scene Entrance & Scroll Parallax
     * ------------------------------------------------------------ */
    function initDetailSceneMotion() {
        const detailsPage = document.getElementById('detailsPage');
        const dpBackdrop = document.getElementById('dpBackdrop');
        if (!detailsPage) return;

        function animateDetailEntrance() {
            if (!gsapLib || prefersReducedMotion()) return;
            const poster = document.getElementById('dpPosterFloat');
            const kicker = detailsPage.querySelector('.dp-kicker-row');
            const title = document.getElementById('dpTitle');
            const meta = document.getElementById('dpRichInfo');
            const actions = detailsPage.querySelector('.detail-actions');
            const watchPanel = document.getElementById('dpWatchPanel');
            const mainCol = detailsPage.querySelector('.dp-main-column');
            const sideCol = detailsPage.querySelector('.dp-side-column');

            if (dpBackdrop) {
                gsapLib.killTweensOf(dpBackdrop);
                gsapLib.fromTo(
                    dpBackdrop,
                    { scale: 1.07, opacity: 0.42 },
                    { scale: 1, opacity: 1, duration: 0.9, ease: 'power3.out', clearProps: 'opacity' }
                );
            }

            const sequence = [poster, kicker, title, meta, actions, watchPanel, mainCol, sideCol].filter(Boolean);
            gsapLib.killTweensOf(sequence);
            gsapLib.fromTo(
                sequence,
                { y: 22, opacity: 0 },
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

        if ('MutationObserver' in window) {
            let wasOpen = detailsPage.classList.contains('open');
            const observer = new MutationObserver(() => {
                const isOpen = detailsPage.classList.contains('open');
                if (isOpen && !wasOpen) {
                    if (dpBackdrop) dpBackdrop.style.transform = '';
                    animateDetailEntrance();
                }
                wasOpen = isOpen;
            });
            observer.observe(detailsPage, { attributes: true, attributeFilter: ['class'] });
        }

        // Smooth backdrop depth glide while scrolling inside the movie/series detail scene
        let scrollRaf = 0;
        detailsPage.addEventListener('scroll', () => {
            if (!dpBackdrop || prefersReducedMotion()) return;
            if (scrollRaf) return;
            scrollRaf = window.requestAnimationFrame(() => {
                scrollRaf = 0;
                const y = Math.min(detailsPage.scrollTop, 560);
                const shift = (y * 0.26).toFixed(1);
                const scale = (1 + y * 0.00018).toFixed(4);
                dpBackdrop.style.transform = `translate3d(0, ${shift}px, 0) scale(${scale})`;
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
     * Boot
     * ------------------------------------------------------------ */
    function boot() {
        initHeroAtmosphere();
        initHeroMotion();
        init3DCardTilt();
        initHorizontalCoverflow3D();
        initScrollChapters();
        initDetailSceneMotion();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', boot, { once: true });
    } else {
        boot();
    }
})();
