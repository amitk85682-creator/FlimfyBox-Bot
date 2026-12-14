import * as THREE from 'three';
import { RoomEnvironment } from 'three/addons/environments/RoomEnvironment.js';

(function initFlimfySpatialDepth() {
  'use strict';

  const mount = document.getElementById('hero3dMount');
  const heroSlider = document.getElementById('heroSlider');
  if (!mount || !heroSlider) return;

  const reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
  if (reducedMotionQuery.matches) return;

  const isSoftwareGl = (() => {
    try {
      const probe = document.createElement('canvas');
      const gl = probe.getContext('webgl2') || probe.getContext('webgl');
      if (!gl) return true;
      const ext = gl.getExtension('WEBGL_debug_renderer_info');
      const param = ext ? ext.UNMASKED_RENDERER_WEBGL : gl.RENDERER;
      const gpu = String(gl.getParameter(param) || '');
      gl.getExtension('WEBGL_lose_context')?.loseContext();
      return /SwiftShader|llvmpipe|softpipe|Software|Basic Render/i.test(gpu);
    } catch {
      return true;
    }
  })();

  let renderer;
  try {
    renderer = new THREE.WebGLRenderer({
      antialias: !isSoftwareGl,
      alpha: false,
      powerPreference: 'high-performance',
    });
  } catch (err) {
    console.warn('WebGL atmosphere unavailable, using CSS backdrop:', err);
    return;
  }

  renderer.outputColorSpace = THREE.SRGBColorSpace;
  renderer.toneMapping = THREE.ACESFilmicToneMapping;
  renderer.toneMappingExposure = 1.08;
  renderer.setPixelRatio(isSoftwareGl ? 1 : Math.min(window.devicePixelRatio || 1, 2));
  renderer.domElement.className = 'hero-3d-canvas';
  renderer.domElement.setAttribute('aria-hidden', 'true');
  mount.innerHTML = '';
  mount.appendChild(renderer.domElement);
  document.body.classList.add('has-spatial-3d');

  function isLightMode() {
    return document.documentElement.dataset.theme === 'light';
  }

  function currentBgHex() {
    return isLightMode() ? 0xf6f7fb : 0x06070b;
  }

  const scene = new THREE.Scene();
  scene.background = new THREE.Color(currentBgHex());
  scene.fog = new THREE.FogExp2(currentBgHex(), 0.042);

  // Studio IBL on all devices
  const pmremGenerator = new THREE.PMREMGenerator(renderer);
  const envTex = pmremGenerator.fromScene(new RoomEnvironment(), 0.04).texture;
  scene.environment = envTex;
  pmremGenerator.dispose();

  const camera = new THREE.PerspectiveCamera(35, 1, 0.1, 80);
  camera.position.set(0, 0, 8.4);

  const hemiLight = new THREE.HemisphereLight(0xb7a7ff, 0x101222, 0.85);
  scene.add(hemiLight);

  const keyLight = new THREE.DirectionalLight(0xffe4b8, 2.0);
  keyLight.position.set(4.5, 6.2, 5.8);
  scene.add(keyLight);

  const rimLight = new THREE.DirectionalLight(0x9b7eff, 1.9);
  rimLight.position.set(-5.2, 2.8, -4.4);
  scene.add(rimLight);

  // Shared Physical Materials for Deep-Scroll Cinema Atmosphere (below the hero)
  const obsidianBrushedMetal = new THREE.MeshPhysicalMaterial({
    color: 0x161926,
    metalness: 0.9,
    roughness: 0.25,
    clearcoat: 0.5,
    clearcoatRoughness: 0.18,
    anisotropy: 0.8,
  });

  const champagneGoldMetal = new THREE.MeshPhysicalMaterial({
    color: 0xe5c27b,
    metalness: 0.95,
    roughness: 0.16,
    clearcoat: 0.85,
    clearcoatRoughness: 0.08,
  });

  const violetAnodizedMetal = new THREE.MeshStandardMaterial({
    color: 0x9c82ff,
    metalness: 0.72,
    roughness: 0.28,
    emissive: 0x3b267d,
    emissiveIntensity: 0.34,
  });

  const crystalShardMat = new THREE.MeshPhysicalMaterial({
    color: 0xdcd2ff,
    metalness: 0.15,
    roughness: 0.07,
    clearcoat: 1.0,
    ior: 1.62,
    transmission: isSoftwareGl ? 0 : 0.85,
    thickness: 0.6,
    transparent: true,
    opacity: isSoftwareGl ? 0.52 : 1,
  });

  // Sculpted Orbital Atrium Stations positioned strictly BELOW hero depth (y <= -3.9)
  const atriumGroup = new THREE.Group();
  scene.add(atriumGroup);

  const atriumRings = [];
  const ATRIUM_STATIONS = [
    { x: -3.4, y: -4.2, z: -2.4, r: 1.5, speed: 0.12 },
    { x: 3.45, y: -7.5, z: -2.7, r: 1.8, speed: -0.11 },
    { x: -3.25, y: -11.0, z: -2.5, r: 1.68, speed: 0.14 },
    { x: 3.25, y: -14.4, z: -2.6, r: 1.62, speed: -0.13 },
  ];

  ATRIUM_STATIONS.forEach((st, idx) => {
    const g = new THREE.Group();
    g.position.set(st.x, st.y, st.z);

    const ring = new THREE.Mesh(
      new THREE.TorusGeometry(st.r, 0.044, 16, 68),
      obsidianBrushedMetal
    );
    const innerArc = new THREE.Mesh(
      new THREE.TorusGeometry(st.r * 0.82, 0.018, 12, 60, Math.PI * 1.35),
      champagneGoldMetal
    );
    const orbitWire = new THREE.Mesh(
      new THREE.TorusGeometry(st.r * 1.15, 0.01, 10, 68, Math.PI * 1.2),
      violetAnodizedMetal
    );
    const coreGem = new THREE.Mesh(
      new THREE.OctahedronGeometry(0.24, 0),
      crystalShardMat
    );
    g.rotation.set(0.45 + idx * 0.25, idx % 2 ? -0.45 : 0.45, idx * 0.4);
    g.add(ring, innerArc, orbitWire, coreGem);
    atriumGroup.add(g);
    atriumRings.push({
      group: g,
      innerArc,
      orbitWire,
      coreGem,
      speed: st.speed,
      baseY: st.y,
      baseX: st.x,
    });
  });

  // Peripheral Glass Shards along lower page chapters
  const SHARD_COUNT = 14;
  const shardMesh = new THREE.InstancedMesh(
    new THREE.OctahedronGeometry(0.13, 0),
    crystalShardMat,
    SHARD_COUNT
  );
  const shardMeta = Array.from({ length: SHARD_COUNT }, (_, i) => {
    const side = i % 2 === 0 ? -1 : 1;
    return {
      xOff: side * (2.35 + Math.random() * 1.75),
      y: -2.9 - (i / SHARD_COUNT) * 12.6,
      z: -0.7 - Math.random() * 2.4,
      scale: 0.65 + Math.random() * 0.9,
      phase: Math.random() * Math.PI * 2,
      speed: 0.32 + Math.random() * 0.5,
    };
  });
  shardMesh.frustumCulled = false;
  atriumGroup.add(shardMesh);

  // Subtle Cinema Bokeh Dust Motes across scrolled section heights
  const DUST_COUNT = 64;
  const dustMat = new THREE.MeshBasicMaterial({
    color: 0xd9ceff,
    transparent: true,
    opacity: 0.42,
  });
  const dustMesh = new THREE.InstancedMesh(
    new THREE.IcosahedronGeometry(0.022, 1),
    dustMat,
    DUST_COUNT
  );
  const dustMeta = Array.from({ length: DUST_COUNT }, () => ({
    x: (Math.random() - 0.5) * 9.5,
    y: -1.8 - Math.random() * 15.5,
    z: -3.6 + Math.random() * 4.2,
    scale: 0.45 + Math.random() * 1.0,
    phase: Math.random() * Math.PI * 2,
  }));
  dustMesh.frustumCulled = false;
  atriumGroup.add(dustMesh);

  const dummy = new THREE.Object3D();
  let viewportW = window.innerWidth || 1280;
  let viewportH = window.innerHeight || 800;
  let isMobileViewport = viewportW < 960;
  let pointerParallaxX = 0;
  let docScrollProgress = 0;

  function updateScrollState() {
    const maxDocScroll = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
    docScrollProgress = THREE.MathUtils.clamp(window.scrollY / maxDocScroll, 0, 1);
  }
  window.addEventListener('scroll', updateScrollState, { passive: true });
  updateScrollState();

  window.addEventListener('pointermove', (e) => {
    const nx = (e.clientX / Math.max(1, viewportW)) * 2 - 1;
    pointerParallaxX = THREE.MathUtils.clamp(nx, -1, 1);
  }, { passive: true });

  function syncTheme() {
    const bgHex = currentBgHex();
    scene.background.setHex(bgHex);
    scene.fog.color.setHex(bgHex);
    dustMat.color.setHex(isLightMode() ? 0x6544c8 : 0xd9ceff);
    dustMat.opacity = isLightMode() ? 0.24 : 0.42;
    requestRenderOnce();
  }

  new MutationObserver(syncTheme).observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['data-theme'],
  });

  function handleResize() {
    viewportW = Math.max(1, Math.round(window.innerWidth));
    viewportH = Math.max(1, Math.round(window.innerHeight));
    isMobileViewport = viewportW < 960;
    camera.aspect = viewportW / viewportH;
    camera.fov = isMobileViewport ? 40 : 35;
    camera.position.z = isMobileViewport ? 9.0 : 8.4;
    camera.updateProjectionMatrix();
    renderer.setSize(viewportW, viewportH, false);
    updateScrollState();
    renderOneFrame();
  }

  let frameId = 0;
  let running = false;
  let lastNow = performance.now();
  let elapsed = 0;

  function shouldPause() {
    const detailsOpen = Boolean(document.getElementById('detailsPage')?.classList.contains('open'));
    return document.hidden || detailsOpen || reducedMotionQuery.matches;
  }

  function afterDraw(cb) {
    const gl = renderer.getContext();
    if (!gl || typeof gl.fenceSync !== 'function') {
      frameId = window.setTimeout(cb, 85);
      return;
    }
    const sync = gl.fenceSync(gl.SYNC_GPU_COMMANDS_COMPLETE, 0);
    gl.flush();
    const poll = () => {
      if (!running) {
        if (sync) gl.deleteSync(sync);
        return;
      }
      const status = sync && gl.getSyncParameter(sync, gl.SYNC_STATUS);
      if (status === gl.UNSIGNALED) {
        frameId = window.setTimeout(poll, 5);
      } else {
        if (sync) gl.deleteSync(sync);
        frameId = window.setTimeout(cb, 85);
      }
    };
    frameId = window.setTimeout(poll, 5);
  }

  function stepFrame(dt) {
    elapsed += dt;
    const isHomeScreen = document.body.classList.contains('screen-home');
    atriumGroup.visible = !isHomeScreen || window.scrollY > 140;

    const camTargetY = -docScrollProgress * 10.2;
    const camTargetX = pointerParallaxX * 0.24 + Math.sin(docScrollProgress * Math.PI * 1.4) * 0.35;
    camera.position.y = THREE.MathUtils.damp(camera.position.y, camTargetY, 5.2, dt);
    camera.position.x = THREE.MathUtils.damp(camera.position.x, camTargetX, 4.5, dt);

    if (atriumGroup.visible) {
      const mobileXScale = isMobileViewport ? 0.56 : 1.0;
      for (let i = 0; i < atriumRings.length; i++) {
        const r = atriumRings[i];
        r.group.position.x = r.baseX * mobileXScale + pointerParallaxX * 0.18 * (i % 2 ? -1 : 1);
        r.group.position.y = r.baseY + Math.sin(elapsed * 0.62 + i) * 0.16;
        r.group.rotation.z += dt * r.speed;
        r.innerArc.rotation.z -= dt * r.speed * 1.35;
        r.orbitWire.rotation.z += dt * r.speed * 1.7;
        r.coreGem.rotation.y += dt * 0.5;
        r.coreGem.rotation.x += dt * 0.28;
      }

      for (let i = 0; i < SHARD_COUNT; i++) {
        const m = shardMeta[i];
        dummy.position.set(
          m.xOff * mobileXScale + Math.sin(elapsed * 0.42 + m.phase) * 0.14,
          m.y + Math.cos(elapsed * 0.48 + m.phase) * 0.12,
          m.z
        );
        dummy.rotation.set(elapsed * m.speed + m.phase, elapsed * 0.38 + m.phase, 0);
        dummy.scale.setScalar(m.scale * (isMobileViewport ? 0.78 : 1));
        dummy.updateMatrix();
        shardMesh.setMatrixAt(i, dummy.matrix);
      }
      shardMesh.instanceMatrix.needsUpdate = true;

      for (let i = 0; i < DUST_COUNT; i++) {
        const m = dustMeta[i];
        dummy.position.set(
          m.x + Math.sin(elapsed * 0.34 + m.phase) * 0.1 + pointerParallaxX * 0.12,
          m.y + Math.cos(elapsed * 0.3 + m.phase) * 0.12,
          m.z
        );
        dummy.rotation.set(elapsed * 0.35 + m.phase, elapsed * 0.25, 0);
        dummy.scale.setScalar(m.scale);
        dummy.updateMatrix();
        dustMesh.setMatrixAt(i, dummy.matrix);
      }
      dustMesh.instanceMatrix.needsUpdate = true;
    }
  }

  function renderOneFrame() {
    camera.lookAt(camera.position.x * 0.18, camera.position.y - 0.06, 0);
    renderer.render(scene, camera);
  }

  function requestRenderOnce() {
    if (!running) {
      stepFrame(0.016);
      renderOneFrame();
    }
  }

  function tick() {
    if (!running) return;
    const now = performance.now();
    const dt = Math.min(0.05, Math.max(0.001, (now - lastNow) / 1000));
    lastNow = now;
    stepFrame(dt);
    renderOneFrame();

    if (isSoftwareGl) {
      afterDraw(tick);
    } else {
      frameId = window.requestAnimationFrame(tick);
    }
  }

  function startLoop() {
    if (running || shouldPause()) return;
    running = true;
    lastNow = performance.now();
    if (isSoftwareGl) {
      stepFrame(0.016);
      renderOneFrame();
      afterDraw(tick);
    } else {
      frameId = window.requestAnimationFrame(tick);
    }
  }

  function stopLoop() {
    running = false;
    window.cancelAnimationFrame(frameId);
    window.clearTimeout(frameId);
    frameId = 0;
  }

  handleResize();
  window.addEventListener('resize', handleResize, { passive: true });

  const detailEl = document.getElementById('detailsPage');
  if (detailEl && 'MutationObserver' in window) {
    new MutationObserver(() => {
      if (shouldPause()) stopLoop();
      else startLoop();
    }).observe(detailEl, { attributes: true, attributeFilter: ['class'] });
  }

  new MutationObserver(requestRenderOnce).observe(document.body, {
    attributes: true,
    attributeFilter: ['class'],
  });

  document.addEventListener('visibilitychange', () => {
    if (shouldPause()) stopLoop();
    else startLoop();
  });

  renderer.domElement.addEventListener('webglcontextlost', (e) => {
    e.preventDefault();
    stopLoop();
  });

  renderer.domElement.addEventListener('webglcontextrestored', () => {
    startLoop();
  });

  window.__flimfyHero3D = {
    isSoftwareGl,
    getWorldState: () => ({
      docScrollProgress: Number(docScrollProgress.toFixed(3)),
      cameraY: Number(camera.position.y.toFixed(2)),
      atriumRings: atriumRings.length,
      atriumVisible: atriumGroup.visible,
    }),
  };

  startLoop();
})();
