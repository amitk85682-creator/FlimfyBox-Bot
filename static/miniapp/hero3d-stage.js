import * as THREE from 'three';
import { RoomEnvironment } from 'three/addons/environments/RoomEnvironment.js';

(function initFlimfy3DStage() {
  const mount = document.getElementById('hero3dMount');
  if (!mount) return;

  const detailsPage = document.getElementById('detailsPage');
  const reducedMotionQuery = window.matchMedia('(prefers-reduced-motion: reduce)');
  const ua = navigator.userAgent || '';

  let renderer;
  let isSoftwareGl = false;
  try {
    renderer = new THREE.WebGLRenderer({
      antialias: true,
      alpha: true,
      powerPreference: 'high-performance',
      stencil: false,
      depth: true,
    });
    const gl = renderer.getContext();
    const dbg = gl.getExtension('WEBGL_debug_renderer_info');
    const glRenderer = dbg ? String(gl.getParameter(dbg.UNMASKED_RENDERER_WEBGL) || '') : '';
    isSoftwareGl =
      /swiftshader|llvmpipe|softpipe|mesa offscreen|virtualbox/i.test(glRenderer) ||
      /headlesschrome/i.test(ua);
  } catch {
    return;
  }

  renderer.outputColorSpace = THREE.SRGBColorSpace;
  renderer.toneMapping = THREE.ACESFilmicToneMapping;
  renderer.toneMappingExposure = 1.08;
  renderer.setPixelRatio(Math.min(window.devicePixelRatio || 1, isSoftwareGl ? 1 : 2));
  renderer.setClearColor(0x000000, 0);
  mount.innerHTML = '';
  mount.appendChild(renderer.domElement);
  document.body.classList.add('has-spatial-3d');

  // =========================================================================
  // 7 Studio-Graded Movie Atmosphere Profiles (Organic Cinema — Zero Shapes)
  // =========================================================================
  const DETAIL_ATMOSPHERES = {
    doomsday: {
      // Storm-forged dark citadel sky, soft emerald-titanium projector rays, rising forge embers
      beamColorA: 0x38d98c,
      beamColorB: 0x115c3d,
      beamAlpha: 0.22,
      particleColorA: 0x7ef7be,
      particleColorB: 0xf4c97a,
      particleOpacity: 0.72,
      particleSize: 0.22,
      mode: 'embers',
      speed: 0.42,
      drift: 0.35,
    },
    cyber: {
      // Interstellar / IMAX deep cosmos: multi-depth crisp starfield + subtle glacial horizon flare
      beamColorA: 0x6ecbff,
      beamColorB: 0x1c4a7d,
      beamAlpha: 0.18,
      particleColorA: 0xe6f7ff,
      particleColorB: 0x89d6ff,
      particleOpacity: 0.78,
      particleSize: 0.18,
      mode: 'stars',
      speed: 0.14,
      drift: 0.12,
    },
    noir: {
      // 35mm cinema projector beam + floating sunlit champagne dust motes
      beamColorA: 0xe8c47a,
      beamColorB: 0x5c3e14,
      beamAlpha: 0.19,
      particleColorA: 0xf8e5b8,
      particleColorB: 0xd1a24e,
      particleOpacity: 0.56,
      particleSize: 0.2,
      mode: 'dust',
      speed: 0.16,
      drift: 0.22,
    },
    horror: {
      // Brooding crimson theater haze + slow rising ash & ember specks
      beamColorA: 0xd9465f,
      beamColorB: 0x450d18,
      beamAlpha: 0.2,
      particleColorA: 0xffb3be,
      particleColorB: 0xb8324a,
      particleOpacity: 0.58,
      particleSize: 0.21,
      mode: 'embers',
      speed: 0.24,
      drift: 0.28,
    },
    anime: {
      // Luminous floating bokeh spirit orbs & soft violet-rose cinema wash
      beamColorA: 0xc084fc,
      beamColorB: 0x4c1d95,
      beamAlpha: 0.2,
      particleColorA: 0xf5d8ff,
      particleColorB: 0xc084fc,
      particleOpacity: 0.66,
      particleSize: 0.28,
      mode: 'bokeh',
      speed: 0.22,
      drift: 0.3,
    },
    action: {
      // Warm tungsten light shafts + kinetic rising golden-copper sparks
      beamColorA: 0xf59e4b,
      beamColorB: 0x6b280e,
      beamAlpha: 0.2,
      particleColorA: 0xffdfb8,
      particleColorB: 0xf97316,
      particleOpacity: 0.72,
      particleSize: 0.21,
      mode: 'embers',
      speed: 0.46,
      drift: 0.38,
    },
    warm: {
      // Signature golden-hour anamorphic cinema haze + delicate floating dust bokeh
      beamColorA: 0xd8c3ff,
      beamColorB: 0x6c4c26,
      beamAlpha: 0.16,
      particleColorA: 0xf5ecd6,
      particleColorB: 0xcbbaff,
      particleOpacity: 0.52,
      particleSize: 0.2,
      mode: 'dust',
      speed: 0.16,
      drift: 0.2,
    },
  };

  function isLightMode() {
    return document.documentElement.dataset.theme === 'light';
  }

  function isGlassLook() {
    return document.documentElement.dataset.look === 'glass';
  }

  function currentHomeBgHex() {
    if (isGlassLook()) return 0xe6eff9;
    return isLightMode() ? 0xf4f6f9 : 0x0e1014;
  }

  let isDetailMode = false;
  let activeDetailThemeId = 'warm';

  const scene = new THREE.Scene();
  scene.background = new THREE.Color(currentHomeBgHex());
  scene.fog = new THREE.FogExp2(currentHomeBgHex(), 0.042);

  // Studio IBL for home atrium
  const pmremGenerator = new THREE.PMREMGenerator(renderer);
  const envTex = pmremGenerator.fromScene(new RoomEnvironment(), 0.04).texture;
  scene.environment = envTex;
  pmremGenerator.dispose();

  const camera = new THREE.PerspectiveCamera(35, 1, 0.1, 85);
  camera.position.set(0, 0, 8.4);

  const hemiLight = new THREE.HemisphereLight(0xb7a7ff, 0x101222, 0.85);
  scene.add(hemiLight);

  const keyLight = new THREE.DirectionalLight(0xffe4b8, 1.9);
  keyLight.position.set(4.5, 6.2, 5.8);
  scene.add(keyLight);

  const rimLight = new THREE.DirectionalLight(0x9b7eff, 1.7);
  rimLight.position.set(-5.2, 2.8, -4.4);
  scene.add(rimLight);

  // =========================================================================
  // Soft Photographic Radial Bokeh Texture (CanvasTexture)
  // =========================================================================
  function createSoftBokehTexture() {
    const size = 64;
    const canvas = document.createElement('canvas');
    canvas.width = size;
    canvas.height = size;
    const ctx = canvas.getContext('2d');
    const half = size / 2;
    const grad = ctx.createRadialGradient(half, half, 0, half, half, half);
    grad.addColorStop(0.0, 'rgba(255, 255, 255, 1.0)');
    grad.addColorStop(0.22, 'rgba(255, 255, 255, 0.82)');
    grad.addColorStop(0.55, 'rgba(255, 255, 255, 0.22)');
    grad.addColorStop(1.0, 'rgba(255, 255, 255, 0.0)');
    ctx.fillStyle = grad;
    ctx.fillRect(0, 0, size, size);
    const tex = new THREE.CanvasTexture(canvas);
    tex.colorSpace = THREE.SRGBColorSpace;
    return tex;
  }

  const bokehTexture = createSoftBokehTexture();

  // =========================================================================
  // A. Home & Catalog Background — Sculptural Rotating 3D Orbital Rings + Dust
  // =========================================================================
  const atriumGroup = new THREE.Group();
  scene.add(atriumGroup);

  const ringOuterMat = new THREE.MeshPhysicalMaterial({
    color: 0x4de2c2,
    emissive: 0x159f84,
    emissiveIntensity: 0.16,
    metalness: 0.42,
    roughness: 0.18,
    clearcoat: 1.0,
    clearcoatRoughness: 0.12,
    transparent: true,
    opacity: 0.46,
  });

  const ringMidMat = new THREE.MeshPhysicalMaterial({
    color: 0x8b7cf8,
    emissive: 0x5b46e8,
    emissiveIntensity: 0.14,
    metalness: 0.36,
    roughness: 0.2,
    clearcoat: 0.9,
    clearcoatRoughness: 0.16,
    transparent: true,
    opacity: 0.4,
  });

  const ringInnerMat = new THREE.MeshPhysicalMaterial({
    color: 0xe5c27b,
    emissive: 0x9c7224,
    emissiveIntensity: 0.12,
    metalness: 0.55,
    roughness: 0.22,
    clearcoat: 0.85,
    transparent: true,
    opacity: 0.36,
  });

  const ringNodeMat = new THREE.MeshStandardMaterial({
    color: 0xffffff,
    emissive: 0x4de2c2,
    emissiveIntensity: 0.65,
    metalness: 0.2,
    roughness: 0.15,
    transparent: true,
    opacity: 0.82,
  });

  function createOrbitalRingCluster(scale = 1.0) {
    const cluster = new THREE.Group();

    const outerRing = new THREE.Mesh(new THREE.TorusGeometry(2.35 * scale, 0.036 * scale, 20, 110), ringOuterMat);
    outerRing.rotation.set(0.62, 0.35, 0.18);
    cluster.add(outerRing);

    const midRing = new THREE.Mesh(new THREE.TorusGeometry(1.74 * scale, 0.028 * scale, 18, 96), ringMidMat);
    midRing.rotation.set(-0.78, 0.54, 0.42);
    cluster.add(midRing);

    const innerRing = new THREE.Mesh(new THREE.TorusGeometry(1.18 * scale, 0.02 * scale, 16, 84), ringInnerMat);
    innerRing.rotation.set(0.45, -0.82, -0.35);
    cluster.add(innerRing);

    const haloRing = new THREE.Mesh(new THREE.TorusGeometry(2.85 * scale, 0.012 * scale, 12, 120), ringMidMat);
    haloRing.rotation.set(1.08, -0.24, 0.55);
    cluster.add(haloRing);

    const nodeGeo = new THREE.SphereGeometry(0.068 * scale, 16, 16);
    const nodeA = new THREE.Mesh(nodeGeo, ringNodeMat);
    nodeA.position.set(2.35 * scale, 0, 0);
    outerRing.add(nodeA);

    const nodeB = new THREE.Mesh(nodeGeo, ringNodeMat);
    nodeB.position.set(-1.74 * scale, 0, 0);
    midRing.add(nodeB);

    cluster.userData = { outerRing, midRing, innerRing, haloRing };
    return cluster;
  }

  // Primary upper orbital ring sculpture (gently orbits behind top & mid catalog rails)
  const upperRingCluster = createOrbitalRingCluster(1.05);
  upperRingCluster.position.set(2.25, -0.35, -3.4);
  atriumGroup.add(upperRingCluster);

  // Secondary lower-left orbital ring sculpture (glides into view while scrolling catalog)
  const lowerRingCluster = createOrbitalRingCluster(0.88);
  lowerRingCluster.position.set(-2.45, -6.2, -3.9);
  atriumGroup.add(lowerRingCluster);

  // Accent right-lower ring sculpture for deep scroll continuity
  const deepRingCluster = createOrbitalRingCluster(0.92);
  deepRingCluster.position.set(2.35, -11.4, -4.1);
  atriumGroup.add(deepRingCluster);

  const orbitalClusters = [
    { group: upperRingCluster, baseX: 2.25, baseY: -0.35, speed: 1.0, phase: 0.0 },
    { group: lowerRingCluster, baseX: -2.45, baseY: -6.2, speed: -0.85, phase: 1.9 },
    { group: deepRingCluster, baseX: 2.35, baseY: -11.4, speed: 0.78, phase: 3.7 },
  ];

  const HOME_DUST_COUNT = 54;
  const homeDustPos = new Float32Array(HOME_DUST_COUNT * 3);
  const homeDustMeta = Array.from({ length: HOME_DUST_COUNT }, () => ({
    x: (Math.random() - 0.5) * 11,
    y: -1.8 - Math.random() * 15,
    z: -3.8 + Math.random() * 4.5,
    phase: Math.random() * Math.PI * 2,
  }));
  const homeDustGeo = new THREE.BufferGeometry();
  homeDustGeo.setAttribute('position', new THREE.BufferAttribute(homeDustPos, 3));
  const homeDustMat = new THREE.PointsMaterial({
    color: 0xd9ceff,
    map: bokehTexture,
    size: 0.16,
    transparent: true,
    opacity: 0.36,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
    sizeAttenuation: true,
  });
  const homeDustPoints = new THREE.Points(homeDustGeo, homeDustMat);
  homeDustPoints.frustumCulled = false;
  atriumGroup.add(homeDustPoints);

  // =========================================================================
  // B. Movie Details Living 3D Atmospheric Cinema World
  //    (Volumetric Projector Light Curtain Shader + 3D Depth Bokeh Field)
  // =========================================================================
  const detailWorldGroup = new THREE.Group();
  detailWorldGroup.visible = false;
  scene.add(detailWorldGroup);

  // 1. Custom GLSL Volumetric Cinema Light Shafts & Atmospheric Mist Curtain
  const beamUniforms = {
    uTime: { value: 0 },
    uPointer: { value: new THREE.Vector2(0, 0) },
    uScroll: { value: 0 },
    uColorA: { value: new THREE.Color(0x6ecbff) },
    uColorB: { value: new THREE.Color(0x1c4a7d) },
    uAlpha: { value: 0.18 },
  };

  const beamMaterial = new THREE.ShaderMaterial({
    uniforms: beamUniforms,
    transparent: true,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
    vertexShader: `
      varying vec2 vUv;
      void main() {
        vUv = uv;
        gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
      }
    `,
    fragmentShader: `
      uniform float uTime;
      uniform vec2 uPointer;
      uniform float uScroll;
      uniform vec3 uColorA;
      uniform vec3 uColorB;
      uniform float uAlpha;
      varying vec2 vUv;

      float hash(vec2 p) {
        return fract(sin(dot(p, vec2(127.1, 311.7))) * 43758.5453123);
      }

      float noise(vec2 p) {
        vec2 i = floor(p);
        vec2 f = fract(p);
        f = f * f * (3.0 - 2.0 * f);
        float a = hash(i);
        float b = hash(i + vec2(1.0, 0.0));
        float c = hash(i + vec2(0.0, 1.0));
        float d = hash(i + vec2(1.0, 1.0));
        return mix(mix(a, b, f.x), mix(c, d, f.x), f.y);
      }

      void main() {
        vec2 uv = vUv;
        vec2 p = uv - 0.5;

        // Subtle diagonal theatrical projector shaft from top-right corner
        vec2 rayOrigin = vec2(0.86 + uPointer.x * 0.08, 1.08 - uPointer.y * 0.05);
        vec2 delta = uv - rayOrigin;
        float angle = atan(delta.y, delta.x);
        float dist = length(delta);

        float beamPattern =
          sin(angle * 7.0 + uTime * 0.22) * 0.5 + 0.5;
        float beamPattern2 =
          sin(angle * 13.0 - uTime * 0.16 + 1.4) * 0.5 + 0.5;
        float rays = pow(beamPattern * 0.65 + beamPattern2 * 0.35, 2.2);
        float rayFalloff = smoothstep(1.35, 0.08, dist) * smoothstep(0.02, 0.92, uv.y);

        // Soft drifting organic cinema mist at top & outer margins (keeps center readable)
        float n1 = noise(vec2(uv.x * 2.8 + uTime * 0.05 + uPointer.x * 0.15, uv.y * 2.2 - uScroll * 0.7));
        float n2 = noise(vec2(uv.x * 5.2 - uTime * 0.04, uv.y * 4.0 + uTime * 0.03));
        float mist = (n1 * 0.65 + n2 * 0.35);

        // Edge-weighted vignette so center cards & text remain razor crisp
        float edgeBias = smoothstep(0.18, 0.72, length(p * vec2(1.15, 0.95)));
        float topWash = smoothstep(0.15, 1.0, uv.y) * 0.55;

        float intensity = (rays * rayFalloff * 0.72) + (mist * (edgeBias * 0.42 + topWash * 0.32));
        vec3 col = mix(uColorB, uColorA, clamp(rays * 0.7 + mist * 0.45, 0.0, 1.0));
        float alpha = clamp(intensity * uAlpha, 0.0, 0.34);

        gl_FragColor = vec4(col, alpha);
      }
    `,
  });

  const beamPlane = new THREE.Mesh(new THREE.PlaneGeometry(24, 15), beamMaterial);
  beamPlane.position.set(0, 0, -5.5);
  beamPlane.frustumCulled = false;
  detailWorldGroup.add(beamPlane);

  // 2. True 3D Depth-Sorted Cinematic Bokeh / Stars / Embers Particle Field
  const PARTICLE_COUNT = 110;
  const particlePositions = new Float32Array(PARTICLE_COUNT * 3);
  const particleColors = new Float32Array(PARTICLE_COUNT * 3);
  const particleMeta = Array.from({ length: PARTICLE_COUNT }, (_, i) => {
    // Bias slightly toward outer perimeter & upper atmosphere while keeping subtle foreground depth
    const spreadX = (Math.random() - 0.5) * 14.0;
    const spreadY = (Math.random() - 0.5) * 10.0;
    const spreadZ = -6.0 + Math.random() * 8.2; // true 3D Z-depth from far background to soft foreground
    return {
      x: spreadX,
      y: spreadY,
      z: spreadZ,
      phase: Math.random() * Math.PI * 2,
      speed: 0.45 + Math.random() * 0.95,
      colorMix: (i % 3 === 0) ? 1 : 0,
      wobble: 0.14 + Math.random() * 0.34,
    };
  });

  const detailParticlesGeo = new THREE.BufferGeometry();
  detailParticlesGeo.setAttribute('position', new THREE.BufferAttribute(particlePositions, 3));
  detailParticlesGeo.setAttribute('color', new THREE.BufferAttribute(particleColors, 3));

  const detailParticlesMat = new THREE.PointsMaterial({
    map: bokehTexture,
    vertexColors: true,
    size: 0.2,
    transparent: true,
    opacity: 0.65,
    depthWrite: false,
    blending: THREE.AdditiveBlending,
    sizeAttenuation: true,
  });

  const detailParticles = new THREE.Points(detailParticlesGeo, detailParticlesMat);
  detailParticles.frustumCulled = false;
  detailWorldGroup.add(detailParticles);

  // Reusable color interpolation targets
  const targetBeamA = new THREE.Color(0x6ecbff);
  const targetBeamB = new THREE.Color(0x1c4a7d);
  const colorA = new THREE.Color();
  const colorB = new THREE.Color();
  const tmpColor = new THREE.Color();

  let viewportW = window.innerWidth || 1280;
  let viewportH = window.innerHeight || 800;
  let isMobileViewport = viewportW < 960;
  let pointerParallaxX = 0;
  let pointerParallaxY = 0;
  let docScrollProgress = 0;
  let detailScrollProgress = 0;

  function recolorDetailParticles(cfg, light) {
    colorA.setHex(light ? cfg.beamColorB : cfg.particleColorA);
    colorB.setHex(light ? cfg.beamColorA : cfg.particleColorB);
    const colAttr = detailParticlesGeo.getAttribute('color');
    for (let i = 0; i < PARTICLE_COUNT; i += 1) {
      const m = particleMeta[i];
      // Dim particles that are deep in the back for authentic depth-of-field fog
      const depthFade = THREE.MathUtils.clamp((m.z + 6.5) / 8.5, 0.28, 1.0);
      tmpColor.copy(m.colorMix ? colorB : colorA).multiplyScalar(depthFade);
      colAttr.setXYZ(i, tmpColor.r, tmpColor.g, tmpColor.b);
    }
    colAttr.needsUpdate = true;
  }

  function applyDetailTheme(themeId, immediate = false) {
    const cfg = DETAIL_ATMOSPHERES[themeId] || DETAIL_ATMOSPHERES.warm;
    activeDetailThemeId = themeId in DETAIL_ATMOSPHERES ? themeId : 'warm';
    const light = isLightMode();

    targetBeamA.setHex(cfg.beamColorA);
    targetBeamB.setHex(cfg.beamColorB);
    beamUniforms.uAlpha.value = light ? cfg.beamAlpha * 0.35 : cfg.beamAlpha;

    detailParticlesMat.size = isMobileViewport ? cfg.particleSize * 0.85 : cfg.particleSize;
    detailParticlesMat.opacity = light ? cfg.particleOpacity * 0.28 : cfg.particleOpacity;
    detailParticlesMat.blending = light ? THREE.NormalBlending : THREE.AdditiveBlending;
    recolorDetailParticles(cfg, light);

    if (immediate) {
      beamUniforms.uColorA.value.copy(targetBeamA);
      beamUniforms.uColorB.value.copy(targetBeamB);
    }
  }

  function applyHomePalette() {
    const bgHex = currentHomeBgHex();
    const glass = isGlassLook();
    const light = isLightMode();

    scene.background = glass ? null : new THREE.Color(bgHex);
    scene.fog.color.setHex(bgHex);
    renderer.setClearColor(bgHex, glass ? 0 : 1);
    renderer.setClearAlpha(glass ? 0 : 1);

    if (glass) {
      // Luminous iridescent frosted-glass aurora rings that softly blur behind glass surfaces
      ringOuterMat.color.setHex(0x14b8a6);
      ringOuterMat.emissive.setHex(0x0d9488);
      ringOuterMat.emissiveIntensity = 0.24;
      ringOuterMat.opacity = 0.58;

      ringMidMat.color.setHex(0x6366f1);
      ringMidMat.emissive.setHex(0x38bdf8);
      ringMidMat.emissiveIntensity = 0.22;
      ringMidMat.opacity = 0.5;

      ringInnerMat.color.setHex(0x38bdf8);
      ringInnerMat.emissive.setHex(0x818cf8);
      ringInnerMat.emissiveIntensity = 0.18;
      ringInnerMat.opacity = 0.44;

      ringNodeMat.color.setHex(0xffffff);
      ringNodeMat.emissive.setHex(0x14b8a6);
      ringNodeMat.opacity = 0.85;

      homeDustMat.color.setHex(0x0ea5e9);
      homeDustMat.opacity = 0.22;
      homeDustMat.blending = THREE.NormalBlending;
    } else if (light) {
      // Crisp architectural pearlescent-teal & champagne rings on Light Gallery
      ringOuterMat.color.setHex(0x0f8a73);
      ringOuterMat.emissive.setHex(0x14b8a6);
      ringOuterMat.emissiveIntensity = 0.14;
      ringOuterMat.opacity = 0.42;

      ringMidMat.color.setHex(0x64748b);
      ringMidMat.emissive.setHex(0x4f46e5);
      ringMidMat.emissiveIntensity = 0.1;
      ringMidMat.opacity = 0.34;

      ringInnerMat.color.setHex(0xd99b26);
      ringInnerMat.emissive.setHex(0xb45309);
      ringInnerMat.emissiveIntensity = 0.1;
      ringInnerMat.opacity = 0.36;

      ringNodeMat.color.setHex(0x0f8a73);
      ringNodeMat.emissive.setHex(0x14b8a6);
      ringNodeMat.opacity = 0.72;

      homeDustMat.color.setHex(0x0f8a73);
      homeDustMat.opacity = 0.16;
      homeDustMat.blending = THREE.NormalBlending;
    } else {
      // Deep luminous mint, violet & gold studio glass rings on Dark Obsidian
      ringOuterMat.color.setHex(0x4de2c2);
      ringOuterMat.emissive.setHex(0x159f84);
      ringOuterMat.emissiveIntensity = 0.26;
      ringOuterMat.opacity = 0.48;

      ringMidMat.color.setHex(0x8b7cf8);
      ringMidMat.emissive.setHex(0x5b46e8);
      ringMidMat.emissiveIntensity = 0.22;
      ringMidMat.opacity = 0.42;

      ringInnerMat.color.setHex(0xe5c27b);
      ringInnerMat.emissive.setHex(0x9c7224);
      ringInnerMat.emissiveIntensity = 0.18;
      ringInnerMat.opacity = 0.38;

      ringNodeMat.color.setHex(0xffffff);
      ringNodeMat.emissive.setHex(0x4de2c2);
      ringNodeMat.opacity = 0.84;

      homeDustMat.color.setHex(0xaef5e5);
      homeDustMat.opacity = 0.26;
      homeDustMat.blending = THREE.AdditiveBlending;
    }
  }

  function enterDetailWorld(movie) {
    isDetailMode = true;
    const resolved = window.FlimfyTheme?.resolve?.(movie)?.id
      || detailsPage?.dataset.detailTheme
      || 'warm';

    // Transparent WebGL overlay floating softly above the full-bleed movie ambient backdrop
    scene.background = null;
    renderer.setClearColor(0x000000, 0);
    renderer.setClearAlpha(0);

    mount.classList.add('is-detail-world');
    document.body.classList.add('has-detail-3d');
    atriumGroup.visible = false;
    detailWorldGroup.visible = true;
    updateDetailScrollState();
    applyDetailTheme(resolved, false);
    if (!running) startLoop();
    else renderOneFrame();
  }

  function exitDetailWorld() {
    isDetailMode = false;
    mount.classList.remove('is-detail-world');
    document.body.classList.remove('has-detail-3d');
    detailWorldGroup.visible = false;
    applyHomePalette();
    updateScrollState();
    if (!running) startLoop();
    else renderOneFrame();
  }

  function updateScrollState() {
    const maxDocScroll = Math.max(1, document.documentElement.scrollHeight - window.innerHeight);
    docScrollProgress = THREE.MathUtils.clamp(window.scrollY / maxDocScroll, 0, 1);
  }
  window.addEventListener('scroll', updateScrollState, { passive: true });
  updateScrollState();

  function updateDetailScrollState() {
    if (!detailsPage) return;
    const maxScroll = Math.max(1, detailsPage.scrollHeight - detailsPage.clientHeight);
    detailScrollProgress = THREE.MathUtils.clamp(detailsPage.scrollTop / maxScroll, 0, 1);
  }
  detailsPage?.addEventListener('scroll', updateDetailScrollState, { passive: true });

  window.addEventListener('pointermove', (e) => {
    const nx = (e.clientX / Math.max(1, viewportW)) * 2 - 1;
    const ny = (e.clientY / Math.max(1, viewportH)) * 2 - 1;
    pointerParallaxX = THREE.MathUtils.clamp(nx, -1, 1);
    pointerParallaxY = THREE.MathUtils.clamp(ny, -1, 1);
  }, { passive: true });

  function syncColorScheme() {
    if (isDetailMode) {
      applyDetailTheme(activeDetailThemeId, true);
    } else {
      applyHomePalette();
    }
    requestRenderOnce();
  }

  new MutationObserver(syncColorScheme).observe(document.documentElement, {
    attributes: true,
    attributeFilter: ['data-theme', 'data-look'],
  });

  function handleResize() {
    viewportW = Math.max(1, Math.round(window.innerWidth));
    viewportH = Math.max(1, Math.round(window.innerHeight));
    isMobileViewport = viewportW < 960;
    camera.aspect = viewportW / viewportH;
    camera.fov = isMobileViewport ? 42 : 35;
    camera.position.z = isMobileViewport ? 9.0 : 8.4;
    camera.updateProjectionMatrix();
    renderer.setSize(viewportW, viewportH, false);
    if (isDetailMode) applyDetailTheme(activeDetailThemeId, true);
    updateScrollState();
    updateDetailScrollState();
    renderOneFrame();
  }

  let frameId = 0;
  let running = false;
  let lastNow = performance.now();
  let elapsed = 0;

  function shouldPause() {
    return document.hidden || reducedMotionQuery.matches;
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

    if (isDetailMode) {
      atriumGroup.visible = false;
      detailWorldGroup.visible = true;

      const cfg = DETAIL_ATMOSPHERES[activeDetailThemeId] || DETAIL_ATMOSPHERES.warm;
      const colorBlend = 1 - Math.exp(-4.0 * dt);
      beamUniforms.uColorA.value.lerp(targetBeamA, colorBlend);
      beamUniforms.uColorB.value.lerp(targetBeamB, colorBlend);
      beamUniforms.uTime.value = elapsed;
      beamUniforms.uScroll.value = THREE.MathUtils.damp(beamUniforms.uScroll.value, detailScrollProgress, 5.0, dt);
      beamUniforms.uPointer.value.x = THREE.MathUtils.damp(beamUniforms.uPointer.value.x, pointerParallaxX, 4.5, dt);
      beamUniforms.uPointer.value.y = THREE.MathUtils.damp(beamUniforms.uPointer.value.y, pointerParallaxY, 4.5, dt);

      // Subtle 3D camera shift with mouse & scroll for authentic multi-plane parallax
      const camTargetX = pointerParallaxX * 0.42;
      const camTargetY = -pointerParallaxY * 0.24;
      const camTargetZ = (isMobileViewport ? 9.0 : 8.4) - detailScrollProgress * 0.55;
      camera.position.x = THREE.MathUtils.damp(camera.position.x, camTargetX, 4.2, dt);
      camera.position.y = THREE.MathUtils.damp(camera.position.y, camTargetY, 4.2, dt);
      camera.position.z = THREE.MathUtils.damp(camera.position.z, camTargetZ, 4.0, dt);

      // Keep volumetric curtain centered behind camera view
      beamPlane.position.x = camera.position.x * 0.35;
      beamPlane.position.y = camera.position.y * 0.35;

      // Update 3D Bokeh / Starfield / Embers positions
      const posAttr = detailParticlesGeo.getAttribute('position');
      const scrollShiftY = detailScrollProgress * 3.8;

      for (let i = 0; i < PARTICLE_COUNT; i += 1) {
        const m = particleMeta[i];
        let x = m.x;
        let y = m.y;
        let z = m.z;

        if (cfg.mode === 'embers') {
          // Rising warm embers drifting upward through dark cinema air
          const rise = (elapsed * cfg.speed * m.speed + m.phase) % 10.5;
          y = -5.25 + ((m.y + 5.25 + rise + scrollShiftY) % 10.5);
          x = m.x + Math.sin(elapsed * 0.8 + m.phase) * cfg.drift;
        } else if (cfg.mode === 'stars') {
          // Deep IMAX starfield gently drifting in 3D Z-space
          y = -5.0 + ((m.y + 5.0 + scrollShiftY * 0.45 + elapsed * 0.04) % 10.0);
          x = m.x + Math.sin(elapsed * 0.18 + m.phase) * 0.08;
        } else if (cfg.mode === 'bokeh') {
          // Floating luminous spirit/sakura bokeh orbs
          const floatUp = (elapsed * cfg.speed * m.speed + m.phase) % 10.5;
          y = -5.25 + ((m.y + 5.25 + floatUp + scrollShiftY * 0.7) % 10.5);
          x = m.x + Math.cos(elapsed * 0.52 + m.phase) * (cfg.drift * 1.15);
        } else {
          // 35mm cinema sunlit dust motes suspended in air
          y = -5.0 + ((m.y + 5.0 + scrollShiftY * 0.65 + Math.sin(elapsed * 0.26 + m.phase) * 0.35) % 10.0);
          x = m.x + Math.sin(elapsed * 0.34 + m.phase) * cfg.drift;
        }

        posAttr.setXYZ(i, x, y, z);
      }
      posAttr.needsUpdate = true;
      return;
    }

    // Home & Catalog Background: Rotating 3D Orbital Rings + Subtle Ambient Dust
    detailWorldGroup.visible = false;
    atriumGroup.visible = true;

    camera.position.y = THREE.MathUtils.damp(camera.position.y, -docScrollProgress * 9.8, 5.0, dt);
    camera.position.x = THREE.MathUtils.damp(camera.position.x, pointerParallaxX * 0.32, 4.2, dt);
    camera.position.z = THREE.MathUtils.damp(camera.position.z, isMobileViewport ? 9.2 : 8.4, 4.0, dt);

    // Smooth gyroscopic 3D ring orbital motion + subtle pointer responsiveness
    for (const item of orbitalClusters) {
      const { group, baseX, baseY, speed, phase } = item;
      const { outerRing, midRing, innerRing, haloRing } = group.userData;
      const t = elapsed * speed + phase;

      group.position.x = baseX + Math.sin(t * 0.28) * 0.22 + pointerParallaxX * 0.18;
      group.position.y = baseY + Math.cos(t * 0.22) * 0.18 - pointerParallaxY * 0.14;

      outerRing.rotation.x += dt * 0.14 * speed;
      outerRing.rotation.y += dt * 0.24 * speed;
      outerRing.rotation.z += dt * 0.08 * speed;

      midRing.rotation.x -= dt * 0.21 * speed;
      midRing.rotation.y += dt * 0.17 * speed;
      midRing.rotation.z -= dt * 0.12 * speed;

      innerRing.rotation.x += dt * 0.28 * speed;
      innerRing.rotation.y -= dt * 0.31 * speed;

      haloRing.rotation.z += dt * 0.09 * speed;
      haloRing.rotation.y -= dt * 0.11 * speed;
    }

    const posAttr = homeDustGeo.getAttribute('position');
    for (let i = 0; i < HOME_DUST_COUNT; i += 1) {
      const m = homeDustMeta[i];
      posAttr.setXYZ(
        i,
        m.x + Math.sin(elapsed * 0.32 + m.phase) * 0.12,
        m.y + Math.cos(elapsed * 0.28 + m.phase) * 0.14,
        m.z
      );
    }
    posAttr.needsUpdate = true;
  }

  function renderOneFrame() {
    camera.lookAt(camera.position.x * 0.15, camera.position.y * 0.15, 0);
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

  applyHomePalette();
  handleResize();
  window.addEventListener('resize', handleResize, { passive: true });

  window.addEventListener('flimfy:details-open', (event) => {
    enterDetailWorld(event?.detail?.movie || window.__flimfyActiveDetailMovie || null);
  });

  window.addEventListener('flimfy:details-close', () => {
    exitDetailWorld();
  });

  if (detailsPage && 'MutationObserver' in window) {
    new MutationObserver(() => {
      const open = detailsPage.classList.contains('open');
      if (open && !isDetailMode) enterDetailWorld(window.__flimfyActiveDetailMovie || null);
      else if (!open && isDetailMode) exitDetailWorld();
    }).observe(detailsPage, { attributes: true, attributeFilter: ['class'] });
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
      isDetailMode,
      activeDetailThemeId,
      docScrollProgress: Number(docScrollProgress.toFixed(3)),
      detailScrollProgress: Number(detailScrollProgress.toFixed(3)),
      cameraY: Number(camera.position.y.toFixed(2)),
      detailWorldVisible: detailWorldGroup.visible,
    }),
  };

  if (detailsPage?.classList.contains('open')) {
    enterDetailWorld(window.__flimfyActiveDetailMovie || null);
  }

  startLoop();
})();
