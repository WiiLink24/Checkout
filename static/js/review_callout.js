import * as THREE from "./three.module.js";
import { loadGif } from "./gifplayer.js";

const NAMES = [
  "01_Super_Mario_Galaxy", "02_Sonic_Colors", "03_Pikmin_2", "04_Pikmin",
  "05_Mario_Sports_Mix", "06_Mario_Party_8",
  "08_Xenoblade_Chronicles", "09_New_Super_Mario_Bros_Wii", "10_Punch-Out",
  "11_Endless_Ocean", "12_Mario_Kart_Wii", "13_Babysitting_Mama", "14_Wii_Music",
  "15_Wii_Sports", "16_Super_Paper_Mario", "17_Wii_Fit", "18_Mario_All-Stars_25th_Anniversary",
];

const R = 9, COLS = 14, ROWS = 4;
const TW = 3.6, TH = 1.9, ROW_STEP = 2.25;
const ROW_SPEED = 0.045;
const SWAP_EVERY = 5;
const CHANGES_PER_CYCLE = 12;
const FADE = 0.45;
const MOUSE_RANGE = Math.PI * 0.5;

let playersPromise = null;
function getPlayers() {
  if (!playersPromise) {
    playersPromise = Promise.all(
      NAMES.map((n) => loadGif(`/static/pillar/${n}.gif`))
    );
  }
  return playersPromise;
}

function boot(section) {
  if (section.dataset.wifilmBooted) return;
  section.dataset.wifilmBooted = "1";

  const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
  let visible = false, started = false;

  const io = new IntersectionObserver((entries) => {
    visible = entries[0].isIntersecting;
    if (visible && !started) {
      started = true;
      start();
    }
  }, { rootMargin: "200px" });
  io.observe(section);

  async function start() {
    const players = await getPlayers();
    const entries = players.map((p) => {
      const tex = new THREE.CanvasTexture(p.canvas);
      tex.colorSpace = THREE.SRGBColorSpace;
      tex.generateMipmaps = false;
      tex.minFilter = THREE.LinearFilter;
      tex.anisotropy = 4;
      return { p, tex, frame: -1, wanted: false };
    });

    const stage = section.querySelector(".wifilm-stage");
    if (!stage) return;

    const renderer = new THREE.WebGLRenderer({ alpha: true, antialias: true });
    renderer.setPixelRatio(Math.min(devicePixelRatio, 1.5));
    renderer.setClearColor(0x000000, 0);
    stage.appendChild(renderer.domElement);

    const scene = new THREE.Scene();
    const camera = new THREE.PerspectiveCamera(68, 1, 0.1, 100);
    camera.lookAt(0, 0, 1);

    const geo = new THREE.PlaneGeometry(TW, TH);
    const tiles = [], grid = [];
    for (let r = 0; r < ROWS; r++) {
      for (let c = 0; c < COLS; c++) {
        const mat = new THREE.MeshBasicMaterial({
          transparent: true,
          depthWrite: false,
          toneMapped: false,
        });
        const m = new THREE.Mesh(geo, mat);
        m.position.y = (r - (ROWS - 1) / 2) * ROW_STEP;
        scene.add(m);
        const entry = entries[(r * COLS + c) % entries.length];
        const t = { m, col: c, row: r, entry, a: 0, state: "on", t: FADE, delay: 0 };
        mat.map = entry.tex;
        tiles.push(t);
        grid.push(t);
      }
    }

    function pick(t) {
      const used = new Set([t.entry]);
      for (const [dr, dc] of [[0, 1], [0, -1], [1, 0], [-1, 0]]) {
        const n = grid[((t.row + dr + ROWS) % ROWS) * COLS + ((t.col + dc + COLS) % COLS)];
        used.add(n.entry);
      }
      let e;
      do {
        e = entries[Math.floor(Math.random() * entries.length)];
      } while (used.has(e));
      return e;
    }

    const slot = (Math.PI * 2) / COLS;
    const rowOff = new Float32Array(ROWS);
    let extra = 0, mouseTarget = 0, swapClock = 0;

    section.addEventListener("pointermove", (e) => {
      const r = section.getBoundingClientRect();
      mouseTarget = ((e.clientX - r.left) / r.width - 0.5) * MOUSE_RANGE;
    });

    const resize = () => {
      const w = section.clientWidth, h = section.clientHeight;
      if (!w || !h) return;
      renderer.setSize(w, h, false);
      camera.aspect = w / h;
      camera.updateProjectionMatrix();
    };
    new ResizeObserver(resize).observe(section);
    resize();

    const hfov = () => 2 * Math.atan(Math.tan((camera.fov * Math.PI) / 360) * camera.aspect);
    const clock = new THREE.Clock();

    function frame() {
      requestAnimationFrame(frame);
      const dt = Math.min(clock.getDelta(), 0.05);
      if (!visible) return;

      if (!reduce) {
        extra += (mouseTarget - extra) * Math.min(1, dt * 3);
        for (let r = 0; r < ROWS; r++) rowOff[r] += ROW_SPEED * (r % 2 ? -1 : 1) * dt;

        swapClock += dt;
        if (swapClock >= SWAP_EVERY) {
          swapClock -= SWAP_EVERY;
          const pool = tiles.filter((t) => t.state === "on");
          for (let k = 0; k < CHANGES_PER_CYCLE && pool.length; k++) {
            const t = pool.splice(Math.floor(Math.random() * pool.length), 1)[0];
            t.state = "hold";
            t.t = 0;
            t.delay = Math.random() * (SWAP_EVERY - 2 * FADE);
          }
        }
      }

      const base = extra;
      for (const t of tiles) {
        const a = base + rowOff[t.row] + t.col * slot;
        t.a = a;
        t.m.position.set(Math.sin(a) * R, t.m.position.y, Math.cos(a) * R);
        t.m.rotation.y = a + Math.PI;

        if (t.state === "hold") {
          t.delay -= dt;
          if (t.delay <= 0) {
            t.state = "out";
            t.t = 0;
          }
        } else if (t.state === "out") {
          t.t += dt;
          t.m.material.opacity = Math.max(0, 1 - t.t / FADE);
          if (t.t >= FADE) {
            t.state = "in";
            t.t = 0;
            t.entry = pick(t);
            t.m.material.map = t.entry.tex;
            if (t.entry.p.i < 0) t.entry.p.step();
            if (t.entry.frame !== t.entry.p.i) {
              t.entry.tex.needsUpdate = true;
              t.entry.frame = t.entry.p.i;
            }
          }
        } else {
          t.t += dt;
          t.m.material.opacity = Math.min(1, t.t / FADE);
          if (t.t >= FADE) t.state = "on";
        }
      }

      const limit = hfov() / 2 + 0.3;
      for (const e of entries) e.wanted = false;
      for (const t of tiles) {
        let d = t.a % (Math.PI * 2);
        if (d > Math.PI) d -= Math.PI * 2;
        else if (d < -Math.PI) d += Math.PI * 2;
        if (Math.abs(d) < limit) t.entry.wanted = true;
      }

      const now = performance.now();
      for (const e of entries) {
        if (!e.wanted) continue;
        e.p.tick(now);
        if (e.frame !== e.p.i) {
          e.tex.needsUpdate = true;
          e.frame = e.p.i;
        }
      }

      renderer.render(scene, camera);
    }
    frame();
  }
}

document.querySelectorAll(".wifilm-pillar").forEach(boot);
