// 1. Two-state light/dark color-scheme toggle with system-preference reset & cross-tab sync
const STORAGE_KEY = 'color-scheme';
const colorSchemeMeta = document.querySelector('meta[name="color-scheme"]');
const darkQuery = window.matchMedia('(prefers-color-scheme: dark)');

function getRenderedScheme() {
  const explicit = colorSchemeMeta?.content;
  if (explicit === 'light' || explicit === 'dark') return explicit;
  return darkQuery.matches ? 'dark' : 'light';
}

function applyScheme(scheme) {
  if (!colorSchemeMeta) return;
  const systemScheme = darkQuery.matches ? 'dark' : 'light';
  try {
    if (scheme === systemScheme) {
      localStorage.removeItem(STORAGE_KEY);
      colorSchemeMeta.content = 'light dark';
    } else {
      localStorage.setItem(STORAGE_KEY, scheme);
      colorSchemeMeta.content = scheme;
    }
  } catch {
    colorSchemeMeta.content = scheme;
  }
}

document.querySelector('[data-theme-toggle]')?.addEventListener('click', () => {
  const next = getRenderedScheme() === 'dark' ? 'light' : 'dark';
  applyScheme(next);
});

window.addEventListener('storage', (event) => {
  if (event.key !== STORAGE_KEY || !colorSchemeMeta) return;
  const val = event.newValue;
  colorSchemeMeta.content = val === 'light' || val === 'dark' ? val : 'light dark';
});

// 2. Accessible copy buttons (Invoker Commands + progressive fallback)
const copyTimers = new WeakMap();

async function handleCopyButton(button) {
  const targetId = button.getAttribute('commandfor');
  const source = targetId ? document.getElementById(targetId) : null;
  const tip = button.closest('.copy')?.querySelector('.tip');
  if (!source) return;

  const text = source.textContent ?? '';
  let ok = false;
  try {
    await navigator.clipboard.writeText(text);
    ok = true;
  } catch {
    ok = false;
  }

  const prevTimer = copyTimers.get(button);
  if (prevTimer) clearTimeout(prevTimer);

  delete button.dataset.copied;
  delete button.dataset.failed;
  button.dataset[ok ? 'copied' : 'failed'] = '';

  if (tip) {
    const label = ok ? 'Copied!' : 'Copy failed';
    // Append a non-breaking space when repeating identical text so VoiceOver re-announces it
    tip.textContent = tip.textContent === label ? `${label}\u00A0` : label;
  }

  copyTimers.set(
    button,
    setTimeout(() => {
      delete button.dataset.copied;
      delete button.dataset.failed;
    }, 2000),
  );
}

if ('CommandEvent' in window) {
  document.addEventListener(
    'command',
    (event) => {
      if (event.command !== '--copy') return;
      const button = event.source;
      if (button instanceof HTMLButtonElement) {
        void handleCopyButton(button);
      }
    },
    true,
  );
} else {
  document.addEventListener('click', (event) => {
    const button = event.target instanceof Element ? event.target.closest('button[command="--copy"]') : null;
    if (button instanceof HTMLButtonElement) {
      void handleCopyButton(button);
    }
  });
}

// 3. Accessible ARIA tabs for the code showcase
for (const root of document.querySelectorAll('[data-tabs]')) {
  const tabs = [...root.querySelectorAll('[role="tab"]')];
  const panels = [...root.querySelectorAll('[role="tabpanel"]')];

  function activateTab(tab, focus = false) {
    const targetId = tab.getAttribute('aria-controls');
    for (const item of tabs) {
      const selected = item === tab;
      item.setAttribute('aria-selected', String(selected));
      item.tabIndex = selected ? 0 : -1;
    }
    for (const panel of panels) {
      panel.hidden = panel.id !== targetId;
    }
    if (focus) tab.focus();
  }

  for (const tab of tabs) {
    tab.addEventListener('click', () => activateTab(tab));
    tab.addEventListener('keydown', (event) => {
      const idx = tabs.indexOf(tab);
      if (event.key === 'ArrowRight') {
        event.preventDefault();
        activateTab(tabs[(idx + 1) % tabs.length], true);
      } else if (event.key === 'ArrowLeft') {
        event.preventDefault();
        activateTab(tabs[(idx - 1 + tabs.length) % tabs.length], true);
      } else if (event.key === 'Home') {
        event.preventDefault();
        activateTab(tabs[0], true);
      } else if (event.key === 'End') {
        event.preventDefault();
        activateTab(tabs[tabs.length - 1], true);
      }
    });
  }
}

// 4. Interactive benchmark bar switcher
const BENCHMARKS = {
  plain: {
    title: 'Plain Consume (256 B, RDY 200)',
    note: 'Higher is better · sustained uncompressed consume throughput',
    badge: '4.6× vs 0.13 · 4.3× vs go-nsq',
    rows: [
      { label: 'nsqjs@1.0 · Deno', value: '570k msg/s', pct: 100, kind: 'winner' },
      { label: 'nsqjs@1.0 · Node 24', value: '544k msg/s', pct: 95.4, kind: 'normal' },
      { label: 'nsqjs@1.0 · Bun', value: '445k msg/s', pct: 78.1, kind: 'normal' },
      { label: 'go-nsq v1.1 · Go 1.27', value: '134k msg/s', pct: 23.5, kind: 'go' },
      { label: 'nsqjs@0.13 · Node', value: '124k msg/s', pct: 21.8, kind: 'baseline' },
    ],
  },
  pub: {
    title: 'Pipelined PUB (256 B, 100 concurrent)',
    note: 'Higher is better · concurrent single-message publishing',
    badge: '2.0× vs 0.13 · 2.2× vs go-nsq',
    rows: [
      { label: 'nsqjs@1.0 · Bun', value: '195k msg/s', pct: 100, kind: 'winner' },
      { label: 'nsqjs@1.0 · Node 24', value: '188k msg/s', pct: 96.4, kind: 'normal' },
      { label: 'nsqjs@1.0 · Deno', value: '171k msg/s', pct: 87.7, kind: 'normal' },
      { label: 'nsqjs@0.13 · Node', value: '97k msg/s', pct: 49.7, kind: 'baseline' },
      { label: 'go-nsq v1.1 · Go 1.27', value: '90k msg/s', pct: 46.2, kind: 'go' },
    ],
  },
  mpub: {
    title: 'Batched MPUB (256 B × 100)',
    note: 'Higher is better · explicitly batched multi-message publish',
    badge: '3.8× vs 0.13 · ~93% of go-nsq',
    rows: [
      { label: 'go-nsq v1.1 · Go 1.27', value: '1.14M msg/s', pct: 100, kind: 'go' },
      { label: 'nsqjs@1.0 · Node 24', value: '1.06M msg/s', pct: 93.0, kind: 'winner' },
      { label: 'nsqjs@1.0 · Bun', value: '966k msg/s', pct: 84.7, kind: 'normal' },
      { label: 'nsqjs@1.0 · Deno', value: '920k msg/s', pct: 80.7, kind: 'normal' },
      { label: 'nsqjs@0.13 · Node', value: '281k msg/s', pct: 24.6, kind: 'baseline' },
    ],
  },
  rtt: {
    title: 'End-to-End RTT (p50 / p99)',
    note: 'Lower is better · publish-to-receive round-trip latency',
    badge: '58 µs p50 (go-nsq: 60 µs)',
    rows: [
      { label: 'nsqjs@1.0 · Bun', value: '58 / 101 µs', pct: 80.6, kind: 'winner' },
      { label: 'go-nsq v1.1 · Go 1.27', value: '60 / 109 µs', pct: 83.3, kind: 'go' },
      { label: 'nsqjs@1.0 · Node 24', value: '61 / 113 µs', pct: 84.7, kind: 'normal' },
      { label: 'nsqjs@1.0 · Deno', value: '63 / 109 µs', pct: 87.5, kind: 'normal' },
      { label: 'nsqjs@0.13 · Node', value: '72 / 133 µs', pct: 100, kind: 'baseline' },
    ],
  },
  snappy: {
    title: 'Snappy Consume (1 KB JSON)',
    note: 'Higher is better · pure-TS Snappy vs go-nsq & legacy snappylib',
    badge: '11.4× vs 0.13 · 8.4× vs go-nsq',
    rows: [
      { label: 'nsqjs@1.0 · Node 24', value: '268k msg/s', pct: 100, kind: 'winner' },
      { label: 'nsqjs@1.0 · Deno', value: '235k msg/s', pct: 87.7, kind: 'normal' },
      { label: 'nsqjs@1.0 · Bun', value: '220k msg/s', pct: 82.1, kind: 'normal' },
      { label: 'go-nsq v1.1 · Go 1.27', value: '32k msg/s', pct: 11.9, kind: 'go' },
      { label: 'nsqjs@0.13 · Node', value: '23k msg/s', pct: 8.6, kind: 'baseline' },
    ],
  },
  deflate: {
    title: 'Deflate Consume (1 KB JSON)',
    note: 'Higher is better · streaming raw Deflate',
    badge: '7.1× vs 0.13 · 4.8× vs go-nsq',
    rows: [
      { label: 'nsqjs@1.0 · Deno', value: '206k msg/s', pct: 100, kind: 'winner' },
      { label: 'nsqjs@1.0 · Node 24', value: '193k msg/s', pct: 93.7, kind: 'normal' },
      { label: 'nsqjs@1.0 · Bun', value: '186k msg/s', pct: 90.3, kind: 'normal' },
      { label: 'go-nsq v1.1 · Go 1.27', value: '43k msg/s', pct: 20.9, kind: 'go' },
      { label: 'nsqjs@0.13 · Node', value: '29k msg/s', pct: 14.1, kind: 'baseline' },
    ],
  },
};

const benchRoot = document.querySelector('[data-bench]');
if (benchRoot) {
  const buttons = [...benchRoot.querySelectorAll('[data-bench-key]')];
  const titleEl = document.getElementById('bench-chart-title');
  const noteEl = document.getElementById('bench-chart-note');
  const badgeEl = document.getElementById('bench-chart-badge');
  const barsEl = document.getElementById('bench-bars');

  function renderBench(key) {
    const data = BENCHMARKS[key];
    if (!data || !titleEl || !noteEl || !badgeEl || !barsEl) return;

    titleEl.textContent = data.title;
    noteEl.textContent = data.note;
    badgeEl.textContent = data.badge;

    barsEl.replaceChildren(
      ...data.rows.map((row) => {
        const rowEl = document.createElement('div');
        rowEl.className = 'bar-row';

        const metaEl = document.createElement('div');
        metaEl.className = 'bar-meta';

        const labelEl = document.createElement('span');
        labelEl.className = 'bar-label';
        labelEl.textContent = row.label;

        const valueEl = document.createElement('span');
        valueEl.className = 'bar-value';
        valueEl.textContent = row.value;

        metaEl.append(labelEl, valueEl);

        const trackEl = document.createElement('div');
        trackEl.className = 'bar-track';

        const fillEl = document.createElement('div');
        fillEl.className =
          row.kind === 'winner'
            ? 'bar-fill is-winner'
            : row.kind === 'go'
              ? 'bar-fill is-go'
              : row.kind === 'baseline'
                ? 'bar-fill is-baseline'
                : 'bar-fill';
        fillEl.style.inlineSize = `${row.pct}%`;

        trackEl.append(fillEl);
        rowEl.append(metaEl, trackEl);
        return rowEl;
      }),
    );

    for (const btn of buttons) {
      const active = btn.dataset.benchKey === key;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-pressed', String(active));
    }
  }

  for (const btn of buttons) {
    btn.addEventListener('click', () => {
      if (btn.dataset.benchKey) renderBench(btn.dataset.benchKey);
    });
  }
}

// 5. Filterable configuration reference table
const configFilter = document.querySelector('[data-config-filter]');
const configTable = document.querySelector('[data-config-table]');
if (configFilter && configTable) {
  const filterButtons = [...configFilter.querySelectorAll('[data-filter]')];
  const rows = [...configTable.querySelectorAll('tbody tr')];

  function applyConfigFilter(category) {
    for (const row of rows) {
      const cats = (row.dataset.cat ?? '').split(/\s+/);
      row.hidden = category !== 'all' && !cats.includes(category);
    }
    for (const btn of filterButtons) {
      const active = btn.dataset.filter === category;
      btn.classList.toggle('is-active', active);
      btn.setAttribute('aria-pressed', String(active));
    }
  }

  for (const btn of filterButtons) {
    btn.addEventListener('click', () => {
      if (btn.dataset.filter) applyConfigFilter(btn.dataset.filter);
    });
  }
}

// 6. Live GitHub star count refresh (cached 1h in sessionStorage, static fallback in HTML)
const starEls = [...document.querySelectorAll('[data-gh-stars]')];
if (starEls.length > 0) {
  const STARS_CACHE_KEY = 'nsqjs-gh-stars';
  const STARS_TTL_MS = 60 * 60 * 1000;
  const compactFmt = new Intl.NumberFormat('en', { notation: 'compact', maximumFractionDigits: 1 });

  function renderStars(count) {
    if (typeof count !== 'number' || !Number.isFinite(count) || count <= 0) return;
    const text = count >= 1000 ? compactFmt.format(count) : String(Math.trunc(count));
    for (const el of starEls) el.textContent = text;
  }

  let cached = null;
  try {
    const raw = sessionStorage.getItem(STARS_CACHE_KEY);
    if (raw) cached = JSON.parse(raw);
  } catch {}

  if (cached && typeof cached.count === 'number' && Date.now() - cached.at < STARS_TTL_MS) {
    renderStars(cached.count);
  } else {
    fetch('https://api.github.com/repos/dudleycarr/nsqjs', {
      headers: { Accept: 'application/vnd.github+json' },
    })
      .then((res) => (res.ok ? res.json() : null))
      .then((data) => {
        if (data && typeof data.stargazers_count === 'number') {
          renderStars(data.stargazers_count);
          try {
            sessionStorage.setItem(
              STARS_CACHE_KEY,
              JSON.stringify({ count: data.stargazers_count, at: Date.now() }),
            );
          } catch {}
        }
      })
      .catch(() => {
        // Keep static fallback count silently when offline or rate-limited
      });
  }
}

// 7. Organic NSQ topology message flow (multicast fan-out + round-robin consumer delivery with natural jitter)
const packetLayer = document.querySelector('[data-topo-packets]');
const reducedMotion = window.matchMedia('(prefers-reduced-motion: reduce)');

if (packetLayer && !reducedMotion.matches) {
  const SVG_NS = 'http://www.w3.org/2000/svg';
  const pathById = (id) => {
    const el = document.getElementById(id);
    return el instanceof SVGPathElement ? { el, len: el.getTotalLength() } : null;
  };

  const fanoutPaths = [
    { path: pathById('topo-t-c1'), channel: 0, baseMs: 1150 },
    { path: pathById('topo-t-c2'), channel: 1, baseMs: 1450 },
    { path: pathById('topo-t-c3'), channel: 2, baseMs: 1750 },
  ];
  const billingConsumers = [
    { path: pathById('topo-c1-h1'), hex: document.getElementById('topo-hex-1') },
    { path: pathById('topo-c1-h2'), hex: document.getElementById('topo-hex-2') },
    { path: pathById('topo-c1-h3'), hex: document.getElementById('topo-hex-3') },
  ];
  const metricsConsumer = { path: pathById('topo-c2-h4'), hex: document.getElementById('topo-hex-4') };
  const archiveConsumer = { path: pathById('topo-c3-h5'), hex: document.getElementById('topo-hex-5') };

  const active = [];
  const hexTimers = new WeakMap();
  let billingRR = 0;
  let nextWaveAt = 0;
  let burstLeft = 0;
  let rafId = 0;

  function jitter(base, spread) {
    return base + (Math.random() * 2 - 1) * spread;
  }

  function pulseHex(hex) {
    if (!hex) return;
    const prev = hexTimers.get(hex);
    if (prev) clearTimeout(prev);
    hex.classList.add('is-hit');
    hexTimers.set(
      hex,
      setTimeout(() => hex.classList.remove('is-hit'), 360),
    );
  }

  function spawnPacket(route, durMs, startTime, isAlt, onArrive) {
    if (!route?.path) return;
    const dot = document.createElementNS(SVG_NS, 'circle');
    dot.setAttribute('r', '3.8');
    dot.setAttribute('class', isAlt ? 'topo-packet topo-packet-alt' : 'topo-packet');
    dot.setAttribute('opacity', '0');
    packetLayer.appendChild(dot);
    active.push({ dot, path: route.path, start: startTime, dur: durMs, onArrive });
  }

  function scheduleDownstream(channel, now) {
    if (channel === 0) {
      const target = billingConsumers[billingRR % billingConsumers.length];
      billingRR++;
      const delay = jitter(260, 140);
      spawnPacket(target, jitter(1450, 320), now + delay, true, () => pulseHex(target.hex));
    } else if (channel === 1) {
      const delay = jitter(340, 180);
      spawnPacket(metricsConsumer, jitter(1650, 380), now + delay, false, () => pulseHex(metricsConsumer.hex));
    } else {
      const delay = jitter(480, 220);
      spawnPacket(archiveConsumer, jitter(1950, 420), now + delay, false, () => pulseHex(archiveConsumer.hex));
    }
  }

  function spawnTopicWave(now) {
    for (const leg of fanoutPaths) {
      const dur = jitter(leg.baseMs, 180);
      spawnPacket({ path: leg.path }, dur, now, false, (t) => scheduleDownstream(leg.channel, t));
    }

    // Mix occasional short bursts (2-3 rapid messages) with calmer lulls
    if (burstLeft > 0) {
      burstLeft--;
      nextWaveAt = now + jitter(700, 220);
    } else if (Math.random() < 0.34) {
      burstLeft = Math.random() < 0.5 ? 1 : 2;
      nextWaveAt = now + jitter(760, 220);
    } else {
      nextWaveAt = now + jitter(2400, 1100);
    }
  }

  function tick(now) {
    if (document.hidden || reducedMotion.matches) {
      rafId = 0;
      return;
    }

    if (nextWaveAt === 0) nextWaveAt = now + 200;
    if (now >= nextWaveAt && active.length < 28) {
      spawnTopicWave(now);
    }

    for (let i = active.length - 1; i >= 0; i--) {
      const p = active[i];
      if (now < p.start) continue;
      const t = (now - p.start) / p.dur;
      if (t >= 1) {
        p.dot.remove();
        active.splice(i, 1);
        if (p.onArrive) p.onArrive(now);
        continue;
      }
      const pt = p.path.el.getPointAtLength(t * p.path.len);
      p.dot.setAttribute('cx', pt.x.toFixed(1));
      p.dot.setAttribute('cy', pt.y.toFixed(1));
      const fade = t < 0.12 ? t / 0.12 : t > 0.86 ? (1 - t) / 0.14 : 1;
      p.dot.setAttribute('opacity', (fade * 0.9).toFixed(2));
    }

    rafId = requestAnimationFrame(tick);
  }

  function start() {
    if (!rafId && !document.hidden && !reducedMotion.matches) {
      nextWaveAt = 0;
      rafId = requestAnimationFrame(tick);
    }
  }

  document.addEventListener('visibilitychange', () => {
    if (!document.hidden) start();
  });

  reducedMotion.addEventListener('change', (e) => {
    if (e.matches) {
      if (rafId) cancelAnimationFrame(rafId);
      rafId = 0;
      for (const p of active) p.dot.remove();
      active.length = 0;
    } else {
      start();
    }
  });

  start();
}

// 8. Instant client-side symbol filter on api.html
const apiFilter = document.querySelector('[data-api-filter]');
const apiContent = document.querySelector('[data-api-content]');
if (apiFilter instanceof HTMLInputElement && apiContent) {
  const sections = [...apiContent.querySelectorAll('[data-api-section]')];
  const emptyMsg = apiContent.querySelector('[data-api-empty]');

  apiFilter.addEventListener('input', () => {
    const q = apiFilter.value.trim().toLowerCase();
    let visibleSections = 0;

    for (const section of sections) {
      const entries = [...section.querySelectorAll('[data-api-entry]')];
      let visibleEntries = 0;

      for (const entry of entries) {
        const match = !q || (entry.textContent ?? '').toLowerCase().includes(q);
        entry.hidden = !match;
        if (match) visibleEntries++;
      }

      const sectionTitleMatch =
        !q || (section.querySelector('h2')?.textContent ?? '').toLowerCase().includes(q);
      if (sectionTitleMatch && visibleEntries === 0) {
        for (const entry of entries) entry.hidden = false;
        visibleEntries = entries.length;
      }

      section.hidden = visibleEntries === 0;
      if (visibleEntries > 0) visibleSections++;
    }

    if (emptyMsg) emptyMsg.hidden = visibleSections > 0;
  });
}




