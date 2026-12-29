const state = {
  view: 'runs',
  subTab: 'graph',
  runs: [],
  runsNextPageToken: null,
  runStatusFilter: '',
  runsGroupBy: 'family',
  collapsedFamilies: new Set(),
  selectedWorkflowId: null,
  selectedRunId: null,
  runDetail: null,
  selectedTaskId: null,
  taskStatusFilter: '',
  resources: [],
  backfills: [],
  schedules: [],
  layoutDir: 'LR', // 'LR' (upstream -> root) or 'TB' (root -> upstream)
  transform: { x: 40, y: 40, k: 1 },
  lastLayoutKey: null,
  nodeCoords: {},
  pollMs: 2000,
  pollTimer: null,
  editingRmId: null,
  editingRmOriginalPools: new Set(),
  detailReqSeq: 0,
  closedCache: new Map(),
  readOnly: false,
  sidebarWidth: 340,
  summaryVerbose: false,
};

const NODE_W = 246;
const NODE_H = 92;

function esc(str) {
  return String(str ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(showToast._t);
  showToast._t = setTimeout(() => el.classList.remove('show'), 2200);
}

function copyText(text, label) {
  if (!text) return;
  navigator.clipboard?.writeText(text).then(() => showToast(label || 'Copied'));
}

function formatDuration(startIso, endIso) {
  if (!startIso) return '—';
  const start = new Date(startIso).getTime();
  const end = endIso ? new Date(endIso).getTime() : Date.now();
  const ms = Math.max(0, end - start);
  if (ms < 1000) return `${ms}ms`;
  const secs = ms / 1000;
  if (secs < 60) return `${secs.toFixed(1)}s`;
  const mins = Math.floor(secs / 60);
  const remS = Math.floor(secs % 60);
  if (mins < 60) return `${mins}m ${remS}s`;
  const hrs = Math.floor(mins / 60);
  return `${hrs}h ${mins % 60}m`;
}

function formatRelTime(iso) {
  if (!iso) return '';
  const diff = Math.max(0, Math.floor((Date.now() - new Date(iso).getTime()) / 1000));
  if (diff < 5) return 'just now';
  if (diff < 60) return `${diff}s ago`;
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
  return `${Math.floor(diff / 86400)}d ago`;
}

function formatParamsInline(params) {
  if (!params || typeof params !== 'object') return '';
  const entries = Object.entries(params).sort(([a], [b]) => a.localeCompare(b));
  if (!entries.length) return '()';
  return entries.map(([k, v]) => `${k}=${JSON.stringify(v)}`).join(', ');
}

const PREFS_KEY = 'gooigi-ui-prefs';
const LEGACY_PREFS_KEY = 'tl-ui-prefs';

function loadPrefs() {
  let prefs = {};
  try {
    const raw = localStorage.getItem(PREFS_KEY) || localStorage.getItem(LEGACY_PREFS_KEY);
    if (raw) prefs = JSON.parse(raw) || {};
  } catch (_) {}

  // Backwards compatibility with legacy theme keys
  if (!prefs.theme) {
    try {
      const legacyTheme = localStorage.getItem('gooigi-ui-theme') || localStorage.getItem('tl-ui-theme');
      if (legacyTheme === 'light' || legacyTheme === 'dark') prefs.theme = legacyTheme;
    } catch (_) {}
  }

  if (prefs.theme === 'light' || prefs.theme === 'dark') {
    document.documentElement.setAttribute('data-theme', prefs.theme);
    document.getElementById('themeBtn').textContent = prefs.theme === 'dark' ? '☀' : '☾';
  }
  if (prefs.layoutDir === 'LR' || prefs.layoutDir === 'TB') {
    state.layoutDir = prefs.layoutDir;
  }
  if ([0, 1000, 2000, 5000].includes(Number(prefs.pollMs))) {
    state.pollMs = Number(prefs.pollMs);
    document.getElementById('pollInterval').value = String(state.pollMs);
  }
  if (['graph', 'table', 'summary'].includes(prefs.subTab)) {
    state.subTab = prefs.subTab;
  }
  if (['', 'RUNNING', 'COMPLETED', 'FAILED'].includes(prefs.runStatusFilter)) {
    state.runStatusFilter = prefs.runStatusFilter;
  }
  if (prefs.runsGroupBy === 'family' || prefs.runsGroupBy === 'flat') {
    state.runsGroupBy = prefs.runsGroupBy;
  }
  const sw = Number(prefs.sidebarWidth);
  if (sw >= 260 && sw <= 560) {
    state.sidebarWidth = sw;
    const sb = document.getElementById('sidebar');
    if (sb) sb.style.width = `${sw}px`;
  }
}

function savePrefs() {
  const theme = document.documentElement.getAttribute('data-theme') || 'dark';
  const payload = {
    theme,
    layoutDir: state.layoutDir,
    pollMs: state.pollMs,
    subTab: state.subTab,
    runStatusFilter: state.runStatusFilter,
    runsGroupBy: state.runsGroupBy,
    sidebarWidth: state.sidebarWidth,
  };
  try {
    localStorage.setItem(PREFS_KEY, JSON.stringify(payload));
    localStorage.setItem('gooigi-ui-theme', theme);
  } catch (_) {}
}

function syncUrl(push = false) {
  if (state._suppressUrlSync) return;
  const params = new URLSearchParams();
  if (state.view && state.view !== 'runs') params.set('view', state.view);
  if (state.selectedWorkflowId) params.set('wf', state.selectedWorkflowId);
  if (state.selectedRunId) params.set('run', state.selectedRunId);
  if (state.selectedTaskId) params.set('task', state.selectedTaskId);
  if (state.subTab && state.subTab !== 'graph') params.set('tab', state.subTab);
  const qs = params.toString();
  const nextUrl = qs ? `${window.location.pathname}?${qs}` : window.location.pathname;
  const currentUrl = `${window.location.pathname}${window.location.search}`;
  if (nextUrl === currentUrl) return;
  try {
    if (push) window.history.pushState(null, '', nextUrl);
    else window.history.replaceState(null, '', nextUrl);
  } catch (_) {}
}

function toggleTheme() {
  const html = document.documentElement;
  const next = html.getAttribute('data-theme') === 'dark' ? 'light' : 'dark';
  html.setAttribute('data-theme', next);
  document.getElementById('themeBtn').textContent = next === 'dark' ? '☀' : '☾';
  savePrefs();
}

function switchView(view, { pushUrl = true } = {}) {
  state.view = view;
  document.querySelectorAll('.nav-tab').forEach(b => b.classList.toggle('active', b.dataset.view === view));
  document.querySelectorAll('.view-panel').forEach(p => p.classList.toggle('active', p.id === `view-${view}`));
  syncUrl(pushUrl);
  if (view === 'resources') fetchResources();
  if (view === 'backfills') fetchBackfills();
  if (view === 'schedules') fetchSchedules();
  if (view === 'runs' && state.runDetail && state.subTab === 'graph') renderGraph(false);
}

function switchSubTab(sub, { pushUrl = true, persist = true } = {}) {
  state.subTab = sub;
  document.querySelectorAll('.sub-tab').forEach(b => b.classList.toggle('active', b.dataset.sub === sub));
  const graphEl = document.getElementById('sub-graph');
  const tableEl = document.getElementById('sub-table');
  const summaryEl = document.getElementById('sub-summary');
  if (graphEl) graphEl.style.display = sub === 'graph' ? 'block' : 'none';
  if (tableEl) tableEl.style.display = sub === 'table' ? 'block' : 'none';
  if (summaryEl) summaryEl.style.display = sub === 'summary' ? 'block' : 'none';
  if (persist) savePrefs();
  syncUrl(pushUrl);
  if (sub === 'graph' && state.runDetail) renderGraph(false);
  if (sub === 'table' && state.runDetail) renderTaskTable();
}

function updateRunFilterCounts() {
  if (!state.runStatusFilter) {
    const counts = {
      '': state.runs.length,
      'RUNNING': 0,
      'COMPLETED': 0,
      'FAILED': 0,
    };
    for (const r of state.runs) {
      if (r.status in counts) counts[r.status] += 1;
    }
    state._lastFilterCounts = counts;
  } else {
    const prev = state._lastFilterCounts || { '': 0, 'RUNNING': 0, 'COMPLETED': 0, 'FAILED': 0 };
    state._lastFilterCounts = { ...prev, [state.runStatusFilter]: state.runs.length };
  }
  const counts = state._lastFilterCounts;
  document.querySelectorAll('#statusFilters .chip-count').forEach(el => {
    const key = el.dataset.countFor ?? '';
    el.textContent = String(counts[key] ?? 0);
  });
}

function setRunStatusFilter(st, { persist = true, refresh = true } = {}) {
  const changed = state.runStatusFilter !== st;
  state.runStatusFilter = st;
  document.querySelectorAll('#statusFilters .chip').forEach(c => c.classList.toggle('active', c.dataset.status === st));
  if (persist) savePrefs();
  if (refresh) {
    if (changed) {
      state.runsNextPageToken = null;
      state.runsPagesLoaded = 1;
      fetchRuns({ append: false });
    } else {
      renderRunsList();
    }
  }
}

function apiUrl(path) {
  const clean = String(path || '').replace(/^\/+/, '');
  let basePath = window.location.pathname || '/';
  if (!basePath.endsWith('/')) {
    const idx = basePath.lastIndexOf('/');
    basePath = idx >= 0 ? basePath.slice(0, idx + 1) : '/';
  }
  return `${basePath}${clean}`;
}

async function fetchJson(url, opts) {
  const init = opts ? { ...opts } : {};
  init.headers = { 'X-Gooigi-Request': '1', ...(init.headers || {}) };
  const target = /^https?:\/\//i.test(url) ? url : apiUrl(url);
  const resp = await fetch(target, init);
  const data = await resp.json().catch(() => ({}));
  if (!resp.ok) throw new Error(data.error || `HTTP ${resp.status}`);
  return data;
}

function applyReadOnlyUi() {
  const ro = Boolean(state.readOnly);
  const badge = document.getElementById('readOnlyBadge');
  if (badge) badge.style.display = ro ? 'inline-flex' : 'none';
  for (const id of ['triggerTaskBtn', 'rerunBtn', 'forceRerunBtn', 'cloneRunBtn', 'trigInspectBtn']) {
    const el = document.getElementById(id);
    if (el) el.style.display = ro ? 'none' : '';
  }
  if (ro) {
    const cancelBtn = document.getElementById('cancelRunBtn');
    if (cancelBtn) cancelBtn.style.display = 'none';
  }
  if (state.view === 'resources' && state.resources?.length) renderResources();
  else if (state.view === 'backfills' && state.backfills?.length) renderBackfills();
  else if (state.view === 'schedules' && state.schedules?.length) renderSchedules();
}

async function fetchHealth() {
  try {
    const h = await fetchJson('/api/ready');
    if (h.version) document.getElementById('versionTag').textContent = `v${h.version}`;
    state.readOnly = Boolean(h.read_only);
    applyReadOnlyUi();
    document.getElementById('connDot').classList.remove('err');
    document.getElementById('connText').textContent = `${h.namespace}`;
  } catch (err) {
    document.getElementById('connDot').classList.add('err');
    document.getElementById('connText').textContent = 'disconnected';
    try {
      const liveness = await fetchJson('/api/health');
      if (liveness.version) document.getElementById('versionTag').textContent = `v${liveness.version}`;
      state.readOnly = Boolean(liveness.read_only);
      applyReadOnlyUi();
    } catch (_) {}
  }
}

async function fetchRuns({ append = false } = {}) {
  try {
    const q = new URLSearchParams({ limit: '100' });
    if (state.runStatusFilter) {
      q.set('status', state.runStatusFilter);
    }
    if (append && state.runsNextPageToken) {
      q.set('next_page_token', state.runsNextPageToken);
    }
    const data = await fetchJson(`/api/runs?${q}`);
    const fetched = data.runs || [];
    if (append) {
      state.runsNextPageToken = data.next_page_token || null;
      state.runsPagesLoaded = (state.runsPagesLoaded || 1) + 1;
      const seen = new Set(state.runs.map(r => `${r.workflow_id}::${r.run_id || ''}`));
      for (const item of fetched) {
        const key = `${item.workflow_id}::${item.run_id || ''}`;
        if (!seen.has(key)) {
          state.runs.push(item);
          seen.add(key);
        }
      }
    } else if ((state.runsPagesLoaded || 1) > 1 && state.runs.length > fetched.length) {
      // Preserve previously loaded additional pages while refreshing page 1
      const freshKeys = new Set(fetched.map(r => `${r.workflow_id}::${r.run_id || ''}`));
      const tail = state.runs.filter(r => !freshKeys.has(`${r.workflow_id}::${r.run_id || ''}`));
      state.runs = [...fetched, ...tail];
    } else {
      state.runsNextPageToken = data.next_page_token || null;
      state.runsPagesLoaded = 1;
      state.runs = fetched;
    }
    updateRunFilterCounts();

    const runningCount = state.runs.filter(r => r.status === 'RUNNING').length;
    const badge = document.getElementById('navRunsBadge');
    badge.textContent = runningCount > 0 ? `${runningCount} live` : String(state.runs.length);
    badge.classList.toggle('running', runningCount > 0);

    const visible = state.runStatusFilter
      ? state.runs.filter(r => r.status === state.runStatusFilter)
      : state.runs;
    if (state.view === 'runs' && !state.selectedWorkflowId && visible.length > 0) {
      const firstRunning = visible.find(r => r.status === 'RUNNING') || visible[0];
      await selectRun(firstRunning.workflow_id, firstRunning.run_id, null, { pushUrl: false });
    } else {
      renderRunsList();
    }
  } catch (err) {
    document.getElementById('runsList').innerHTML =
      `<div class="empty-state"><p style="color:var(--status-failed);">${esc(err.message)}</p></div>`;
  }
}

function setRunsGroupBy(mode, { persist = true } = {}) {
  state.runsGroupBy = mode === 'flat' ? 'flat' : 'family';
  document.querySelectorAll('.group-btn').forEach(b => b.classList.toggle('active', b.dataset.group === state.runsGroupBy));
  if (persist) savePrefs();
  renderRunsList();
}

function toggleFamilyGroup(family) {
  if (state.collapsedFamilies.has(family)) {
    state.collapsedFamilies.delete(family);
  } else {
    state.collapsedFamilies.add(family);
  }
  renderRunsList();
}

function parseRunSummary(summary, taskFamily) {
  const raw = String(summary || '').trim();
  const paren = raw.indexOf('(');
  if (paren === -1) {
    return { name: taskFamily || raw, args: [] };
  }
  const name = raw.slice(0, paren).trim() || taskFamily || raw;
  let inner = raw.slice(paren + 1).trim();
  if (inner.endsWith(')')) inner = inner.slice(0, -1).trim();
  if (!inner) return { name, args: [] };

  const args = [];
  let buf = '';
  let quote = null;
  let depth = 0;
  for (let i = 0; i < inner.length; i++) {
    const ch = inner[i];
    if (quote) {
      buf += ch;
      if (ch === quote && inner[i - 1] !== '\\') quote = null;
      continue;
    }
    if (ch === "'" || ch === '"') {
      quote = ch;
      buf += ch;
    } else if (ch === '(' || ch === '[' || ch === '{') {
      depth++;
      buf += ch;
    } else if (ch === ')' || ch === ']' || ch === '}') {
      depth = Math.max(0, depth - 1);
      buf += ch;
    } else if (ch === ',' && depth === 0) {
      if (buf.trim()) args.push(buf.trim());
      buf = '';
    } else {
      buf += ch;
    }
  }
  if (buf.trim()) args.push(buf.trim());

  const parsed = args.map(part => {
    const eq = part.indexOf('=');
    if (eq === -1) return { key: '', value: part };
    return { key: part.slice(0, eq).trim(), value: part.slice(eq + 1).trim() };
  });
  return { name, args: parsed };
}

function formatArgValue(rawVal) {
  let v = String(rawVal || '').trim();
  if ((v.startsWith("'") && v.endsWith("'")) || (v.startsWith('"') && v.endsWith('"'))) {
    v = v.slice(1, -1);
  }
  const full = v;
  // Shorten long path/URI values from the left so the distinguishing suffix stays visible
  if ((v.includes('/') || v.includes('\\')) && v.length > 18) {
    const segs = v.split('/').filter(Boolean);
    if (segs.length >= 2) {
      const tail = segs.slice(-2).join('/');
      const candidate = `…/${tail}`;
      if (candidate.length <= 26) return { display: candidate, full };
      return { display: `…/${segs[segs.length - 1]}`, full };
    }
  }
  if (v.length > 26) {
    return { display: `${v.slice(0, 25)}…`, full };
  }
  return { display: v, full };
}

function formatShortWfId(wfId) {
  const s = String(wfId || '');
  const m = s.match(/-([0-9a-f]{6,12})$/i);
  return m ? `#${m[1]}` : s;
}

function renderArgPills(args, maxPills = 4) {
  if (!args.length) return '';
  const shown = args.slice(0, maxPills).map(a => {
    const { display, full } = formatArgValue(a.value);
    const tip = a.key ? `${a.key}=${full}` : full;
    if (a.key) {
      return `<span class="arg-pill" title="${esc(tip)}"><span class="arg-k">${esc(a.key)}=</span><span class="arg-v">${esc(display)}</span></span>`;
    }
    return `<span class="arg-pill" title="${esc(tip)}"><span class="arg-v">${esc(display)}</span></span>`;
  });
  if (args.length > maxPills) {
    const rest = args.slice(maxPills).map(a => (a.key ? `${a.key}=${a.value}` : a.value)).join(', ');
    shown.push(`<span class="arg-pill arg-more" title="${esc(rest)}">+${args.length - maxPills}</span>`);
  }
  return `<div class="run-args">${shown.join('')}</div>`;
}

function renderRunRow(r, { compact = false } = {}) {
  const sel = r.workflow_id === state.selectedWorkflowId && (!state.selectedRunId || r.run_id === state.selectedRunId);
  const { name, args } = parseRunSummary(r.summary || r.workflow_id, r.task_family);
  const shortWf = formatShortWfId(r.workflow_id);
  const rel = formatRelTime(r.start_time);
  const dur = formatDuration(r.start_time, r.close_time);

  if (compact) {
    const mainHtml = args.length
      ? renderArgPills(args, 4)
      : `<span class="run-title" style="color:var(--text-muted); font-weight:500;" title="${esc(r.summary || r.workflow_id)}">(no params)</span>`;
    return `
      <div class="run-item ${sel ? 'selected' : ''}" data-wf-id="${esc(r.workflow_id)}" data-run-id="${esc(r.run_id)}">
        <div class="run-item-top">
          <span class="dot dot-${esc(r.status)}"></span>
          ${mainHtml}
          <span style="font-size:10.5px; color:var(--text-dim); white-space:nowrap; margin-top:2px;">${rel}</span>
        </div>
        <div class="run-meta">
          <span class="run-wfid" title="${esc(r.workflow_id)}">${esc(shortWf)}</span>
          <span>${dur}</span>
        </div>
      </div>
    `;
  }

  return `
    <div class="run-item ${sel ? 'selected' : ''}" data-wf-id="${esc(r.workflow_id)}" data-run-id="${esc(r.run_id)}">
      <div class="run-item-top">
        <span class="dot dot-${esc(r.status)}"></span>
        <span class="run-title" title="${esc(r.summary || r.workflow_id)}">${esc(name)}</span>
        <span style="font-size:10.5px; color:var(--text-dim); white-space:nowrap; margin-top:1px;">${rel}</span>
      </div>
      ${renderArgPills(args, 4)}
      <div class="run-meta">
        <span class="run-wfid" title="${esc(r.workflow_id)}">${esc(shortWf)}</span>
        <span>${dur}</span>
      </div>
    </div>
  `;
}

function renderRunsList() {
  const container = document.getElementById('runsList');
  const needle = (document.getElementById('runSearch').value || '').trim().toLowerCase();
  const filtered = state.runs.filter(r => {
    if (state.runStatusFilter && r.status !== state.runStatusFilter) return false;
    if (!needle) return true;
    return (
      (r.summary || '').toLowerCase().includes(needle)
      || (r.task_family || '').toLowerCase().includes(needle)
      || r.workflow_id.toLowerCase().includes(needle)
    );
  });

  if (!filtered.length) {
    container.innerHTML = `<div class="empty-state"><p>No matching DAG runs.</p></div>`;
    return;
  }

  if (state.runsGroupBy === 'flat') {
    container.innerHTML = filtered.map(r => renderRunRow(r, { compact: false })).join('');
  } else {
    // Group by task family, preserving most-recent ordering
    const groups = new Map();
    filtered.forEach(r => {
      const fam = r.task_family || r.summary || r.workflow_id;
      if (!groups.has(fam)) groups.set(fam, []);
      groups.get(fam).push(r);
    });

    const sortedFamilies = [...groups.entries()].sort(([, a], [, b]) => {
      const aRun = a.some(x => x.status === 'RUNNING') ? 1 : 0;
      const bRun = b.some(x => x.status === 'RUNNING') ? 1 : 0;
      if (aRun !== bRun) return bRun - aRun;
      return 0; // preserve Temporal Visibility recency order
    });

    container.innerHTML = sortedFamilies.map(([fam, items]) => {
      const hasSelected = items.some(
        r => r.workflow_id === state.selectedWorkflowId && (!state.selectedRunId || r.run_id === state.selectedRunId)
      );
      const runningN = items.filter(r => r.status === 'RUNNING').length;
      const okN = items.filter(r => r.status === 'COMPLETED').length;
      const failN = items.filter(r => r.status === 'FAILED').length;
      const isCollapsed = !needle && !hasSelected && runningN === 0 && state.collapsedFamilies.has(fam);

      const badges = [];
      if (runningN > 0) badges.push(`<span class="fcount fcount-run">${runningN} live</span>`);
      if (okN > 0) badges.push(`<span class="fcount fcount-ok">${okN}</span>`);
      if (failN > 0) badges.push(`<span class="fcount fcount-fail">${failN}</span>`);
      if (!badges.length) badges.push(`<span class="fcount fcount-total">${items.length}</span>`);

      return `
        <div class="family-group">
          <div class="family-header" data-family="${esc(fam)}">
            <span class="family-header-left">
              <span class="family-chevron">${isCollapsed ? '▸' : '▾'}</span>
              <span class="family-name" title="${esc(fam)}">${esc(fam)}</span>
            </span>
            <span class="family-counts">${badges.join('')}</span>
          </div>
          <div class="family-items ${isCollapsed ? 'collapsed' : ''}">
            ${items.map(r => renderRunRow(r, { compact: true })).join('')}
          </div>
        </div>
      `;
    }).join('');
  }
  if (state.runsNextPageToken) {
    const moreWrap = document.createElement('div');
    moreWrap.style.cssText = 'padding:10px; text-align:center;';
    const moreBtn = document.createElement('button');
    moreBtn.className = 'btn btn-sm';
    moreBtn.dataset.action = 'load-more-runs';
    moreBtn.textContent = 'Load more runs';
    moreWrap.appendChild(moreBtn);
    container.appendChild(moreWrap);
  }
}

async function selectRun(workflowId, runId, focusTaskId = null, { pushUrl = true } = {}) {
  const changed = state.selectedWorkflowId !== workflowId || state.selectedRunId !== runId;
  state.selectedWorkflowId = workflowId;
  state.selectedRunId = runId || null;
  if (changed) {
    state.selectedTaskId = focusTaskId;
    state.lastLayoutKey = null;
  } else if (focusTaskId !== null) {
    state.selectedTaskId = focusTaskId;
  }
  syncUrl(pushUrl);
  renderRunsList();
  await fetchSelectedRun(changed);
}

async function fetchSelectedRun(autoFit = false, force = false) {
  if (!state.selectedWorkflowId) return;
  const wfId = state.selectedWorkflowId;
  const runId = state.selectedRunId;
  const cacheKey = `${wfId}:${runId || ''}:${state.summaryVerbose ? 'v' : 'c'}`;
  if (!force && state.closedCache.has(cacheKey)) {
    state.runDetail = state.closedCache.get(cacheKey);
    renderRunDetail(autoFit);
    return;
  }

  const seq = ++state.detailReqSeq;
  try {
    const qp = new URLSearchParams({ workflow_id: wfId });
    if (runId) qp.set('run_id', runId);
    if (state.summaryVerbose) qp.set('verbose', '1');
    const detail = await fetchJson(`/api/runs/detail?${qp}`);
    if (seq !== state.detailReqSeq) return;
    if (detail.status && detail.status !== 'RUNNING' && detail.query_source !== 'unavailable') {
      state.closedCache.set(cacheKey, detail);
      if (state.closedCache.size > 100) {
        const oldest = state.closedCache.keys().next().value;
        state.closedCache.delete(oldest);
      }
    }
    state.runDetail = detail;
    renderRunDetail(autoFit);
  } catch (err) {
    if (seq !== state.detailReqSeq) return;
    showToast(`Failed to load run: ${err.message}`);
  }
}

function renderRunDetail(autoFit = false) {
  const d = state.runDetail;
  if (!d) return;

  document.getElementById('noRunSelected').style.display = 'none';
  document.getElementById('runDetailContainer').style.display = 'flex';

  const statusBadge = document.getElementById('detailStatusBadge');
  statusBadge.className = `badge badge-${d.status}`;
  statusBadge.textContent = d.status;

  document.getElementById('detailTitle').textContent = d.summary || d.workflow_id;
  document.getElementById('detailWfId').textContent = d.workflow_id;
  document.getElementById('detailQueue').textContent = `queue:${d.task_queue}`;
  document.getElementById('detailDuration').textContent = formatDuration(d.start_time, d.close_time);

  const rmLink = document.getElementById('detailRmLink');
  if (d.resource_manager_id) {
    rmLink.style.display = 'inline-flex';
    rmLink.textContent = `Pool: ${d.resource_manager_id}`;
  } else {
    rmLink.style.display = 'none';
  }
  document.getElementById('cancelRunBtn').style.display = (!state.readOnly && d.status === 'RUNNING') ? 'inline-flex' : 'none';

  const statusOrder = ['RUNNING', 'PENDING_DYNAMIC', 'SUCCEEDED', 'ALREADY_DONE', 'PENDING', 'FAILED', 'UPSTREAM_FAILED'];
  const pillsHtml = statusOrder
    .filter(st => (d.counts?.[st] || 0) > 0)
    .map(st => `<span class="badge badge-${st}">${st}: ${d.counts[st]}</span>`)
    .join('');
  document.getElementById('detailCounts').innerHTML = pillsHtml || `<span class="badge badge-PENDING">0 tasks</span>`;

  renderSummaryBox(d);

  if (state.subTab === 'graph') renderGraph(autoFit);
  if (state.subTab === 'table') renderTaskTable();
  renderInspector();
}

const _SUMMARY_GLYPH_CLASS = {
  '✗': 'sum-failed',
  '!': 'sum-upstream',
  '●': 'sum-running',
  '↻': 'sum-dynamic',
  '◌': 'sum-pending',
  '✓': 'sum-succeeded',
  '⊘': 'sum-already',
};

const _SUMMARY_COUNT_CLASS = [
  ['upstream failed', 'sum-upstream'],
  ['pending dynamic', 'sum-dynamic'],
  ['already done', 'sum-already'],
  ['succeeded', 'sum-succeeded'],
  ['running', 'sum-running'],
  ['pending', 'sum-pending'],
  ['failed', 'sum-failed'],
];

function _highlightSummaryHtml(text) {
  let activeErrClass = 'sum-failed';
  return text.split('\n').map(line => {
    if (!line) return '';
    // Header line: "<glyph> Gooigi Run · <STATUS>   <dur>"
    const hdr = line.match(/^([✓✗●◌] Gooigi Run · [A-Z]+)(  +)(.+)$/);
    if (hdr) {
      const cls = _SUMMARY_GLYPH_CLASS[hdr[1][0]] || '';
      return `<span class="sum-bold ${cls}">${esc(hdr[1])}</span>${esc(hdr[2])}<span class="sum-dim">${esc(hdr[3])}</span>`;
    }
    if (/^[✓✗●◌] Gooigi Run · [A-Z]+$/.test(line)) {
      const cls = _SUMMARY_GLYPH_CLASS[line[0]] || '';
      return `<span class="sum-bold ${cls}">${esc(line)}</span>`;
    }
    // Divider line
    if (/^─+$/.test(line)) {
      return `<span class="sum-dim">${esc(line)}</span>`;
    }
    // Metadata lines
    if (line.startsWith('Root    ')) {
      return `<span class="sum-dim">Root    </span>${esc(line.slice(8))}`;
    }
    if (line.startsWith('Tasks   ')) {
      const parts = line.slice(8).split(' · ').map(part => {
        for (const [suffix, cls] of _SUMMARY_COUNT_CLASS) {
          if (part.endsWith(suffix)) return `<span class="${cls}">${esc(part)}</span>`;
        }
        return esc(part);
      });
      return `<span class="sum-dim">Tasks   </span>${parts.join('<span class="sum-dim"> · </span>')}`;
    }
    // Section header: "<glyph> <Title> (<count>...)"
    const sec = line.match(/^([✗!●↻◌✓⊘] [A-Za-z ]+) (\(.+\))$/);
    if (sec) {
      const cls = _SUMMARY_GLYPH_CLASS[sec[1][0]] || '';
      activeErrClass = cls || 'sum-failed';
      return `<span class="sum-bold ${cls}">${esc(sec[1])}</span> <span class="sum-dim">${esc(sec[2])}</span>`;
    }
    // Overflow line: "  … +N more ..."
    if (line.startsWith('  … ')) {
      return `<span class="sum-dim">${esc(line)}</span>`;
    }
    // Error detail lines
    if (line.startsWith('    └ ')) {
      return `    <span class="sum-dim">└</span> <span class="${activeErrClass}">${esc(line.slice(6))}</span>`;
    }
    if (line.startsWith('      ')) {
      return `      <span class="${activeErrClass}">${esc(line.slice(6))}</span>`;
    }
    // Task row: "  <glyph> <label>   <optional dur>"
    const row = line.match(/^  ([✗!●↻◌✓⊘]) (.+?)(?:(  +)(<1ms|\d+(?:\.\d+)?(?:ms|s)|\d+m \d+s|\d+h \d+m))?$/);
    if (row) {
      const glyph = row[1];
      const cls = _SUMMARY_GLYPH_CLASS[glyph] || '';
      const dimName = glyph === '⊘' || glyph === '◌';
      const nameHtml = dimName ? `<span class="sum-dim">${esc(row[2])}</span>` : esc(row[2]);
      const durHtml = row[4] ? `${esc(row[3])}<span class="sum-dim">${esc(row[4])}</span>` : '';
      return `  <span class="${cls}">${esc(glyph)}</span> ${nameHtml}${durHtml}`;
    }
    return esc(line);
  }).join('\n');
}

function renderSummaryBox(d) {
  const box = document.getElementById('summaryBox');
  if (!box) return;
  const verboseBtn = document.getElementById('summaryVerboseBtn');
  const fallbackMsg = d.snapshot_error ? `(Snapshot unavailable: ${d.snapshot_error})` : '(No task summary available)';
  const truncBanner = d.history_truncated ? '\n\n[Note: event history was truncated at display cap]' : '';
  const rawText = d.summary_text || '';
  if (rawText) {
    box.innerHTML = _highlightSummaryHtml(rawText) + (truncBanner ? `<span class="sum-dim">${esc(truncBanner)}</span>` : '');
  } else {
    box.innerHTML = `<span class="sum-dim">${esc(fallbackMsg + truncBanner)}</span>`;
  }
  if (verboseBtn) {
    const isCapped = rawText.includes('\n  … +');
    verboseBtn.style.display = (isCapped || state.summaryVerbose) ? 'inline-flex' : 'none';
    verboseBtn.textContent = state.summaryVerbose ? 'Compact view' : 'Show all tasks';
    verboseBtn.classList.toggle('active', state.summaryVerbose);
  }
}

async function toggleSummaryVerbose() {
  state.summaryVerbose = !state.summaryVerbose;
  await fetchSelectedRun(false);
}

async function cancelSelectedRun() {
  if (!state.selectedWorkflowId) return;
  if (!confirm(`Cancel running workflow ${state.selectedWorkflowId}?`)) return;
  try {
    const qp = new URLSearchParams({ workflow_id: state.selectedWorkflowId });
    if (state.selectedRunId) qp.set('run_id', state.selectedRunId);
    await fetchJson(`/api/runs/cancel?${qp}`, { method: 'POST' });
    showToast('Cancellation requested');
    setTimeout(() => refreshAll(true), 400);
  } catch (err) {
    showToast(`Cancel failed: ${err.message}`);
  }
}

async function rerunSelectedRun({ force = false } = {}) {
  if (!state.selectedWorkflowId) return;
  const btn = document.getElementById(force ? 'forceRerunBtn' : 'rerunBtn');
  if (btn) btn.disabled = true;
  try {
    const qp = new URLSearchParams({ workflow_id: state.selectedWorkflowId });
    if (state.selectedRunId) qp.set('run_id', state.selectedRunId);
    const payload = force ? { force: true } : {};
    const res = await fetchJson(
      `/api/runs/rerun?${qp}`,
      { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(payload) },
    );
    showToast(`${force ? 'Force re-run' : 'Re-run'} started: ${res.workflow_id}`);
    switchView('runs', { pushUrl: false });
    await selectRun(res.workflow_id, res.run_id || null, null, { pushUrl: true });
    setTimeout(() => fetchRuns(), 300);
  } catch (err) {
    showToast(`Re-run failed: ${err.message}`);
  } finally {
    if (btn) btn.disabled = false;
  }
}

function cloneSelectedRun() {
  const d = state.runDetail;
  if (!d) return;
  const rootNode = d.nodes?.[d.root_task_id] || Object.values(d.nodes || {})[0];
  const spec = rootNode && rootNode.module && rootNode.class_name
    ? `${rootNode.module}:${rootNode.class_name}`
    : '';
  openTriggerModal({
    spec,
    params: rootNode?.params || {},
    task_queue: d.task_queue || 'default',
    resource_manager_id: d.resource_manager_id || '',
  });
}

/* ---------------- AD-HOC TRIGGER TASK MODAL ---------------- */
const triggerState = {
  mode: 'form',
  inspected: null,
  params: {},
};

function openTriggerModal(prefill = null) {
  document.getElementById('trigError').style.display = 'none';
  document.getElementById('trigInspectBanner').style.display = 'none';
  document.getElementById('trigWfId').value = '';
  document.getElementById('trigAttempts').value = '1';
  const trigForce = document.getElementById('trigForce');
  const trigForceUp = document.getElementById('trigForceUpstream');
  if (trigForce) trigForce.checked = false;
  if (trigForceUp) trigForceUp.checked = false;

  // Populate resource manager datalist from discovered running managers
  const dl = document.getElementById('trigRmList');
  dl.innerHTML = (state.resources || [])
    .map(m => `<option value="${esc(m.workflow_id)}"></option>`)
    .join('');

  triggerState.inspected = null;
  triggerState.params = prefill?.params ? { ...prefill.params } : {};

  document.getElementById('trigSpec').value = prefill?.spec || '';
  document.getElementById('trigQueue').value = prefill?.task_queue || 'default';
  document.getElementById('trigRm').value = prefill?.resource_manager_id || '';
  document.getElementById('trigParamsJson').value = JSON.stringify(triggerState.params, null, 2);

  if (prefill?.spec) {
    switchTriggerParamMode('json');
    document.getElementById('triggerModal').classList.add('open');
    inspectTriggerTask({ preserveParams: true });
  } else {
    switchTriggerParamMode('form');
    renderTriggerForm();
    document.getElementById('triggerModal').classList.add('open');
    setTimeout(() => document.getElementById('trigSpec').focus(), 40);
  }
}

function closeTriggerModal() {
  document.getElementById('triggerModal').classList.remove('open');
}

function readTriggerFormValues() {
  const fields = triggerState.inspected?.fields || [];
  const out = {};
  fields.forEach(f => {
    const el = document.getElementById(`trig-f-${f.name}`);
    if (!el) return;
    if (f.input_type === 'bool') {
      if (el.value === '__null__') out[f.name] = null;
      else out[f.name] = el.value === 'true';
    } else if (f.input_type === 'enum') {
      if (el.value === '__null__') out[f.name] = null;
      else if (el.value !== '') out[f.name] = JSON.parse(el.value);
    } else if (f.input_type === 'int') {
      const raw = el.value.trim();
      if (raw === '') {
        if (f.nullable) out[f.name] = null;
        return;
      }
      const n = parseInt(raw, 10);
      if (Number.isNaN(n)) throw new Error(`Field '${f.name}' must be an integer.`);
      out[f.name] = n;
    } else if (f.input_type === 'float' || f.input_type === 'timedelta') {
      const raw = el.value.trim();
      if (raw === '') {
        if (f.nullable) out[f.name] = null;
        return;
      }
      const n = parseFloat(raw);
      if (Number.isNaN(n)) throw new Error(`Field '${f.name}' must be a number.`);
      out[f.name] = n;
    } else if (f.input_type === 'json') {
      const raw = el.value.trim();
      if (raw === '') {
        if (f.nullable) out[f.name] = null;
        return;
      }
      try {
        out[f.name] = JSON.parse(raw);
      } catch (_) {
        throw new Error(`Field '${f.name}' must be valid JSON.`);
      }
    } else {
      const raw = el.value;
      if (raw === '' && f.nullable && !f.required && f.default === null) {
        out[f.name] = null;
      } else if (raw !== '' || f.required || f.default === '') {
        out[f.name] = raw;
      }
    }
  });
  return out;
}

function switchTriggerParamMode(mode) {
  if (mode === 'json' && triggerState.mode === 'form' && triggerState.inspected?.importable) {
    try {
      triggerState.params = readTriggerFormValues();
      document.getElementById('trigParamsJson').value = JSON.stringify(triggerState.params, null, 2);
    } catch (_) {}
  } else if (mode === 'form' && triggerState.mode === 'json') {
    try {
      const parsed = JSON.parse(document.getElementById('trigParamsJson').value || '{}');
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        triggerState.params = parsed;
      }
    } catch (_) {}
  }

  triggerState.mode = mode;
  document.getElementById('trigModeFormBtn').classList.toggle('active', mode === 'form');
  document.getElementById('trigModeJsonBtn').classList.toggle('active', mode === 'json');
  document.getElementById('trigFormWrap').style.display = mode === 'form' ? 'flex' : 'none';
  document.getElementById('trigJsonWrap').style.display = mode === 'json' ? 'block' : 'none';
  if (mode === 'form') renderTriggerForm();
}

function renderTriggerForm() {
  const wrap = document.getElementById('trigFormWrap');
  const info = triggerState.inspected;
  if (!info) {
    wrap.innerHTML = `<div style="color:var(--text-dim); font-size:12px;">Click <strong>Inspect Fields</strong> to auto-extract dataclass fields, or switch to <strong>JSON</strong> to enter parameters manually.</div>`;
    return;
  }
  if (!info.importable) {
    wrap.innerHTML = `<div style="color:var(--text-muted); font-size:12px;">Fields couldn't be introspected locally. Switch to <strong>JSON</strong> mode to provide parameters.</div>`;
    return;
  }
  if (!info.fields.length) {
    wrap.innerHTML = `<div style="color:var(--text-muted); font-size:12px;">This task takes no parameters.</div>`;
    return;
  }

  wrap.innerHTML = info.fields.map(f => {
    const hasVal = Object.prototype.hasOwnProperty.call(triggerState.params, f.name);
    const val = hasVal ? triggerState.params[f.name] : (f.has_default ? f.default : '');
    let inputHtml = '';
    if (f.input_type === 'bool') {
      const strVal = val === null ? '__null__' : (val ? 'true' : 'false');
      inputHtml = `
        <select class="form-select" id="trig-f-${esc(f.name)}">
          ${f.nullable ? `<option value="__null__" ${strVal === '__null__' ? 'selected' : ''}>null</option>` : ''}
          <option value="false" ${strVal === 'false' ? 'selected' : ''}>false</option>
          <option value="true" ${strVal === 'true' ? 'selected' : ''}>true</option>
        </select>
      `;
    } else if (f.input_type === 'enum' && Array.isArray(f.choices)) {
      const selectedEnc = val === null ? '__null__' : (val === '' || val === undefined ? '' : JSON.stringify(val));
      const opts = f.choices.map(c => {
        const enc = JSON.stringify(c);
        return `<option value="${esc(enc)}" ${selectedEnc === enc ? 'selected' : ''}>${esc(String(c))}</option>`;
      }).join('');
      inputHtml = `
        <select class="form-select" id="trig-f-${esc(f.name)}">
          ${!f.has_default && !f.nullable ? `<option value="" ${selectedEnc === '' ? 'selected' : ''}>— select —</option>` : ''}
          ${f.nullable ? `<option value="__null__" ${selectedEnc === '__null__' ? 'selected' : ''}>null</option>` : ''}
          ${opts}
        </select>
      `;
    } else if (f.input_type === 'date') {
      const disp = val === null || val === undefined ? '' : String(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" type="date" style="font-family:var(--mono);" value="${esc(disp)}" />`;
    } else if (f.input_type === 'datetime') {
      const disp = val === null || val === undefined ? '' : String(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" style="font-family:var(--mono);" value="${esc(disp)}" placeholder="${f.has_default ? esc(String(f.default)) : 'YYYY-MM-DDTHH:MM:SSZ'}" />`;
    } else if (f.input_type === 'timedelta') {
      const disp = val === null || val === undefined ? '' : String(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" type="number" step="any" style="font-family:var(--mono);" value="${esc(disp)}" placeholder="${f.has_default ? esc(String(f.default)) : 'seconds'}" />`;
    } else if (f.input_type === 'int' || f.input_type === 'float') {
      const step = f.input_type === 'int' ? '1' : 'any';
      const disp = val === null || val === undefined ? '' : String(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" type="number" step="${step}" style="font-family:var(--mono);" value="${esc(disp)}" placeholder="${f.has_default ? esc(String(f.default)) : esc(f.type_label)}" />`;
    } else if (f.input_type === 'json') {
      const disp = val === '' || val === undefined ? '' : JSON.stringify(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" style="font-family:var(--mono);" value="${esc(disp)}" placeholder="JSON (${esc(f.type_label)})" />`;
    } else {
      const disp = val === null || val === undefined ? '' : String(val);
      inputHtml = `<input class="form-input" id="trig-f-${esc(f.name)}" style="font-family:var(--mono);" value="${esc(disp)}" placeholder="${f.has_default ? esc(String(f.default)) : esc(f.type_label)}" />`;
    }
    return `
      <div class="param-field-row">
        <div class="param-field-meta">
          <span class="param-field-name" title="${esc(f.name)}">${esc(f.name)}${f.required ? '<span class="req-star">*</span>' : ''}</span>
          <span style="font-size:10.5px; color:var(--text-dim); font-family:var(--mono);">${esc(f.type_label)}</span>
        </div>
        ${inputHtml}
      </div>
    `;
  }).join('');
}

async function inspectTriggerTask({ preserveParams = false } = {}) {
  const spec = (document.getElementById('trigSpec').value || '').trim();
  const banner = document.getElementById('trigInspectBanner');
  const errBox = document.getElementById('trigError');
  errBox.style.display = 'none';
  if (!spec) {
    banner.style.display = 'none';
    return;
  }

  const btn = document.getElementById('trigInspectBtn');
  btn.disabled = true;
  try {
    const info = await fetchJson(`/api/tasks/inspect?spec=${encodeURIComponent(spec)}`);
    triggerState.inspected = info;

    if (info.importable) {
      const cfg = info.default_config || {};
      if (!preserveParams) {
        const defaults = {};
        (info.fields || []).forEach(f => {
          if (f.has_default) defaults[f.name] = f.default;
        });
        triggerState.params = defaults;
        document.getElementById('trigParamsJson').value = JSON.stringify(defaults, null, 2);
        if (cfg.task_queue && cfg.task_queue !== 'default') {
          document.getElementById('trigQueue').value = cfg.task_queue;
        }
        if (cfg.max_attempts) {
          document.getElementById('trigAttempts').value = String(cfg.max_attempts);
        }
      }

      const cfgChips = [];
      if (cfg.resources && Object.keys(cfg.resources).length) {
        cfgChips.push(`<span class="mini-tag">resources: ${esc(JSON.stringify(cfg.resources))}</span>`);
      }
      if (cfg.task_queue && cfg.task_queue !== 'default') {
        cfgChips.push(`<span class="mini-tag">queue:${esc(cfg.task_queue)}</span>`);
      }

      banner.className = 'inspect-banner ok';
      banner.style.display = 'flex';
      banner.innerHTML = `
        <div style="display:flex; align-items:center; justify-content:space-between; gap:8px; flex-wrap:wrap;">
          <strong>✓ Extracted ${info.fields.length} field${info.fields.length === 1 ? '' : 's'} from ${esc(info.class_name)}</strong>
          <span style="display:flex; gap:4px;">${cfgChips.join('')}</span>
        </div>
        ${info.doc ? `<div style="color:var(--text-muted); font-size:11.5px;">${esc(info.doc.split('\n')[0])}</div>` : ''}
      `;
      switchTriggerParamMode('form');
    } else {
      banner.className = 'inspect-banner warn';
      banner.style.display = 'flex';
      banner.innerHTML = `
        <strong>Remote / unimportable task on UI server</strong>
        <div style="color:var(--text-muted); font-size:11.5px;">${esc(info.reason || 'Module not found locally')}. Enter JSON parameters below — your Temporal worker will import it.</div>
      `;
      switchTriggerParamMode('json');
    }
  } catch (err) {
    triggerState.inspected = null;
    banner.className = 'inspect-banner err';
    banner.style.display = 'flex';
    banner.textContent = err.message;
  } finally {
    btn.disabled = false;
  }
}

async function submitTriggerTask() {
  const errBox = document.getElementById('trigError');
  errBox.style.display = 'none';

  const spec = (document.getElementById('trigSpec').value || '').trim();
  if (!spec) {
    errBox.textContent = "Please enter a task in 'module.path:ClassName' format.";
    errBox.style.display = 'block';
    return;
  }

  let params = {};
  try {
    if (triggerState.mode === 'form' && triggerState.inspected?.importable) {
      params = readTriggerFormValues();
    } else {
      const raw = document.getElementById('trigParamsJson').value.trim() || '{}';
      params = JSON.parse(raw);
      if (!params || typeof params !== 'object' || Array.isArray(params)) {
        throw new Error('Parameters must be a JSON object.');
      }
    }
  } catch (err) {
    errBox.textContent = err.message;
    errBox.style.display = 'block';
    return;
  }

  const taskQueue = (document.getElementById('trigQueue').value || 'default').trim() || 'default';
  const rmId = (document.getElementById('trigRm').value || '').trim() || null;
  const maxAttempts = parseInt(document.getElementById('trigAttempts').value || '1', 10) || 1;
  const workflowId = (document.getElementById('trigWfId').value || '').trim() || null;
  const force = Boolean(document.getElementById('trigForce')?.checked);
  const forceUpstream = Boolean(document.getElementById('trigForceUpstream')?.checked);

  const btn = document.getElementById('trigSubmitBtn');
  btn.disabled = true;
  try {
    const res = await fetchJson('/api/runs/trigger', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        task: spec,
        params,
        task_queue: taskQueue,
        resource_manager_id: rmId,
        max_attempts: maxAttempts,
        workflow_id: workflowId,
        force,
        force_upstream: forceUpstream,
      }),
    });
    closeTriggerModal();
    showToast(`Triggered: ${res.workflow_id}`);
    switchView('runs', { pushUrl: false });
    await selectRun(res.workflow_id, res.run_id || null, null, { pushUrl: true });
    setTimeout(() => fetchRuns(), 300);
  } catch (err) {
    errBox.textContent = err.message;
    errBox.style.display = 'block';
  } finally {
    btn.disabled = false;
  }
}

/* ---------------- DAG LAYOUT & SVG RENDERER ---------------- */
function computeLayeredLayout(nodesMap, edges, rootId, dir) {
  const ids = Object.keys(nodesMap);
  if (!ids.length) return { coords: {}, width: 0, height: 0 };

  // edge.source requires edge.target
  // In LR mode: upstream (target) -> downstream (source). Depth 0 = leaves (no deps).
  // In TB mode: root at top (depth 0), dependencies downward.
  const depsOf = {};
  const dependentsOf = {};
  ids.forEach(id => { depsOf[id] = []; dependentsOf[id] = []; });
  edges.forEach(e => {
    if (nodesMap[e.source] && nodesMap[e.target]) {
      depsOf[e.source].push(e.target);
      dependentsOf[e.target].push(e.source);
    }
  });

  const depth = {};
  if (dir === 'LR') {
    // Longest path from leaves (nodes with no dependencies)
    const memo = {};
    const visiting = new Set();
    function getDepth(id) {
      if (memo[id] !== undefined) return memo[id];
      if (visiting.has(id)) return 0;
      visiting.add(id);
      const deps = depsOf[id] || [];
      const d = deps.length === 0 ? 0 : 1 + Math.max(...deps.map(getDepth));
      visiting.delete(id);
      memo[id] = d;
      return d;
    }
    ids.forEach(id => { depth[id] = getDepth(id); });
  } else {
    // Longest distance from root downward
    const memo = {};
    const visiting = new Set();
    function getDepthTB(id) {
      if (memo[id] !== undefined) return memo[id];
      if (visiting.has(id)) return 0;
      visiting.add(id);
      const parents = dependentsOf[id] || [];
      const d = parents.length === 0 ? 0 : 1 + Math.max(...parents.map(getDepthTB));
      visiting.delete(id);
      memo[id] = d;
      return d;
    }
    ids.forEach(id => { depth[id] = getDepthTB(id); });
  }

  const layers = new Map();
  ids.forEach(id => {
    const l = depth[id] || 0;
    if (!layers.has(l)) layers.set(l, []);
    layers.get(l).push(id);
  });

  const sortedLayerKeys = [...layers.keys()].sort((a, b) => a - b);
  // Sort first layer deterministically; order subsequent layers by neighbor barycenter
  const orderIndex = {};
  sortedLayerKeys.forEach((lk, li) => {
    const arr = layers.get(lk);
    if (li === 0) {
      arr.sort((a, b) => (nodesMap[a].label || a).localeCompare(nodesMap[b].label || b));
    } else {
      arr.sort((a, b) => {
        const nA = dir === 'LR' ? depsOf[a] : dependentsOf[a];
        const nB = dir === 'LR' ? depsOf[b] : dependentsOf[b];
        const avgA = nA.length ? nA.reduce((s, x) => s + (orderIndex[x] ?? 0), 0) / nA.length : 0;
        const avgB = nB.length ? nB.reduce((s, x) => s + (orderIndex[x] ?? 0), 0) / nB.length : 0;
        if (avgA !== avgB) return avgA - avgB;
        return (nodesMap[a].label || a).localeCompare(nodesMap[b].label || b);
      });
    }
    arr.forEach((id, idx) => { orderIndex[id] = idx; });
  });

  const gapX = dir === 'LR' ? 88 : 42;
  const gapY = dir === 'LR' ? 28 : 74;
  const maxPerLayer = Math.max(...sortedLayerKeys.map(lk => layers.get(lk).length));
  const coords = {};

  if (dir === 'LR') {
    const totalH = maxPerLayer * NODE_H + (maxPerLayer - 1) * gapY;
    sortedLayerKeys.forEach((lk, col) => {
      const arr = layers.get(lk);
      const colH = arr.length * NODE_H + (arr.length - 1) * gapY;
      const offsetY = (totalH - colH) / 2;
      arr.forEach((id, row) => {
        coords[id] = {
          x: col * (NODE_W + gapX),
          y: offsetY + row * (NODE_H + gapY),
        };
      });
    });
    const width = sortedLayerKeys.length * NODE_W + Math.max(0, sortedLayerKeys.length - 1) * gapX;
    return { coords, width, height: totalH };
  } else {
    const totalW = maxPerLayer * NODE_W + (maxPerLayer - 1) * gapX;
    sortedLayerKeys.forEach((lk, row) => {
      const arr = layers.get(lk);
      const rowW = arr.length * NODE_W + (arr.length - 1) * gapX;
      const offsetX = (totalW - rowW) / 2;
      arr.forEach((id, col) => {
        coords[id] = {
          x: offsetX + col * (NODE_W + gapX),
          y: row * (NODE_H + gapY),
        };
      });
    });
    const height = sortedLayerKeys.length * NODE_H + Math.max(0, sortedLayerKeys.length - 1) * gapY;
    return { coords, width: totalW, height };
  }
}

function renderGraph(autoFit = false) {
  const d = state.runDetail;
  const edgesGroup = document.getElementById('dagEdgesGroup');
  const nodesLayer = document.getElementById('dagNodesLayer');
  const svgEl = document.getElementById('dagSvg');
  if (!d || !d.nodes || !Object.keys(d.nodes).length) {
    edgesGroup.innerHTML = '';
    nodesLayer.innerHTML = '';
    return;
  }

  const nodeIds = Object.keys(d.nodes).sort();
  const edgeKey = d.edges.map(e => `${e.source}->${e.target}`).sort().join('|');
  const layoutKey = `${state.layoutDir}:${nodeIds.join(',')}:${edgeKey}`;
  const layoutChanged = layoutKey !== state.lastLayoutKey;

  const { coords, width, height } = computeLayeredLayout(d.nodes, d.edges, d.root_task_id, state.layoutDir);
  state.nodeCoords = coords;
  state.graphBounds = { width, height };
  svgEl.setAttribute('width', String(Math.max(1, width + 40)));
  svgEl.setAttribute('height', String(Math.max(1, height + 40)));

  document.getElementById('layoutDirLabel').textContent =
    state.layoutDir === 'LR' ? 'Upstream → Root' : 'Root ↓ Upstream';

  const sel = state.selectedTaskId;
  const connectedEdges = new Set();
  if (sel) {
    d.edges.forEach((e, idx) => {
      if (e.source === sel || e.target === sel) connectedEdges.add(idx);
    });
  }

  const edgesSvg = d.edges.map((e, idx) => {
    const src = coords[e.source];
    const tgt = coords[e.target];
    if (!src || !tgt) return '';

    let x1, y1, x2, y2, pathD;
    if (state.layoutDir === 'LR') {
      // Upstream (target) -> Downstream (source)
      x1 = tgt.x + NODE_W;
      y1 = tgt.y + NODE_H / 2;
      x2 = src.x;
      y2 = src.y + NODE_H / 2;
      const dx = Math.max(40, Math.abs(x2 - x1) * 0.48);
      pathD = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
    } else {
      // Root/parent (source) -> dependency (target)
      x1 = src.x + NODE_W / 2;
      y1 = src.y + NODE_H;
      x2 = tgt.x + NODE_W / 2;
      y2 = tgt.y;
      const dy = Math.max(30, Math.abs(y2 - y1) * 0.5);
      pathD = `M ${x1} ${y1} C ${x1} ${y1 + dy}, ${x2} ${y2 - dy}, ${x2} ${y2}`;
    }

    const isHi = connectedEdges.has(idx);
    const cls = ['dag-edge', e.dynamic ? 'dynamic' : '', isHi ? 'highlighted' : (sel ? 'dimmed' : '')].join(' ');
    const marker = isHi ? 'url(#arrow-hi)' : (e.dynamic ? 'url(#arrow-dynamic)' : 'url(#arrow-static)');
    return `<path class="${cls}" d="${pathD}" marker-end="${marker}" />`;
  }).join('');

  const nodesHtml = nodeIds.map(id => {
    const n = d.nodes[id];
    const c = coords[id];
    if (!c) return '';
    const isSel = id === sel;
    const isRoot = id === d.root_task_id;
    const live = n.live;

    const tags = [];
    if (isRoot) tags.push(`<span class="mini-tag root">root</span>`);
    if (n.is_dynamic) tags.push(`<span class="mini-tag dyn">⚡ dyn</span>`);
    if (live?.waiting_for_resources) {
      const reqStr = Object.entries(n.resources || {}).map(([k,v]) => `${k}:${v}`).join(' ');
      tags.push(`<span class="mini-tag wait">⏳ ${esc(reqStr || 'resource')}</span>`);
    } else if (n.resources && Object.keys(n.resources).length) {
      const reqStr = Object.entries(n.resources).map(([k,v]) => `${k}:${v}`).join(' ');
      tags.push(`<span class="mini-tag">${esc(reqStr)}</span>`);
    }
    if (live && live.attempt > 1) {
      tags.push(`<span class="mini-tag wait">try ${live.attempt}</span>`);
    }

    let bottomHtml = '';
    if (n.status === 'RUNNING') {
      const pct = live && live.progress_percentage !== null && live.progress_percentage !== undefined
        ? Math.max(0, Math.min(100, live.progress_percentage))
        : null;
      const msg = live?.waiting_for_resources
        ? 'Waiting for resources…'
        : (live?.status_message || (live?.state === 'SCHEDULED' ? 'Scheduled…' : 'Running…'));
      bottomHtml = `
        <div class="progress-wrap">
          <div class="progress-track">
            <div class="progress-fill ${pct === null ? 'indeterminate' : ''}" style="width:${pct ?? 35}%"></div>
          </div>
          <div class="progress-meta">
            <span class="progress-msg" title="${esc(msg)}">${esc(msg)}</span>
            <span>${pct !== null ? `${pct.toFixed(0)}%` : ''}</span>
          </div>
        </div>
      `;
    } else if (n.error) {
      bottomHtml = `<div class="node-params" style="color:var(--status-failed);" title="${esc(n.error)}">${esc(n.error)}</div>`;
    } else {
      bottomHtml = `<div class="node-tags">${tags.join('') || `<span class="mini-tag">${esc(n.status)}</span>`}</div>`;
    }

    const dur = n.started_at ? formatDuration(n.started_at, n.finished_at) : '';

    return `
      <div class="dag-node-card ${isSel ? 'selected' : ''}"
           style="left:${c.x}px; top:${c.y}px; width:${NODE_W}px; height:${NODE_H}px;"
           data-task-id="${esc(id)}">
        <div class="dag-node-stripe stripe-${esc(n.status)}"></div>
        <div>
          <div class="node-top">
            <span style="display:flex; align-items:center; gap:6px; min-width:0;">
              <span class="dot dot-${esc(n.status)}"></span>
              <span class="node-name" title="${esc(n.label)}">${esc(n.class_name)}</span>
            </span>
            <span style="font-size:10px; font-family:var(--mono); color:var(--text-dim); flex-shrink:0;">${esc(dur)}</span>
          </div>
          <div class="node-params" title="${esc(formatParamsInline(n.params))}">${esc(formatParamsInline(n.params))}</div>
        </div>
        ${bottomHtml}
      </div>
    `;
  }).join('');

  edgesGroup.innerHTML = edgesSvg;
  nodesLayer.innerHTML = nodesHtml;

  if (autoFit || (layoutChanged && !state.lastLayoutKey)) {
    state.lastLayoutKey = layoutKey;
    fitGraph();
  } else {
    state.lastLayoutKey = layoutKey;
    applyTransform();
  }
}

function applyTransform() {
  const { x, y, k } = state.transform;
  document.getElementById('dagCanvas').style.transform = `translate(${x}px, ${y}px) scale(${k})`;
}

function fitGraph() {
  const stage = document.getElementById('sub-graph');
  const bounds = state.graphBounds;
  if (!bounds || !bounds.width || !bounds.height) return;
  const rect = stage.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const pad = 48;
  const scaleX = (rect.width - pad * 2) / bounds.width;
  const scaleY = (rect.height - pad * 2) / bounds.height;
  const k = Math.max(0.3, Math.min(1.15, scaleX, scaleY));
  const x = (rect.width - bounds.width * k) / 2;
  const y = (rect.height - bounds.height * k) / 2;
  state.transform = { x, y, k };
  applyTransform();
}

function zoomBy(factor) {
  const stage = document.getElementById('sub-graph');
  const rect = stage.getBoundingClientRect();
  const cx = rect.width / 2;
  const cy = rect.height / 2;
  const prevK = state.transform.k;
  const nextK = Math.max(0.2, Math.min(2.5, prevK * factor));
  state.transform.x = cx - ((cx - state.transform.x) / prevK) * nextK;
  state.transform.y = cy - ((cy - state.transform.y) / prevK) * nextK;
  state.transform.k = nextK;
  applyTransform();
}

function toggleLayoutDir() {
  state.layoutDir = state.layoutDir === 'LR' ? 'TB' : 'LR';
  state.lastLayoutKey = null;
  savePrefs();
  renderGraph(true);
}

// Pan & zoom pointer handlers on graph stage
(function initGraphPanZoom() {
  const stage = document.getElementById('sub-graph');
  let dragging = false;
  let lastX = 0;
  let lastY = 0;

  stage.addEventListener('mousedown', (e) => {
    if (e.target.closest('.dag-node-card') || e.target.closest('.graph-controls')) return;
    dragging = true;
    lastX = e.clientX;
    lastY = e.clientY;
  });
  window.addEventListener('mousemove', (e) => {
    if (!dragging) return;
    state.transform.x += e.clientX - lastX;
    state.transform.y += e.clientY - lastY;
    lastX = e.clientX;
    lastY = e.clientY;
    applyTransform();
  });
  window.addEventListener('mouseup', () => { dragging = false; });

  stage.addEventListener('wheel', (e) => {
    e.preventDefault();
    const rect = stage.getBoundingClientRect();
    const mx = e.clientX - rect.left;
    const my = e.clientY - rect.top;
    const factor = e.deltaY < 0 ? 1.1 : 1 / 1.1;
    const prevK = state.transform.k;
    const nextK = Math.max(0.2, Math.min(2.5, prevK * factor));
    state.transform.x = mx - ((mx - state.transform.x) / prevK) * nextK;
    state.transform.y = my - ((my - state.transform.y) / prevK) * nextK;
    state.transform.k = nextK;
    applyTransform();
  }, { passive: false });
})();

/* ---------------- TASK TABLE ---------------- */
function setTaskStatusFilter(st) {
  state.taskStatusFilter = st;
  renderTaskTable();
}

function renderTaskTable() {
  const d = state.runDetail;
  if (!d) return;

  const statuses = ['', 'RUNNING', 'PENDING_DYNAMIC', 'SUCCEEDED', 'ALREADY_DONE', 'PENDING', 'FAILED', 'UPSTREAM_FAILED'];
  const totalTasks = Object.keys(d.nodes || {}).length;
  document.getElementById('taskStatusFilters').innerHTML = statuses
    .filter(st => !st || (d.counts?.[st] || 0) > 0)
    .map(st => {
      const count = st ? (d.counts?.[st] || 0) : totalTasks;
      return `<button class="chip ${state.taskStatusFilter === st ? 'active' : ''}" data-task-status="${st}">${st || 'All'}<span class="chip-count">${count}</span></button>`;
    })
    .join('');

  const needle = (document.getElementById('taskSearch').value || '').trim().toLowerCase();
  const nodes = Object.values(d.nodes || {}).filter(n => {
    if (state.taskStatusFilter && n.status !== state.taskStatusFilter) return false;
    if (!needle) return true;
    return n.label.toLowerCase().includes(needle) || n.task_id.toLowerCase().includes(needle);
  });

  const tbody = document.getElementById('taskTableBody');
  if (!nodes.length) {
    tbody.innerHTML = `<tr><td colspan="5" style="text-align:center; color:var(--text-muted); padding:24px;">No matching tasks.</td></tr>`;
    return;
  }

  tbody.innerHTML = nodes.map(n => {
    const live = n.live;
    let progHtml = '—';
    if (live) {
      const pct = live.progress_percentage;
      progHtml = `
        <div style="min-width:150px;">
          ${pct !== null && pct !== undefined ? `
            <div class="progress-track" style="margin-bottom:3px;">
              <div class="progress-fill" style="width:${Math.max(0, Math.min(100, pct))}%"></div>
            </div>
          ` : ''}
          <div style="font-size:11.5px; color:var(--text-muted);">
            ${live.waiting_for_resources ? '⏳ Waiting for resources' : esc(live.status_message || live.state)}
            ${pct !== null && pct !== undefined ? ` (${pct.toFixed(0)}%)` : ''}
            ${live.attempt > 1 ? ` · try ${live.attempt}` : ''}
          </div>
        </div>
      `;
    } else if (n.error) {
      progHtml = `
        <div style="color:var(--status-failed); font-size:11.5px;">
          ${esc(n.error.slice(0, 90))}${n.error.length > 90 ? '…' : ''}
          ${n.error_traceback ? ' <span class="mini-tag" style="color:var(--status-failed); border-color:rgba(244,63,94,0.4);">traceback</span>' : ''}
        </div>
      `;
    }

    const resEntries = Object.entries(n.resources || {}).map(([k, v]) => `<span class="mini-tag">${esc(k)}:${esc(v)}</span>`).join(' ');

    return `
      <tr class="${n.task_id === state.selectedTaskId ? 'selected' : ''}" data-task-id="${esc(n.task_id)}">
        <td>
          <div style="font-weight:600;">${esc(n.class_name)} ${n.is_dynamic ? '<span class="mini-tag dyn">⚡ dyn</span>' : ''} ${n.task_id === d.root_task_id ? '<span class="mini-tag root">root</span>' : ''}</div>
          <div style="font-family:var(--mono); font-size:11px; color:var(--text-muted);">${esc(formatParamsInline(n.params))}</div>
        </td>
        <td><span class="badge badge-${esc(n.status)}">${esc(n.status)}</span></td>
        <td>${progHtml}</td>
        <td>${resEntries} <span class="mini-tag">${esc(n.task_queue)}</span></td>
        <td style="font-family:var(--mono); font-size:11.5px; color:var(--text-muted);">${n.started_at ? formatDuration(n.started_at, n.finished_at) : '—'}</td>
      </tr>
    `;
  }).join('');
}

/* ---------------- TASK INSPECTOR DRAWER ---------------- */
function openTraceModal(title, subtitle, traceText) {
  state.activeTraceText = traceText || '';
  document.getElementById('traceModalTitle').textContent = title || 'Full Stack Trace';
  document.getElementById('traceModalSub').textContent = subtitle || '';
  document.getElementById('traceModalBody').textContent = traceText || '';
  document.getElementById('traceModal').classList.add('open');
}

function closeTraceModal() {
  document.getElementById('traceModal').classList.remove('open');
}

function openSelectedTaskTrace(kind) {
  const d = state.runDetail;
  const n = d && state.selectedTaskId ? d.nodes?.[state.selectedTaskId] : null;
  if (!n) return;
  const trace = kind === 'retry' ? n.live?.last_failure_traceback : n.error_traceback;
  if (!trace) return;
  const label = kind === 'retry' ? `${n.class_name} — Retry Stack Trace` : `${n.class_name} — Stack Trace`;
  openTraceModal(label, n.task_id, trace);
}

function copySelectedTaskTrace(kind) {
  const d = state.runDetail;
  const n = d && state.selectedTaskId ? d.nodes?.[state.selectedTaskId] : null;
  if (!n) return;
  const trace = kind === 'retry' ? n.live?.last_failure_traceback : n.error_traceback;
  copyText(trace || n.error || '', 'Stack trace copied');
}

function selectTask(taskId, { pushUrl = true } = {}) {
  state.selectedTaskId = taskId;
  syncUrl(pushUrl);
  renderInspector();
  if (state.subTab === 'graph' && state.runDetail) renderGraph(false);
  if (state.subTab === 'table' && state.runDetail) renderTaskTable();
}

function renderInspector() {
  const drawer = document.getElementById('taskInspector');
  const d = state.runDetail;
  if (!d || !state.selectedTaskId || !d.nodes?.[state.selectedTaskId]) {
    drawer.classList.remove('open');
    return;
  }

  const n = d.nodes[state.selectedTaskId];
  drawer.classList.add('open');

  const stEl = document.getElementById('inspStatus');
  stEl.className = `badge badge-${n.status}`;
  stEl.textContent = n.status;
  document.getElementById('inspDynBadge').style.display = n.is_dynamic ? 'inline-flex' : 'none';
  document.getElementById('inspTitle').textContent = n.class_name;

  const upstream = d.edges.filter(e => e.source === n.task_id);
  const downstream = d.edges.filter(e => e.target === n.task_id);

  let html = '';

  if (n.live) {
    const l = n.live;
    const pct = l.progress_percentage;
    html += `
      <div>
        <div class="section-label">Live Activity Heartbeat</div>
        <div class="info-card" style="display:flex; flex-direction:column; gap:8px;">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <span class="badge badge-RUNNING">${l.waiting_for_resources ? '⏳ Acquiring Resources' : esc(l.state)}</span>
            <span style="font-family:var(--mono); font-size:11.5px; color:var(--text-muted);">Attempt ${l.attempt}${l.maximum_attempts ? ` / ${l.maximum_attempts}` : ''}</span>
          </div>
          ${pct !== null && pct !== undefined ? `
            <div>
              <div style="display:flex; justify-content:space-between; font-size:11.5px; margin-bottom:4px;">
                <span>Progress</span><span style="font-family:var(--mono); font-weight:600;">${pct.toFixed(1)}%</span>
              </div>
              <div class="progress-track" style="height:7px;">
                <div class="progress-fill" style="width:${Math.max(0, Math.min(100, pct))}%"></div>
              </div>
            </div>
          ` : ''}
          ${l.status_message ? `<div style="font-size:12px;"><strong>Message:</strong> ${esc(l.status_message)}</div>` : ''}
          <div class="kv-grid">
            <span class="kv-key">activity</span><span class="kv-val">${esc(l.activity_type)}</span>
            ${l.last_heartbeat_time ? `<span class="kv-key">heartbeat</span><span class="kv-val">${formatRelTime(l.last_heartbeat_time)}</span>` : ''}
            ${l.worker_identity ? `<span class="kv-key">worker</span><span class="kv-val">${esc(l.worker_identity)}</span>` : ''}
          </div>
          ${l.has_checkpoint ? `
            <div>
              <div class="section-label" style="margin-top:4px;">Checkpoint</div>
              <div class="code-block">${esc(JSON.stringify(l.checkpoint, null, 2))}</div>
            </div>
          ` : ''}
          ${l.last_failure ? `
            <div>
              <div class="section-row" style="margin-top:4px;">
                <span class="section-label">Last Retry Failure</span>
                ${l.last_failure_traceback ? `
                  <span style="display:flex; gap:4px;">
                    <button class="btn btn-sm" data-copy-trace="retry">Copy</button>
                    <button class="btn btn-sm" data-expand-trace="retry">Expand</button>
                  </span>
                ` : ''}
              </div>
              <div class="code-block error">${esc(l.last_failure)}</div>
              ${l.last_failure_traceback ? `
                <pre class="code-block error trace" style="margin:6px 0 0 0;">${esc(l.last_failure_traceback)}</pre>
              ` : ''}
            </div>
          ` : ''}
        </div>
      </div>
    `;
  }

  if (n.error || n.error_traceback) {
    html += `
      <div>
        <div class="section-row">
          <span class="section-label">Error</span>
          ${n.error_traceback ? `
            <span style="display:flex; gap:4px;">
              <button class="btn btn-sm" data-copy-trace="error">Copy</button>
              <button class="btn btn-sm" data-expand-trace="error">Expand</button>
            </span>
          ` : ''}
        </div>
        ${n.error ? `<div class="code-block error">${esc(n.error)}</div>` : ''}
        ${n.error_traceback ? `
          <div style="margin-top:8px;">
            <div class="section-label">Full Stack Trace</div>
            <pre class="code-block error trace" style="margin:0;">${esc(n.error_traceback)}</pre>
          </div>
        ` : ''}
      </div>
    `;
  }

  html += `
    <div>
      <div class="section-label">Identity &amp; Execution</div>
      <div class="info-card">
        <div class="kv-grid">
          <span class="kv-key">task_id</span><span class="kv-val" style="cursor:pointer;" data-copy-text="${esc(n.task_id)}" data-copy-label="Task ID copied">${esc(n.task_id)}</span>
          <span class="kv-key">module</span><span class="kv-val">${esc(n.module || '—')}</span>
          <span class="kv-key">task_queue</span><span class="kv-val">${esc(n.task_queue)}</span>
          <span class="kv-key">resources</span><span class="kv-val">${Object.keys(n.resources || {}).length ? esc(JSON.stringify(n.resources)) : 'none'}</span>
          <span class="kv-key">duration</span><span class="kv-val">${n.started_at ? formatDuration(n.started_at, n.finished_at) : '—'}</span>
        </div>
      </div>
    </div>
  `;

  const paramEntries = Object.entries(n.params || {});
  html += `
    <div>
      <div class="section-label">Parameters (${paramEntries.length})</div>
      ${paramEntries.length ? `
        <div class="info-card">
          <div class="kv-grid">
            ${paramEntries.sort(([a],[b]) => a.localeCompare(b)).map(([k, v]) => `
              <span class="kv-key">${esc(k)}</span>
              <span class="kv-val">${esc(typeof v === 'string' ? v : JSON.stringify(v))}</span>
            `).join('')}
          </div>
        </div>
      ` : `<div style="color:var(--text-dim); font-size:12px;">No parameters</div>`}
    </div>
  `;

  if (upstream.length) {
    html += `
      <div>
        <div class="section-label">Requires (${upstream.length})</div>
        ${upstream.map(e => {
          const dep = d.nodes[e.target];
          if (!dep) return '';
          return `
            <div class="dep-link" data-task-id="${esc(dep.task_id)}">
              <span style="display:flex; align-items:center; gap:6px; min-width:0;">
                <span class="dot dot-${esc(dep.status)}"></span>
                <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${esc(dep.label)}</span>
              </span>
              ${e.dynamic ? '<span class="mini-tag dyn">yield</span>' : ''}
            </div>
          `;
        }).join('')}
      </div>
    `;
  }

  if (downstream.length) {
    html += `
      <div>
        <div class="section-label">Required By (${downstream.length})</div>
        ${downstream.map(e => {
          const par = d.nodes[e.source];
          if (!par) return '';
          return `
            <div class="dep-link" data-task-id="${esc(par.task_id)}">
              <span style="display:flex; align-items:center; gap:6px; min-width:0;">
                <span class="dot dot-${esc(par.status)}"></span>
                <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${esc(par.label)}</span>
              </span>
              ${e.dynamic ? '<span class="mini-tag dyn">yield</span>' : ''}
            </div>
          `;
        }).join('')}
      </div>
    `;
  }

  const inspBodyEl = document.getElementById('inspBody');
  if (inspBodyEl && state._lastInspHtml !== html) {
    inspBodyEl.innerHTML = html;
    state._lastInspHtml = html;
  }
}

/* ---------------- BACKFILLS VIEW ---------------- */
async function fetchBackfills() {
  try {
    const data = await fetchJson('/api/backfills?limit=50');
    state.backfills = data.backfills || [];
    const running = state.backfills.filter(b => b.status === 'RUNNING').length;
    const badge = document.getElementById('navBackfillsBadge');
    if (badge) {
      badge.textContent = running > 0 ? `${running} live` : String(state.backfills.length);
      badge.classList.toggle('running', running > 0);
    }
    if (state.view === 'backfills') renderBackfills();
  } catch (err) {
    if (state.view === 'backfills') {
      document.getElementById('backfillsShell').innerHTML =
        `<div class="empty-state"><p style="color:var(--status-failed);">${esc(err.message)}</p></div>`;
    }
  }
}

async function cancelBackfill(workflowId, runId) {
  if (!confirm(`Cancel running backfill ${workflowId}?`)) return;
  try {
    const qp = new URLSearchParams({ workflow_id: workflowId });
    if (runId) qp.set('run_id', runId);
    await fetchJson(`/api/backfills/cancel?${qp}`, { method: 'POST' });
    showToast('Backfill cancellation requested');
    setTimeout(fetchBackfills, 300);
  } catch (err) {
    showToast(`Cancel failed: ${err.message}`);
  }
}

function renderBackfills() {
  const shell = document.getElementById('backfillsShell');
  if (!state.backfills.length) {
    shell.innerHTML = `
      <div class="empty-state">
        <h3>No Backfill runs</h3>
        <p>Launch a durable date or sub-daily backfill with <code>gooigi backfill</code> or <code>run_backfill()</code>.</p>
        <code>gooigi backfill my_pkg:DailyReport --date-param date --start 2026-01-01 --end 2026-01-07 --detach</code>
      </div>
    `;
    return;
  }

  shell.innerHTML = state.backfills.map(bf => {
    const total = bf.total ?? 0;
    const completed = bf.completed ?? 0;
    const succeeded = bf.succeeded ?? 0;
    const failed = bf.failed ?? 0;
    const running = bf.running ?? 0;
    const pending = bf.pending ?? 0;
    const pct = total > 0 ? Math.min(100, Math.round((completed / total) * 100)) : 0;
    const barColor = failed > 0 ? 'var(--status-failed)' : 'var(--status-succeeded)';
    const cancelBtn = (!state.readOnly && bf.status === 'RUNNING')
      ? `<button class="btn btn-danger btn-sm" data-cancel-bf="${esc(bf.workflow_id)}" data-cancel-bf-run="${esc(bf.run_id || '')}">Cancel</button>`
      : '';
    const failedHtml = (bf.failed_task_ids || []).length
      ? `<div class="code-block error" style="margin-top:8px;">Failed partitions:\n${bf.failed_task_ids.map(esc).join('\n')}</div>`
      : '';

    return `
      <div class="rm-card">
        <div class="rm-header">
          <div style="display:flex; align-items:center; gap:10px; min-width:0; flex-wrap:wrap;">
            <span class="badge badge-${esc(bf.status)}">${esc(bf.status)}</span>
            <h3 style="margin:0; font-size:14.5px; font-family:var(--mono);">${esc(bf.workflow_id)}</h3>
            <span class="badge badge-queue">queue:${esc(bf.task_queue)}</span>
            <span style="font-size:12px; color:var(--text-muted);">${esc(formatDuration(bf.start_time, bf.close_time))}</span>
          </div>
          ${cancelBtn}
        </div>
        ${total > 0 ? `
          <div style="display:flex; flex-direction:column; gap:6px;">
            <div style="display:flex; justify-content:space-between; font-size:12px; font-family:var(--mono);">
              <span>${completed} / ${total} partitions (${pct}%)</span>
              <span>✓ ${succeeded} · ✕ ${failed} · ▶ ${running} · ⏳ ${pending}</span>
            </div>
            <div class="pool-bar-track">
              <div class="pool-bar-fill" style="width:${pct}%; background:${barColor};"></div>
            </div>
          </div>
        ` : `<div style="font-size:12px; color:var(--text-muted);">${esc(bf.summary || '')}</div>`}
        ${failedHtml}
      </div>
    `;
  }).join('');
}

/* ---------------- SCHEDULES VIEW ---------------- */
async function fetchSchedules() {
  try {
    const data = await fetchJson('/api/schedules');
    state.schedules = data.schedules || [];
    const activeCount = state.schedules.filter(s => !s.paused).length;
    const badge = document.getElementById('navSchedulesBadge');
    if (badge) {
      badge.textContent = String(state.schedules.length);
      badge.classList.toggle('running', activeCount > 0);
    }
    if (state.view === 'schedules') renderSchedules();
  } catch (err) {
    if (state.view === 'schedules') {
      document.getElementById('schedulesShell').innerHTML =
        `<div class="empty-state"><p style="color:var(--status-failed);">${esc(err.message)}</p></div>`;
    }
  }
}

async function scheduleAction(action, scheduleId) {
  if (action === 'delete' && !confirm(`Delete schedule ${scheduleId}?`)) return;
  try {
    const qp = new URLSearchParams({ schedule_id: scheduleId });
    await fetchJson(`/api/schedules/${action}?${qp}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{}',
    });
    showToast(`Schedule ${scheduleId}: ${action} ok`);
    setTimeout(fetchSchedules, 250);
  } catch (err) {
    showToast(`Schedule ${action} failed: ${err.message}`);
  }
}

function renderSchedules() {
  const shell = document.getElementById('schedulesShell');
  if (!state.schedules.length) {
    shell.innerHTML = `
      <div class="empty-state">
        <h3>No Temporal Schedules</h3>
        <p>Create recurring pipelines with <code>gooigi schedule</code> or <code>schedule_task()</code>.</p>
        <code>gooigi schedule my_pkg:DailyReport --schedule-id daily --cron "0 6 * * *" --logical-date-param date</code>
      </div>
    `;
    return;
  }

  const rows = state.schedules.map(s => {
    const specParts = [
      ...(s.cron_expressions || []).map(c => `cron: ${c}`),
      ...(s.intervals_seconds || []).map(sec => `every ${sec}s`),
    ];
    if (s.time_zone_name) specParts.push(`(${s.time_zone_name})`);
    const nextRun = s.next_action_times?.[0] ? formatRelTime(s.next_action_times[0]) || s.next_action_times[0] : '—';
    const nextFull = s.next_action_times?.[0] || '—';
    const actions = state.readOnly ? '' : `
      <div style="display:flex; gap:6px; justify-content:flex-end;">
        <button class="btn btn-sm" data-sched-action="trigger" data-sched-id="${esc(s.id)}">Trigger</button>
        ${s.paused
          ? `<button class="btn btn-sm" data-sched-action="unpause" data-sched-id="${esc(s.id)}">Unpause</button>`
          : `<button class="btn btn-sm" data-sched-action="pause" data-sched-id="${esc(s.id)}">Pause</button>`
        }
        <button class="btn btn-danger btn-sm" data-sched-action="delete" data-sched-id="${esc(s.id)}">Delete</button>
      </div>
    `;
    return `
      <tr>
        <td style="font-family:var(--mono); font-weight:600;">${esc(s.id)}</td>
        <td><span class="badge ${s.paused ? 'badge-PENDING' : 'badge-RUNNING'}">${s.paused ? 'PAUSED' : 'ACTIVE'}</span></td>
        <td style="font-family:var(--mono); font-size:12px;">${esc(specParts.join(' · ') || '—')}</td>
        <td style="font-family:var(--mono); font-size:12px;" title="${esc(nextFull)}">${esc(nextFull)}</td>
        <td style="font-family:var(--mono);">${s.num_actions ?? 0}</td>
        <td style="color:var(--text-muted); font-size:12px;">${esc(s.note || '')}</td>
        <td>${actions}</td>
      </tr>
    `;
  }).join('');

  shell.innerHTML = `
    <div class="rm-card">
      <div class="rm-header">
        <h3 style="margin:0; font-size:15px;">Temporal Schedules (${state.schedules.length})</h3>
      </div>
      <table class="data-table">
        <thead>
          <tr>
            <th>Schedule ID</th>
            <th>State</th>
            <th>Cadence</th>
            <th>Next Fire</th>
            <th>Runs</th>
            <th>Note</th>
            <th></th>
          </tr>
        </thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  `;
}

/* ---------------- RESOURCES VIEW ---------------- */
async function fetchResources() {
  try {
    const data = await fetchJson('/api/resources');
    state.resources = data.managers || [];

    const totalLeases = state.resources.reduce((s, m) => s + (m.leases?.length || 0), 0);
    const totalWaiters = state.resources.reduce((s, m) => s + (m.waiters?.length || 0), 0);
    const badge = document.getElementById('navResBadge');
    badge.textContent = totalWaiters > 0 ? `${totalLeases} / ${totalWaiters}q` : String(totalLeases);

    if (state.view === 'resources') renderResources();
  } catch (err) {
    if (state.view === 'resources') {
      document.getElementById('resourcesShell').innerHTML =
        `<div class="empty-state"><p style="color:var(--status-failed);">${esc(err.message)}</p></div>`;
    }
  }
}

function jumpToLease(workflowId, taskId) {
  switchView('runs', { pushUrl: false });
  selectRun(workflowId, null, taskId, { pushUrl: true });
}

function renderResources() {
  const shell = document.getElementById('resourcesShell');
  if (!state.resources.length) {
    shell.innerHTML = `
      <div class="empty-state">
        <h3>No active Resource Managers</h3>
        <p>Start a task with logical resources (or call <code>ensure_resource_manager()</code>) to monitor cluster-wide semaphores here.</p>
        <code>gooigi examples.demo_pipeline:DailyReport --resource db=2</code>
      </div>
    `;
    return;
  }

  shell.innerHTML = state.resources.map(rm => {
    const poolsHtml = (rm.pools || []).map(p => {
      const pct = Math.min(100, p.utilization_pct || 0);
      const color = pct >= 100 ? 'var(--status-failed)' : (pct >= 70 ? 'var(--status-upstream)' : 'var(--status-succeeded)');
      return `
        <div class="pool-card">
          <div style="display:flex; justify-content:space-between; align-items:center;">
            <span style="font-weight:700; font-family:var(--mono); font-size:13.5px;">${esc(p.name)}</span>
            <span style="font-family:var(--mono); font-weight:600;">${p.used} / ${p.capacity}</span>
          </div>
          <div class="pool-bar-track">
            <div class="pool-bar-fill" style="width:${pct}%; background:${color};"></div>
          </div>
          <div style="display:flex; justify-content:space-between; font-size:11.5px; color:var(--text-muted);">
            <span>${pct.toFixed(0)}% utilized</span>
            <span>${p.waiting_tasks > 0 ? `⏳ ${p.waiting_tasks} waiting (${p.waiting_units}u)` : '0 waiting'}</span>
          </div>
        </div>
      `;
    }).join('');

    const leaseRows = (rm.leases || []).map(l => `
      <tr ${l.workflow_id ? `data-jump-wf="${esc(l.workflow_id)}" data-jump-task="${esc(l.task_id)}"` : ''}>
        <td style="font-family:var(--mono); font-size:11.5px;">${esc(l.task_id)}</td>
        <td style="font-family:var(--mono); font-size:11.5px; color:var(--text-muted);">${esc(l.workflow_id || '—')}</td>
        <td>${Object.entries(l.resources || {}).map(([k,v]) => `<span class="mini-tag">${esc(k)}:${esc(v)}</span>`).join(' ')}</td>
        <td style="text-align:right;">${l.workflow_id ? `<span style="color:var(--accent); font-weight:500;">Inspect DAG →</span>` : ''}</td>
      </tr>
    `).join('');

    const waiterRows = (rm.waiters || []).map(w => `
      <tr ${w.workflow_id ? `data-jump-wf="${esc(w.workflow_id)}" data-jump-task="${esc(w.task_id)}"` : ''}>
        <td style="font-family:var(--mono); font-size:11.5px;">${esc(w.task_id)}</td>
        <td style="font-family:var(--mono); font-size:11.5px; color:var(--text-muted);">${esc(w.workflow_id || '—')}</td>
        <td>${Object.entries(w.resources || {}).map(([k,v]) => `<span class="mini-tag wait">⏳ ${esc(k)}:${esc(v)}</span>`).join(' ')}</td>
        <td style="text-align:right;">${w.workflow_id ? `<span style="color:var(--accent); font-weight:500;">Inspect DAG →</span>` : ''}</td>
      </tr>
    `).join('');

    return `
      <div class="rm-card">
        <div class="rm-header">
          <div style="display:flex; align-items:center; gap:10px;">
            <span class="dot dot-RUNNING"></span>
            <h3 style="margin:0; font-size:15px;">${esc(rm.workflow_id)}</h3>
            <span class="badge badge-queue">queue:${esc(rm.task_queue)}</span>
          </div>
          ${state.readOnly ? '' : `<button class="btn btn-sm" data-edit-rm="${esc(rm.workflow_id)}">Edit Capacity</button>`}
        </div>

        ${rm.error ? `<div class="code-block error">${esc(rm.error)}</div>` : ''}

        <div class="pools-grid">${poolsHtml || '<div style="color:var(--text-muted);">No resources configured.</div>'}</div>

        <div>
          <div class="section-label">Active Leases (${(rm.leases || []).length})</div>
          ${(rm.leases || []).length ? `
            <table class="data-table">
              <thead><tr><th>Task</th><th>DAG Workflow</th><th>Held Resources</th><th></th></tr></thead>
              <tbody>${leaseRows}</tbody>
            </table>
          ` : `<div style="color:var(--text-dim); font-size:12px;">No active leases.</div>`}
        </div>

        <div>
          <div class="section-label">Queued Waiters (${(rm.waiters || []).length})</div>
          ${(rm.waiters || []).length ? `
            <table class="data-table">
              <thead><tr><th>Task</th><th>DAG Workflow</th><th>Requested Resources</th><th></th></tr></thead>
              <tbody>${waiterRows}</tbody>
            </table>
          ` : `<div style="color:var(--text-dim); font-size:12px;">No tasks waiting on resources.</div>`}
        </div>
      </div>
    `;
  }).join('');
}

/* ---------------- EDIT CAPACITY MODAL ---------------- */
function openCapModal(rmId) {
  const rm = state.resources.find(m => m.workflow_id === rmId);
  if (!rm) return;
  state.editingRmId = rmId;
  state.editingRmOriginalPools = new Set((rm.pools || []).map(p => p.name));
  document.getElementById('capModalWfId').textContent = rmId;
  const errEl = document.getElementById('capError');
  if (errEl) {
    errEl.style.display = 'none';
    errEl.textContent = '';
  }
  const rows = document.getElementById('capRows');
  rows.innerHTML = '';
  (rm.pools || []).forEach(p => addCapRow(p.name, p.capacity));
  if (!rm.pools || !rm.pools.length) addCapRow('db', 2);
  document.getElementById('capModal').classList.add('open');
}

function addCapRow(name, cap) {
  const row = document.createElement('div');
  row.className = 'cap-row';
  row.innerHTML = `
    <input class="cap-input cap-name" placeholder="resource name" value="${esc(name)}" />
    <input class="cap-input cap-val" type="number" min="0" step="1" value="${esc(cap)}" />
    <button class="btn btn-sm" data-remove-parent="1" title="Remove resource pool">✕</button>
  `;
  document.getElementById('capRows').appendChild(row);
}

function closeCapModal() {
  document.getElementById('capModal').classList.remove('open');
  state.editingRmId = null;
  state.editingRmOriginalPools = new Set();
}

async function saveCapacity() {
  if (!state.editingRmId) return;
  const errEl = document.getElementById('capError');
  const showCapErr = msg => {
    if (errEl) {
      errEl.textContent = msg;
      errEl.style.display = 'block';
    } else {
      showToast(msg);
    }
  };
  if (errEl) {
    errEl.style.display = 'none';
    errEl.textContent = '';
  }

  const capacity = {};
  const rowEls = Array.from(document.querySelectorAll('#capRows .cap-row'));
  for (const row of rowEls) {
    const name = row.querySelector('.cap-name').value.trim();
    const rawVal = row.querySelector('.cap-val').value.trim();
    if (!name && !rawVal) continue;
    if (!name) {
      showCapErr('Resource name cannot be empty.');
      return;
    }
    const parsed = Number(rawVal);
    if (!rawVal || !Number.isInteger(parsed) || parsed < 0) {
      showCapErr(`Capacity for "${name}" must be a non-negative integer.`);
      return;
    }
    capacity[name] = parsed;
  }
  const remove = Array.from(state.editingRmOriginalPools || []).filter(
    name => !(name in capacity)
  );
  try {
    await fetchJson(`/api/resources/capacity?workflow_id=${encodeURIComponent(state.editingRmId)}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ capacity, remove }),
    });
    showToast('Resource capacity updated');
    closeCapModal();
    setTimeout(fetchResources, 250);
  } catch (err) {
    showCapErr(`Update failed: ${err.message}`);
  }
}

/* ---------------- POLLING LOOP ---------------- */
async function refreshAll(manual = false) {
  if (state._refreshInFlight && !manual) return;
  state._refreshInFlight = true;
  try {
    const isRunningSelected = !state.runDetail || state.runDetail.status === 'RUNNING';
    const hasRunningAny = state.runs.some(r => r.status === 'RUNNING');
    const shouldFetchResources = manual || state.view === 'resources' || hasRunningAny || !state._resLoaded;
    const shouldFetchBackfills = manual || state.view === 'backfills' || !state._bfLoaded;
    const shouldFetchSchedules = manual || state.view === 'schedules' || !state._schedLoaded;
    if (shouldFetchResources) state._resLoaded = true;
    if (shouldFetchBackfills) state._bfLoaded = true;
    if (shouldFetchSchedules) state._schedLoaded = true;

    if (!state._healthLoaded) {
      await fetchHealth();
      state._healthLoaded = true;
    }

    await Promise.all([
      state._healthLoaded ? fetchHealth() : Promise.resolve(),
      fetchRuns(),
      shouldFetchResources ? fetchResources() : Promise.resolve(),
      shouldFetchBackfills ? fetchBackfills() : Promise.resolve(),
      shouldFetchSchedules ? fetchSchedules() : Promise.resolve(),
      state.selectedWorkflowId && (manual || isRunningSelected)
        ? fetchSelectedRun(false, manual)
        : Promise.resolve(),
    ]);
    if (manual) showToast('Refreshed');
  } finally {
    state._refreshInFlight = false;
  }
}

function updatePollInterval({ persist = true } = {}) {
  state.pollMs = parseInt(document.getElementById('pollInterval').value, 10);
  if (persist) savePrefs();
  clearInterval(state.pollTimer);
  if (state.pollMs > 0) {
    state.pollTimer = setInterval(() => {
      if (!document.hidden) refreshAll(false);
    }, state.pollMs);
  }
}

async function applyUrlState() {
  const params = new URLSearchParams(window.location.search);
  const urlView = params.get('view');
  const urlWf = params.get('wf');
  const urlRun = params.get('run');
  const urlTask = params.get('task');
  const urlTab = params.get('tab');

  state._suppressUrlSync = true;
  try {
    const validViews = new Set(['runs', 'backfills', 'schedules', 'resources']);
    const targetView = validViews.has(urlView) ? urlView : 'runs';
    switchView(targetView, { pushUrl: false });

    const targetTab = ['graph', 'table', 'summary'].includes(urlTab) ? urlTab : state.subTab;
    switchSubTab(targetTab, { pushUrl: false, persist: false });

    setRunStatusFilter(state.runStatusFilter, { persist: false, refresh: false });
    setRunsGroupBy(state.runsGroupBy, { persist: false });

    if (urlWf) {
      await selectRun(urlWf, urlRun || null, urlTask || null, { pushUrl: false });
    } else if (state.selectedWorkflowId) {
      state.selectedWorkflowId = null;
      state.selectedRunId = null;
      state.selectedTaskId = null;
      state.runDetail = null;
      document.getElementById('runDetailContainer').style.display = 'none';
      document.getElementById('noRunSelected').style.display = 'flex';
      renderRunsList();
    }
  } finally {
    state._suppressUrlSync = false;
  }
}

window.addEventListener('popstate', () => {
  applyUrlState();
});

window.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') {
    closeTraceModal();
    closeCapModal();
    closeTriggerModal();
  }
});

function bindDelegatedHandlers() {
  document.getElementById('runsList')?.addEventListener('click', (e) => {
    const fam = e.target.closest('.family-header[data-family]');
    if (fam) {
      toggleFamilyGroup(fam.dataset.family);
      return;
    }
    const row = e.target.closest('.run-item[data-wf-id]');
    if (row) {
      selectRun(row.dataset.wfId, row.dataset.runId || null);
    }
  });

  document.getElementById('dagNodesLayer')?.addEventListener('click', (e) => {
    const card = e.target.closest('.dag-node-card[data-task-id]');
    if (card) {
      e.stopPropagation();
      selectTask(card.dataset.taskId);
    }
  });

  document.getElementById('taskTableBody')?.addEventListener('click', (e) => {
    const tr = e.target.closest('tr[data-task-id]');
    if (tr) selectTask(tr.dataset.taskId);
  });

  document.getElementById('inspBody')?.addEventListener('click', (e) => {
    const copyEl = e.target.closest('[data-copy-text]');
    if (copyEl) {
      copyText(copyEl.dataset.copyText, copyEl.dataset.copyLabel || 'Copied');
      return;
    }
    const dep = e.target.closest('.dep-link[data-task-id]');
    if (dep) selectTask(dep.dataset.taskId);
  });

  document.getElementById('resourcesShell')?.addEventListener('click', (e) => {
    const editBtn = e.target.closest('[data-edit-rm]');
    if (editBtn) {
      openCapModal(editBtn.dataset.editRm);
      return;
    }
    const row = e.target.closest('tr[data-jump-wf]');
    if (row) {
      jumpToLease(row.dataset.jumpWf, row.dataset.jumpTask || null);
    }
  });

  document.getElementById('backfillsShell')?.addEventListener('click', (e) => {
    const cancelBtn = e.target.closest('[data-cancel-bf]');
    if (cancelBtn) {
      cancelBackfill(cancelBtn.dataset.cancelBf, cancelBtn.dataset.cancelBfRun || null);
    }
  });

  document.getElementById('schedulesShell')?.addEventListener('click', (e) => {
    const btn = e.target.closest('[data-sched-action]');
    if (btn) {
      scheduleAction(btn.dataset.schedAction, btn.dataset.schedId);
    }
  });

  const resizer = document.getElementById('sidebarResizer');
  const sidebar = document.getElementById('sidebar');
  if (resizer && sidebar) {
    let dragging = false;
    resizer.addEventListener('mousedown', (e) => {
      e.preventDefault();
      dragging = true;
      resizer.classList.add('dragging');
      document.body.style.cursor = 'col-resize';
      document.body.style.userSelect = 'none';
    });
    window.addEventListener('mousemove', (e) => {
      if (!dragging) return;
      const w = Math.max(260, Math.min(560, Math.round(e.clientX)));
      sidebar.style.width = `${w}px`;
      state.sidebarWidth = w;
    });
    window.addEventListener('mouseup', () => {
      if (!dragging) return;
      dragging = false;
      resizer.classList.remove('dragging');
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
      savePrefs();
    });
  }
}


function bindGlobalUiHandlers() {
  document.addEventListener('click', (e) => {
    const backdrop = e.target.closest('[data-backdrop-close]');
    if (backdrop && e.target === backdrop) {
      const id = backdrop.dataset.backdropClose;
      if (id === 'capModal') closeCapModal();
      else if (id === 'triggerModal') closeTriggerModal();
      else if (id === 'traceModal') closeTraceModal();
      return;
    }

    const removeBtn = e.target.closest('[data-remove-parent]');
    if (removeBtn) {
      removeBtn.parentElement?.remove();
      return;
    }

    const taskChip = e.target.closest('[data-task-status]');
    if (taskChip) {
      setTaskStatusFilter(taskChip.dataset.taskStatus || '');
      return;
    }

    const copyTrace = e.target.closest('[data-copy-trace]');
    if (copyTrace) {
      copySelectedTaskTrace(copyTrace.dataset.copyTrace);
      return;
    }

    const expandTrace = e.target.closest('[data-expand-trace]');
    if (expandTrace) {
      openSelectedTaskTrace(expandTrace.dataset.expandTrace);
      return;
    }

    const el = e.target.closest('[data-action]');
    if (!el) return;
    const act = el.dataset.action;
    if (act === 'switch-view') switchView(el.dataset.view);
    else if (act === 'open-trigger-modal') openTriggerModal();
    else if (act === 'refresh-all') refreshAll(true);
    else if (act === 'toggle-theme') toggleTheme();
    else if (act === 'set-run-status') setRunStatusFilter(el.dataset.status || '');
    else if (act === 'set-runs-group') setRunsGroupBy(el.dataset.group);
    else if (act === 'copy-wf-id') copyText(el.textContent, 'Workflow ID copied');
    else if (act === 'rerun-selected') rerunSelectedRun({ force: false });
    else if (act === 'force-rerun-selected') rerunSelectedRun({ force: true });
    else if (act === 'clone-selected') cloneSelectedRun();
    else if (act === 'cancel-selected') cancelSelectedRun();
    else if (act === 'switch-subtab') switchSubTab(el.dataset.sub);
    else if (act === 'zoom-in') zoomBy(1.18);
    else if (act === 'zoom-out') zoomBy(1 / 1.18);
    else if (act === 'fit-graph') fitGraph();
    else if (act === 'toggle-layout') toggleLayoutDir();
    else if (act === 'copy-summary') copyText(state.runDetail?.summary_text || '', 'Summary copied');
    else if (act === 'toggle-summary-verbose') toggleSummaryVerbose();
    else if (act === 'close-inspector') selectTask(null);
    else if (act === 'close-cap-modal') closeCapModal();
    else if (act === 'add-cap-row') addCapRow('', 1);
    else if (act === 'save-capacity') saveCapacity();
    else if (act === 'close-trigger-modal') closeTriggerModal();
    else if (act === 'inspect-trigger') inspectTriggerTask();
    else if (act === 'trigger-mode') switchTriggerParamMode(el.dataset.mode);
    else if (act === 'submit-trigger') submitTriggerTask();
    else if (act === 'copy-trace') copyText(state.activeTraceText || '', 'Stack trace copied');
    else if (act === 'close-trace-modal') closeTraceModal();
    else if (act === 'load-more-runs') fetchRuns({ append: true });
  });

  document.addEventListener('change', (e) => {
    const el = e.target.closest('[data-action="poll-interval"]');
    if (el) updatePollInterval();
  });

  document.addEventListener('input', (e) => {
    const el = e.target.closest('[data-action]');
    if (!el) return;
    if (el.dataset.action === 'filter-runs') renderRunsList();
    else if (el.dataset.action === 'filter-tasks') renderTaskTable();
  });

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && e.target.closest('[data-action="inspect-on-enter"]')) {
      e.preventDefault();
      inspectTriggerTask();
    }
  });
}

(async function bootstrap() {
  bindGlobalUiHandlers();
  bindDelegatedHandlers();
  loadPrefs();
  updatePollInterval({ persist: false });
  await applyUrlState();
  await refreshAll(false);
})();
