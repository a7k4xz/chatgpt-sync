#!/usr/bin/env node
// chatgpt-sync — incremental ChatGPT (incl. Business/Team workspace) archiver with an offline viewer.
//
//   sync            fetch new/changed chats, render them, reconcile dump/ ↔ selected/   (default)
//   reconcile       local only: move chats between dump/ and selected/ per urls.txt, refresh index
//   rebuild         local only: re-render every archived chat (md/html/canvas files) from its conversation.json
//   standalone ID   write a single self-contained HTML file for one chat (id or URL), assets inlined
//   setup-viewer    download the viewer libraries (marked, DOMPurify, highlight.js, KaTeX) via npm
//   set-token, set-archive-dir, set-workspace-id, set-throttle, set-proxy
//                   update settings in ~/.config/chatgpt-sync/env
//
// Flags: --full (scan the entire chat list and verify changed chats), --no-files, --max N
//
// Per chat you get:  conversation.json (lossless) · conversation.md · index.html (interactive viewer)
//                    canvas/ (every canvas, latest version, as real files) · files/ (images, attachments)
// Plus ROOT/index.html: searchable browser for the whole archive.
//
// Uses ChatGPT's unofficial backend API with your browser session's bearer token.

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline/promises';
import { spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import http from 'node:http';
import { createRequire } from 'node:module';
import { Writable } from 'node:stream';

const VIEW_VERSION = 2; // bump when the rendered output format changes → auto-rebuild on next run
const HOME = os.homedir();
const ENV_FILE = path.join(HOME, '.config', 'chatgpt-sync', 'env');
const PATH_UNIT = path.join(HOME, '.config', 'systemd', 'user', 'chatgpt-sync.path');
const ENV_ASSIGNMENT = /^\s*([a-zA-Z_][a-zA-Z_0-9]*)\s*=\s*([^\r\n]*?)\s*$/;

function readEnvFile() {
  try {
    return fs.readFileSync(ENV_FILE, 'utf8');
  } catch (e) {
    if (e.code === 'ENOENT') return '';
    throw e;
  }
}

function loadEnvFile() {
  const settings = new Map();
  for (const line of readEnvFile().split('\n')) {
    const m = line.match(ENV_ASSIGNMENT);
    if (!m) continue;
    let value = m[2];
    if (value.startsWith('"') && value.endsWith('"')) value = value.slice(1, -1).replace(/\\([\\`"$])/g, '$1');
    else if (value.startsWith("'") && value.endsWith("'")) value = value.slice(1, -1);
    settings.set(m[1], value);
  }
  for (const [key, value] of settings) {
    if (process.env[key] === undefined) process.env[key] = value;
  }
}

const TOKEN_FROM_ENV = process.env.CHATGPT_BEARER_TOKEN !== undefined;
try {
  loadEnvFile();
} catch (e) {
  console.error(`Cannot read configuration: ${e.message}`);
  process.exit(1);
}

function archivePath(value) {
  if (value === '~' || value.startsWith('~/')) value = path.join(HOME, value.slice(1));
  return path.resolve(value);
}

const BASE = 'https://chatgpt.com';
const API_BASE = (process.env.CHATGPT_BASE || BASE).replace(/\/$/, '');
const ROOT = archivePath(process.env.CHATGPT_ARCHIVE_DIR || path.join(HOME, 'chatgpt-archive'));
const META = path.join(ROOT, '.meta');
const VIEWER = path.join(ROOT, '.viewer');
const URLS = path.join(ROOT, 'urls.txt');
const STATE = path.join(META, 'state.json');
const INDEX = path.join(META, 'index.json');
const LOCK = path.join(META, 'lock');
const NEEDS_TOKEN = path.join(META, 'NEEDS_TOKEN');
const UA = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

const args = process.argv.slice(2);
const positional = args.filter((arg, i) => arg !== '--max' && args[i - 1] !== '--max' &&
  !['--full', '--no-files'].includes(arg));
const cmd = positional[0] || 'sync';
const FULL = args.includes('--full');
const NO_FILES = args.includes('--no-files');
const maxIdx = args.indexOf('--max');
const MAX = maxIdx >= 0 ? Number(args[maxIdx + 1]) : Infinity;
const INDEX_TEXT_CAP = Number(process.env.CHATGPT_INDEX_TEXT_CAP || 40000); // chars of full-text kept per chat in the search index

const DEFAULT_THROTTLE = 6000;
const MAX_THROTTLE = Math.floor(2147483647 / 1.5); // Account for jitter within Node's timer limit.
const DEFAULT_LOOKBACK_SECONDS = 3 * 24 * 3600;
const MAX_LOOKBACK_SECONDS = 90 * 24 * 3600;
const DEFAULT_RECONCILE_SECONDS = 30 * 24 * 3600;
const DEFAULT_INTEGRITY_DAYS = 30;
const DEFAULT_INTEGRITY_SAMPLES = 2;
let baseThrottleMs = DEFAULT_THROTTLE;
let adaptiveThrottleMs = 0;
let activeIndex = null;
let runStats = null;
const normalizeToken = (value) => value.trim().replace(/^Authorization:\s*/i, '').replace(/^Bearer\s+/i, '').trim();
const BEARER_TOKEN = /^[A-Za-z0-9._~+/-]+=*$/;
const TOKEN = normalizeToken(process.env.CHATGPT_BEARER_TOKEN || '');

const log = (...a) => console.log(new Date().toISOString(), ...a);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const nowSec = () => Date.now() / 1000;
const UUID = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/i;
const isChatId = (id) => typeof id === 'string' && id.match(UUID)?.[0] === id;
const FILE_ID = /^[a-z0-9_-]+$/i;

function envNumber(name, fallback, min, max) {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || value < min || value > max) throw new Error(`${name} must be a number from ${min} to ${max}`);
  return value;
}

function bump(key, amount = 1) {
  if (activeIndex?.metrics) activeIndex.metrics[key] = (activeIndex.metrics[key] || 0) + amount;
  if (runStats) runStats[key] = (runStats[key] || 0) + amount;
}

// ───────────────────────── state & local helpers ─────────────────────────

function writeAtomic(p, data) {
  const tmp = p + '.' + crypto.randomUUID();
  let fd = null;
  try {
    fd = fs.openSync(tmp, 'wx', 0o600);
    fs.writeFileSync(fd, data);
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = null;
    fs.renameSync(tmp, p);
    try {
      const dirFd = fs.openSync(path.dirname(p), 'r');
      try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
    } catch {}
  } finally {
    if (fd !== null) {
      try { fs.closeSync(fd); } catch {}
    }
    fs.rmSync(tmp, { force: true });
  }
}
// Only touch the file when content changed (keeps the systemd path-watcher on ROOT quiet).
function writeIfChanged(p, data) {
  try {
    if (fs.readFileSync(p, 'utf8') === data) return false;
  } catch {}
  writeAtomic(p, data);
  return true;
}

function loadState() {
  let state;
  try {
    state = JSON.parse(fs.readFileSync(STATE, 'utf8'));
  } catch (e) {
    if (e.code === 'ENOENT') return { version: 1, viewVersion: 0, chats: Object.create(null) };
    throw new Error('Cannot read archive state in .meta/state.json', { cause: e });
  }
  if (!state?.chats || typeof state.chats !== 'object' || Array.isArray(state.chats)) throw new Error('Invalid archive state in .meta/state.json');
  Object.setPrototypeOf(state.chats, null);
  return state;
}
const saveState = (s) => writeAtomic(STATE, JSON.stringify(s, null, 1));

// ───────────────────────── persistent sync index ─────────────────────────

const INDEX_VERSION = 2;
const QUEUE_PRIORITY = { selected: 0, new: 1, updated: 1, timestamp: 1, incomplete: 2, resume: 2, partial: 2, failed: 2, integrity: 3, reconcile: 4 };

function indexSettings() {
  const lookback = envNumber('CHATGPT_LOOKBACK_HOURS', DEFAULT_LOOKBACK_SECONDS / 3600, 1, MAX_LOOKBACK_SECONDS / 3600) * 3600;
  const reconcile = envNumber('CHATGPT_RECONCILE_DAYS', DEFAULT_RECONCILE_SECONDS / 86400, 1, 3650) * 86400;
  const integrityDays = envNumber('CHATGPT_INTEGRITY_DAYS', DEFAULT_INTEGRITY_DAYS, 1, 3650);
  const integritySamples = envNumber('CHATGPT_INTEGRITY_SAMPLES', DEFAULT_INTEGRITY_SAMPLES, 0, 100);
  return {
    lookbackBase: lookback,
    lookbackMax: Math.max(MAX_LOOKBACK_SECONDS, lookback),
    reconcile,
    integrityDays,
    integritySamples,
  };
}

function freshIndex() {
  const settings = indexSettings();
  const now = nowSec();
  return {
    version: INDEX_VERSION,
    createdAt: now,
    updatedAt: now,
    watermark: 0,
    window: {
      baseSeconds: settings.lookbackBase,
      lookbackSeconds: settings.lookbackBase,
      maxSeconds: settings.lookbackMax,
      reason: 'initial overlap window',
      lastExpandedAt: null,
    },
    reconcile: {
      intervalSeconds: settings.reconcile,
      nextAt: now + settings.reconcile,
      active: false,
      startedAt: null,
      lastCompletedAt: null,
    },
    integrity: {
      intervalSeconds: settings.integrityDays * 86400,
      sampleSize: settings.integritySamples,
    },
    adaptive: { throttleMs: 0, updatedAt: null },
    queue: [],
    items: Object.create(null),
    discrepancies: [],
    metrics: {
      requests: 0, listPages: 0, contentFetches: 0, newDiscovered: 0, updatedDetected: 0, unchangedSkipped: 0,
      synced: 0, failed: 0, partial: 0, discrepancies: 0, sessionFailures: 0, rateLimited: 0, unexpectedMarkup: 0,
      integrityChecks: 0, reconcileChecks: 0, runs: 0, lastRun: null,
    },
  };
}

function normalizeIndex(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) throw new Error('Invalid sync index in .meta/index.json');
  if (!raw.items || typeof raw.items !== 'object' || Array.isArray(raw.items)) throw new Error('Invalid sync index in .meta/index.json');
  Object.setPrototypeOf(raw.items, null);
  const defaults = freshIndex();
  raw.version = INDEX_VERSION;
  raw.createdAt = Number.isFinite(raw.createdAt) ? raw.createdAt : defaults.createdAt;
  raw.updatedAt = Number.isFinite(raw.updatedAt) ? raw.updatedAt : defaults.updatedAt;
  raw.watermark = Number.isFinite(raw.watermark) ? raw.watermark : 0;
  raw.window = { ...defaults.window, ...(raw.window || {}) };
  raw.window.lookbackSeconds = Math.min(raw.window.maxSeconds, Math.max(raw.window.baseSeconds, Number(raw.window.lookbackSeconds) || raw.window.baseSeconds));
  raw.reconcile = { ...defaults.reconcile, ...(raw.reconcile || {}) };
  raw.integrity = { ...defaults.integrity, ...(raw.integrity || {}) };
  raw.adaptive = { ...defaults.adaptive, ...(raw.adaptive || {}) };
  const queue = [];
  const queuedIds = new Set();
  for (const entry of Array.isArray(raw.queue) ? raw.queue : []) {
    if (!entry || !isChatId(entry.id) || queuedIds.has(entry.id)) continue;
    queuedIds.add(entry.id);
    const reason = Object.hasOwn(QUEUE_PRIORITY, entry.reason) ? entry.reason : 'incomplete';
    queue.push({
      id: entry.id,
      reason,
      enqueuedAt: Number.isFinite(entry.enqueuedAt) ? entry.enqueuedAt : nowSec(),
      attempts: Number.isFinite(entry.attempts) ? entry.attempts : 0,
      nextAttemptAt: Number.isFinite(entry.nextAttemptAt) ? entry.nextAttemptAt : 0,
    });
  }
  raw.queue = queue;
  raw.discrepancies = Array.isArray(raw.discrepancies) ? raw.discrepancies.slice(-200) : [];
  raw.metrics = { ...defaults.metrics, ...(raw.metrics || {}) };
  for (const item of Object.values(raw.items)) {
    if (!item || typeof item !== 'object' || !isChatId(item.id || '')) continue;
    item.status = ['synced', 'pending', 'syncing', 'failed', 'partial'].includes(item.status) ? item.status : 'pending';
    item.failureCount = Number.isFinite(item.failureCount) ? item.failureCount : 0;
    item.pendingFiles = Array.isArray(item.pendingFiles) ? item.pendingFiles.filter((f) => typeof f === 'string' && FILE_ID.test(f)) : [];
    item.lastError = typeof item.lastError === 'string' ? item.lastError : '';
  }
  return raw;
}

function latestMessageId(conv) {
  const mapping = conv?.mapping || {};
  if (typeof conv?.current_node === 'string' && Object.hasOwn(mapping, conv.current_node)) return conv.current_node;
  let best = null;
  let bestTime = -Infinity;
  for (const [nodeId, node] of Object.entries(mapping)) {
    const t = node?.message?.create_time;
    if (typeof t === 'number' && t > bestTime) {
      bestTime = t;
      best = nodeId;
    }
  }
  return best || Object.keys(mapping).at(-1) || null;
}

const conversationHash = (conv) => crypto.createHash('sha256').update(JSON.stringify(conv)).digest('hex');

function validateConversation(id, conv) {
  if (!conv || typeof conv !== 'object' || Array.isArray(conv)) throw new Error('Invalid conversation payload');
  if (conv.id !== undefined && conv.id !== id) throw new Error('Conversation ID does not match the requested chat');
  if (!conv.mapping || typeof conv.mapping !== 'object' || Array.isArray(conv.mapping)) throw new Error('Conversation payload has no message mapping');
  return conv;
}

function scheduleNextVerify(index) {
  const interval = Math.max(1, index.integrity.intervalSeconds);
  return nowSec() + interval * (0.25 + Math.random() * 0.75);
}

function readLocalConversation(state, id, rel = locate(state, id)) {
  if (!rel) return null;
  try {
    const conv = JSON.parse(fs.readFileSync(path.join(ROOT, rel, 'conversation.json'), 'utf8'));
    return validateConversation(id, conv);
  } catch {
    return null;
  }
}

function itemFromArchive(state, id, rec, index) {
  const now = nowSec();
  const conv = readLocalConversation(state, id);
  if (!conv) {
    return {
      id, title: rec.title || '', update: rec.update || 0, lastCrawledAt: null, lastAttemptAt: null,
      lastVerifiedAt: null, nextVerifyAt: 0, latestMessageId: null, contentHash: null,
      status: 'pending', failureCount: 0, lastError: 'local conversation data missing or unreadable', pendingFiles: [],
    };
  }
  let crawled = now;
  try {
    const rel = locate(state, id);
    if (rel) crawled = Math.floor(fs.statSync(path.join(ROOT, rel, 'conversation.json')).mtimeMs / 1000);
  } catch {}
  return {
    id, title: conv.title || rec.title || '', update: rec.update || epoch(conv.update_time) || 0,
    lastCrawledAt: crawled, lastAttemptAt: null, lastVerifiedAt: null,
    nextVerifyAt: now + Math.random() * Math.max(1, index.integrity.intervalSeconds),
    latestMessageId: latestMessageId(conv), contentHash: conversationHash(conv),
    status: 'synced', failureCount: 0, lastError: '', pendingFiles: [],
  };
}

function enqueue(index, id, reason, { retryNow = false } = {}) {
  let entry = index.queue.find((e) => e.id === id);
  if (!entry) {
    entry = { id, reason, enqueuedAt: nowSec(), attempts: 0, nextAttemptAt: 0 };
    index.queue.push(entry);
  } else {
    if ((QUEUE_PRIORITY[reason] ?? 9) < (QUEUE_PRIORITY[entry.reason] ?? 9)) entry.reason = reason;
    if (retryNow) entry.nextAttemptAt = 0;
  }
  return entry;
}

function removeQueueEntry(index, id) {
  const i = index.queue.findIndex((e) => e.id === id);
  if (i >= 0) index.queue.splice(i, 1);
}

function loadIndex(state) {
  let raw = null;
  let changed = false;
  try {
    raw = JSON.parse(fs.readFileSync(INDEX, 'utf8'));
  } catch (e) {
    if (e.code !== 'ENOENT') throw new Error('Cannot read sync index in .meta/index.json', { cause: e });
    raw = freshIndex();
    changed = true;
  }
  const index = normalizeIndex(raw);
  for (const item of Object.values(index.items)) {
    if (item.status === 'syncing') {
      item.status = 'pending';
      enqueue(index, item.id, 'resume', { retryNow: true });
      changed = true;
    }
  }
  for (const [id, rec] of Object.entries(state.chats)) {
    if (!isChatId(id)) continue;
    if (!index.items[id]) {
      index.items[id] = itemFromArchive(state, id, rec, index);
      if (index.items[id].status !== 'synced') enqueue(index, id, 'incomplete');
      changed = true;
    }
  }
  for (const entry of index.queue) {
    if (!index.items[entry.id]) {
      index.items[entry.id] = {
        id: entry.id, title: '', update: 0, lastCrawledAt: null, lastAttemptAt: null,
        lastVerifiedAt: null, nextVerifyAt: 0, latestMessageId: null, contentHash: null,
        status: 'pending', failureCount: 0, lastError: '', pendingFiles: [],
      };
      changed = true;
    }
  }
  return { index, changed };
}

function saveIndex(index) {
  index.updatedAt = nowSec();
  writeAtomic(INDEX, JSON.stringify(index));
}

function recordDiscrepancy(index, kind, id, detail) {
  index.discrepancies.push({ at: new Date().toISOString(), kind, id: id || null, detail });
  if (index.discrepancies.length > 200) index.discrepancies.splice(0, index.discrepancies.length - 200);
  bump('discrepancies');
  log(`discrepancy [${kind}]${id ? ` ${id}` : ''}: ${detail}`);
}

function expandLookback(index, id, why) {
  const w = index.window;
  const old = w.lookbackSeconds;
  w.lookbackSeconds = Math.min(w.maxSeconds, Math.max(w.baseSeconds * 2, Math.round(old * 2)));
  if (w.lookbackSeconds > old) {
    w.reason = why;
    w.lastExpandedAt = nowSec();
    log(`recrawl depth: lookback ${Math.round(old / 3600)}h → ${Math.round(w.lookbackSeconds / 3600)}h (${why}${id ? `; ${id}` : ''})`);
  }
}

function retryDelay(attempts) {
  if (baseThrottleMs === 0) return 0;
  const base = 15 * 60;
  const delay = Math.min(24 * 3600, base * 2 ** Math.min(Math.max(0, attempts - 1), 6));
  return Math.round(delay * (0.85 + Math.random() * 0.3));
}

function shuffle(list) {
  for (let i = list.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [list[i], list[j]] = [list[j], list[i]];
  }
  return list;
}

function orderedQueue(index) {
  const buckets = new Map();
  for (const entry of index.queue) {
    const p = QUEUE_PRIORITY[entry.reason] ?? 9;
    if (!buckets.has(p)) buckets.set(p, []);
    buckets.get(p).push(entry);
  }
  const out = [];
  for (const p of [...buckets.keys()].sort((a, b) => a - b)) out.push(...shuffle(buckets.get(p)));
  return out;
}

function selectedChatId(url) {
  if (!url || !['https:', 'http:'].includes(url.protocol) || url.username || url.password ||
      !['chatgpt.com', 'chat.openai.com'].includes(url.hostname)) return null;
  const id = url.pathname.match(/^\/(?:g\/[^/]+\/)?c\/([^/]+)\/?$/)?.[1];
  return isChatId(id) ? id.toLowerCase() : null;
}

function readSelected() {
  const selected = new Map();
  if (!fs.existsSync(URLS)) return selected;
  const ancestors = [];
  for (const raw of fs.readFileSync(URLS, 'utf8').replace(/^\uFEFF/, '').split(/\r?\n/)) {
    const line = raw.trim();
    if (!line || line.startsWith('#')) continue;
    const link = line.match(/^-\s+\[(.*)\]\((.+)\)$/);
    if (!link) {
      ancestors.length = 0;
      const value = line.replace(/\s+#.*$/, '').trim();
      const id = isChatId(value) ? value.toLowerCase() : selectedChatId(URL.parse(value));
      if (id && !selected.has(id)) selected.set(id, []);
      continue;
    }

    const indent = raw.match(/^[ \t]*/)[0].replace(/\t/g, '  ').length;
    while (ancestors.length && ancestors.at(-1).indent >= indent) ancestors.pop();
    const folders = ancestors.at(-1)?.folders || [];
    const url = URL.parse(link[2]);
    const id = selectedChatId(url);
    if (id && !selected.has(id)) selected.set(id, folders);
    if (id || (url?.protocol === 'moz-extension:' && url.pathname === '/sidebery/group.html')) {
      const title = link[1].trim();
      if (title) ancestors.push({ indent, folders: [...folders, title] });
    }
  }
  return selected;
}

const folderSegment = /^folder-[\p{L}\p{N}-]+-[a-f0-9]{16}$/u;

function chatParent(selected, id) {
  const folders = selected.get(id);
  if (!folders) return 'dump';
  return ['selected', ...folders.map((title) => {
    const hash = crypto.createHash('sha256').update(title).digest('hex').slice(0, 16);
    const name = slug(title, 32).replace(/[\uD800-\uDBFF]$/, '') || 'untitled';
    return `folder-${name}-${hash}`;
  })].join('/');
}

function archiveDirectory(rel, create = false) {
  let abs = ROOT;
  for (const segment of rel.split('/')) {
    abs = path.join(abs, segment);
    const entry = fs.lstatSync(abs, { throwIfNoEntry: false });
    if (entry?.isDirectory()) continue;
    if (!create) return null;
    if (entry) throw new Error('Archive path is blocked by a non-directory entry');
    fs.mkdirSync(abs);
  }
  return abs;
}

function locate(state, id) {
  if (!isChatId(id)) return null;
  const dir = state.chats[id]?.dir;
  const parts = typeof dir === 'string' ? dir.split('/') : [];
  const [top] = parts;
  if (parts.length >= 2 && (top === 'selected' || (top === 'dump' && parts.length === 2)) &&
      parts.slice(1, -1).every((part) => folderSegment.test(part)) &&
      /^[^/\\\x00-\x1f\x7f]+$/.test(parts.at(-1)) && parts.at(-1).endsWith('_' + id) &&
      archiveDirectory(dir)) return dir;

  const pending = ['dump', 'selected'];
  while (pending.length) {
    const parent = pending.pop();
    const abs = archiveDirectory(parent);
    if (!abs) continue;
    for (const entry of fs.readdirSync(abs, { withFileTypes: true })) {
      if (!entry.isDirectory()) continue;
      if (entry.name.endsWith('_' + id)) return `${parent}/${entry.name}`;
      if (parent !== 'dump' && folderSegment.test(entry.name)) pending.push(`${parent}/${entry.name}`);
    }
  }
  return null;
}

function pruneFolders(parent) {
  while (parent.startsWith('selected/')) {
    try {
      fs.rmdirSync(path.join(ROOT, parent));
    } catch (e) {
      if (['ENOTEMPTY', 'EEXIST'].includes(e.code)) break;
      if (e.code !== 'ENOENT') throw e;
    }
    parent = path.posix.dirname(parent);
  }
}

function reconcile(state, selected) {
  for (const id of Object.keys(state.chats)) {
    const cur = locate(state, id);
    if (!cur) continue;
    const parent = chatParent(selected, id);
    const want = `${parent}/${path.posix.basename(cur)}`;
    const dest = path.join(ROOT, want);
    const rootLink = archiveRootLink(want);
    const previous = typeof state.chats[id].dir === 'string' ? state.chats[id].dir : cur;
    if (cur !== want) {
      archiveDirectory(parent, true);
      if (fs.lstatSync(dest, { throwIfNoEntry: false })) {
        log(`cannot move chat ${id}: destination already exists`);
        continue;
      }
      fs.renameSync(path.join(ROOT, cur), dest);
      pruneFolders(path.posix.dirname(cur));
      log(`moved chat ${id}`);
    }
    if (rootLink !== archiveRootLink(previous) || rootLink !== archiveRootLink(cur)) {
      const conv = readLocalConversation(state, id, want);
      if (conv) {
        const view = buildView(id, conv, filesOnDisk(dest));
        writeAtomic(path.join(dest, 'index.html'), pageHtml(view, { rootLink }));
      }
    }
    state.chats[id].dir = want;
  }
  saveState(state);
}

function acquireLock() {
  fs.mkdirSync(META, { recursive: true, mode: 0o700 });
  try {
    fs.writeFileSync(LOCK, String(process.pid), { flag: 'wx', mode: 0o600 });
  } catch (e) {
    if (e.code !== 'EEXIST') throw e;
    const pid = Number(fs.readFileSync(LOCK, 'utf8'));
    if (!Number.isSafeInteger(pid) || pid <= 0) throw new Error('Invalid archive lock in .meta/lock');
    let alive = false;
    try {
      process.kill(pid, 0);
      alive = true;
    } catch (error) {
      if (error.code !== 'ESRCH') throw error;
    }
    if (alive) {
      log(`another run is active (pid ${pid}); exiting`);
      process.exit(0);
    }
    fs.writeFileSync(LOCK, String(process.pid));
  }
  const release = () => fs.rmSync(LOCK, { force: true });
  process.on('exit', release);
  process.on('SIGINT', () => process.exit(130));
  process.on('SIGTERM', () => process.exit(143));
}

// ───────────────────────── HTTP ─────────────────────────

class AuthError extends Error {}

function accountId() {
  if (process.env.CHATGPT_ACCOUNT_ID) return process.env.CHATGPT_ACCOUNT_ID.trim();
  try {
    const payload = JSON.parse(Buffer.from(TOKEN.split('.')[1], 'base64url').toString());
    return payload['https://api.openai.com/auth']?.chatgpt_account_id || '';
  } catch {
    return '';
  }
}

function authHeaders(account) {
  if (!TOKEN) throw new AuthError('no CHATGPT_BEARER_TOKEN set');
  if (!BEARER_TOKEN.test(TOKEN)) {
    const source = TOKEN_FROM_ENV ? 'the CHATGPT_BEARER_TOKEN environment variable' : ENV_FILE;
    const reason = TOKEN.includes('…') ? 'contains a Unicode ellipsis' : 'contains invalid characters';
    throw new AuthError(`bearer token from ${source} ${reason}. Copy the full Authorization value from DevTools.`);
  }
  if (typeof account !== 'string' || (account && !/^[\x21-\x7e]+$/.test(account))) {
    throw new Error('invalid workspace ID. Run chatgpt-sync set-workspace-id and paste the chatgpt-account-id header, or leave it blank for auto-detection.');
  }
  const h = {
    Authorization: `Bearer ${TOKEN}`,
    Accept: 'application/json',
    'User-Agent': UA,
    Referer: BASE + '/',
    'Accept-Language': 'en-US,en;q=0.9',
  };
  if (account) h['ChatGPT-Account-Id'] = account;
  return new Headers(h);
}

function proxyUrl(value) {
  try {
    const url = new URL(value);
    if (['http:', 'https:'].includes(url.protocol) && url.pathname === '/' && !url.search && !url.hash) return url.href;
  } catch {}
  throw new Error('enter an HTTP or HTTPS proxy URL (for example, http://proxy.example.com:8080)');
}

function proxyEnvironment() {
  const proxy = process.env.CHATGPT_PROXY?.trim();
  if (proxy === 'off') return { http_proxy: '', https_proxy: '', no_proxy: '*' };
  const httpProxy = proxy || process.env.http_proxy || process.env.HTTP_PROXY;
  const httpsProxy = proxy || process.env.https_proxy || process.env.HTTPS_PROXY;
  return {
    http_proxy: httpProxy ? proxyUrl(httpProxy) : '',
    https_proxy: httpsProxy ? proxyUrl(httpsProxy) : '',
    no_proxy: process.env.no_proxy || process.env.NO_PROXY || '',
  };
}

function configureProxy() {
  const env = proxyEnvironment();
  if (!env.http_proxy && !env.https_proxy && process.env.CHATGPT_PROXY?.trim() !== 'off') return;
  if (http.setGlobalProxyFromEnv) {
    http.setGlobalProxyFromEnv(env);
  } else if (env.http_proxy || env.https_proxy) {
    // Older Node versions can load an optional Undici installation next to the env file.
    const require = createRequire(ENV_FILE);
    let undici;
    try {
      undici = require('undici');
      if (!undici.EnvHttpProxyAgent) throw new Error('missing EnvHttpProxyAgent');
    } catch {
      throw new Error('Proxy support needs Node 24.14+ or Undici 6. Run: npm install --prefix "$HOME/.config/chatgpt-sync" undici@6');
    }
    undici.setGlobalDispatcher(new undici.EnvHttpProxyAgent({
      httpProxy: env.http_proxy || undefined,
      httpsProxy: env.https_proxy || undefined,
      noProxy: env.no_proxy,
    }));
  }
}

class PauseError extends Error {}
class RateLimitError extends PauseError {}
class UnexpectedMarkupError extends Error {}

let syncHeaders;
let lastReq = 0;
let requestCount = 0;
let nextLongPauseAt = 12 + Math.floor(Math.random() * 14);
let consecutiveOk = 0;

const effectiveThrottle = () => Math.max(baseThrottleMs, adaptiveThrottleMs);

function retryAfterMs(value) {
  if (!value) return 0;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - Date.now()) : 0;
}

async function pace() {
  const throttle = effectiveThrottle();
  const target = Math.round(throttle * (0.75 + Math.random() * 0.75));
  const wait = lastReq + target - Date.now();
  if (wait > 0) await sleep(wait);
  if (throttle > 0 && requestCount >= nextLongPauseAt) {
    const pause = Math.round(throttle * (5 + Math.random() * 12));
    log(`pacing: pausing ${Math.round(pause / 1000)}s after ${requestCount} requests`);
    await sleep(pause);
    nextLongPauseAt = requestCount + 10 + Math.floor(Math.random() * 15);
  }
  requestCount++;
  lastReq = Date.now();
}

async function raiseThrottle(reason) {
  const previous = effectiveThrottle();
  adaptiveThrottleMs = Math.min(10 * 60 * 1000, Math.max(baseThrottleMs, previous) * 2);
  if (activeIndex) activeIndex.adaptive = { throttleMs: adaptiveThrottleMs, updatedAt: nowSec() };
  log(`rate limit: ${reason}; adaptive throttle ${Math.round(adaptiveThrottleMs / 100) / 10}s`);
}

function noteSuccess() {
  consecutiveOk++;
  if (adaptiveThrottleMs > baseThrottleMs && consecutiveOk >= 20) {
    adaptiveThrottleMs = Math.max(baseThrottleMs, Math.round(adaptiveThrottleMs * 0.9));
    consecutiveOk = 0;
    if (activeIndex) activeIndex.adaptive = { throttleMs: adaptiveThrottleMs, updatedAt: nowSec() };
  }
}

// Returns a Response, or null on 404 (or any 4xx for unauthenticated signed-URL fetches).
async function request(url, { auth = true } = {}) {
  let target = new URL(url);
  const api = new URL(API_BASE);
  // Keep the session token and workspace header on the configured API origin.
  // Signed attachment URLs are fetched separately without either header.
  let redirects = 0;
  let retriedMarkup = false;
  for (let attempt = 0; attempt < 6; attempt++) {
    const localTest = target.origin === api.origin && ['localhost', '127.0.0.1', '[::1]'].includes(target.hostname);
    if ((target.protocol !== 'https:' && !(target.protocol === 'http:' && localTest)) ||
        target.username || target.password || (auth && target.origin !== api.origin)) {
      throw new Error('Rejected an unexpected request destination');
    }
    await pace();
    bump('requests');
    let res;
    try {
      res = await fetch(target, {
        headers: auth ? syncHeaders : { 'User-Agent': UA, Accept: '*/*' },
        redirect: 'manual',
        signal: AbortSignal.timeout(120000),
      });
    } catch {
      if (attempt === 5) break;
      log('network error; retrying');
      const base = effectiveThrottle() > 0 ? 5000 : 25;
      await sleep(Math.round(base * 2 ** attempt * (0.8 + Math.random() * 0.4)));
      continue;
    }
    if (res.status === 403 && auth) {
      bump('sessionFailures');
      const body = (await res.text().catch(() => '')).slice(0, 2000);
      if (/just a moment|cloudflare|cf-chl|challenge/i.test(body)) {
        throw new AuthError('security challenge from the service — crawling paused; wait and refresh the session token');
      }
      throw new AuthError('403 Forbidden — session rejected; check your token and workspace ID');
    }
    if (res.status === 401 && auth) {
      bump('sessionFailures');
      await res.body?.cancel().catch(() => {});
      throw new AuthError('401 Unauthorized — bearer token expired');
    }
    if (res.ok) {
      if (auth) {
        const type = res.headers.get('content-type') || '';
        if (/text\/(?:html|xml)/i.test(type)) {
          const body = (await res.text().catch(() => '')).slice(0, 2000);
          if (/just a moment|cloudflare|cf-chl|challenge|sign in|log in/i.test(body)) {
            bump('sessionFailures');
            throw new AuthError('security challenge or signed-out response from the service — crawling paused; refresh the session token');
          }
          if (retriedMarkup || attempt === 5) {
            bump('unexpectedMarkup');
            throw new UnexpectedMarkupError('Unexpected HTML or XML response from the ChatGPT API');
          }
          retriedMarkup = true;
          log('Unexpected HTML or XML response from the ChatGPT API; retrying');
          await sleep(effectiveThrottle() > 0 ? 5000 : 25);
          continue;
        }
      }
      noteSuccess();
      return res;
    }
    await res.body?.cancel().catch(() => {});
    if ([301, 302, 303, 307, 308].includes(res.status)) {
      const location = res.headers.get('location');
      if (auth || !location || ++redirects > 5) throw new Error('Unexpected redirect while fetching archive content');
      try {
        target = new URL(location, target);
      } catch {
        throw new Error('Invalid attachment redirect');
      }
      attempt--;
      continue;
    }
    if (!auth && res.status >= 400 && res.status < 500) return null;
    if (res.status === 404) return null;
    if (res.status === 429) {
      bump('rateLimited');
      await raiseThrottle('429');
      consecutiveOk = 0;
      const ra = retryAfterMs(res.headers.get('retry-after'));
      const minWait = effectiveThrottle() > 0 ? Math.max(30000 * 2 ** Math.min(attempt, 4), retryAfterMs(res.headers.get('retry-after'))) : 25;
      const wait = Math.round(Math.max(ra, minWait) * (0.9 + Math.random() * 0.2));
      log(`rate limit: sleeping ${Math.round(wait / 100) / 10}s (attempt ${attempt + 1})`);
      if (attempt >= 4) throw new RateLimitError(`rate limited repeatedly; progress saved, try again later`);
      await sleep(Math.min(2147483647, wait));
      continue;
    }
    if (res.status >= 500) {
      if (attempt === 5) break;
      const base = effectiveThrottle() > 0 ? 5000 : 25;
      await sleep(Math.round(base * 2 ** attempt * (0.8 + Math.random() * 0.4)));
      continue;
    }
    throw new Error(`Request failed with HTTP ${res.status}`);
  }
  throw new Error('Request failed after retries');
}

async function responseJson(res) {
  try {
    return await res.json();
  } catch {
    throw new Error('Invalid JSON response from the ChatGPT API');
  }
}

const epoch = (v) => (typeof v === 'number' ? v : v ? Date.parse(v) / 1000 : 0);
const iso = (v) => (typeof v === 'number' ? new Date(v * 1000).toISOString() : v || '');

// ───────────────────────── listing & fetching ─────────────────────────

const LIST_PAGE_SIZE = 28;

// The list endpoint is the only change feed available. Scan pages in update order
// until the adaptive lookback boundary is crossed, or all pages when a full scan
// (--full or a reconciliation pass) is requested.
async function listConversations(index, { cutoff, scanAll }) {
  const out = new Map();
  let pages = 0;
  let complete = true;
  for (const archived of [false, true]) {
    let offset = 0;
    let noNewStreak = 0;
    for (;;) {
      let res;
      try {
        res = await request(`${API_BASE}/backend-api/conversations?offset=${offset}&limit=${LIST_PAGE_SIZE}&order=updated&is_archived=${archived}`);
      } catch (e) {
        if (!(e instanceof UnexpectedMarkupError)) throw e;
        complete = false;
        log(`listing incomplete at offset ${offset} (archived=${archived}); continuing with available chats`);
        break;
      }
      if (!res) throw new Error('ChatGPT conversation list endpoint returned HTTP 404');
      const j = await responseJson(res);
      const items = j?.items;
      if (!Array.isArray(items)) throw new Error('Unexpected ChatGPT conversation list format');
      if (!items.length) break;
      pages++;
      bump('listPages');
      let newCount = 0;
      let minUpdate = Infinity;
      for (const it of items) {
        if (!isChatId(it?.id)) throw new Error('Unexpected conversation ID in the ChatGPT list');
        const upd = epoch(it.update_time);
        if (!out.has(it.id)) newCount++;
        const prev = out.get(it.id);
        if (!prev || upd > prev.update) out.set(it.id, { title: typeof it.title === 'string' ? it.title : '', update: upd });
        if (upd < minUpdate) minUpdate = upd;
      }
      offset += items.length;
      if (newCount === 0) noNewStreak++;
      else noNewStreak = 0;
      if (noNewStreak >= 3) {
        complete = false;
        recordDiscrepancy(index, 'pagination_stalled', null, `conversation list repeated at offset ${offset} for is_archived=${archived}`);
        break;
      }
      if (!scanAll && cutoff > 0 && minUpdate < cutoff) break;
    }
  }
  return { items: out, pages, complete };
}

async function fetchConversation(id) {
  const res = await request(`${API_BASE}/backend-api/conversation/${id}`);
  if (!res) return null;
  bump('contentFetches');
  return responseJson(res);
}

const slug = (t, max = 60) =>
  (t || 'untitled')
    .normalize('NFKD')
    .replace(/[^\p{L}\p{N}]+/gu, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, max)
    .replace(/-+$/, '') || 'untitled';

// Every file reference anywhere in the conversation tree (all branches, all message kinds).
function collectFiles(conv) {
  const files = new Map();
  const walk = (o, depth = 0) => {
    if (!o || typeof o !== 'object' || depth > 8) return;
    if (Array.isArray(o)) return o.forEach((x) => walk(x, depth + 1));
    for (const [k, v] of Object.entries(o)) {
      if (typeof v === 'string' && /asset_pointer$/.test(k) && /^[a-z-]+:\/\//.test(v)) files.set(v.replace(/^.*:\/\//, ''), files.get(v.replace(/^.*:\/\//, '')) || { name: '', mime: '' });
      else if (k === 'attachments' && Array.isArray(v)) {
        for (const a of v) if (a?.id) files.set(a.id, { name: a.name || '', mime: a.mime_type || a.mimeType || '' });
        walk(v, depth + 1);
      } else walk(v, depth + 1);
    }
  };
  for (const node of Object.values(conv.mapping || {})) if (node.message) walk({ c: node.message.content, m: node.message.metadata });
  return files;
}

const MIME_EXT = new Map(Object.entries({ 'image/png': '.png', 'image/jpeg': '.jpg', 'image/webp': '.webp', 'image/gif': '.gif', 'application/pdf': '.pdf', 'text/plain': '.txt', 'text/csv': '.csv' }));

async function downloadFile(fileId, convId, hint, dir) {
  if (typeof fileId !== 'string' || !FILE_ID.test(fileId)) throw new Error('Invalid attachment ID');
  fs.mkdirSync(dir, { recursive: true });
  const have = fs.readdirSync(dir).find((n) => n.startsWith(fileId + '.') || n === fileId);
  if (have) return have;
  const candidates = [
    `/backend-api/files/download/${fileId}`,
    `/backend-api/conversation/${convId}/attachment/${fileId}/download`,
    `/backend-api/files/${fileId}/download`,
  ];
  for (const c of candidates) {
    const meta = await request(API_BASE + c);
    if (!meta) continue;
    let j;
    try {
      j = await meta.json();
    } catch {
      continue;
    }
    if (!j.download_url) continue;
    let u;
    try {
      u = new URL(j.download_url, API_BASE);
    } catch {
      continue;
    }
    const res = await request(u.href, { auth: u.origin === new URL(API_BASE).origin });
    if (!res) continue;
    const ext = path.extname(path.win32.basename(hint.name || j.file_name || ''));
    const safeExt = /^\.[a-z0-9_-]{1,20}$/i.test(ext) ? ext : MIME_EXT.get((res.headers.get('content-type') || '').split(';')[0]);
    const fname = fileId + (safeExt || '.bin');
    writeAtomic(path.join(dir, fname), Buffer.from(await res.arrayBuffer()));
    return fname;
  }
  return null;
}

// fileId → filename, from whatever is already on disk in <chat>/files
function filesOnDisk(chatDir) {
  const m = new Map();
  const d = path.join(chatDir, 'files');
  if (fs.existsSync(d)) {
    for (const entry of fs.readdirSync(d, { withFileTypes: true })) {
      if (entry.isFile() && /^[a-z0-9_-]+(?:\.[a-z0-9_-]{1,20})?$/i.test(entry.name)) {
        m.set(entry.name.replace(/\.[^.]*$/, ''), entry.name);
      }
    }
  }
  return m;
}

// ───────────────────────── canvas replay (after pionxzh/chatgpt-exporter PR #424) ─────────────────────────
// ChatGPT stores a canvas as canmore.create_textdoc / update_textdoc tool calls. Edits are Python regexes
// (re.finditer, DOTALL) with a re.Match.expand-style replacement; we translate them to JS and replay them.

function pyRegexToJs(src) {
  let flags = 'gs'; // ChatGPT applies edits with re.DOTALL
  let multiline = false;
  const lead = src.match(/^\(\?([aiLmsux]+)\)/);
  if (lead) {
    src = src.slice(lead[0].length);
    for (const f of lead[1]) {
      if (f === 'i' && !flags.includes('i')) flags += 'i';
      else if (f === 'm') {
        multiline = true;
        if (!flags.includes('m')) flags += 'm';
      } else if (f === 'x') return null; // verbose mode: not replayable
    }
  }
  let out = '';
  let inClass = false;
  for (let i = 0; i < src.length; i++) {
    const ch = src[i];
    if (ch === '\\') {
      const n = src[i + 1];
      if (n === undefined) return null;
      if (!inClass && n === 'A') out += '(?<![\\s\\S])';
      else if (!inClass && n === 'Z') out += '(?![\\s\\S])';
      else out += ch + n;
      i++;
      continue;
    }
    if (inClass) {
      if (ch === ']') inClass = false;
      out += ch;
      continue;
    }
    if (ch === '[') {
      inClass = true;
      out += ch;
      if (src[i + 1] === '^') {
        out += '^';
        i++;
      }
      if (src[i + 1] === ']') {
        out += '\\]';
        i++;
      }
      continue;
    }
    if (ch === '$') {
      out += multiline ? '$' : '(?=\\n?(?![\\s\\S]))'; // Python's $ also matches before a final newline
      continue;
    }
    if (ch === '(' && src[i + 1] === '?') {
      if (src.startsWith('(?P<', i)) {
        out += '(?<';
        i += 3;
        continue;
      }
      if (src.startsWith('(?P=', i)) {
        const e = src.indexOf(')', i);
        if (e < 0) return null;
        out += '\\k<' + src.slice(i + 4, e) + '>';
        i = e;
        continue;
      }
      if (src.startsWith('(?#', i)) {
        const e = src.indexOf(')', i);
        if (e < 0) return null;
        i = e;
        continue;
      }
    }
    out += ch;
  }
  try {
    return new RegExp(out, flags);
  } catch {
    return null;
  }
}

// Python re.Match.expand semantics for a replacement template.
function pyExpand(t, m) {
  const simple = { n: '\n', t: '\t', r: '\r', a: '\x07', f: '\f', v: '\v', b: '\b', '\\': '\\' };
  let out = '';
  for (let i = 0; i < t.length; i++) {
    const ch = t[i];
    if (ch !== '\\') {
      out += ch;
      continue;
    }
    const n = t[i + 1];
    if (n === undefined) {
      out += '\\';
      break;
    }
    if (n === 'g') {
      const mm = /^g<([^>]+)>/.exec(t.slice(i + 1));
      if (mm) {
        const k = mm[1];
        out += (/^\d+$/.test(k) ? m[+k] : m.groups?.[k]) ?? '';
        i += mm[0].length;
        continue;
      }
    }
    if (/[0-9]/.test(n)) {
      if (n === '0') {
        const oct = /^0[0-7]{0,2}/.exec(t.slice(i + 1))[0];
        out += String.fromCharCode(parseInt(oct, 8));
        i += oct.length;
        continue;
      }
      let digits = n;
      if (/[0-9]/.test(t[i + 2] || '') && +(n + t[i + 2]) < m.length) digits += t[i + 2];
      out += m[+digits] ?? '';
      i += digits.length;
      continue;
    }
    if (n in simple) {
      out += simple[n];
      i++;
      continue;
    }
    out += /[A-Za-z]/.test(n) ? n : '\\' + n; // unknown non-letter escapes are left alone, as in Python
    i++;
  }
  return out;
}

const WHOLE_DOC = /^(?:\(\?s\))?(?:\.\*|\^\.\*\$|\\A\.\*\\Z)$/;

// → { text, whole } or null when the edit cannot be replayed (no match / unsupported pattern / base unknown)
function applyUpdate(text, u) {
  if (typeof u?.pattern !== 'string') return null;
  const repl = typeof u.replacement === 'string' ? u.replacement : '';
  if (WHOLE_DOC.test(u.pattern)) return { text: pyExpand(repl, /^[\s\S]*/.exec(text ?? '')), whole: true };
  if (text == null) return null;
  const re = pyRegexToJs(u.pattern);
  if (!re) return null;
  let ms = [...text.matchAll(re)];
  if (!ms.length) return null;
  if (!u.multiple) ms = ms.slice(0, 1);
  let out = '';
  let last = 0;
  for (const m of ms) {
    out += text.slice(last, m.index) + pyExpand(repl, m);
    last = m.index + m[0].length;
  }
  return { text: out + text.slice(last), whole: false };
}

const LANG_EXT = { python: 'py', jsx: 'jsx', tsx: 'tsx', javascript: 'js', typescript: 'ts', html: 'html', css: 'css', java: 'java', cpp: 'cpp', c: 'c', csharp: 'cs', rust: 'rs', go: 'go', bash: 'sh', shell: 'sh', sql: 'sql', json: 'json', yaml: 'yml', ruby: 'rb', php: 'php', swift: 'swift', kotlin: 'kt', markdown: 'md', latex: 'tex' };
function canvasKind(type) {
  if (!type || type === 'document') return { kind: 'document', lang: 'markdown', ext: 'md' };
  let lang = String(type).replace(/^code\//, '');
  if (lang === 'react') lang = 'jsx';
  return { kind: 'code', lang, ext: Object.hasOwn(LANG_EXT, lang) ? LANG_EXT[lang] : 'txt' };
}

function parseCall(msg) {
  const c = msg.content || {};
  const s = c.content_type === 'code' ? c.text : (c.parts || []).filter((p) => typeof p === 'string').join('');
  try {
    return JSON.parse(s);
  } catch {
    return null;
  }
}

function applyCanvasReply(msg, name, call, canvases, usedSlugs) {
  const cv = msg.metadata?.canvas || {};
  if (cv.is_failure || msg.metadata?.is_failure) return null;
  const isCreate = name.endsWith('create_textdoc');
  if (!isCreate && !name.endsWith('update_textdoc')) return null; // comments / fetches: still in the JSON
  const lastId = Object.keys(canvases).pop();
  const cid = String(cv.textdoc_id || call?.textdoc_id || (isCreate ? 'doc' + Object.keys(canvases).length : lastId || 'doc0'));
  const newDoc = (title, type) => {
    let s = slug(title || 'canvas', 40);
    for (let i = 2; usedSlugs.has(s); i++) s = slug(title || 'canvas', 36) + '-' + i;
    usedSlugs.add(s);
    return (canvases[cid] = { title: title || 'Canvas', ...canvasKind(type), slug: s, versions: [] });
  };

  if (isCreate) {
    if (!call || typeof call.content !== 'string') return { t: 'tool', name, text: '(canvas create call could not be read — the raw call is in conversation.json)' };
    const doc = newDoc(call.name || cv.title, call.type || cv.textdoc_type);
    const n = Number.isSafeInteger(cv.version) ? cv.version : 1;
    doc.versions.push({ n, text: call.content });
    return { t: 'canvas', cid, n, edited: false };
  }

  if (!call || !Array.isArray(call.updates)) return null;
  const doc = canvases[cid] || newDoc(cv.title, cv.textdoc_type);
  const prev = doc.versions[doc.versions.length - 1];
  const baseKnown = !!prev && (cv.from_version == null || cv.from_version === prev.n);
  let text = baseKnown ? prev.text : null;
  const orphan = []; // replacement texts of edits we could not replay
  let failed = 0;
  for (const u of call.updates) {
    const r = applyUpdate(text, u);
    if (r) text = r.text;
    else {
      failed++;
      if (typeof u?.replacement === 'string') orphan.push(u.replacement);
    }
  }
  let note = '';
  if (failed) {
    if (!baseKnown || text == null) {
      note = 'The text before this edit is unknown (a hand edit in the canvas, or a pattern that cannot be replayed), so only the new text of this edit is shown. The full canvas is not recoverable from the chat data.';
      text = orphan.join('\n\n…\n\n');
    } else note = `${failed} edit(s) in this step could not be replayed; text shown reflects the edits that could.`;
  }
  const n = Number.isSafeInteger(cv.version) ? cv.version : (prev ? prev.n + 1 : 1);
  doc.versions.push({ n, text: text ?? '', ...(note ? { note } : {}) });
  return { t: 'canvas', cid, n, edited: true };
}

// ───────────────────────── conversation → view model ─────────────────────────

function linearize(conv) {
  const m = conv.mapping || {};
  let id = conv.current_node;
  if (!id || !m[id]) id = Object.keys(m).sort((a, b) => (m[b].message?.create_time || 0) - (m[a].message?.create_time || 0))[0];
  const chain = [];
  const seen = new Set();
  while (id && Object.hasOwn(m, id) && !seen.has(id)) {
    seen.add(id);
    chain.push(m[id]);
    id = m[id].parent;
  }
  return chain.reverse();
}

const hostOf = (u) => {
  try {
    return new URL(u).hostname.replace(/^www\./, '');
  } catch {
    return u;
  }
};

function cleanText(text, msg) {
  for (const r of msg?.metadata?.content_references || []) {
    if (!r?.matched_text || !text.includes(r.matched_text)) continue;
    let rep = '';
    const links = (Array.isArray(r.items) ? r.items : []).filter((i) => i?.url).slice(0, 3).map((i) => `[${hostOf(i.url)}](${i.url})`);
    if (links.length) rep = ' (' + links.join(', ') + ')';
    else if (typeof r.alt === 'string') rep = r.alt;
    text = text.split(r.matched_text).join(rep);
  }
  return text.replace(/\ue200cite[^\ue201]*\ue201/g, '').replace(/[\ue200-\ue206]/g, '');
}

function partsToMd(parts, files) {
  return (parts || [])
    .map((p) => {
      if (typeof p === 'string') return p;
      if (p?.content_type === 'image_asset_pointer') {
        const id = String(p.asset_pointer || '').replace(/^.*:\/\//, '');
        return files.get(id) ? `![image](files/${files.get(id)})` : `*(image ${id} — not downloaded)*`;
      }
      if (p?.content_type === 'audio_transcription') return p.text || '';
      if (/audio|video/.test(p?.content_type || '')) return `*(${p.content_type})*`;
      return '';
    })
    .filter(Boolean)
    .join('\n\n');
}

// Heuristic for ChatGPT's interactive/HTML elements: any complete-looking HTML string stored in non-text content.
const NOT_WIDGET_KEYS = new Set(['content_references', 'citations', 'search_result_groups', 'canvas', 'attachments', 'safe_urls', 'sonic_classification_result']);
function findHtml(o, out = [], depth = 0) {
  if (depth > 6 || out.length >= 3 || o == null) return out;
  if (typeof o === 'string') {
    if (o.length > 120 && /^\s*(<!doctype html|<html[\s>]|<svg[\s>]|<(div|section|main|style|script|canvas)[\s>])/i.test(o) && (o.match(/<\w+/g) || []).length > 4) out.push(o);
  } else if (Array.isArray(o)) o.forEach((x) => findHtml(x, out, depth + 1));
  else if (typeof o === 'object') for (const [k, v] of Object.entries(o)) if (!NOT_WIDGET_KEYS.has(k)) findHtml(v, out, depth + 1);
  return out;
}

function buildView(id, conv, files) {
  const canvases = Object.create(null);
  const usedSlugs = new Set();
  const turns = [];
  const seenHtml = new Set();
  let cur = null;
  let call = null;
  const asst = (msg) => {
    if (!cur || cur.role !== 'assistant') turns.push((cur = { role: 'assistant', model: '', time: msg.create_time || 0, blocks: [] }));
    return cur;
  };
  const addHtml = (t, objs) => {
    for (const h of findHtml(objs)) {
      const key = crypto.createHash('md5').update(h).digest('hex');
      if (seenHtml.has(key)) continue;
      seenHtml.add(key);
      t.blocks.push({ t: 'html', title: 'Interactive element', html: h });
    }
  };

  for (const node of linearize(conv)) {
    const msg = node.message;
    if (!msg || msg.metadata?.is_visually_hidden_from_conversation) continue;
    const role = msg.author?.role;
    const c = msg.content || {};
    const ct = c.content_type;
    const recipient = msg.recipient || 'all';
    if (role === 'system' || ct === 'user_editable_context' || ct === 'model_editable_context') continue;

    if (role === 'user') {
      const blocks = [];
      const md = partsToMd(c.parts, files) || (typeof c.text === 'string' ? c.text : '');
      if (md.trim()) blocks.push({ t: 'md', text: cleanText(md, msg) });
      for (const a of msg.metadata?.attachments || []) blocks.push({ t: 'file', name: a.name || a.id, href: files.get(a.id) ? `files/${files.get(a.id)}` : '' });
      if (blocks.length) turns.push((cur = { role: 'user', time: msg.create_time || 0, blocks }));
      continue;
    }

    if (role === 'assistant') {
      if (recipient.startsWith('canmore.')) {
        call = parseCall(msg);
        continue;
      }
      const t = asst(msg);
      if (msg.metadata?.model_slug && !t.model) t.model = msg.metadata.model_slug;
      if (recipient !== 'all') {
        const txt = ct === 'code' ? c.text : (c.parts || []).filter((s) => typeof s === 'string').join('\n');
        if (txt?.trim()) t.blocks.push({ t: 'code', lang: ct === 'code' && c.language && c.language !== 'unknown' ? c.language : 'json', text: txt, title: '→ ' + recipient });
        continue;
      }
      if (ct === 'text' || ct === 'multimodal_text') {
        const md = cleanText(partsToMd(c.parts, files), msg);
        if (md.trim()) t.blocks.push({ t: 'md', text: md });
      } else if (ct === 'code') t.blocks.push({ t: 'code', lang: c.language && c.language !== 'unknown' ? c.language : '', text: c.text || '' });
      else if (ct === 'thoughts') {
        const txt = (c.thoughts || []).map((x) => x.content || x.summary || '').filter(Boolean).join('\n\n');
        if (txt) t.blocks.push({ t: 'think', text: txt });
      } else if (ct === 'reasoning_recap') {
        if (c.content) t.blocks.push({ t: 'recap', text: c.content });
      } else if (typeof c.text === 'string' && c.text.trim()) t.blocks.push({ t: 'md', text: cleanText(c.text, msg) });
      else t.blocks.push({ t: 'raw', ct, json: JSON.stringify(c, null, 1) });
      addHtml(t, [ct === 'text' || ct === 'multimodal_text' ? null : c, msg.metadata]);
      continue;
    }

    if (role === 'tool') {
      const name = msg.author?.name || 'tool';
      if (name.startsWith('canmore.')) {
        const b = applyCanvasReply(msg, name, call, canvases, usedSlugs);
        call = null;
        if (b) asst(msg).blocks.push(b);
        continue;
      }
      const t = asst(msg);
      // a tool message that carries a complete HTML document/fragment is an interactive element, whatever its content type
      if (ct !== 'execution_output' && findHtml([c]).length) {
        addHtml(t, [c]);
        continue;
      }
      if (ct === 'execution_output') {
        if (c.text?.trim()) t.blocks.push({ t: 'out', text: c.text });
      } else if (ct === 'text') {
        const txt = (c.parts || []).filter((s) => typeof s === 'string').join('\n');
        if (txt.trim()) t.blocks.push({ t: 'tool', name, text: txt });
      } else if (ct === 'multimodal_text') {
        const md = partsToMd(c.parts, files);
        if (/!\[image\]/.test(md)) t.blocks.push({ t: 'md', text: md });
        else if (md.trim()) t.blocks.push({ t: 'tool', name, text: md });
      } else if (typeof c.text === 'string' && c.text.trim()) t.blocks.push({ t: 'tool', name, text: c.text });
      else if (typeof c.result === 'string' && c.result.trim()) t.blocks.push({ t: 'tool', name, text: c.result });
      else t.blocks.push({ t: 'raw', ct: `${name} · ${ct}`, json: JSON.stringify(c, null, 1) });
      addHtml(t, [ct === 'text' || ct === 'multimodal_text' ? null : c, msg.metadata]);
    }
  }
  return { v: VIEW_VERSION, id, title: conv.title || 'Untitled', url: `${BASE}/c/${id}`, created: conv.create_time || 0, updated: conv.update_time || 0, model: conv.default_model_slug || '', turns: turns.filter((t) => t.blocks.length), canvases };
}

// ───────────────────────── view model → Markdown ─────────────────────────

const fence = (text, lang = '') => {
  const run = Math.max(0, ...(String(text).match(/`+/g) || []).map((s) => s.length));
  const f = '`'.repeat(Math.max(3, run + 1));
  return `${f}${lang}\n${text}\n${f}`;
};
const details = (summary, body) => `<details><summary>${escHtml(summary)}</summary>\n\n${body}\n\n</details>`;

function blockToMd(b, view) {
  switch (b.t) {
    case 'md': return b.text;
    case 'code': return details(`Code${b.title ? ' ' + b.title : ''}${b.lang ? ` (${b.lang})` : ''}`, fence(b.text, b.lang));
    case 'out': return details('Output', fence(b.text));
    case 'think': return details('Thinking', b.text);
    case 'recap': return `*${b.text}*`;
    case 'tool': return details(`Tool: ${b.name}`, fence(b.text));
    case 'raw': return details(`Raw: ${b.ct}`, fence(b.json, 'json'));
    case 'html': return details(b.title, fence(b.html, 'html'));
    case 'file': return `- 📎 ${b.href ? `[${b.name}](${b.href})` : b.name}`;
    case 'canvas': {
      const cv = view.canvases[b.cid];
      const v = cv.versions.find((x) => x.n === b.n) || cv.versions[cv.versions.length - 1];
      const head = `**Canvas: ${cv.title}**${b.edited ? ' (edited)' : ''} · v${v.n}${v.note ? `\n\n> ${v.note}` : ''}`;
      return `${head}\n\n${cv.kind === 'document' ? '---\n\n' + v.text + '\n\n---' : fence(v.text, cv.lang)}`;
    }
  }
  return '';
}

function viewToMarkdown(view) {
  const out = ['---', `title: ${JSON.stringify(view.title)}`, `id: ${view.id}`, `url: ${view.url}`, `created: ${iso(view.created)}`, `updated: ${iso(view.updated)}`, ...(view.model ? [`model: ${view.model}`] : []), '---', '', `# ${view.title}`, ''];
  for (const t of view.turns) {
    out.push(t.role === 'user' ? '## User' : `## Assistant${t.model ? ` (${t.model})` : ''}`, '');
    for (const b of t.blocks) out.push(blockToMd(b, view), '');
  }
  return out.join('\n');
}

function searchText(view) {
  const parts = [];
  for (const t of view.turns) for (const b of t.blocks) if (b.t === 'md') parts.push(b.text);
  for (const cv of Object.values(view.canvases)) parts.push(cv.title, cv.versions[cv.versions.length - 1].text);
  return parts.join('\n').replace(/\s+/g, ' ').slice(0, INDEX_TEXT_CAP);
}

// ───────────────────────── viewer assets & HTML ─────────────────────────

const APP_CSS = String.raw`:root{--bg:#ffffff;--fg:#1f2328;--muted:#656d76;--line:#e3e6ea;--panel:#f6f8fa;--accent:#10a37f;--user:#eef1f5;--code:#f6f8fa;--shadow:0 1px 2px rgba(0,0,0,.04),0 4px 14px rgba(0,0,0,.05);--mark:#fff3a3;color-scheme:light}
@media(prefers-color-scheme:dark){:root:not([data-theme=light]){--bg:#16181c;--fg:#e6e8eb;--muted:#9aa3ad;--line:#2b2f36;--panel:#1d2025;--accent:#19c37d;--user:#262a31;--code:#1d2025;--shadow:0 1px 2px rgba(0,0,0,.4),0 4px 14px rgba(0,0,0,.35);--mark:#5c4b00;color-scheme:dark}}
:root[data-theme=dark]{--bg:#16181c;--fg:#e6e8eb;--muted:#9aa3ad;--line:#2b2f36;--panel:#1d2025;--accent:#19c37d;--user:#262a31;--code:#1d2025;--shadow:0 1px 2px rgba(0,0,0,.4),0 4px 14px rgba(0,0,0,.35);--mark:#5c4b00;color-scheme:dark}
*{box-sizing:border-box}
html{scroll-behavior:smooth;scroll-padding-top:70px}
body{margin:0;background:var(--bg);color:var(--fg);font:16px/1.65 -apple-system,BlinkMacSystemFont,"Segoe UI",Inter,Roboto,"Helvetica Neue",Arial,sans-serif}
a{color:var(--accent)}
.topbar{position:sticky;top:0;z-index:20;display:flex;align-items:center;gap:12px;padding:10px 20px;background:color-mix(in srgb,var(--bg) 88%,transparent);backdrop-filter:blur(10px);border-bottom:1px solid var(--line)}
.topbar .ttl{font-weight:650;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0;flex:1}
.topbar .sub{color:var(--muted);font-size:12.5px;white-space:nowrap}
.tbtn,.btn{font:inherit;font-size:13px;color:var(--fg);background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:4px 10px;cursor:pointer;text-decoration:none;white-space:nowrap}
.tbtn:hover,.btn:hover{border-color:var(--accent)}
.wrap{display:grid;grid-template-columns:250px minmax(0,1fr);gap:8px;max-width:1180px;margin:0 auto;padding:0 16px}
#outline{position:sticky;top:58px;align-self:start;max-height:calc(100vh - 70px);overflow:auto;padding:20px 10px 20px 0;font-size:13px}
#outline h4{margin:14px 0 6px;font-size:11px;letter-spacing:.08em;text-transform:uppercase;color:var(--muted)}
#outline a{display:block;padding:4px 8px;border-radius:6px;color:var(--muted);text-decoration:none;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
#outline a:hover,#outline a.on{background:var(--panel);color:var(--fg)}
#chat{max-width:820px;width:100%;margin:0 auto;padding:22px 0 120px}
.turn{margin:26px 0}
.turn.user{display:flex;justify-content:flex-end}
.bubble{background:var(--user);border-radius:20px;padding:10px 18px;max-width:88%;overflow-wrap:anywhere}
.bubble .md>:first-child{margin-top:0}.bubble .md>:last-child{margin-bottom:0}
.who{display:flex;align-items:center;gap:8px;color:var(--muted);font-size:12.5px;margin-bottom:6px}
.avatar{display:inline-grid;place-items:center;width:22px;height:22px;border-radius:50%;background:var(--accent);color:#fff;font-size:10px;font-weight:700}
.md{overflow-wrap:anywhere}
.md h1,.md h2,.md h3,.md h4{line-height:1.3;margin:1.4em 0 .5em}
.md h1{font-size:1.6em}.md h2{font-size:1.35em}.md h3{font-size:1.15em}
.md p{margin:.7em 0}
.md ul,.md ol{padding-left:1.5em}
.md li{margin:.25em 0}
.md blockquote{margin:1em 0;padding:.1em 1em;border-left:3px solid var(--line);color:var(--muted)}
.md table{border-collapse:collapse;display:block;overflow:auto;max-width:100%;margin:1em 0}
.md th,.md td{border:1px solid var(--line);padding:6px 12px}
.md th{background:var(--panel)}
.md img{max-width:100%;border-radius:10px;cursor:zoom-in}
.md img.zoom{position:fixed;inset:0;margin:auto;max-width:96vw;max-height:96vh;z-index:99;background:rgba(0,0,0,.8);cursor:zoom-out;box-shadow:0 0 0 100vmax rgba(0,0,0,.8);border-radius:0}
.md hr{border:0;border-top:1px solid var(--line);margin:1.6em 0}
.md :not(pre)>code{background:var(--code);border:1px solid var(--line);border-radius:5px;padding:.1em .4em;font-size:.88em}
.codeblock{margin:1em 0;border:1px solid var(--line);border-radius:10px;overflow:hidden;background:var(--code)}
.codebar{display:flex;justify-content:space-between;align-items:center;padding:4px 10px;background:var(--panel);border-bottom:1px solid var(--line);font-size:12px;color:var(--muted)}
.codebar .btns{display:flex;gap:6px}
.codebar button{font:inherit;color:var(--muted);background:none;border:0;cursor:pointer;padding:2px 6px;border-radius:5px}
.codebar button:hover{color:var(--fg);background:var(--line)}
pre{margin:0;overflow:auto;padding:12px 14px;font:13px/1.55 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;tab-size:4}
pre code.hljs{padding:0;background:transparent}
pre.plain{white-space:pre-wrap;overflow-wrap:anywhere}
iframe.preview{display:block;width:100%;height:480px;border:0;border-top:1px solid var(--line);background:#fff;resize:vertical}
details.blk{border:1px solid var(--line);border-radius:10px;margin:10px 0;background:var(--panel)}
details.blk>summary{cursor:pointer;padding:7px 12px;color:var(--muted);font-size:13px;user-select:none}
details.blk[open]>summary{border-bottom:1px solid var(--line)}
details.blk>.inner{padding:2px 12px 10px;background:var(--bg);border-radius:0 0 10px 10px}
details.blk>.inner .codeblock{margin:8px 0}
.recap{color:var(--muted);font-style:italic;font-size:14px;margin:8px 0}
.filechip{display:inline-block;margin:4px 6px 0 0;padding:3px 10px;border:1px solid var(--line);border-radius:999px;font-size:13px;color:var(--fg);background:var(--bg);text-decoration:none}
.canvas{border:1px solid var(--line);border-radius:14px;overflow:hidden;margin:16px 0;background:var(--bg);box-shadow:var(--shadow)}
.canvas-head{display:flex;flex-wrap:wrap;align-items:center;gap:8px;padding:9px 12px;background:var(--panel);border-bottom:1px solid var(--line)}
.canvas-title{font-weight:650;margin-right:2px}
.badge{font-size:11px;padding:1px 8px;border-radius:999px;background:var(--line);color:var(--muted)}
.sub2{font-size:12px;color:var(--muted)}
.chips{display:flex;gap:4px;flex-wrap:wrap;margin-left:auto}
.chip{font:inherit;font-size:12px;padding:1px 8px;border-radius:999px;border:1px solid var(--line);background:var(--bg);color:var(--muted);cursor:pointer}
.chip.on{background:var(--accent);border-color:var(--accent);color:#fff}
.canvas-body{padding:6px 18px 10px;max-height:520px;overflow:hidden;position:relative}
.canvas-body.open{max-height:none}
.canvas-body.codeonly{padding:0}
.canvas-body.codeonly .codeblock{margin:0;border:0;border-radius:0}
.canvas-body.codeonly .codebar{display:none}
.canvas-more{display:block;width:100%;text-align:center;padding:7px;border:0;border-top:1px solid var(--line);background:var(--panel);color:var(--muted);cursor:pointer;font:inherit;font-size:13px}
.note{margin:8px 0;padding:6px 10px;border-radius:8px;background:color-mix(in srgb,#f0a000 14%,var(--bg));border:1px solid color-mix(in srgb,#f0a000 40%,var(--line));font-size:13px}
.widget{border:1px solid var(--line);border-radius:12px;overflow:hidden;margin:14px 0}
.widget .canvas-head .canvas-title{font-weight:600}
/* index page */
.idx{max-width:900px;margin:0 auto;padding:24px 16px 80px}
.idx h1{margin:.2em 0 .1em}
.idx .controls{position:sticky;top:0;background:var(--bg);padding:12px 0;z-index:5;border-bottom:1px solid var(--line)}
.idx input[type=search]{width:100%;font:inherit;font-size:16px;padding:10px 14px;border:1px solid var(--line);border-radius:12px;background:var(--panel);color:var(--fg)}
.idx input[type=search]:focus{outline:2px solid var(--accent);border-color:transparent}
.idx .row2{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px;align-items:center;font-size:13px;color:var(--muted)}
.idx .folder-filter{max-width:100%}.idx #folder{max-width:100%}
.fchip{font:inherit;font-size:13px;padding:2px 12px;border-radius:999px;border:1px solid var(--line);background:var(--bg);color:var(--fg);cursor:pointer}
.fchip.on{background:var(--accent);border-color:var(--accent);color:#fff}
.idx select{font:inherit;font-size:13px;padding:3px 8px;border-radius:8px;border:1px solid var(--line);background:var(--bg);color:var(--fg)}
.item{display:block;padding:12px 14px;margin:10px 0;border:1px solid var(--line);border-radius:12px;text-decoration:none;color:inherit;background:var(--bg)}
.item:hover{border-color:var(--accent);box-shadow:var(--shadow)}
.item .t{font-weight:600}
.item .m{font-size:12px;color:var(--muted);margin-top:2px}
.item .p{font-size:13.5px;color:var(--muted);margin-top:6px;overflow-wrap:anywhere}
.item mark{background:var(--mark);color:inherit;border-radius:3px}
.star{color:#e3a008}
@media(max-width:1000px){.wrap{grid-template-columns:minmax(0,1fr)}#outline{display:none}.topbar .sub{display:none}}
@media print{.topbar,#outline,.codebar .btns,.canvas-more{display:none}.canvas-body{max-height:none}details.blk{break-inside:avoid}}

.canvas-head button:not(.chip),.widget .canvas-head button{font:inherit;font-size:12px;color:var(--fg);background:var(--bg);border:1px solid var(--line);border-radius:6px;padding:1px 9px;cursor:pointer}
.canvas-head button:not(.chip):hover,.widget .canvas-head button:hover{border-color:var(--accent)}`;
const APP_JS = String.raw`(function () {
  'use strict';
  var D = JSON.parse(document.getElementById('chat-data').textContent);
  var root = document.documentElement;

  function el(tag, cls, html) { var e = document.createElement(tag); if (cls) e.className = cls; if (html != null) e.innerHTML = html; return e; }
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) {} return null; }
  function fmt(t) { return t ? new Date(t * 1000).toLocaleString() : ''; }

  /* ---------- theme ---------- */
  function applyTheme(t) {
    if (t === 'light' || t === 'dark') root.setAttribute('data-theme', t); else root.removeAttribute('data-theme');
    var dark = t === 'dark' || (t !== 'light' && window.matchMedia && matchMedia('(prefers-color-scheme: dark)').matches);
    var a = document.getElementById('hljs-light'), b = document.getElementById('hljs-dark');
    if (a) a.disabled = dark; if (b) b.disabled = !dark;
  }
  var theme = store('cgs-theme') || 'auto';
  applyTheme(theme);

  /* ---------- clipboard / download ---------- */
  function copy(text, btn) {
    function done() { if (!btn) return; var o = btn.textContent; btn.textContent = 'Copied'; setTimeout(function () { btn.textContent = o; }, 1200); }
    if (navigator.clipboard && navigator.clipboard.writeText) { navigator.clipboard.writeText(text).then(done, fallback); } else fallback();
    function fallback() { var ta = document.createElement('textarea'); ta.value = text; ta.style.position = 'fixed'; ta.style.opacity = '0'; document.body.appendChild(ta); ta.select(); try { document.execCommand('copy'); done(); } catch (e) {} document.body.removeChild(ta); }
  }
  function download(name, text) {
    var a = document.createElement('a'); a.href = URL.createObjectURL(new Blob([text], { type: 'text/plain;charset=utf-8' })); a.download = name;
    document.body.appendChild(a); a.click(); setTimeout(function () { URL.revokeObjectURL(a.href); a.remove(); }, 500);
  }
  function btn(label, fn) { var b = el('button'); b.textContent = label; b.type = 'button'; b.onclick = function () { fn(b); }; return b; }
  function fenceMd(text, lang) {
    var run = 0, m = String(text).match(/\x60+/g) || []; m.forEach(function (s) { if (s.length > run) run = s.length; });
    var f = new Array(Math.max(3, run + 1) + 1).join('\x60');
    return f + (lang || '') + '\n' + text + '\n' + f;
  }

  /* ---------- markdown (+math, sanitised) ---------- */
  function plain(s) { return '<pre class="plain">' + esc(s) + '</pre>'; }
  function renderMd(text) {
    if (!(window.marked && window.DOMPurify)) return plain(text);
    var codes = [], maths = [];
    var s = String(text).replace(/(\x60\x60\x60[\s\S]*?\x60\x60\x60|~~~[\s\S]*?~~~|\x60[^\x60\n]+\x60)/g, function (m) { codes.push(m); return '@@C' + (codes.length - 1) + '@@'; });
    if (window.katex) {
      var hold = function (x, disp) { maths.push([x, disp]); return '@@M' + (maths.length - 1) + '@@'; };
      s = s.replace(/\$\$([\s\S]+?)\$\$/g, function (m, x) { return hold(x, true); });
      s = s.replace(/\\\[([\s\S]+?)\\\]/g, function (m, x) { return hold(x, true); });
      s = s.replace(/\\\(([\s\S]+?)\\\)/g, function (m, x) { return hold(x, false); });
      s = s.replace(/(^|[^\\$\w])\$([^\s$](?:[^$\n]*?[^\s$\\])?)\$(?![\w$])/g, function (m, pre, x) { return pre + hold(x, false); });
    }
    s = s.replace(/@@C(\d+)@@/g, function (m, i) { return codes[+i]; });
    var html;
    try { html = window.marked.parse(s, { gfm: true }); } catch (e) { return plain(text); }
    var fragment = window.DOMPurify.sanitize(html, {
      USE_PROFILES: { html: true },
      FORBID_TAGS: ['style'],
      FORBID_ATTR: ['style', 'srcset', 'poster', 'background', 'id', 'name'],
      RETURN_DOM_FRAGMENT: true
    });
    fragment.querySelectorAll('[src]').forEach(function (e) {
      var src = e.getAttribute('src');
      if (e.tagName !== 'IMG' || !/^(?:files\/[a-z\d_-]+(?:\.[a-z\d_-]+)?$|data:image\/(?:png|jpeg|webp|gif|svg\+xml);base64,)/i.test(src)) e.removeAttribute('src');
    });
    if (maths.length) {
      var walker = document.createTreeWalker(fragment, NodeFilter.SHOW_TEXT), nodes = [], node;
      while ((node = walker.nextNode())) if (/@@M\d+@@/.test(node.data) && !node.parentElement?.closest('pre, code')) nodes.push(node);
      nodes.forEach(function (node) {
        var math = document.createElement('template');
        math.innerHTML = esc(node.data).replace(/@@M(\d+)@@/g, function (m, i) {
          var p = maths[+i];
          if (!p) return m;
          try { return window.katex.renderToString(p[0], { displayMode: p[1], throwOnError: false, trust: false }); } catch (e) { return esc(p[0]); }
        });
        node.replaceWith(math.content);
      });
    }
    return fragment;
  }

  var SNIP = '<scr' + 'ipt>(function(){function m(){var b=document.body,h=0;if(b){var k=b.children;for(var i=0;i<k.length;i++){var r=k[i].getBoundingClientRect();if(r.bottom>h)h=r.bottom}var cs=getComputedStyle(b);h+=(parseFloat(cs.marginBottom)||0)+(window.pageYOffset||0)}return Math.ceil(h||document.documentElement.scrollHeight)}function s(){try{parent.postMessage({cgsH:m()},"*")}catch(e){}}addEventListener("load",s);if(window.ResizeObserver&&document.body)new ResizeObserver(s).observe(document.body);setTimeout(s,150)})()</scr' + 'ipt>';
  window.addEventListener('message', function (e) {
    if (!e.data || typeof e.data.cgsH !== 'number') return;
    var fs = document.querySelectorAll('iframe.preview');
    for (var i = 0; i < fs.length; i++) if (fs[i].contentWindow === e.source) { var nh = Math.min(900, Math.max(80, e.data.cgsH)); if (Math.abs(nh - fs[i].getBoundingClientRect().height) > 3) fs[i].style.height = nh + 'px'; }
  });
  function previewFrame(src, scripts) {
    var f = el('iframe', 'preview'); f.setAttribute('sandbox', scripts ? 'allow-scripts' : '');
    f.referrerPolicy = 'no-referrer';
    var policy = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data: blob:; font-src data:; base-uri 'none'; form-action 'none'";
    f.srcdoc = '<meta http-equiv="Content-Security-Policy" content="' + policy + '">' + src + (scripts ? SNIP : '');
    return f;
  }

  function enhance(c) {
    c.querySelectorAll('pre').forEach(function (pre) {
      if (pre.classList.contains('plain') || (pre.parentNode.classList && pre.parentNode.classList.contains('codeblock'))) return;
      var code = pre.querySelector('code'); var m = /language-([\w+#-]+)/.exec(code ? code.className : ''); var lang = m ? m[1] : '';
      var wrap = el('div', 'codeblock'); pre.parentNode.insertBefore(wrap, pre);
      var bar = el('div', 'codebar'); bar.appendChild(el('span', null, esc(lang || 'text')));
      var btns = el('span', 'btns'); var raw = (code || pre).textContent;
      btns.appendChild(btn('Copy', function (b) { copy(raw, b); }));
      var isSvg = lang === 'svg' || (lang === 'xml' && /^\s*<svg/.test(raw));
      if (lang === 'html' || isSvg) {
        var frame = null;
        btns.appendChild(btn('Preview', function (b) {
          if (frame) { frame.remove(); frame = null; b.textContent = 'Preview'; return; }
          frame = previewFrame(isSvg ? '<body style="margin:0;display:grid;place-items:center">' + raw + '</body>' : raw, !isSvg);
          wrap.appendChild(frame); b.textContent = 'Hide preview';
        }));
      }
      bar.appendChild(btns); wrap.appendChild(bar); wrap.appendChild(pre);
      if (window.hljs && code) { try { window.hljs.highlightElement(code); } catch (e) {} }
    });
    c.querySelectorAll('a[href]').forEach(function (a) { if (/^https?:/i.test(a.getAttribute('href'))) { a.target = '_blank'; a.rel = 'noopener noreferrer'; } });
    c.querySelectorAll('img').forEach(function (i) { i.loading = 'lazy'; i.onclick = function () { i.classList.toggle('zoom'); }; });
  }

  function mdEl(text, cls) {
    var d = el('div', cls || 'md'), rendered = renderMd(text);
    if (typeof rendered === 'string') d.innerHTML = rendered; else d.appendChild(rendered);
    enhance(d); return d;
  }
  function details(summary, child, open) {
    var d = el('details', 'blk'); if (open) d.open = true;
    d.appendChild(el('summary', null, summary)); var inner = el('div', 'inner'); inner.appendChild(child); d.appendChild(inner); return d;
  }

  /* ---------- canvas ---------- */
  function canvasCard(b) {
    var cv = D.canvases[b.cid]; if (!cv) return el('span');
    var cur = b.n, card = el('div', 'canvas'); card.id = 'c-' + b.cid + '-' + b.n;
    var head = el('div', 'canvas-head');
    head.appendChild(el('span', 'canvas-title', (cv.kind === 'document' ? '📄 ' : '⌨️ ') + esc(cv.title)));
    head.appendChild(el('span', 'badge', esc(cv.kind === 'document' ? 'document' : cv.lang)));
    var sub = el('span', 'sub2', b.edited ? 'edited' : 'created'); head.appendChild(sub);
    var chips = el('span', 'chips'); head.appendChild(chips);
    var tools = el('span', 'chips'); head.appendChild(tools);
    var body = el('div', 'canvas-body'); var more = el('button', 'canvas-more', 'Show all'); more.type = 'button';
    var frame = null;
    function ver() { for (var i = 0; i < cv.versions.length; i++) if (cv.versions[i].n === cur) return cv.versions[i]; return cv.versions[cv.versions.length - 1]; }
    function draw() {
      var v = ver(); body.innerHTML = ''; body.classList.remove('open'); body.classList.toggle('codeonly', cv.kind !== 'document');
      if (v.note) body.appendChild(el('div', 'note', esc(v.note)));
      body.appendChild(cv.kind === 'document' ? mdEl(v.text) : mdEl(fenceMd(v.text, cv.lang)));
      Array.prototype.forEach.call(chips.children, function (c) { c.classList.toggle('on', +c.getAttribute('data-n') === v.n); });
      requestAnimationFrame(function () { more.style.display = body.scrollHeight > 540 ? 'block' : 'none'; more.textContent = 'Show all'; });
      if (frame) { frame.remove(); frame = null; }
    }
    if (cv.versions.length > 1) cv.versions.forEach(function (v) { var c = el('button', 'chip', 'v' + v.n); c.type = 'button'; c.setAttribute('data-n', v.n); c.onclick = function () { cur = v.n; draw(); }; chips.appendChild(c); });
    else chips.appendChild(el('span', 'sub2', 'v' + cv.versions[0].n));
    tools.appendChild(btn('Copy', function (x) { copy(ver().text, x); }));
    tools.appendChild(btn('Download', function () { download(cv.slug + '.v' + ver().n + '.' + cv.ext, ver().text); }));
    if (cv.lang === 'html') tools.appendChild(btn('Preview', function (x) {
      if (frame) { frame.remove(); frame = null; x.textContent = 'Preview'; return; }
      frame = previewFrame(ver().text, true); card.insertBefore(frame, more); x.textContent = 'Hide preview';
    }));
    more.onclick = function () { var o = body.classList.toggle('open'); more.textContent = o ? 'Collapse' : 'Show all'; };
    card.appendChild(head); card.appendChild(body); card.appendChild(more); draw(); return card;
  }

  /* ---------- blocks ---------- */
  function renderBlock(b) {
    switch (b.t) {
      case 'md': return mdEl(b.text);
      case 'code': return details('Code' + (b.title ? ' · ' + esc(b.title) : '') + (b.lang ? ' (' + esc(b.lang) + ')' : ''), mdEl(fenceMd(b.text, b.lang)));
      case 'out': return details('Output', mdEl(fenceMd(b.text, '')));
      case 'think': return details('Thinking', mdEl(b.text));
      case 'recap': return el('div', 'recap', esc(b.text));
      case 'tool': return details('Tool · ' + esc(b.name || 'result'), el('div', null, plain(b.text)));
      case 'raw': return details('Raw · ' + esc(b.ct || 'unknown'), el('div', null, plain(b.json)));
      case 'file': { var a = el('a', 'filechip', '📎 ' + esc(b.name)); if (b.href) { a.href = b.href; a.download = ''; } return a; }
      case 'canvas': return canvasCard(b);
      case 'html': {
        var w = el('div', 'widget'); var h = el('div', 'canvas-head', '<span class="canvas-title">🧩 ' + esc(b.title || 'Interactive element') + '</span>');
        var t = el('span', 'chips'); h.appendChild(t); w.appendChild(h);
        var f = null;
        t.appendChild(btn('Preview', function (x) {
          if (f) { f.remove(); f = null; x.textContent = 'Preview'; return; }
          var source = w.querySelector('.src');
          if (source) source.remove();
          f = previewFrame(b.html, true); w.appendChild(f); x.textContent = 'Hide preview';
        }));
        t.appendChild(btn('Source', function (x) {
          var source = w.querySelector('.src');
          if (source) { source.remove(); return; }
          var s = el('div', 'src', plain(b.html)); w.appendChild(s);
        }));
        return w;
      }
    }
    return el('span');
  }

  /* ---------- page ---------- */
  var main = document.getElementById('chat');
  var outline = document.getElementById('outline');
  var seenCanvas = Object.create(null);
  D.turns.forEach(function (t, i) {
    var turn = el('section', 'turn ' + t.role); turn.id = 't' + i;
    if (t.role === 'user') {
      var bub = el('div', 'bubble'); t.blocks.forEach(function (b) { bub.appendChild(renderBlock(b)); }); turn.appendChild(bub);
    } else {
      turn.appendChild(el('div', 'who', '<span class="avatar">AI</span>' + esc(t.model || 'ChatGPT') + (t.time ? ' · ' + esc(fmt(t.time)) : '')));
      t.blocks.forEach(function (b) { turn.appendChild(renderBlock(b)); });
    }
    main.appendChild(turn);
  });

  if (outline) {
    var users = [], cvs = [];
    D.turns.forEach(function (t, i) {
      if (t.role === 'user') { var first = t.blocks.filter(function (b) { return b.t === 'md'; })[0]; users.push('<a href="#t' + i + '" data-t="t' + i + '">' + esc(((first && first.text) || '(attachment)').replace(/[*_\x60#>\[\]]/g, '').replace(/\s+/g, ' ').trim().slice(0, 80)) + '</a>'); }
      t.blocks.forEach(function (b) { if (b.t === 'canvas' && !seenCanvas[b.cid]) { seenCanvas[b.cid] = 1; cvs.push('<a href="' + esc('#c-' + b.cid + '-' + b.n) + '">📄 ' + esc(D.canvases[b.cid].title) + '</a>'); } });
    });
    outline.innerHTML = '<h4>Prompts</h4>' + users.join('') + (cvs.length ? '<h4>Canvases</h4>' + cvs.join('') : '');
    if ('IntersectionObserver' in window) {
      var links = {}; outline.querySelectorAll('a[data-t]').forEach(function (a) { links[a.dataset.t] = a; });
      var io = new IntersectionObserver(function (es) { es.forEach(function (e) { if (e.isIntersecting && links[e.target.id]) { Object.keys(links).forEach(function (k) { links[k].classList.remove('on'); }); links[e.target.id].classList.add('on'); } }); }, { rootMargin: '-20% 0px -70% 0px' });
      main.querySelectorAll('.turn.user').forEach(function (n) { io.observe(n); });
    }
  }

  /* ---------- top bar controls ---------- */
  var ctl = document.getElementById('controls');
  if (ctl) {
    var allOpen = false;
    ctl.appendChild(btn('Expand all', function (b) {
      allOpen = !allOpen; b.textContent = allOpen ? 'Collapse all' : 'Expand all';
      document.querySelectorAll('details.blk').forEach(function (d) { d.open = allOpen; });
      document.querySelectorAll('.canvas-body').forEach(function (d) { d.classList.toggle('open', allOpen); });
    }));
    ctl.appendChild(btn('Theme: ' + theme, function (b) {
      theme = theme === 'auto' ? 'light' : theme === 'light' ? 'dark' : 'auto'; store('cgs-theme', theme); applyTheme(theme); b.textContent = 'Theme: ' + theme;
    }));
    ctl.lastChild.className = ''; ctl.childNodes.forEach(function (n) { n.className = 'tbtn'; });
  }
  if (location.hash) { var t = document.getElementById(location.hash.slice(1)); if (t) t.scrollIntoView(); }
})();`;
const INDEX_JS = String.raw`(function () {
  'use strict';
  var C = window.__CHATS || [];
  function esc(s) { return String(s).replace(/[&<>"']/g, function (c) { return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]; }); }
  function store(k, v) { try { if (v === undefined) return localStorage.getItem(k); localStorage.setItem(k, v); } catch (e) {} return null; }
  function applyTheme(t) { if (t === 'light' || t === 'dark') document.documentElement.setAttribute('data-theme', t); else document.documentElement.removeAttribute('data-theme'); }
  var theme = store('cgs-theme') || 'auto'; applyTheme(theme);
  function day(t) { return t ? new Date(t * 1000).toISOString().slice(0, 10) : ''; }

  C.forEach(function (c) { c._h = ((c.title || '') + ' \n ' + (c.text || '')).toLowerCase(); c._t = (c.title || '').toLowerCase(); });
  var S = { q: '', scope: 'all', folder: '', canvas: false, files: false, sort: 'updated', shown: 100 };
  var list = document.getElementById('list'), count = document.getElementById('count'), q = document.getElementById('q');
  var folder = document.getElementById('folder');
  if (folder) {
    var folders = new Map();
    C.forEach(function (c) {
      var dirs = c.dir.split('/');
      (c.folders || []).forEach(function (_, i) {
        folders.set(dirs.slice(0, i + 2).join('/'), c.folders.slice(0, i + 1).join(' › '));
      });
    });
    Array.from(folders).sort(function (a, b) { return a[1].localeCompare(b[1]); }).forEach(function (entry) {
      var option = document.createElement('option');
      option.value = entry[0];
      option.textContent = entry[1];
      folder.appendChild(option);
    });
    folder.parentElement.hidden = !folders.size;
    folder.onchange = function () { S.folder = folder.value; S.shown = 100; render(); };
  }

  function snippet(c, terms) {
    var low = (c.text || '').toLowerCase(), pos = -1, i;
    for (i = 0; i < terms.length; i++) { pos = low.indexOf(terms[i]); if (pos >= 0) break; }
    var txt = pos >= 0 ? (c.text || '').slice(Math.max(0, pos - 70), pos + 170) : (c.preview || '');
    txt = txt.replace(/\s+/g, ' ');
    var termsRx = terms.map(function (t) { return t.replace(/[.*+?^$\x7B}()|[\]\\]/g, '\\$&'); }).join('|');
    var h = termsRx ? txt.split(new RegExp('(' + termsRx + ')', 'ig')).map(function (part, j) {
      return j % 2 ? '<mark>' + esc(part) + '</mark>' : esc(part);
    }).join('') : esc(txt);
    return (pos > 70 ? '… ' : '') + h;
  }

  function render() {
    var terms = S.q.toLowerCase().split(/\s+/).filter(Boolean);
    var rows = C.filter(function (c) {
      if (S.scope === 'sel' && !c.sel) return false;
      if (S.folder && !c.dir.startsWith(S.folder + '/')) return false;
      if (S.canvas && !c.canvas) return false;
      if (S.files && !c.files) return false;
      for (var i = 0; i < terms.length; i++) if (c._h.indexOf(terms[i]) < 0) return false;
      return true;
    });
    rows.sort(function (a, b) {
      if (S.sort === 'title') return a._t < b._t ? -1 : 1;
      var k = S.sort === 'created' ? 'created' : 'updated';
      return (b[k] || 0) - (a[k] || 0);
    });
    count.textContent = rows.length + ' of ' + C.length + ' chats';
    var out = rows.slice(0, S.shown).map(function (c) {
      var href = c.dir.split('/').map(encodeURIComponent).join('/') + '/index.html';
      var location = c.folders && c.folders.length ? c.folders.join(' › ') : 'selected';
      var badges = (c.sel ? '<span class="star">★ ' + esc(location) + '</span> · ' : '') + esc(day(c.updated)) + (c.model ? ' · ' + esc(c.model) : '') + (c.canvas ? ' · 📄 ' + esc(c.canvas) + ' canvas' : '') + (c.files ? ' · 📎 ' + esc(c.files) : '') + ' · ' + esc(c.turns || 0) + ' turns';
      return '<a class="item" href="' + href + '"><div class="t">' + esc(c.title || 'Untitled') + '</div><div class="m">' + badges + '</div><div class="p">' + snippet(c, terms) + '</div></a>';
    }).join('');
    if (rows.length > S.shown) out += '<button class="fchip" id="more">Show ' + Math.min(200, rows.length - S.shown) + ' more</button>';
    list.innerHTML = out || '<p style="color:var(--muted)">No chats match.</p>';
    var more = document.getElementById('more'); if (more) more.onclick = function () { S.shown += 200; render(); };
  }

  var timer; q.addEventListener('input', function () { clearTimeout(timer); timer = setTimeout(function () { S.q = q.value; S.shown = 100; render(); }, 120); });
  document.getElementById('f-sel').onclick = function () { S.scope = S.scope === 'sel' ? 'all' : 'sel'; this.classList.toggle('on', S.scope === 'sel'); S.shown = 100; render(); };
  document.getElementById('f-canvas').onclick = function () { S.canvas = !S.canvas; this.classList.toggle('on', S.canvas); S.shown = 100; render(); };
  document.getElementById('f-files').onclick = function () { S.files = !S.files; this.classList.toggle('on', S.files); S.shown = 100; render(); };
  document.getElementById('sort').onchange = function () { S.sort = this.value; render(); };
  var tb = document.getElementById('theme'); tb.textContent = 'Theme: ' + theme;
  tb.onclick = function () { theme = theme === 'auto' ? 'light' : theme === 'light' ? 'dark' : 'auto'; store('cgs-theme', theme); applyTheme(theme); tb.textContent = 'Theme: ' + theme; };
  document.addEventListener('keydown', function (e) { if (e.key === '/' && document.activeElement !== q) { e.preventDefault(); q.focus(); } });
  render();
})();`;

const jsonForScript = (o) => JSON.stringify(o).replace(/</g, '\\u003c').replace(/\u2028/g, '\\u2028').replace(/\u2029/g, '\\u2029');
const escHtml = (s) => String(s).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[c]);
// Keep older, unpinned viewer libraries out of regenerated pages.
const VENDOR_DIR = 'vendor-v2';
const vendorPath = (rel) => path.join(VIEWER, VENDOR_DIR, rel);
const vendorText = (rel) => (fs.existsSync(vendorPath(rel)) ? fs.readFileSync(vendorPath(rel), 'utf8') : '');
const PROJECT_LICENSE = new URL('LICENSE', import.meta.url);
const DAY = (t) => (t ? new Date(t * 1000).toISOString().slice(0, 10) : '');
const PRIVACY_META = `<meta name="referrer" content="no-referrer">
<meta http-equiv="Content-Security-Policy" content="img-src 'self' file: data: blob:; media-src 'none'; font-src 'self' file: data:; style-src 'self' file: 'unsafe-inline'; connect-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'; frame-src about:">`;

function writeViewerAssets() {
  fs.mkdirSync(VIEWER, { recursive: true });
  writeIfChanged(path.join(VIEWER, 'LICENSE'), fs.readFileSync(PROJECT_LICENSE, 'utf8'));
  writeIfChanged(path.join(VIEWER, 'app.css'), APP_CSS);
  writeIfChanged(path.join(VIEWER, 'app.js'), APP_JS);
  writeIfChanged(path.join(VIEWER, 'index.js'), INDEX_JS);
}

function setupViewer() {
  const proxy = proxyEnvironment();
  const env = { ...process.env, ...proxy, HTTP_PROXY: proxy.http_proxy, HTTPS_PROXY: proxy.https_proxy, NO_PROXY: proxy.no_proxy };
  delete env.CHATGPT_BEARER_TOKEN;
  delete env.CHATGPT_PROXY;
  fs.mkdirSync(ROOT, { recursive: true, mode: 0o700 });
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cgs-'));
  try {
    for (const name of ['package.json', 'package-lock.json']) {
      fs.copyFileSync(new URL(name, import.meta.url), path.join(tmp, name));
    }
    log('installing viewer libraries via npm…');
    const r = spawnSync('npm', ['ci', '--no-audit', '--no-fund', '--ignore-scripts', '--omit=optional'], { cwd: tmp, env, stdio: 'inherit' });
    if (r.status !== 0) throw new Error('npm ci failed (check that npm is installed and the registry is reachable)');
    const nm = path.join(tmp, 'node_modules');
    const copy = (from, to) => {
      const dest = vendorPath(to);
      fs.mkdirSync(path.dirname(dest), { recursive: true });
      writeAtomic(dest, fs.readFileSync(path.join(nm, from)));
    };
    copy('marked/lib/marked.umd.js', 'marked.umd.js');
    copy('dompurify/dist/purify.min.js', 'purify.min.js');
    copy('@highlightjs/cdn-assets/highlight.min.js', 'highlight.min.js');
    copy('@highlightjs/cdn-assets/styles/github.min.css', 'hljs-github.min.css');
    copy('@highlightjs/cdn-assets/styles/github-dark.min.css', 'hljs-github-dark.min.css');
    copy('katex/dist/katex.min.js', 'katex/katex.min.js');
    copy('katex/dist/katex.min.css', 'katex/katex.min.css');
    for (const file of fs.readdirSync(path.join(nm, 'katex/dist/fonts'))) {
      if (file.endsWith('.woff2')) copy('katex/dist/fonts/' + file, 'katex/fonts/' + file);
    }
    for (const [pkg, target] of [['marked', 'marked'], ['dompurify', 'dompurify'], ['@highlightjs/cdn-assets', 'highlight.js'], ['katex', 'katex']]) {
      copy(pkg + '/LICENSE', target + '.LICENSE');
    }
    writeAtomic(vendorPath('katex-fonts.LICENSE'), fs.readFileSync(new URL('katex-fonts.LICENSE', import.meta.url)));
  } finally {
    fs.rmSync(tmp, { recursive: true, force: true });
  }
  log(`viewer libraries installed in ${path.join(VIEWER, VENDOR_DIR)}`);
}

const MIME_BY_EXT = { '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.gif': 'image/gif', '.svg': 'image/svg+xml' };
const archiveRootLink = (chatDir) => '../'.repeat(chatDir.split('/').length);

// One chat → one HTML page. inline=false: references shared assets in ROOT/.viewer. inline=true: fully self-contained.
function pageHtml(view, { inline = false, chatDir = null, rootLink = '../../' } = {}) {
  const P = rootLink + '.viewer/';
  const V = P + VENDOR_DIR + '/';
  let data = jsonForScript(view);
  if (inline && chatDir) {
    for (const [, name] of filesOnDisk(chatDir)) {
      const p = path.join(chatDir, 'files', name);
      const mime = MIME_BY_EXT[path.extname(name).toLowerCase()];
      if (mime && fs.statSync(p).size < 8e6) data = data.split(`files/${name}`).join(`data:${mime};base64,${fs.readFileSync(p).toString('base64')}`);
    }
  }
  const css = (id, t) => `<style${id ? ` id="${id}"` : ''}>${t}</style>`;
  const js = (t) => `<script>${t.replace(/<\/script/gi, '<\\/script')}</script>`;
  const scripts = ['purify.min.js', 'marked.umd.js', 'highlight.min.js', 'katex/katex.min.js'];
  let head;
  let tail;
  if (inline) {
    const katexCss = vendorText('katex/katex.min.css')
      .replace(/,url\([^)]*\.woff\)\s*format\("woff"\)/g, '')
      .replace(/,url\([^)]*\.ttf\)\s*format\("truetype"\)/g, '')
      .replace(/url\(fonts\/([^)]+\.woff2)\)/g, (m, f) => (fs.existsSync(vendorPath('katex/fonts/' + f)) ? `url(data:font/woff2;base64,${fs.readFileSync(vendorPath('katex/fonts/' + f)).toString('base64')})` : m));
    head = css(null, katexCss) + css('hljs-light', vendorText('hljs-github.min.css')) + css('hljs-dark', vendorText('hljs-github-dark.min.css')) + css(null, APP_CSS);
    const licenses = ['marked', 'dompurify', 'highlight.js', 'katex', 'katex-fonts'].map((name) => vendorText(name + '.LICENSE'));
    licenses.unshift(fs.readFileSync(PROJECT_LICENSE, 'utf8'));
    tail = `<template id="viewer-licenses">${escHtml(licenses.filter(Boolean).join('\n\n'))}</template>\n` + scripts.map((s) => js(vendorText(s))).join('\n') + js(APP_JS);
  } else {
    head = `<link rel="stylesheet" href="${V}katex/katex.min.css"><link id="hljs-light" rel="stylesheet" href="${V}hljs-github.min.css"><link id="hljs-dark" rel="stylesheet" href="${V}hljs-github-dark.min.css"><link rel="stylesheet" href="${P}app.css">`;
    tail = scripts.map((s) => `<script src="${V}${s}"></script>`).join('\n') + `<script src="${P}app.js"></script>`;
  }
  const nav = inline ? '' : `<a class="tbtn" href="${rootLink}index.html">☰ All chats</a>`;
  const dl = inline ? '' : '<a class="tbtn" href="conversation.md">.md</a><a class="tbtn" href="conversation.json">.json</a>';
  const sub = [DAY(view.created), view.model].filter(Boolean).join(' · ');
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${escHtml(view.title)}</title>
${PRIVACY_META}${head}</head><body>
<header class="topbar">${nav}<span class="ttl">${escHtml(view.title)}</span><span class="sub">${escHtml(sub)}</span><span id="controls" style="display:flex;gap:6px"></span>${dl}<a class="tbtn" href="${escHtml(view.url)}" target="_blank" rel="noopener">ChatGPT ↗</a></header>
<div class="wrap"><nav id="outline"></nav><main id="chat"></main></div>
<script type="application/json" id="chat-data">${data}</script>
${tail}
</body></html>`;
}

function indexHtml() {
  return `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>ChatGPT archive</title>
${PRIVACY_META}<link rel="stylesheet" href=".viewer/app.css"></head><body>
<div class="idx"><div style="display:flex;justify-content:space-between;align-items:center"><h1>ChatGPT archive</h1><button class="tbtn" id="theme">Theme</button></div>
<div class="controls"><input id="q" type="search" placeholder="Search titles and full text…  ( / to focus )" autofocus>
<div class="row2"><button class="fchip" id="f-sel">★ Selected</button><button class="fchip" id="f-canvas">📄 Has canvas</button><button class="fchip" id="f-files">📎 Has files</button>
<label class="folder-filter" hidden>Folder <select id="folder"><option value="">All folders</option></select></label>
<span style="margin-left:auto">Sort <select id="sort"><option value="updated">Last updated</option><option value="created">Created</option><option value="title">Title</option></select></span><span id="count"></span></div></div>
<div id="list"></div></div>
<script src=".viewer/index-data.js"></script><script src=".viewer/index.js"></script>
</body></html>`;
}

// ───────────────────────── rendering a chat folder ─────────────────────────

function renderChat(id, conv, absDir, files, rootLink) {
  const view = buildView(id, conv, files);
  writeAtomic(path.join(absDir, 'conversation.md'), viewToMarkdown(view));
  writeAtomic(path.join(absDir, 'index.html'), pageHtml(view, { rootLink }));

  const cdir = path.join(absDir, 'canvas');
  fs.rmSync(cdir, { recursive: true, force: true });
  const cvs = Object.values(view.canvases);
  if (cvs.length) {
    fs.mkdirSync(cdir, { recursive: true });
    for (const cv of cvs) {
      const last = cv.versions[cv.versions.length - 1];
      fs.writeFileSync(path.join(cdir, `${cv.slug}.${cv.ext}`), last.text);
      if (cv.versions.length > 1) for (const v of cv.versions) fs.writeFileSync(path.join(cdir, `${cv.slug}.v${v.n}.${cv.ext}`), v.text);
    }
  }
  const firstUser = view.turns.find((t) => t.role === 'user')?.blocks.find((b) => b.t === 'md');
  writeAtomic(
    path.join(absDir, 'meta.json'),
    JSON.stringify({ id, title: view.title, created: view.created, updated: view.updated, model: view.model, preview: (firstUser?.text || '').replace(/[*_`#>]/g, '').replace(/\s+/g, ' ').trim().slice(0, 220), turns: view.turns.length, canvas: cvs.length, files: files.size, text: searchText(view) }),
  );
  return view;
}

function rebuildAll(state) {
  let n = 0;
  let failed = 0;
  for (const id of Object.keys(state.chats)) {
    const rel = locate(state, id);
    if (!rel) continue;
    const abs = path.join(ROOT, rel);
    let conv;
    try {
      conv = JSON.parse(fs.readFileSync(path.join(abs, 'conversation.json'), 'utf8'));
    } catch {
      failed++;
      log(`rebuild: no readable conversation.json in ${rel}`);
      continue;
    }
    try {
      renderChat(id, conv, abs, filesOnDisk(abs), archiveRootLink(rel));
      n++;
    } catch (e) {
      failed++;
      log(`rebuild: ${rel}: ${e.message}`);
    }
  }
  if (!failed) state.viewVersion = VIEW_VERSION;
  log(`rebuilt ${n} chat(s), ${failed} failed`);
  return failed;
}

function prepareViewer(state, force = false) {
  writeViewerAssets();
  if (!fs.existsSync(vendorPath('marked.umd.js'))) log('Viewer libraries unavailable. For rich rendering, run: chatgpt-sync setup-viewer');
  return force || state.viewVersion !== VIEW_VERSION ? rebuildAll(state) : 0;
}

function writeIndex(state, selected) {
  const rows = [];
  for (const id of Object.keys(state.chats)) {
    const dir = locate(state, id);
    if (!dir) continue;
    try {
      const folders = path.posix.dirname(dir) === chatParent(selected, id) ? selected.get(id) : undefined;
      rows.push({ ...JSON.parse(fs.readFileSync(path.join(ROOT, dir, 'meta.json'), 'utf8')), dir, sel: dir.startsWith('selected/') ? 1 : 0, folders });
    } catch {}
  }
  rows.sort((a, b) => (b.updated || 0) - (a.updated || 0));
  writeIfChanged(path.join(VIEWER, 'index-data.js'), 'window.__CHATS=' + jsonForScript(rows) + ';\n');
  writeIfChanged(path.join(ROOT, 'index.html'), indexHtml());
}

// ───────────────────────── saving a chat ─────────────────────────

async function saveChat(id, conv, updateTime, state, selected) {
  const created = typeof conv.create_time === 'number' ? new Date(conv.create_time * 1000) : new Date(conv.create_time || Date.now());
  const name = `${created.toISOString().slice(0, 10)}_${slug(conv.title)}_${id}`;
  const parent = chatParent(selected, id);
  const want = `${parent}/${name}`;
  const cur = locate(state, id);
  if (cur && cur !== want) {
    archiveDirectory(parent, true);
    const dest = path.join(ROOT, want);
    if (fs.lstatSync(dest, { throwIfNoEntry: false })) throw new Error('Chat destination already exists');
    fs.renameSync(path.join(ROOT, cur), dest);
    if (path.posix.dirname(cur) !== parent) pruneFolders(path.posix.dirname(cur));
  }
  const dir = archiveDirectory(want, true);

  writeAtomic(path.join(dir, 'conversation.json'), JSON.stringify(conv, null, 1));

  const pendingFiles = [];
  if (!NO_FILES) {
    for (const [fid, hint] of collectFiles(conv)) {
      if (typeof fid !== 'string' || !FILE_ID.test(fid)) {
        log('   skipping an invalid attachment ID');
        continue;
      }
      try {
        if (!(await downloadFile(fid, id, hint, path.join(dir, 'files')))) {
          pendingFiles.push(fid);
          log(`   file ${fid}: no download endpoint worked (reference kept in JSON)`);
        }
      } catch (e) {
        if (e instanceof AuthError || e instanceof PauseError) throw e;
        pendingFiles.push(fid);
        log(`   file ${fid}: ${e.message}`);
      }
    }
  }
  renderChat(id, conv, dir, filesOnDisk(dir), archiveRootLink(want));
  state.chats[id] = { title: conv.title || '', update: updateTime, dir: want };
  saveState(state);
  return { dir: want, pendingFiles };
}

function processListing(index, state, listing, selected) {
  let newCount = 0;
  let updatedCount = 0;
  let skipped = 0;
  for (const [id, listed] of listing.items) {
    let item = index.items[id];
    if (!item) {
      item = {
        id, title: listed.title, update: listed.update, lastCrawledAt: null, lastAttemptAt: null,
        lastVerifiedAt: null, nextVerifyAt: 0, latestMessageId: null, contentHash: null,
        status: 'pending', failureCount: 0, lastError: '', pendingFiles: [],
      };
      index.items[id] = item;
      enqueue(index, id, 'new', { retryNow: true });
      bump('newDiscovered');
      newCount++;
      log(`discovered new chat ${id}`);
      continue;
    }
    const known = item.update || 0;
    const listedUpdate = listed.update || 0;
    const local = locate(state, id);
    if (known && listedUpdate && listedUpdate < known - 0.001) {
      recordDiscrepancy(index, 'timestamp_regression', id, `list ${iso(listedUpdate)} < stored ${iso(known)}`);
      enqueue(index, id, 'timestamp', { retryNow: true });
      bump('updatedDetected');
      updatedCount++;
      log(`updated chat ${id}: timestamp moved backwards; scheduling verification`);
    } else if (Math.abs(listedUpdate - known) > 0.001) {
      enqueue(index, id, 'updated', { retryNow: true });
      bump('updatedDetected');
      updatedCount++;
      log(`updated chat ${id} (${iso(known)} → ${iso(listedUpdate)})`);
    } else if (item.title && listed.title && item.title !== listed.title) {
      enqueue(index, id, 'updated', { retryNow: true });
      bump('updatedDetected');
      updatedCount++;
      log(`title changed for ${id}; scheduling verification`);
    } else if (item.status !== 'synced' || !local) {
      if (item.status === 'synced' && !local) recordDiscrepancy(index, 'missing_local_copy', id, 'conversation directory or data is missing');
      enqueue(index, id, item.status === 'partial' ? 'partial' : 'incomplete');
    } else {
      skipped++;
      bump('unchangedSkipped');
    }
  }
  for (const id of selected.keys()) {
    if (listing.items.has(id) || index.items[id]) continue;
    index.items[id] = {
      id, title: '', update: 0, lastCrawledAt: null, lastAttemptAt: null,
      lastVerifiedAt: null, nextVerifyAt: 0, latestMessageId: null, contentHash: null,
      status: 'pending', failureCount: 0, lastError: '', pendingFiles: [],
    };
    enqueue(index, id, 'selected', { retryNow: true });
    bump('newDiscovered');
    newCount++;
    log(`selected chat ${id} is not in the listing; queued for direct fetch`);
  }
  return { newCount, updatedCount, skipped };
}

function scheduleIntegritySamples(index) {
  const sampleSize = index.integrity.sampleSize ?? DEFAULT_INTEGRITY_SAMPLES;
  if (!sampleSize) return 0;
  const queued = new Set(index.queue.map((e) => e.id));
  const due = [];
  const now = nowSec();
  for (const item of Object.values(index.items)) {
    if (item.status !== 'synced' || queued.has(item.id)) continue;
    if ((item.nextVerifyAt || 0) <= now) due.push(item.id);
  }
  shuffle(due);
  const picked = due.slice(0, sampleSize);
  for (const id of picked) enqueue(index, id, 'integrity');
  if (picked.length) log(`integrity: queued ${picked.length} randomized check(s) (${due.length} due)`);
  return picked.length;
}

function startReconcileIfDue(index) {
  const reconcileState = index.reconcile;
  if (reconcileState.active) return false;
  const now = nowSec();
  if (now < (reconcileState.nextAt || 0)) return false;
  reconcileState.active = true;
  reconcileState.startedAt = now;
  const queued = new Set(index.queue.map((e) => e.id));
  let count = 0;
  for (const item of Object.values(index.items)) {
    if (queued.has(item.id)) continue;
    if (item.status === 'synced') {
      enqueue(index, item.id, 'reconcile');
      queued.add(item.id);
      count++;
    } else {
      enqueue(index, item.id, item.status === 'partial' ? 'partial' : 'incomplete');
      queued.add(item.id);
    }
  }
  log(`reconcile: starting comprehensive pass (${count} synced conversation(s) queued; full list scan)`);
  return true;
}

function finalizeReconcile(index) {
  const reconcileState = index.reconcile;
  if (!reconcileState.active) return false;
  if (index.queue.some((e) => e.reason === 'reconcile')) return false;
  reconcileState.active = false;
  reconcileState.lastCompletedAt = nowSec();
  reconcileState.nextAt = reconcileState.lastCompletedAt + reconcileState.intervalSeconds;
  log(`reconcile: complete; next pass ${new Date(reconcileState.nextAt * 1000).toISOString()}`);
  return true;
}

function hasBlockingWork(index, listing, cutoff) {
  for (const entry of index.queue) {
    if (['integrity', 'reconcile'].includes(entry.reason)) continue;
    const update = index.items[entry.id]?.update || 0;
    if (cutoff === 0 || update === 0 || update >= cutoff) return true;
  }
  if (cutoff > 0) {
    for (const [id, listed] of listing.items) {
      if (listed.update >= cutoff) {
        const item = index.items[id];
        if (!item || item.status !== 'synced') return true;
      }
    }
  }
  return false;
}

async function processQueueEntry(index, state, selected, entry, listing) {
  const id = entry.id;
  let item = index.items[id];
  if (!item) {
    item = {
      id, title: '', update: 0, lastCrawledAt: null, lastAttemptAt: null,
      lastVerifiedAt: null, nextVerifyAt: 0, latestMessageId: null, contentHash: null,
      status: 'pending', failureCount: 0, lastError: '', pendingFiles: [],
    };
    index.items[id] = item;
  }
  const prevStatus = item.status;
  const listed = listing.items.get(id);
  const reason = entry.reason;
  entry.attempts = (entry.attempts || 0) + 1;
  item.lastAttemptAt = nowSec();
  saveIndex(index);
  try {
    let conv = null;
    let resumed = false;
    if ((reason === 'partial' || reason === 'resume') && item.pendingFiles?.length && item.status !== 'synced') {
      conv = readLocalConversation(state, id);
      if (conv) resumed = true;
    }
    if (!conv) {
      if (prevStatus !== 'synced') {
        item.status = 'syncing';
        saveIndex(index);
      }
      conv = await fetchConversation(id);
      if (!conv) throw new Error('conversation not found or no access');
      validateConversation(id, conv);
    } else if (prevStatus !== 'synced') {
      item.status = 'syncing';
      saveIndex(index);
    }
    const hash = conversationHash(conv);
    const convUpdate = epoch(conv.update_time) || 0;
    const upd = Math.max(listed?.update || 0, convUpdate) || item.update || 0;
    const latest = latestMessageId(conv);
    const unchanged = prevStatus === 'synced' && !!item.contentHash && item.contentHash === hash;
    if (unchanged) {
      item.title = listed?.title || conv.title || item.title || '';
      item.update = upd;
      item.lastCrawledAt = nowSec();
      item.lastVerifiedAt = nowSec();
      item.nextVerifyAt = scheduleNextVerify(index);
      item.status = 'synced';
      item.lastError = '';
      item.failureCount = 0;
      item.pendingFiles = [];
      removeQueueEntry(index, id);
      if (reason === 'integrity') bump('integrityChecks');
      if (reason === 'reconcile') bump('reconcileChecks');
      if (reason === 'updated' || reason === 'timestamp') bump('unchangedSkipped');
      log(`unchanged ${id} (${reason} verified)`);
      saveIndex(index);
      return;
    }
    if (prevStatus === 'synced' && item.contentHash) {
      const oldUpdate = item.update || 0;
      const outsideWindow = ['verify', 'integrity', 'reconcile', 'timestamp'].includes(reason) ||
        upd <= oldUpdate + 0.001 || (index.watermark > 0 && upd < index.watermark - index.window.lookbackSeconds);
      if (outsideWindow) {
        recordDiscrepancy(index, 'unexpected_modification', id, `content changed during ${reason} (stored update ${iso(oldUpdate)}, reported ${iso(upd)})`);
        expandLookback(index, id, `unexpected modification detected during ${reason}`);
        bump('updatedDetected');
      }
    }
    const { dir, pendingFiles } = await saveChat(id, conv, upd, state, selected);
    item.title = conv.title || listed?.title || '';
    item.update = upd;
    item.contentHash = hash;
    item.latestMessageId = latest;
    item.lastCrawledAt = nowSec();
    item.lastVerifiedAt = nowSec();
    item.nextVerifyAt = scheduleNextVerify(index);
    item.lastError = '';
    item.failureCount = 0;
    item.pendingFiles = pendingFiles;
    if (pendingFiles.length) {
      item.status = 'partial';
      entry.reason = 'partial';
      entry.nextAttemptAt = nowSec() + retryDelay(entry.attempts);
      item.lastError = `${pendingFiles.length} attachment(s) pending`;
      bump('partial');
      log(`partial ${dir}: ${pendingFiles.length} attachment(s) pending`);
    } else {
      item.status = 'synced';
      removeQueueEntry(index, id);
      bump('synced');
      if (reason === 'integrity') bump('integrityChecks');
      if (reason === 'reconcile') bump('reconcileChecks');
      log(`synced ${dir} (${reason}${resumed ? ', resumed' : ''})`);
    }
  } catch (e) {
    if (e instanceof AuthError || e instanceof PauseError) {
      if (item.status === 'syncing') {
        item.status = prevStatus === 'synced' ? 'synced' : prevStatus === 'partial' ? 'partial' : prevStatus === 'failed' ? 'failed' : 'pending';
      }
      item.lastError = e.message;
      saveIndex(index);
      throw e;
    }
    item.failureCount = (item.failureCount || 0) + 1;
    item.lastError = e.message;
    if (prevStatus === 'synced') item.status = 'synced';
    else if (prevStatus === 'partial' || item.pendingFiles?.length) item.status = 'partial';
    else item.status = 'failed';
    entry.nextAttemptAt = nowSec() + retryDelay(entry.attempts);
    bump('failed');
    log(`!! ${id}: ${e.message} (will retry)`);
  }
  saveIndex(index);
}

// ───────────────────────── commands ─────────────────────────

async function ask(prompt, secret = false) {
  const hidden = secret && process.stdin.isTTY;
  const output = hidden ? new Writable({ write(_chunk, _encoding, done) { done(); } }) : process.stdout;
  const rl = readline.createInterface({ input: process.stdin, output, terminal: hidden || undefined });
  if (hidden) process.stdout.write(prompt);
  try {
    return (await rl.question(hidden ? '' : prompt)).trim();
  } finally {
    rl.close();
    if (hidden) process.stdout.write('\n');
  }
}

function saveSetting(key, value) {
  fs.mkdirSync(path.dirname(ENV_FILE), { recursive: true });
  const lock = ENV_FILE + '.lock';
  const tmp = ENV_FILE + '.' + crypto.randomUUID();
  const fd = fs.openSync(lock, 'wx', 0o600);
  try {
    const keep = readEnvFile().replace(/\r?\n$/, '').split('\n')
      .filter((line) => line.match(ENV_ASSIGNMENT)?.[1] !== key);
    const escaped = /^[a-zA-Z0-9_./:@%+=,-]*$/.test(value) ? value : '"' + value.replace(/[\\`"$]/g, '\\$&') + '"';
    const lines = keep.length === 1 && keep[0] === '' ? [] : keep;
    fs.writeFileSync(tmp, [...lines, `${key}=${escaped}`].join('\n') + '\n', { mode: 0o600, flag: 'wx' });
    fs.renameSync(tmp, ENV_FILE);
  } finally {
    fs.closeSync(fd);
    fs.rmSync(lock, { force: true });
    fs.rmSync(tmp, { force: true });
  }
}

async function setToken() {
  const token = normalizeToken(await ask('Paste the full bearer token: ', true));
  if (!BEARER_TOKEN.test(token)) throw new Error('expected a complete bearer token. Copy the full Authorization value from DevTools.');
  saveSetting('CHATGPT_BEARER_TOKEN', token);
  fs.rmSync(NEEDS_TOKEN, { force: true });
}

function prepareArchive(root) {
  if (/[\x00-\x1f\x7f]/.test(root)) throw new Error('archive directory contains control characters');
  fs.mkdirSync(root, { recursive: true, mode: 0o700 });
  for (const dir of ['dump', 'selected']) fs.mkdirSync(path.join(root, dir), { recursive: true });
  try {
    fs.writeFileSync(path.join(root, 'urls.txt'), '# One chat URL per line or a Sidebery Markdown tab tree. Listed chats live in selected/.\n', { flag: 'wx', mode: 0o600 });
  } catch (e) {
    if (e.code !== 'EEXIST') throw e;
  }
}

function writePathUnit(root) {
  fs.mkdirSync(path.dirname(PATH_UNIT), { recursive: true });
  writeIfChanged(PATH_UNIT, `[Unit]
Description=Watch ChatGPT sync URL list

[Path]
PathChanged=${path.join(root, 'urls.txt').replace(/%/g, '%%')}
Unit=chatgpt-sync.service

[Install]
WantedBy=default.target
`);
}

async function setArchiveDir() {
  const value = positional[1] ?? await ask('Archive directory (blank for ~/chatgpt-archive): ');
  const root = archivePath(value || path.join(HOME, 'chatgpt-archive'));
  prepareArchive(root);
  saveSetting('CHATGPT_ARCHIVE_DIR', root);
  if (fs.existsSync(PATH_UNIT)) {
    writePathUnit(root);
    for (const command of [['daemon-reload'], ['try-restart', 'chatgpt-sync.path']]) {
      const { status } = spawnSync('systemctl', ['--user', ...command], { stdio: 'inherit' });
      if (status !== 0) throw new Error('archive directory saved. To load the updated watcher, run systemctl --user daemon-reload and systemctl --user try-restart chatgpt-sync.path');
    }
  }
}

async function setWorkspaceId() {
  const value = (positional[1] ?? await ask('Workspace ID (blank for auto-detection): ')).trim();
  if (value && value.match(UUID)?.[0] !== value) throw new Error('enter the workspace UUID from the chatgpt-account-id request header');
  saveSetting('CHATGPT_ACCOUNT_ID', value);
}

function parseThrottle(value) {
  if (!/^\d+$/.test(value) || Number(value) > MAX_THROTTLE) {
    throw new Error(`throttle must be a whole number from 0 to ${MAX_THROTTLE} milliseconds`);
  }
  return Number(value);
}

async function setThrottle() {
  const value = (positional[1] ?? await ask(`Throttle in milliseconds (blank for ${DEFAULT_THROTTLE}): `)).trim();
  saveSetting('CHATGPT_THROTTLE_MS', String(parseThrottle(value || String(DEFAULT_THROTTLE))));
}

async function setProxy() {
  const value = (positional[1] ?? await ask('HTTP(S) proxy URL (blank for environment defaults, off for direct): ', true)).trim();
  saveSetting('CHATGPT_PROXY', !value || value === 'off' ? value : proxyUrl(value));
}

function standalone() {
  const m = (positional[1] || '').match(UUID);
  if (!m) throw new Error('usage: chatgpt-sync standalone <chat id or URL> [output.html]');
  const state = loadState();
  const rel = locate(state, m[0].toLowerCase());
  if (!rel) throw new Error('that chat is not in the archive yet');
  const abs = path.join(ROOT, rel);
  const conv = JSON.parse(fs.readFileSync(path.join(abs, 'conversation.json'), 'utf8'));
  const view = buildView(m[0].toLowerCase(), conv, filesOnDisk(abs));
  const out = positional[2] || path.join(abs, 'standalone.html');
  writeAtomic(out, pageHtml(view, { inline: true, chatDir: abs }));
  console.log(`wrote ${out} (${(fs.statSync(out).size / 1e6).toFixed(1)} MB)`);
}

async function sync() {
  if (maxIdx >= 0 && (!/^\d+$/.test(args[maxIdx + 1] || '') || !Number.isSafeInteger(MAX))) throw new Error('--max requires a nonnegative whole number');
  prepareArchive(ROOT);
  acquireLock();
  const state = loadState();
  const { index, changed: indexChanged } = loadIndex(state);
  activeIndex = index;
  runStats = {};
  const startedAt = nowSec();
  try {
    let selected = readSelected();
    const rebuildFailures = prepareViewer(state, cmd === 'rebuild');
    reconcile(state, selected); // local moves first: works offline / with an expired token
    writeIndex(state, selected);
    if (cmd === 'reconcile' || cmd === 'rebuild') {
      if (indexChanged) saveIndex(index);
      activeIndex = null;
      runStats = null;
      return rebuildFailures ? 1 : 0;
    }
    const settings = indexSettings();
    index.window.baseSeconds = settings.lookbackBase;
    index.window.maxSeconds = settings.lookbackMax;
    index.window.lookbackSeconds = Math.min(index.window.maxSeconds, Math.max(index.window.lookbackSeconds, index.window.baseSeconds));
    index.reconcile.intervalSeconds = settings.reconcile;
    index.integrity.intervalSeconds = settings.integrityDays * 86400;
    index.integrity.sampleSize = settings.integritySamples;
    index.metrics.runs = (index.metrics.runs || 0) + 1;
    if (indexChanged) saveIndex(index);

    const account = accountId();
    syncHeaders = authHeaders(account);
    baseThrottleMs = parseThrottle(process.env.CHATGPT_THROTTLE_MS || String(DEFAULT_THROTTLE));
    adaptiveThrottleMs = Math.max(baseThrottleMs, Number(index.adaptive?.throttleMs) || 0);
    configureProxy();

    try {
      log(`listing chats (${account ? 'configured workspace' : 'default account'})…`);
      startReconcileIfDue(index);
      const runStarted = nowSec();
      const scanAll = FULL || index.reconcile.active;
      const cutoff = index.watermark > 0 ? Math.max(0, index.watermark - index.window.lookbackSeconds) : 0;
      log(`recrawl window: lookback ${Math.round(index.window.lookbackSeconds / 3600)}h (${index.window.reason})${cutoff ? `, cutoff ${iso(cutoff)}` : ', initial full scan'}`);
      const listing = await listConversations(index, { cutoff, scanAll });
      selected = readSelected(); // re-read: user may have edited while we listed
      log(`listed ${listing.items.size} chat(s) in ${listing.pages} page(s)`);
      if (listing.complete && index.reconcile.active) {
        for (const [id, item] of Object.entries(index.items)) {
          if (item.status === 'synced' && !listing.items.has(id)) {
            recordDiscrepancy(index, 'missing_from_listing', id, 'local conversation is not present in the current listing');
          }
        }
      }
      const detected = processListing(index, state, listing, selected);
      log(`changes: ${detected.newCount} new, ${detected.updatedCount} updated, ${detected.skipped} unchanged skipped`);
      scheduleIntegritySamples(index);
      saveIndex(index);

      let processed = 0;
      for (const entry of orderedQueue(index)) {
        if (processed >= MAX) break;
        if (!index.queue.includes(entry)) continue;
        if ((entry.nextAttemptAt || 0) > nowSec()) continue;
        processed++;
        await processQueueEntry(index, state, selected, entry, listing);
      }

      selected = readSelected();
      reconcile(state, selected);
      writeIndex(state, selected);
      const blocking = hasBlockingWork(index, listing, cutoff);
      if (listing.complete && !blocking) {
        const old = index.watermark;
        index.watermark = Math.max(old, runStarted);
        if (index.watermark > old) log(`watermark advanced ${old ? `from ${iso(old)} ` : ''}to ${iso(index.watermark)}`);
      } else {
        const pending = index.queue.filter((e) => !['integrity', 'reconcile'].includes(e.reason)).length;
        log(`watermark held at ${index.watermark ? iso(index.watermark) : 'none'}: ${!listing.complete ? 'listing incomplete' : 'pending work remains'} (${pending} pending)`);
        if (!listing.complete) recordDiscrepancy(index, 'listing_incomplete', null, 'list scan did not finish cleanly');
      }
      if (listing.complete) finalizeReconcile(index);

      const failedItems = Object.values(index.items).filter((i) => i.status === 'failed').length;
      const partialItems = Object.values(index.items).filter((i) => i.status === 'partial').length;
      index.metrics.lastRun = {
        startedAt, finishedAt: nowSec(), ...runStats, processed,
        watermark: index.watermark, lookbackSeconds: index.window.lookbackSeconds, lookbackReason: index.window.reason,
        pending: index.queue.length, failedItems, partialItems,
      };
      saveIndex(index);
      if (listing.complete) fs.rmSync(NEEDS_TOKEN, { force: true });
      log(`done: ${runStats.synced || 0} synced, ${runStats.unchangedSkipped || 0} unchanged checked/skipped, ${runStats.failed || 0} failed, ${runStats.partial || 0} partial, ${index.queue.length} pending; ${Object.keys(index.items).length} indexed; watermark ${index.watermark ? iso(index.watermark) : 'none'}; recrawl ${Math.round(index.window.lookbackSeconds / 3600)}h (${index.window.reason})`);
      if (runStats.unexpectedMarkup) {
        log(`WARNING: ${runStats.unexpectedMarkup} API request(s) still returned HTML or XML. Unfinished work remains queued and incomplete listings will be rescanned.`);
      }
      return runStats.failed || runStats.partial || rebuildFailures || !listing.complete ? 1 : 0;
    } catch (e) {
      index.metrics.lastRun = {
        startedAt, finishedAt: nowSec(), ...runStats, interrupted: true, error: e.message,
        watermark: index.watermark, lookbackSeconds: index.window.lookbackSeconds, lookbackReason: index.window.reason,
        pending: index.queue.length,
      };
      saveIndex(index);
      throw e;
    }
  } finally {
    activeIndex = null;
    runStats = null;
  }
}

try {
  if (cmd === 'set-token') await setToken();
  else if (cmd === 'set-archive-dir') await setArchiveDir();
  else if (cmd === 'set-workspace-id' || cmd === 'set-account-id') await setWorkspaceId();
  else if (cmd === 'set-throttle') await setThrottle();
  else if (cmd === 'set-proxy') await setProxy();
  else if (cmd === 'setup-archive') {
    prepareArchive(ROOT);
    if (!fs.existsSync(ENV_FILE)) saveSetting('CHATGPT_ARCHIVE_DIR', ROOT);
    writePathUnit(ROOT);
    console.log(ROOT);
  } else if (cmd === 'setup-viewer') setupViewer();
  else if (cmd === 'standalone') standalone();
  else if (cmd === 'sync' || cmd === 'reconcile' || cmd === 'rebuild') process.exitCode = await sync();
  else if (['--help', '-h', 'help'].includes(cmd)) console.log('Usage: chatgpt-sync [sync | reconcile | rebuild | standalone | setup-viewer | set-token | set-archive-dir | set-workspace-id | set-throttle | set-proxy]');
  else throw new Error('unknown command. Run chatgpt-sync --help');
  if (cmd.startsWith('set-')) console.log(`saved to ${ENV_FILE}`);
} catch (e) {
  if (e instanceof AuthError) {
    fs.mkdirSync(META, { recursive: true });
    writeAtomic(NEEDS_TOKEN, `${new Date().toISOString()} ${e.message}\n`);
    log(`AUTH: ${e.message}\nRun: chatgpt-sync set-token   (progress is saved; next run resumes)`);
    process.exitCode = 2;
  } else if (e instanceof PauseError) {
    log(`PAUSED: ${e.message} (progress is saved; next run resumes)`);
    process.exitCode = 3;
  } else {
    log(`ERROR: ${e.message}`);
    process.exitCode = 1;
  }
}
