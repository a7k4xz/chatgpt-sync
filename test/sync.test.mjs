import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';

const SCRIPT = fileURLToPath(new URL('../chatgpt-sync.mjs', import.meta.url));
const NOW = () => Math.floor(Date.now() / 1000);

function makeConversation(id, title, { created = NOW() - 86400, updated = NOW() - 3600, messages = null, extraMetadata = null } = {}) {
  const list = messages || [
    { role: 'user', text: `Hello from ${title}` },
    { role: 'assistant', text: `Reply in ${title}` },
  ];
  const mapping = { root: { id: 'root', message: null, parent: null, children: [] } };
  let parent = 'root';
  list.forEach((m, index) => {
    const nodeId = m.id || `node-${index + 1}`;
    const message = {
      id: nodeId,
      author: { role: m.role },
      create_time: created + index + 1,
      content: { content_type: 'text', parts: [m.text] },
      metadata: m.metadata || {},
      recipient: m.role === 'assistant' ? 'all' : undefined,
    };
    mapping[parent].children.push(nodeId);
    mapping[nodeId] = { id: nodeId, message, parent, children: [], ...(m.metadata?.extra || {}) };
    parent = nodeId;
  });
  if (extraMetadata && mapping[currentNode(list)]?.message) Object.assign(mapping[currentNode(list)].message.metadata, extraMetadata);
  return {
    id,
    title,
    create_time: created,
    update_time: updated,
    current_node: currentNode(list),
    mapping,
    default_model_slug: 'test-model',
  };
}

function currentNode(messages) {
  return messages.length ? (messages.at(-1).id || `node-${messages.length}`) : 'root';
}

function addAttachment(conv, id, name = 'note.txt') {
  const first = Object.values(conv.mapping).find((n) => n.message?.author?.role === 'user');
  first.message.metadata = { ...(first.message.metadata || {}), attachments: [{ id, name, mime_type: 'text/plain' }] };
  return conv;
}

class Fixture {
  constructor() {
    this.conversations = new Map();
    this.archived = new Set();
    this.faults = new Map();
    this.faultQueues = new Map();
    this.phase = null;
    this.delays = new Map();
    this.delaySequence = [];
    this.hidden = new Set();
    this.conversationRequests = [];
    this.listOverride = null;
    this.attachments = new Map();
    this.waiters = [];
    this.server = null;
    this.base = '';
  }

  add(conv, { archived = false } = {}) {
    this.conversations.set(conv.id, conv);
    if (archived) this.archived.add(conv.id);
    else this.archived.delete(conv.id);
  }

  update(conv, { archived = false } = {}) {
    this.add(conv, { archived });
  }

  listItems(archived) {
    return [...this.conversations.values()]
      .filter((c) => !this.hidden.has(c.id))
      .filter((c) => archived === this.archived.has(c.id))
      .map((c) => ({ id: c.id, title: c.title, update_time: c.update_time }))
      .sort((a, b) => (b.update_time || 0) - (a.update_time || 0));
  }

  async start() {
    this.server = http.createServer((req, res) => {
      this.handle(req, res).catch((error) => {
        if (!res.destroyed && !res.writableEnded) {
          res.writeHead(500, { 'content-type': 'application/json' });
          res.end(JSON.stringify({ error: error.message }));
        }
      });
    });
    await new Promise((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    this.base = `http://127.0.0.1:${this.server.address().port}`;
  }

  async stop() {
    if (!this.server) return;
    this.server.closeAllConnections?.();
    await new Promise((resolve) => this.server.close(() => resolve()));
    this.server = null;
  }

  waitForConversation(id, timeout = 5000) {
    if (this.conversationRequests.includes(id)) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error(`timed out waiting for conversation ${id}`)), timeout);
      this.waiters.push({ id, resolve: () => { clearTimeout(timer); resolve(); } });
    });
  }

  async handle(req, res) {
    const url = new URL(req.url, this.base);
    if (url.pathname === '/backend-api/conversations') {
      if (this.listOverride) {
        await this.listOverride(req, res, url);
        return;
      }
      const archived = url.searchParams.get('is_archived') === 'true';
      const offset = Number(url.searchParams.get('offset') || 0);
      const limit = Number(url.searchParams.get('limit') || 28);
      const all = this.listItems(archived);
      const items = all.slice(offset, offset + limit);
      sendJson(res, 200, { items, total: all.length });
      return;
    }
    const convMatch = url.pathname.match(/^\/backend-api\/conversation\/([0-9a-f-]+)$/i);
    if (convMatch) {
      const id = convMatch[1];
      this.conversationRequests.push(id);
      for (let i = this.waiters.length - 1; i >= 0; i--) {
        if (this.waiters[i].id === id) {
          const waiter = this.waiters.splice(i, 1)[0];
          waiter.resolve();
        }
      }
      const delay = this.delays.get(id) ?? this.delaySequence[this.conversationRequests.length - 1] ?? 0;
      if (delay) await new Promise((resolve) => setTimeout(resolve, delay));
      const fault = (this.faultQueues.get(id) || []).shift() || this.faults.get(id);
      if (fault) {
        if (fault.once) this.faults.delete(id);
        sendJson(res, fault.status, fault.body ?? { error: 'fault' }, fault.headers || {});
        return;
      }
      const conv = this.conversations.get(id);
      if (!conv) {
        sendJson(res, 404, { error: 'not found' });
        return;
      }
      sendJson(res, 200, conv);
      return;
    }
    if (url.pathname.startsWith('/backend-api/files/download/') ||
        /^\/backend-api\/conversation\/[0-9a-f-]+\/attachment\/[^/]+\/download$/i.test(url.pathname)) {
      const parts = url.pathname.split('/').filter(Boolean);
      const id = parts[2] === 'files' ? parts[3] : parts[4];
      const attachment = this.attachments.get(id);
      if (!attachment) {
        sendJson(res, 404, { error: 'not found' });
        return;
      }
      sendJson(res, 200, { download_url: `/backend-api/files/content/${id}` });
      return;
    }
    if (url.pathname.startsWith('/backend-api/files/content/')) {
      const id = url.pathname.split('/').pop();
      const attachment = this.attachments.get(id);
      if (!attachment) {
        sendJson(res, 404, { error: 'not found' });
        return;
      }
      res.writeHead(200, { 'content-type': attachment.type || 'text/plain' });
      res.end(attachment.body);
      return;
    }
    sendJson(res, 404, { error: 'unknown endpoint' });
  }
}

function sendJson(res, status, body, headers = {}) {
  if (res.destroyed || res.writableEnded) return;
  try {
    res.writeHead(status, { 'content-type': 'application/json', ...headers });
    res.end(typeof body === 'string' ? body : JSON.stringify(body));
  } catch {}
}

function tempDirs(t) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'chatgpt-sync-test-'));
  const archive = path.join(root, 'archive');
  const home = path.join(root, 'home');
  fs.mkdirSync(home, { recursive: true });
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  return { archive, home };
}

function cliEnv(archive, home, base, extra = {}) {
  return {
    ...process.env,
    HOME: home,
    CHATGPT_ARCHIVE_DIR: archive,
    CHATGPT_BASE: base,
    CHATGPT_BEARER_TOKEN: 'test.token',
    CHATGPT_THROTTLE_MS: '0',
    CHATGPT_PROXY: 'off',
    CHATGPT_INTEGRITY_SAMPLES: '0',
    CHATGPT_RECONCILE_DAYS: '3650',
    ...extra,
  };
}

function runCli(archive, home, base, args = [], extra = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [SCRIPT, ...args], {
      env: cliEnv(archive, home, base, extra),
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => { stdout += d; });
    child.stderr.on('data', (d) => { stderr += d; });
    child.on('close', (code, signal) => resolve({ code, signal, stdout, stderr }));
  });
}

function readIndex(archive) {
  return JSON.parse(fs.readFileSync(path.join(archive, '.meta', 'index.json'), 'utf8'));
}

function writeIndex(archive, index) {
  fs.writeFileSync(path.join(archive, '.meta', 'index.json'), JSON.stringify(index));
}

function chatDirs(archive) {
  const out = [];
  for (const top of ['dump', 'selected']) {
    const dir = path.join(archive, top);
    if (!fs.existsSync(dir)) continue;
    for (const name of fs.readdirSync(dir)) {
      if (fs.statSync(path.join(dir, name)).isDirectory()) out.push(`${top}/${name}`);
    }
  }
  return out;
}

test('Sidebery folders organize existing and newly selected chats without duplicate fetches or copies', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const parent = '00000000-0000-4000-8000-000000000001';
  const child = '00000000-0000-4000-8000-000000000002';
  const flat = '00000000-0000-4000-8000-000000000003';
  const ignored = '00000000-0000-4000-8000-000000000004';
  const file = 'file-test-note';
  fixture.add(addAttachment(makeConversation(parent, 'Parent'), file));
  fixture.add(makeConversation(flat, 'Flat'));
  fixture.attachments.set(file, { body: 'Archived note' });
  fs.mkdirSync(archive);
  const urls = path.join(archive, 'urls.txt');
  fs.writeFileSync(urls, `https://chatgpt.com/c/${parent}\n${flat} # keep selected\n`);

  const initial = await runCli(archive, home, fixture.base);
  assert.equal(initial.code, 0, initial.stdout + initial.stderr);
  const statePath = path.join(archive, '.meta', 'state.json');
  const originalDir = JSON.parse(fs.readFileSync(statePath, 'utf8')).chats[parent].dir;
  assert.equal(path.posix.dirname(originalDir), 'selected');

  const group = 'moz-extension://example/sidebery/group.html';
  const tree = [
    `- [../<Research>](${group})`,
    `  - [[Notes] Parent](https://chatgpt.com/c/${parent}#message)`,
    `    - [External tab](https://example.com/c/${ignored})`,
    `      - [Child](https://chatgpt.com/g/g-example/c/${child}?view=1)`,
    `  - [ChatGPT share](https://chatgpt.com/share/${ignored})`,
    `- [Duplicate group](${group})`,
    `  - [Child again](https://chat.openai.com/c/${child}/)`,
    `  - [Lookalike host](https://chatgpt.com.example.com/c/${ignored})`,
    `https://chatgpt.com/c/${flat}`,
  ];
  fixture.add(makeConversation(child, 'Child'));
  fixture.hidden.add(child);
  fs.writeFileSync(urls, '\uFEFF' + tree.join('\r\n') + '\r\n');

  const synced = await runCli(archive, home, fixture.base);
  assert.equal(synced.code, 0, synced.stdout + synced.stderr);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [parent, child, flat]);
  const indexData = fs.readFileSync(path.join(archive, '.viewer', 'index-data.js'), 'utf8');
  const rows = JSON.parse(indexData.slice('window.__CHATS='.length, -2));
  assert.equal(rows.length, 3);
  const parentRow = rows.find((row) => row.id === parent);
  const childRow = rows.find((row) => row.id === child);
  assert.deepEqual(parentRow.folders, ['../<Research>']);
  assert.deepEqual(childRow.folders, ['../<Research>', '[Notes] Parent']);
  assert.ok(childRow.dir.startsWith(path.posix.dirname(parentRow.dir) + '/'));
  assert.ok(!fs.existsSync(path.join(archive, originalDir)));
  assert.equal(fs.readdirSync(path.join(archive, parentRow.dir, 'files')).length, 1);
  assert.match(fs.readFileSync(path.join(archive, childRow.dir, 'index.html'), 'utf8'), /href="(?:\.\.\/){4}index\.html"/);
  assert.match(fs.readFileSync(path.join(archive, childRow.dir, 'index.html'), 'utf8'), /src="(?:\.\.\/){4}\.viewer\/app\.js"/);

  fs.writeFileSync(urls, `- [Reorganized](${group})\n  - [Child](https://chatgpt.com/c/${child})\n`);
  const movedParent = path.join('dump', path.basename(parentRow.dir));
  fs.renameSync(path.join(archive, parentRow.dir), path.join(archive, movedParent));
  const reconciled = await runCli(archive, home, fixture.base, ['reconcile']);
  assert.equal(reconciled.code, 0, reconciled.stdout + reconciled.stderr);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [parent, child, flat]);
  const state = JSON.parse(fs.readFileSync(statePath, 'utf8'));
  assert.equal(state.chats[parent].dir, movedParent);
  assert.match(fs.readFileSync(path.join(archive, movedParent, 'index.html'), 'utf8'), /href="(?:\.\.\/){2}index\.html"/);
  assert.equal(path.posix.dirname(state.chats[flat].dir), 'dump');
  assert.ok(!fs.existsSync(path.join(archive, path.posix.dirname(parentRow.dir))));
  assert.match(fs.readFileSync(path.join(archive, state.chats[child].dir, 'index.html'), 'utf8'), /href="(?:\.\.\/){3}index\.html"/);
  const conversations = fs.readdirSync(archive, { recursive: true }).filter((name) => name.endsWith('/conversation.json'));
  assert.equal(conversations.length, 3);
});

test('expired session and security challenge pause crawling and resume without refetching synced chats', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const a = '00000000-0000-4000-8000-000000000001';
  const b = '00000000-0000-4000-8000-000000000002';
  const c = '00000000-0000-4000-8000-000000000003';
  const d = '00000000-0000-4000-8000-000000000004';
  fixture.add(makeConversation(a, 'Alpha'));
  fixture.add(makeConversation(b, 'Beta'));

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 0, first.stdout + first.stderr);
  let index = readIndex(archive);
  const watermark = index.watermark;
  assert.ok(watermark > 0);
  assert.equal(index.items[a].status, 'synced');
  assert.equal(index.items[b].status, 'synced');

  fixture.add(makeConversation(c, 'Gamma', { updated: NOW() }));
  fixture.faults.set(c, { status: 401, body: { error: 'expired' } });
  const expired = await runCli(archive, home, fixture.base);
  assert.equal(expired.code, 2, expired.stdout + expired.stderr);
  assert.match(expired.stdout, /AUTH: 401/);
  assert.ok(fs.existsSync(path.join(archive, '.meta', 'NEEDS_TOKEN')));
  index = readIndex(archive);
  assert.equal(index.watermark, watermark, 'watermark must not advance after a session failure');
  assert.equal(index.items[c].status, 'pending');
  assert.ok(index.queue.some((entry) => entry.id === c));
  assert.equal(fixture.conversationRequests.filter((id) => id === a).length, 1);
  assert.equal(fixture.conversationRequests.filter((id) => id === b).length, 1);

  fixture.faults.delete(c);
  const resumed = await runCli(archive, home, fixture.base);
  assert.equal(resumed.code, 0, resumed.stdout + resumed.stderr);
  assert.ok(!fs.existsSync(path.join(archive, '.meta', 'NEEDS_TOKEN')));
  index = readIndex(archive);
  assert.equal(index.items[c].status, 'synced');
  assert.ok(index.watermark > watermark);
  assert.equal(index.queue.length, 0);
  assert.equal(fixture.conversationRequests.filter((id) => id === a).length, 1);
  assert.equal(fixture.conversationRequests.filter((id) => id === b).length, 1);

  fixture.add(makeConversation(d, 'Delta', { updated: NOW() }));
  fixture.faults.set(d, { status: 403, body: 'Just a moment... Cloudflare challenge', headers: { 'content-type': 'text/html' } });
  const challenged = await runCli(archive, home, fixture.base);
  assert.equal(challenged.code, 2, challenged.stdout + challenged.stderr);
  assert.match(challenged.stdout, /security challenge/i);
  index = readIndex(archive);
  assert.ok(index.queue.some((entry) => entry.id === d));
  assert.equal(index.items[d].status, 'pending');
  assert.ok(index.watermark >= watermark);

  fixture.faults.set(d, { status: 200, body: '<title>Just a moment...</title>', headers: { 'content-type': 'text/html' } });
  const htmlChallenge = await runCli(archive, home, fixture.base);
  assert.equal(htmlChallenge.code, 2, htmlChallenge.stdout + htmlChallenge.stderr);
  assert.match(htmlChallenge.stdout, /security challenge/i);
  assert.doesNotMatch(htmlChallenge.stdout, /retrying/);

  fixture.faults.delete(d);
  const final = await runCli(archive, home, fixture.base);
  assert.equal(final.code, 0, final.stdout + final.stderr);
  index = readIndex(archive);
  assert.equal(index.items[d].status, 'synced');
  assert.equal(index.queue.length, 0);
  assert.equal(index.metrics.sessionFailures, 3);
});

test('unexpected HTML is retried once and persistent failures are queued while other chats sync', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const transient = '00000000-0000-4000-8000-000000000051';
  const persistent = '00000000-0000-4000-8000-000000000052';
  const html = { status: 200, body: '<title>Temporary error</title>', headers: { 'content-type': 'text/html; charset=UTF-8' } };
  fixture.add(makeConversation(transient, 'Transient response'));
  fixture.add(makeConversation(persistent, 'Persistent response'));
  fixture.faultQueues.set(transient, [html]);
  fixture.faults.set(persistent, html);

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 1, first.stdout + first.stderr);
  assert.match(first.stdout, /done:[^\n]*\n[^\n]*WARNING: 1 API request\(s\) still returned HTML or XML/);
  assert.doesNotMatch(first.stdout, /AUTH:|set-token|Temporary error/);
  assert.ok(!fs.existsSync(path.join(archive, '.meta', 'NEEDS_TOKEN')));
  const index = readIndex(archive);
  assert.equal(index.metrics.sessionFailures, 0);
  assert.equal(index.metrics.lastRun.unexpectedMarkup, 1);
  assert.equal(index.items[transient].status, 'synced');
  assert.equal(index.items[persistent].status, 'failed');
  assert.deepEqual(index.queue.map((entry) => entry.id), [persistent]);
  assert.equal(index.watermark, 0);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [transient, transient, persistent, persistent]);

  fixture.faults.delete(persistent);
  const resumed = await runCli(archive, home, fixture.base);
  assert.equal(resumed.code, 0, resumed.stdout + resumed.stderr);
  assert.deepEqual(readIndex(archive).queue, []);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [transient, transient, persistent, persistent, persistent]);
});

test('an unexpected listing response preserves available pages and holds the watermark', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const active = '00000000-0000-4000-8000-000000000053';
  const archived = '00000000-0000-4000-8000-000000000054';
  fixture.add(makeConversation(active, 'Active chat'));
  fixture.add(makeConversation(archived, 'Archived chat'), { archived: true });
  let failedPages = 0;
  fixture.listOverride = (_req, res, url) => {
    const isArchived = url.searchParams.get('is_archived') === 'true';
    const offset = Number(url.searchParams.get('offset'));
    if (!isArchived && offset > 0) {
      failedPages++;
      sendJson(res, 200, '<title>Temporary error</title>', { 'content-type': 'text/html' });
      return;
    }
    sendJson(res, 200, { items: fixture.listItems(isArchived).slice(offset) });
  };

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 1, first.stdout + first.stderr);
  assert.equal(failedPages, 2);
  assert.match(first.stdout, /WARNING: 1 API request/);
  assert.equal(readIndex(archive).watermark, 0);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [active, archived]);

  fixture.listOverride = null;
  const resumed = await runCli(archive, home, fixture.base);
  assert.equal(resumed.code, 0, resumed.stdout + resumed.stderr);
  assert.ok(readIndex(archive).watermark > 0);
  assert.deepEqual(fixture.conversationRequests.toSorted(), [active, archived]);
});

test('interrupted crawl leaves durable progress and resumes without duplicates or refetching completed chats', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const a = '00000000-0000-4000-8000-000000000011';
  const b = '00000000-0000-4000-8000-000000000012';
  const c = '00000000-0000-4000-8000-000000000013';
  fixture.add(makeConversation(a, 'One'));
  fixture.add(makeConversation(b, 'Two'));
  fixture.add(makeConversation(c, 'Three'));
  fixture.delaySequence = [0, 3000, 0];

  const child = spawn(process.execPath, [SCRIPT], {
    env: cliEnv(archive, home, fixture.base),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let output = '';
  child.stdout.on('data', (d) => { output += d; });
  child.stderr.on('data', (d) => { output += d; });
  const closed = new Promise((resolve) => child.on('close', (code, signal) => resolve({ code, signal })));
  while (fixture.conversationRequests.length < 2) await new Promise((resolve) => setTimeout(resolve, 20));
  await new Promise((resolve) => setTimeout(resolve, 150));
  child.kill('SIGKILL');
  const killed = await closed;
  assert.equal(killed.signal, 'SIGKILL', output);

  const [firstId, secondId] = fixture.conversationRequests;
  const thirdId = [a, b, c].find((id) => id !== firstId && id !== secondId);
  let index = readIndex(archive);
  assert.equal(index.items[firstId].status, 'synced');
  assert.equal(index.items[secondId].status, 'syncing');
  assert.ok(index.queue.some((entry) => entry.id === secondId));
  assert.ok(index.queue.some((entry) => entry.id === thirdId));
  assert.equal(index.watermark, 0);

  fixture.delaySequence = [];
  const resumed = await runCli(archive, home, fixture.base);
  assert.equal(resumed.code, 0, resumed.stdout + resumed.stderr);
  index = readIndex(archive);
  assert.ok(index.watermark > 0);
  assert.equal(index.queue.length, 0);
  for (const id of [a, b, c]) assert.equal(index.items[id].status, 'synced');
  assert.equal(fixture.conversationRequests.filter((id) => id === firstId).length, 1);
  assert.equal(fixture.conversationRequests.filter((id) => id === secondId).length, 2);
  assert.equal(fixture.conversationRequests.filter((id) => id === thirdId).length, 1);
  assert.equal(chatDirs(archive).length, 3);
  assert.deepEqual(new Set(chatDirs(archive).map((d) => d.split('_').pop())), new Set([a, b, c]));
});

test('older conversation updates are detected and fetched while unchanged chats are skipped', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const oldId = '00000000-0000-4000-8000-000000000021';
  const newId = '00000000-0000-4000-8000-000000000022';
  const oldConv = makeConversation(oldId, 'Old chat', { created: NOW() - 90 * 86400, updated: NOW() - 40 * 86400 });
  const newConv = makeConversation(newId, 'New chat', { created: NOW() - 86400, updated: NOW() - 3600 });
  fixture.add(oldConv);
  fixture.add(newConv);

  const initial = await runCli(archive, home, fixture.base);
  assert.equal(initial.code, 0, initial.stdout + initial.stderr);
  let index = readIndex(archive);
  const oldMessageId = index.items[oldId].latestMessageId;
  const watermark = index.watermark;

  const edited = makeConversation(oldId, 'Old chat', {
    created: NOW() - 90 * 86400,
    updated: NOW() + 5,
    messages: [
      { role: 'user', text: 'Hello from Old chat' },
      { role: 'assistant', text: 'Reply in Old chat' },
      { role: 'user', text: 'A new message in an old conversation' },
      { role: 'assistant', text: 'New answer' },
    ],
  });
  fixture.update(edited);
  const second = await runCli(archive, home, fixture.base);
  assert.equal(second.code, 0, second.stdout + second.stderr);
  index = readIndex(archive);
  assert.equal(index.items[oldId].status, 'synced');
  assert.notEqual(index.items[oldId].latestMessageId, oldMessageId);
  assert.ok(index.items[oldId].update > index.watermark - 10);
  assert.ok(index.watermark > watermark);
  assert.equal(fixture.conversationRequests.filter((id) => id === oldId).length, 2);
  assert.equal(fixture.conversationRequests.filter((id) => id === newId).length, 1);
  assert.ok(index.metrics.updatedDetected >= 1);
  const saved = JSON.parse(fs.readFileSync(path.join(archive, chatDirs(archive).find((d) => d.endsWith(`_${oldId}`)), 'conversation.json'), 'utf8'));
  assert.ok(Object.values(saved.mapping).some((n) => n.message?.content?.parts?.includes('A new message in an old conversation')));
});

test('inconsistent timestamps trigger verification and expand the adaptive lookback window', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const oldId = '00000000-0000-4000-8000-000000000031';
  const recentId = '00000000-0000-4000-8000-000000000032';
  const oldTimes = { created: NOW() - 30 * 86400, updated: NOW() - 10 * 86400 };
  fixture.add(makeConversation(oldId, 'Quiet old chat', oldTimes));
  fixture.add(makeConversation(recentId, 'Recent chat', { created: NOW() - 86400, updated: NOW() - 3600 }));

  const initial = await runCli(archive, home, fixture.base, [], { CHATGPT_LOOKBACK_HOURS: '72' });
  assert.equal(initial.code, 0, initial.stdout + initial.stderr);
  let index = readIndex(archive);
  const initialLookback = index.window.lookbackSeconds;
  assert.equal(initialLookback, 72 * 3600);

  // Content changes while listing metadata keeps the old timestamp.
  fixture.update(makeConversation(oldId, 'Quiet old chat', {
    ...oldTimes,
    messages: [
      { role: 'user', text: 'Hello from Quiet old chat' },
      { role: 'assistant', text: 'Edited answer despite stale metadata' },
    ],
  }));
  index.items[oldId].nextVerifyAt = 0;
  writeIndex(archive, index);
  const integrity = await runCli(archive, home, fixture.base, [], { CHATGPT_LOOKBACK_HOURS: '72', CHATGPT_INTEGRITY_SAMPLES: '1' });
  assert.equal(integrity.code, 0, integrity.stdout + integrity.stderr);
  index = readIndex(archive);
  assert.equal(index.items[oldId].status, 'synced');
  assert.ok(index.window.lookbackSeconds > initialLookback);
  assert.match(index.window.reason, /unexpected modification/i);
  assert.ok(index.discrepancies.some((d) => d.kind === 'unexpected_modification' && d.id === oldId));
  assert.ok(index.metrics.integrityChecks >= 1);
  assert.ok(fixture.conversationRequests.filter((id) => id === oldId).length >= 2);

  // A timestamp that moves backwards is also queued for verification.
  const regressed = makeConversation(recentId, 'Recent chat', {
    created: NOW() - 86400,
    updated: NOW() - 7200,
    messages: [
      { role: 'user', text: 'Hello from Recent chat' },
      { role: 'assistant', text: 'Reply in Recent chat' },
      { role: 'user', text: 'Message behind a regressed timestamp' },
    ],
  });
  fixture.update(regressed);
  const changed = await runCli(archive, home, fixture.base, [], { CHATGPT_LOOKBACK_HOURS: '72', CHATGPT_INTEGRITY_SAMPLES: '0' });
  assert.equal(changed.code, 0, changed.stdout + changed.stderr);
  index = readIndex(archive);
  assert.equal(index.items[recentId].status, 'synced');
  assert.ok(index.discrepancies.some((d) => d.kind === 'timestamp_regression' && d.id === recentId));
  assert.ok(index.window.lookbackSeconds >= initialLookback * 2);
  assert.equal(fixture.conversationRequests.filter((id) => id === recentId).length, 2);
});

test('pagination changes and duplicate listing entries are handled without stopping on an unchanged page', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const ids = [1, 2, 3, 4, 5].map((n) => `00000000-0000-4000-8000-00000000010${n}`);
  const baseTime = NOW() - 7200;
  ids.forEach((id, i) => fixture.add(makeConversation(id, `Chat ${i + 1}`, { updated: baseTime - i * 60 })));

  let phase = 'initial';
  fixture.listOverride = async (req, res, url) => {
    if (url.searchParams.get('is_archived') === 'true') {
      sendJson(res, 200, { items: [], total: 0 });
      return;
    }
    const page = Number(url.searchParams.get('offset') || 0) / 2;
    if (phase === 'initial') {
      const pages = [
        [ids[1], ids[0]], // duplicate id 0 on the next page as well
        [ids[0], ids[2]],
        [ids[3], ids[4]],
      ];
      const items = (pages[page] || []).map((id) => {
        const conv = fixture.conversations.get(id);
        return { id, title: conv.title, update_time: conv.update_time };
      });
      sendJson(res, 200, { items, total: page === 0 ? 3 : 5 });
      return;
    }
    const ordered = fixture.listItems(false);
    // Return pages in a custom order where page one is entirely unchanged.
    const custom = [
      [ids[0], ids[1]],
      [ids[2], ids[3]],
      [ids[4]],
    ];
    const items = (custom[page] || []).map((id) => {
      const conv = fixture.conversations.get(id);
      return { id, title: conv.title, update_time: conv.update_time };
    });
    sendJson(res, 200, { items, total: ordered.length });
  };

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 0, first.stdout + first.stderr);
  let index = readIndex(archive);
  assert.equal(Object.keys(index.items).length, 5);
  assert.equal(index.queue.length, 0);
  assert.equal(chatDirs(archive).length, 5);
  assert.equal(index.metrics.newDiscovered, 5);
  for (const id of ids) assert.equal(fixture.conversationRequests.filter((x) => x === id).length, 1);

  phase = 'incremental';
  const changed = makeConversation(ids[2], 'Chat 3', {
    updated: NOW() - 600,
    messages: [
      { role: 'user', text: 'Hello from Chat 3' },
      { role: 'assistant', text: 'Updated chat 3 reply' },
    ],
  });
  fixture.update(changed);
  const second = await runCli(archive, home, fixture.base);
  assert.equal(second.code, 0, second.stdout + second.stderr);
  index = readIndex(archive);
  assert.equal(index.items[ids[2]].status, 'synced');
  assert.equal(fixture.conversationRequests.filter((id) => id === ids[2]).length, 2);
  assert.equal(fixture.conversationRequests.filter((id) => id === ids[0]).length, 1);
  assert.equal(fixture.conversationRequests.filter((id) => id === ids[1]).length, 1);
  assert.equal(chatDirs(archive).length, 5);
});

test('duplicate listing and message data remain idempotent across syncs', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const id = '00000000-0000-4000-8000-000000000201';
  const conv = makeConversation(id, 'Duplicate safe', { updated: NOW() - 1800 });
  fixture.add(conv);
  fixture.listOverride = async (req, res, url) => {
    const current = fixture.conversations.get(id);
    const item = { id, title: current.title, update_time: current.update_time };
    if (url.searchParams.get('is_archived') === 'true') {
      sendJson(res, 200, { items: [], total: 0 });
      return;
    }
    const offset = Number(url.searchParams.get('offset') || 0);
    // Duplicate the conversation across overlapping pages.
    const items = offset === 0 ? [item, item] : offset === 2 ? [item] : [];
    sendJson(res, 200, { items, total: 1 });
  };

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 0, first.stdout + first.stderr);
  let index = readIndex(archive);
  assert.deepEqual(Object.keys(index.items), [id]);
  assert.equal(chatDirs(archive).length, 1);
  const metaPath = path.join(archive, chatDirs(archive)[0], 'meta.json');
  const turnsBefore = JSON.parse(fs.readFileSync(metaPath, 'utf8')).turns;

  // Re-running while nothing changed must not refetch or duplicate anything.
  const second = await runCli(archive, home, fixture.base);
  assert.equal(second.code, 0, second.stdout + second.stderr);
  assert.equal(fixture.conversationRequests.filter((x) => x === id).length, 1);
  assert.equal(JSON.parse(fs.readFileSync(metaPath, 'utf8')).turns, turnsBefore);

  // A full update payload already contains the old messages; it must replace, not append.
  const updated = makeConversation(id, 'Duplicate safe', {
    updated: NOW(),
    messages: [
      { role: 'user', text: 'Hello from Duplicate safe' },
      { role: 'assistant', text: 'Reply in Duplicate safe' },
      { role: 'user', text: 'Third message' },
      { role: 'assistant', text: 'Fourth message' },
    ],
  });
  fixture.update(updated);
  const third = await runCli(archive, home, fixture.base);
  assert.equal(third.code, 0, third.stdout + third.stderr);
  const saved = JSON.parse(fs.readFileSync(path.join(archive, chatDirs(archive)[0], 'conversation.json'), 'utf8'));
  const nodeIds = Object.keys(saved.mapping);
  assert.equal(new Set(nodeIds).size, nodeIds.length);
  assert.equal(new Set(nodeIds.filter((n) => n !== 'root')).size, 4);
  assert.equal(JSON.parse(fs.readFileSync(metaPath, 'utf8')).turns, turnsBefore + 2);
  assert.equal(chatDirs(archive).length, 1);
  index = readIndex(archive);
  assert.equal(index.items[id].status, 'synced');
});

test('incomplete attachment synchronization stays partial and resumes without refetching the conversation', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const id = '00000000-0000-4000-8000-000000000301';
  const conv = addAttachment(makeConversation(id, 'With attachment', { updated: NOW() - 1200 }), 'attachment-1');
  fixture.add(conv);

  const first = await runCli(archive, home, fixture.base);
  assert.equal(first.code, 1, first.stdout + first.stderr);
  let index = readIndex(archive);
  assert.equal(index.items[id].status, 'partial');
  assert.deepEqual(index.items[id].pendingFiles, ['attachment-1']);
  assert.ok(index.queue.some((entry) => entry.id === id && entry.reason === 'partial'));
  assert.equal(index.watermark, 0, 'incomplete chats must hold the watermark');
  assert.equal(fixture.conversationRequests.filter((x) => x === id).length, 1);

  fixture.attachments.set('attachment-1', { body: 'attachment bytes', type: 'text/plain' });
  const second = await runCli(archive, home, fixture.base);
  assert.equal(second.code, 0, second.stdout + second.stderr);
  index = readIndex(archive);
  assert.equal(index.items[id].status, 'synced');
  assert.deepEqual(index.items[id].pendingFiles, []);
  assert.equal(index.queue.length, 0);
  assert.ok(index.watermark > 0);
  assert.equal(fixture.conversationRequests.filter((x) => x === id).length, 1, 'partial resume should use the local conversation copy');
  const filesDir = path.join(archive, chatDirs(archive)[0], 'files');
  const names = fs.readdirSync(filesDir);
  assert.equal(names.length, 1);
  assert.match(names[0], /^attachment-1\./);
  assert.equal(fs.readFileSync(path.join(filesDir, names[0]), 'utf8'), 'attachment bytes');
});

test('periodic reconciliation catches stale content and missing listing entries', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const a = '00000000-0000-4000-8000-000000000401';
  const b = '00000000-0000-4000-8000-000000000402';
  fixture.add(makeConversation(a, 'Kept locally'));
  fixture.add(makeConversation(b, 'Changed silently'));

  const initial = await runCli(archive, home, fixture.base);
  assert.equal(initial.code, 0, initial.stdout + initial.stderr);
  let index = readIndex(archive);
  assert.equal(index.queue.length, 0);

  // Hide one chat from the remote listing and change the other without updating its timestamp.
  const originalUpdate = fixture.conversations.get(b).update_time;
  fixture.hidden.add(a);
  fixture.update(makeConversation(b, 'Changed silently', {
    updated: originalUpdate,
    messages: [
      { role: 'user', text: 'Hello from Changed silently' },
      { role: 'assistant', text: 'Silently changed body' },
    ],
  }));
  index.reconcile.nextAt = 0;
  writeIndex(archive, index);

  const reconcileRun = await runCli(archive, home, fixture.base, [], { CHATGPT_INTEGRITY_SAMPLES: '0' });
  assert.equal(reconcileRun.code, 0, reconcileRun.stdout + reconcileRun.stderr);
  index = readIndex(archive);
  assert.equal(index.reconcile.active, false);
  assert.ok(index.reconcile.nextAt > NOW());
  assert.ok(index.discrepancies.some((d) => d.kind === 'missing_from_listing' && d.id === a));
  assert.ok(index.discrepancies.some((d) => d.kind === 'unexpected_modification' && d.id === b));
  assert.ok(index.metrics.reconcileChecks >= 2);
  assert.ok(index.window.lookbackSeconds > 72 * 3600);
  assert.equal(fixture.conversationRequests.filter((x) => x === a).length, 2);
  assert.equal(fixture.conversationRequests.filter((x) => x === b).length, 2);
  const savedB = JSON.parse(fs.readFileSync(path.join(archive, chatDirs(archive).find((d) => d.endsWith(`_${b}`)), 'conversation.json'), 'utf8'));
  assert.ok(Object.values(savedB.mapping).some((n) => n.message?.content?.parts?.includes('Silently changed body')));
});

test('rate limits back off and are recorded in metrics', async (t) => {
  const fixture = new Fixture();
  await fixture.start();
  t.after(() => fixture.stop());
  const { archive, home } = tempDirs(t);
  const id = '00000000-0000-4000-8000-000000000501';
  fixture.add(makeConversation(id, 'Rate limited', { updated: NOW() - 600 }));
  fixture.faults.set(id, { status: 429, body: { error: 'rate limited' }, headers: { 'retry-after': '0' }, once: true });

  const result = await runCli(archive, home, fixture.base);
  assert.equal(result.code, 0, result.stdout + result.stderr);
  assert.match(result.stdout, /rate limit/i);
  const index = readIndex(archive);
  assert.equal(index.items[id].status, 'synced');
  assert.ok(index.metrics.rateLimited >= 1);
  assert.equal(fixture.conversationRequests.filter((x) => x === id).length, 2);
});
