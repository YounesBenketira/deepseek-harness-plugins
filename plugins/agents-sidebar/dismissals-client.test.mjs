import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
const source = readFileSync(new URL('section.cjsfrag', import.meta.url), 'utf8')
  .replace('return AgentsSection;', 'return { watchAgentDismissals, visibleAgentRows };');
const { watchAgentDismissals, visibleAgentRows } = runInNewContext(source, {
  require: () => ({}), AbortController, console: { warn() {} },
});
function setup(dismissed = new Map(), fetch, Stream) {
  const pending = new Map(); let id = 0, stored, changes = 0;
  const timers = { clearTimeout: id => pending.delete(id), setTimeout: fn => { pending.set(++id, fn); return id; } };
  const sync = watchAgentDismissals({ dismissed, fetch, timers, EventSource: Stream,
    storage: { setItem: (_, value) => { stored = JSON.parse(value); } }, changed: () => changes++ });
  return { sync, dismissed, pending, get stored() { return stored; }, get changes() { return changes; },
    async tick() { const [key, fn] = pending.entries().next().value; pending.delete(key); await fn(); } };
}
const reply = dismissed => ({ ok: true, json: async () => ({ dismissed }) });
const flush = () => new Promise(resolve => setImmediate(resolve));
function streams() {
  const instances = [];
  class Stream {
    constructor(url) { this.url = url; instances.push(this); }
    open() { this.onopen?.(); }
    push(dismissed) { this.onmessage?.({ data: JSON.stringify({dismissed}) }); }
    close() { this.closed = true; }
  }
  return {Stream, instances};
}

test('healthy push performs initial sync then remains idle without polling or echo writes', async () => {
  const {Stream, instances} = streams(), calls = [];
  const state = setup(new Map(), async (_, options) => { calls.push(options); return reply({}); }, Stream);
  instances[0].open(); await flush();
  assert.equal(instances[0].url, '/api/agents-sidebar/dismissals/events');
  assert.equal(calls.length, 1); assert.equal(state.pending.size, 0);
  instances[0].push({phone: 50}); await flush();
  assert.equal(state.dismissed.get('phone'), 50); assert.equal(state.stored.phone, 50);
  assert.equal(calls.length, 1); assert.equal(state.pending.size, 0);
  state.sync.dismiss('desktop'); await flush();
  assert.equal(calls.length, 2); assert.equal(calls[1].method, 'POST'); assert.equal(state.pending.size, 0);
  state.sync.cleanup(); assert.equal(instances[0].closed, true);
  instances[0].push({late: 60}); assert.equal(state.dismissed.has('late'), false);
});

test('stream failure temporarily falls back and stream recovery cancels polling', async () => {
  const {Stream, instances} = streams(); let calls = 0;
  const state = setup(new Map(), async () => { calls++; return reply({}); }, Stream);
  const stream = instances[0]; stream.open(); await flush();
  stream.onerror(); await flush();
  assert.equal(state.pending.size, 1); await state.tick(); assert.equal(calls, 3);
  stream.open(); assert.equal(state.pending.size, 0);
  stream.push({reconnected: 100}); assert.equal(state.dismissed.get('reconnected'), 100);
  state.sync.cleanup();
});

test('push and HTTP responses cannot overwrite newer local changes during a write', async () => {
  const {Stream, instances} = streams(); let finish;
  const state = setup(new Map([['local', 30]]), () => new Promise(resolve => { finish = resolve; }), Stream);
  instances[0].open(); instances[0].push({local: 10, remote: 40});
  finish(reply({local: 20})); await flush();
  assert.deepEqual(Object.fromEntries(state.dismissed), {local: 30, remote: 40});
  assert.equal(state.pending.size, 0); state.sync.cleanup();
});

test('uploads legacy browser dismissals and merges remote tombstones', async () => {
  const calls = [];
  const state = setup(new Map([['desktop', 100]]), async (url, options) => {
    calls.push({ url, options }); return reply({ desktop: 100, phone: 200 });
  });
  await flush();
  assert.equal(calls[0].url, '/api/agents-sidebar/dismissals');
  assert.equal(calls[0].options.method, 'POST');
  assert.deepEqual(JSON.parse(calls[0].options.body), { dismissed: { desktop: 100 } });
  assert.deepEqual(state.stored, { desktop: 100, phone: 200 });
  await state.tick(); assert.equal(calls[1].options.method, 'GET');
  state.sync.cleanup(); assert.equal(state.pending.size, 0);
});

test('dismissals on independent desktop and mobile clients propagate both ways', async () => {
  const shared = {};
  const server = async (_, options) => {
    if (options.method === 'POST') for (const [id, time] of Object.entries(JSON.parse(options.body).dismissed)) shared[id] = Math.max(shared[id] || 0, time);
    return reply({ ...shared });
  };
  const desktop = setup(new Map(), server), mobile = setup(new Map(), server);
  await flush(); desktop.sync.dismiss('root'); await flush(); await mobile.tick();
  assert.equal(mobile.dismissed.get('root'), desktop.dismissed.get('root'));
  mobile.sync.dismiss('child'); await flush(); await desktop.tick();
  assert.equal(desktop.dismissed.get('child'), mobile.dismissed.get('child'));
  desktop.sync.cleanup(); mobile.sync.cleanup();
});

test('offline dismissals remain durable and retry without losing other devices changes', async () => {
  let offline = true;
  const calls = [];
  const state = setup(new Map([['local', 20]]), async (_, options) => {
    calls.push(options);
    if (offline) throw new Error('offline');
    return reply({ local: 10, remote: 30 });
  });
  await flush(); state.sync.merge([['other', 40]]); await flush();
  assert.equal(state.stored.other, 40);
  offline = false; await state.tick();
  assert.equal(calls.at(-1).method, 'POST');
  assert.deepEqual(Object.fromEntries(state.dismissed), { local: 20, other: 40, remote: 30 });
  state.sync.cleanup();
});

test('dismissal made during initial fetch is uploaded after fetch settles', async () => {
  let resolve; const calls = [];
  const state = setup(new Map(), (_, options) => {
    calls.push(options);
    if (calls.length === 1) return new Promise(r => { resolve = r; });
    return Promise.resolve(reply({}));
  });
  state.sync.dismiss('during-fetch'); resolve(reply({ remote: 50 })); await flush();
  await state.tick();
  assert.equal(calls[1].method, 'POST');
  assert.ok(JSON.parse(calls[1].body).dismissed['during-fetch']);
  state.sync.cleanup();
});

test('storage snapshots merge by maximum timestamp instead of resurrecting rows', async () => {
  const state = setup(new Map([['a', 20]]), async () => reply({}));
  await flush(); state.sync.merge([['a', 10], ['b', 30]]); await flush();
  assert.deepEqual(Object.fromEntries(state.dismissed), { a: 20, b: 30 });
  state.sync.cleanup();
});

test('unauthorized or malformed response is retried without discarding local state', async () => {
  for (const response of [{ ok: false, status: 401 }, { ok: true, json: async () => ({ dismissed: [] }) }]) {
    const state = setup(new Map([['keep', 20]]), async () => response);
    await flush(); assert.equal(state.dismissed.get('keep'), 20); assert.equal(state.pending.size, 1);
    state.sync.cleanup();
  }
});

test('cleanup aborts pending requests and ignores late responses', async () => {
  let finish, signal;
  const state = setup(new Map(), (_, options) => { signal = options.signal; return new Promise(resolve => { finish = resolve; }); });
  state.sync.cleanup(); assert.equal(signal.aborted, true);
  finish(reply({ late: 20 })); await flush();
  assert.equal(state.dismissed.size, 0); assert.equal(state.pending.size, 0);
});

test('stalled requests time out and retry pending dismissals', async () => {
  let calls = 0, signal;
  const state = setup(new Map([['keep', 20]]), (_, options) => {
    calls++; signal = options.signal;
    if (calls === 1) return new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(new Error('timeout')), { once: true }));
    return Promise.resolve(reply({ remote: 30 }));
  });
  await state.tick(); await flush();
  assert.equal(signal.aborted, true); assert.equal(state.pending.size, 1);
  await state.tick();
  assert.equal(calls, 2); assert.deepEqual(Object.fromEntries(state.dismissed), { keep: 20, remote: 30 });
  state.sync.cleanup();
});

test('dismissed root hides descendants, new prompt reappears, child dismissal hides only child', () => {
  const child = { id: 'child', startedAt: 10, children: [], active: false };
  const root = { id: 'root', promptedAt: 10, children: [child], active: true };
  assert.equal(visibleAgentRows([root], new Map([['root', 20]]), 100).length, 0);
  assert.equal(visibleAgentRows([{ ...root, promptedAt: 30 }], new Map([['root', 20]]), 100).length, 1);
  const rows = visibleAgentRows([root], new Map([['child', 20]]), 100);
  assert.equal(rows.length, 1); assert.equal(rows[0].children.length, 0);
});
