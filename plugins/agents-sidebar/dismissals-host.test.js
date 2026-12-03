import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { EventEmitter } from 'node:events';
import { createDismissalsStore, createDismissalsHandler, createDismissalsEventsHandler, validateDismissals, MAX_BODY_BYTES, MAX_ENTRIES } from './dismissals-host.js';
import { apply, inject } from './index.js';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'agents-sidebar-test-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return { dir, path: join(dir, 'dismissals.json') };
}
function request(method, body = '', headers = {}) {
  const req = Readable.from([Buffer.from(body)]);
  req.method = method;
  req.headers = { 'content-type': 'application/json', 'x-agents-sidebar-request': '1', ...headers };
  return req;
}
function response() {
  return { headers: {}, setHeader(k, v) { this.headers[k] = v; }, end(text) { this.body = JSON.parse(text); } };
}
function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}
function streamResponse() {
  return Object.assign(new EventEmitter(), {
    headers: {}, chunks: [], ended: 0, headersSent: false, writable: true,
    setHeader(k, v) { this.headers[k] = v; },
    flushHeaders() { this.headersSent = true; },
    write(chunk) { this.headersSent = true; this.chunks.push(chunk); return this.writable; },
    end(text) { this.ended++; if (text !== undefined) this.body = JSON.parse(text); },
  });
}
function fakeTimers() {
  const active = new Map(), cleared = [];
  return {
    active, cleared,
    setInterval(fn, delay) {
      const handle = { unrefCount: 0, unref() { this.unrefCount++; } };
      active.set(handle, { fn, delay });
      return handle;
    },
    clearInterval(handle) { cleared.push(handle); active.delete(handle); },
    tick() { for (const { fn } of [...active.values()]) fn(); },
  };
}
function snapshots(res) {
  return res.chunks.filter(chunk => chunk.startsWith('data: ')).map(chunk => JSON.parse(chunk.slice(6)));
}
const admitted = { requestRejection: () => undefined };

test('durable monotonic union, concurrent writes, and independent profiles', async (t) => {
  const { dir, path } = await fixture(t);
  const store = createDismissalsStore(path);
  assert.deepEqual(await store.get(), { dismissed: {} });
  await Promise.all([store.merge({ a: 20 }), store.merge({ b: 30, a: 10 }), store.merge({ a: 25 })]);
  assert.deepEqual(await createDismissalsStore(path).get(), { dismissed: { a: 25, b: 30 } });
  await store.merge({});
  assert.deepEqual(JSON.parse(await readFile(path, 'utf8')), { dismissed: { a: 25, b: 30 } });
  assert.deepEqual(await createDismissalsStore(join(dir, 'other.json')).get(), { dismissed: {} });
  assert.deepEqual(await readdir(dir), ['dismissals.json']);
});

test('failed writes preserve state and do not poison queue', async (t) => {
  const { path } = await fixture(t);
  let fail = true;
  const store = createDismissalsStore(path, { write: async (p, data) => {
    if (fail) { fail = false; throw new Error('disk failure'); }
    await writeFile(p, data);
  } });
  await assert.rejects(store.merge({ a: 1 }), /disk failure/);
  assert.deepEqual(await store.get(), { dismissed: {} });
  await store.merge({ b: 2 });
  assert.deepEqual(await store.get(), { dismissed: { b: 2 } });
});

test('validation rejects malformed, polluted, unbounded, and invalid timestamps', () => {
  for (const value of [null, [], {}, { dismissed: [] }, { dismissed: null },
    { dismissed: { a: -1 } }, { dismissed: { a: 1.5 } }, { dismissed: { a: Infinity } },
    { dismissed: { a: '1' } }, { dismissed: { '': 1 } }, { dismissed: { ['x'.repeat(257)]: 1 } },
    JSON.parse('{"dismissed":{"__proto__":1}}'), { dismissed: {}, other: true }]) {
    assert.throws(() => validateDismissals(value));
  }
  assert.throws(() => validateDismissals({ dismissed: Object.fromEntries(Array.from({ length: MAX_ENTRIES + 1 }, (_, i) => [`id-${i}`, 1])) }));
  assert.equal(validateDismissals({ dismissed: { 'session-1': 0 } })['session-1'], 0);
});

test('authentication precedes all IO and methods; endpoint uses common admission', async (t) => {
  const { path } = await fixture(t);
  for (const status of [401, 403]) {
    let touched = false;
    const handler = createDismissalsHandler({ connection: { requestRejection: () => status }, store: { get() { touched = true; }, merge() { touched = true; } } });
    const res = response();
    await handler(request('POST', '{'), res);
    assert.equal(res.statusCode, status);
    assert.equal(touched, false);
  }
  const handler = createDismissalsHandler({ connection: { requestRejection: () => undefined }, store: createDismissalsStore(path) });
  for (const [req, status] of [
    [request('GET'), 200], [request('DELETE'), 405],
    [request('POST', '{}', { 'x-agents-sidebar-request': undefined }), 403],
    [request('POST', '{}', { 'content-type': 'text/plain' }), 415],
    [request('POST', '{'), 400], [request('POST', '{"dismissed":[]}'), 400],
    [request('POST', ' '.repeat(MAX_BODY_BYTES + 1)), 413],
    [request('POST', '{}', { 'content-length': String(MAX_BODY_BYTES + 1) }), 413],
    [request('POST', '{"dismissed":{"a":42}}'), 200],
  ]) {
    const res = response(); await handler(req, res);
    assert.equal(res.statusCode, status);
    assert.equal(res.headers['cache-control'], 'no-store');
  }
  const res = response(); await handler(request('GET'), res);
  assert.deepEqual(res.body, { dismissed: { a: 42 } });
});

test('corrupt persisted state fails closed without overwriting', async (t) => {
  const { path } = await fixture(t);
  await writeFile(path, '{"dismissed":[]}');
  const store = createDismissalsStore(path);
  await assert.rejects(store.merge({ a: 1 }), /Invalid persisted/);
  const res = response();
  await createDismissalsHandler({ connection: { requestRejection: () => undefined }, store })(request('GET'), res);
  assert.equal(res.statusCode, 500);
  assert.equal(await readFile(path, 'utf8'), '{"dismissed":[]}');
});

test('store subscribers observe only completed durable changes and can unsubscribe', async () => {
  let disk = {}, fail = false, writes = 0;
  const writing = deferred(), committed = deferred(), seen = [];
  const store = createDismissalsStore('unused', {
    read: async () => disk,
    write: async (_path, data) => {
      writes++;
      if (fail) throw new Error('disk failure');
      if (writes === 1) { writing.resolve(); await committed.promise; }
      disk = JSON.parse(data).dismissed;
    },
  });
  const unsubscribe = store.subscribe(value => {
    assert.deepEqual(value.dismissed, disk);
    seen.push(value);
  });
  const unsubscribeBroken = store.subscribe(() => { throw new Error('dead subscriber'); });
  const merge = store.merge({ a: 2 });
  await writing.promise;
  assert.deepEqual(seen, []);
  committed.resolve();
  await merge;
  assert.deepEqual(seen, [{ dismissed: { a: 2 } }]);
  await store.merge({ a: 1 });
  await store.merge({ a: 2 });
  await store.merge({});
  assert.equal(writes, 1);
  assert.equal(seen.length, 1);
  fail = true;
  await assert.rejects(store.merge({ b: 3 }), /disk failure/);
  assert.equal(seen.length, 1);
  assert.deepEqual(await store.get(), { dismissed: { a: 2 } });
  fail = false;
  await store.merge({ b: 4 });
  assert.deepEqual(seen[1], { dismissed: { a: 2, b: 4 } });
  unsubscribe(); unsubscribe(); unsubscribeBroken();
  await store.merge({ c: 5 });
  assert.equal(seen.length, 2);
});

test('events authenticate before subscribing or reading, including unsupported methods', async () => {
  for (const status of [401, 403]) {
    for (const method of ['GET', 'POST']) {
      const calls = [], timers = fakeTimers(), res = streamResponse();
      const handler = createDismissalsEventsHandler({
        connection: { requestRejection(req) { calls.push(req.method); return status; } },
        store: { subscribe() { assert.fail('unauthenticated subscription'); }, get() { assert.fail('unauthenticated read'); } }, timers,
      });
      await handler(request(method), res);
      assert.deepEqual(calls, [method]);
      assert.equal(res.statusCode, status);
      assert.deepEqual(res.body, { error: 'Request rejected' });
      assert.equal(res.ended, 1);
      assert.equal(timers.active.size, 0);
      assert.equal(res.eventNames().length, 0);
    }
  }
  const res = streamResponse();
  await createDismissalsEventsHandler({ connection: admitted, store: {
    subscribe() { assert.fail('unsupported method subscription'); }, get() { assert.fail('unsupported method read'); },
  }, timers: fakeTimers() })(request('POST'), res);
  assert.equal(res.statusCode, 405);
  assert.equal(res.headers.allow, 'GET');
});

test('events send a baseline and immediate durable updates, not unchanged or failed writes', async (t) => {
  const { path } = await fixture(t);
  let fail = false;
  const writing = deferred(), committed = deferred();
  const store = createDismissalsStore(path, { write: async (p, data) => {
    writing.resolve(); await committed.promise;
    if (fail) throw new Error('disk failure');
    await writeFile(p, data);
  } });
  const timers = fakeTimers(), res = streamResponse();
  const handler = createDismissalsEventsHandler({ connection: admitted, store, timers });
  t.after(() => handler.dispose());
  await handler(request('GET'), res);
  assert.equal(res.statusCode, 200);
  assert.deepEqual(res.headers, {
    'content-type': 'text/event-stream; charset=utf-8',
    'cache-control': 'no-cache, no-transform', 'x-accel-buffering': 'no',
  });
  assert.equal(res.headersSent, true);
  assert.deepEqual(res.chunks, ['data: {"dismissed":{}}\n\n']);
  const merge = store.merge({ a: 10 });
  await writing.promise;
  assert.equal(res.chunks.length, 1);
  committed.resolve(); await merge;
  assert.deepEqual(snapshots(res), [{ dismissed: {} }, { dismissed: { a: 10 } }]);
  assert.deepEqual(JSON.parse(await readFile(path, 'utf8')), snapshots(res)[1]);
  await store.merge({ a: 10 }); await store.merge({ a: 9 }); await store.merge({});
  fail = true;
  await assert.rejects(store.merge({ b: 20 }), /disk failure/);
  assert.equal(res.chunks.length, 2);
  const [[handle, interval]] = [...timers.active];
  assert.equal(interval.delay, 25000);
  assert.equal(handle.unrefCount, 1);
  timers.tick();
  assert.equal(res.chunks.at(-1), ': keepalive\n\n');
});

test('events subscribe before baseline read and retain a concurrent latest update', async (t) => {
  const baseline = deferred(), calls = [], timers = fakeTimers();
  let listener;
  const handler = createDismissalsEventsHandler({ connection: admitted, timers, store: {
    subscribe(fn) { calls.push('subscribe'); listener = fn; return () => calls.push('unsubscribe'); },
    get() { calls.push('get'); return baseline.promise; },
  } });
  t.after(() => handler.dispose());
  const res = streamResponse(), opening = handler(request('GET'), res);
  assert.deepEqual(calls, ['subscribe', 'get']);
  listener({ dismissed: { a: 1 } }); listener({ dismissed: { a: 2 } });
  assert.deepEqual(res.chunks, []);
  baseline.resolve({ dismissed: {} }); await opening;
  assert.deepEqual(snapshots(res), [{ dismissed: {} }, { dismissed: { a: 2 } }]);
  listener({ dismissed: { a: 3 } });
  assert.deepEqual(snapshots(res).at(-1), { dismissed: { a: 3 } });
});

test('events coalesce bounded backpressure to the latest snapshot and suppress blocked heartbeats', async (t) => {
  const timers = fakeTimers();
  let listener;
  const handler = createDismissalsEventsHandler({ connection: admitted, timers, store: {
    subscribe(fn) { listener = fn; return () => {}; }, get: async () => ({ dismissed: {} }),
  } });
  t.after(() => handler.dispose());
  const res = streamResponse(); res.writable = false;
  await handler(request('GET'), res);
  for (let a = 1; a <= 1000; a++) listener({ dismissed: { a } });
  timers.tick();
  assert.equal(res.chunks.length, 1);
  res.emit('drain');
  assert.deepEqual(snapshots(res), [{ dismissed: {} }, { dismissed: { a: 1000 } }]);
  listener({ dismissed: { a: 1001 } }); listener({ dismissed: { a: 1002 } });
  timers.tick();
  assert.equal(res.chunks.length, 2);
  res.writable = true; res.emit('drain');
  assert.deepEqual(snapshots(res).at(-1), { dismissed: { a: 1002 } });
  res.emit('drain');
  assert.equal(res.chunks.length, 3);
  timers.tick();
  assert.equal(res.chunks.at(-1), ': keepalive\n\n');
  res.writable = false; timers.tick();
  listener({ dismissed: { a: 1003 } }); listener({ dismissed: { a: 1004 } });
  const count = res.chunks.length;
  timers.tick(); assert.equal(res.chunks.length, count);
  res.writable = true; res.emit('drain');
  assert.deepEqual(snapshots(res).at(-1), { dismissed: { a: 1004 } });
});

test('events clean up subscriptions, heartbeats and listeners on close, error and dispose', async () => {
  const timers = fakeTimers(), listeners = new Set();
  let unsubscribed = 0;
  const handler = createDismissalsEventsHandler({ connection: admitted, timers, store: {
    subscribe(fn) { listeners.add(fn); return () => { unsubscribed++; listeners.delete(fn); }; },
    get: async () => ({ dismissed: {} }),
  } });
  const responses = Array.from({ length: 4 }, streamResponse);
  await Promise.all(responses.map(res => handler(request('GET'), res)));
  assert.equal(timers.active.size, 4);
  responses[0].emit('close'); responses[0].emit('close');
  responses[1].emit('error', new Error('disconnected'));
  assert.equal(unsubscribed, 2);
  assert.equal(timers.active.size, 2);
  responses[2].writable = false;
  for (const listener of listeners) listener({ dismissed: { a: 1 } });
  for (const listener of listeners) listener({ dismissed: { a: 2 } });
  handler.dispose(); handler.dispose();
  assert.equal(unsubscribed, 4);
  assert.equal(listeners.size, 0);
  assert.equal(timers.active.size, 0);
  assert.equal(timers.cleared.length, 4);
  assert.deepEqual(responses.map(res => res.ended), [0, 1, 1, 1]);
  for (const res of responses) {
    assert.deepEqual(res.eventNames(), []);
    const count = res.chunks.length;
    res.emit('drain'); timers.tick();
    assert.equal(res.chunks.length, count);
  }
});

test('events close during baseline read and failed reads release subscriptions without starting heartbeats', async () => {
  for (const mode of ['close', 'dispose', 'failure']) {
    const baseline = deferred(), timers = fakeTimers(), warnings = [];
    let unsubscribed = 0;
    const handler = createDismissalsEventsHandler({ connection: admitted, timers, logger: { warn(error) { warnings.push(error); } }, store: {
      subscribe() { return () => { unsubscribed++; }; }, get: () => baseline.promise,
    } });
    const res = streamResponse(), opening = handler(request('GET'), res);
    if (mode === 'close') res.emit('close');
    if (mode === 'dispose') handler.dispose();
    if (mode === 'failure') baseline.reject(new Error('read failure'));
    else baseline.resolve({ dismissed: {} });
    await opening;
    assert.equal(unsubscribed, 1);
    assert.equal(timers.active.size, 0);
    assert.deepEqual(res.eventNames(), []);
    assert.deepEqual(res.chunks, []);
    if (mode === 'failure') {
      assert.equal(res.statusCode, 500);
      assert.deepEqual(res.body, { error: 'Dismissal storage unavailable' });
      assert.equal(warnings.length, 1);
    }
    handler.dispose();
    assert.equal(unsubscribed, 1);
  }
});

test('plugin registers both exact routes and disposes them without restarting carrier', async (t) => {
  const { dir } = await fixture(t);
  let dispose, published;
  const routes = [], removed = [];
  assert.deepEqual(inject, ['webServer', 'connection', 'profileContext', 'clientModules']);
  apply({ profileContext: { dir }, connection: { requestRejection: () => undefined }, clientModules: { rebuilt(id) { published = id; } }, webServer: { register(value) { routes.push(value); return () => { removed.push(value.path); }; } }, effect(fn) { dispose = fn(); } });
  assert.equal(published, '@local/dsh-agents-sidebar');
  assert.deepEqual(routes.map(({ kind, path }) => ({ kind, path })), [
    { kind: 'exact', path: '/api/agents-sidebar/dismissals' },
    { kind: 'exact', path: '/api/agents-sidebar/dismissals/events' },
  ]);
  const res = streamResponse();
  t.after(() => routes[1].handler.dispose());
  await routes[1].handler(request('GET'), res);
  assert.equal(res.ended, 0);
  await dispose();
  assert.deepEqual(removed, ['/api/agents-sidebar/dismissals/events', '/api/agents-sidebar/dismissals']);
  assert.equal(res.ended, 1);
  assert.equal(res.listenerCount('drain'), 0);
});
