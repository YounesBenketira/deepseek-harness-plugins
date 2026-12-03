import { open, mkdir, rename, rm } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { randomUUID } from 'node:crypto';

export const DISMISSALS_PATH = '/api/agents-sidebar/dismissals';
export const DISMISSALS_EVENTS_PATH = DISMISSALS_PATH + '/events';
export const MAX_BODY_BYTES = 1024 * 1024;
export const MAX_ENTRIES = 10000;

class HttpError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

export function validateDismissals(body) {
  if (!body || typeof body !== 'object' || Array.isArray(body) ||
      Object.keys(body).length !== 1 || !Object.hasOwn(body, 'dismissed')) {
    throw new HttpError(400, 'Expected {dismissed: object}');
  }
  const value = body.dismissed;
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new HttpError(400, 'dismissed must be an object');
  }
  const entries = Object.entries(value);
  if (entries.length > MAX_ENTRIES) throw new HttpError(413, 'Too many dismissals');
  const result = Object.create(null);
  for (const [id, timestamp] of entries) {
    if (!id.length || Buffer.byteLength(id) > 256 || /[\x00-\x1f\x7f]/.test(id) ||
        ['__proto__', 'prototype', 'constructor'].includes(id) ||
        !Number.isSafeInteger(timestamp) || timestamp < 0) {
      throw new HttpError(400, 'Invalid dismissal id or timestamp');
    }
    result[id] = timestamp;
  }
  return result;
}

// Same-directory publication, file fsync and POSIX directory fsync match the
// installed JSON storage backend. A failed write never publishes memory state.
export async function writeAtomic(path, data) {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  const temporary = join(dirname(path), `.agents-sidebar-${randomUUID()}.tmp`);
  try {
    const file = await open(temporary, 'wx', 0o600);
    try { await file.writeFile(data, 'utf8'); await file.sync(); }
    finally { await file.close(); }
    await rename(temporary, path);
    if (process.platform !== 'win32') {
      const directory = await open(dirname(path), 'r');
      try { await directory.sync(); } finally { await directory.close(); }
    }
  } finally {
    await rm(temporary, { force: true });
  }
}

async function readDocument(path) {
  let file;
  try { file = await open(path, 'r'); }
  catch (error) { if (error.code === 'ENOENT') return Object.create(null); throw error; }
  try {
    if ((await file.stat()).size > MAX_BODY_BYTES) throw new Error('Dismissals file exceeds size limit');
    try { return validateDismissals(JSON.parse(await file.readFile('utf8'))); }
    catch (error) { throw new Error('Invalid persisted dismissals document', { cause: error }); }
  } finally { await file.close(); }
}

// One queue per plugin lifetime: GET observes completed writes; overlapping
// POSTs cannot lose ids. A rejected operation does not poison the queue.
export function createDismissalsStore(path, { read = readDocument, write = writeAtomic } = {}) {
  let queue = Promise.resolve();
  const listeners = new Set();
  const run = (action) => {
    const result = queue.then(action);
    queue = result.catch(() => {});
    return result;
  };
  return {
    subscribe(listener) { listeners.add(listener); return () => listeners.delete(listener); },
    get: () => run(async () => ({ dismissed: { ...await read(path) } })),
    merge: (incoming) => run(async () => {
      const current = await read(path);
      const merged = Object.assign(Object.create(null), current);
      let changed = false;
      for (const [id, timestamp] of Object.entries(incoming)) {
        if (!Object.hasOwn(merged, id) || timestamp > merged[id]) { merged[id] = timestamp; changed = true; }
      }
      if (Object.keys(merged).length > MAX_ENTRIES) throw new HttpError(413, 'Dismissal capacity reached');
      if (changed) {
        const data = JSON.stringify({ dismissed: merged }) + '\n';
        if (Buffer.byteLength(data) > MAX_BODY_BYTES) throw new HttpError(413, 'Dismissal capacity reached');
        await write(path, data);
        // Publish only durable changes, never before a failed/partial write.
        for (const listener of listeners) {
          try { listener({ dismissed: { ...merged } }); } catch { /* A dead subscriber cannot fail a committed write. */ }
        }
      }
      return { dismissed: { ...merged } };
    }),
    flush: () => queue,
  };
}

async function readBody(req) {
  const length = req.headers['content-length'];
  if (length !== undefined && (!/^\d+$/.test(length) || Number(length) > MAX_BODY_BYTES)) {
    throw new HttpError(413, 'Request body too large');
  }
  let bytes = 0;
  const chunks = [];
  for await (const chunk of req) {
    bytes += Buffer.byteLength(chunk);
    if (bytes > MAX_BODY_BYTES) throw new HttpError(413, 'Request body too large');
    chunks.push(Buffer.from(chunk));
  }
  try { return JSON.parse(Buffer.concat(chunks).toString('utf8')); }
  catch { throw new HttpError(400, 'Invalid JSON'); }
}

function send(res, status, value) {
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('cache-control', 'no-store');
  res.end(JSON.stringify(value));
}

// One authenticated server-sent stream per mounted sidebar. Reconnects receive a
// complete snapshot; monotonic tombstones make replay/delivery races harmless.
export function createDismissalsEventsHandler({ connection, store, logger, timers = globalThis, unavailable = 'Dismissal storage unavailable' }) {
  const clients = new Set();
  const handler = async (req, res) => {
    const rejection = connection.requestRejection(req);
    if (rejection !== undefined) { send(res, rejection, { error: 'Request rejected' }); return; }
    if (req.method !== 'GET') { res.setHeader('allow', 'GET'); send(res, 405, { error: 'Method not allowed' }); return; }
    let closed = false, heartbeat, unsubscribe, blocked = false, pending;
    function cleanup() {
      if (closed) return;
      closed = true; timers.clearInterval(heartbeat); unsubscribe?.(); clients.delete(close);
      pending = undefined;
      res.off('close', cleanup); res.off('error', close); res.off('drain', drain);
    }
    function close() { cleanup(); res.end(); }
    function publish(value) {
      if (closed) return;
      // Coalesce to one pending snapshot under backpressure; never buffer an
      // unbounded sequence of writes for a slow browser.
      if (blocked) { pending = value; return; }
      blocked = !res.write('data: ' + JSON.stringify(value) + '\n\n');
    }
    function drain() { blocked = false; const value = pending; pending = undefined; if (value) publish(value); }
    res.on('close', cleanup); res.on('error', close); res.on('drain', drain); clients.add(close);
    try {
      res.statusCode = 200;
      res.setHeader('content-type', 'text/event-stream; charset=utf-8');
      res.setHeader('cache-control', 'no-cache, no-transform');
      res.setHeader('x-accel-buffering', 'no');
      // Subscribe before snapshotting so a concurrent write cannot be missed.
      // Queue any writes until headers/the baseline have been established.
      let ready = false, latest;
      unsubscribe = store.subscribe(value => { if (ready) publish(value); else latest = value; });
      const baseline = await store.get();
      if (closed) return;
      res.flushHeaders?.();
      publish(baseline); if (latest) publish(latest); ready = true;
      if (!closed) heartbeat = timers.setInterval(() => {
        if (!blocked) blocked = !res.write(': keepalive\n\n');
      }, 25000);
      heartbeat?.unref?.();
    } catch (error) {
      logger?.warn(error);
      if (!res.headersSent && !closed) { cleanup(); send(res, 500, { error: unavailable }); }
      else close();
    }
  };
  handler.dispose = () => { for (const close of [...clients]) close(); };
  return handler;
}

export function createDismissalsHandler({ connection, store, logger, validate = validateDismissals, unavailable = 'Dismissal storage unavailable' }) {
  return async (req, res) => {
    // Never substitute a token or a permissive local-only check: this is the
    // installed host's common Host/Origin + authenticated cookie admission.
    const rejection = connection.requestRejection(req);
    if (rejection !== undefined) { send(res, rejection, { error: 'Request rejected' }); return; }
    try {
      if (req.method === 'GET') { send(res, 200, await store.get()); return; }
      if (req.method !== 'POST') {
        res.setHeader('allow', 'GET, POST');
        send(res, 405, { error: 'Method not allowed' }); return;
      }
      if (req.headers['x-agents-sidebar-request'] !== '1') throw new HttpError(403, 'Missing request header');
      if (String(req.headers['content-type']).split(';', 1)[0].trim().toLowerCase() !== 'application/json') {
        throw new HttpError(415, 'Content-Type must be application/json');
      }
      const incoming = validate(await readBody(req));
      send(res, 200, await store.merge(incoming));
    } catch (error) {
      // Stored-file validation errors are server errors, not client errors.
      const status = error.status ?? 500;
      if (status === 500) logger?.warn(error);
      send(res, status, { error: status === 500 ? unavailable : error.message });
    }
  };
}
