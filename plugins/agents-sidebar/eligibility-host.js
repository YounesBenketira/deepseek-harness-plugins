import { readFile } from 'node:fs/promises';
import { randomUUID } from 'node:crypto';
import { validateDismissals, writeAtomic } from './dismissals-host.js';

export const ELIGIBILITY_PATH = '/api/agents-sidebar/eligibility';
const TTL = 30 * 60 * 1000;
const keys = ['sessionListMetadata', 'subagentCatalog'];
const time = n => Number.isSafeInteger(n) && n >= 0;

export function validateEnrollment(body) {
  if (!body || Object.keys(body).length !== 1 || !Object.hasOwn(body, 'enrolled')) throw Object.assign(new Error('Expected enrollment map'), { status: 400 });
  return validateDismissals({ dismissed: body.enrolled });
}

export function createEligibilityIndex(ctx, path, dismissals) {
  const listeners = new Set(), nodes = new Map(), enrolled = new Map(), lifecycle = new Map(), children = new Map();
  const correlation = randomUUID();
  let since = Date.now(), revision = since, current, expiry, stopped = false, dirty = false, dismissed = {}, queue = Promise.resolve();
  const report = (event, detail = '') => ctx.logger?.info?.(`agents_sidebar.eligibility.${event} correlation=${correlation} ${detail}`);
  const warn = (event, error) => ctx.logger?.warn?.(`agents_sidebar.eligibility.${event} correlation=${correlation} type=${error?.name || 'Error'}`);
  const run = fn => { const next = queue.then(fn); queue = next.catch(error => warn('operation_failed', error)); return next; };
  function node(id) {
    if (!nodes.has(id)) nodes.set(id, { id, created: 0, prompt: 0 });
    return nodes.get(id);
  }
  function link(n, parent) {
    if (!parent || n.parent === parent) return;
    children.get(n.parent)?.delete(n.id); n.parent = parent;
    if (!children.has(parent)) children.set(parent, new Set());
    children.get(parent).add(n.id);
  }
  function header(h) {
    const n = node(h.id); n.created = h.createdAt; n.local = true;
    if (h.origin === 'subagent') link(n, h.parentSession);
    return n;
  }
  function catalog(id, parent, created, mode) {
    const n = node(id); n.created ||= created; n.external = mode === 'external'; link(n, parent);
  }
  function enroll(id, at) {
    if (at > (enrolled.get(id) || 0)) { enrolled.set(id, at); dirty = true; }
  }
  async function persist() {
    if (!dirty) return;
    await writeAtomic(path, JSON.stringify({ version: 1, since, enrolled: Object.fromEntries(enrolled), lifecycle: Object.fromEntries(lifecycle) }) + '\n'); dirty = false;
  }
  function publish() {
    clearTimeout(expiry);
    if (stopped) return;
    missing.clear();
    const ids = [], now = Date.now(); let next = Infinity;
    function visit(n, root, ancestors) {
      if (ancestors.has(n.id)) return false;
      const life = lifecycle.get(n.id);
      const latest = Math.max(n.prompt, root ? enrolled.get(n.id) : Math.max(n.created, life?.start || 0));
      if (Object.hasOwn(dismissed, n.id) && latest <= dismissed[n.id]) return false;
      if (!root) admitBackfill(n);
      ancestors.add(n.id);
      let branch = false;
      if (!n.external) for (const child of children.get(n.id) || []) if (visit(nodes.get(child), false, ancestors)) branch = true;
      ancestors.delete(n.id);
      const deadline = (life?.finish || 0) + TTL;
      if (!root && !branch && !n.external && (!n.known || (life?.finish && life.finish >= latest && now >= deadline))) return false;
      if (!root && life?.finish && life.finish >= latest && deadline > now) next = Math.min(next, deadline);
      ids.push(n.id); return true;
    }
    for (const [id] of enrolled) { const n = nodes.get(id); if (n?.local && !n.parent && !n.blank) visit(n, true, new Set()); }
    scheduleBackfill();
    ids.sort();
    if (!current || ids.length !== current.eligibleIds.length || ids.some((id, i) => id !== current.eligibleIds[i])) {
      current = { revision: ++revision, eligibleIds: ids };
      for (const listener of listeners) { try { listener(current); } catch (error) { warn('subscriber_failed', error); } }
      report('published', `revision=${revision} count=${ids.length}`);
    }
    if (Number.isFinite(next)) { expiry = setTimeout(() => run(async () => { await persist(); publish(); }), Math.max(1, next - now)); expiry.unref?.(); }
  }
  const missing = new Set(), controller = new AbortController();
  let worker;
  function admitBackfill(n) {
    if (!n.local || n.external || n.known || n.unsupported || n.attempted) return;
    missing.add(n);
  }
  function scheduleBackfill() {
    if (worker || !missing.size || stopped) return;
    worker = setImmediate(async () => {
      try {
        for (const n of missing) {
          missing.delete(n);
          if (stopped || n.known || n.attempted) continue;
          n.attempted = true;
          try {
            const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(10000)]);
            const lease = await ctx.sessionQuery.observeSession(n.id, { projectionMode: 'none', signal });
            let fact;
            try {
              const events = lease.events, own = lease.inheritedEventCount;
              const latest = type => events.findLast(e => e.seq >= own && e.type === type)?.time || 0;
              const start = latest('turn/start'), end = latest('turn/end');
              fact = { created: n.created, start, finish: end >= start ? end : 0, seq: lease.cursor };
            } finally { lease[Symbol.dispose](); }
            if (!stopped) await run(async () => {
              if (stopped || n.known) return;
              lifecycle.set(n.id, fact); dirty = true; n.known = true; await persist(); publish();
            });
          } catch (error) { if (!stopped) warn('legacy_lifecycle_unavailable', error); }
        }
      } finally { worker = undefined; }
    });
  }
  const ready = run(async () => {
    let first = false;
    try {
      const doc = JSON.parse(await readFile(path, 'utf8'));
      if (doc.version !== 1 || !time(doc.since)) throw new Error('Invalid sidebar eligibility state');
      since = doc.since;
      for (const [id, at] of Object.entries(doc.enrolled)) if (time(at)) enrolled.set(id, at);
      for (const [id, l] of Object.entries(doc.lifecycle)) if (l && time(l.created) && time(l.start) && time(l.finish) && Number.isInteger(l.seq)) lifecycle.set(id, l);
    } catch (error) { if (error.code !== 'ENOENT') throw error; first = true; dirty = true; }
    dismissed = (await dismissals.get()).dismissed;
    const records = await ctx.sessionQuery.listSessions();
    for (const { header: h, formatStatus } of records) {
      const n = header(h), live = ctx.sessions.get(h.id);
      const snapshot = live ? ctx.sessionProjections.snapshot(live, keys) : ctx.sessionProjectionCache.cachedSnapshot(h, keys);
      const values = snapshot?.values, meta = values?.sessionListMetadata;
      n.unsupported = !live && formatStatus === 'migration-required'; n.prompt = meta?.lastPromptAt || 0; n.blank = meta?.blank;
      for (const c of values?.subagentCatalog || []) catalog(c.id, n.id, c.createdAt, c.mode);
      const life = lifecycle.get(n.id);
      if (life && life.created === n.created && snapshot && life.seq >= snapshot.asOfSeq) n.known = true;
      if (!n.parent && !n.blank && (n.prompt > since || first && ctx.agents.get(h.id)?.status === 'running')) enroll(n.id, n.prompt || since);
    }
    await persist(); publish(); report('initialized', `records=${records.length}`);
  });
  function onEvent(session, event) {
    const { type, seq, time: at, data } = event;
    if (seq < session.inheritedEventCount || !(type === 'user/message' && data.source?.kind === 'user' || type === 'subagent/catalog' || session.header.origin === 'subagent' && (type === 'turn/start' || type === 'turn/end'))) return;
    const h = session.header;
    const child = type === 'subagent/catalog' ? { id: data.childId, created: data.childCreatedAt, mode: data.mode } : null;
    void run(async () => {
      await ready;
      const n = header(h);
      if (child) catalog(child.id, n.id, child.created, child.mode);
      else if (type === 'user/message') { n.prompt = Math.max(n.prompt, at); n.blank = false; if (!n.parent) enroll(n.id, at); }
      else {
        const old = lifecycle.get(n.id);
        if (!old || old.created !== n.created || seq > old.seq) {
          lifecycle.set(n.id, { created: n.created, start: type === 'turn/start' ? at : old?.start || 0, finish: type === 'turn/end' ? at : 0, seq }); dirty = true;
        }
        n.known = true;
      }
      await persist(); publish();
    });
  }
  const unsubscribe = dismissals.subscribe(value => { dismissed = value.dismissed; if (current) publish(); });
  return {
    onEvent,
    subscribe(fn) { listeners.add(fn); return () => listeners.delete(fn); },
    get: async () => { await ready; return current; },
    merge: entries => run(async () => {
      await ready;
      for (const [id, at] of Object.entries(entries)) { const n = nodes.get(id); if (n?.local && !n.parent && !n.blank) enroll(id, Math.min(at, Date.now())); }
      await persist(); publish(); return current;
    }),
    async dispose() { stopped = true; controller.abort(); missing.clear(); clearTimeout(expiry); unsubscribe(); listeners.clear(); await queue; await persist(); }
  };
}
