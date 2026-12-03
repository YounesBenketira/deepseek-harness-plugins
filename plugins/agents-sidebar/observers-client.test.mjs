import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { runInNewContext } from 'node:vm';
const source = readFileSync(new URL('section.cjsfrag', import.meta.url), 'utf8').replace('return AgentsSection;', 'return watchAgents;');
const flush = () => new Promise(resolve => setImmediate(resolve));
const enrollment = 'dsh.agents.prompted.v1', dismissals = 'dsh.agents.dismissed.v1';
const TTL = 6 * 60 * 60 * 1000;
const reply = dismissed => ({ok:true, json:async () => ({dismissed})});
const page = (...records) => ({ok:true, value:{records}});
const record = (type, time, data) => ({type:'event', event:{type, time, seq:time, data}});
const prompt = (text, time = 10) => record('user/message', time, {source:{kind:'user'}, content:text});
function deferred() { let resolve, reject; const promise = new Promise((r, j) => { resolve = r; reject = j; }); return {promise, resolve, reject}; }
function events() {
  const listeners = new Map();
  return {
    addEventListener(type, fn) { if (!listeners.has(type)) listeners.set(type, new Set()); listeners.get(type).add(fn); },
    removeEventListener(type, fn) { listeners.get(type)?.delete(fn); },
    emit(type, ...args) { for (const fn of [...(listeners.get(type) || [])]) fn(...args); },
    get size() { return [...listeners.values()].reduce((sum, s) => sum + s.size, 0); },
  };
}
function store(snapshot) {
  const listeners = new Set(); let reads = 0;
  return { getSnapshot: () => { reads++; return snapshot; },
    subscribe(fn) { listeners.add(fn); return () => listeners.delete(fn); },
    emit() { for (const fn of [...listeners]) fn(); }, get size() { return listeners.size; }, get reads() { return reads; } };
}
function fixture(count, options = {}) {
  const ids = Array.from({length:count}, (_, i) => 'agent-' + i);
  const summary = (id, extra = {}) => ({id, title:id, formatStatus:'current', updatedAt:2, running:!!options.live, ...extra});
  const list = {phase:'ready', ids, byId:Object.fromEntries(ids.map(id => [id, summary(id)])), projectionsBySession:{}};
  const local = new Map([[enrollment, JSON.stringify({version:1, since:1, seeded:true, entries:Object.fromEntries(ids.map(id => [id, 2]))})]]);
  const status = new Map(), clock = {now:1000}, timers = new Map(), activity = events(); let next = 0;
  options.init?.({list, local, status, clock});
  const lists = store(list), statuses = store(status), generation = store(1);
  const calls = {follow:[], page:[], projection:[], http:[], stream:[], observers:[]}, views = [], warnings = [];
  const attrs = new Map(), column = {getAttribute: key => attrs.get(key) ?? null};
  function drawer(value) {
    attrs.clear();
    if (value !== 'desktop') attrs.set('data-shortcut-modal', 'sidebar');
    if (value === 'open') attrs.set('aria-modal', 'true');
    for (const obs of calls.observers) if (!obs.closed) obs.fn();
  }
  drawer(options.drawer || 'desktop');
  class Observer {
    constructor(fn) { this.fn = fn; calls.observers.push(this); }
    observe(element, options) { this.element = element; this.options = options; }
    disconnect() { this.closed = true; }
  }
  class Stream {
    constructor() { calls.stream.push(this); }
    close() { this.closed = true; }
    push(dismissed) { this.onmessage({data:JSON.stringify({dismissed})}); }
  }
  const document = Object.assign(events(), {hidden:!!options.hidden});
  const window = Object.assign(events(), {
    MutationObserver:Observer, EventSource:options.poll ? undefined : Stream,
    fetch: async (_, request) => { calls.http.push(request); return options.http ? options.http(request, calls.http.length) : reply({}); },
    localStorage:{getItem:key => local.get(key) ?? null, setItem:(key, value) => local.set(key, value)},
    setTimeout:(fn, delay) => { timers.set(++next, {fn, delay}); return next; }, clearTimeout:id => timers.delete(id),
  });
  const watch = runInNewContext(source, {require:() => ({}), AbortController, window, document, Date:{now:() => clock.now}, console:{warn:(...args) => warnings.push(args)}});
  const sessions = {list:lists, refreshProjections(id) { calls.projection.push(id); return options.refreshProjections?.(id); }};
  const remote = { $on(type, fn) { activity.addEventListener(type, fn); return () => activity.removeEventListener(type, fn); }, session:{
    async events(request, signal) {
      const job = {id:request.address.sessionId ?? request.address.childSessionId, request, signal}; calls.page.push(job);
      return options.events ? options.events(job, calls.page.length) : page();
    },
    async *follow(request, signal) {
      const job = {id:request.address.sessionId ?? request.address.childSessionId, request, signal}; calls.follow.push(job);
      if (options.follow) { yield* options.follow(job, calls.follow.length); return; }
      yield {type:'snapshot', records:[prompt('Follow ' + calls.follow.length)]};
      if (!signal.aborted) await new Promise(resolve => signal.addEventListener('abort', resolve, {once:true}));
    },
  }};
  const services = {sessions, uiSession:{sessionStatus:statuses}, connection:{generation}};
  const watcher = watch({remote, get:name => services[name]}, value => views.push(value), column);
  const tick = async (delay = 100) => {
    for (const [id, timer] of timers) if (timer.delay === delay) { timers.delete(id); timer.fn(); await flush(); return true; }
    await flush(); return false;
  };
  return {list, local, status, clock, lists, statuses, generation, activity, calls, views, warnings, timers, window, document, column, drawer, watcher,
    add(id, extra) { list.ids.push(id); list.byId[id] = summary(id, extra); },
    hidden(value) { document.hidden = value; document.emit('visibilitychange'); },
    changed: () => lists.emit(), get follows() { return calls.follow.length; }, sync:tick,
    async settle() { await flush(); for (let i = 0; i < 25; i++) if (!await tick()) return; throw Error('sidebar sync did not settle'); },
    get rows() { return views.at(-1)?.rows; },
    checkCleanup() {
      watcher.cleanup(); watcher.cleanup();
      assert.equal(lists.size + statuses.size + generation.size + activity.size + document.size + window.size + timers.size, 0);
      assert.ok(calls.stream.every(s => s.closed)); assert.ok(calls.observers.every(o => o.closed));
    },
  };
}

test('cold catalogs bound concurrent projection HTTP requests to three', async () => {
  let active = 0, maximum = 0, total = 0; const releases = [];
  const state = fixture(12, { refreshProjections: () => {
    active++; total++; maximum = Math.max(maximum, active);
    return new Promise(resolve => releases.push(() => { active--; resolve(); }));
  } });
  await flush(); assert.equal(total, 3); assert.equal(maximum, 3);
  for (let round = 0; round < 4; round++) {
    for (const release of releases.splice(0)) release();
    await flush(); await state.sync();
  }
  assert.equal(total, 12); assert.equal(active, 0); assert.equal(maximum, 3);
  state.watcher.cleanup();
});

test('live follow remains stable as session updatedAt changes', async () => {
  const state = fixture(1, { live: true });
  await flush(); assert.equal(state.follows, 1);
  for (let update = 3; update < 7; update++) {
    state.list.byId['agent-0'].updatedAt = update; state.changed(); await state.sync();
  }
  assert.equal(state.follows, 1);
  state.list.byId['agent-0'].running = false; state.changed(); await state.sync();
  assert.equal(state.follows, 1); // Stopping switches to a finite tail, not another live follow.
  state.watcher.cleanup(); await flush();
});

test('seeded hidden startup does no display reads, passive HTTP, publishing or polling; wake uses current facts', async () => {
  const s = fixture(1, {live:true, hidden:true});
  s.add('event-only', {running:false}); s.activity.emit('api-session/activity', 'event-only', 100);
  s.add('metadata-only', {running:false, projectionValues:{sessionListMetadata:{lastPromptAt:90}}});
  s.add('just-opened', {running:false});
  s.changed(); s.statuses.emit(); s.generation.emit(); s.window.emit('focus'); s.window.emit('online');
  await s.settle();
  assert.equal(s.lists.reads + s.statuses.reads + s.lists.size + s.statuses.size, 0);
  assert.equal(s.views.length + s.calls.follow.length + s.calls.page.length + s.calls.projection.length + s.calls.http.length + s.calls.stream.length + s.timers.size, 0);
  s.hidden(false); s.calls.stream[0].onopen(); await s.settle();
  assert.deepEqual(Array.from(s.rows, row => row.id), ['agent-0','event-only','metadata-only']);
  assert.deepEqual(s.calls.follow.map(j => [j.id, j.request.activate]), [['agent-0', false]]);
  assert.deepEqual(s.calls.page.map(j => j.id), ['event-only','metadata-only']);
  assert.equal(s.calls.http.length, 1); assert.equal(s.lists.size, 1); assert.equal(s.statuses.size, 1);
  const updates = s.views.length;
  s.hidden(false); s.changed(); await s.settle();
  assert.equal(s.views.length, updates); assert.equal(s.follows, 1); assert.equal(s.calls.stream.length, 1);
  s.checkCleanup(); assert.equal(s.calls.follow[0].signal.aborted, true);
});

test('first install asleep seeds already-running roots once, not merely opened chats', async () => {
  const s = fixture(2, {hidden:true, init({list, local}) { local.delete(enrollment); list.phase='pending'; }});
  assert.equal(JSON.parse(s.local.get(enrollment)).since, s.clock.now); assert.equal(s.lists.size, 1);
  s.status.set('agent-1', {running:true}); s.statuses.emit();
  s.list.phase='ready'; s.changed();
  const saved = JSON.parse(s.local.get(enrollment));
  assert.equal(saved.seeded, true); assert.deepEqual(Object.keys(saved.entries), ['agent-1']);
  assert.equal(s.lists.size + s.statuses.size + s.calls.page.length + s.follows + s.views.length + s.calls.http.length, 0);
  s.status.clear(); s.hidden(false); await s.settle();
  assert.deepEqual(Array.from(s.rows, row => row.id), ['agent-1']); assert.equal(s.rows[0].state, 'idle');
  s.checkCleanup();
});

test('suspend aborts live and tail reads; reconnect while asleep starts nothing; stale replies cannot replace wake snapshots', async () => {
  const latePage = deferred(), lateFrame = deferred();
  const s = fixture(2, {init({list}) { list.byId['agent-0'].running=true; },
    events: (job, n) => n === 1 ? latePage.promise : page(prompt('Current ' + job.id)),
    async *follow({signal}, n) {
      yield {type:'snapshot', records:[prompt(n === 1 ? 'First run' : 'New running agent')]};
      if (n === 1) yield await lateFrame.promise; // simulate transport delivering an already-buffered frame after abort
      else if (!signal.aborted) await new Promise(r => signal.addEventListener('abort', r, {once:true}));
    },
  });
  await s.settle(); assert.equal(s.rows[0].title, 'First run');
  const oldStream = s.calls.stream[0], pageSignal = s.calls.page[0].signal, liveSignal = s.calls.follow[0].signal;
  s.hidden(true); s.hidden(true); s.generation.emit(); s.window.emit('online'); s.window.emit('focus');
  s.status.set('agent-0', {running:false}); s.add('new', {running:true}); s.activity.emit('api-session/activity', 'new', 300);
  s.changed(); s.statuses.emit(); oldStream.push({'agent-0':3000}); await s.settle();
  assert.ok(pageSignal.aborted && liveSignal.aborted && oldStream.closed); assert.equal(s.views.at(-1), null);
  assert.equal(s.lists.size + s.statuses.size + s.timers.size, 0); assert.equal(s.calls.http.length, 1);
  assert.equal(s.calls.page.length, 1); assert.equal(s.follows, 1);
  s.hidden(false); await s.settle();
  assert.deepEqual(Array.from(s.rows, row => [row.id,row.title]), [['agent-0','Current agent-0'],['agent-1','Current agent-1'],['new','New running agent']]);
  const updates = s.views.length;
  lateFrame.resolve(prompt('Obsolete frame')); latePage.resolve(page(prompt('Obsolete page'))); await s.settle();
  assert.equal(s.views.length, updates); assert.equal(s.calls.page.length, 3); assert.equal(s.follows, 2);
  s.checkCleanup(); assert.equal(s.calls.follow.at(-1).signal.aborted, true);
  s.hidden(false); s.window.emit('online'); s.generation.emit(); s.activity.emit('api-session/activity', 'after-cleanup', 500); await s.settle();
  assert.equal(s.views.length, updates); assert.equal(JSON.parse(s.local.get(enrollment)).entries['after-cleanup'], undefined);
});

test('closed wide drawer sleeps even on visible startup; only an open drawer AND visible document resume', async () => {
  const s = fixture(1, {live:true, drawer:'closed'});
  await s.settle(); assert.equal(s.follows + s.calls.http.length + s.views.length, 0);
  assert.equal(s.calls.observers.length, 1); assert.equal(s.calls.observers[0].element, s.column);
  s.drawer('open'); await s.settle(); assert.equal(s.follows, 1);
  s.drawer('closed'); assert.equal(s.calls.follow[0].signal.aborted, true); assert.equal(s.views.at(-1), null);
  s.hidden(true); s.drawer('open'); s.drawer('closed'); s.hidden(false); await s.settle(); assert.equal(s.follows, 1);
  s.drawer('desktop'); s.drawer('open'); await s.settle(); assert.equal(s.follows, 2); assert.equal(s.calls.stream.length, 2);
  s.checkCleanup(); s.drawer('open'); await s.settle(); assert.equal(s.follows, 2);
});

test('hiding cancels a passive GET, not unsaved dismissal writes; offline retry, remote catchup and re-prompt still work', async () => {
  const oldGet = deferred(); let posts = 0;
  const s = fixture(2, {poll:true, http(request, n) {
    if (n === 1) return oldGet.promise;
    if (request.method === 'POST') {
      posts++; if (posts === 1) throw Error('offline');
      assert.equal(JSON.parse(request.body).dismissed['agent-0'], 1000);
      return reply({'agent-0':1000});
    }
    return reply({'agent-0':900, 'agent-1':1100});
  }});
  await s.settle(); s.watcher.dismiss('agent-0'); s.hidden(true); await s.settle();
  assert.equal(JSON.parse(s.local.get(dismissals))['agent-0'], 1000);
  assert.equal(s.calls.http[0].signal.aborted, true); assert.deepEqual(s.calls.http.map(r => r.method), ['GET','POST']);
  oldGet.resolve(reply({obsolete:9000})); await flush();
  assert.equal(await s.sync(5000), true); assert.equal(posts, 2);
  assert.equal(s.timers.size, 0); assert.equal(JSON.parse(s.local.get(dismissals)).obsolete, undefined);
  s.hidden(false); await s.settle();
  assert.equal(s.rows.length, 0); assert.equal(s.calls.http.at(-1).method, 'GET');
  s.activity.emit('api-session/activity','agent-0',1500); await s.settle();
  assert.deepEqual(Array.from(s.rows, r => r.id), ['agent-0']);
  assert.deepEqual(JSON.parse(s.local.get(dismissals)), {'agent-0':1000,'agent-1':1100});
  s.checkCleanup();
});

test('suspension skips queued projections; started shared probes retain their three slots across hidden reconnect', async () => {
  const pending = []; let inFlight = 0, maximum = 0;
  const s = fixture(8, {refreshProjections() {
    const task = deferred(); pending.push(task); maximum = Math.max(maximum, ++inFlight);
    return task.promise.finally(() => inFlight--);
  }});
  s.hidden(true); await s.settle(); assert.equal(s.calls.projection.length, 0);
  s.hidden(false); await s.settle(); assert.equal(s.calls.projection.length, 3);
  s.hidden(true); s.generation.emit(); s.hidden(false); await s.settle();
  assert.equal(s.calls.projection.length, 3);
  for (const task of pending.splice(0)) task.reject(Error('old connection'));
  while (true) {
    await s.settle(); if (!pending.length) break;
    for (const task of pending.splice(0)) task.resolve();
  }
  assert.equal(inFlight, 0); assert.equal(maximum, 3);
  assert.deepEqual(s.calls.projection.slice(3), s.list.ids); assert.ok(s.rows.every(r => !r.catalogIssue));
  s.checkCleanup();
});

test('closed disclosure drops descendant payloads, follows and tails but keeps counts, aggregate activity and expansion state', async () => {
  const late = deferred();
  const s = fixture(3, {init({list}) {
    Object.assign(list.byId['agent-1'], {origin:'subagent', parentId:'agent-0', running:true});
    Object.assign(list.byId['agent-2'], {origin:'subagent', parentId:'agent-1'});
  }, events:job => job.id === 'agent-2' ? late.promise : page()});
  await s.settle(); assert.equal(s.rows[0].children[0].children.length, 1);
  const childFollow = s.calls.follow[0], grandchildPage = s.calls.page.find(j => j.id === 'agent-2');
  s.watcher.toggle('agent-0'); assert.equal(s.rows[0].children.length, 0); assert.equal(s.rows[0].childCount, 1);
  assert.ok(childFollow.signal.aborted && grandchildPage.signal.aborted);
  s.add('another', {origin:'subagent', parentId:'agent-0', running:true}); s.changed(); await s.settle();
  assert.equal(s.rows[0].childCount, 2); assert.equal(s.rows[0].activity, 'Waiting for 2 subagents');
  assert.equal(s.follows, 1); assert.equal(s.calls.page.length, 2); assert.ok(!s.calls.projection.includes('another'));
  s.hidden(true); late.resolve(page(prompt('late'))); s.hidden(false); await s.settle();
  assert.equal(s.rows[0].collapsed, true); assert.equal(s.rows[0].children.length, 0); assert.equal(s.follows, 1);
  s.watcher.toggle('agent-0'); await s.settle();
  assert.deepEqual(Array.from(s.rows[0].children, c => c.id), ['agent-1','another']);
  assert.equal(s.calls.page.length, 3); assert.equal(s.follows, 3); assert.ok(s.calls.projection.includes('another'));
  s.checkCleanup();
});

test('resume honors expired child TTL without re-reading; a complete newer prompt while hidden restores the dismissed child', async () => {
  let began = 20;
  const s = fixture(2, {init({list}) { Object.assign(list.byId['agent-1'], {origin:'subagent', parentId:'agent-0'}); },
    events: j => j.id === 'agent-1' ? page(record('turn/start', began, {}), record('turn/end', began + 10, {reason:{kind:'completed'}})) : page(),
  });
  await s.settle(); assert.equal(s.rows[0].children[0].finishedAt, 30);
  assert.ok([...s.timers.values()].some(t => t.delay === 30 + TTL - s.clock.now));
  s.hidden(true); s.clock.now += TTL; s.hidden(false); await s.settle();
  assert.equal(s.rows[0].childCount, 0); assert.equal(s.calls.page.length, 2);
  // This tombstone could arrive from another device, even while the old child is expired.
  s.calls.stream.at(-1).push({'agent-1':s.clock.now}); s.hidden(true); began = ++s.clock.now;
  s.list.projectionsBySession['agent-1'] = {values:{sessionListMetadata:{lastPromptAt:began}}};
  s.hidden(false); await s.settle(); assert.equal(s.rows[0].childCount, 1);
  assert.equal(s.rows[0].children[0].finishedAt, began + 10); assert.equal(s.calls.page.length, 3);
  s.checkCleanup();
});

test('partial snapshots preserve unchanged tail/probe caches; removing a root from the ready catalog releases them', async () => {
  const s = fixture(1, {events:(_, n) => page(prompt('Page ' + n))});
  await s.settle(); assert.equal(s.rows[0].title, 'Page 1');
  s.list.phase='pending'; s.list.ids=[]; s.changed(); await s.settle();
  s.list.phase='ready'; s.list.ids=['agent-0']; s.changed(); await s.settle();
  assert.equal(s.rows[0].title, 'Page 1'); assert.equal(s.calls.page.length, 1);
  s.list.ids=[]; s.changed(); await s.settle(); s.list.ids=['agent-0']; s.changed(); await s.settle();
  assert.equal(s.rows[0].title, 'Page 2'); assert.equal(s.calls.projection.length, 2);
  s.checkCleanup();
});

test('an internal turn with no prompt while asleep rechecks a changed filtered child without flashing it or launching a hidden follow', async () => {
  const fresh = deferred(), turn = start => page(record('turn/start', start, {}), record('turn/end', start + 10, {reason:{kind:'completed'}}));
  let childPages = 0;
  const s = fixture(2, {init({list}) { Object.assign(list.byId['agent-1'], {origin:'subagent', parentId:'agent-0'}); },
    events: j => j.id !== 'agent-1' ? page() : ++childPages < 3 ? turn(50) : fresh.promise,
  });
  await s.settle(); s.watcher.dismiss('agent-1'); await s.settle(); assert.equal(s.rows[0].childCount, 0);
  s.hidden(true); s.list.byId['agent-1'].updatedAt++; s.hidden(false); await s.settle();
  assert.equal(s.rows[0].childCount, 0); assert.equal(childPages, 2); // a mere summary change did not un-dismiss it
  s.hidden(true); s.list.projectionsBySession['agent-1'] = {values:{subagentTiming:{settledMs:40}}};
  s.hidden(false); await s.settle(); assert.equal(s.rows[0].childCount, 0); assert.equal(childPages, 3); assert.equal(s.follows, 0);
  fresh.resolve(turn(1500)); await s.settle(); assert.equal(s.rows[0].children[0].startedAt, 1500);
  assert.equal(childPages, 3); assert.equal(JSON.parse(s.local.get(dismissals))['agent-1'], 1000);
  s.checkCleanup();
});

test('legacy/local tombstones still upload once when starting hidden; a write already in flight survives hide', async () => {
  const first = deferred(), second = deferred();
  const s = fixture(1, {hidden:true, init({local}) { local.set(dismissals, JSON.stringify({legacy:400})); },
    http: (r, n) => n === 1 ? first.promise : r.method === 'POST' ? second.promise : reply({}),
  });
  assert.equal(s.calls.stream.length + s.calls.page.length + s.views.length, 0);
  assert.equal(s.calls.http[0].method, 'POST'); first.resolve(reply({remote:500})); await s.settle(); assert.equal(s.timers.size, 0);
  s.hidden(false); await s.settle(); s.watcher.dismiss('agent-0');
  const post = s.calls.http.at(-1); assert.equal(post.method, 'POST');
  s.hidden(true); assert.equal(post.signal.aborted, false); second.resolve(reply({other:600})); await s.settle();
  assert.deepEqual(JSON.parse(s.local.get(dismissals)), {legacy:400, remote:500, 'agent-0':1000, other:600});
  assert.equal(s.timers.size, 0); assert.equal(s.calls.http.length, 3); s.checkCleanup();
});
