import { join, isAbsolute } from 'node:path';
import { createDismissalsStore, createDismissalsHandler, createDismissalsEventsHandler, DISMISSALS_PATH, DISMISSALS_EVENTS_PATH } from './dismissals-host.js';

import { createEligibilityIndex, ELIGIBILITY_PATH, validateEnrollment } from './eligibility-host.js';

export const name = 'agents-sidebar';
export const inject = ['webServer', 'connection', 'profileContext', 'clientModules', 'sessions', 'agents', 'sessionQuery', 'sessionProjections', 'sessionProjectionCache'];

export function apply(ctx) {
  // profileContext is the same profile authority used by config-editor. Do not
  // use cwd (a session workspace) or the shared ~/.dsh/storages directory.
  const profileDir = ctx.profileContext.dir;
  if (typeof profileDir !== 'string' || !isAbsolute(profileDir)) {
    throw new Error('agents-sidebar requires an absolute profile directory');
  }
  const store = createDismissalsStore(join(profileDir, 'agents-sidebar-dismissals.json'));
  ctx.effect(() => {
    // Publish the completed companion artifact on host reactivation. The live
    // host retains bundle bytes; rebuilding the file alone does not replace them.
    ctx.clientModules.rebuilt('@local/dsh-agents-sidebar');
    const unregister = ctx.webServer.register({
      kind: 'exact',
      path: DISMISSALS_PATH,
      handler: createDismissalsHandler({ connection: ctx.connection, store, logger: ctx.logger }),
    });
    const events = createDismissalsEventsHandler({ connection: ctx.connection, store, logger: ctx.logger });
    const unregisterEvents = ctx.webServer.register({ kind: 'exact', path: DISMISSALS_EVENTS_PATH, handler: events });
    const eligibility = createEligibilityIndex(ctx, join(profileDir, 'agents-sidebar-eligibility.json'), store);
    const off = ctx.on('session/event', eligibility.onEvent);
    const options = { connection: ctx.connection, store: eligibility, logger: ctx.logger, unavailable: 'Agent list unavailable' };
    const list = ctx.webServer.register({ kind: 'exact', path: ELIGIBILITY_PATH, handler: createDismissalsHandler({ ...options, validate: validateEnrollment }) });
    const stream = createDismissalsEventsHandler(options);
    const listEvents = ctx.webServer.register({ kind: 'exact', path: ELIGIBILITY_PATH + '/events', handler: stream });
    return async () => { off(); listEvents(); stream.dispose(); list(); unregisterEvents(); events.dispose(); unregister(); await eligibility.dispose(); await store.flush(); };
  }, 'agents-sidebar: authenticated dismissal sync');
}
