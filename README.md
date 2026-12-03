# DeepSeek Harness Plugins

Independent plugins for the DeepSeek Harness web GUI. This repository contains plugin code, not a fork of the harness or a backup of a user profile.

## Agents sidebar

[`plugins/agents-sidebar`](plugins/agents-sidebar) adds an Agents section above Workspaces. It shows eligible chats using a host-side lifecycle index, keeps subagent lists collapsed until expanded, and supports dismissals and split views. Working rows have a blue shimmer and respect reduced-motion settings.

### Build and enable

The reference harness version is **0.2.2-rc.1**. From a clone:

```sh
cd plugins/agents-sidebar
node build.mjs
```

Use this directory as the local linked bundle `@local/dsh-agents-sidebar` in your web profile. If you already use a copy of this plugin, point the existing link at this directory rather than enabling a second instance. After rebuilding, reactivate the bundle and refresh the GUI. No edits to the upstream harness installation are required.

### Updating

Commit changes here before updating the harness. Try the new harness version with an isolated profile first. Check startup filtering, dropdown counts, keyboard expansion, dismissal, and split views. The mount point and host-specific CSS selectors may need adjustment when the upstream sidebar changes.

`npm test` in the plugin directory runs the existing regression suite. At the published baseline, 48 tests passed and 14 failed: observer fixtures and a route-registration assertion still target the previous client-owned startup contract. This baseline is not a passing compatibility certification.

The adapted shadcn sidebar primitives retain their [upstream license](plugins/agents-sidebar/SHADCN-LICENSE.md). Session histories, eligibility indexes, dismissal records, logs, and screenshots are intentionally not included.
