# Protected Fork Behavior

Read this inventory before every upstream integration. Verify locations and implementation details
against the live tree and history because they can move over time.

## Required behavior

- A dedicated `/usage` route.
- A Usage button in the sidebar and the `mod+u` shortcut (`Command-U` on macOS).
- Provider-usage subscriptions and manual refresh.
- A download/update entry in the sidebar.
- Claude cross-account continuation and manual synchronization.
- The Labs alpha that moves a usage-limited thread to another same-driver account
  (`failoverLimitedThreads`, `apps/server/src/orchestration-v2/UsageLimitFailover.ts`, hooked into
  `UsageLimitRecoveryWorker`). Upstream's FAQ rejects an auto-switcher, so it never goes upstream.
  It also patches two upstream files: `ScheduledTaskService` asks `launchSelection` for the account
  of a new thread, and `queuedRunFollowsCurrentConversation` in `Orchestrator.ts` adds
  `movedPastUsageLimit` (`UsageLimitQueueFollow.ts`) to upstream's `followsCurrentConversation`.
  That second part applies regardless of the setting, so queued runs pinned to a limited account
  follow a manual Resume on another account too. Upstream instead holds such a run until the
  limit resets (#22425); that hold still applies to runs queued on the limited account after the
  move. The failover resumes natively (upstream #36526) and says which account it moved to in
  the resume notification's `detail`. A move is tried for an hour after the stop
  (`MOVE_WINDOW_MS`), once a minute while it cannot go through (`retry` outcomes; the worker
  does not arm such a thread, because an armed thread is never moved). It also moves a thread
  whose old session still has idle background work: `message.dispatch` carries the server-only
  `endBackgroundWork` (stripped by `withCreationProvenance`), which passes the provider-switch
  guard in `Orchestrator.ts`, and Claude's `syncContinuation` takes `allowBackgroundWork`. Why a
  thread was not moved is written as a `system_notice` item (`Orchestrator.noteLimitFailover`).
- Sessions without a DPoP key stay signed in while they are used (`slides` and `renewIfDue` in
  `SessionStore.ts`): bearer pairings from clients that cannot renew, browser cookies, CLI-issued
  sessions of 30 days or more, and outside MCP clients. Peer links and DPoP pairing links use
  upstream's own renewal (#39399, #37980); do not add a second mechanism for those.
- Linked environments over Tailscale IPv4: `PeerLinks` accepts plain http to a 100.64.0.0/10
  address only while the local running Tailscale lists it (`readTailnetNodeAddresses` in
  `packages/tailscale`), re-checked before every token use. Server-config subscriptions re-send a
  snapshot when the machine's own addresses change (`DirectEndpoints.streamBoundEndpoints`,
  `withLateConfigDiscovery` in `ws.ts`). Drop it only if upstream ships an equivalent.
- Agent threads shelf: a thread an agent starts through `t3_thread_launch` or `create_threads`
  records its starter in `lineage.launchedByThreadId` (set by the decider from a server-only
  `thread.create` field that `withCreationProvenance` strips). It must stay out of
  `isListedThreadLineage`, `parentThreadId` and `delegatedFrom`, which change push, auto-settle
  and MCP output. Clients read it through `isAgentStartedThread` (client-runtime `threadShell.ts`):
  web shelves such threads in the sidebar's `agent` section, mobile in `list-agent-shelf`. Pinned
  ones are exempt. The optional thread field `listPlacement` (`"agent" | "normal"`, command
  `thread.list-placement.set`, capability `threadListPlacement`) overrides that default: users
  set it from the thread menus, agents with `shelve` on `t3_thread_launch` / `create_threads`
  and the `shelve` / `unshelve` actions of `t3_thread_organize`. A launch forwarded from a
  linked environment has no local starter thread, so the target stamps `"agent"` itself
  (`toolkits/project/handlers.ts`). Forks drop the field. The same change made the web Pinned section collapsible and its cards compact
  (`compact` on `SidebarThreadRow`).
- The recent-thread switcher is upstream's (`components/recentThreads`, #36480) with three fork
  extensions: unsent drafts are listed (`RecentDraftRow.tsx`) and followed once they become a
  thread, any held modifier keeps the list open (the web default is `alt+q`), and the desktop
  browser page hands its keys back (`onThreadSwitchKey`). Shortcuts saved under the fork's former
  command names are renamed on load (`RENAMED_COMMANDS` in `keybindings.ts`).
- A provider registry scoped per instance.
- Provider hydration that terminates only sessions affected by the changed provider state.
- Claude Agent SDK compatibility with the native resume store: a null first main `load()` from a
  custom session store must still mean native resume. The fork follows upstream's SDK version
  (`0.3.321` as of 2026-11-10); before accepting a further bump, re-run the real-SDK server suites
  and the opt-in native memory test against the new version.
- Desktop notifications.
- The local macOS signing workflow.
- The Windows installer in the fork alpha workflow. Its `windows` and `windows_verify` jobs copy
  the bundle step of `release.yml` and the Windows steps of `release-desktop.yml` (Linux
  cross-build, then verification on a Windows runner); port upstream changes to those steps.
- Worktree settings, naming, and hydration.
- Opus 5 support.

Treat this list as a behavioral contract, not ownership of particular files. When upstream ships an
overlapping feature, apply the comparison and selection rules in the parent skill. Retain the
better implementation and extend it when necessary to satisfy this contract.

## Historically high-risk integration seams

These are prior conflict outcomes, not permanent architecture. Re-evaluate them when upstream
changes the area:

- Desktop startup has retained both fork `ElectronNotification` behavior and upstream
  `ElectronPowerMonitor` behavior.
- Server settings hydration has retained the fork replay stream while also exposing a non-replaying
  PubSub for upstream `subscribeChanges`.
- RPC authorization is centralized in `apps/server/src/auth/RpcAuthorization.ts`. The fork RPC
  permissions have been:
  - `providerSyncThreadContinuation`: `operate`
  - `subscribeProviderUsage`: `read`
  - `refreshProviderUsage`: `operate`
- ChatView has retained fork Claude/session error handling alongside upstream shell-loading
  behavior.
- Settings has retained Claude and worktree functionality alongside upstream background-activity
  UI.
- `ScheduledTaskService.patch` (MCP `updateScheduledTask` partial edits, compare-and-swap) is
  fork-only. It must apply the same refusals as upstream `upsert` and `setEnabled` (managed
  policy, one-time schedules). Run completion follows upstream's single write transaction.
- Desktop packaging has combined local signing configuration with upstream packaging and resource
  monitoring.
- Migration lineages (`Migrations.ts`): the fork's `ClaudeSessionStore` slot shifts upstream ids by
  one. Upstream migrations after 080 go in `laterUpstreamMigrationEntries` only (one line per
  migration); every lineage appends them shifted, and `upstreamHeadMigrationEntries` adopts official
  databases at any later head. Upstream's history check (`checkMigrationHistory`, used by
  `checkMigrations`, `checkDatabaseFile` and `servicePreflight.ts`) must check the selected
  lineage, never `migrationManifest`.
- Claude background compaction (upstream, Labs) runs `/compact` on a copy that must stay on disk:
  `compactCopy` in `ClaudeAdapter.ts` drops the fork's `sessionStore` from the copied options.
  Mirroring only the copy's compaction entries would leave the shared store a partial session that
  the next cross-account resume writes over the transcript.
- A `makeClaudeNativeResumeStore` store answers one query: only its first main load keeps the real
  config directory. Every path that reopens a resumed query must take a new one
  (`makeSessionStore` on the query runner's open input).
- `ProviderRegistryRebuildBarrier` blocks settings changes while any operation is inside it, and
  upstream's `ProviderInstallationGate` can wait for a running turn. Wait at the gate before
  entering the barrier, never inside it.
- Upstream bans `Layer.mock`/`vi.mock` in tests outside an allowlist
  (`t3code/no-mock-soup-in-tests`). Fork tests that still mock are listed in
  `oxlint-plugin-t3code/fork-mock-soup-allowlist.json`, which `vite.config.ts` appends to upstream's
  list. Fork-only Claude adapter cases live in `ClaudeAdapter.fork.test.ts`, so upstream's
  `ClaudeAdapter.test.ts` can be taken unchanged.
- The web sidebar's sections are enumerated in several places that must agree when upstream adds
  or reorders one: `partitionSidebarThreads` and the list items in `Sidebar.tsx`,
  `sectionAtSidebarSlot` and `resolveSidebarDropTarget` in `Sidebar.logic.ts`, the projection in
  `Sidebar.drag.ts` (which also sizes pinned rows separately from cards), and mobile's
  `buildThreadListItems` with its header-index slicing.
- Upstream requires every web component to compile under the React Compiler
  (`reactCompilerCoverage.test.ts`), every UI string to be wrapped for translation
  (`t3code/no-untranslated-copy`, `vp run i18n:generate`, `i18n:check`), and every MCP tool that
  acts as its calling thread to be hidden from outside clients (`McpToolAccess.routed`). Fork
  components, copy, and tools (`html_export`) must follow.

If upstream replaces any of these mechanisms with a better coherent design, use that design as the
base and carry forward only the required behavior. Do not recreate a superseded mechanism merely to
match this historical file layout.
