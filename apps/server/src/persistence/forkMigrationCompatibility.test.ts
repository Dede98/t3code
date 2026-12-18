// oxlint-disable effecttsgo/node-builtin-import -- builds real SQLite ledgers on disk to replay fork and upstream migration histories
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { migrationManifest, runMigrations } from "./Migrations.ts";
import { seedForkMigrations, seedUpstreamMigrations } from "./Migrations.testkit.ts";
import { initializeV2Database } from "./initializeV2Database.ts";

const seedFork = (through = 55) => seedForkMigrations(through);
const manifestNames = migrationManifest.map(([, name]) => name).toSorted();

// The live fork ledger past its seeded foundation. Applied pairs never change; a sync only
// appends the new upstream migrations, one id after their upstream id.
const forkLedgerAfterFoundation: ReadonlyArray<readonly [number, string]> = [
  [56, "ForkOrchestrationV2"],
  [57, "RemoveRedundantProjectionIndexes"],
  [58, "ScheduledTaskWebhooks"],
  [59, "WebhookRelayDeliveries"],
  [60, "McpAppModelContext"],
  [61, "ThreadSnapshotWindowIndexes"],
  [62, "PullRequestReviewGuides"],
  [63, "ThreadFailureLookupIndex"],
  [64, "DropUnusedV1Projections"],
  [65, "CanonicalizeThreadPullRequestLinks"],
  [66, "CodexUsageNativeTurnIndex"],
  [67, "RepairClientSettlementTimestamps"],
  [68, "WebhookDedupe"],
  [69, "ShellStopRequestIndex"],
  [70, "ThreadMessageSearch"],
  [71, "PeerLinks"],
  [72, "PeerLinkFence"],
  [73, "WaitingLinkRequestIndex"],
  [74, "ActiveTurnItemIndexes"],
  [75, "ExcludeAttachmentPlaceholdersFromSearch"],
  [76, "SubagentDeliveryState"],
  [77, "ProjectionProjectsPinArchive"],
  [78, "RepairBooleanSettledOverride"],
  [79, "DropOrchestrationEventCorrelationIndex"],
  [80, "DelegatedRecoveryIndexes"],
  [81, "ScheduledTaskThreadMode"],
  [82, "ProjectionMessageSearchText"],
  [83, "TurnItemConversationIndex"],
  [84, "CommandReadIndexes"],
  [85, "LastExecutedRunIndex"],
  [86, "TurnItemCounts"],
  [87, "QueuedTurnInputIndex"],
  [88, "ProjectionProjectsCustomTitle"],
  [89, "TurnItemTypeStatusIndex"],
  [90, "ShellThreadReadIndexes"],
  [91, "AuthConnectDevices"],
  [92, "AuthConnectDeniedRequests"],
  [93, "QueuedTurnInputIndexJsonValid"],
  [94, "ProviderTurnAttemptIndex"],
  [95, "TurnItemMessageOrdinalIndex"],
  [96, "TurnItemInlineWorkOutput"],
  [97, "RepairStaleTitleRegeneration"],
  [98, "IssueTrackerBindings"],
  [99, "ActiveShellIndexIndexes"],
  [100, "BackgroundRecoveryIndexes"],
  [101, "TurnStartReadIndexes"],
  [102, "DelegatedTaskReadIndexes"],
  [103, "ThreadItemCounts"],
  [104, "IssueTrackerAdditionalScopes"],
  [105, "ProjectionProjectsTrackedFolders"],
  [106, "TaskFolders"],
  [107, "WorktreePathKeyIndex"],
  [108, "DeferredSlashCommandIndex"],
  [109, "AgentFeedback"],
  [110, "IssueTrackerAccounts"],
  [111, "Workflows"],
  [112, "SupersededRunAttemptIndex"],
  [113, "LayoutCommandApprovals"],
  [114, "WorkflowSkippedRuns"],
  [115, "WorkflowRunIndexes"],
  [116, "WorkflowRunTags"],
  [117, "ForkHistoryMembership"],
  [118, "WorkflowMailSender"],
  [119, "WorkflowPools"],
  [120, "WorkflowRunSubject"],
  [121, "PeerLinkReachabilityErrors"],
  [122, "AgentFeedbackErrorCode"],
  [123, "WorkflowOpenedRunReceipts"],
  [124, "WorkflowRunTagIndex"],
  [125, "PullRequestThreadIndex"],
  [126, "WorkflowRunReferenceLookup"],
  [127, "ScheduledTaskPendingOutcome"],
  [128, "ScheduledRunPromptIndex"],
  [129, "RunRestartContinuationIndex"],
  [130, "PendingSettleScripts"],
  [131, "CleanMessageSearchIndex"],
  [132, "WorkflowRunResultPreviews"],
  [133, "DropCommandReceiptSequenceIndex"],
  [134, "StripStoredToolOutputImageBytes"],
  [135, "RefreshLinkLabelSearchText"],
  [136, "ScheduledTaskGateScript"],
  [137, "DropUnusedNodeAndTurnItemIndexes"],
  [138, "EffectClaimIndex"],
  [139, "ActiveShellIndexDelegatedFrom"],
  [140, "TurnItemFoldPlanningIndexes"],
  [141, "LimitRecoveryWakeIndex"],
  [142, "PendingHandoffIndex"],
  [143, "ThreadWorktreeLookupIndex"],
  [144, "IssueThreadIndex"],
  [145, "ScheduledTaskSendMode"],
  [146, "SubagentResultTransferIndex"],
  [147, "EffectOutboxPruneIndex"],
  [148, "WorkflowStepThreadIndex"],
  [149, "HomeWidgets"],
  [150, "HomeWidgetInlineWorkOutput"],
  [151, "ActiveThreadGroupIndex"],
  [152, "WebhookTaskDueIndex"],
  [153, "GuestShareLookupIndex"],
  [154, "RunUpdatedEventIndex"],
  [155, "WorkflowRunsByWorkflowIndex"],
  [156, "WorkflowExpiryIndexes"],
  [157, "WorkflowRunningStepIndex"],
  [158, "FreshContextRunIndex"],
  [159, "WorkflowRunsParentWaitIndex"],
  [160, "LiveRunForkIndex"],
  [161, "ProjectSettledThreadsIndex"],
  [162, "TimelineHistoryReadIndexes"],
];
const encodeJson = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

it.effect(
  "upgrades the fork ledger on a snapshot and preserves the original, including WAL",
  () => {
    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-fork-v2-"));
    const source = NodePath.join(directory, "state.sqlite");
    const destination = NodePath.join(directory, "statev2.sqlite");
    return Effect.gen(function* () {
      yield* seedFork().pipe(Effect.provide(NodeSqliteClient.layer({ filename: source })));
      const writer = new NodeSqlite.DatabaseSync(source);
      try {
        writer.exec(
          "PRAGMA journal_mode=WAL; CREATE TABLE fork_sentinel (value TEXT); INSERT INTO fork_sentinel VALUES ('committed');",
        );
        writer
          .prepare("INSERT INTO claude_session_store_keys VALUES (?, ?, ?, ?)")
          .run("-fork-project", "native-session", "session.jsonl", 1234);
        const nativeEntry = yield* encodeJson({
          type: "user",
          uuid: "native-message",
          message: { role: "user", content: "preserved native context ".repeat(100) },
        });
        writer
          .prepare(
            "INSERT INTO claude_session_store_entries (session_id, subpath, entry_uuid, entry_json) VALUES (?, ?, ?, ?)",
          )
          .run("native-session", "session.jsonl", "native-message", nativeEntry);
        const history = writer
          .prepare("SELECT * FROM effect_sql_migrations ORDER BY migration_id")
          .all();
        const original = NodeFS.readFileSync(source);
        yield* initializeV2Database(destination);
        const migrate = runMigrations().pipe(
          Effect.provide(NodeSqliteClient.layer({ filename: destination })),
        );
        assert.deepEqual(yield* migrate, forkLedgerAfterFoundation);
        // Each startup owns a fresh connection/layer.
        assert.deepEqual(yield* migrate, []);
        yield* initializeV2Database(destination);
        const reader = new NodeSqlite.DatabaseSync(destination, { readOnly: true });
        try {
          assert.deepEqual(
            reader
              .prepare(
                "SELECT * FROM effect_sql_migrations WHERE migration_id <= 55 ORDER BY migration_id",
              )
              .all(),
            history,
          );
          assert.equal(reader.prepare("SELECT value FROM fork_sentinel").get()?.value, "committed");
          assert.equal(
            reader.prepare("SELECT count(*) AS n FROM orchestration_v2_events").get()?.n,
            0,
          );
          assert.equal(
            reader.prepare("SELECT count(*) AS n FROM claude_session_store_keys").get()?.n,
            1,
          );
          assert.equal(
            reader.prepare("SELECT entry_json FROM claude_session_store_entries").get()?.entry_json,
            nativeEntry,
          );
        } finally {
          reader.close();
        }
        assert.deepEqual(
          writer.prepare("SELECT * FROM effect_sql_migrations ORDER BY migration_id").all(),
          history,
        );
        assert.deepEqual(NodeFS.readFileSync(source), original);
        assert.equal(
          writer
            .prepare("SELECT count(*) AS n FROM sqlite_master WHERE name='orchestration_v2_events'")
            .get()?.n,
          0,
        );
      } finally {
        writer.close();
      }
    }).pipe(
      Effect.provide(NodeServices.layer),
      Effect.ensuring(
        Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
      ),
    );
  },
);

it.effect("rolls back a failed fork foundation and retries from a fresh connection", () => {
  const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-fork-retry-"));
  const filename = NodePath.join(directory, "statev2.sqlite");
  const db = NodeSqliteClient.layer({ filename });
  return Effect.gen(function* () {
    yield* Effect.gen(function* () {
      yield* seedFork();
      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TRIGGER fail_v2 BEFORE INSERT ON effect_sql_migrations WHEN NEW.migration_id = 56 BEGIN SELECT RAISE(ABORT, 'injected failure'); END`;
    }).pipe(Effect.provide(db));
    assert.equal(
      (yield* Effect.result(
        runMigrations().pipe(Effect.provide(NodeSqliteClient.layer({ filename }))),
      ))._tag,
      "Failure",
    );
    const reader = new NodeSqlite.DatabaseSync(filename);
    try {
      assert.equal(
        reader.prepare("SELECT MAX(migration_id) AS id FROM effect_sql_migrations").get()?.id,
        55,
      );
      assert.equal(
        reader
          .prepare("SELECT count(*) AS n FROM sqlite_master WHERE name='orchestration_v2_events'")
          .get()?.n,
        0,
      );
      reader.exec("DROP TRIGGER fail_v2");
    } finally {
      reader.close();
    }
    assert.deepEqual(
      yield* runMigrations().pipe(Effect.provide(NodeSqliteClient.layer({ filename }))),
      forkLedgerAfterFoundation,
    );
  }).pipe(
    Effect.ensuring(Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true }))),
  );
});

it.effect("refuses to start when another migration took a fork lineage V2 id", () =>
  Effect.gen(function* () {
    yield* seedFork();
    const sql = yield* SqlClient.SqlClient;
    yield* sql`
      INSERT INTO effect_sql_migrations (migration_id, name) VALUES (56, 'FutureMainMigration')
    `;
    const before = yield* sql`SELECT * FROM effect_sql_migrations ORDER BY migration_id`;

    const exit = yield* Effect.exit(runMigrations());

    assert.equal(exit._tag, "Failure");
    assert.include(String(exit), "56_ForkOrchestrationV2 (recorded: FutureMainMigration)");
    assert.notInclude(String(exit), "55_");
    assert.deepEqual(yield* sql`SELECT * FROM effect_sql_migrations ORDER BY migration_id`, before);
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_events'`).length,
      0,
    );
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);

it.effect.each([33, 52, 53].map((through) => ({ through })))(
  "finishes a fork database at migration $through without replaying shifted migrations",
  ({ through }) => {
    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-fork-partial-"));
    const filename = NodePath.join(directory, "statev2.sqlite");
    return Effect.gen(function* () {
      yield* seedFork(through);
      yield* runMigrations();
      assert.deepEqual(yield* runMigrations(), []);
      const sql = yield* SqlClient.SqlClient;
      assert.equal(
        (yield* sql`SELECT name FROM effect_sql_migrations WHERE migration_id=33`)[0]?.name,
        "ClaudeSessionStore",
      );
      assert.equal(
        (yield* sql`SELECT name FROM effect_sql_migrations WHERE migration_id=56`)[0]?.name,
        "ForkOrchestrationV2",
      );
    }).pipe(
      Effect.provide(NodeSqliteClient.layer({ filename })),
      Effect.ensuring(
        Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
      ),
    );
  },
);

it.effect.each([0, 32, 52, 53, 54].map((through) => ({ through })))(
  "initializes upstream history $through and survives a fresh-connection restart",
  ({ through }) => {
    const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-upstream-v2-"));
    const filename = NodePath.join(directory, "statev2.sqlite");
    return Effect.gen(function* () {
      if (through > 0)
        yield* runMigrations({ toMigrationInclusive: through }).pipe(
          Effect.provide(NodeSqliteClient.layer({ filename })),
        );
      yield* runMigrations().pipe(Effect.provide(NodeSqliteClient.layer({ filename })));
      assert.deepEqual(
        yield* runMigrations().pipe(Effect.provide(NodeSqliteClient.layer({ filename }))),
        [],
      );
      const reader = new NodeSqlite.DatabaseSync(filename, { readOnly: true });
      try {
        assert.equal(
          reader.prepare("SELECT name FROM effect_sql_migrations WHERE migration_id=55").get()
            ?.name,
          "OrchestrationV2",
        );
        assert.equal(
          reader.prepare("SELECT name FROM effect_sql_migrations WHERE migration_id=57").get()
            ?.name,
          "ClaudeSessionStore",
        );
        assert.equal(
          reader.prepare("SELECT count(*) AS n FROM orchestration_v2_events").get()?.n,
          0,
        );
      } finally {
        reader.close();
      }
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => NodeFS.rmSync(directory, { recursive: true, force: true })),
      ),
    );
  },
);

// 81 and later take the derived lineage: its first, a middle, and the current upstream head.
it.effect.each([
  57, 58, 59, 60, 61, 62, 63, 64, 65, 66, 67, 68, 69, 70, 71, 72, 73, 74, 75, 76, 77, 78, 79, 80,
  81, 94, 107,
])("preserves official upstream webhook ledger through %s", (through) =>
  Effect.gen(function* () {
    yield* seedUpstreamMigrations(through);
    const sql = yield* SqlClient.SqlClient;
    const history = yield* sql`SELECT * FROM effect_sql_migrations ORDER BY migration_id`;
    const appContextRow = {
      thread_id: "thread",
      item_id: "item",
      server: "server",
      tool: "tool",
      text: "preserved",
      updated_at: "2026-10-08",
    };
    const appContext = through >= 59 ? [appContextRow] : [];
    if (through >= 59) {
      yield* sql`INSERT INTO mcp_app_model_context ${sql.insert(appContextRow)}`;
    }
    if (through >= 70) {
      yield* sql`INSERT INTO peer_environment_links
          (environment_id, secret_name, label, urls_json, access, linked_at, expires_at)
          VALUES ('peer', 'kept-secret-ref', 'Peer', '[]', 'read', '2026-10-28', '2026-11-28')`;
    }
    yield* runMigrations();
    assert.ok(
      (yield* sql`PRAGMA table_info(peer_environment_links)`).some(
        (column) => column.name === "fenced",
      ),
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_turn_items_waiting_link_idx'`)
        .length,
      1,
    );
    if (through >= 70) {
      assert.equal(
        (yield* sql`SELECT secret_name FROM peer_environment_links WHERE environment_id = 'peer'`)[0]
          ?.secret_name,
        "kept-secret-ref",
      );
    }
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_turn_items_failed_error_idx'`)
        .length,
      1,
    );
    assert.deepEqual(yield* sql`SELECT * FROM mcp_app_model_context`, appContext);
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'idx_orch_events_correlation_id'`)
        .length,
      0,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_nodes_live_idx'`)
        .length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_turn_items_stop_request_idx'`)
        .length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_turn_items_active_ordinal_idx'`)
        .length,
      1,
    );
    assert.ok(
      (yield* sql`PRAGMA table_info(projection_projects)`).some(
        (column) => column.name === "pinned_at",
      ),
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_subagents_settled_idx'`)
        .length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'orchestration_v2_projection_runs_delegated_delivery_idx'`)
        .length,
      1,
    );
    assert.ok(
      (yield* sql`PRAGMA table_info(scheduled_tasks)`).some(
        (column) => column.name === "thread_mode",
      ),
    );
    assert.deepEqual(
      yield* sql`SELECT * FROM effect_sql_migrations WHERE migration_id <= ${through} ORDER BY migration_id`,
      history,
    );
    assert.deepEqual(yield* runMigrations(), []);
    const ledger = yield* sql<{ readonly migration_id: number; readonly name: string }>`
      SELECT migration_id, name FROM effect_sql_migrations ORDER BY migration_id
    `;
    assert.equal(ledger.at(-1)?.migration_id, migrationManifest.at(-1)?.[0]);
    assert.deepEqual(ledger.map((row) => row.name).toSorted(), manifestNames);
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'pull_request_review_guides'`).length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM effect_sql_migrations WHERE migration_id = ${through >= 70 ? through + 1 : through >= 69 ? 70 : through >= 68 ? 69 : through >= 67 ? 68 : through >= 66 ? 67 : through >= 65 ? 66 : through >= 64 ? 65 : through >= 63 ? 64 : through >= 62 ? 63 : through >= 61 ? 62 : through >= 59 ? 61 : 59}`)[0]
        ?.name,
      "ClaudeSessionStore",
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'scheduled_task_webhook_relay_deliveries'`)
        .length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'scheduled_task_webhook_pending'`)
        .length,
      1,
    );
    assert.equal(
      (yield* sql`SELECT name FROM sqlite_master WHERE name = 'claude_session_store_keys'`).length,
      1,
    );
  }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);
