// Fork-only Claude adapter cases (shared home, cross-account continuation, per-account fork
// store). They live apart from ClaudeAdapterV2.test.ts, which upstream rewrites often.
import { assert, describe, it } from "@effect/vitest";
import {
  ClaudeSettings,
  MessageId,
  type ModelSelection,
  NodeId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ProviderThread,
  ProjectId,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as AdapterHarness from "@t3tools/provider-testing/adapterHarness";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { symlinksSupported } from "@t3tools/shared/testing/symlinks";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as SecureRandom from "effect/crypto/SecureRandom";

import { runMigrations } from "../../persistence/Migrations.ts";
import * as ClaudeSessionStore from "../../provider/ClaudeSessionStore.ts";
import * as ClaudeAdapterV2 from "./ClaudeAdapterV2.ts";
import { makeFakeClaudeQueryRunner } from "./ClaudeQueryFake.ts";

const DEFAULT_CLAUDE_SETTINGS = Schema.decodeSync(ClaudeSettings)({});
const CLAUDE_TEST_MODEL_SELECTION: ModelSelection = {
  instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
  model: "claude-sonnet-4-6",
  options: [{ id: "effort", value: "ultrathink" }],
};
const CLAUDE_TEST_RUNTIME_POLICY = ProviderAdapter.ProviderAdapterV2RuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: "/workspace",
});
const encodeJsonString = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const jsonLines = (entries: ReadonlyArray<unknown>) =>
  `${entries.map((entry) => encodeJsonString(entry)).join("\n")}\n`;

const layerAdapterServices = AdapterHarness.testLayer();

function makeTurnInput(input: {
  readonly threadId: ThreadId;
  readonly providerThread: OrchestrationV2ProviderThread;
  readonly now: DateTime.Utc;
  readonly attemptId: RunAttemptId;
  readonly text: string;
  readonly providerTurnOrdinal?: number;
}): ProviderAdapter.ProviderAdapterV2TurnInput {
  const appThread: OrchestrationV2AppThread = {
    createdBy: "user",
    creationSource: "web",
    id: input.threadId,
    projectId: ProjectId.make(`project-${input.threadId}`),
    title: "Claude fork test",
    providerInstanceId: ProviderInstanceId.make(ClaudeAdapterV2.CLAUDE_PROVIDER),
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: input.providerThread.id,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: input.threadId },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
  return {
    appThread,
    threadId: input.threadId,
    runId: RunId.make(`run-${input.attemptId}`),
    runOrdinal: 1,
    providerTurnOrdinal: input.providerTurnOrdinal ?? 1,
    attemptId: input.attemptId,
    rootNodeId: NodeId.make(`node-${input.attemptId}`),
    providerThread: input.providerThread,
    message: {
      createdBy: "user",
      creationSource: "web",
      messageId: MessageId.make(`message-${input.attemptId}`),
      text: input.text,
      attachments: [],
    },
    modelSelection: CLAUDE_TEST_MODEL_SELECTION,
    runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
  };
}

describe("ClaudeAdapterV2 shared home", () => {
  it.effect.skipIf(!symlinksSupported)(
    "blocks session and turn starts when local skills conflict with sharing",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fileSystem.makeTempDirectoryScoped();
        const configDirPath = path.join(root, "account");
        const sharedHomePath = path.join(root, "shared");
        const localSkills = path.join(configDirPath, "skills");
        yield* fileSystem.makeDirectory(localSkills, { recursive: true });
        yield* fileSystem.writeFileString(path.join(localSkills, "local.md"), "Keep");
        const fake = yield* makeFakeClaudeQueryRunner({
          sessionId: "native-shared-home",
          manual: true,
        });
        const adapter = yield* ClaudeAdapterV2.makeClaudeAdapterV2({
          instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
          settings: { ...DEFAULT_CLAUDE_SETTINGS, configDirPath, sharedHomePath },
          environment: {},
          attachmentsDir: root,
          fileSystem,
          path,
          random: yield* SecureRandom.SecureRandom,
          idAllocator: yield* IdAllocator.IdAllocatorV2,
          queryRunner: fake.runner,
        });
        const threadId = ThreadId.make("thread-shared-home");
        const input = {
          threadId,
          providerSessionId: ProviderSessionId.make("session-shared-home"),
          modelSelection: CLAUDE_TEST_MODEL_SELECTION,
          runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
        };
        const error = yield* adapter.openSession(input).pipe(Effect.flip);
        assert.include(String(error.cause), "Cannot share Claude 'skills'");
        assert.equal(yield* fileSystem.readFileString(path.join(localSkills, "local.md")), "Keep");
        yield* fileSystem.rename(localSkills, path.join(root, "backup"));
        const runtime = yield* adapter.openSession(input);
        const providerThread = yield* runtime.ensureThread({
          threadId,
          modelSelection: input.modelSelection,
          runtimePolicy: input.runtimePolicy,
        });
        yield* fileSystem.remove(localSkills);
        yield* fileSystem.makeDirectory(localSkills);
        yield* fileSystem.writeFileString(path.join(localSkills, "replacement.md"), "Replacement");
        const startError = yield* runtime
          .startTurn(
            makeTurnInput({
              threadId,
              providerThread,
              now: yield* DateTime.now,
              attemptId: RunAttemptId.make("attempt-shared-home"),
              text: "Do not start",
            }),
          )
          .pipe(Effect.flip);
        assert.include(String(startError.cause), "Cannot share Claude 'skills'");
        assert.equal(fake.controller.processCount(), 0);
        assert.equal(
          yield* fileSystem.readFileString(path.join(localSkills, "replacement.md")),
          "Replacement",
        );
      }).pipe(Effect.scoped, Effect.provide(layerAdapterServices)),
  );
});

describe("ClaudeAdapterV2 native fork with an account config dir", () => {
  it.effect("forks through the account's own session store", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const configDir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-fork-" });
      const sourceSessionId = "11111111-1111-4111-8111-111111111111";
      const sourceCursor = "aaaaaaaa-0000-4000-8000-000000000002";
      const fake = yield* makeFakeClaudeQueryRunner({
        sessionId: sourceSessionId,
        manual: true,
        onForkSession: () => Effect.succeed({ sessionId: "22222222-2222-4222-8222-222222222222" }),
      });
      const adapter = yield* ClaudeAdapterV2.makeClaudeAdapterV2({
        instanceId: ClaudeAdapterV2.CLAUDE_DEFAULT_INSTANCE_ID,
        settings: DEFAULT_CLAUDE_SETTINGS,
        environment: { CLAUDE_CONFIG_DIR: configDir },
        configDirPath: configDir,
        attachmentsDir: configDir,
        fileSystem,
        path,
        random: yield* SecureRandom.SecureRandom,
        idAllocator: yield* IdAllocator.IdAllocatorV2,
        queryRunner: fake.runner,
      });
      const threadId = ThreadId.make("thread-claude-fork-source");
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("session-claude-fork"),
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
      });
      const providerThread = yield* runtime.ensureThread({
        threadId,
        modelSelection: CLAUDE_TEST_MODEL_SELECTION,
        runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
      });
      const now = yield* DateTime.now;
      const providerTurnId = ProviderTurnId.make("provider-turn-claude-fork-source");
      yield* runtime.forkThread({
        sourceProviderThread: providerThread,
        sourceProviderTurns: [
          {
            id: providerTurnId,
            providerThreadId: providerThread.id,
            nodeId: NodeId.make("node-claude-fork-source"),
            runAttemptId: RunAttemptId.make("run-attempt-claude-fork-source"),
            nativeTurnRef: {
              driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
              nativeId: sourceCursor,
              strength: "weak",
            },
            ordinal: 1,
            status: "completed",
            startedAt: now,
            completedAt: now,
          },
        ],
        providerTurnId,
        targetThreadId: ThreadId.make("thread-claude-fork-target"),
      });
      const [call] = fake.controller.forkCalls();
      assert.equal(call?.sessionId, sourceSessionId);
      assert.equal(call?.options.upToMessageId, sourceCursor);
      // Without `dir`, the SDK needs this account's store to find a session by id.
      assert.isDefined(call?.options.sessionStore);
      assert.isUndefined(call?.options.dir);
    }).pipe(Effect.scoped, Effect.provide(layerAdapterServices)),
  );
});

describe("Claude V2 native account continuity", () => {
  it.effect.each((["startTurn", "compactThread"] as const).map((operation) => ({ operation })))(
    "manually reconciles full native history and resumes another account for $operation",
    ({ operation }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const random = yield* SecureRandom.SecureRandom;
          const directory = yield* fs.makeTempDirectoryScoped({
            prefix: "t3-v2-native-continuity-",
          });
          const database = NodeSqliteClient.layer({
            filename: path.join(directory, "statev2.sqlite"),
          });
          yield* runMigrations().pipe(Effect.provide(database));
          yield* Effect.gen(function* () {
            const store = yield* ClaudeSessionStore.ClaudeSessionStore;
            const allocator = yield* IdAllocator.IdAllocatorV2;
            const source = path.join(directory, "source");
            const target = path.join(directory, "target");
            const sessionId = "00000000-0000-4000-8000-000000000081";
            const projectKey = "-workspace";
            const fullText = "full transcript ".repeat(100);
            const entries = [
              { type: "user", uuid: "native-user", message: { role: "user", content: fullText } },
              { type: "assistant", uuid: "native-answer" },
            ];
            const transcript = path.join(source, "projects", projectKey, `${sessionId}.jsonl`);
            yield* fs.makeDirectory(path.dirname(transcript), { recursive: true });
            yield* fs.makeDirectory(target, { recursive: true });
            yield* fs.writeFileString(path.join(source, "settings.json"), '{"account":"source"}');
            yield* fs.writeFileString(path.join(target, "settings.json"), '{"account":"target"}');
            yield* fs.writeFileString(transcript, jsonLines(entries));
            const fake = yield* makeFakeClaudeQueryRunner({
              sessionId,
              manual: true,
              onBackgroundTasks: () => Effect.succeed(true),
            });
            const makeAdapter = (configDirPath: string, enabled = true) =>
              ClaudeAdapterV2.makeClaudeAdapterV2({
                instanceId: ProviderInstanceId.make(
                  configDirPath === source ? "claude-source" : "claude-target",
                ),
                settings: {
                  ...DEFAULT_CLAUDE_SETTINGS,
                  configDirPath,
                  crossAccountContinuationEnabled: enabled,
                },
                environment: { CLAUDE_CONFIG_DIR: configDirPath, HOME: directory },
                configDirPath,
                ...(enabled ? { sessionStore: store } : {}),
                attachmentsDir: directory,
                fileSystem: fs,
                path,
                random,
                idAllocator: allocator,
                queryRunner: fake.runner,
              });
            const options = () => fake.controller.latestOptions();
            const syncInput = {
              nativeThreadId: sessionId,
              cwd: "/workspace",
              expectedAssistantUuid: "native-answer",
            };
            const disabled = yield* Effect.result(
              (yield* makeAdapter(source, false)).syncContinuation!(syncInput),
            );
            assert.equal(disabled._tag, "Failure");
            const sourceAdapter = yield* makeAdapter(source);
            assert.equal(yield* sourceAdapter.syncContinuation!(syncInput), "imported");
            assert.equal(yield* sourceAdapter.syncContinuation!(syncInput), "already-synced");
            assert.equal(fake.controller.processCount(), 0);
            const targetAdapter = yield* makeAdapter(target);
            const threadId = ThreadId.make("native-continuity");
            const targetScope = yield* Scope.make();
            const runtime = yield* targetAdapter
              .openSession({
                threadId,
                providerSessionId: ProviderSessionId.make("native-continuity-target"),
                modelSelection: CLAUDE_TEST_MODEL_SELECTION,
                runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
              })
              .pipe(Scope.provide(targetScope));
            const providerThread = yield* runtime.ensureThread({
              threadId,
              modelSelection: CLAUDE_TEST_MODEL_SELECTION,
              runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
            });
            yield* runtime[operation]!(
              makeTurnInput({
                threadId,
                providerThread,
                now: yield* DateTime.now,
                attemptId: RunAttemptId.make("native-continuity-run"),
                text: "continue",
                providerTurnOrdinal: 2,
              }),
            );
            assert.equal(options()?.resume, sessionId);
            assert.equal(options()?.env?.CLAUDE_CONFIG_DIR, target);
            assert.isDefined(options()?.sessionStore);
            // Exercise the actual SDK store hook; it materializes native resume files.
            yield* Effect.promise(() => options()!.sessionStore!.load({ projectKey, sessionId }));
            const resumed = yield* fs.readFileString(
              path.join(target, "projects", projectKey, `${sessionId}.jsonl`),
            );
            assert.include(resumed, fullText);
            assert.equal(resumed.split("native-user").length, 2);
            const activeSync = yield* Effect.result(targetAdapter.syncContinuation!(syncInput));
            assert.equal(activeSync._tag, "Failure");
            if (activeSync._tag === "Failure") assert.equal(activeSync.failure.code, "turn-active");
            yield* Scope.close(targetScope, Exit.void);
            const targetTranscript = path.join(
              target,
              "projects",
              projectKey,
              `${sessionId}.jsonl`,
            );
            yield* fs.writeFileString(
              targetTranscript,
              jsonLines([
                ...entries,
                {
                  type: "user",
                  uuid: "target-user",
                  message: { role: "user", content: "target account detail ".repeat(80) },
                },
                { type: "assistant", uuid: "target-answer" },
              ]),
            );
            const targetSync = { ...syncInput, expectedAssistantUuid: "target-answer" };
            assert.equal(yield* targetAdapter.syncContinuation!(targetSync), "imported");
            assert.equal(yield* targetAdapter.syncContinuation!(targetSync), "already-synced");
            const backRuntime = yield* sourceAdapter.openSession({
              threadId,
              providerSessionId: ProviderSessionId.make("native-continuity-back"),
              modelSelection: CLAUDE_TEST_MODEL_SELECTION,
              runtimePolicy: CLAUDE_TEST_RUNTIME_POLICY,
            });
            const backThread = yield* backRuntime.resumeThread({
              providerThread: {
                ...providerThread,
                nativeConversationHeadRef: {
                  driver: ClaudeAdapterV2.CLAUDE_PROVIDER,
                  nativeId: "target-answer",
                  strength: "strong",
                },
              },
            });
            yield* backRuntime.startTurn(
              makeTurnInput({
                threadId,
                providerThread: backThread,
                now: yield* DateTime.now,
                attemptId: RunAttemptId.make("native-continuity-back-run"),
                text: "continue back",
                providerTurnOrdinal: 3,
              }),
            );
            assert.equal(options()?.env?.CLAUDE_CONFIG_DIR, source);
            yield* Effect.promise(() => options()!.sessionStore!.load({ projectKey, sessionId }));
            yield* Effect.promise(() => options()!.sessionStore!.load({ projectKey, sessionId }));
            const switchedBack = yield* fs.readFileString(transcript);
            assert.include(switchedBack, "target account detail ".repeat(80));
            assert.equal(switchedBack.split("target-user").length, 2);
            assert.equal(switchedBack.split("native-user").length, 2);
            assert.equal(
              yield* fs.readFileString(path.join(source, "settings.json")),
              '{"account":"source"}',
            );
            assert.equal(
              yield* fs.readFileString(path.join(target, "settings.json")),
              '{"account":"target"}',
            );
          }).pipe(Effect.provide(ClaudeSessionStore.layer.pipe(Layer.provide(database))));
        }),
      ).pipe(Effect.provide(layerAdapterServices)),
  );
});
