import {
  CommandId,
  isProviderAvailable,
  MessageId,
  type ModelSelection,
  type OrchestrationV2AppThread,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadShell,
  type ProjectId,
  type ProviderInstanceId,
  resolveProjectProviderInstanceEnabled,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type ServerProviderUsageWindow,
} from "@t3tools/contracts";
import { derivePendingBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProviderThreadContinuationSync from "../provider/ProviderThreadContinuationSync.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSwitchService from "./ProviderSwitchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";

const WAIT_THRESHOLD_MS = 30 * 60_000;
// A stop can move for this long, counted from the stop or from this server's start if that is
// later, so an account that frees up, background work and an app update all get their chance.
const MOVE_WINDOW_MS = 60 * 60_000;
// A restart reopens the window only for stops this recent. Older ones were left on purpose or
// before the switch was on, and a weekly limit keeps them candidates for days.
const RESTART_REOPENS_MS = 6 * 60 * 60_000;
const MIN_REMAINING_PERCENT = 10;
// Claude caches its usage probe for five minutes, so even a refresh can return data that old.
const MAX_LIMITS_AGE_MS = 10 * 60_000;
const REFRESH_LIMITS_AFTER_MS = 60_000;
const LIMITS_PROBE_TIMEOUT = "15 seconds";
const MAX_FAILOVERS_PER_HOUR = 2;
/** How long the worker waits before it tries a move again. */
export const RETRY_AFTER_MS = 60_000;
const FAILOVER_ID_PREFIX = "limit-failover:";
const SCOPED_WEEKLY_PREFIX = "seven_day_";

/**
 * `retry` is a reason that can pass (no account free right now, a refused move); the worker
 * tries again. `stay` is final for this stop. `reason` is shown to the user in the thread.
 */
export interface LimitFailoverOutcome {
  readonly type: "wait" | "switched" | "stay" | "retry";
  readonly reason?: string;
}

const WAIT: LimitFailoverOutcome = { type: "wait" };
const STAY: LimitFailoverOutcome = { type: "stay" };
const SWITCHED: LimitFailoverOutcome = { type: "switched" };

const isSnoozed = (thread: Pick<OrchestrationV2AppThread, "snoozedUntil">, nowMs: number) =>
  thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs;

export function limitFailoverGate(input: {
  readonly nowMs: number;
  readonly stoppedAtMs: number;
  readonly serverStartedAtMs: number;
  readonly resetAt: string;
  readonly thread: Pick<OrchestrationV2AppThread, "lineage" | "delegatedFrom" | "snoozedUntil">;
  readonly runs: ReadonlyArray<Pick<OrchestrationV2Run, "userMessageId" | "requestedAt">>;
}): "wait" | "look" | "stay" {
  const resetMs = Date.parse(input.resetAt);
  if (
    !Number.isFinite(resetMs) ||
    input.nowMs - Math.max(input.stoppedAtMs, input.serverStartedAtMs) > MOVE_WINDOW_MS ||
    input.nowMs - input.stoppedAtMs > RESTART_REOPENS_MS ||
    input.thread.delegatedFrom !== undefined ||
    input.thread.lineage.relationshipToParent === "subagent" ||
    isSnoozed(input.thread, input.nowMs)
  ) {
    return "stay";
  }
  if (resetMs - input.nowMs <= WAIT_THRESHOLD_MS) return "wait";
  const recentFailovers = input.runs.filter(
    (run) =>
      run.userMessageId.startsWith(FAILOVER_ID_PREFIX) &&
      input.nowMs - DateTime.toEpochMillis(run.requestedAt) < 60 * 60_000,
  ).length;
  return recentFailovers >= MAX_FAILOVERS_PER_HOUR ? "stay" : "look";
}

const BUSY_RUN_STATUSES = new Set(["preparing", "starting", "running"]);

/** Threads whose turn is drawing on each account right now, provider subagents included. */
export function runningThreadsByInstance(
  threads: ReadonlyArray<
    Pick<OrchestrationV2ThreadShell, "providerInstanceId" | "activityRunStatus">
  >,
): ReadonlyMap<ProviderInstanceId, number> {
  const counts = new Map<ProviderInstanceId, number>();
  for (const thread of threads) {
    const status = thread.activityRunStatus;
    if (status === null || status === undefined || !BUSY_RUN_STATUSES.has(status)) continue;
    counts.set(thread.providerInstanceId, (counts.get(thread.providerInstanceId) ?? 0) + 1);
  }
  return counts;
}

interface LimitFailoverTarget {
  readonly provider: ServerProvider;
  readonly modelSelection: ModelSelection;
  readonly remainingPercent: number;
  readonly runningThreads: number;
  /** The allowance the moved thread would share with the threads already running there. */
  readonly sharePercent: number;
}

/** Same-driver accounts that can continue the thread, the largest share of allowance first. */
export function rankLimitFailoverTargets(input: {
  readonly nowMs: number;
  readonly source: ServerProvider;
  readonly modelSelection: ModelSelection;
  readonly providers: ReadonlyArray<ServerProvider>;
  readonly eligibleInstanceIds: ReadonlySet<ProviderInstanceId>;
  readonly runningThreads: ReadonlyMap<ProviderInstanceId, number>;
}): ReadonlyArray<LimitFailoverTarget> {
  const sourceAccount = accountKey(input.source);
  const targets: Array<LimitFailoverTarget> = [];
  for (const provider of input.providers) {
    if (
      provider.instanceId === input.source.instanceId ||
      provider.driver !== input.source.driver ||
      !input.eligibleInstanceIds.has(provider.instanceId) ||
      !isUsable(provider) ||
      (sourceAccount !== null && accountKey(provider) === sourceAccount)
    ) {
      continue;
    }
    const target = targetModel(provider, input.modelSelection);
    if (target === null) continue;
    const remainingPercent = remainingAllowance(provider.usageLimits, target.text, input.nowMs);
    if (remainingPercent === null || remainingPercent < MIN_REMAINING_PERCENT) continue;
    const runningThreads = input.runningThreads.get(provider.instanceId) ?? 0;
    targets.push({
      provider,
      modelSelection: target.selection,
      remainingPercent,
      runningThreads,
      sharePercent: remainingPercent / (runningThreads + 1),
    });
  }
  return targets.toSorted(
    (left, right) =>
      right.sharePercent - left.sharePercent || right.remainingPercent - left.remainingPercent,
  );
}

const isUsable = (provider: ServerProvider) =>
  provider.enabled &&
  provider.installed &&
  isProviderAvailable(provider) &&
  provider.auth.status !== "unauthenticated" &&
  provider.status !== "error" &&
  provider.status !== "disabled";

function accountKey(provider: ServerProvider): string | null {
  const email = provider.auth.email?.trim().toLowerCase();
  if (email) return `email:${email}`;
  const fingerprint = provider.usageLimits?.credentialFingerprint;
  return fingerprint ? `credential:${fingerprint}` : null;
}

function targetModel(provider: ServerProvider, selection: ModelSelection) {
  const model = provider.models.find(
    (candidate) =>
      candidate.slug === selection.model || candidate.aliases?.includes(selection.model),
  );
  if (model === undefined) return null;
  const descriptors = model.capabilities?.optionDescriptors;
  const optionsSupported = (selection.options ?? []).every((option) => {
    if (descriptors === undefined) return true;
    const descriptor = descriptors.find((candidate) => candidate.id === option.id);
    if (descriptor === undefined) return false;
    return descriptor.type === "boolean"
      ? typeof option.value === "boolean"
      : descriptor.options.some((choice) => choice.id === option.value);
  });
  return optionsSupported
    ? {
        selection: { ...selection, instanceId: provider.instanceId },
        text: `${model.slug} ${model.name}`.toLowerCase(),
      }
    : null;
}

/** Known, fresh windows the model draws from; empty when the limits are unknown or stale. */
function applicableWindows(
  limits: ServerProviderUsageLimits | undefined,
  modelText: string,
  nowMs: number,
): ReadonlyArray<ServerProviderUsageWindow> {
  if (
    limits === undefined ||
    limits.unavailable !== undefined ||
    !(nowMs - Date.parse(limits.checkedAt) <= MAX_LIMITS_AGE_MS)
  ) {
    return [];
  }
  return limits.windows.filter((window) => windowApplies(window, modelText));
}

const windowRemaining = (window: ServerProviderUsageWindow, nowMs: number) =>
  window.resetsAt !== undefined && Date.parse(window.resetsAt) <= nowMs
    ? 100
    : 100 - window.usedPercent;

function remainingAllowance(
  limits: ServerProviderUsageLimits | undefined,
  modelText: string,
  nowMs: number,
): number | null {
  const windows = applicableWindows(limits, modelText, nowMs);
  return windows.length === 0
    ? null
    : Math.min(...windows.map((window) => windowRemaining(window, nowMs)));
}

/** Whether the account has spent the model's allowance until a reset more than 30 minutes away. */
export function limitBlocksLaunch(
  provider: ServerProvider,
  modelSelection: ModelSelection,
  nowMs: number,
): boolean {
  const modelText =
    targetModel(provider, modelSelection)?.text ?? modelSelection.model.toLowerCase();
  return applicableWindows(provider.usageLimits, modelText, nowMs).some(
    (window) =>
      windowRemaining(window, nowMs) < MIN_REMAINING_PERCENT &&
      (window.resetsAt === undefined || Date.parse(window.resetsAt) - nowMs > WAIT_THRESHOLD_MS),
  );
}

function windowApplies(window: ServerProviderUsageWindow, modelText: string): boolean {
  // A monthly window without a reset is a spend budget for paid overage, not the plan allowance.
  if (window.kind === "monthly" && window.resetsAt === undefined) return false;
  // Claude names per-model weekly windows seven_day_<model>; they bind only that model.
  if (!window.id.startsWith(SCOPED_WEEKLY_PREFIX)) return true;
  return window.id
    .slice(SCOPED_WEEKLY_PREFIX.length)
    .split("_")
    .every((token) => modelText.includes(token));
}

function formatWait(ms: number): string {
  const minutes = Math.ceil(ms / 60_000);
  const days = Math.floor(minutes / 1_440);
  const hours = Math.floor((minutes % 1_440) / 60);
  if (days > 0) return `${days} d ${hours} h`;
  if (hours > 0) return `${hours} h ${minutes % 60} min`;
  return `${minutes} min`;
}

export interface UsageLimitFailoverShape {
  /** Waits for a reset that is close, or moves the thread to another account of its provider. */
  readonly attempt: (
    thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  ) => Effect.Effect<LimitFailoverOutcome>;
  /** The account a new thread should start on: the given one unless its allowance is spent. */
  readonly launchSelection: (input: {
    readonly projectId: ProjectId;
    readonly modelSelection: ModelSelection;
  }) => Effect.Effect<ModelSelection>;
}

export class UsageLimitFailover extends Context.Service<
  UsageLimitFailover,
  UsageLimitFailoverShape
>()("t3/orchestration-v2/UsageLimitFailover") {}

const make = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const switches = yield* ProviderSwitchService.ProviderSwitchServiceV2;
  const continuation = yield* ProviderThreadContinuationSync.ProviderThreadContinuationSync;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const settings = yield* ServerSettings.ServerSettingsService;
  const serverStartedAtMs = DateTime.toEpochMillis(yield* DateTime.now);

  // Some accounts never report limits, so each is probed at most once a minute whatever it returns.
  const lastProbeAt = new Map<ProviderInstanceId, number>();
  const refreshStaleLimits = Effect.fn("UsageLimitFailover.refreshStaleLimits")(function* (
    providers: ReadonlyArray<ServerProvider>,
    instanceIds: Iterable<ProviderInstanceId>,
    nowMs: number,
  ) {
    let latest = providers;
    for (const instanceId of instanceIds) {
      const checkedAt = latest.find((provider) => provider.instanceId === instanceId)?.usageLimits
        ?.checkedAt;
      const fresh =
        checkedAt !== undefined && nowMs - Date.parse(checkedAt) <= REFRESH_LIMITS_AFTER_MS;
      const probedRecently =
        nowMs - (lastProbeAt.get(instanceId) ?? Number.NEGATIVE_INFINITY) < REFRESH_LIMITS_AFTER_MS;
      if (fresh || probedRecently) continue;
      lastProbeAt.set(instanceId, nowMs);
      const current = latest;
      latest = yield* registry
        .refreshInstance(instanceId)
        .pipe(
          Effect.timeoutOption(LIMITS_PROBE_TIMEOUT),
          Effect.map(Option.getOrElse(() => current)),
        );
    }
    return latest;
  });

  // Spreading only matters between several accounts, and the thread overview is a wide read.
  const runningThreadsAmong = Effect.fn("UsageLimitFailover.runningThreadsAmong")(function* (
    eligibleInstanceIds: ReadonlySet<ProviderInstanceId>,
  ) {
    const none: ReadonlyMap<ProviderInstanceId, number> = new Map();
    if (eligibleInstanceIds.size < 2) return none;
    return yield* threads.getShellSnapshot({ location: "active" }).pipe(
      Effect.map((snapshot) => runningThreadsByInstance(snapshot.threads)),
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.limit-failover.load-unknown", { cause }).pipe(
          Effect.as(none),
        ),
      ),
    );
  });

  const peersFor = (
    providers: ReadonlyArray<ServerProvider>,
    source: ServerProvider,
    modelSelection: ModelSelection,
    enabledForProject: (instanceId: ProviderInstanceId) => boolean,
  ) =>
    providers.filter(
      (peer) =>
        peer.driver === source.driver &&
        peer.instanceId !== source.instanceId &&
        isUsable(peer) &&
        targetModel(peer, modelSelection) !== null &&
        enabledForProject(peer.instanceId),
    );

  const launchSelection = Effect.fn("UsageLimitFailover.launchSelection")(
    function* (input: { readonly projectId: ProjectId; readonly modelSelection: ModelSelection }) {
      const preferences = yield* settings.getSettings;
      if (!preferences.failoverLimitedThreads) return input.modelSelection;
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const sourceId = input.modelSelection.instanceId;
      let providers = yield* refreshStaleLimits(yield* registry.getProviders, [sourceId], nowMs);
      const source = providers.find((provider) => provider.instanceId === sourceId);
      if (source === undefined || !limitBlocksLaunch(source, input.modelSelection, nowMs)) {
        return input.modelSelection;
      }
      // A new thread has no history to carry, so any account of the same driver can start it.
      const eligibleInstanceIds = new Set(
        peersFor(providers, source, input.modelSelection, (instanceId) =>
          resolveProjectProviderInstanceEnabled(preferences, input.projectId, instanceId),
        ).map((peer) => peer.instanceId),
      );
      providers = yield* refreshStaleLimits(providers, eligibleInstanceIds, nowMs);
      const [target] = rankLimitFailoverTargets({
        nowMs,
        source,
        modelSelection: input.modelSelection,
        providers,
        eligibleInstanceIds,
        runningThreads: yield* runningThreadsAmong(eligibleInstanceIds),
      });
      if (target === undefined) return input.modelSelection;
      yield* Effect.logInfo("orchestration-v2.limit-failover.launch-moved", {
        projectId: input.projectId,
        sourceInstanceId: sourceId,
        targetInstanceId: target.provider.instanceId,
        remainingPercent: target.remainingPercent,
        runningThreads: target.runningThreads,
      });
      return target.modelSelection;
    },
    (effect, input) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-failover.launch-failed", {
            projectId: input.projectId,
            cause,
          }).pipe(Effect.as(input.modelSelection)),
        ),
      ),
  );

  const attempt = Effect.fn("UsageLimitFailover.attempt")(
    function* (candidate: ProjectionStore.ProjectionLimitRecoveryCandidate) {
      const runId = candidate.latestRunId;
      const resetAt = candidate.usageLimitResetAt;
      if (!runId || !resetAt) return STAY;
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const projection = yield* projections.getThreadProjection(candidate.id);
      const gate = limitFailoverGate({
        nowMs,
        stoppedAtMs: DateTime.toEpochMillis(candidate.latestRunCompletedAt ?? candidate.updatedAt),
        serverStartedAtMs,
        resetAt,
        thread: projection.thread,
        runs: projection.runs,
      });
      if (gate === "wait") return WAIT;
      if (gate === "stay") return STAY;
      const run = projection.runs.find((entry) => entry.id === runId);
      let providers = yield* registry.getProviders;
      const source = providers.find((provider) => provider.instanceId === run?.providerInstanceId);
      if (run === undefined || source === undefined) return STAY;

      const preferences = yield* settings.getSettings;
      const eligibleInstanceIds = new Set<ProviderInstanceId>();
      const enabledForProject = (instanceId: ProviderInstanceId) =>
        resolveProjectProviderInstanceEnabled(preferences, projection.thread.projectId, instanceId);
      const peers = peersFor(providers, source, run.modelSelection, enabledForProject);
      // An account still starting up or signed out, as right after a restart, can come back.
      let peerNotReady = providers.some(
        (peer) =>
          peer.driver === source.driver &&
          peer.instanceId !== source.instanceId &&
          peer.enabled &&
          !isUsable(peer) &&
          enabledForProject(peer.instanceId),
      );
      for (const peer of peers) {
        const plan = yield* Effect.option(
          switches.plan({
            projection,
            targetModelSelection: { ...run.modelSelection, instanceId: peer.instanceId },
          }),
        );
        if (Option.isNone(plan)) {
          peerNotReady = true;
          continue;
        }
        // Only a native resume carries the whole conversation; a handoff summary would not.
        if (plan.value.transition.type !== "restart_and_resume") continue;
        eligibleInstanceIds.add(peer.instanceId);
      }
      if (eligibleInstanceIds.size === 0) {
        yield* Effect.logInfo("orchestration-v2.limit-failover.no-target", {
          threadId: candidate.id,
          sourceInstanceId: source.instanceId,
          candidateInstanceIds: [],
          peerNotReady,
        });
        return (
          peerNotReady
            ? { type: "retry", reason: "Another account of this provider is not ready right now." }
            : {
                type: "stay",
                reason:
                  "No other account of this provider can continue this conversation with its model.",
              }
        ) satisfies LimitFailoverOutcome;
      }
      providers = yield* refreshStaleLimits(providers, eligibleInstanceIds, nowMs);
      const [target] = rankLimitFailoverTargets({
        nowMs,
        source,
        modelSelection: run.modelSelection,
        providers,
        eligibleInstanceIds,
        runningThreads: yield* runningThreadsAmong(eligibleInstanceIds),
      });
      if (target === undefined) {
        yield* Effect.logInfo("orchestration-v2.limit-failover.no-target", {
          threadId: candidate.id,
          sourceInstanceId: source.instanceId,
          candidateInstanceIds: [...eligibleInstanceIds],
        });
        return {
          type: "retry",
          reason: "No other account has enough allowance left for this model right now.",
        } satisfies LimitFailoverOutcome;
      }

      if (source.driver === "claudeAgent") {
        // The move ends the limited session's background work, so it does not hold the sync back.
        const synced = yield* continuation
          .sync({ threadId: candidate.id }, { allowBackgroundWork: true })
          .pipe(
            Effect.as(true),
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.limit-failover.sync-failed", {
                threadId: candidate.id,
                cause,
              }).pipe(Effect.as(false)),
            ),
          );
        if (!synced) {
          return {
            type: "retry",
            reason: "The conversation could not be copied to the other account yet.",
          } satisfies LimitFailoverOutcome;
        }
      }
      // A Stop, Resume at reset, or snooze chosen while the history synced wins over the switch.
      const latest = yield* projections.getThreadProjection(candidate.id);
      if (latest.thread.limitRecovery?.runId === runId || isSnoozed(latest.thread, nowMs)) {
        return STAY;
      }

      const endsBackgroundWork =
        derivePendingBackgroundWork({
          latestRun: latest.runs.findLast((entry) => entry.status !== "queued"),
          providerThreads: latest.providerThreads,
          turnItems: latest.turnItems.filter(
            (item) => item.type !== "subagent" || item.origin !== "app_owned",
          ),
          activeProviderThreadId: latest.thread.activeProviderThreadId,
          runs: latest.runs,
        }).length > 0;
      const sourceName = source.displayName ?? source.instanceId;
      const targetName = target.provider.displayName ?? target.provider.instanceId;
      // A refused move leaves a rejected receipt, so each minute's try needs an id of its own.
      const identity = `${FAILOVER_ID_PREFIX}${candidate.id}:${runId}:${Math.floor(nowMs / RETRY_AFTER_MS)}`;
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(identity),
        messageId: MessageId.make(identity),
        threadId: candidate.id,
        manualContinuationOfRunId: runId,
        modelSelection: target.modelSelection,
        endBackgroundWork: true,
        // A manual continuation resumes natively without a prompt; the notice carries the reason.
        text: "",
        notification: {
          source: { kind: "system" },
          outcome: "updated",
          summary: "Resumed thread",
          detail: `${sourceName} reached its usage limit, which resets in ${formatWait(Date.parse(resetAt) - nowMs)}, so T3 Code moved this thread to ${targetName}.${
            endsBackgroundWork
              ? " Background commands and agents of the old session were ended; restart any the task still needs."
              : ""
          }`,
        },
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "server",
      });
      yield* Effect.logInfo("orchestration-v2.limit-failover.switched", {
        threadId: candidate.id,
        sourceInstanceId: source.instanceId,
        targetInstanceId: target.provider.instanceId,
        remainingPercent: target.remainingPercent,
        runningThreads: target.runningThreads,
        endsBackgroundWork,
      });
      return SWITCHED;
    },
    (effect, candidate) =>
      effect.pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-failover.failed", {
            threadId: candidate.id,
            cause,
          }).pipe(
            Effect.as({
              type: "retry",
              // The cause can name local paths, and guests read thread items; it stays in the log.
              reason: "The move to the other account did not go through.",
            } satisfies LimitFailoverOutcome),
          ),
        ),
      ),
  );

  return UsageLimitFailover.of({ attempt, launchSelection });
});

export const layer = Layer.effect(UsageLimitFailover, make);
