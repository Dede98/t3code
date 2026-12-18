import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitFailover from "./UsageLimitFailover.ts";
import { routineSpan } from "@t3tools/shared/observability";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const NOT_MOVED = "Not moved to another account";

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const failover = yield* UsageLimitFailover.UsageLimitFailover;
  // A limit stop is judged until it moves or cannot; a restart judges pending ones again.
  let judgedFailovers = new Set<string>();
  // Stops whose move may still work later, by when to try next. They are not armed meanwhile:
  // an armed thread waits for its reset and is never moved.
  let failoverRetries = new Map<
    string,
    { readonly atMs: number; readonly reason: string | undefined }
  >();
  const due = DueHint.make();
  yield* forkParked(
    Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    const preferences = yield* settings.getSettings;
    const failoverEnabled = preferences.failoverLimitedThreads;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads || failoverEnabled,
      snooze: preferences.snoozeLimitedThreads,
    });
    const pendingFailovers = new Set<string>();
    let acted = false;
    let nextRetryMs = Infinity;
    for (const thread of candidates) {
      let autoResume = preferences.autoResumeLimitedThreads;
      const armed =
        thread.limitRecovery?.runId === thread.latestRunId &&
        thread.limitRecovery?.resetAt === thread.usageLimitResetAt;
      if (failoverEnabled && !armed) {
        const key = `${thread.id}:${thread.latestRunId}:${thread.usageLimitResetAt}`;
        pendingFailovers.add(key);
        if (!judgedFailovers.has(key)) {
          const earlier = failoverRetries.get(key);
          if (earlier !== undefined && earlier.atMs > nowMs) {
            nextRetryMs = Math.min(nextRetryMs, earlier.atMs);
            continue;
          }
          const outcome = yield* failover.attempt(thread);
          // The note of an earlier try says T3 Code keeps trying, so the end of the tries shows too.
          const note =
            outcome.type === "retry"
              ? outcome.reason === undefined
                ? undefined
                : {
                    title: NOT_MOVED,
                    message: `${outcome.reason} T3 Code keeps trying for up to an hour after the limit.`,
                  }
              : outcome.type === "switched"
                ? earlier?.reason === undefined
                  ? undefined
                  : { title: "Moved to another account", message: "A later try went through." }
                : outcome.reason !== undefined
                  ? { title: NOT_MOVED, message: outcome.reason }
                  : earlier?.reason === undefined
                    ? undefined
                    : {
                        title: NOT_MOVED,
                        message: `${earlier.reason} T3 Code stopped trying to move this thread.`,
                      };
          if (note !== undefined && thread.latestRunId) {
            yield* orchestrator.noteLimitFailover({
              threadId: thread.id,
              runId: thread.latestRunId,
              ...note,
            });
          }
          if (outcome.type === "retry") {
            const atMs = nowMs + UsageLimitFailover.RETRY_AFTER_MS;
            failoverRetries.set(key, { atMs, reason: outcome.reason ?? earlier?.reason });
            nextRetryMs = Math.min(nextRetryMs, atMs);
            continue;
          }
          acted = true;
          // A wait is judged again until the arm below lands.
          if (outcome.type !== "wait") judgedFailovers.add(key);
          if (outcome.type === "switched") continue;
          if (outcome.type === "wait") autoResume = true;
        }
      }
      const command = limitRecoveryCommand(
        thread,
        autoResume,
        nowMs,
        preferences.snoozeLimitedThreads,
      );
      if (command === null) continue;
      acted = true;
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    judgedFailovers = new Set([...judgedFailovers].filter((key) => pendingFailovers.has(key)));
    failoverRetries = new Map(
      [...failoverRetries].filter(
        ([key]) => pendingFailovers.has(key) && !judgedFailovers.has(key),
      ),
    );
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    yield* due.record(readVersion, Math.min(wakeAt ?? Infinity, nextRetryMs), nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
