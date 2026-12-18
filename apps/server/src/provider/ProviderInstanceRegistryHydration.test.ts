import * as Deferred from "effect/Deferred";
import {
  DEFAULT_SERVER_SETTINGS,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  SecretProviderId,
  SecretProviderKind,
  ServerSettings,
} from "@t3tools/contracts";
import { it as effectIt } from "@effect/vitest";
import { describe, expect, it } from "vite-plus/test";
import * as Equal from "effect/Equal";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";

import {
  type DesiredProviderRegistrySettings,
  deriveProviderInstanceConfigMap,
  providerInstanceIdsRequiringSettle,
  runProviderRegistryReconcileWorker,
} from "./ProviderInstanceRegistryHydration.ts";

const decodeServerSettings = Schema.decodeSync(ServerSettings);

const deriveWithGate = (enabled: boolean) =>
  deriveProviderInstanceConfigMap(
    decodeServerSettings({
      claudeCrossAccountContinuationEnabled: enabled,
      providerInstances: {
        claude_work: {
          driver: "claudeAgent",
          config: {
            configDirPath: "~/.claude-work",
            crossAccountContinuationEnabled: !enabled,
          },
        },
        claude_empty: { driver: "claudeAgent" },
        claude_personal: {
          driver: "claudeAgent",
          config: {
            configDirPath: "~/.claude-personal",
          },
        },
        codex_work: {
          driver: "codex",
          config: {
            homePath: "~/.codex-work",
          },
        },
      } as unknown as (typeof ServerSettings.Encoded)["providerInstances"],
    }),
  );

const readInjectedGate = (config: unknown): unknown =>
  (config as { readonly crossAccountContinuationEnabled?: unknown })
    .crossAccountContinuationEnabled;

describe("deriveProviderInstanceConfigMap Claude continuation gate", () => {
  it("injects the global value into implicit and every explicit Claude instance", () => {
    const disabled = deriveWithGate(false);
    const enabled = deriveWithGate(true);
    const claudeIds = [
      ProviderInstanceId.make("claudeAgent"),
      ProviderInstanceId.make("claude_work"),
      ProviderInstanceId.make("claude_personal"),
      ProviderInstanceId.make("claude_empty"),
    ];

    for (const instanceId of claudeIds) {
      expect(readInjectedGate(disabled[instanceId]?.config)).toBe(false);
      expect(readInjectedGate(enabled[instanceId]?.config)).toBe(true);
    }
  });

  it("changes Claude entry equality without rebuilding unrelated drivers", () => {
    const disabled = deriveWithGate(false);
    const enabled = deriveWithGate(true);

    expect(
      Equal.equals(
        disabled[ProviderInstanceId.make("claude_work")],
        enabled[ProviderInstanceId.make("claude_work")],
      ),
    ).toBe(false);
    expect(
      Equal.equals(
        disabled[ProviderInstanceId.make("claude_personal")],
        enabled[ProviderInstanceId.make("claude_personal")],
      ),
    ).toBe(false);
    expect(
      Equal.equals(
        disabled[ProviderInstanceId.make("codex_work")],
        enabled[ProviderInstanceId.make("codex_work")],
      ),
    ).toBe(true);
  });
});

effectIt.effect(
  "coalesces changes and closes only affected idle V2 instances under the rebuild barrier",
  () =>
    Effect.gen(function* () {
      const initial = decodeServerSettings({
        providerInstances: { codex: { driver: "codex", config: { binaryPath: "/old" } } },
      });
      const first = decodeServerSettings({
        providerInstances: { codex: { driver: "codex", config: { binaryPath: "/intermediate" } } },
      });
      const latest = decodeServerSettings({
        providerInstances: { codex: { driver: "codex", config: { binaryPath: "/latest" } } },
      });
      const desired = yield* Ref.make<DesiredProviderRegistrySettings>({
        settings: first,
        version: 1,
      });
      const checked = yield* Deferred.make<void>();
      const settled = yield* Deferred.make<void>();
      const applied = yield* Deferred.make<void>();
      const closeIds: string[][] = [];
      let exclusive = false;
      yield* runProviderRegistryReconcileWorker({
        desired,
        initialAppliedVersion: 0,
        initialAppliedConfigMap: deriveProviderInstanceConfigMap(initial),
        lifecycle: {
          register: () => Effect.void,
          canRebuild: (ids) =>
            Effect.gen(function* () {
              expect([...ids]).toEqual([ProviderInstanceId.make("codex")]);
              yield* Deferred.succeed(checked, undefined);
              yield* Deferred.await(settled);
              return true;
            }),
          closeInstances: (ids) =>
            Effect.sync(() => {
              expect(exclusive).toBe(true);
              closeIds.push([...ids]);
            }),
        },
        rebuildBarrier: {
          withRebuild: (effect) =>
            Effect.sync(() => {
              exclusive = true;
            }).pipe(
              Effect.andThen(effect),
              Effect.ensuring(
                Effect.sync(() => {
                  exclusive = false;
                }),
              ),
            ),
        },
        mutator: {
          reloadSecrets: () => Effect.void,
          reconcile: (map) =>
            Effect.gen(function* () {
              expect(exclusive).toBe(true);
              expect(map).toEqual(deriveProviderInstanceConfigMap(latest));
              yield* Deferred.succeed(applied, undefined);
            }),
        },
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(checked);
      expect(closeIds).toEqual([]);
      yield* Ref.set(desired, { settings: latest, version: 2 });
      yield* Deferred.succeed(settled, undefined);
      yield* Deferred.await(applied);
      expect(closeIds).toEqual([["codex"]]);
    }),
);

it.each([false, true])(
  "rebuilds instances on an MCP server edit or sign-in without embedding secrets (explicit empty config: %s)",
  (explicit) => {
    const settings = (token: string) =>
      decodeServerSettings({
        ...(explicit
          ? { providerInstances: { [ProviderInstanceId.make("codex")]: { driver: "codex" } } }
          : {}),
        mcpServers: {
          remote: {
            transport: {
              type: "http",
              url: "https://remote.example/mcp",
              headers: [{ name: "Authorization", value: token, sensitive: true }],
              t3OAuth: {},
            },
          },
        },
      });
    const before = deriveProviderInstanceConfigMap(settings("before-secret"));
    const after = deriveProviderInstanceConfigMap(settings("after-secret"));
    expect([...providerInstanceIdsRequiringSettle(before, after)]).toContain("codex");
    expect(JSON.stringify(after)).not.toContain("after-secret");
    const signedIn = deriveProviderInstanceConfigMap(settings("after-secret"), new Set(["remote"]));
    expect([...providerInstanceIdsRequiringSettle(after, signedIn)]).toContain("codex");
    // The same servers and sign-ins leave every instance alone.
    expect([
      ...providerInstanceIdsRequiringSettle(
        after,
        deriveProviderInstanceConfigMap(settings("after-secret")),
      ),
    ]).toEqual([]);
  },
);

it("keeps an instance's sessions when only its label, usage access or model list changes", () => {
  const derive = (entry: object) =>
    deriveProviderInstanceConfigMap(
      decodeServerSettings({
        providerInstances: { codex_work: { driver: "codex", config: {}, ...entry } },
      }),
    );
  const before = derive({});
  expect([
    ...providerInstanceIdsRequiringSettle(
      before,
      derive({ displayName: "Work", usageAccess: "allowed" }),
    ),
  ]).toEqual([]);
  expect([
    ...providerInstanceIdsRequiringSettle(
      before,
      derive({ config: { customModels: ["o9-mini"] } }),
    ),
  ]).toEqual([]);
  expect([
    ...providerInstanceIdsRequiringSettle(
      before,
      derive({ config: { homePath: "~/.codex-work" } }),
    ),
  ]).toEqual(["codex_work"]);
});

const projectId = ProjectId.make("project-a");
const instanceId = ProviderInstanceId.make("codex_work");

function settingsWith(overrides: Partial<ServerSettings>): ServerSettings {
  return { ...DEFAULT_SERVER_SETTINGS, ...overrides };
}

describe("deriveProviderInstanceConfigMap", () => {
  it("turns a machine-disabled instance on when a project enables it", () => {
    const settings = settingsWith({
      providerInstances: {
        [instanceId]: { driver: ProviderDriverKind.make("codex"), enabled: false },
      },
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [instanceId]: { enabled: true } } },
      },
    });

    const merged = deriveProviderInstanceConfigMap(settings);

    expect(merged[instanceId]).toMatchObject({
      driver: ProviderDriverKind.make("codex"),
      enabled: true,
    });
  });

  it("ignores a project override that disables an instance, leaving the machine's config in charge", () => {
    const settings = settingsWith({
      providerInstances: {
        [instanceId]: { driver: ProviderDriverKind.make("codex"), enabled: true },
      },
      projectSettingsOverrides: {
        [projectId]: { providerInstances: { [instanceId]: { enabled: false } } },
      },
    });

    const merged = deriveProviderInstanceConfigMap(settings);

    expect(merged[instanceId]).toMatchObject(settings.providerInstances[instanceId]!);
  });
});

effectIt.effect.each([
  { from: undefined, to: "Personal", reloads: 1 },
  { from: "Personal", to: "Personal", reloads: 0 },
  // A label is not read by any vault, so renaming a provider retries nothing.
  { from: "Personal", to: "Renamed", reloads: 0 },
])("retries unreadable secrets only when a secret provider changes ($from -> $to)", (row) =>
  Effect.gen(function* () {
    const settings = (label: string | undefined) =>
      decodeServerSettings(
        label === undefined
          ? {}
          : {
              secretProviders: {
                [SecretProviderId.make("personal")]: {
                  kind: SecretProviderKind.make("one_password"),
                  label,
                  config: { account: "my" },
                },
              },
            },
      );
    const initial = settings(row.from);
    const target = settings(row.to);
    const desired = yield* Ref.make<DesiredProviderRegistrySettings>({
      settings: target,
      version: 1,
    });
    // The reload runs after the barrier, so a second unchanged pass marks the first one done.
    const secondPass = yield* Deferred.make<void>();
    let passes = 0;
    let reloads = 0;
    yield* runProviderRegistryReconcileWorker({
      desired,
      initialAppliedVersion: 0,
      initialAppliedConfigMap: deriveProviderInstanceConfigMap(initial),
      initialAppliedSettings: initial,
      lifecycle: {
        register: () => Effect.void,
        canRebuild: () => Effect.succeed(true),
        closeInstances: () => Effect.void,
      },
      rebuildBarrier: {
        withRebuild: (effect) =>
          Effect.suspend(() =>
            ++passes === 1
              ? effect.pipe(Effect.tap(() => Ref.set(desired, { settings: target, version: 2 })))
              : Deferred.succeed(secondPass, undefined).pipe(Effect.andThen(effect)),
          ),
      },
      mutator: {
        reconcile: () => Effect.void,
        reloadSecrets: () => Effect.sync(() => void reloads++),
      },
    }).pipe(Effect.forkScoped);
    yield* Deferred.await(secondPass);
    expect(reloads).toBe(row.reloads);
  }),
);
