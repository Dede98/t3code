import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { CodexSettings } from "@t3tools/contracts";
import {
  CodexShadowHomeEntryConflictError,
  CodexShadowHomePathConflictError,
  materializeCodexShadowHome,
  resolveCodexHomeLayout,
} from "./CodexHomeLayout.ts";
import { symlinksSupported } from "@t3tools/shared/testing/symlinks";
const decodeCodexSettingsValue = Schema.decodeSync(CodexSettings);

const decodeCodexSettings = (input: {
  readonly enabled?: boolean;
  readonly homePath?: string;
  readonly shadowHomePath?: string;
  readonly customModels?: readonly string[];
  readonly binaryPath?: string;
}): CodexSettings => decodeCodexSettingsValue(input);

const makeTempDir = Effect.fn("CodexHomeLayout.test.makeTempDir")(function* (prefix: string) {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* fileSystem.makeTempDirectoryScoped({ prefix });
});

const writeTextFile = Effect.fn("CodexHomeLayout.test.writeTextFile")(function* (
  filePath: string,
  contents: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  yield* fileSystem.makeDirectory(path.dirname(filePath), { recursive: true });
  yield* fileSystem.writeFileString(filePath, contents);
});

it.layer(NodeServices.layer)("CodexHomeLayout", (it) => {
  describe("resolveCodexHomeLayout", () => {
    it.effect("uses the shared home for continuation and the shadow home for runtime", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const sharedHome = yield* makeTempDir("t3code-codex-shared-");
        const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
        const shadowHome = path.join(shadowRoot, "shadow");

        const config = decodeCodexSettings({
          homePath: sharedHome,
          shadowHomePath: shadowHome,
        });
        const layout = yield* resolveCodexHomeLayout(config);

        expect(layout).toMatchObject({
          mode: "authOverlay",
          sharedHomePath: sharedHome,
          effectiveHomePath: shadowHome,
          continuationKey: `codex:home:${sharedHome}`,
        });
      }),
    );
  });

  describe("materializeCodexShadowHome", () => {
    it.effect.skipIf(!symlinksSupported)(
      "shares memory writes and atomic replacements across two shadow accounts",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const root = yield* makeTempDir("t3code-codex-memory-");
          const sharedHome = path.join(root, "shared");
          const firstHome = path.join(root, "first");
          const secondHome = path.join(root, "second");
          yield* writeTextFile(path.join(firstHome, "auth.json"), "first-account");
          yield* writeTextFile(path.join(secondHome, "auth.json"), "second-account");
          const layouts = yield* Effect.forEach([firstHome, secondHome], (shadowHomePath) =>
            resolveCodexHomeLayout(decodeCodexSettings({ homePath: sharedHome, shadowHomePath })),
          );

          // Start from a home without a memories directory, as on first use.
          yield* Effect.forEach(layouts, materializeCodexShadowHome, { concurrency: "unbounded" });
          const sharedMemories = path.join(sharedHome, "memories");
          for (const home of [firstHome, secondHome]) {
            expect(yield* fileSystem.readLink(path.join(home, "memories"))).toBe(sharedMemories);
          }

          yield* writeTextFile(path.join(firstHome, "memories", "MEMORY.md"), "first memory");
          expect(
            yield* fileSystem.readFileString(path.join(secondHome, "memories", "MEMORY.md")),
          ).toBe("first memory");
          yield* writeTextFile(
            path.join(secondHome, "memories", "rollout_summaries", "entry.md"),
            "supporting evidence",
          );
          expect(
            yield* fileSystem.readFileString(
              path.join(sharedMemories, "rollout_summaries", "entry.md"),
            ),
          ).toBe("supporting evidence");

          yield* writeTextFile(path.join(sharedMemories, "memory_summary.md"), "old summary");
          yield* writeTextFile(path.join(firstHome, "memories", "summary.next"), "new summary");
          yield* fileSystem.rename(
            path.join(firstHome, "memories", "summary.next"),
            path.join(firstHome, "memories", "memory_summary.md"),
          );
          yield* Effect.forEach(layouts, materializeCodexShadowHome);
          for (const home of [sharedHome, firstHome, secondHome]) {
            expect(
              yield* fileSystem.readFileString(path.join(home, "memories", "memory_summary.md")),
            ).toBe("new summary");
          }
          expect(yield* fileSystem.readFileString(path.join(firstHome, "auth.json"))).toBe(
            "first-account",
          );
          expect(yield* fileSystem.readFileString(path.join(secondHome, "auth.json"))).toBe(
            "second-account",
          );
          expect(
            (yield* fileSystem.readLink(path.join(firstHome, "auth.json")).pipe(Effect.result))
              ._tag,
          ).toBe("Failure");
          expect(
            (yield* fileSystem.readLink(path.join(secondHome, "auth.json")).pipe(Effect.result))
              ._tag,
          ).toBe("Failure");
        }),
    );

    it.effect.each(["populated directory", "empty directory", "file"] as const)(
      "preserves a legacy memories %s and reports the conflict before changing the home",
      (entryKind) =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const root = yield* makeTempDir("t3code-codex-memory-conflict-");
          const sharedHome = path.join(root, "shared");
          const shadowHome = path.join(root, "shadow");
          const localMemories = path.join(shadowHome, "memories");
          yield* writeTextFile(path.join(sharedHome, "memories", "MEMORY.md"), "shared memory");
          yield* writeTextFile(path.join(shadowHome, "auth.json"), "private auth");
          if (entryKind === "file") {
            yield* writeTextFile(localMemories, "local file");
          } else {
            yield* fileSystem.makeDirectory(localMemories);
            if (entryKind === "populated directory") {
              yield* writeTextFile(path.join(localMemories, "MEMORY.md"), "local memory");
            }
          }
          const before = yield* fileSystem.readDirectory(shadowHome);
          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );
          const error = yield* materializeCodexShadowHome(layout).pipe(Effect.flip);

          expect(error).toBeInstanceOf(CodexShadowHomeEntryConflictError);
          expect(error).toMatchObject({
            entryName: "memories",
            linkPath: localMemories,
            targetPath: path.join(sharedHome, "memories"),
          });
          expect(error.message).toContain("Stop Codex sessions");
          expect(error.message).toContain("back up and reconcile");
          expect(yield* fileSystem.readDirectory(shadowHome)).toEqual(before);
          expect(yield* fileSystem.exists(path.join(sharedHome, "sessions"))).toBe(false);
          expect(
            yield* fileSystem.readFileString(path.join(sharedHome, "memories", "MEMORY.md")),
          ).toBe("shared memory");
          expect(yield* fileSystem.readFileString(path.join(shadowHome, "auth.json"))).toBe(
            "private auth",
          );
          if (entryKind === "file") {
            expect(yield* fileSystem.readFileString(localMemories)).toBe("local file");
          } else if (entryKind === "populated directory") {
            expect(yield* fileSystem.readFileString(path.join(localMemories, "MEMORY.md"))).toBe(
              "local memory",
            );
          } else {
            expect(yield* fileSystem.readDirectory(localMemories)).toEqual([]);
          }
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "keeps Finder metadata local across repeated shadow home setup",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowHome = yield* makeTempDir("t3code-codex-shadow-");
          const sharedMetadata = path.join(sharedHome, ".DS_Store");
          const shadowMetadata = path.join(shadowHome, ".DS_Store");

          yield* writeTextFile(sharedMetadata, "shared Finder metadata");
          yield* writeTextFile(shadowMetadata, "shadow Finder metadata");
          yield* writeTextFile(path.join(shadowHome, "auth.json"), '{"shadow":true}\n');
          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({ homePath: sharedHome, shadowHomePath: shadowHome }),
          );

          yield* materializeCodexShadowHome(layout);
          expect(yield* fileSystem.readFileString(shadowMetadata)).toBe("shadow Finder metadata");
          yield* fileSystem.remove(shadowMetadata);
          yield* materializeCodexShadowHome(layout);
          expect(yield* fileSystem.exists(shadowMetadata)).toBe(false);

          yield* writeTextFile(shadowMetadata, "shadow Finder metadata");
          yield* materializeCodexShadowHome(layout);
          yield* materializeCodexShadowHome(layout);

          expect(yield* fileSystem.readFileString(sharedMetadata)).toBe("shared Finder metadata");
          expect(yield* fileSystem.readFileString(shadowMetadata)).toBe("shadow Finder metadata");
          expect(yield* fileSystem.readFileString(path.join(shadowHome, "auth.json"))).toBe(
            '{"shadow":true}\n',
          );
          expect(yield* fileSystem.readLink(path.join(shadowHome, "sessions"))).toBe(
            path.join(sharedHome, "sessions"),
          );
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "materializes a shadow home with shared state links and private auth",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");

          yield* fileSystem.makeDirectory(path.join(sharedHome, "sessions"));
          yield* writeTextFile(path.join(sharedHome, "config.toml"), 'model = "gpt-5-codex"\n');
          yield* writeTextFile(path.join(sharedHome, "AGENTS.md"), "Global Codex instructions");
          yield* writeTextFile(
            path.join(sharedHome, "AGENTS.override.md"),
            "Global Codex override",
          );
          yield* writeTextFile(
            path.join(sharedHome, "skills", "example", "SKILL.md"),
            "Codex skill",
          );
          yield* writeTextFile(
            path.join(sharedHome, "models_cache.json"),
            '{"models":["shared"]}\n',
          );
          yield* writeTextFile(path.join(sharedHome, "auth.json"), '{"shared":true}\n');
          yield* writeTextFile(path.join(sharedHome, "auth.lock"), "");
          yield* writeTextFile(path.join(sharedHome, "auth.json.lock"), "");
          yield* fileSystem.makeDirectory(shadowHome, { recursive: true });
          yield* writeTextFile(path.join(shadowHome, "auth.json"), '{"shadow":true}\n');
          yield* writeTextFile(path.join(shadowHome, "auth.lock"), "");
          yield* writeTextFile(path.join(shadowHome, "auth.json.lock"), "");
          yield* fileSystem.symlink(
            path.join(sharedHome, "models_cache.json"),
            path.join(shadowHome, "models_cache.json"),
          );

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);

          const sessionsTarget = yield* fileSystem.readLink(path.join(shadowHome, "sessions"));
          const configTarget = yield* fileSystem.readLink(path.join(shadowHome, "config.toml"));
          const mcpOauthLocksTarget = yield* fileSystem.readLink(
            path.join(shadowHome, "mcp-oauth-locks"),
          );
          const modelsCacheExists = yield* fileSystem.exists(
            path.join(shadowHome, "models_cache.json"),
          );
          const authLinkResult = yield* fileSystem
            .readLink(path.join(shadowHome, "auth.json"))
            .pipe(Effect.result);
          const authContents = yield* fileSystem.readFileString(path.join(shadowHome, "auth.json"));
          const authLockLinkResult = yield* fileSystem
            .readLink(path.join(shadowHome, "auth.lock"))
            .pipe(Effect.result);
          const authJsonLockLinkResult = yield* fileSystem
            .readLink(path.join(shadowHome, "auth.json.lock"))
            .pipe(Effect.result);

          expect(sessionsTarget).toBe(path.join(sharedHome, "sessions"));
          expect(configTarget).toBe(path.join(sharedHome, "config.toml"));
          expect(yield* fileSystem.readFileString(path.join(shadowHome, "AGENTS.md"))).toBe(
            "Global Codex instructions",
          );
          expect(
            yield* fileSystem.readFileString(path.join(shadowHome, "AGENTS.override.md")),
          ).toBe("Global Codex override");
          yield* fileSystem.writeFileString(
            path.join(shadowHome, "skills", "example", "SKILL.md"),
            "Updated Codex skill",
          );
          expect(
            yield* fileSystem.readFileString(
              path.join(sharedHome, "skills", "example", "SKILL.md"),
            ),
          ).toBe("Updated Codex skill");
          expect(mcpOauthLocksTarget).toBe(path.join(sharedHome, "mcp-oauth-locks"));
          expect(modelsCacheExists).toBe(false);
          expect(authLinkResult._tag).toBe("Failure");
          expect(authContents).toContain("shadow");
          expect(authLockLinkResult._tag).toBe("Failure");
          expect(authJsonLockLinkResult._tag).toBe("Failure");
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "keeps originator-partitioned models cache files private to each home",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");
          const sharedDesktopCache = path.join(sharedHome, "models_cache.codex_work_desktop.json");
          const shadowDesktopCache = path.join(shadowHome, "models_cache.codex_work_desktop.json");
          const sharedWorkCache = path.join(sharedHome, "models_cache.codex_work_cca.json");
          const shadowWorkCache = path.join(shadowHome, "models_cache.codex_work_cca.json");
          const sharedOrbitCache = path.join(sharedHome, "models_cache.orbit_cca_desktop.json");
          const shadowOrbitCache = path.join(shadowHome, "models_cache.orbit_cca_desktop.json");

          yield* writeTextFile(path.join(sharedHome, "config.toml"), 'model = "gpt-5-codex"\n');
          yield* writeTextFile(sharedDesktopCache, '{"owner":"shared-desktop"}\n');
          yield* writeTextFile(shadowDesktopCache, '{"owner":"shadow-desktop"}\n');
          yield* writeTextFile(sharedWorkCache, '{"owner":"shared-work"}\n');
          yield* writeTextFile(sharedOrbitCache, '{"owner":"shared-orbit"}\n');
          yield* fileSystem.symlink(sharedWorkCache, shadowWorkCache);

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);
          yield* materializeCodexShadowHome(layout);

          const desktopCacheLinkResult = yield* fileSystem
            .readLink(shadowDesktopCache)
            .pipe(Effect.result);

          expect(yield* fileSystem.readFileString(sharedDesktopCache)).toBe(
            '{"owner":"shared-desktop"}\n',
          );
          expect(yield* fileSystem.readFileString(shadowDesktopCache)).toBe(
            '{"owner":"shadow-desktop"}\n',
          );
          expect(desktopCacheLinkResult._tag).toBe("Failure");
          expect(yield* fileSystem.exists(shadowWorkCache)).toBe(false);
          expect(yield* fileSystem.readFileString(sharedWorkCache)).toBe(
            '{"owner":"shared-work"}\n',
          );
          expect(yield* fileSystem.exists(shadowOrbitCache)).toBe(false);
          expect(yield* fileSystem.readLink(path.join(shadowHome, "config.toml"))).toBe(
            path.join(sharedHome, "config.toml"),
          );
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "replaces a Codex-created local sqlite maintenance lock with the shared lock",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");
          const sharedLock = path.join(sharedHome, ".sqlite-maintenance.lock");
          const shadowLock = path.join(shadowHome, ".sqlite-maintenance.lock");

          yield* writeTextFile(sharedLock, "");
          yield* writeTextFile(shadowLock, "");

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);

          expect(yield* fileSystem.readLink(shadowLock)).toBe(sharedLock);
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "replaces Codex-created local MCP OAuth locks with the shared lock directory",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");
          const sharedLocks = path.join(sharedHome, "mcp-oauth-locks");
          const shadowLocks = path.join(shadowHome, "mcp-oauth-locks");

          yield* writeTextFile(path.join(sharedLocks, "file-store.lock"), "");
          yield* writeTextFile(path.join(shadowLocks, "file-store.lock"), "");

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);

          const locksTarget = yield* fileSystem.readLink(shadowLocks);
          const sharedLockExists = yield* fileSystem.exists(
            path.join(sharedLocks, "file-store.lock"),
          );

          expect(locksTarget).toBe(sharedLocks);
          expect(sharedLockExists).toBe(true);
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "shares local thread writer locks once no writer still holds one",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");
          const shadowLocks = path.join(shadowHome, "thread-writer-locks");
          const threadLock = path.join(shadowLocks, "019a0000-0000-7000-8000-000000000000.lock");

          yield* writeTextFile(path.join(shadowLocks, ".coordination.lock"), "");
          yield* writeTextFile(path.join(shadowLocks, ".DS_Store"), "");
          yield* writeTextFile(threadLock, "");

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);
          expect(yield* fileSystem.exists(threadLock)).toBe(true);

          yield* fileSystem.remove(threadLock);
          yield* materializeCodexShadowHome(layout);
          expect(yield* fileSystem.readLink(shadowLocks)).toBe(
            path.join(sharedHome, "thread-writer-locks"),
          );
        }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "accepts Codex-created shadow-local runtime directories",
      () =>
        Effect.gen(function* () {
          const fileSystem = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");

          yield* fileSystem.makeDirectory(path.join(sharedHome, "log"));
          yield* fileSystem.makeDirectory(path.join(sharedHome, "tmp"));
          yield* writeTextFile(path.join(sharedHome, "config.toml"), 'model = "gpt-5-codex"\n');
          yield* writeTextFile(path.join(shadowHome, "auth.json"), '{"shadow":true}\n');
          yield* fileSystem.makeDirectory(path.join(shadowHome, "log"), { recursive: true });
          yield* fileSystem.makeDirectory(path.join(shadowHome, "tmp"), { recursive: true });

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          yield* materializeCodexShadowHome(layout);

          const configTarget = yield* fileSystem.readLink(path.join(shadowHome, "config.toml"));
          const logLinkResult = yield* fileSystem
            .readLink(path.join(shadowHome, "log"))
            .pipe(Effect.result);
          const tmpLinkResult = yield* fileSystem
            .readLink(path.join(shadowHome, "tmp"))
            .pipe(Effect.result);

          expect(configTarget).toBe(path.join(sharedHome, "config.toml"));
          expect(logLinkResult._tag).toBe("Failure");
          expect(tmpLinkResult._tag).toBe("Failure");
        }),
    );

    it.effect("rejects shadow homes that point at the shared home", () =>
      Effect.gen(function* () {
        const sharedHome = yield* makeTempDir("t3code-codex-shared-");
        const layout = yield* resolveCodexHomeLayout(
          decodeCodexSettings({
            homePath: sharedHome,
            shadowHomePath: sharedHome,
          }),
        );

        const error = yield* materializeCodexShadowHome(layout).pipe(Effect.flip);

        expect(error).toBeInstanceOf(CodexShadowHomePathConflictError);
        expect(error).toMatchObject({
          sharedHomePath: sharedHome,
          effectiveHomePath: sharedHome,
        });
        expect(error.message).toBe(
          `Codex shadow home path '${sharedHome}' must be different from the shared home path '${sharedHome}'.`,
        );
      }),
    );

    it.effect.skipIf(!symlinksSupported)(
      "rejects shared entries that already exist in the shadow home as real files",
      () =>
        Effect.gen(function* () {
          const path = yield* Path.Path;
          const sharedHome = yield* makeTempDir("t3code-codex-shared-");
          const shadowRoot = yield* makeTempDir("t3code-codex-shadow-root-");
          const shadowHome = path.join(shadowRoot, "shadow");
          yield* writeTextFile(path.join(sharedHome, "config.toml"), 'model = "gpt-5-codex"\n');
          yield* writeTextFile(path.join(shadowHome, "config.toml"), 'model = "local"\n');

          const layout = yield* resolveCodexHomeLayout(
            decodeCodexSettings({
              homePath: sharedHome,
              shadowHomePath: shadowHome,
            }),
          );

          const error = yield* materializeCodexShadowHome(layout).pipe(Effect.flip);

          expect(error).toBeInstanceOf(CodexShadowHomeEntryConflictError);
          expect(error).toMatchObject({
            sharedHomePath: sharedHome,
            effectiveHomePath: shadowHome,
            entryName: "config.toml",
            linkPath: path.join(shadowHome, "config.toml"),
            targetPath: path.join(sharedHome, "config.toml"),
          });
          expect(error.message).toBe(
            `Cannot create Codex shadow home entry 'config.toml' because '${path.join(shadowHome, "config.toml")}' already exists and is not a symlink.`,
          );
        }),
    );
  });
});
