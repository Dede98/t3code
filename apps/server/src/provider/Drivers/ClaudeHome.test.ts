import * as NodeOS from "node:os";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { CLAUDE_SESSION_STORE_CONTINUATION_KEY } from "../ClaudeSessionStore.ts";

import {
  claudeLocalSettingsDirectory,
  makeClaudeCapabilitiesCacheKey,
  makeClaudeContinuationGroupKey,
  makeClaudeEnvironment,
  makeClaudeThreadContinuationGroupKey,
  resolveClaudeConfigDirPath,
  mergeClaudeProcessEnvironment,
  resolveClaudeHomePath,
  resolveClaudeTranscriptDirPath,
} from "./ClaudeHome.ts";

it.layer(NodeServices.layer)("ClaudeHome", (it) => {
  it.effect("finds the main checkout from a worktree whose name holds a line separator", () =>
    Effect.gen(function* () {
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const repo = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-local-" });
      const worktree = path.join(repo, ".claude", "worktrees", "feature\u2028tools");
      const worktreeGitDir = path.join(repo, ".git", "worktrees", "feature\u2028tools");
      yield* fileSystem.makeDirectory(worktree, { recursive: true });
      yield* fileSystem.makeDirectory(worktreeGitDir, { recursive: true });
      yield* fileSystem.writeFileString(path.join(worktree, ".git"), `gitdir: ${worktreeGitDir}\n`);
      yield* fileSystem.writeFileString(path.join(worktreeGitDir, "commondir"), "../..\n");

      expect(yield* claudeLocalSettingsDirectory(worktree)).toBe(repo);
    }).pipe(Effect.provideService(HostProcess.Platform, "linux")),
  );

  describe("Claude home resolution", () => {
    it.effect(
      "shares the native memory root while keeping account and continuation identities private",
      () =>
        Effect.gen(function* () {
          const path = yield* Path.Path;
          const baseEnv = { HOME: NodeOS.homedir(), KEEP: "unchanged" };
          const first = {
            configDirPath: "~/.claude-a",
            homePath: "",
            sharedHomePath: "~/.claude-shared",
          };
          const second = { ...first, configDirPath: "~/.claude-b" };
          const firstEnv = yield* makeClaudeEnvironment(first, baseEnv);
          const secondEnv = yield* makeClaudeEnvironment(second, baseEnv);

          expect(firstEnv.CLAUDE_CODE_REMOTE_MEMORY_DIR).toBe(
            path.join(NodeOS.homedir(), ".claude-shared"),
          );
          expect(secondEnv.CLAUDE_CODE_REMOTE_MEMORY_DIR).toBe(
            firstEnv.CLAUDE_CODE_REMOTE_MEMORY_DIR,
          );
          expect(firstEnv.CLAUDE_CONFIG_DIR).not.toBe(secondEnv.CLAUDE_CONFIG_DIR);
          expect(firstEnv.HOME).toBe(baseEnv.HOME);
          expect(firstEnv.KEEP).toBe("unchanged");
          expect(baseEnv).not.toHaveProperty("CLAUDE_CODE_REMOTE_MEMORY_DIR");
          expect(yield* makeClaudeContinuationGroupKey(first, baseEnv)).not.toBe(
            yield* makeClaudeContinuationGroupKey(second, baseEnv),
          );
        }),
    );

    it.effect("clears the memory override without changing default account lookup", () =>
      Effect.gen(function* () {
        const config = { configDirPath: "", homePath: "", sharedHomePath: "~/.claude-shared" };
        const baseEnv = { HOME: NodeOS.homedir() };
        const shared = yield* makeClaudeEnvironment(config, baseEnv);
        expect(shared.CLAUDE_CONFIG_DIR).toBeUndefined();
        expect(shared.CLAUDE_CODE_REMOTE_MEMORY_DIR).toBeDefined();
        expect(yield* makeClaudeEnvironment({ ...config, sharedHomePath: "" }, baseEnv)).toBe(
          baseEnv,
        );
      }),
    );

    it.effect("prefers the configured memory root and expands an inherited fallback", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const config = { configDirPath: "", homePath: "", sharedHomePath: "~/.claude-shared" };
        const baseEnv = { CLAUDE_CODE_REMOTE_MEMORY_DIR: "~/.claude-inherited" };
        expect((yield* makeClaudeEnvironment(config, baseEnv)).CLAUDE_CODE_REMOTE_MEMORY_DIR).toBe(
          path.join(NodeOS.homedir(), ".claude-shared"),
        );
        expect(
          (yield* makeClaudeEnvironment({ ...config, sharedHomePath: "" }, baseEnv))
            .CLAUDE_CODE_REMOTE_MEMORY_DIR,
        ).toBe(path.join(NodeOS.homedir(), ".claude-inherited"));
      }),
    );

    it.effect("treats empty, ~/.claude, and the expanded default as the same Claude home", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const resolved = path.resolve(path.join(NodeOS.homedir(), ".claude"));

        expect(yield* resolveClaudeHomePath({ homePath: "" })).toBe(resolved);
        expect(yield* resolveClaudeHomePath({ homePath: "~/.claude" })).toBe(resolved);
        expect(yield* resolveClaudeHomePath({ homePath: resolved })).toBe(resolved);
        expect(yield* resolveClaudeTranscriptDirPath({ configDirPath: "", homePath: "" })).toBe(
          path.join(resolved, "projects"),
        );
        expect(yield* makeClaudeEnvironment({ configDirPath: "", homePath: "" })).toBe(process.env);

        const key = `claude:home:${resolved}`;
        for (const config of [
          { configDirPath: "", homePath: "" },
          { configDirPath: "", homePath: "~/.claude" },
          { configDirPath: "", homePath: resolved },
          { configDirPath: "~/.claude", homePath: "" },
        ]) {
          expect(yield* makeClaudeContinuationGroupKey(config)).toBe(key);
        }
        expect(
          yield* makeClaudeContinuationGroupKey(
            { configDirPath: "", homePath: "" },
            { CLAUDE_CONFIG_DIR: "~/.claude" },
          ),
        ).toBe(key);
      }),
    );

    it.effect("uses legacy Claude home paths as CLAUDE_CONFIG_DIR without overriding HOME", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const homePath = "~/.claude-work";
        const resolved = path.resolve(NodeOS.homedir(), ".claude-work");

        const config = { configDirPath: "", homePath };
        expect(yield* resolveClaudeHomePath(config)).toBe(resolved);
        expect(yield* resolveClaudeTranscriptDirPath(config)).toBe(path.join(resolved, "projects"));
        expect((yield* makeClaudeEnvironment(config)).CLAUDE_CONFIG_DIR).toBe(resolved);
        expect((yield* makeClaudeEnvironment(config)).HOME).toBe(
          (yield* HostProcess.Environment).HOME,
        );
        expect(yield* makeClaudeContinuationGroupKey(config)).toBe(`claude:home:${resolved}`);
        expect(yield* makeClaudeCapabilitiesCacheKey({ binaryPath: "claude", ...config })).toBe(
          `claude\0claude:home:${resolved}\0`,
        );
      }),
    );

    it.effect("uses and expands CLAUDE_CONFIG_DIR for environment and provider identity", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const resolved = path.resolve(NodeOS.homedir(), ".claude-personal");
        const config = { configDirPath: "~/.claude-personal", homePath: "" };

        expect(yield* resolveClaudeConfigDirPath(config)).toBe(resolved);
        expect(yield* resolveClaudeTranscriptDirPath(config)).toBe(path.join(resolved, "projects"));
        expect((yield* makeClaudeEnvironment(config)).CLAUDE_CONFIG_DIR).toBe(resolved);
        expect(yield* makeClaudeContinuationGroupKey(config)).toBe(`claude:home:${resolved}`);
        expect(yield* makeClaudeCapabilitiesCacheKey({ binaryPath: "claude", ...config })).toBe(
          `claude\0claude:home:${resolved}\0`,
        );
      }),
    );

    it.effect("normalizes CLAUDE_CONFIG_DIR supplied through instance environment", () =>
      Effect.gen(function* () {
        const path = yield* Path.Path;
        const resolved = path.resolve(NodeOS.homedir(), ".claude-work");
        const config = { configDirPath: "", homePath: "" };
        const baseEnv = { CLAUDE_CONFIG_DIR: "~/.claude-work" };

        expect(yield* resolveClaudeHomePath(config, baseEnv)).toBe(resolved);
        expect((yield* makeClaudeEnvironment(config, baseEnv)).CLAUDE_CONFIG_DIR).toBe(resolved);
        expect(yield* resolveClaudeTranscriptDirPath(config, baseEnv)).toBe(
          path.join(resolved, "projects"),
        );
        expect(yield* makeClaudeContinuationGroupKey(config, baseEnv)).toBe(
          `claude:home:${resolved}`,
        );
        expect(yield* resolveClaudeHomePath({ homePath: "~/.claude-explicit" }, baseEnv)).toBe(
          path.resolve(NodeOS.homedir(), ".claude-explicit"),
        );
      }),
    );

    it.effect("gives a symlinked Claude home the continuation key of its target", () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fileSystem.realPath(yield* fileSystem.makeTempDirectoryScoped());
        const target = path.join(root, ".claude");
        const link = path.join(root, ".claude-second-account");
        yield* fileSystem.makeDirectory(target);
        yield* fileSystem.symlink(target, link);

        const direct = yield* makeClaudeContinuationGroupKey({
          configDirPath: "",
          homePath: target,
        });
        expect(yield* makeClaudeContinuationGroupKey({ configDirPath: "", homePath: link })).toBe(
          direct,
        );
        expect(yield* makeClaudeContinuationGroupKey({ configDirPath: link, homePath: "" })).toBe(
          direct,
        );
        expect(
          yield* makeClaudeContinuationGroupKey(
            { configDirPath: "", homePath: "" },
            { CLAUDE_CONFIG_DIR: link },
          ),
        ).toBe(direct);
        // The spawned process keeps the literal path, because Claude keys its login by that path.
        expect(
          (yield* makeClaudeEnvironment({ configDirPath: link, homePath: "" })).CLAUDE_CONFIG_DIR,
        ).toBe(link);
      }).pipe(Effect.scoped),
    );

    it.effect("separates capability probes by cwd", () =>
      Effect.gen(function* () {
        const config = { binaryPath: "claude", configDirPath: "", homePath: "" };
        const first = yield* makeClaudeCapabilitiesCacheKey(config, undefined, "/repo-a");
        const second = yield* makeClaudeCapabilitiesCacheKey(config, undefined, "/repo-b");
        expect(first).not.toBe(second);
      }),
    );

    it.effect(
      "shares only thread continuation identity when the cross-account gate is enabled",
      () =>
        Effect.gen(function* () {
          const work = {
            configDirPath: "~/.claude-work",
            homePath: "",
            crossAccountContinuationEnabled: true,
          };
          const personal = {
            configDirPath: "~/.claude-personal",
            homePath: "",
            crossAccountContinuationEnabled: true,
          };

          expect(yield* makeClaudeThreadContinuationGroupKey(work)).toBe(
            CLAUDE_SESSION_STORE_CONTINUATION_KEY,
          );
          expect(yield* makeClaudeThreadContinuationGroupKey(personal)).toBe(
            CLAUDE_SESSION_STORE_CONTINUATION_KEY,
          );
          expect(yield* makeClaudeCapabilitiesCacheKey({ binaryPath: "claude", ...work })).not.toBe(
            yield* makeClaudeCapabilitiesCacheKey({ binaryPath: "claude", ...personal }),
          );
        }),
    );
  });

  it.effect(
    "drops the launching Claude session and Electron's run-as-Node flag, and labels processes t3-code unless overridden, without reading settings while turned off",
    () =>
      Effect.gen(function* () {
        const fileSystem = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const homePath = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t3-claude-home-" });
        const host = {
          CLAUDE_CODE_ENTRYPOINT: "claude-desktop",
          CLAUDECODE: "1",
          CLAUDE_CODE_SESSION_ID: "host-session",
          CLAUDE_CODE_MESSAGING_SOCKET: "/tmp/host-claude.sock",
          CLAUDE_EFFORT: "high",
          ELECTRON_RUN_AS_NODE: "1",
          KEEP: "1",
        };
        const instance = [
          { name: "CLAUDE_CODE_ENTRYPOINT", value: "instance", sensitive: false },
          { name: "CLAUDE_EFFORT", value: "low", sensitive: false },
        ];

        expect(
          yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, undefined, host),
        ).toEqual({
          CLAUDE_CODE_ENTRYPOINT: "t3-code",
          KEEP: "1",
        });
        expect(
          yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, instance, host),
        ).toEqual({
          CLAUDE_CODE_ENTRYPOINT: "instance",
          CLAUDE_EFFORT: "low",
          KEEP: "1",
        });

        yield* fileSystem.writeFileString(
          path.join(homePath, "settings.json"),
          JSON.stringify({ env: { CLAUDE_CODE_ENTRYPOINT: "custom" } }),
        );
        expect(
          (yield* mergeClaudeProcessEnvironment({ homePath, enabled: true }, instance, host))
            .CLAUDE_CODE_ENTRYPOINT,
        ).toBe("custom");
        expect(
          (yield* mergeClaudeProcessEnvironment({ homePath, enabled: false }, instance, host))
            .CLAUDE_CODE_ENTRYPOINT,
        ).toBe("instance");
      }),
  );
});
