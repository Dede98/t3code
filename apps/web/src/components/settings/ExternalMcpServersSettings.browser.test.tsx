import { EnvironmentId, McpServerName, DEFAULT_UNIFIED_SETTINGS } from "@t3tools/contracts";
import { StrictMode } from "react";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "../../index.css";
import { render } from "../../../test/render";

const mcpState = vi.hoisted(() => ({
  settings: new Map<EnvironmentId, typeof DEFAULT_UNIFIED_SETTINGS>(),
  writes: vi.fn(),
}));

vi.mock(import("../../hooks/useSettings"), async (original) => ({
  ...(await original()),
  useEnvironmentSettings: ((id: EnvironmentId) => mcpState.settings.get(id)) as never,
  useUpdateEnvironmentSettings: ((id: EnvironmentId) =>
    (patch: Pick<typeof DEFAULT_UNIFIED_SETTINGS, "mcpServers">) => {
      mcpState.writes(id, patch);
      const current = mcpState.settings.get(id)!;
      mcpState.settings.set(id, {
        ...current,
        mcpServers: { ...current.mcpServers, ...patch.mcpServers },
      });
    }) as never,
}));

import { ExternalMcpServersSettings } from "./ExternalMcpServersSettings";

const localId = EnvironmentId.make("local");
const remoteId = EnvironmentId.make("remote");
const serverId = McpServerName.make("tools");
const commandId = McpServerName.make("local-tool");

// The mocked settings hooks read `mcpState`, so every test starts by resetting it.
function setup() {
  mcpState.writes.mockReset();
  mcpState.settings.clear();
  for (const environmentId of [localId, remoteId]) {
    mcpState.settings.set(environmentId, {
      ...DEFAULT_UNIFIED_SETTINGS,
      mcpServers: {
        [serverId]: {
          enabled: true,
          transport: {
            type: "http",
            url: `https://${environmentId}.example.com/mcp`,
            headers: [],
          },
        },
        [commandId]: {
          enabled: true,
          transport: { type: "stdio", command: "local-tool", args: ["--stdio"], env: [] },
        },
      },
    });
  }
}

it("edits only the environment the providers page selected", async () => {
  setup();
  await using _screen = await render(
    <StrictMode>
      <ExternalMcpServersSettings environmentId={remoteId} />
    </StrictMode>,
  );
  await expect.element(page.getByText("https://remote.example.com/mcp")).toBeVisible();
  await page.getByRole("switch", { name: "Enable tools" }).click();
  // Only the server that changed is written, so the others keep what they hold.
  expect(mcpState.writes).toHaveBeenCalledExactlyOnceWith(remoteId, {
    mcpServers: {
      [serverId]: {
        enabled: false,
        transport: { type: "http", url: "https://remote.example.com/mcp", headers: [] },
      },
    },
  });
  expect(mcpState.settings.get(localId)?.mcpServers[serverId]?.enabled).toBe(true);
});

it("lists a server a command starts, without offering to edit it here", async () => {
  setup();
  await using _screen = await render(
    <StrictMode>
      <ExternalMcpServersSettings environmentId={remoteId} />
    </StrictMode>,
  );
  await expect.element(page.getByText("local-tool --stdio")).toBeVisible();
  await page.getByRole("button", { name: "local-tool actions" }).click();
  await expect.element(page.getByRole("menuitem", { name: "Remove" })).toBeVisible();
  await expect.element(page.getByRole("menuitem", { name: "Edit…" })).not.toBeInTheDocument();
});
