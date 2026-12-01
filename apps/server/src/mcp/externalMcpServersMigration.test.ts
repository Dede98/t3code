import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { oauthSecretName } from "./ExternalMcpOAuthClient.ts";
import { migrateExternalMcpServers } from "./externalMcpServersMigration.ts";

const oauth = (url: string) => ({ url, auth: { type: "oauth" } });

describe("migrateExternalMcpServers", () => {
  it("lets an id that is already a name keep it, whatever order the file lists them in", () => {
    const { settings, secretMoves } = migrateExternalMcpServers(DEFAULT_SERVER_SETTINGS, {
      CRM: oauth("https://upper.example/mcp"),
      crm: oauth("https://lower.example/mcp"),
    });

    expect(
      Object.entries(settings.mcpServers).map(([name, server]) => [
        name,
        server.transport.type === "http" ? server.transport.url : null,
      ]),
    ).toEqual([
      ["crm", "https://lower.example/mcp"],
      ["crm-2", "https://upper.example/mcp"],
    ]);
    // Only the renamed server's sign-in moves, so the other's is never written over.
    expect(secretMoves).toEqual([{ from: oauthSecretName("CRM"), to: oauthSecretName("crm-2") }]);
  });

  it("numbers a reserved or over-long id and leaves out an entry it cannot read", () => {
    const { settings, unreadable } = migrateExternalMcpServers(DEFAULT_SERVER_SETTINGS, {
      "t3-code-direct": { url: "https://reserved.example/mcp" },
      ["a".repeat(60)]: { url: "https://long.example/mcp" },
      broken: { url: 5 },
      "": { url: "https://nameless.example/mcp" },
    });

    expect(Object.keys(settings.mcpServers)).toEqual(["t3-code-direct-2", "a".repeat(48)]);
    expect(unreadable).toEqual(["broken", ""]);
  });
});
