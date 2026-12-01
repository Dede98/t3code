import { McpServerName, type ResolvedMcpServer } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { proxyT3OAuthMcpServers } from "./externalMcpServers.ts";

describe("proxyT3OAuthMcpServers", () => {
  const session = { endpoint: "http://127.0.0.1:3773/mcp", authorizationHeader: "Bearer t3" };
  const servers: ReadonlyArray<ResolvedMcpServer> = [
    {
      name: McpServerName.make("linear"),
      transport: {
        type: "http",
        url: "https://mcp.linear.app/mcp",
        headers: [{ name: "X-Team", value: "core", sensitive: false }],
        t3OAuth: {},
      },
    },
    {
      name: McpServerName.make("static"),
      transport: {
        type: "http",
        url: "https://static.example/mcp",
        headers: [{ name: "Authorization", value: "Bearer static", sensitive: true }],
      },
    },
    {
      name: McpServerName.make("tool"),
      transport: { type: "stdio", command: "tool", args: [], env: [] },
    },
  ];

  it("hands out a server T3 signs in to only while signed in", () => {
    expect(proxyT3OAuthMcpServers(servers, session, new Set()).map(({ name }) => name)).toEqual([
      "static",
      "tool",
    ]);
  });

  it("routes a signed-in server through T3 with the session credential and leaves others alone", () => {
    const [linear, ...others] = proxyT3OAuthMcpServers(servers, session, new Set(["linear"]));

    expect(linear).toEqual({
      name: "linear",
      transport: {
        type: "http",
        url: "http://127.0.0.1:3773/mcp-external/linear",
        headers: [{ name: "Authorization", value: "Bearer t3", sensitive: true }],
      },
    });
    expect(others).toEqual(servers.slice(1));
  });
});
