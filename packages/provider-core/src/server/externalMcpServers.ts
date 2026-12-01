import type { ResolvedMcpServer } from "@t3tools/contracts";

/** Served by T3 next to `/mcp`; it attaches the server's OAuth token to every request. */
export const EXTERNAL_MCP_PROXY_PATH_PREFIX = "/mcp-external/";

/**
 * Servers T3 signs in to (`t3OAuth`) reach an agent only while signed in, and then as T3's proxy
 * with the session's own MCP credential. The upstream token stays on the server, and its
 * refreshes never touch a running provider session.
 */
export function proxyT3OAuthMcpServers(
  servers: ReadonlyArray<ResolvedMcpServer>,
  session: { readonly endpoint: string; readonly authorizationHeader: string },
  connected: ReadonlySet<string>,
): ReadonlyArray<ResolvedMcpServer> {
  return servers.flatMap((server): ReadonlyArray<ResolvedMcpServer> => {
    if (server.transport.type !== "http" || server.transport.t3OAuth === undefined) return [server];
    if (!connected.has(server.name)) return [];
    return [
      {
        name: server.name,
        transport: {
          type: "http",
          url: new URL(
            `${EXTERNAL_MCP_PROXY_PATH_PREFIX}${encodeURIComponent(server.name)}`,
            session.endpoint,
          ).toString(),
          headers: [{ name: "Authorization", value: session.authorizationHeader, sensitive: true }],
        },
      },
    ];
  });
}
