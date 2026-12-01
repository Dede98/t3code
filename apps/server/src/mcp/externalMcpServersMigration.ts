/**
 * Moves the fork's retired `externalMcpServers` settings onto `mcpServers`. Runs when a settings
 * file still has the old key; the load copies the listed secrets before it drops that key.
 */
import { McpServerConfig, McpServerName, type ServerSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { mcpServerSecretName } from "../mcpServerSecrets.ts";
import { oauthSecretName } from "./ExternalMcpOAuthClient.ts";

const LegacyServer = Schema.Struct({
  url: Schema.String,
  headers: Schema.Array(
    Schema.Struct({
      name: Schema.String,
      value: Schema.String.pipe(Schema.withDecodingDefault(Effect.succeed(""))),
      sensitive: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
      valueRedacted: Schema.optionalKey(Schema.Boolean),
    }),
  ).pipe(Schema.withDecodingDefault(Effect.succeed([]))),
  enabled: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(true))),
  providerInstances: Schema.optionalKey(Schema.Array(Schema.String)),
  auth: Schema.optionalKey(
    Schema.Struct({
      type: Schema.String,
      scopes: Schema.optionalKey(Schema.Array(Schema.String)),
      clientId: Schema.optionalKey(Schema.String),
    }),
  ),
});
const decodeLegacyServer = Schema.decodeUnknownOption(LegacyServer);
const decodeName = Schema.decodeUnknownOption(McpServerName);
const decodeServer = Schema.decodeUnknownOption(McpServerConfig);

const encode = (value: string) => Buffer.from(value, "utf8").toString("base64url");
const legacyHeaderSecretName = (serverId: string, header: string) =>
  `mcp-header-${encode(serverId)}-${encode(header.toLowerCase())}`;

/** Old ids allowed capitals and 64 characters; a taken or reserved name gets a number. */
function nameFor(id: string, taken: ReadonlySet<string>): McpServerName | undefined {
  const base = id.toLowerCase();
  for (let attempt = 1; attempt <= 100; attempt += 1) {
    const suffix = attempt === 1 ? "" : `-${attempt}`;
    const name = decodeName(base.slice(0, 48 - suffix.length) + suffix);
    if (Option.isSome(name) && !taken.has(name.value)) return name.value;
  }
  return undefined;
}

export interface ExternalMcpServersMigration {
  readonly settings: ServerSettings;
  readonly secretMoves: ReadonlyArray<{ readonly from: string; readonly to: string }>;
  /** Old ids whose entry could not be read; they are left out. */
  readonly unreadable: ReadonlyArray<string>;
}

export function migrateExternalMcpServers(
  settings: ServerSettings,
  legacy: Readonly<Record<string, unknown>>,
): ExternalMcpServersMigration {
  const mcpServers: Record<string, McpServerConfig> = { ...settings.mcpServers };
  const secretMoves: Array<{ readonly from: string; readonly to: string }> = [];
  const unreadable: Array<string> = [];
  // An id that is already a name keeps it, ahead of one that only becomes it once lowercased:
  // its secrets then stay where they are instead of being overwritten by the other's.
  const entries = Object.entries(legacy);
  const keepsName = ([id]: readonly [string, unknown]) =>
    Option.isSome(decodeName(id)) && !Object.hasOwn(mcpServers, id);
  for (const [id, entry] of [
    ...entries.filter(keepsName),
    ...entries.filter((item) => !keepsName(item)),
  ]) {
    const legacyServer = decodeLegacyServer(entry);
    const name = nameFor(id, new Set(Object.keys(mcpServers)));
    if (Option.isNone(legacyServer) || name === undefined) {
      unreadable.push(id);
      continue;
    }
    const { url, headers, enabled, providerInstances, auth } = legacyServer.value;
    const oauth = auth?.type === "oauth";
    const server = decodeServer({
      // A per-provider selection has no counterpart, and a server never reaches more agents
      // than it did: it arrives switched off.
      enabled: enabled && providerInstances === undefined,
      transport: {
        type: "http",
        url,
        headers,
        ...(oauth
          ? {
              t3OAuth: {
                ...(auth.scopes === undefined ? {} : { scopes: auth.scopes }),
                ...(auth.clientId === undefined ? {} : { clientId: auth.clientId }),
              },
            }
          : {}),
      },
    });
    if (Option.isNone(server)) {
      unreadable.push(id);
      continue;
    }
    mcpServers[name] = server.value;
    for (const header of headers) {
      if (!header.sensitive || header.valueRedacted !== true) continue;
      secretMoves.push({
        from: legacyHeaderSecretName(id, header.name),
        to: mcpServerSecretName({
          owner: { kind: "environment" },
          server: name,
          variableKind: "header",
          variable: header.name,
        }),
      });
    }
    if (oauth && name !== id) {
      secretMoves.push({ from: oauthSecretName(id), to: oauthSecretName(name) });
    }
  }
  return {
    settings: { ...settings, mcpServers: mcpServers as ServerSettings["mcpServers"] },
    secretMoves,
    unreadable,
  };
}
