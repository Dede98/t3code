import type { McpServerConfig, McpServerVariable } from "@t3tools/contracts";
import { msg } from "gt-react";

import { m, type MessageResolver } from "../../i18n/messages";

const SERVER_ID_PATTERN = /^[a-z][a-z0-9_-]{0,47}$/;
const RESERVED_SERVER_IDS = ["t3-code", "t3-code-direct"];
const HEADER_NAME_PATTERN = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/;

export interface HeaderDraft {
  readonly key: number;
  readonly name: string;
  readonly value: string;
  readonly sensitive: boolean;
  /** Name of the secret the server already stores for this header, which keys it. */
  readonly storedSecretName: string | null;
}

export interface ExternalMcpServerDraft {
  readonly id: string;
  readonly url: string;
  readonly auth: "headers" | "oauth";
  readonly clientId: string;
  readonly scopes: string;
  readonly headers: ReadonlyArray<HeaderDraft>;
}

/** The dialog edits servers reached over HTTP; one started by a command has no draft. */
export const httpTransport = (server: McpServerConfig | undefined) =>
  server?.transport.type === "http" ? server.transport : undefined;

export function toDraft(id: string, server: McpServerConfig | undefined): ExternalMcpServerDraft {
  const transport = httpTransport(server);
  const oauth = transport?.t3OAuth;
  return {
    id,
    url: transport?.url ?? "",
    // Most hosted MCP servers sign in with OAuth.
    auth: oauth || server === undefined ? "oauth" : "headers",
    clientId: oauth?.clientId ?? "",
    scopes: oauth?.scopes?.join(" ") ?? "",
    headers: (transport?.headers ?? []).map((header, key) => ({
      key,
      name: header.name,
      value: header.valueRedacted ? "" : header.value,
      sensitive: header.sensitive,
      storedSecretName: header.valueRedacted ? header.name : null,
    })),
  };
}

/** A stored secret stays with its header, renamed or not, only while the header stays secret. */
export function keepsStoredSecret(header: HeaderDraft): boolean {
  return header.storedSecretName !== null && header.sensitive && !header.value;
}

/** A server T3 Code signs in to needs HTTPS, as the server requires; other URLs are the user's call. */
function urlProblem(value: string, signsIn: boolean, resolve: MessageResolver): string | null {
  if (!value) return resolve(msg("Enter the server's URL."));
  if (!URL.canParse(value)) {
    return resolve(
      msg("Enter a full URL, such as {example}.", { example: "https://example.com/mcp" }),
    );
  }
  const url = new URL(value);
  if (url.username || url.password) {
    return resolve(msg("Put credentials in a secret header, not the URL."));
  }
  const loopback = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (url.protocol === "https:" || (url.protocol === "http:" && (loopback || !signsIn))) {
    return null;
  }
  return resolve(msg("Use HTTPS. Plain HTTP works only for localhost."));
}

const scopeList = (scopes: string) => scopes.split(/[\s,]+/u).filter(Boolean);

/** Catches what the server would refuse or quietly not use, before the save leaves the dialog. */
export function validate(
  draft: ExternalMcpServerDraft,
  takenIds: ReadonlySet<string>,
  isNew: boolean,
  resolve: MessageResolver = m,
): string | null {
  if (isNew) {
    if (!SERVER_ID_PATTERN.test(draft.id)) {
      return resolve(
        msg(
          "The ID starts with a lowercase letter and uses up to 48 lowercase letters, digits, - or _.",
        ),
      );
    }
    if (RESERVED_SERVER_IDS.includes(draft.id)) {
      return resolve(msg("{id} is reserved for T3 Code's own server.", { id: draft.id }));
    }
    if (takenIds.has(draft.id)) {
      return resolve(msg("A server named {id} already exists.", { id: draft.id }));
    }
  }
  const problem = urlProblem(draft.url.trim(), draft.auth === "oauth", resolve);
  if (problem) return problem;
  if (draft.auth === "oauth") {
    if (draft.clientId.trim().length > 512) return resolve(msg("The client ID is too long."));
    if (scopeList(draft.scopes).some((scope) => scope.length > 256)) {
      return resolve(msg("A scope is too long."));
    }
  }
  const names = new Set<string>();
  for (const header of draft.headers) {
    const name = header.name.trim();
    if (!HEADER_NAME_PATTERN.test(name) || name.length > 128) {
      return name
        ? resolve(msg('"{name}" is not a header name.', { name }))
        : resolve(msg('"(empty)" is not a header name.'));
    }
    if (names.has(name.toLowerCase())) {
      return resolve(msg("The {name} header is listed twice.", { name }));
    }
    names.add(name.toLowerCase());
    if (draft.auth === "oauth" && name.toLowerCase() === "authorization") {
      return resolve(msg("With OAuth, sign-in provides the Authorization header. Remove it."));
    }
    if (header.storedSecretName !== null && !keepsStoredSecret(header) && !header.value) {
      return resolve(msg("Enter the value of {name} again, or remove the header.", { name }));
    }
  }
  return null;
}

/** `server` is the entry being edited: what the dialog does not show carries over from it. */
export function toConfig(
  draft: ExternalMcpServerDraft,
  server: McpServerConfig | undefined,
): McpServerConfig {
  const scopes = scopeList(draft.scopes);
  const previous = httpTransport(server);
  return {
    enabled: server?.enabled ?? true,
    transport: {
      type: "http",
      url: draft.url.trim(),
      headers: draft.headers.map((header): McpServerVariable => {
        const name = header.name.trim();
        if (!keepsStoredSecret(header) || header.storedSecretName === null) {
          return { name, value: header.value, sensitive: header.sensitive };
        }
        return {
          name,
          value: "",
          sensitive: true,
          valueRedacted: true,
          // The server keys a secret by header name, so a renamed header says where its secret is.
          ...(header.storedSecretName === name
            ? {}
            : { storedAs: { server: draft.id, variable: header.storedSecretName } }),
        };
      }),
      // A client registered for agents that sign in themselves, written outside this dialog.
      ...(previous?.oauth === undefined ? {} : { oauth: previous.oauth }),
      ...(draft.auth === "oauth"
        ? {
            t3OAuth: {
              ...(draft.clientId.trim() ? { clientId: draft.clientId.trim() } : {}),
              ...(scopes.length > 0 ? { scopes } : {}),
            },
          }
        : {}),
    },
  };
}

/** Saving these changes ends the sign-in the server holds. */
export function endsSignIn(
  draft: ExternalMcpServerDraft,
  server: McpServerConfig | undefined,
): boolean {
  const previous = httpTransport(server);
  if (previous?.t3OAuth === undefined) return false;
  return (
    draft.auth !== "oauth" ||
    draft.url.trim() !== previous.url ||
    (draft.clientId.trim() || undefined) !== previous.t3OAuth.clientId
  );
}
