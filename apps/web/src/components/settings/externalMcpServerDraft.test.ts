import { mSource } from "gt-react";
import type { McpServerConfig } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  endsSignIn,
  httpTransport,
  toConfig,
  toDraft,
  validate,
  type HeaderDraft,
} from "./externalMcpServerDraft";

const http = (patch: object = {}): McpServerConfig => ({
  enabled: false,
  transport: {
    type: "http",
    url: "https://tools.example.com/mcp",
    headers: [{ name: "Authorization", value: "", sensitive: true, valueRedacted: true }],
    ...patch,
  },
});
const stored = http();

const withHeader = (patch: Partial<HeaderDraft>) => {
  const draft = toDraft("tools", stored);
  return { ...draft, headers: [{ ...draft.headers[0]!, ...patch }] };
};

describe("external MCP server drafts", () => {
  it.each([
    ["an untouched secret", {}, { valueRedacted: true, value: "" }],
    [
      "a renamed header, which says where its secret is",
      { name: "X-Api-Key" },
      { valueRedacted: true, value: "", storedAs: { server: "tools", variable: "Authorization" } },
    ],
    ["Secret turned off and on again", { sensitive: true }, { valueRedacted: true, value: "" }],
    ["a new value", { value: "Bearer next" }, { value: "Bearer next", sensitive: true }],
  ])("keeps the stored secret only while it is unchanged: %s", (_case, patch, expected) => {
    const draft = withHeader(patch);
    expect(validate(draft, new Set(["tools"]), false, mSource)).toBeNull();
    const header = httpTransport(toConfig(draft, stored))!.headers[0]!;
    expect(header).toMatchObject(expected);
    if (!("valueRedacted" in expected)) expect(header.valueRedacted).toBeUndefined();
    if (!("storedAs" in expected)) expect(header.storedAs).toBeUndefined();
  });

  it("asks for the value again instead of publishing a stored secret", () => {
    expect(validate(withHeader({ sensitive: false }), new Set(["tools"]), false, mSource)).toMatch(
      /again/,
    );
  });

  it.each([
    ["a taken id", { id: "tools" }, true],
    ["a reserved id", { id: "t3-code-direct" }, true],
    ["capitals in the id", { id: "Tools" }, true],
    [
      "plain HTTP to a remote host T3 Code signs in to",
      { auth: "oauth" as const, url: "http://tools.example.com/mcp" },
      false,
    ],
    ["a URL that is not HTTP", { url: "ftp://tools.example.com/mcp" }, false],
    ["credentials in the URL", { url: "https://user:pw@tools.example.com/mcp" }, false],
    ["an over-long client ID", { auth: "oauth" as const, clientId: "x".repeat(513) }, false],
    ["an over-long scope", { auth: "oauth" as const, scopes: "x".repeat(257) }, false],
  ])("rejects what the server would refuse: %s", (_case, patch, isNew) => {
    const draft = { ...toDraft("tools", stored), headers: [], ...patch };
    expect(validate(draft, new Set(["tools"]), isNew, mSource)).not.toBeNull();
  });

  it("leaves a plain HTTP address to the user when only headers are sent", () => {
    const draft = { ...toDraft("tools", stored), headers: [], url: "http://nas.local:3000/mcp" };
    expect(validate(draft, new Set(["tools"]), false, mSource)).toBeNull();
  });

  it("rejects a static Authorization header on an OAuth server", () => {
    const draft = { ...withHeader({ value: "Bearer x" }), auth: "oauth" as const };
    expect(validate(draft, new Set(), false, mSource)).toMatch(/sign-in provides/);
  });

  it("keeps the enabled flag and a client registered for agents that sign in themselves", () => {
    const oauth = { clientId: "registered", clientSecret: { value: "", sensitive: true } };
    const server = http({ oauth });
    expect(toConfig(toDraft("tools", server), server)).toMatchObject({
      enabled: false,
      transport: { oauth },
    });
  });

  it("warns before an edit drops the sign-in", () => {
    const oauth = http({ headers: [], t3OAuth: {} });
    const draft = toDraft("tools", oauth);
    expect(endsSignIn(draft, oauth)).toBe(false);
    expect(endsSignIn({ ...draft, scopes: "read" }, oauth)).toBe(false);
    expect(endsSignIn({ ...draft, url: "https://other.example.com/mcp" }, oauth)).toBe(true);
    expect(endsSignIn({ ...draft, clientId: "abc" }, oauth)).toBe(true);
    expect(endsSignIn({ ...draft, auth: "headers" }, oauth)).toBe(true);
  });
});
