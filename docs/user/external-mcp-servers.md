# External MCP servers

**Settings → Providers → External MCP servers** (web and desktop) is a settings page for the
servers under `mcpServers`, described in [MCP servers and skills](./tools.md). It adds, edits and
switches servers reached over HTTP, and it can sign in to a server with OAuth on the T3 server's
side. The mobile app has no such page yet; its sessions use what is saved.

- **Adding a server**: give it an ID (the server's name in `mcpServers`) and an HTTPS URL, then any
  headers it needs. Mark credentials such as `Authorization` as **Secret**: T3 Code keeps them in
  its secret store, not in `settings.json`, and never sends them back to a client.
- **URLs**: don't put credentials in the URL; use a secret header. Prefer HTTPS: over plain HTTP a
  secret header travels unencrypted.
- **Changing the URL** drops the server's stored secrets, so a saved key only goes to the address
  it was saved for. Enter them again after the change.
- **Servers started by a command** are listed, switched on or off and removed here. To change one,
  ask an agent or edit `settings.json`.
- **Changes** reach running threads once their sessions are idle.
- Editing these servers needs permission to manage providers, since a server runs for every agent.

## Signing in with OAuth

For servers that ask you to sign in, choose **Sign in with OAuth** for the server and select **Sign
in**. Your browser opens the server's sign-in page.

- When the browser runs on the same machine as the T3 server, T3 Code finishes the sign-in on its
  own. Otherwise the browser lands on a `127.0.0.1` page that does not load; copy that page's full
  URL into the field under the server and select **Continue**.
- The T3 server keeps the sign-in and refreshes it. Agents reach the server through T3 Code, so
  every provider can use it and no token is passed to an agent.
- An agent gets the server only while it is signed in.
- Turning OAuth off, removing the server, or changing its URL deletes the sign-in. **Sign out**
  keeps the server's client registration, so signing in again is quicker.
- If the authorization server does not let clients register themselves, enter a client ID
  registered there under **Advanced**. It must accept `http://127.0.0.1` redirect URIs on any port.
- In `settings.json` this is `"t3OAuth": {}` on the server, with optional `clientId` and `scopes`.
  It is separate from `oauth`, where Claude and Codex sign in themselves, or T3 Code does with
  [the MCP gateway](./tools.md) on.
- A server signed in to here is left out of the MCP gateway and of **Settings → Tools**, so it
  never holds two sign-ins. Keep managing it on this page.
- It needs an HTTPS URL written out in full: `${NAME}` variables are not filled in for a server T3
  Code signs in to, and the sign-in belongs to the environment's entry, not to a project's.

## Servers from earlier versions

Earlier versions of this fork kept these servers under `externalMcpServers`. T3 Code moves them to
`mcpServers` the first time it starts, with their secrets and sign-ins.

- A server ID with capital letters becomes lowercase, so `CRM` is now `crm` and its tools are named
  `mcp__crm__…`. An ID that is already taken gets a number, such as `crm-2`.
- Display names are gone; a server shows under its ID.
- A server that was limited to some providers arrives switched off. Switch it on for every
  provider, or leave it off and switch it on per project or thread.
