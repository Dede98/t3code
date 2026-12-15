# Claude

T3 Code drives your Claude Code installation, login, skills, and plugins.

## Set up Claude Code

Click **Set up** next to Claude Code on the Welcome page, or open Claude Code in **Settings → Providers**. T3 Code installs Claude Code with Anthropic's installer if it is missing, then starts Claude Code's own sign-in.

- Sign-in happens at claude.ai in your browser. T3 Code never asks for your Claude password.
- **Another device**: claude.ai shows a code after you sign in. Paste it into T3 Code.
- **Sign-in method**: Choose **Claude subscription** or **Anthropic Console**.
- You can still run `claude auth login` yourself, or choose **Do it in a terminal instead**. See [provider setup](./install.md#providers).

## Multiple accounts and presets

Isolate separate Claude accounts or router presets with distinct `CLAUDE_CONFIG_DIR` directories:

```bash
mkdir -p ~/.claude_personal
CLAUDE_CONFIG_DIR=~/.claude_personal claude auth login
```

Add a second Claude instance in **Settings → Providers** (or **Add Claude account** on mobile) pointing **CLAUDE_CONFIG_DIR path** to `~/.claude_personal` (leave empty for the default directory). Always use `CLAUDE_CONFIG_DIR` rather than `HOME` so system keychain paths stay intact.

- By default, existing threads can only switch between Claude instances sharing the same config directory; see [Cross-account thread continuation](#cross-account-thread-continuation). Memory sharing is configured separately below.
- Put API keys and endpoint overrides in **Environment variables** (not **Launch arguments**).
- Paths in `--settings` and `--append-system-prompt-file` expand `~` to the server's home directory; other relative paths resolve from the thread's workspace.

## Share memories, skills, and global instructions

Set **Shared Claude directory** to the same path on each Claude instance, for
example `~/.claude-shared`. Keep a different **Claude config directory** for each
account. The shared directory holds:

- Project memories, separated by repository and shared across its worktrees.
- User-scoped subagent memories.
- Personal skills in `skills/<name>/SKILL.md`, available in the composer and Claude.
- Global instructions in `CLAUDE.md` and Markdown files in `rules/`.

Account logins, settings, and conversation histories stay in their existing
directories. Repository instructions and project skills keep their normal scope.
Use a separate shared directory for Claude and Codex: their instructions, tools,
and skill behavior can differ.

The directory belongs to the connected environment's machine, including when
you use T3 Code remotely or from mobile. Provider terminals use the same shared
directory. Restart existing Claude sessions and provider terminals after changing
it. Clearing the field removes only the links T3 Code created, returning skills
and instructions to account-local locations. Shared files remain intact; they
are not copied back. Pre-existing links you created are left as they are. Memories
return to Claude's default, or an explicit `CLAUDE_CODE_REMOTE_MEMORY_DIR` from the
instance's environment.

To reuse one account's existing files, select its Claude config directory as the
shared directory, such as `~/.claude`. Other account directories must be outside
that directory. If another account already has a local `skills`, `CLAUDE.md`, or
`rules` entry, setup stops with a conflict. Stop its Claude sessions, back up and
reconcile the files into the shared directory, then move the conflicting local
entry to a backup location and refresh the provider. The configuration error
clears once the conflict is resolved; no server restart is needed. Existing files
are never merged or overwritten automatically. An explicit Claude `autoMemoryDirectory`
setting still overrides the default project-memory location.

This integration uses Claude Code's native memory-root support, verified with
Claude Code 2.1.274. It is independent of cross-account thread continuation.

## Cross-account thread continuation

Provider Settings includes **Cross-account thread continuation**, an opt-in alpha
feature for continuing a Claude thread through another configured Claude account.
It is off by default. When enabled, the thread's existing conversation context may
be sent through the account you switch to. A running turn always stays on the
account that started it; a switch applies to a later turn.

For an existing local Claude thread, T3 Code imports the source account's transcript
before the first cross-account switch. This is a local filesystem operation and does
not send a turn or consume Claude usage. After selecting another Claude provider,
use **Sync history now** in the composer banner to verify the import immediately;
otherwise it runs automatically when the next turn starts.

The imported transcript is copied into T3 Code's local shared session store and into
the target Claude config directory when that account resumes the thread. Automatic
cleanup is not implemented yet, so these local copies remain until the corresponding
T3 Code and Claude app data is removed.

Because this feature crosses account boundaries and uses an experimental continuation
path, only enable it when both configured accounts are allowed to receive the thread's
conversation context.

## Compact long conversations

- **Auto-compact threshold**: Set **Auto-compact after** (`100000`–`1000000` tokens) in the Claude instance settings to trigger summarization earlier without changing the model's context window.
- **Background compaction** in **Settings → Labs** lets T3 prepare a summary on a copy of the conversation. Each summary [counts toward Claude usage](https://code.claude.com/docs/en/settings-reference#precomputecompactionenabled), even if you never use it. Set `"precomputeCompactionEnabled": false` in Claude's settings to skip background summaries while keeping automatic and manual compaction.
- **Manual compaction**: Send `/compact` in chat.
- **Idle compaction (>200k tokens)**: Configure **Settings → Providers → Advanced → Compact idle threads** (overridable per instance):
  - **When you return** (default): Shows a **Compact** chip next to Send once Claude's prompt cache expires (~1 hour on subscriptions, 5 min on API/Bedrock/Vertex). Click it to switch to **Keep** if you want full history.
  - **Before the cache expires (beta)**: Automatically sends `/compact` shortly before the cache expires while history is still cached (falls back to **When you return** if missed).
  - **Never**: Disables idle compaction prompts.
  - **Scheduled tasks**: A task that continues the same thread sends `/compact` right after its run when its next run comes after the cache expires. **Never** turns this off.

## Steering, usage limits, and tasks

- **Steering**: If Claude hasn't read your message and a shell command or subagent has been running for three seconds, T3 asks Claude to move that work to the background. Claude can then read your message while the work continues. Other tools may need to finish first. If Claude exits or drops the message, T3 queues it for the next turn.
- **Usage limits**: Mid-turn limit hits display the window and reset time; Claude holds the turn until reset, or you can stop and resume later.
- **Task lists**: Add `CLAUDE_CODE_ENABLE_TODO_TOOLS=1` in the instance's **Environment → Variables** to show Claude's task list progress in web and desktop threads.
- **Auto mode**: Uses Claude Code's native auto mode (disabled if `disableAutoMode` is set in Claude's managed, user, or project settings). See [Permission modes](./permission-modes.md).

## Skills and MCP sign-in

- **Skills**: Loaded from `<CLAUDE_CONFIG_DIR>/skills` (linked to the shared directory when configured), the project's `.claude/skills` (config dir wins on name collisions), and enabled Claude plugins (e.g. `plugin:review`). Invoke via `$`. Send `disable-model-invocation` skills one per message.
- **MCP OAuth**: When a Claude MCP server needs sign-in, open **Settings → Tools**, select **Sign in** next to the server, approve in your browser, and paste the final redirect URL into T3 Code (**Finish sign-in**). Connectors added on `claude.ai` authenticate there instead.

## Claude in Chrome

When the [Claude in Chrome extension](https://code.claude.com/docs/en/chrome) is installed in a common Chrome, Edge, Brave, or other Chromium browser profile on the machine that runs Claude, new Claude sessions start with Claude in Chrome on. Ask Claude to use your browser when a task needs your signed-in sites. Claude still uses T3 Code's own browser for normal preview work.

- You need a direct Anthropic `/login` plan. The extension must be on and signed in to the same Claude account. Claude Code keeps Chrome off for API keys, `setup-token`, Bedrock/Vertex, WSL, and organizations that block it. The first connection can ask you to restart your browser.
- T3 Code looks for the extension only on the machine that runs Claude. Claude Code picks the browser it connects to.
- If T3 Code does not find your browser profile, add `--chrome` to **Launch arguments**.
- To turn it off, add `--no-chrome` to **Launch arguments**. You can also set `CLAUDE_CODE_ENABLE_CFC=0` in the instance's **Environment → Variables** or in your user or managed Claude settings. Or turn off **Enabled by default** in Claude Code's `/chrome` menu.
- Turning off **Settings → Browser → Agent browser access** only stops T3 Code from turning it on automatically. Your explicit Claude in Chrome settings still apply. Project settings cannot turn it on.
- Claude acts on sites under your normal Claude permissions. Your permission mode and rules decide when it asks first.

## OpenRouter and local routers

Create a separate Claude instance with its own config directory (e.g. `~/.claude_openrouter`, after running `/logout` if it had a cached Anthropic login) and set **Environment variables**:

| Variable               | Value                                    |
| ---------------------- | ---------------------------------------- |
| `ANTHROPIC_BASE_URL`   | `https://openrouter.ai/api`              |
| `ANTHROPIC_AUTH_TOKEN` | Your OpenRouter API key (mark Sensitive) |
| `ANTHROPIC_API_KEY`    | Explicitly empty                         |

Add unlisted OpenRouter models via **Add custom model** in the instance settings. See the [OpenRouter Claude Code guide](https://openrouter.ai/docs/cookbook/coding-agents/claude-code-integration) or [Claude Code Router](https://github.com/musistudio/claude-code-router) for local router setup.
