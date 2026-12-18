import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { canPlaceThreadInList, threadListPlacement } from "@t3tools/client-runtime/state/threads";
import { AuthOrchestrationOperateScope } from "@t3tools/contracts";
import { getMessages, msg } from "gt-react-native";

import * as Dialog from "../../components/ui/Dialog";
import { appAtomRegistry } from "../../state/atom-registry";
import { readEnvironmentScope } from "../../state/session";
import { threadEnvironment } from "../../state/threads";

/** Where the thread's menu offers to move it, or null where a move would not show. */
export function threadShelfMove(thread: EnvironmentThreadShell): "agent" | "normal" | null {
  if (!canPlaceThreadInList(thread)) return null;
  return threadListPlacement(thread) === "agent" ? "normal" : "agent";
}

export async function moveThreadShelf(
  thread: EnvironmentThreadShell,
  placement: "agent" | "normal",
): Promise<void> {
  const m = await getMessages();
  const title = m(msg("Could not move thread"));
  if (!readEnvironmentScope(thread.environmentId, AuthOrchestrationOperateScope)) {
    Dialog.alert(title, m(msg("This connection cannot change threads.")));
    return;
  }
  const result = await runAtomCommand(
    appAtomRegistry,
    threadEnvironment.setListPlacement,
    { environmentId: thread.environmentId, input: { threadId: thread.id, placement } },
    { reportFailure: false },
  );
  if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
    const error = squashAtomCommandFailure(result);
    Dialog.alert(title, errorDisplayMessage(error, m) ?? m(msg("Try again.")));
  }
}
