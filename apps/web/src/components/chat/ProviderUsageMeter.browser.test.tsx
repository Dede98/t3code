import {
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  UsageLimitSourceId,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import { AsyncResult } from "effect/reactivity";
import { expect, it, vi } from "vite-plus/test";
import { page, userEvent } from "vite-plus/test/browser";

import { render } from "../../../test/render";

const state = vi.hoisted(() => ({ refreshes: [] as unknown[] }));

vi.mock(import("~/state/use-atom-command"), () => ({
  useAtomCommand: (() => async (request: unknown) => {
    state.refreshes.push(request);
    return AsyncResult.success(undefined);
  }) as never,
}));

import { ProviderUsageMeter } from "./ProviderUsageMeter";

function setup() {
  state.refreshes = [];
}

const environmentId = EnvironmentId.make("environment");
const instanceId = ProviderInstanceId.make("openrouter");
const provider: ServerProvider = {
  instanceId,
  driver: ProviderDriverKind.make("opencode"),
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-09-07T10:00:00.000Z",
  models: [],
  slashCommands: [],
  skills: [],
};
const source: UsageLimitSourceSnapshot = {
  id: UsageLimitSourceId.make("quota"),
  kind: "http",
  label: "Quota server",
  checkedAt: "2026-09-07T10:00:00.000Z",
  accounts: [],
  quotaAccounts: [
    {
      id: "bound",
      label: "Work plan",
      providerInstanceId: instanceId,
      windows: [{ id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 35 }],
    },
  ],
};

it("meters a bound quota for a driver without limits and refreshes every instance", async () => {
  setup();
  await using screen = await render(
    <ProviderUsageMeter
      provider={provider}
      environmentId={environmentId}
      providerDisplayName="OpenCode"
      usageLimitSources={[source]}
    />,
  );

  await userEvent.click(
    screen.getByRole("button", { name: "OpenCode subscription limits: 65% left" }),
  );
  await expect.element(page.getByText("Work plan")).toBeVisible();
  await expect.element(page.getByText("Waiting for provider limits.")).not.toBeInTheDocument();

  await userEvent.click(page.getByRole("button", { name: "Refresh" }));
  // The server rereads limit sources only for a refresh without an instance.
  expect(state.refreshes).toEqual([{ environmentId, input: { limitsOnly: true } }]);
  await expect.element(page.getByRole("button", { name: "Refresh" })).toBeEnabled();
});
