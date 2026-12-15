import type {
  ProviderInstanceId,
  ServerProvider,
  ServerProviderUsageLimits,
  ServerProviderUsageWindow,
  UsageLimitSourceSnapshots,
} from "@t3tools/contracts";
import { remainingPercent, usageLimitDisplayPercent } from "@t3tools/shared/usageLimits";
import { formatResetsIn } from "@t3tools/shared/usageLimitsCopy";
import { msg } from "gt-react";

import type { MessageResolver } from "../../i18n/messages";

export type ProviderUsageAttention = {
  readonly severity: "warning";
  readonly label: string;
  readonly reason: string;
};

/** The quota accounts a self-hosted limit source reports for this provider instance. */
export function boundQuotaAccounts(
  instanceId: ProviderInstanceId,
  sources: UsageLimitSourceSnapshots,
) {
  return sources.flatMap((source) =>
    source.kind === "http"
      ? (source.quotaAccounts ?? []).flatMap((account) =>
          account.providerInstanceId === instanceId && account.windows.length > 0
            ? [
                {
                  key: JSON.stringify([source.id, account.id]),
                  label: account.label,
                  checkedAt: source.checkedAt,
                  windows: account.windows,
                },
              ]
            : [],
        )
      : [],
  );
}

/** Drivers without subscription limits (including API-key accounts) get a meter only for a bound quota. */
export function hasUsageMeter(provider: ServerProvider, hasQuotas: boolean) {
  if (!provider.enabled) return false;
  if (hasQuotas) return true;
  const limits = provider.usageLimits;
  return limits
    ? limits.unavailable?.reason !== "unsupported"
    : provider.driver === "codex" || provider.driver === "claudeAgent";
}

function currentUsageWindows(
  limits: ServerProviderUsageLimits | undefined,
  quotaWindows: ReadonlyArray<ServerProviderUsageWindow>,
  now: number,
) {
  return [...(!limits || limits.unavailable ? [] : limits.windows), ...quotaWindows].filter(
    (window) => window.resetsAt === undefined || Date.parse(window.resetsAt) > now,
  );
}

export function selectPrimaryUsageWindow(
  limits: ServerProviderUsageLimits | undefined,
  now: number = Date.now(),
  quotaWindows: ReadonlyArray<ServerProviderUsageWindow> = [],
): ServerProviderUsageWindow | null {
  const windows = currentUsageWindows(limits, quotaWindows, now);
  return (
    windows
      .filter((window) => window.usedPercent > 90)
      .toSorted((a, b) => b.usedPercent - a.usedPercent)[0] ??
    windows.find((window) => window.kind === "session") ??
    windows.find((window) => window.kind === "weekly") ??
    windows[0] ??
    null
  );
}

/** Limits describe quota, not admission: scoped limits and overage can still allow turns. */
export function getProviderUsageAttention(
  limits: ServerProviderUsageLimits | undefined,
  now: number | undefined,
  resolve: MessageResolver,
  showUsed = false,
): ProviderUsageAttention | null {
  now ??= Date.now();
  const window = selectPrimaryUsageWindow(limits, now);
  if (!window || window.usedPercent <= 90) return null;
  const label = window.label;
  const percent = remainingPercent(window);
  const reset = formatResetsIn(window, now, resolve);
  if (showUsed) {
    const used = usageLimitDisplayPercent(percent, true);
    const text = resolve(msg`${{ label }}: ${{ used }}% used`);
    return {
      severity: "warning",
      label: text,
      reason: reset ? resolve(msg`${{ label }}: ${{ used }}% used, ${{ resetsIn: reset }}`) : text,
    };
  }
  return {
    severity: "warning",
    label: resolve(msg`${{ label }} ${{ percent }}% left`),
    reason: reset
      ? resolve(msg`${{ label }} ${{ percent }}% left. ${{ reset }}.`)
      : resolve(msg`${{ label }} ${{ percent }}% left.`),
  };
}
