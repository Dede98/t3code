import type { EnvironmentId, ServerProvider, UsageLimitSourceSnapshots } from "@t3tools/contracts";
import { Link } from "@tanstack/react-router";
import { remainingPercent, usageLimitDisplayPercent } from "@t3tools/shared/usageLimits";
import { limitsNotice } from "@t3tools/shared/usageLimitsCopy";
import { T, useGT, useMessages } from "gt-react";
import { GaugeIcon } from "lucide-react";
import { useState } from "react";

import { useClientSettings } from "../../hooks/useSettings";
import { serverEnvironment } from "../../state/server";
import { useAtomCommand } from "../../state/use-atom-command";
import { LimitWindows, ResetCredits } from "../usage/UsageLimits";
import { readUsagePagePreferences, saveUsagePagePreferences } from "../usage/usagePagePreferences";
import { Button } from "../ui/button";
import { Popover, PopoverPopup, PopoverTrigger } from "../ui/popover";
import {
  boundQuotaAccounts,
  hasUsageMeter,
  selectPrimaryUsageWindow,
} from "./providerUsageAvailability";

export function ProviderUsageMeter(props: {
  provider: ServerProvider;
  environmentId: EnvironmentId | null;
  providerDisplayName: string;
  usageLimitSources: UsageLimitSourceSnapshots;
}) {
  const refreshProviders = useAtomCommand(serverEnvironment.refreshProviders, {
    reportFailure: false,
  });
  const [refreshing, setRefreshing] = useState(false);
  const [refreshError, setRefreshError] = useState<string | null>(null);
  const gt = useGT();
  const m = useMessages();
  const limits = props.provider.usageLimits;
  const [openedAt, setOpenedAt] = useState(Date.now);
  const quotaAccounts = boundQuotaAccounts(props.provider.instanceId, props.usageLimitSources);
  const hasQuotas = quotaAccounts.length > 0;
  const now = Math.max(
    openedAt,
    ...[limits?.checkedAt, ...quotaAccounts.map((account) => account.checkedAt)].flatMap((at) =>
      at ? [Date.parse(at)] : [],
    ),
  );
  const primary = selectPrimaryUsageWindow(
    limits,
    now,
    quotaAccounts.flatMap((account) => account.windows),
  );
  const ownNotice = limits ? limitsNotice(limits, m) : gt`Waiting for provider limits.`;
  // A bound quota stands in for limits the instance cannot report itself.
  const notice = hasQuotas && !limits?.needsUsageAccess ? null : ownNotice;
  const checkedAt =
    (limits && ownNotice === null ? limits.checkedAt : quotaAccounts[0]?.checkedAt) ??
    limits?.checkedAt;
  const showUsed = useClientSettings((settings) => settings.usageLimitsShowUsed);
  const percent = primary ? usageLimitDisplayPercent(remainingPercent(primary), showUsed) : 0;
  const named = primary !== null && primary.usedPercent > 90;
  const label = !primary
    ? gt`Limits -`
    : showUsed
      ? named
        ? gt`${{ label: primary.label }}: ${{ used: percent }}% used`
        : gt`${{ used: percent }}% used`
      : named
        ? gt`${{ label: primary.label }} ${{ percent }}% left`
        : gt`${{ percent }}% left`;

  if (!hasUsageMeter(props.provider, hasQuotas)) return null;

  const refresh = async () => {
    if (!props.environmentId || refreshing) return;
    setRefreshing(true);
    setRefreshError(null);
    const failed = await refreshProviders({
      environmentId: props.environmentId,
      // The server rereads limit sources only when it refreshes every instance.
      input: hasQuotas
        ? { limitsOnly: true }
        : { instanceId: props.provider.instanceId, limitsOnly: true },
    }).then(
      (result) => result._tag === "Failure",
      () => true,
    );
    if (failed) setRefreshError(gt`Could not refresh limits.`);
    setOpenedAt(Date.now());
    setRefreshing(false);
  };

  return (
    <Popover
      onOpenChange={(open) => {
        if (open) setOpenedAt(Date.now());
      }}
    >
      <PopoverTrigger
        render={
          <button
            type="button"
            className="inline-flex h-6 shrink-0 cursor-pointer items-center gap-1 rounded-md px-1.5 text-2xs tabular-nums text-muted-foreground outline-none hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset"
            aria-label={gt`${{ provider: props.providerDisplayName }} subscription limits: ${{ label }}`}
          >
            <GaugeIcon
              className="size-3.5"
              style={
                primary && primary.usedPercent > 90
                  ? {
                      color:
                        primary.usedPercent >= 100
                          ? "var(--color-red-500)"
                          : "var(--color-amber-500)",
                    }
                  : undefined
              }
            />
            <span className="max-w-56 truncate">{label}</span>
          </button>
        }
      />
      <PopoverPopup side="top" align="end" className="w-[min(26rem,calc(100vw-2rem))] max-w-none">
        <div className="flex flex-col gap-3">
          <div className="flex items-center justify-between gap-3">
            <div>
              <div className="text-xs font-medium">{props.providerDisplayName}</div>
              <div className="text-3xs text-muted-foreground">
                <T>Subscription limits</T>
              </div>
            </div>
            <Button
              size="xs"
              variant="outline"
              disabled={refreshing || !props.environmentId}
              onClick={() => void refresh()}
            >
              {refreshing ? gt`Refreshing…` : gt`Refresh`}
            </Button>
          </div>
          {notice ? <p className="text-xs text-muted-foreground">{notice}</p> : null}
          {limits && ownNotice === null ? (
            <LimitWindows
              driver={props.provider.driver}
              windows={limits.windows}
              now={now}
              compact
            />
          ) : null}
          {quotaAccounts.map((account) => (
            <div key={account.key} className="flex flex-col gap-1">
              <div className="text-3xs text-muted-foreground">{account.label}</div>
              <LimitWindows
                driver={props.provider.driver}
                windows={account.windows}
                now={now}
                compact
              />
            </div>
          ))}
          {!notice && !primary ? (
            <p className="text-xs text-muted-foreground">
              <T>Reset time passed. Refresh to check the current limits.</T>
            </p>
          ) : null}
          {refreshError ? (
            <p role="status" className="text-xs text-destructive">
              {refreshError}
            </p>
          ) : null}
          {limits?.resetCredits && props.environmentId ? (
            <ResetCredits
              environmentId={props.environmentId}
              input={{ instanceId: props.provider.instanceId }}
              credits={limits.resetCredits}
              now={now}
            />
          ) : null}
          <div className="flex items-center justify-between gap-3 border-t border-border/60 pt-2 text-3xs text-muted-foreground">
            <span>
              {checkedAt
                ? gt`Updated ${{ time: new Date(checkedAt).toLocaleTimeString() }}`
                : gt`No limits received`}
            </span>
            <Link
              to="/usage"
              onClick={() =>
                saveUsagePagePreferences({ ...readUsagePagePreferences(), metric: "limits" })
              }
              className="hover:text-foreground"
            >
              <T>View all limits</T>
            </Link>
          </div>
        </div>
      </PopoverPopup>
    </Popover>
  );
}
