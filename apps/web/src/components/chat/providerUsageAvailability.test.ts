import { mSource } from "gt-react";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
  type ServerProviderUsageLimits,
  type ServerProviderUsageWindow,
  UsageLimitSourceId,
  type UsageLimitSourceSnapshot,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import {
  boundQuotaAccounts,
  getProviderUsageAttention,
  hasUsageMeter,
  selectPrimaryUsageWindow,
} from "./providerUsageAvailability";

const now = Date.parse("2026-09-07T10:00:00Z");
const session: ServerProviderUsageWindow = {
  id: "five_hour",
  kind: "session",
  label: "Session",
  usedPercent: 20,
};
const weekly: ServerProviderUsageWindow = {
  id: "seven_day",
  kind: "weekly",
  label: "Weekly",
  usedPercent: 50,
};
const limits = (windows: readonly ServerProviderUsageWindow[]): ServerProviderUsageLimits => ({
  checkedAt: new Date(now).toISOString(),
  windows,
});

describe("composer limits", () => {
  it("prefers session headroom and falls back to weekly or monthly plans", () => {
    expect(selectPrimaryUsageWindow(limits([weekly, session]), now)).toEqual(session);
    expect(selectPrimaryUsageWindow(limits([weekly]), now)).toEqual(weekly);
    const monthly = { ...weekly, kind: "monthly" as const, id: "primary", label: "Monthly" };
    expect(selectPrimaryUsageWindow(limits([monthly]), now)).toEqual(monthly);
  });
  it("surfaces the most constrained window above ninety percent", () => {
    const critical = { ...weekly, usedPercent: 99 };
    expect(selectPrimaryUsageWindow(limits([session, critical]), now)).toEqual(critical);
    expect(getProviderUsageAttention(limits([session, critical]), now, mSource)).toMatchObject({
      severity: "warning",
      label: "Weekly 1% left",
    });
    expect(
      getProviderUsageAttention(limits([session, critical]), now, mSource, true),
    ).toMatchObject({ label: "Weekly: 99% used" });
  });
  it("warns without asserting rejection for an exhausted general or scoped quota", () => {
    for (const window of [session, { ...weekly, id: "weekly_scoped_fable_5", label: "Fable 5" }]) {
      expect(
        getProviderUsageAttention(limits([{ ...window, usedPercent: 100 }]), now, mSource),
      ).toMatchObject({ severity: "warning", label: `${window.label} 0% left` });
    }
  });
  it("drops expired warnings and accepts replenished windows after refresh or reset", () => {
    const exhausted = { ...weekly, usedPercent: 100, resetsAt: new Date(now + 1000).toISOString() };
    expect(getProviderUsageAttention(limits([exhausted]), now, mSource)).not.toBeNull();
    expect(getProviderUsageAttention(limits([exhausted]), now + 1000, mSource)).toBeNull();
    expect(
      getProviderUsageAttention(limits([{ ...exhausted, usedPercent: 0 }]), now, mSource),
    ).toBeNull();
    expect(
      selectPrimaryUsageWindow(
        limits([{ ...exhausted, resetsAt: new Date(now).toISOString() }, session]),
        now,
      ),
    ).toEqual(session);
  });
  it("keeps unavailable or absent quota out of the meter and picker warnings", () => {
    for (const unavailable of [
      undefined,
      { reason: "unsupported" as const },
      { reason: "probeFailed" as const },
    ]) {
      const value = unavailable
        ? { ...limits([{ ...session, usedPercent: 100 }]), unavailable }
        : undefined;
      expect(selectPrimaryUsageWindow(value, now)).toBeNull();
      expect(getProviderUsageAttention(value, now, mSource)).toBeNull();
    }
  });
});

describe("composer limits from a quota source", () => {
  const instanceId = ProviderInstanceId.make("openrouter");
  const monthly = { id: "monthly", kind: "monthly", label: "Monthly", usedPercent: 35 } as const;
  const source: UsageLimitSourceSnapshot = {
    id: UsageLimitSourceId.make("quota"),
    kind: "http",
    label: "Quota server",
    checkedAt: new Date(now).toISOString(),
    accounts: [],
    quotaAccounts: [
      { id: "bound", label: "Work plan", providerInstanceId: instanceId, windows: [monthly] },
      { id: "unbound", label: "Unbound", windows: [monthly] },
      {
        id: "other",
        label: "Other plan",
        providerInstanceId: ProviderInstanceId.make("other"),
        windows: [monthly],
      },
    ],
  };
  const provider = (fields: Partial<ServerProvider>): ServerProvider => ({
    instanceId,
    driver: ProviderDriverKind.make("opencode"),
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: new Date(now).toISOString(),
    models: [],
    slashCommands: [],
    skills: [],
    ...fields,
  });

  it("reads only the quota accounts bound to the instance", () => {
    expect(boundQuotaAccounts(instanceId, [source])).toEqual([
      {
        key: JSON.stringify(["quota", "bound"]),
        label: "Work plan",
        checkedAt: source.checkedAt,
        windows: [monthly],
      },
    ]);
    expect(boundQuotaAccounts(instanceId, [{ ...source, kind: "cliproxy" }])).toEqual([]);
    const empty = { id: "empty", label: "Empty", providerInstanceId: instanceId, windows: [] };
    expect(boundQuotaAccounts(instanceId, [{ ...source, quotaAccounts: [empty] }])).toEqual([]);
  });
  it("shows a meter for a driver without subscription limits once a quota is bound", () => {
    const unsupported = { ...limits([]), unavailable: { reason: "unsupported" as const } };
    for (const fields of [{}, { usageLimits: unsupported }]) {
      expect(hasUsageMeter(provider(fields), false)).toBe(false);
      expect(hasUsageMeter(provider(fields), true)).toBe(true);
    }
    expect(hasUsageMeter(provider({ enabled: false }), true)).toBe(false);
    expect(hasUsageMeter(provider({ driver: ProviderDriverKind.make("codex") }), false)).toBe(true);
    expect(hasUsageMeter(provider({ usageLimits: limits([session]) }), false)).toBe(true);
  });
  it("picks the meter's window across the instance's own and its quota windows", () => {
    expect(selectPrimaryUsageWindow(undefined, now, [monthly])).toEqual(monthly);
    expect(selectPrimaryUsageWindow(limits([session]), now, [monthly])).toEqual(session);
    const critical = { ...monthly, usedPercent: 96 };
    expect(selectPrimaryUsageWindow(limits([session]), now, [critical])).toEqual(critical);
    const expired = { ...critical, resetsAt: new Date(now).toISOString() };
    expect(selectPrimaryUsageWindow(undefined, now, [expired])).toBeNull();
  });
});
