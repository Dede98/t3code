import type { SidebarRowLayout, SidebarRowToken } from "@t3tools/client-runtime/thread-row-layout";

export * from "@t3tools/client-runtime/thread-row-layout";

const SHARED_TEXT_CLASS_NAME = "min-w-0 max-w-max basis-0 grow-[100]";

/**
 * Text items split a crowded line evenly and give back what they don't need, so a short branch
 * keeps its full width beside a long project name. Spacers get only what the text leaves over.
 */
export function sidebarRowItemFlexClassName(token: SidebarRowToken, titleStretches: boolean) {
  switch (token.id) {
    case "spacer":
      return "min-w-0 flex-1";
    case "title":
      // A crowded line still leaves the title a few characters.
      return titleStretches
        ? "min-w-12 basis-0 grow-[100]"
        : "min-w-12 max-w-max basis-0 grow-[100]";
    case "projectName":
      return SHARED_TEXT_CLASS_NAME;
    case "branch":
    case "environment":
      return token.form === "compact" ? "shrink-0" : SHARED_TEXT_CLASS_NAME;
    default:
      return "shrink-0";
  }
}

/**
 * A pinned card keeps the top line and the title's line. Its other lines keep only the provider,
 * which then folds onto the title's line.
 */
export function compactSidebarRowLayout(layout: SidebarRowLayout): SidebarRowLayout {
  const titleLine =
    (["top", "middle", "bottom"] as const).find((line) =>
      layout[line].some((token) => token.id === "title"),
    ) ?? "middle";
  const dropped = (["middle", "bottom"] as const)
    .filter((line) => line !== titleLine)
    .flatMap((line) => layout[line].filter((token) => token.id !== "agents"));
  const kept = (line: "middle" | "bottom") =>
    line === titleLine ? layout[line] : layout[line].filter((token) => token.id === "agents");
  return {
    ...layout,
    middle: kept("middle"),
    bottom: kept("bottom"),
    hidden: [...layout.hidden, ...dropped.filter((token) => token.id !== "spacer")],
    keepLines: [],
  };
}
