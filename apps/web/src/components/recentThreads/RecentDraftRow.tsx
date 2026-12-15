import { scopedThreadKey, scopeProjectRef } from "@t3tools/client-runtime/environment";
import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";
import { useGT } from "gt-react";
import { createPortal } from "react-dom";

import { type DraftId, useComposerDraftStore } from "../../composerDraftStore";
import { readProject } from "../../state/entities";
import { ProjectFavicon } from "../ProjectFavicon";
import { readThreadVisits } from "./recentThreadVisitsStore";

// Scoped thread keys start with an environment id, so a draft's visit needs its own prefix.
const DRAFT_VISIT_PREFIX = "draft-visit:";

export const draftVisitKey = (draftId: DraftId) => `${DRAFT_VISIT_PREFIX}${draftId}`;

export const draftIdOfVisit = (key: string): DraftId | null =>
  key.startsWith(DRAFT_VISIT_PREFIX) ? (key.slice(DRAFT_VISIT_PREFIX.length) as DraftId) : null;

/**
 * This window's visits, with a draft that became a thread listed as that thread. Leaving a draft
 * right after its first send never visits the thread's own route.
 */
export function readRecentVisits(): readonly string[] {
  const drafts = useComposerDraftStore.getState();
  const followed = readThreadVisits().map((key) => {
    const draftId = draftIdOfVisit(key);
    if (draftId === null) return key;
    const threadRef =
      drafts.getDraftSession(draftId)?.promotedTo ?? drafts.getPromotedDraftRedirect(draftId);
    return threadRef ? scopedThreadKey(threadRef) : key;
  });
  return [...new Set(followed)];
}

/** A discarded draft has nothing to open. */
export function isOpenableDraftVisit(key: string): boolean {
  const draftId = draftIdOfVisit(key);
  return draftId !== null && useComposerDraftStore.getState().getDraftSession(draftId) !== null;
}

export function RecentDraftRow(props: {
  readonly draftId: DraftId;
  readonly index: number;
  readonly count: number;
  readonly selected: boolean;
  readonly current: boolean;
  readonly environmentLabelById: ReadonlyMap<string, string>;
  readonly liveRegion: HTMLElement | null;
  readonly scrollRef: (node: HTMLElement | null) => void;
  readonly onChoose: () => void;
}) {
  const gt = useGT();
  const draft = useComposerDraftStore((state) => state.getDraftSession(props.draftId));
  if (draft === null) return null;
  const project: EnvironmentProject | null = readProject(
    scopeProjectRef(draft.environmentId, draft.projectId),
  );
  const environmentLabel = props.environmentLabelById.get(draft.environmentId) ?? null;
  const currentLabel = props.current ? gt({ context: "the thread you are on now" })`Current` : null;
  const subtitle = [project?.title, environmentLabel].filter(Boolean).join(" · ");
  const spoken = [
    gt`New thread`,
    project?.title,
    environmentLabel,
    currentLabel,
    gt`${{ position: props.index + 1 }} of ${{ count: props.count }}`,
  ]
    .filter(Boolean)
    .join(", ");

  return (
    <div
      ref={props.selected ? props.scrollRef : undefined}
      role="option"
      aria-selected={props.selected}
      aria-label={spoken}
      className="flex cursor-default select-none items-center gap-2.5 rounded-sm px-2 py-1.5 text-sm aria-selected:bg-accent aria-selected:text-accent-foreground"
      onClick={props.onChoose}
      // On macOS a primary click with Ctrl held, as the list is, is a context menu.
      onContextMenu={(event) => {
        if (event.button !== 0) return;
        event.preventDefault();
        props.onChoose();
      }}
    >
      {project ? <ProjectFavicon project={project} className="size-4 shrink-0" /> : null}
      <span aria-hidden="true" className="flex min-w-0 flex-1 flex-col">
        <span className="flex h-5 min-w-0 items-center gap-1.5">
          <span className="min-w-0 flex-1 truncate font-medium">{gt`New thread`}</span>
          {currentLabel ? (
            <span className="shrink-0 text-muted-foreground text-xs">{currentLabel}</span>
          ) : null}
        </span>
        <span className="h-4 min-w-0 truncate text-secondary-label text-xs">{subtitle}</span>
      </span>
      {props.selected && props.liveRegion ? createPortal(spoken, props.liveRegion) : null}
    </div>
  );
}
