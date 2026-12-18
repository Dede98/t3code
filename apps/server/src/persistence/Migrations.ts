import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Migrator from "effect/sql/Migrator";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as Option from "effect/Option";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Ref from "effect/Ref";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";
import {
  DATABASE_MIGRATIONS_FINISHED_MESSAGE,
  DATABASE_MIGRATIONS_STARTED_MESSAGE,
  formatDatabaseMigrationProgress,
} from "@t3tools/shared/databaseMigrationLog";

const Migration0001 = () => import("./Migrations/001_OrchestrationEvents.ts");
const Migration0002 = () => import("./Migrations/002_OrchestrationCommandReceipts.ts");
const Migration0003 = () => import("./Migrations/003_CheckpointDiffBlobs.ts");
const Migration0004 = () => import("./Migrations/004_ProviderSessionRuntime.ts");
const Migration0005 = () => import("./Migrations/005_Projections.ts");
const Migration0006 = () => import("./Migrations/006_ProjectionThreadSessionRuntimeModeColumns.ts");
const Migration0007 = () => import("./Migrations/007_ProjectionThreadMessageAttachments.ts");
const Migration0008 = () => import("./Migrations/008_ProjectionThreadActivitySequence.ts");
const Migration0009 = () => import("./Migrations/009_ProviderSessionRuntimeMode.ts");
const Migration0010 = () => import("./Migrations/010_ProjectionThreadsRuntimeMode.ts");
const Migration0011 = () => import("./Migrations/011_OrchestrationThreadCreatedRuntimeMode.ts");
const Migration0012 = () => import("./Migrations/012_ProjectionThreadsInteractionMode.ts");
const Migration0013 = () => import("./Migrations/013_ProjectionThreadProposedPlans.ts");
const Migration0014 = () =>
  import("./Migrations/014_ProjectionThreadProposedPlanImplementation.ts");
const Migration0015 = () => import("./Migrations/015_ProjectionTurnsSourceProposedPlan.ts");
const Migration0016 = () => import("./Migrations/016_CanonicalizeModelSelections.ts");
const Migration0017 = () => import("./Migrations/017_ProjectionThreadsArchivedAt.ts");
const Migration0018 = () => import("./Migrations/018_ProjectionThreadsArchivedAtIndex.ts");
const Migration0019 = () => import("./Migrations/019_ProjectionSnapshotLookupIndexes.ts");
const Migration0020 = () => import("./Migrations/020_AuthAccessManagement.ts");
const Migration0021 = () => import("./Migrations/021_AuthSessionClientMetadata.ts");
const Migration0022 = () => import("./Migrations/022_AuthSessionLastConnectedAt.ts");
const Migration0023 = () => import("./Migrations/023_ProjectionThreadShellSummary.ts");
const Migration0024 = () => import("./Migrations/024_BackfillProjectionThreadShellSummary.ts");
const Migration0025 = () => import("./Migrations/025_CleanupInvalidProjectionPendingApprovals.ts");
const Migration0026 = () => import("./Migrations/026_CanonicalizeModelSelectionOptions.ts");
const Migration0027 = () => import("./Migrations/027_ProviderSessionRuntimeInstanceId.ts");
const Migration0028 = () => import("./Migrations/028_ProjectionThreadSessionInstanceId.ts");
const Migration0029 = () => import("./Migrations/029_ProjectionThreadDetailOrderingIndexes.ts");
const Migration0030 = () => import("./Migrations/030_ProjectionThreadShellArchiveIndexes.ts");
const Migration0031 = () => import("./Migrations/031_AuthAuthorizationScopes.ts");
const Migration0032 = () => import("./Migrations/032_AuthPairingProofKeyThumbprint.ts");
const Migration0033 = () => import("./Migrations/034_ProjectionThreadsSettled.ts");
const Migration0034 = () => import("./Migrations/035_ProjectionThreadsSnoozed.ts");
const Migration0035 = () => import("./Migrations/036_ProjectionThreadTitleRegeneration.ts");
const Migration0036 = () => import("./Migrations/037_ProjectionThreadsPinned.ts");
const Migration0037 = () => import("./Migrations/038_ProjectionTurnsKeysetIndex.ts");
const Migration0038 = () => import("./Migrations/039_ProjectionThreadsPinOrderKey.ts");
const Migration0039 = () => import("./Migrations/040_ProjectionProjectsDefaultThreadEnvMode.ts");
const Migration0040 = () => import("./Migrations/041_ProjectionProjectFaviconPath.ts");
const Migration0041 = () => import("./Migrations/042_AuthSessionClientConnection.ts");
const Migration0042 = () => import("./Migrations/043_ProjectionThreadLinkedPullRequest.ts");
const Migration0043 = () => import("./Migrations/044_ProjectionThreadsUnsettledAt.ts");
const Migration0044 = () => import("./Migrations/045_ClearAutomaticProjectModelDefaults.ts");
const Migration0045 = () => import("./Migrations/046_ProjectionProjectsAutoPull.ts");
const Migration0046 = () => import("./Migrations/047_RepairAutomaticSettlementTimestamps.ts");
const Migration0047 = () => import("./Migrations/048_ProjectionProjectIcon.ts");
const Migration0048 = () => import("./Migrations/049_ProjectionThreadBranchPullRequest.ts");
const Migration0049 = () => import("./Migrations/050_ProjectionThreadsActiveOrderKey.ts");
const Migration0050 = () => import("./Migrations/051_ProjectionThreadPullRequests.ts");
const Migration0051 = () => import("./Migrations/052_ProjectionThreadMessageContext.ts");
const Migration0052 = () => import("./Migrations/053_ProjectionThreadTitleState.ts");
const Migration0053 = () => import("./Migrations/054_PullRequestFilesViewed.ts");
const ClaudeSessionStore = () => import("./Migrations/033_ClaudeSessionStore.ts");
const Migration0054 = () => import("./Migrations/055_ProjectionThreadsAutoSettleDisabledAt.ts");
const Migration0055 = () => import("./Migrations/055_OrchestrationV2.ts");
const Migration0056 = () => import("./Migrations/056_RemoveRedundantProjectionIndexes.ts");
const Migration0057 = () => import("./Migrations/057_ScheduledTaskWebhooks.ts");
const Migration0058 = () => import("./Migrations/058_WebhookRelayDeliveries.ts");
const Migration0059 = () => import("./Migrations/059_McpAppModelContext.ts");
const Migration0060 = () => import("./Migrations/060_ThreadSnapshotWindowIndexes.ts");
const Migration0061 = () => import("./Migrations/061_PullRequestReviewGuides.ts");
const Migration0062 = () => import("./Migrations/062_ThreadFailureLookupIndex.ts");
const Migration0063 = () => import("./Migrations/063_DropUnusedV1Projections.ts");
const Migration0064 = () => import("./Migrations/064_CanonicalizeThreadPullRequestLinks.ts");
const Migration0065 = () => import("./Migrations/065_CodexUsageNativeTurnIndex.ts");
const Migration0066 = () => import("./Migrations/066_RepairClientSettlementTimestamps.ts");
const Migration0067 = () => import("./Migrations/067_WebhookDedupe.ts");
const Migration0068 = () => import("./Migrations/068_ShellStopRequestIndex.ts");
const Migration0069 = () => import("./Migrations/069_ThreadMessageSearch.ts");
const Migration0070 = () => import("./Migrations/070_PeerLinks.ts");
const Migration0071 = () => import("./Migrations/071_PeerLinkFence.ts");
const Migration0072 = () => import("./Migrations/072_WaitingLinkRequestIndex.ts");
const Migration0073 = () => import("./Migrations/073_ActiveTurnItemIndexes.ts");
const Migration0074 = () => import("./Migrations/074_ExcludeAttachmentPlaceholdersFromSearch.ts");
const Migration0075 = () => import("./Migrations/075_SubagentDeliveryState.ts");
const Migration0076 = () => import("./Migrations/076_ProjectionProjectsPinArchive.ts");
const Migration0077 = () => import("./Migrations/077_RepairBooleanSettledOverride.ts");
const Migration0078 = () => import("./Migrations/078_DropOrchestrationEventCorrelationIndex.ts");
const Migration0079 = () => import("./Migrations/079_DelegatedRecoveryIndexes.ts");
const Migration0080 = () => import("./Migrations/080_ScheduledTaskThreadMode.ts");
const Migration0081 = () => import("./Migrations/081_ProjectionMessageSearchText.ts");
const Migration0082 = () => import("./Migrations/082_TurnItemConversationIndex.ts");
const Migration0083 = () => import("./Migrations/083_CommandReadIndexes.ts");
const Migration0084 = () => import("./Migrations/084_LastExecutedRunIndex.ts");
const Migration0085 = () => import("./Migrations/085_TurnItemCounts.ts");
const Migration0086 = () => import("./Migrations/086_QueuedTurnInputIndex.ts");
const Migration0087 = () => import("./Migrations/087_ProjectionProjectsCustomTitle.ts");
const Migration0088 = () => import("./Migrations/088_TurnItemTypeStatusIndex.ts");
const Migration0089 = () => import("./Migrations/089_ShellThreadReadIndexes.ts");
const Migration0090 = () => import("./Migrations/090_AuthConnectDevices.ts");
const Migration0091 = () => import("./Migrations/091_AuthConnectDeniedRequests.ts");
const Migration0092 = () => import("./Migrations/092_QueuedTurnInputIndexJsonValid.ts");
const Migration0093 = () => import("./Migrations/093_ProviderTurnAttemptIndex.ts");
const Migration0094 = () => import("./Migrations/094_TurnItemMessageOrdinalIndex.ts");
const Migration0095 = () => import("./Migrations/095_TurnItemInlineWorkOutput.ts");
const Migration0096 = () => import("./Migrations/096_RepairStaleTitleRegeneration.ts");
const Migration0097 = () => import("./Migrations/097_IssueTrackerBindings.ts");
const Migration0098 = () => import("./Migrations/098_ActiveShellIndexIndexes.ts");
const Migration0099 = () => import("./Migrations/099_BackgroundRecoveryIndexes.ts");
const Migration0100 = () => import("./Migrations/100_TurnStartReadIndexes.ts");
const Migration0101 = () => import("./Migrations/101_DelegatedTaskReadIndexes.ts");
const Migration0102 = () => import("./Migrations/102_ThreadItemCounts.ts");
const Migration0103 = () => import("./Migrations/103_IssueTrackerAdditionalScopes.ts");
const Migration0104 = () => import("./Migrations/104_ProjectionProjectsTrackedFolders.ts");
const Migration0105 = () => import("./Migrations/105_TaskFolders.ts");
const Migration0106 = () => import("./Migrations/106_WorktreePathKeyIndex.ts");
const Migration0107 = () => import("./Migrations/107_DeferredSlashCommandIndex.ts");
const Migration0108 = () => import("./Migrations/108_AgentFeedback.ts");
const Migration0109 = () => import("./Migrations/109_IssueTrackerAccounts.ts");
const Migration0110 = () => import("./Migrations/110_Workflows.ts");
const Migration0111 = () => import("./Migrations/111_SupersededRunAttemptIndex.ts");
const Migration0112 = () => import("./Migrations/112_LayoutCommandApprovals.ts");
const Migration0113 = () => import("./Migrations/113_WorkflowSkippedRuns.ts");
const Migration0114 = () => import("./Migrations/114_WorkflowRunIndexes.ts");
const Migration0115 = () => import("./Migrations/115_WorkflowRunTags.ts");
const Migration0116 = () => import("./Migrations/116_ForkHistoryMembership.ts");
const Migration0117 = () => import("./Migrations/117_WorkflowMailSender.ts");
const Migration0118 = () => import("./Migrations/118_WorkflowPools.ts");
const Migration0119 = () => import("./Migrations/119_WorkflowRunSubject.ts");
const Migration0120 = () => import("./Migrations/120_PeerLinkReachabilityErrors.ts");
const Migration0121 = () => import("./Migrations/121_AgentFeedbackErrorCode.ts");
const Migration0122 = () => import("./Migrations/122_WorkflowOpenedRunReceipts.ts");
const Migration0123 = () => import("./Migrations/123_WorkflowRunTagIndex.ts");
const Migration0124 = () => import("./Migrations/124_PullRequestThreadIndex.ts");
const Migration0125 = () => import("./Migrations/125_WorkflowRunReferenceLookup.ts");
const Migration0126 = () => import("./Migrations/126_ScheduledTaskPendingOutcome.ts");
const Migration0127 = () => import("./Migrations/127_ScheduledRunPromptIndex.ts");
const Migration0128 = () => import("./Migrations/128_RunRestartContinuationIndex.ts");
const Migration0129 = () => import("./Migrations/129_PendingSettleScripts.ts");
const Migration0130 = () => import("./Migrations/130_CleanMessageSearchIndex.ts");
const Migration0131 = () => import("./Migrations/131_WorkflowRunResultPreviews.ts");
const Migration0132 = () => import("./Migrations/132_DropCommandReceiptSequenceIndex.ts");
const Migration0133 = () => import("./Migrations/133_StripStoredToolOutputImageBytes.ts");
const Migration0134 = () => import("./Migrations/134_RefreshLinkLabelSearchText.ts");
const Migration0135 = () => import("./Migrations/135_ScheduledTaskGateScript.ts");
const Migration0136 = () => import("./Migrations/136_DropUnusedNodeAndTurnItemIndexes.ts");
const Migration0137 = () => import("./Migrations/137_EffectClaimIndex.ts");
const Migration0138 = () => import("./Migrations/138_ActiveShellIndexDelegatedFrom.ts");
const Migration0139 = () => import("./Migrations/139_TurnItemFoldPlanningIndexes.ts");
const Migration0140 = () => import("./Migrations/140_LimitRecoveryWakeIndex.ts");
const Migration0141 = () => import("./Migrations/141_PendingHandoffIndex.ts");
const Migration0142 = () => import("./Migrations/142_ThreadWorktreeLookupIndex.ts");
const Migration0143 = () => import("./Migrations/143_IssueThreadIndex.ts");
const Migration0144 = () => import("./Migrations/144_ScheduledTaskSendMode.ts");
const Migration0145 = () => import("./Migrations/145_SubagentResultTransferIndex.ts");
const Migration0146 = () => import("./Migrations/146_EffectOutboxPruneIndex.ts");
const Migration0147 = () => import("./Migrations/147_WorkflowStepThreadIndex.ts");
const Migration0148 = () => import("./Migrations/148_HomeWidgets.ts");
const Migration0149 = () => import("./Migrations/149_HomeWidgetInlineWorkOutput.ts");
const Migration0150 = () => import("./Migrations/150_ActiveThreadGroupIndex.ts");
const Migration0151 = () => import("./Migrations/151_WebhookTaskDueIndex.ts");
const Migration0152 = () => import("./Migrations/152_GuestShareLookupIndex.ts");
const Migration0153 = () => import("./Migrations/153_RunUpdatedEventIndex.ts");
const Migration0154 = () => import("./Migrations/154_WorkflowRunsByWorkflowIndex.ts");
const Migration0155 = () => import("./Migrations/155_WorkflowExpiryIndexes.ts");
const Migration0156 = () => import("./Migrations/156_WorkflowRunningStepIndex.ts");
const Migration0157 = () => import("./Migrations/157_FreshContextRunIndex.ts");
const Migration0158 = () => import("./Migrations/158_WorkflowRunsParentWaitIndex.ts");
const Migration0159 = () => import("./Migrations/159_LiveRunForkIndex.ts");
const Migration0160 = () => import("./Migrations/160_ProjectSettledThreadsIndex.ts");
const Migration0161 = () => import("./Migrations/161_TimelineHistoryReadIndexes.ts");

// Upstream migrations after 080, at upstream ids. A sync adds new ones here only: every
// lineage below appends them one id later, because ClaudeSessionStore took a slot before them.
const laterUpstreamMigrationEntries = [
  [81, "ProjectionMessageSearchText", Migration0081],
  [82, "TurnItemConversationIndex", Migration0082],
  [83, "CommandReadIndexes", Migration0083],
  [84, "LastExecutedRunIndex", Migration0084],
  [85, "TurnItemCounts", Migration0085],
  [86, "QueuedTurnInputIndex", Migration0086],
  [87, "ProjectionProjectsCustomTitle", Migration0087],
  [88, "TurnItemTypeStatusIndex", Migration0088],
  [89, "ShellThreadReadIndexes", Migration0089],
  [90, "AuthConnectDevices", Migration0090],
  [91, "AuthConnectDeniedRequests", Migration0091],
  [92, "QueuedTurnInputIndexJsonValid", Migration0092],
  [93, "ProviderTurnAttemptIndex", Migration0093],
  [94, "TurnItemMessageOrdinalIndex", Migration0094],
  [95, "TurnItemInlineWorkOutput", Migration0095],
  [96, "RepairStaleTitleRegeneration", Migration0096],
  [97, "IssueTrackerBindings", Migration0097],
  [98, "ActiveShellIndexIndexes", Migration0098],
  [99, "BackgroundRecoveryIndexes", Migration0099],
  [100, "TurnStartReadIndexes", Migration0100],
  [101, "DelegatedTaskReadIndexes", Migration0101],
  [102, "ThreadItemCounts", Migration0102],
  [103, "IssueTrackerAdditionalScopes", Migration0103],
  [104, "ProjectionProjectsTrackedFolders", Migration0104],
  [105, "TaskFolders", Migration0105],
  [106, "WorktreePathKeyIndex", Migration0106],
  [107, "DeferredSlashCommandIndex", Migration0107],
  [108, "AgentFeedback", Migration0108],
  [109, "IssueTrackerAccounts", Migration0109],
  [110, "Workflows", Migration0110],
  [111, "SupersededRunAttemptIndex", Migration0111],
  [112, "LayoutCommandApprovals", Migration0112],
  [113, "WorkflowSkippedRuns", Migration0113],
  [114, "WorkflowRunIndexes", Migration0114],
  [115, "WorkflowRunTags", Migration0115],
  [116, "ForkHistoryMembership", Migration0116],
  [117, "WorkflowMailSender", Migration0117],
  [118, "WorkflowPools", Migration0118],
  [119, "WorkflowRunSubject", Migration0119],
  [120, "PeerLinkReachabilityErrors", Migration0120],
  [121, "AgentFeedbackErrorCode", Migration0121],
  [122, "WorkflowOpenedRunReceipts", Migration0122],
  [123, "WorkflowRunTagIndex", Migration0123],
  [124, "PullRequestThreadIndex", Migration0124],
  [125, "WorkflowRunReferenceLookup", Migration0125],
  [126, "ScheduledTaskPendingOutcome", Migration0126],
  [127, "ScheduledRunPromptIndex", Migration0127],
  [128, "RunRestartContinuationIndex", Migration0128],
  [129, "PendingSettleScripts", Migration0129],
  [130, "CleanMessageSearchIndex", Migration0130],
  [131, "WorkflowRunResultPreviews", Migration0131],
  [132, "DropCommandReceiptSequenceIndex", Migration0132],
  [133, "StripStoredToolOutputImageBytes", Migration0133],
  [134, "RefreshLinkLabelSearchText", Migration0134],
  [135, "ScheduledTaskGateScript", Migration0135],
  [136, "DropUnusedNodeAndTurnItemIndexes", Migration0136],
  [137, "EffectClaimIndex", Migration0137],
  [138, "ActiveShellIndexDelegatedFrom", Migration0138],
  [139, "TurnItemFoldPlanningIndexes", Migration0139],
  [140, "LimitRecoveryWakeIndex", Migration0140],
  [141, "PendingHandoffIndex", Migration0141],
  [142, "ThreadWorktreeLookupIndex", Migration0142],
  [143, "IssueThreadIndex", Migration0143],
  [144, "ScheduledTaskSendMode", Migration0144],
  [145, "SubagentResultTransferIndex", Migration0145],
  [146, "EffectOutboxPruneIndex", Migration0146],
  [147, "WorkflowStepThreadIndex", Migration0147],
  [148, "HomeWidgets", Migration0148],
  [149, "HomeWidgetInlineWorkOutput", Migration0149],
  [150, "ActiveThreadGroupIndex", Migration0150],
  [151, "WebhookTaskDueIndex", Migration0151],
  [152, "GuestShareLookupIndex", Migration0152],
  [153, "RunUpdatedEventIndex", Migration0153],
  [154, "WorkflowRunsByWorkflowIndex", Migration0154],
  [155, "WorkflowExpiryIndexes", Migration0155],
  [156, "WorkflowRunningStepIndex", Migration0156],
  [157, "FreshContextRunIndex", Migration0157],
  [158, "WorkflowRunsParentWaitIndex", Migration0158],
  [159, "LiveRunForkIndex", Migration0159],
  [160, "ProjectSettledThreadsIndex", Migration0160],
  [161, "TimelineHistoryReadIndexes", Migration0161],
] as const;

const shiftedLaterMigrationEntries = laterUpstreamMigrationEntries.map(
  ([id, name, migration]) => [id + 1, name, migration] as const,
);

export const migrationEntries = [
  [1, "OrchestrationEvents", Migration0001],
  [2, "OrchestrationCommandReceipts", Migration0002],
  [3, "CheckpointDiffBlobs", Migration0003],
  [4, "ProviderSessionRuntime", Migration0004],
  [5, "Projections", Migration0005],
  [6, "ProjectionThreadSessionRuntimeModeColumns", Migration0006],
  [7, "ProjectionThreadMessageAttachments", Migration0007],
  [8, "ProjectionThreadActivitySequence", Migration0008],
  [9, "ProviderSessionRuntimeMode", Migration0009],
  [10, "ProjectionThreadsRuntimeMode", Migration0010],
  [11, "OrchestrationThreadCreatedRuntimeMode", Migration0011],
  [12, "ProjectionThreadsInteractionMode", Migration0012],
  [13, "ProjectionThreadProposedPlans", Migration0013],
  [14, "ProjectionThreadProposedPlanImplementation", Migration0014],
  [15, "ProjectionTurnsSourceProposedPlan", Migration0015],
  [16, "CanonicalizeModelSelections", Migration0016],
  [17, "ProjectionThreadsArchivedAt", Migration0017],
  [18, "ProjectionThreadsArchivedAtIndex", Migration0018],
  [19, "ProjectionSnapshotLookupIndexes", Migration0019],
  [20, "AuthAccessManagement", Migration0020],
  [21, "AuthSessionClientMetadata", Migration0021],
  [22, "AuthSessionLastConnectedAt", Migration0022],
  [23, "ProjectionThreadShellSummary", Migration0023],
  [24, "BackfillProjectionThreadShellSummary", Migration0024],
  [25, "CleanupInvalidProjectionPendingApprovals", Migration0025],
  [26, "CanonicalizeModelSelectionOptions", Migration0026],
  [27, "ProviderSessionRuntimeInstanceId", Migration0027],
  [28, "ProjectionThreadSessionInstanceId", Migration0028],
  [29, "ProjectionThreadDetailOrderingIndexes", Migration0029],
  [30, "ProjectionThreadShellArchiveIndexes", Migration0030],
  [31, "AuthAuthorizationScopes", Migration0031],
  [32, "AuthPairingProofKeyThumbprint", Migration0032],
  [33, "ProjectionThreadsSettled", Migration0033],
  [34, "ProjectionThreadsSnoozed", Migration0034],
  [35, "ProjectionThreadTitleRegeneration", Migration0035],
  [36, "ProjectionThreadsPinned", Migration0036],
  [37, "ProjectionTurnsKeysetIndex", Migration0037],
  [38, "ProjectionThreadsPinOrderKey", Migration0038],
  [39, "ProjectionProjectsDefaultThreadEnvMode", Migration0039],
  [40, "ProjectionProjectFaviconPath", Migration0040],
  [41, "AuthSessionClientConnection", Migration0041],
  [42, "ProjectionThreadLinkedPullRequest", Migration0042],
  [43, "ProjectionThreadsUnsettledAt", Migration0043],
  [44, "ClearAutomaticProjectModelDefaults", Migration0044],
  [45, "ProjectionProjectsAutoPull", Migration0045],
  [46, "RepairAutomaticSettlementTimestamps", Migration0046],
  [47, "ProjectionProjectIcon", Migration0047],
  [48, "ProjectionThreadBranchPullRequest", Migration0048],
  [49, "ProjectionThreadsActiveOrderKey", Migration0049],
  [50, "ProjectionThreadPullRequests", Migration0050],
  [51, "ProjectionThreadMessageContext", Migration0051],
  [52, "ProjectionThreadTitleState", Migration0052],
  [53, "PullRequestFilesViewed", Migration0053],
  [54, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  // Preserve this migration's schema. Future V2 schema changes need new migrations.
  [55, "OrchestrationV2", Migration0055],
  [56, "RemoveRedundantProjectionIndexes", Migration0056],
  [57, "ClaudeSessionStore", ClaudeSessionStore],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// These are ledger lineages, not aliases for migration numbers. Once applied,
// an ID/name pair never changes. Each lineage appends only its missing work.
const forkV1Entries = [
  ...migrationEntries.filter(([id]) => id < 33),
  [33, "ClaudeSessionStore", ClaudeSessionStore],
  ...migrationEntries
    .filter(([id]) => id >= 33 && id <= 53)
    .map(([id, name, migration]) => [id + 1, name, migration] as const),
] as const;

export const forkMigrationEntries = [
  ...forkV1Entries,
  [55, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  [56, "ForkOrchestrationV2", Migration0055],
  [57, "RemoveRedundantProjectionIndexes", Migration0056],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

export const forkIntegrationMigrationEntries = [
  ...forkV1Entries,
  [55, "ForkOrchestrationV2", Migration0055],
  [56, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  [57, "RemoveRedundantProjectionIndexes", Migration0056],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamIntegrationMigrationEntries = [
  ...migrationEntries.filter(([id]) => id <= 53),
  [54, "OrchestrationV2", Migration0055],
  [55, "ClaudeSessionStore", ClaudeSessionStore],
  [56, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  [57, "RemoveRedundantProjectionIndexes", Migration0056],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const preview54MigrationEntries = [
  ...migrationEntries.filter(([id]) => id <= 53),
  [54, "OrchestrationV2", Migration0055],
  [55, "RemoveRedundantProjectionIndexes", Migration0056],
  [56, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  [57, "ClaudeSessionStore", ClaudeSessionStore],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const preview53MigrationEntries = [
  ...migrationEntries.filter(([id]) => id <= 52),
  [53, "OrchestrationV2", Migration0055],
  [54, "PullRequestFilesViewed", Migration0053],
  [55, "RemoveRedundantProjectionIndexes", Migration0056],
  [56, "ProjectionThreadsAutoSettleDisabledAt", Migration0054],
  [57, "ClaudeSessionStore", ClaudeSessionStore],
  [58, "ScheduledTaskWebhooks", Migration0057],
  [59, "WebhookRelayDeliveries", Migration0058],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamWebhookMigrationEntries = [
  ...migrationEntries.filter(([id]) => id <= 56),
  [57, "ScheduledTaskWebhooks", Migration0057],
  [58, "WebhookRelayDeliveries", Migration0058],
  [59, "ClaudeSessionStore", ClaudeSessionStore],
  [60, "McpAppModelContext", Migration0059],
  [61, "ThreadSnapshotWindowIndexes", Migration0060],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have the app migrations at 59/60.
// Keep those records and append the fork's session store after them.
const upstreamMcpAppMigrationEntries = [
  ...upstreamWebhookMigrationEntries.filter(([id]) => id <= 58),
  [59, "McpAppModelContext", Migration0059],
  [60, "ThreadSnapshotWindowIndexes", Migration0060],
  [61, "ClaudeSessionStore", ClaudeSessionStore],
  [62, "PullRequestReviewGuides", Migration0061],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Upstream databases that already applied review guides keep that id/name pair.
const upstreamReviewGuideMigrationEntries = [
  ...upstreamMcpAppMigrationEntries.filter(([id]) => id <= 60),
  [61, "PullRequestReviewGuides", Migration0061],
  [62, "ClaudeSessionStore", ClaudeSessionStore],
  [63, "ThreadFailureLookupIndex", Migration0062],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have the failure index at 62.
// Preserve it and append only the missing native Claude session store.
const upstreamFailureIndexMigrationEntries = [
  ...upstreamReviewGuideMigrationEntries.filter(([id]) => id <= 61),
  [62, "ThreadFailureLookupIndex", Migration0062],
  [63, "ClaudeSessionStore", ClaudeSessionStore],
  [64, "DropUnusedV1Projections", Migration0063],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official databases may have used 63/64 before ever opening in the fork.
// Append the Claude store without changing an already recorded id/name pair.
const upstreamDropProjectionsMigrationEntries = [
  ...upstreamFailureIndexMigrationEntries.filter(([id]) => id <= 62),
  [63, "DropUnusedV1Projections", Migration0063],
  [64, "ClaudeSessionStore", ClaudeSessionStore],
  [65, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamCanonicalLinksMigrationEntries = [
  ...upstreamDropProjectionsMigrationEntries.filter(([id]) => id <= 63),
  [64, "CanonicalizeThreadPullRequestLinks", Migration0064],
  [65, "ClaudeSessionStore", ClaudeSessionStore],
  [66, "CodexUsageNativeTurnIndex", Migration0065],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamUsageIndexMigrationEntries = [
  ...upstreamCanonicalLinksMigrationEntries.filter(([id]) => id <= 64),
  [65, "CodexUsageNativeTurnIndex", Migration0065],
  [66, "ClaudeSessionStore", ClaudeSessionStore],
  [67, "RepairClientSettlementTimestamps", Migration0066],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamSettlementMigrationEntries = [
  ...upstreamUsageIndexMigrationEntries.filter(([id]) => id <= 65),
  [66, "RepairClientSettlementTimestamps", Migration0066],
  [67, "ClaudeSessionStore", ClaudeSessionStore],
  [68, "WebhookDedupe", Migration0067],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have webhook dedupe at 67.
const upstreamWebhookDedupeMigrationEntries = [
  ...upstreamSettlementMigrationEntries.filter(([id]) => id <= 66),
  [67, "WebhookDedupe", Migration0067],
  [68, "ClaudeSessionStore", ClaudeSessionStore],
  [69, "ShellStopRequestIndex", Migration0068],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have the shell stop index at 68.
const upstreamShellStopIndexMigrationEntries = [
  ...upstreamWebhookDedupeMigrationEntries.filter(([id]) => id <= 67),
  [68, "ShellStopRequestIndex", Migration0068],
  [69, "ClaudeSessionStore", ClaudeSessionStore],
  [70, "ThreadMessageSearch", Migration0069],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have message search at 69.
const upstreamThreadMessageSearchMigrationEntries = [
  ...upstreamShellStopIndexMigrationEntries.filter(([id]) => id <= 68),
  [69, "ThreadMessageSearch", Migration0069],
  [70, "ClaudeSessionStore", ClaudeSessionStore],
  [71, "PeerLinks", Migration0070],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Keep official peer-link ledger entries and append the missing Claude store.
const upstreamPeerLinksMigrationEntries = [
  ...upstreamThreadMessageSearchMigrationEntries.filter(([id]) => id <= 69),
  [70, "PeerLinks", Migration0070],
  [71, "ClaudeSessionStore", ClaudeSessionStore],
  [72, "PeerLinkFence", Migration0071],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamPeerLinkFenceMigrationEntries = [
  ...upstreamPeerLinksMigrationEntries.filter(([id]) => id <= 70),
  [71, "PeerLinkFence", Migration0071],
  [72, "ClaudeSessionStore", ClaudeSessionStore],
  [73, "WaitingLinkRequestIndex", Migration0072],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamWaitingLinkRequestMigrationEntries = [
  ...upstreamPeerLinkFenceMigrationEntries.filter(([id]) => id <= 71),
  [72, "WaitingLinkRequestIndex", Migration0072],
  [73, "ClaudeSessionStore", ClaudeSessionStore],
  [74, "ActiveTurnItemIndexes", Migration0073],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamActiveTurnItemIndexesMigrationEntries = [
  ...upstreamWaitingLinkRequestMigrationEntries.filter(([id]) => id <= 72),
  [73, "ActiveTurnItemIndexes", Migration0073],
  [74, "ClaudeSessionStore", ClaudeSessionStore],
  [75, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have 074-077 before opening in the fork.
const upstreamAttachmentSearchMigrationEntries = [
  ...upstreamActiveTurnItemIndexesMigrationEntries.filter(([id]) => id <= 73),
  [74, "ExcludeAttachmentPlaceholdersFromSearch", Migration0074],
  [75, "ClaudeSessionStore", ClaudeSessionStore],
  [76, "SubagentDeliveryState", Migration0075],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamSubagentDeliveryMigrationEntries = [
  ...upstreamAttachmentSearchMigrationEntries.filter(([id]) => id <= 74),
  [75, "SubagentDeliveryState", Migration0075],
  [76, "ClaudeSessionStore", ClaudeSessionStore],
  [77, "ProjectionProjectsPinArchive", Migration0076],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamProjectPinArchiveMigrationEntries = [
  ...upstreamSubagentDeliveryMigrationEntries.filter(([id]) => id <= 75),
  [76, "ProjectionProjectsPinArchive", Migration0076],
  [77, "ClaudeSessionStore", ClaudeSessionStore],
  [78, "RepairBooleanSettledOverride", Migration0077],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamSettledOverrideRepairMigrationEntries = [
  ...upstreamProjectPinArchiveMigrationEntries.filter(([id]) => id <= 76),
  [77, "RepairBooleanSettledOverride", Migration0077],
  [78, "ClaudeSessionStore", ClaudeSessionStore],
  [79, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

const upstreamDropCorrelationIndexMigrationEntries = [
  ...upstreamSettledOverrideRepairMigrationEntries.filter(([id]) => id <= 77),
  [78, "DropOrchestrationEventCorrelationIndex", Migration0078],
  [79, "ClaudeSessionStore", ClaudeSessionStore],
  [80, "DelegatedRecoveryIndexes", Migration0079],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have delegated recovery indexes at 79.
const upstreamDelegatedRecoveryIndexesMigrationEntries = [
  ...upstreamDropCorrelationIndexMigrationEntries.filter(([id]) => id <= 78),
  [79, "DelegatedRecoveryIndexes", Migration0079],
  [80, "ClaudeSessionStore", ClaudeSessionStore],
  [81, "ScheduledTaskThreadMode", Migration0080],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases may already have the scheduled task thread mode at 80.
const upstreamScheduledTaskThreadModeMigrationEntries = [
  ...upstreamDelegatedRecoveryIndexesMigrationEntries.filter(([id]) => id <= 79),
  [80, "ScheduledTaskThreadMode", Migration0080],
  [81, "ClaudeSessionStore", ClaudeSessionStore],
  ...shiftedLaterMigrationEntries,
] as const;

// Official upstream databases at head 81 or later keep their ids up to that head. The Claude
// store follows it, and the rest of the later migrations run one id after their upstream id.
const upstreamHeadMigrationEntries = (head: number) => [
  ...upstreamScheduledTaskThreadModeMigrationEntries.filter(([id]) => id <= 80),
  ...laterUpstreamMigrationEntries.filter(([id]) => id <= head),
  [head + 1, "ClaudeSessionStore", ClaudeSessionStore] as const,
  ...shiftedLaterMigrationEntries.filter(([id]) => id > head + 1),
];

export const migrationManifest = migrationEntries.map(([id, name]) => [id, name] as const);

type MigrationEntry = readonly [number, string, (typeof migrationEntries)[number][2]];

// Upstream ids. Startup screens warn before steps that scan or rewrite every turn item, event, or
// message.
const LONG_MIGRATION_IDS: ReadonlySet<number> = new Set([
  60, 62, 64, 66, 68, 69, 72, 73, 81, 82, 85, 86, 88, 92, 94, 95, 99, 130, 133, 134, 139, 149, 153,
  161,
]);
// The same migration has another id in each lineage, so match by name.
const LONG_MIGRATION_NAMES: ReadonlySet<string> = new Set(
  migrationEntries.filter(([id]) => LONG_MIGRATION_IDS.has(id - 1)).map(([, name]) => name),
);

// The scans the prefetch is for. The same migration has another id in each lineage.
const PREFETCHED_MIGRATION_NAMES: ReadonlySet<string> = new Set([
  "TurnItemFoldPlanningIndexes",
  "HomeWidgetInlineWorkOutput",
  "RunUpdatedEventIndex",
]);

// On cold APFS files, skipping overflow pages defeats read-ahead during the item and event scans.
// Read sequentially alongside SQLite. Closing a second descriptor in this process would release
// SQLite's POSIX locks, so a scoped child does the read and discards the bytes.
const prefetchMigrationPages = Effect.fn("prefetchMigrationPages")(function* () {
  if ((yield* HostProcess.Platform) !== "darwin") return;
  const spawner = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
  if (Option.isNone(spawner)) return;
  const sql = yield* SqlClient.SqlClient;
  const [db] = yield* sql<{ file: string; bytes: number }>`
    SELECT file, page_count * page_size AS bytes
    FROM pragma_database_list, pragma_page_count, pragma_page_size
    WHERE name = 'main'
  `;
  const MiB = 1024 * 1024;
  if (!db?.file || db.bytes < 128 * MiB) return;
  const totalMemory = yield* HostProcess.TotalMemoryBytes;
  const blocks = Math.floor(totalMemory() / 2 / MiB);
  yield* spawner.value.spawn(
    ChildProcess.make("/bin/dd", [`if=${db.file}`, "of=/dev/null", "bs=1m", `count=${blocks}`], {
      stdin: "ignore",
      stdout: "ignore",
      stderr: "ignore",
    }),
  );
}, Effect.ignore);

const makeMigrationLoader = (
  entries: ReadonlyArray<MigrationEntry>,
  throughId?: number,
): Migrator.Loader<never> =>
  Effect.succeed(
    entries
      .filter(([id]) => throughId === undefined || id <= throughId)
      .map(([id, name, load]) => [id, name, Effect.promise(load)] as const),
  );

// V2's schema migrations start at 55 after the legacy schema migrations. Fork
// and preview lineages record other names there, but every lineage needs each
// of its ids from 55 on.
const FIRST_V2_MIGRATION_ID = 55;
export const BUILD_MIGRATION_HEAD = Math.max(...migrationManifest.map(([id]) => id));
type MigrationRow = { readonly id: number; readonly name: string };

// A track switch is safe only when this build knows the recorded V2 history. Older
// databases can have site-local migrations before V2, so those remain warnings.
// Startup selects this ledger's lineage, V2 previews included, so check against that lineage.
export function checkMigrationHistory(
  recorded: ReadonlyArray<MigrationRow>,
  throughId = BUILD_MIGRATION_HEAD,
) {
  const entries = selectMigrationEntries(recorded);
  const lineageNames = new Map<number, string>(entries.map(([id, name]) => [id, name]));
  const unknown = recorded.findLast(
    ({ id }) => id >= FIRST_V2_MIGRATION_ID && !lineageNames.has(id),
  );
  if (unknown) {
    return {
      reason: `This T3 Code build does not support database migration ${unknown.id}_${unknown.name}. Its latest migration is ${BUILD_MIGRATION_HEAD}. Start the build that wrote the database or update to a release that includes this migration.`,
    };
  }

  // The migrator skips everything up to the highest recorded id, whatever name was recorded.
  const latest = recorded.at(-1)?.id ?? 0;
  const names = new Map(recorded.map(({ id, name }) => [id, name]));
  for (const [id, name] of entries) {
    if (id < FIRST_V2_MIGRATION_ID || id > latest || id > throughId) continue;
    const actual = names.get(id);
    if (actual !== name) {
      return {
        reason: `This database's migration history would skip ${id}_${name} (recorded: ${actual ?? "nothing"}). Start the build that wrote it, or report this migration history so an upgrade path can be added.`,
      };
    }
  }
  return { entries, lineageNames, latest };
}

export const checkMigrations = Effect.fn("checkMigrations")(function* (throughId?: number) {
  const sql = yield* SqlClient.SqlClient;
  const tables = yield* sql`
    SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'effect_sql_migrations'
  `;
  if (tables.length === 0) return { latest: 0, entries: selectMigrationEntries([]) };
  const recorded = yield* sql<MigrationRow>`
    SELECT migration_id AS id, name FROM effect_sql_migrations ORDER BY migration_id
  `;
  const result = checkMigrationHistory(recorded, throughId);
  if (result.reason !== undefined) {
    return yield* new Migrator.MigrationError({ kind: "BadState", message: result.reason });
  }
  const divergent = recorded.flatMap(({ id, name }) => {
    const expected = result.lineageNames.get(id);
    return expected === name ? [] : [`${id}:${name} (this build: ${expected ?? "unknown"})`];
  });
  if (divergent.length > 0) {
    yield* Effect.logWarning(
      "Database migration history diverges from this build; recorded migration ids are skipped, not reconciled by name.",
    ).pipe(Effect.annotateLogs({ divergent }));
  }
  return { latest: result.latest, entries: result.entries };
});

export const isDatabaseBusy = (cause: unknown) =>
  SqlError.isSqlError(cause) && cause.reason._tag === "LockTimeoutError";

// Closing a writer can checkpoint a WAL left by a crashed server, even without a single write.
export const checkDatabaseFile = Effect.fn("checkDatabaseFile")(function* (
  filename: string,
  options?: {
    readonly writerWorker?: boolean;
    readonly sqliteClientLayer?: typeof NodeSqliteClient.layer;
  },
) {
  const clientLayer = options?.sqliteClientLayer ?? NodeSqliteClient.layer;
  yield* checkMigrations().pipe(
    Effect.provide(
      clientLayer({
        ...(options?.writerWorker === undefined ? {} : { writerWorker: options.writerWorker }),
        filename,
        readonly: true,
      }),
    ),
  );
});

const run = Migrator.make({});

export interface RunMigrationsOptions {
  readonly toMigrationInclusive?: number | undefined;
}

// An official ledger past 80 matches the later upstream ids up to its head, where the fork's
// Claude store then follows. Ids there are contiguous from 81, so the first miss gives the head.
function selectLaterUpstreamMigrationEntries(has: (id: number, name: string) => boolean) {
  const missing = laterUpstreamMigrationEntries.findIndex(([id, name]) => !has(id, name));
  const head = 80 + (missing === -1 ? laterUpstreamMigrationEntries.length : missing);
  return head === 80
    ? upstreamScheduledTaskThreadModeMigrationEntries
    : upstreamHeadMigrationEntries(head);
}

function selectMigrationEntries(
  recorded: ReadonlyArray<MigrationRow>,
): ReadonlyArray<MigrationEntry> {
  const has = (id: number, name: string) =>
    recorded.some((row) => row.id === id && row.name === name);
  return has(33, "ClaudeSessionStore")
    ? has(55, "ForkOrchestrationV2")
      ? forkIntegrationMigrationEntries
      : forkMigrationEntries
    : has(55, "ClaudeSessionStore")
      ? upstreamIntegrationMigrationEntries
      : has(53, "OrchestrationV2")
        ? preview53MigrationEntries
        : has(54, "OrchestrationV2")
          ? preview54MigrationEntries
          : has(59, "McpAppModelContext")
            ? has(61, "PullRequestReviewGuides")
              ? has(62, "ThreadFailureLookupIndex")
                ? has(63, "DropUnusedV1Projections")
                  ? has(64, "CanonicalizeThreadPullRequestLinks")
                    ? has(65, "CodexUsageNativeTurnIndex")
                      ? has(66, "RepairClientSettlementTimestamps")
                        ? has(67, "WebhookDedupe")
                          ? has(68, "ShellStopRequestIndex")
                            ? has(69, "ThreadMessageSearch")
                              ? has(70, "PeerLinks")
                                ? has(71, "PeerLinkFence")
                                  ? has(72, "WaitingLinkRequestIndex")
                                    ? has(73, "ActiveTurnItemIndexes")
                                      ? has(74, "ExcludeAttachmentPlaceholdersFromSearch")
                                        ? has(75, "SubagentDeliveryState")
                                          ? has(76, "ProjectionProjectsPinArchive")
                                            ? has(77, "RepairBooleanSettledOverride")
                                              ? has(78, "DropOrchestrationEventCorrelationIndex")
                                                ? has(79, "DelegatedRecoveryIndexes")
                                                  ? has(80, "ScheduledTaskThreadMode")
                                                    ? selectLaterUpstreamMigrationEntries(has)
                                                    : upstreamDelegatedRecoveryIndexesMigrationEntries
                                                  : upstreamDropCorrelationIndexMigrationEntries
                                                : upstreamSettledOverrideRepairMigrationEntries
                                              : upstreamProjectPinArchiveMigrationEntries
                                            : upstreamSubagentDeliveryMigrationEntries
                                          : upstreamAttachmentSearchMigrationEntries
                                        : upstreamActiveTurnItemIndexesMigrationEntries
                                      : upstreamWaitingLinkRequestMigrationEntries
                                    : upstreamPeerLinkFenceMigrationEntries
                                  : upstreamPeerLinksMigrationEntries
                                : upstreamThreadMessageSearchMigrationEntries
                              : upstreamShellStopIndexMigrationEntries
                            : upstreamWebhookDedupeMigrationEntries
                          : upstreamSettlementMigrationEntries
                        : upstreamUsageIndexMigrationEntries
                      : upstreamCanonicalLinksMigrationEntries
                    : upstreamDropProjectionsMigrationEntries
                  : upstreamFailureIndexMigrationEntries
                : upstreamReviewGuideMigrationEntries
              : upstreamMcpAppMigrationEntries
            : has(57, "ScheduledTaskWebhooks")
              ? upstreamWebhookMigrationEntries
              : migrationEntries;
}

export const runMigrations = Effect.fn("runMigrations")(function* ({
  toMigrationInclusive,
}: RunMigrationsOptions = {}) {
  const progress = yield* Effect.serviceOption(DatabaseMigrationProgress.DatabaseMigrationProgress);
  const sql = yield* SqlClient.SqlClient;
  // Known fork and preview lineages are selected, not rewritten, so there is no preview reconcile.
  const { latest: latestRecordedId, entries } = yield* checkMigrations(toMigrationInclusive);
  const pending = entries.filter(
    ([id]) =>
      id > latestRecordedId && (toMigrationInclusive === undefined || id <= toMigrationInclusive),
  );
  // The desktop waits past its readiness budget until the finished line follows this one.
  if (pending.length > 0) yield* Effect.log(DATABASE_MIGRATIONS_STARTED_MESSAGE);
  // One transaction per migration: an index build on a large database can take minutes, and a
  // restart then resumes after the last finished migration instead of rolling all of them back.
  const executedMigrations: Array<readonly [id: number, name: string]> = [];
  yield* Effect.gen(function* () {
    if (latestRecordedId > 0 && pending.some(([, name]) => PREFETCHED_MIGRATION_NAMES.has(name))) {
      yield* prefetchMigrationPages();
    }
    for (const [index, [id, name]] of pending.entries()) {
      const step = {
        current: index + 1,
        total: pending.length,
        ...(LONG_MIGRATION_NAMES.has(name) ? { long: true } : {}),
      };
      if (Option.isSome(progress)) {
        yield* Ref.set(progress.value.current, step);
      }
      if (latestRecordedId > 0) {
        yield* Effect.log(formatDatabaseMigrationProgress(step)).pipe(
          Effect.annotateLogs({
            migration: `${id}_${name}`,
            progress: `${index + 1} of ${pending.length}`,
          }),
        );
      }
      const executed = yield* run({ loader: makeMigrationLoader(entries, id) });
      // Effect's migrator treats every ledger constraint failure as a concurrent runner and
      // returns []. A competing runner has committed this row; a rejected insert has not, and
      // must not let the server start against an unupgraded schema.
      if (executed.length === 0) {
        const completed = yield* sql`
          SELECT 1 FROM effect_sql_migrations WHERE migration_id = ${id} AND name = ${name}
        `;
        if (completed.length === 0) {
          return yield* new Migrator.MigrationError({
            kind: "Failed",
            message: `Database migration did not complete: ${id}_${name}`,
          });
        }
      }
      executedMigrations.push(...executed);
    }
  }).pipe(
    Effect.scoped,
    Effect.ensuring(Option.isSome(progress) ? Ref.set(progress.value.current, null) : Effect.void),
  );
  const migrations = executedMigrations.map(([id, name]) => `${id}_${name}`);
  yield* migrations.length === 0
    ? Effect.logDebug("Database schema is current")
    : Effect.log(DATABASE_MIGRATIONS_FINISHED_MESSAGE).pipe(Effect.annotateLogs({ migrations }));

  return executedMigrations;
});
