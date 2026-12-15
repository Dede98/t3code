import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Migrator from "effect/sql/Migrator";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as DatabaseMigrationProgress from "./DatabaseMigrationProgress.ts";
import {
  DATABASE_MIGRATIONS_FINISHED_MESSAGE,
  DATABASE_MIGRATIONS_STARTED_MESSAGE,
  formatDatabaseMigrationProgress,
} from "@t3tools/shared/databaseMigrationLog";

import Migration0001 from "./Migrations/001_OrchestrationEvents.ts";
import Migration0002 from "./Migrations/002_OrchestrationCommandReceipts.ts";
import Migration0003 from "./Migrations/003_CheckpointDiffBlobs.ts";
import Migration0004 from "./Migrations/004_ProviderSessionRuntime.ts";
import Migration0005 from "./Migrations/005_Projections.ts";
import Migration0006 from "./Migrations/006_ProjectionThreadSessionRuntimeModeColumns.ts";
import Migration0007 from "./Migrations/007_ProjectionThreadMessageAttachments.ts";
import Migration0008 from "./Migrations/008_ProjectionThreadActivitySequence.ts";
import Migration0009 from "./Migrations/009_ProviderSessionRuntimeMode.ts";
import Migration0010 from "./Migrations/010_ProjectionThreadsRuntimeMode.ts";
import Migration0011 from "./Migrations/011_OrchestrationThreadCreatedRuntimeMode.ts";
import Migration0012 from "./Migrations/012_ProjectionThreadsInteractionMode.ts";
import Migration0013 from "./Migrations/013_ProjectionThreadProposedPlans.ts";
import Migration0014 from "./Migrations/014_ProjectionThreadProposedPlanImplementation.ts";
import Migration0015 from "./Migrations/015_ProjectionTurnsSourceProposedPlan.ts";
import Migration0016 from "./Migrations/016_CanonicalizeModelSelections.ts";
import Migration0017 from "./Migrations/017_ProjectionThreadsArchivedAt.ts";
import Migration0018 from "./Migrations/018_ProjectionThreadsArchivedAtIndex.ts";
import Migration0019 from "./Migrations/019_ProjectionSnapshotLookupIndexes.ts";
import Migration0020 from "./Migrations/020_AuthAccessManagement.ts";
import Migration0021 from "./Migrations/021_AuthSessionClientMetadata.ts";
import Migration0022 from "./Migrations/022_AuthSessionLastConnectedAt.ts";
import Migration0023 from "./Migrations/023_ProjectionThreadShellSummary.ts";
import Migration0024 from "./Migrations/024_BackfillProjectionThreadShellSummary.ts";
import Migration0025 from "./Migrations/025_CleanupInvalidProjectionPendingApprovals.ts";
import Migration0026 from "./Migrations/026_CanonicalizeModelSelectionOptions.ts";
import Migration0027 from "./Migrations/027_ProviderSessionRuntimeInstanceId.ts";
import Migration0028 from "./Migrations/028_ProjectionThreadSessionInstanceId.ts";
import Migration0029 from "./Migrations/029_ProjectionThreadDetailOrderingIndexes.ts";
import Migration0030 from "./Migrations/030_ProjectionThreadShellArchiveIndexes.ts";
import Migration0031 from "./Migrations/031_AuthAuthorizationScopes.ts";
import Migration0032 from "./Migrations/032_AuthPairingProofKeyThumbprint.ts";
import Migration0033 from "./Migrations/034_ProjectionThreadsSettled.ts";
import Migration0034 from "./Migrations/035_ProjectionThreadsSnoozed.ts";
import Migration0035 from "./Migrations/036_ProjectionThreadTitleRegeneration.ts";
import Migration0036 from "./Migrations/037_ProjectionThreadsPinned.ts";
import Migration0037 from "./Migrations/038_ProjectionTurnsKeysetIndex.ts";
import Migration0038 from "./Migrations/039_ProjectionThreadsPinOrderKey.ts";
import Migration0039 from "./Migrations/040_ProjectionProjectsDefaultThreadEnvMode.ts";
import Migration0040 from "./Migrations/041_ProjectionProjectFaviconPath.ts";
import Migration0041 from "./Migrations/042_AuthSessionClientConnection.ts";
import Migration0042 from "./Migrations/043_ProjectionThreadLinkedPullRequest.ts";
import Migration0043 from "./Migrations/044_ProjectionThreadsUnsettledAt.ts";
import Migration0044 from "./Migrations/045_ClearAutomaticProjectModelDefaults.ts";
import Migration0045 from "./Migrations/046_ProjectionProjectsAutoPull.ts";
import Migration0046 from "./Migrations/047_RepairAutomaticSettlementTimestamps.ts";
import Migration0047 from "./Migrations/048_ProjectionProjectIcon.ts";
import Migration0048 from "./Migrations/049_ProjectionThreadBranchPullRequest.ts";
import Migration0049 from "./Migrations/050_ProjectionThreadsActiveOrderKey.ts";
import Migration0050 from "./Migrations/051_ProjectionThreadPullRequests.ts";
import Migration0051 from "./Migrations/052_ProjectionThreadMessageContext.ts";
import Migration0052 from "./Migrations/053_ProjectionThreadTitleState.ts";
import Migration0053 from "./Migrations/054_PullRequestFilesViewed.ts";
import ClaudeSessionStore from "./Migrations/033_ClaudeSessionStore.ts";
import Migration0054 from "./Migrations/055_ProjectionThreadsAutoSettleDisabledAt.ts";
import Migration0055 from "./Migrations/055_OrchestrationV2.ts";
import Migration0056 from "./Migrations/056_RemoveRedundantProjectionIndexes.ts";
import Migration0057 from "./Migrations/057_ScheduledTaskWebhooks.ts";
import Migration0058 from "./Migrations/058_WebhookRelayDeliveries.ts";
import Migration0059 from "./Migrations/059_McpAppModelContext.ts";
import Migration0060 from "./Migrations/060_ThreadSnapshotWindowIndexes.ts";
import Migration0061 from "./Migrations/061_PullRequestReviewGuides.ts";
import Migration0062 from "./Migrations/062_ThreadFailureLookupIndex.ts";
import Migration0063 from "./Migrations/063_DropUnusedV1Projections.ts";
import Migration0064 from "./Migrations/064_CanonicalizeThreadPullRequestLinks.ts";
import Migration0065 from "./Migrations/065_CodexUsageNativeTurnIndex.ts";
import Migration0066 from "./Migrations/066_RepairClientSettlementTimestamps.ts";
import Migration0067 from "./Migrations/067_WebhookDedupe.ts";
import Migration0068 from "./Migrations/068_ShellStopRequestIndex.ts";
import Migration0069 from "./Migrations/069_ThreadMessageSearch.ts";
import Migration0070 from "./Migrations/070_PeerLinks.ts";
import Migration0071 from "./Migrations/071_PeerLinkFence.ts";
import Migration0072 from "./Migrations/072_WaitingLinkRequestIndex.ts";
import Migration0073 from "./Migrations/073_ActiveTurnItemIndexes.ts";
import Migration0074 from "./Migrations/074_ExcludeAttachmentPlaceholdersFromSearch.ts";
import Migration0075 from "./Migrations/075_SubagentDeliveryState.ts";
import Migration0076 from "./Migrations/076_ProjectionProjectsPinArchive.ts";
import Migration0077 from "./Migrations/077_RepairBooleanSettledOverride.ts";
import Migration0078 from "./Migrations/078_DropOrchestrationEventCorrelationIndex.ts";
import Migration0079 from "./Migrations/079_DelegatedRecoveryIndexes.ts";
import Migration0080 from "./Migrations/080_ScheduledTaskThreadMode.ts";
import Migration0081 from "./Migrations/081_ProjectionMessageSearchText.ts";
import Migration0082 from "./Migrations/082_TurnItemConversationIndex.ts";
import Migration0083 from "./Migrations/083_CommandReadIndexes.ts";
import Migration0084 from "./Migrations/084_LastExecutedRunIndex.ts";
import Migration0085 from "./Migrations/085_TurnItemCounts.ts";
import Migration0086 from "./Migrations/086_QueuedTurnInputIndex.ts";
import Migration0087 from "./Migrations/087_ProjectionProjectsCustomTitle.ts";
import Migration0088 from "./Migrations/088_TurnItemTypeStatusIndex.ts";
import Migration0089 from "./Migrations/089_ShellThreadReadIndexes.ts";
import Migration0090 from "./Migrations/090_AuthConnectDevices.ts";
import Migration0091 from "./Migrations/091_AuthConnectDeniedRequests.ts";
import Migration0092 from "./Migrations/092_QueuedTurnInputIndexJsonValid.ts";
import Migration0093 from "./Migrations/093_ProviderTurnAttemptIndex.ts";
import Migration0094 from "./Migrations/094_TurnItemMessageOrdinalIndex.ts";
import Migration0095 from "./Migrations/095_TurnItemInlineWorkOutput.ts";
import Migration0096 from "./Migrations/096_RepairStaleTitleRegeneration.ts";
import Migration0097 from "./Migrations/097_IssueTrackerBindings.ts";
import Migration0098 from "./Migrations/098_ActiveShellIndexIndexes.ts";
import Migration0099 from "./Migrations/099_BackgroundRecoveryIndexes.ts";
import Migration0100 from "./Migrations/100_TurnStartReadIndexes.ts";
import Migration0101 from "./Migrations/101_DelegatedTaskReadIndexes.ts";
import Migration0102 from "./Migrations/102_ThreadItemCounts.ts";
import Migration0103 from "./Migrations/103_IssueTrackerAdditionalScopes.ts";
import Migration0104 from "./Migrations/104_ProjectionProjectsTrackedFolders.ts";
import Migration0105 from "./Migrations/105_TaskFolders.ts";
import Migration0106 from "./Migrations/106_WorktreePathKeyIndex.ts";
import Migration0107 from "./Migrations/107_DeferredSlashCommandIndex.ts";
import Migration0108 from "./Migrations/108_AgentFeedback.ts";
import Migration0109 from "./Migrations/109_IssueTrackerAccounts.ts";
import Migration0110 from "./Migrations/110_Workflows.ts";
import Migration0111 from "./Migrations/111_SupersededRunAttemptIndex.ts";
import Migration0112 from "./Migrations/112_LayoutCommandApprovals.ts";
import Migration0113 from "./Migrations/113_WorkflowSkippedRuns.ts";
import Migration0114 from "./Migrations/114_WorkflowRunIndexes.ts";
import Migration0115 from "./Migrations/115_WorkflowRunTags.ts";
import Migration0116 from "./Migrations/116_ForkHistoryMembership.ts";
import Migration0117 from "./Migrations/117_WorkflowMailSender.ts";
import Migration0118 from "./Migrations/118_WorkflowPools.ts";
import Migration0119 from "./Migrations/119_WorkflowRunSubject.ts";
import Migration0120 from "./Migrations/120_PeerLinkReachabilityErrors.ts";
import Migration0121 from "./Migrations/121_AgentFeedbackErrorCode.ts";
import Migration0122 from "./Migrations/122_WorkflowOpenedRunReceipts.ts";
import Migration0123 from "./Migrations/123_WorkflowRunTagIndex.ts";
import Migration0124 from "./Migrations/124_PullRequestThreadIndex.ts";
import Migration0125 from "./Migrations/125_WorkflowRunReferenceLookup.ts";
import Migration0126 from "./Migrations/126_ScheduledTaskPendingOutcome.ts";
import Migration0127 from "./Migrations/127_ScheduledRunPromptIndex.ts";
import Migration0128 from "./Migrations/128_RunRestartContinuationIndex.ts";
import Migration0129 from "./Migrations/129_PendingSettleScripts.ts";
import Migration0130 from "./Migrations/130_CleanMessageSearchIndex.ts";
import Migration0131 from "./Migrations/131_WorkflowRunResultPreviews.ts";
import Migration0132 from "./Migrations/132_DropCommandReceiptSequenceIndex.ts";
import Migration0133 from "./Migrations/133_StripStoredToolOutputImageBytes.ts";
import Migration0134 from "./Migrations/134_RefreshLinkLabelSearchText.ts";
import Migration0135 from "./Migrations/135_ScheduledTaskGateScript.ts";
import Migration0136 from "./Migrations/136_DropUnusedNodeAndTurnItemIndexes.ts";
import Migration0137 from "./Migrations/137_EffectClaimIndex.ts";
import Migration0138 from "./Migrations/138_ActiveShellIndexDelegatedFrom.ts";
import Migration0139 from "./Migrations/139_TurnItemFoldPlanningIndexes.ts";
import Migration0140 from "./Migrations/140_LimitRecoveryWakeIndex.ts";
import Migration0141 from "./Migrations/141_PendingHandoffIndex.ts";
import Migration0142 from "./Migrations/142_ThreadWorktreeLookupIndex.ts";
import Migration0143 from "./Migrations/143_IssueThreadIndex.ts";
import Migration0144 from "./Migrations/144_ScheduledTaskSendMode.ts";
import Migration0145 from "./Migrations/145_SubagentResultTransferIndex.ts";
import Migration0146 from "./Migrations/146_EffectOutboxPruneIndex.ts";
import Migration0147 from "./Migrations/147_WorkflowStepThreadIndex.ts";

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

// Upstream ids. Each of these scans or rewrites every turn item, event, or message: 139 took 38s
// on a 10 GB database while the rest took milliseconds. Startup screens warn before these.
const LONG_MIGRATION_IDS: ReadonlySet<number> = new Set([
  60, 62, 64, 66, 68, 69, 72, 73, 81, 82, 85, 86, 88, 92, 94, 95, 99, 130, 133, 134, 139,
]);
// The same migration has another id in each lineage, so match by name.
const LONG_MIGRATION_NAMES: ReadonlySet<string> = new Set(
  migrationEntries.filter(([id]) => LONG_MIGRATION_IDS.has(id - 1)).map(([, name]) => name),
);

const makeMigrationLoader = (entries: ReadonlyArray<MigrationEntry>, throughId?: number) =>
  Migrator.fromRecord(
    Object.fromEntries(
      entries
        .filter(([id]) => throughId === undefined || id <= throughId)
        .map(([id, name, migration]) => [`${id}_${name}`, migration]),
    ),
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
    Effect.ensuring(Option.isSome(progress) ? Ref.set(progress.value.current, null) : Effect.void),
  );
  const migrations = executedMigrations.map(([id, name]) => `${id}_${name}`);
  yield* migrations.length === 0
    ? Effect.logDebug("Database schema is current")
    : Effect.log(DATABASE_MIGRATIONS_FINISHED_MESSAGE).pipe(Effect.annotateLogs({ migrations }));

  return executedMigrations;
});
