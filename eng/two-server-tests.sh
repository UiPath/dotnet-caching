#!/usr/bin/env bash
# Runs the test classes that move a group between two servers, against TWO_SERVER_SRC and TWO_SERVER_DST.
# Their tests are skipped where the two primaries are not set.
#
#   eng/two-server-tests.sh <target framework>
set -euo pipefail

tfm=${1:?usage: $0 <target framework>}
classes=()
for c in AdmissionRecordingClaimTests FormatMoveEnableTests GenerationReaderTests InstanceExitPublicationTests \
         InstanceMarkerSweeperTests InstanceMirrorCommandsTests InstanceMoveClaimMirrorTests InstanceMoveClaimPendReleaseTests \
         InstanceMoveClaimTests InstanceMoveGateTests InstanceMovePassTests InstanceMoverTests InstanceNodeMoverTests \
         InstanceNodeTests InstancePromotionTests InstanceRecoveryTests InstanceRepairSweepTests \
         InstanceTransitionGenerationTests InstanceTransitionSequenceReviewTests InstanceTransitionSequenceTests \
         InstanceWitnessTests MarkExpiryTests MoveScriptsExitFenceTests MoveSidesTests RouterClaimTopologyTests ServerRecordWriterTests \
         MoveViewsTwoServerTests StageDriverInstanceExitTests StageDriverReviewTests StreamDrainGateTests TwoServerLeaseTests TwoServerStateReaderTests; do
  classes+=(-class "UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.$c")
done
for c in InstanceMoveBatchReadRedisTests InstanceMoveClearRedisTests InstanceMoveClientAdmissionTests InstanceMoveClientFillTests \
         InstanceMoveClientOperationsTests InstanceMoveClientSourceTests InstanceMoveClientTests InstanceMoveEndToEndTests \
         InstanceMoveEvidenceRedisTests InstanceMoveFillCompactionTests InstanceMoveFillCopiesTests InstanceMoveFillLoadTests InstanceMoveFillTests \
         InstanceMoveGroupStreamsTests InstanceMoveGroupsTests InstanceMoveHashClientTests InstanceMoveLostReplicaTests InstanceMoveRoutedCacheTests InstanceMoveRouterRedisTests \
         InstanceMoveStageChangeReadTests InstanceMoverPaceTests InstanceSetClientTests InstanceSetDrainTests \
         InstanceSetStateTests InstanceStateRebuildTests InstanceWholeMoveTests KeyMoveOtherServerSideTests MoveModePickFleetTests SimpleInstanceMoveTests; do
  classes+=(-class "UiPath.Caching.Migration.Tests.KeyMove.$c")
done

"./tests/UiPath.Caching.Migration.Tests/bin/Release/$tfm/UiPath.Caching.Migration.Tests" "${classes[@]}" -longRunning 120
