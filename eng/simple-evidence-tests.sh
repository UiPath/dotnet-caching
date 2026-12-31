#!/usr/bin/env bash
# Runs again, with the simple failover evidence, the test classes whose hosts and fleets run a whole key move or instance move.
# Against REDIS_CONNECTION_STRING, TWO_SERVER_SRC and TWO_SERVER_DST. A test of what only the strong evidence does skips itself.
#
#   eng/simple-evidence-tests.sh <target framework>
set -euo pipefail

tfm=${1:?usage: $0 <target framework>}
classes=()
for c in KeyMove.ClockSkewAlertTests KeyMove.GroupRollbackTests KeyMove.KeyMoveEvidenceTests KeyMove.KeyMoveLifecycleTests KeyMove.KeyMoveRestoreTests \
         KeyMove.KeyMoveStageRouteTests KeyMove.KeyMoveStandardLeftoverTests KeyMove.KeyMoveVersionDeleteTests \
         KeyMove.RouterWithoutSourceMoveTests KeyMove.StateRebuildTests KeyMoveHostTests \
         KeyMove.InstanceMoveEndToEndTests KeyMove.InstanceMoveEvidenceRedisTests KeyMove.InstanceMoveFactoryCacheEndToEndTests \
         KeyMove.InstanceMoveFillLoadTests KeyMove.InstanceMoveLostReplicaTests KeyMove.InstanceMoveRouterRedisTests KeyMove.InstanceMoveSuffixKeyTests KeyMove.InstanceMoveSweepTests \
         KeyMove.InstanceStateRebuildTests KeyMove.InstanceWholeMoveTests KeyMove.SimpleInstanceMoveTests; do
  classes+=(-class "UiPath.Caching.Migration.Tests.$c")
done

export KEYMOVE_FAILOVER_EVIDENCE=Simple
"./tests/UiPath.Caching.Migration.Tests/bin/Release/$tfm/UiPath.Caching.Migration.Tests" "${classes[@]}" -longRunning 120
