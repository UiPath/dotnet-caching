#!/usr/bin/env bash
# Runs again, with the simple failover evidence, the test classes whose hosts and fleets run a whole key move or instance move.
# The tests between two servers run one after another, so they are split over two processes, each with a pair of its own:
# TWO_SERVER_SRC and TWO_SERVER_DST, and SECOND_TWO_SERVER_SRC and SECOND_TWO_SERVER_DST. The key moves run against REDIS_CONNECTION_STRING.
# A test of what only the strong evidence does skips itself.
#
#   eng/simple-evidence-tests.sh <target framework>
set -euo pipefail

tfm=${1:?usage: $0 <target framework>}
: "${SECOND_TWO_SERVER_SRC:?the second pair is not set}" "${SECOND_TWO_SERVER_DST:?the second pair is not set}"
export KEYMOVE_FAILOVER_EVIDENCE=Simple

run() {
  local classes=() c
  for c in "$@"; do
    classes+=(-class "UiPath.Caching.Migration.Tests.$c")
  done
  "./tests/UiPath.Caching.Migration.Tests/bin/Release/$tfm/UiPath.Caching.Migration.Tests" "${classes[@]}" -longRunning 120
}

TWO_SERVER_SRC=$SECOND_TWO_SERVER_SRC TWO_SERVER_DST=$SECOND_TWO_SERVER_DST \
  run KeyMove.InstanceMoveFillLoadTests KeyMove.InstanceMoveLostReplicaTests KeyMove.InstanceWholeMoveTests &
second=$!

status=0
run KeyMove.ClockSkewAlertTests KeyMove.GroupRollbackTests KeyMove.KeyMoveEvidenceTests KeyMove.KeyMoveLifecycleTests KeyMove.KeyMoveRestoreTests \
  KeyMove.KeyMoveStageRouteTests KeyMove.KeyMoveStandardLeftoverTests KeyMove.KeyMoveVersionDeleteTests \
  KeyMove.RouterWithoutSourceMoveTests KeyMove.StateRebuildTests KeyMoveHostTests \
  KeyMove.InstanceMoveEndToEndTests KeyMove.InstanceMoveEvidenceRedisTests KeyMove.InstanceMoveFactoryCacheEndToEndTests \
  KeyMove.InstanceMoveRouterRedisTests KeyMove.InstanceMoveSuffixKeyTests KeyMove.InstanceMoveSweepTests \
  KeyMove.InstanceStateRebuildTests KeyMove.SimpleInstanceMoveTests || status=$?
wait "$second" || status=$?
exit "$status"
