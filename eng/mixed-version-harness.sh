#!/usr/bin/env bash
# Run the mixed-version Redis tests after a Release build of the solution.
# Set TWO_SERVER_SRC to an independent Redis server to include the held-promotion cases.
# Usage: REDIS_CONNECTION_STRING=127.0.0.1:6379 eng/mixed-version-harness.sh [net10.0|net8.0]
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
export RUN_REDIS_INTEGRATION_TESTS=1
export REDIS_CONNECTION_STRING="${REDIS_CONNECTION_STRING:-127.0.0.1:6379}"
exec dotnet test --project tests/UiPath.Caching.Migration.Tests -c Release -f "${1:-net10.0}" --no-build \
  --filter-class \
    UiPath.Caching.Migration.Tests.MixedVersion.MixedVersionTests \
    UiPath.Caching.Migration.Tests.MixedVersion.GoldenPeerTests --output Detailed
