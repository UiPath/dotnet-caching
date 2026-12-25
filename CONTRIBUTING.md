# Contributing to UiPath.Caching

This document describes how to build the project, submit a pull request and report an issue.

## Build and test locally

Prerequisites:
- The .NET SDK that `global.json` pins (11.0), plus the .NET 10 runtime to run the `net10.0` tests
- Docker (for Redis integration tests)

```bash
git clone https://github.com/UiPath/dotnet-caching.git
cd dotnet-caching
docker run -d --name caching-redis -p 6379:6379 redis:7
dotnet build UiPath.Caching.slnx
RUN_REDIS_INTEGRATION_TESTS=1 dotnet test --solution UiPath.Caching.slnx
```

Without `RUN_REDIS_INTEGRATION_TESTS=1` the Redis-backed tests skip and the rest of the suite runs.

Five classes and one test of `UiPath.Caching.Migration.Tests` need a primary with a replica and fail on the single server above: `GroupRollbackTests`, `KeyMoveLifecycleTests`, `KeyMoveRestoreTests`, `KeyMoveStandardLeftoverTests`, `RouterWithoutSourceMoveTests` and `ClockSkewAlertTests.Writes_are_not_refused_while_a_clock_is_past_the_bound`. Start one with `servers=$(eng/keymove-kit.sh up replica) && eval "$servers"`, which also sets the connection strings the tests read. The script runs its containers on the host network, so turn on host networking first on Docker Desktop.

## Pull requests

- Branch off `main`. Branch name convention: `feat/<topic>`, `fix/<topic>`, `docs/<topic>`.
- One logical change per PR.
- Add or update tests for any behavior change.
- Update CHANGELOG.md under the top section, the one marked `Unreleased`.
- Commit messages follow [Conventional Commits](https://www.conventionalcommits.org/): `<type>(<scope>): <subject>`. Example: `feat(redis): add cluster sharding support`.

## Maintenance releases

A released minor line that still takes fixes lives on `release/X.Y` (for example `release/2.1`), cut from its `vX.Y.0` tag.

- Branch off `release/X.Y` and open the PR against it. Branch name convention: `fix/<topic>-X.Y`.
- A fix that also applies to `main` gets its own PR there. Neither line merges into the other.
- Add the entry under `## [Unreleased]` on the release branch. Just before tagging, a `docs: release X.Y.Z` PR cuts the section.
- Only repository admins create `release/*` branches and `v*` tags. The tag goes on the release branch, and its GitHub release is not marked Latest.

## Public API changes

The `src/` libraries track their public surface with [`Microsoft.CodeAnalysis.PublicApiAnalyzers`](https://github.com/dotnet/roslyn-analyzers/blob/main/src/PublicApiAnalyzers/PublicApiAnalyzers.Help.md). Any change to public or protected API must be reflected in that project's `PublicAPI.Unshipped.txt`, or the build fails (`RS0016` for additions, `RS0017` for removals).

Update the files automatically from the repo root:

```bash
dotnet format analyzers UiPath.Caching.slnx --diagnostics RS0016 RS0017
```

You can also apply the "Add to public API" code fix in your IDE. Entries already released live in `PublicAPI.Shipped.txt`; newly added members go in `PublicAPI.Unshipped.txt` and are promoted to shipped at release time. A public API change is also one of the signals that a [CLA](#contributor-license-agreement-cla) may be required.

## Sign-off (DCO)

This project uses the [Developer Certificate of Origin](https://developercertificate.org/): by contributing, you certify that you wrote the change or otherwise have the right to submit it under the project's license. Sign off every commit:

```bash
git commit -s
```

This appends a `Signed-off-by: Your Name <you@example.com>` trailer (using your `git config user.name` / `user.email`). Commits made through GitHub's web editor are signed off automatically.

## Contributor License Agreement (CLA)

Most contributions need only the DCO sign-off above. For **material or strategic** contributions, UiPath additionally requires a signed [Contributor License Agreement](./CLA.md). A maintainer will tell you when one applies by adding the `cla-required` label to your pull request. You don't need to sign one in advance.

A CLA is typically requested when a contribution is:

- material or product-critical;
- patent-sensitive;
- made by or on behalf of a corporate contributor (i.e. your employer holds IP rights in your work); or
- intended for broader commercial or product use.

An automated check may add a `needs-cla-review` label to flag a pull request for a maintainer to assess. The label is a prompt for human review. It does not mean that a CLA is required.

### How the CLA process works

1. A maintainer adds the `cla-required` label to your pull request, and an automated comment links to [CLA.md](./CLA.md). A `legal/cla` status check on the PR turns red while a CLA is outstanding.
2. Read [CLA.md](./CLA.md), complete the section that applies to you (Option A for an individual contributor or Option B for a corporate contributor), sign it, and email the signed copy to **contractnotice@uipath.com**, referencing your pull request URL.
3. Once UiPath has confirmed and recorded your signed CLA, a maintainer adds you to the [CLA registry](./signatures/cla.json) (a reviewed, version-controlled record). The `legal/cla` check then turns green and the pull request becomes eligible to merge.

The CLA covers your present and future Contributions, so you won't be asked to sign again for later pull requests. If you change employers, a new agreement is required (see clause 5.3 of the CLA).

## Reporting security issues

See [SECURITY.md](./SECURITY.md).
