#!/usr/bin/env python3
"""Capture reproducible library benchmark snapshots and compare stored measurements."""

import argparse
from hashlib import sha256
from ipaddress import IPv6Address
import json
from math import isfinite
import os
from pathlib import Path
import platform
import re
import shutil
import socket
from statistics import median
import subprocess
import sys
import tempfile

RUNNER = Path(__file__).resolve()
ROOT = RUNNER.parents[1]
PROJECT = Path("benchmarks/UiPath.Caching.BaselineBenchmarks")
MANIFEST = ROOT / "benchmarks/release-baselines.json"
ARTIFACTS = ROOT / "BenchmarkDotNet.Artifacts"
PACKAGES_PROPS = "Directory.Packages.props"
PROJECT_FILE = (PROJECT / f"{PROJECT.name}.csproj").as_posix()
BUILD_COMMANDS = {
    framework: ["dotnet", "build", PROJECT_FILE, "-c", "Release", "-f", framework, "-warnaserror", "-nodeReuse:false"]
    for framework in ("net8.0", "net10.0")
}
BENCHMARK_FILTERS = {name: f"*SteadyStateBenchmark.{name}" for name in (
    "HotRead", "MissAndFill", "WriteAndInvalidate", "BatchHit", "HashRead",
)}
SLOT_REQUEST = "--slot-request"
REDIS_PORT_PATTERN = re.compile(r"\d{1,5}", re.ASCII)
RELEASE_TAG_PATTERN = re.compile(r"v\d+\.\d+\.\d+", re.ASCII)
JOBS = {
    "smoke": ["--inProcess", "--job", "Dry"],
    "measure": ["--inProcess", "--job", "Short", "--warmupCount", "5", "--iterationCount", "24",
                "--invocationCount", "512", "--unrollFactor", "1", "--outliers", "DontRemove"],
}


def repo_path(path):
    resolved = path.resolve()
    if not resolved.is_relative_to(ROOT):
        raise ValueError(f"Path must resolve inside the repository: {path}")
    return resolved


def redis_address(endpoint):
    host, separator, port = endpoint.rpartition(":")
    if not separator or not REDIS_PORT_PATTERN.fullmatch(port) or not 1 <= int(port) <= 65535:
        raise ValueError("Redis endpoint must be a host and numeric port.")
    if host.startswith("[") and host.endswith("]"):
        host = str(IPv6Address(host[1:-1]))
    elif not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", host):
        raise ValueError("Invalid Redis host.")
    return host, int(port)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def read_report(directory, expected, minimum_iterations=1):
    (report,) = directory.glob("*-report-full.json")
    rows = {}
    for entry in read_json(report)["Benchmarks"]:
        name = entry["Method"]
        stats = entry.get("Statistics")
        if name in rows or not stats or not entry.get("Memory"):
            raise ValueError(f"Duplicate or failed benchmark: {name}")
        samples = [measurement["Nanoseconds"] / measurement["Operations"]
                   for measurement in entry["Measurements"]
                   if measurement["IterationMode"] == "Workload" and measurement["IterationStage"] == "Result"]
        if len(samples) < minimum_iterations or not all(isfinite(sample) and sample > 0 for sample in samples):
            raise ValueError(f"No valid measurement iterations: {name}")
        values = [stats["Median"], entry["Memory"]["BytesAllocatedPerOperation"]]
        if not all(isinstance(value, (int, float)) and isfinite(value) for value in values) or values[0] <= 0 or values[1] < 0:
            raise ValueError(f"Invalid measurements: {name}")
        rows[name] = values
    if set(rows) != set(expected):
        raise ValueError(f"Expected {expected}, found {sorted(rows)}")
    return rows


def compare(baseline, candidate, plan):
    if baseline["variant"] != plan["baseline"] or candidate["variant"] not in plan["candidates"]:
        raise ValueError("Snapshots have the wrong variants for this comparison.")
    if baseline["context"] != candidate["context"] or baseline["context"]["profile"] != "measure":
        raise ValueError("Comparison requires measured snapshots with matching workload, host, runtime, packages and Redis settings.")
    if plan.get("baseline_revision", baseline["revision"]) != baseline["revision"]:
        raise ValueError("The baseline snapshot does not match the pinned library revision.")
    if plan.get("same_revision") and baseline["revision"] != candidate["revision"]:
        raise ValueError("Router comparison requires the same library revision.")
    result = {}
    for name in plan["rows"]:
        old_median, old_bytes = baseline["rows"][name]
        new_median, allocated = candidate["rows"][name]
        result[name] = [round((new_median / old_median - 1) * 100, 2), allocated - old_bytes]
    return result


def series_orders():
    forward = ("reference", "direct", "router-on", "router-off")
    switched = ("reference", "direct", "router-off", "router-on")
    return forward, forward[::-1], switched, switched[::-1]


def compare_series(rounds, plan):
    if len(rounds) < len(series_orders()):
        raise ValueError("Comparison requires four paired rounds.")
    revisions = {(baseline["revision"], candidate["revision"]) for baseline, candidate in rounds}
    if len(revisions) != 1 or any(baseline["context"] != rounds[0][0]["context"] for baseline, _ in rounds):
        raise ValueError("All rounds must use the same revisions, workload and environment.")
    comparisons = [compare(baseline, candidate, plan) for baseline, candidate in rounds]
    result = {}
    for name in plan["rows"]:
        changes, allocations = zip(*(comparison[name] for comparison in comparisons))
        result[name] = (median(changes), min(changes), max(changes), median(allocations))
    return result


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def stage_reference(destination, reference):
    destination = repo_path(destination)
    tag = reference["tag"]
    pinned = reference["revision"]
    if not RELEASE_TAG_PATTERN.fullmatch(tag):
        raise ValueError("The reference tag must be a release version such as v3.1.2.")
    if not re.fullmatch(r"[0-9a-f]{40}", pinned):
        raise ValueError("The reference revision must be a full Git commit SHA.")
    revision = git("rev-parse", "--verify", "--end-of-options", f"refs/tags/{tag}^{{commit}}")
    if revision != pinned:
        raise ValueError("The reference tag does not resolve to the pinned revision.")
    archive = repo_path(destination / "reference.tar")
    with archive.open("wb") as stream:
        subprocess.run(["git", "archive", "--format=tar", "--", pinned], cwd=ROOT, check=True, stdout=stream)
    shutil.unpack_archive(archive, destination, filter="data")
    archive.unlink()
    shutil.copyfile(ROOT / PACKAGES_PROPS, destination / PACKAGES_PROPS)
    shutil.copytree(ROOT / PROJECT, destination / PROJECT,
                    ignore=shutil.ignore_patterns("bin", "obj"))
    return revision


def redis_version(endpoint):
    with socket.create_connection(redis_address(endpoint), timeout=5) as connection:
        connection.sendall(b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n")
        with connection.makefile("rb") as response:
            header = response.readline()
            if not header.startswith(b"$"):
                raise ValueError("Redis must allow INFO server on the benchmark endpoint.")
            info = response.read(int(header[1:])).decode("utf-8")
    return next(line.split(":", 1)[1] for line in info.splitlines() if line.startswith("redis_version:"))


def workload_digest():
    digest = sha256(MANIFEST.read_bytes())
    for path in sorted((ROOT / PROJECT).iterdir()):
        if path.suffix in {".cs", ".csproj"}:
            digest.update(path.name.encode())
            digest.update(path.read_bytes())
    return digest.hexdigest()


def build(source, framework):
    source = repo_path(source)
    project = repo_path(source / PROJECT_FILE)
    if framework not in BUILD_COMMANDS:
        raise ValueError("Unsupported target framework.")
    subprocess.run(BUILD_COMMANDS[framework], cwd=source, check=True)
    return repo_path(project.parent / "bin/Release" / framework / f"{PROJECT.name}.dll")


def resolved_packages(assembly):
    libraries = read_json(assembly.with_suffix(".deps.json"))["libraries"]
    packages = (package.split("/", 1) for package in libraries
                if package.startswith(("StackExchange.Redis/", "Microsoft.Extensions.")))
    return dict(packages)


def capture(args, manifest, variant, folder, executable, revision):
    mode = manifest["variants"][variant]
    rows = manifest["comparisons"]["regression"]["rows"] if mode == "direct" else manifest["comparisons"]["router"]["rows"]
    folder = repo_path(folder)
    executable = repo_path(executable)
    filters = [BENCHMARK_FILTERS[name] for name in rows]
    folder.mkdir(parents=True, exist_ok=False)
    env = os.environ | {"CACHE_BENCH_REDIS": args.redis, "CACHE_BENCH_MODE": mode}
    subprocess.run(["dotnet", str(executable), "--artifacts", str(folder),
                    "--filter", *filters, *JOBS[args.profile]], cwd=ROOT, check=True, env=env)
    result_folder = folder / "results"
    measurements = read_report(result_folder, rows, 24 if args.profile == "measure" else 1)
    (report,) = result_folder.glob("*-report-full.json")
    snapshot = {
        "context": {
            "framework": args.framework,
            "profile": args.profile,
            "job": JOBS[args.profile],
            "host": platform.node(),
            "environment": read_json(report)["HostEnvironmentInfo"],
            "packages": resolved_packages(executable),
            "redis": {"endpoint": args.redis, "version": redis_version(args.redis)},
            "workload_digest": workload_digest(),
        },
        "variant": variant,
        "revision": revision,
        "rows": measurements,
    }
    (folder / "snapshot.json").write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")


def run_captures(args, manifest):
    if git("status", "--porcelain", "--", "src", "Directory.Build.props", PACKAGES_PROPS, "global.json", "NuGet.Config"):
        raise ValueError("Commit or stash library and build input changes before capture so its revision is traceable.")
    output = repo_path(args.output)
    artifacts = repo_path(ARTIFACTS)
    artifacts.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=artifacts) as workspace:
        builds = {}
        if args.command == "series" or args.variant == "reference":
            reference = Path(workspace)
            revision = stage_reference(reference, manifest["reference"])
            builds["reference"] = (build(reference, args.framework), revision)
        if args.command == "series" or args.variant != "reference":
            builds["direct"] = (build(ROOT, args.framework), git("rev-parse", "HEAD"))
        if args.command == "capture":
            source = "reference" if args.variant == "reference" else "direct"
            capture(args, manifest, args.variant, output, *builds[source])
            return
        reference_packages = resolved_packages(builds["reference"][0])
        if reference_packages != resolved_packages(builds["direct"][0]):
            raise ValueError("The builds resolved different Redis or Microsoft.Extensions package versions.")
        output.mkdir(parents=True, exist_ok=False)
        (output / "order.json").write_text(json.dumps(series_orders(), indent=2) + "\n", encoding="utf-8")
        for index, variants in enumerate(series_orders(), 1):
            for variant in variants:
                source = "reference" if variant == "reference" else "direct"
                capture(args, manifest, variant, output / f"round-{index}" / variant, *builds[source])


def show_comparisons(folder, manifest):
    rounds = [{variant: read_json(folder / f"round-{index}" / variant / "snapshot.json")
               for variant in variants} for index, variants in enumerate(series_orders(), 1)]
    packages = rounds[0]["direct"]["context"]["packages"]
    print("Resolved packages: " + ", ".join(f"{name} {version}" for name, version in sorted(packages.items())))
    for name, plan in manifest["comparisons"].items():
        if plan["baseline"] == "reference":
            plan = plan | {"baseline_revision": manifest["reference"]["revision"]}
        for candidate in plan["candidates"]:
            result = compare_series([(r[plan["baseline"]], r[candidate]) for r in rounds], plan)
            print(f"\n{name}: {plan['baseline']} -> {candidate}")
            print(f"{'Workload':24} {'Median %':>10} {'Min %':>10} {'Max %':>10} {'Bytes/op':>10}")
            for row, (change, low, high, allocated) in result.items():
                print(f"{row:24} {change:+10.2f} {low:+10.2f} {high:+10.2f} {allocated:+10g}")


def run_in_slot(wrapper, args):
    request = [args.command, "--framework", args.framework, "--redis", args.redis]
    if args.command == "capture":
        request.extend(["--profile", args.profile, "--", args.variant, str(args.output)])
    else:
        request.extend(["--", str(args.output)])
    # Keep CLI data out of the wrapper's command line and revalidate it in the child.
    return subprocess.run(
        [str(wrapper), "--exclusive", sys.executable, "--", str(RUNNER), SLOT_REQUEST],
        cwd=ROOT, input=json.dumps(request), text=True, check=False,
    ).returncode


def main():
    manifest = read_json(MANIFEST)
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="""Use Python 3.12+, the repo's .NET SDK, the pinned Git tag and a dedicated
Redis endpoint. Run series to capture four balanced rounds, each in a fresh
benchmark process per variant. Run compare with the series directory to see
paired median changes, their spread, and allocation differences. Use capture
for an individual variant or smoke test. See the consumer manifest for release scoring.""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("capture", help="Run one variant and write a new snapshot directory.")
    run.add_argument("variant", choices=manifest["variants"])
    run.add_argument("--profile", choices=JOBS, default="measure")
    series = commands.add_parser("series", help="Capture all variants in four balanced rounds.")
    series.set_defaults(profile="measure")
    for command in (run, series):
        command.add_argument("output", type=Path)
        command.add_argument("--redis", required=True, metavar="HOST:PORT", help="Dedicated benchmark Redis endpoint.")
        command.add_argument("--framework", choices=BUILD_COMMANDS, default="net10.0")
    diff = commands.add_parser("compare", help="Compare the four saved rounds.")
    diff.add_argument("output", type=Path)
    from_slot = sys.argv[1:] == [SLOT_REQUEST]
    try:
        args = parser.parse_args(json.load(sys.stdin) if from_slot else None)
        args.output = repo_path(args.output)
        if args.command == "compare":
            show_comparisons(args.output, manifest)
        else:
            redis_address(args.redis)
            wrapper = Path.home() / "workspace/bin/fsrun"
            if wrapper.is_file() and not from_slot:
                return run_in_slot(wrapper, args)
            run_captures(args, manifest)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        print(f"Benchmark error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
