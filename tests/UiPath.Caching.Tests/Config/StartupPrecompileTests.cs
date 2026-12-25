using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Tracing;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using UiPath.Caching.Config;

namespace UiPath.Caching.Tests.Config;

public class StartupPrecompileTests
{
    private const string ProbeTraceVariable = "STARTUP_PRECOMPILE_TRACE";
    private const string Generator = "eng/startup-methods";
    // Name-only matching compiles every overload of a listed name; raise this with a list refresh, and look at what grew.
    private const int ResolvedCeiling = 1250;
    private const double MaximumMissingShare = 0.1;
    private const string MethodFilter = "-method";
    // A guard against a hung child or a lost event, not a wait for behaviour.
    private static readonly TimeSpan HangGuard = TimeSpan.FromMinutes(2);

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    [Theory]
    [InlineData("<Validate>d__12", "<Validate>d__")]
    [InlineData("<>c__DisplayClass15_0", "<>c__DisplayClass")]
    [InlineData("<NullValueMismatches>b__15_1", "<NullValueMismatches>b__")]
    [InlineData("<.ctor>b__62_0", "<.ctor>b__")]
    [InlineData("<Run>g__Local|3_0", "<Run>g__Local")]
    [InlineData("TryGetLocal", "TryGetLocal")]
    public void Compiler_ordinals_are_left_out_of_names(string name, string expected) =>
        StartupPrecompile.Normalize(name).Should().Be(expected);

    [Theory]
    [InlineData(false, 8, true, true)]
    [InlineData(false, 2, true, true)]
    [InlineData(true, 8, true, false)]
    [InlineData(false, 1, true, false)]
    [InlineData(false, 8, false, false)]
    public void The_thread_starts_only_with_the_switch_off_two_cores_and_a_JIT(bool disabled, int processorCount, bool dynamicCodeCompiled, bool expected) =>
        StartupPrecompile.ShouldStart(disabled, processorCount, dynamicCodeCompiled).Should().Be(expected);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void The_app_context_switch_is_read(bool value)
    {
        AppContext.SetSwitch(StartupPrecompile.DisableSwitch, value);
        try
        {
            StartupPrecompile.IsDisabledBySwitch().Should().Be(value);
        }
        finally
        {
            AppContext.SetSwitch(StartupPrecompile.DisableSwitch, false);
        }
    }

    [Theory]
    [InlineData("redis\tUiPath.Caching.CacheFactory\t.ctor", true)]
    [InlineData("UiPath.Caching.CacheFactory\t.ctor", false)]
    [InlineData("redisX\tUiPath.Caching.CacheFactory\t.ctor", false)]
    public void Only_a_leading_redis_field_marks_a_line(string line, bool expected) =>
        StartupPrecompile.IsRedisLine(line).Should().Be(expected);

    [Theory]
    [InlineData("redis\tUiPath.Caching.CacheFactory\t.ctor", false, false)]
    [InlineData("redis\tUiPath.Caching.CacheFactory\t.ctor", true, true)]
    [InlineData("UiPath.Caching.CacheFactory\t.ctor", false, true)]
    [InlineData("UiPath.Caching.CacheFactory\t.ctor", true, true)]
    [InlineData("", true, false)]
    public void Redis_lines_run_only_after_a_Redis_connection_is_registered(string line, bool redisRegistered, bool expected) =>
        StartupPrecompile.Wants(line, redisRegistered).Should().Be(expected);

    [Fact]
    public void Only_the_first_start_claims_the_thread()
    {
        var started = 0;

        var first = StartupPrecompile.TryClaim(ref started);
        var second = StartupPrecompile.TryClaim(ref started);

        first.Should().BeTrue();
        second.Should().BeFalse();
    }

    [Fact]
    public void Every_listed_startup_method_resolves()
    {
        var resolver = new StartupPrecompile.Resolver();
        var missing = new List<string>();
        var resolved = 0;
        var lines = ListLines();
        foreach (var line in lines)
        {
            resolved += resolver.Resolve(line, missing).Count;
        }

        missing.Should().BeEmpty("these entries no longer resolve; regenerate the list with {0}: {1}", Generator, string.Join(", ", missing));
        resolved.Should().BeInRange(1, ResolvedCeiling);
        lines.Should().Contain(line => StartupPrecompile.IsRedisLine(line)).And.Contain(line => !StartupPrecompile.IsRedisLine(line));
    }

    [Fact]
    public async Task The_list_covers_the_methods_a_memory_only_host_compiles_at_start()
    {
        var trace = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N") + ".txt");
        using var guard = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        guard.CancelAfter(HangGuard);
        Process? child = null;
        try
        {
            child = Process.Start(ProbeStartInfo(trace))!;
            var output = child.StandardOutput.ReadToEndAsync(guard.Token);
            await child.WaitForExitAsync(guard.Token);
            child.ExitCode.Should().Be(0, await output);

            var resolver = new StartupPrecompile.Resolver();
            var seen = (await File.ReadAllLinesAsync(trace, Ct)).Where(name => resolver.Resolve(name.Replace("::", "\t", StringComparison.Ordinal)).Count > 0).ToList();
            var listed = ListedNames();
            var missing = seen.Where(name => !listed.Contains(name)).ToList();

            seen.Should().NotBeEmpty();
            ((double)missing.Count / seen.Count).Should().BeLessThanOrEqualTo(MaximumMissingShare, "these start methods are not in the list; regenerate it with {0}: {1}", Generator, string.Join(", ", missing));
        }
        finally
        {
            if (child is { HasExited: false })
            {
                child.Kill(entireProcessTree: true);
            }

            child?.Dispose();
            File.Delete(trace);
        }
    }

    /// <summary>Runs only as the child process of the coverage test, so no other test has compiled the start path first.</summary>
    [Fact]
    public async Task Records_the_methods_a_memory_only_host_compiles_at_start()
    {
        var trace = Environment.GetEnvironmentVariable(ProbeTraceVariable);
        Assert.SkipWhen(trace is null, "Runs as the child process of " + nameof(The_list_covers_the_methods_a_memory_only_host_compiles_at_start));
        AppContext.SetSwitch(StartupPrecompile.DisableSwitch, true);
        using var listener = new JitListener();

        await using (var provider = new ServiceCollection().AddLogging().AddCaching(b => b.AddMemory(), o => o.KeyNamespace = "probe").BuildServiceProvider())
        {
            var hosted = provider.GetServices<IHostedService>().ToList();
            foreach (var service in hosted)
            {
                await service.StartAsync(Ct);
            }

            provider.GetRequiredService<ICacheFactory>().CreateCache(KnownCacheProviderNames.InMemory);
            await listener.FlushAsync(Ct);
            foreach (var service in hosted)
            {
                await service.StopAsync(Ct);
            }
        }

        await File.WriteAllLinesAsync(trace!, listener.Names.Select(StartupPrecompile.Normalize).Distinct(), Ct);
    }

    private static List<string> ListLines()
    {
        using var reader = new StreamReader(typeof(StartupPrecompile).Assembly.GetManifestResourceStream(StartupPrecompile.ResourceName)!);
        var lines = new List<string>();
        while (reader.ReadLine() is { } line)
        {
            lines.Add(line);
        }

        return lines;
    }

    private static HashSet<string> ListedNames()
    {
        var names = new HashSet<string>(StringComparer.Ordinal);
        foreach (var line in ListLines())
        {
            var parts = line.Split('\t');
            var first = StartupPrecompile.IsRedisLine(line) ? 1 : 0;
            foreach (var method in parts.Skip(first + 1))
            {
                names.Add(parts[first] + "::" + method);
            }
        }

        return names;
    }

    private static ProcessStartInfo ProbeStartInfo(string trace)
    {
        var host = Environment.ProcessPath!;
        var start = new ProcessStartInfo(host) { UseShellExecute = false, RedirectStandardOutput = true };
        if (Path.GetFileNameWithoutExtension(host) == "dotnet")
        {
            start.ArgumentList.Add(typeof(StartupPrecompileTests).Assembly.Location);
        }

        start.ArgumentList.Add(MethodFilter);
        start.ArgumentList.Add(typeof(StartupPrecompileTests).FullName + "." + nameof(Records_the_methods_a_memory_only_host_compiles_at_start));
        start.Environment[ProbeTraceVariable] = trace;
        return start;
    }

    /// <summary>Collects the names of the library's non-generic methods as the JIT compiles them, until the sentinel compiles.</summary>
    private sealed class JitListener : EventListener
    {
        private const string RuntimeSource = "Microsoft-Windows-DotNETRuntime";
        private const string MethodLoadV1 = "MethodLoadVerbose_V1";
        private const string MethodLoadV2 = "MethodLoadVerbose_V2";
        private const string NamespacePayload = "MethodNamespace";
        private const string NamePayload = "MethodName";
        private const string FlagsPayload = "MethodFlags";
        private const long JitKeyword = 0x10;
        private const uint GenericFlag = 0x2;
        private const string Prefix = "UiPath.Caching";
        private static readonly Assembly[] Libraries = [typeof(StartupPrecompile).Assembly, typeof(CacheOptions).Assembly];

        private readonly TaskCompletionSource _sentinelSeen = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<string> Names { get; } = new();

        // Events arrive on a dispatch thread; once the sentinel's compile shows up, the events before it have too. A lost sentinel fails with a TimeoutException.
        public Task FlushAsync(CancellationToken cancellationToken)
        {
            RuntimeHelpers.PrepareMethod(typeof(JitListener).GetMethod(nameof(Sentinel), BindingFlags.NonPublic | BindingFlags.Static)!.MethodHandle);
            return _sentinelSeen.Task.WaitAsync(HangGuard, cancellationToken);
        }

        protected override void OnEventSourceCreated(EventSource eventSource)
        {
            if (eventSource.Name == RuntimeSource)
            {
                EnableEvents(eventSource, EventLevel.Verbose, (EventKeywords)JitKeyword);
            }
        }

        protected override void OnEventWritten(EventWrittenEventArgs eventData)
        {
            if (eventData.EventName is not (MethodLoadV1 or MethodLoadV2) || eventData.Payload is null || eventData.PayloadNames is null)
            {
                return;
            }

            var type = (string)eventData.Payload[eventData.PayloadNames.IndexOf(NamespacePayload)]!;
            var method = (string)eventData.Payload[eventData.PayloadNames.IndexOf(NamePayload)]!;
            if (_sentinelSeen.Task.IsCompleted)
            {
                return;
            }

            if (type == typeof(JitListener).FullName && method == nameof(Sentinel))
            {
                _sentinelSeen.TrySetResult();
                return;
            }

            var flags = Convert.ToUInt32(eventData.Payload[eventData.PayloadNames.IndexOf(FlagsPayload)], CultureInfo.InvariantCulture);
            if ((flags & GenericFlag) == 0 && type.StartsWith(Prefix, StringComparison.Ordinal) && Array.Exists(Libraries, a => a.GetType(type) is not null))
            {
                Names.Enqueue(type + "::" + method);
            }
        }

        private static void Sentinel()
        {
            // Compiled, never called: its JIT event comes after the events before it.
        }
    }
}
