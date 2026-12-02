using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class RouterGroupSettingsTests : RouterTestBase
{
    private static readonly TimeSpan CutoverInterval = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan GroupInterval = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Loop = TimeSpan.FromSeconds(10);

    private readonly FakeCutoverStore _store = new();
    private readonly SignalingTimeProvider _time = new(new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero));

    [Fact]
    public void The_defaults_are_30_seconds_for_the_group_predicate_and_the_write_format_and_2_seconds_for_the_cutover()
    {
        var builder = new RouterBuilder()
            .UseLibraryWhen((_, _) => ValueTask.FromResult(true))
            .UseCutoverWhen((_, _) => ValueTask.FromResult(true))
            .UseWriteFormatWhen((_, _) => ValueTask.FromResult<string?>(null));

        builder.LibraryPollInterval.Should().Be(GroupInterval);
        builder.WriteFormatPollInterval.Should().Be(GroupInterval);
        builder.CutoverPollInterval.Should().Be(CutoverInterval);
        var banner = RouterBanner.Describe(builder, "p1");
        banner.Should().Contain("UseLibraryWhen, polled every 00:00:30").And.Contain("UseCutoverWhen, polled every 00:00:02").And.Contain("UseWriteFormatWhen, polled every 00:00:30");
    }

    [Fact]
    public void An_interval_is_taken_as_given_and_a_zero_or_negative_one_is_refused()
    {
        var builder = new RouterBuilder()
            .UseLibraryWhen((_, _) => ValueTask.FromResult(true), TimeSpan.FromSeconds(5))
            .UseCutoverWhen((_, _) => ValueTask.FromResult(true), TimeSpan.FromSeconds(1))
            .UseWriteFormatWhen((_, _) => ValueTask.FromResult<string?>(null), TimeSpan.FromMinutes(1));

        builder.LibraryPollInterval.Should().Be(TimeSpan.FromSeconds(5));
        builder.CutoverPollInterval.Should().Be(TimeSpan.FromSeconds(1));
        builder.WriteFormatPollInterval.Should().Be(TimeSpan.FromMinutes(1));
        var library = () => builder.UseLibraryWhen((_, _) => ValueTask.FromResult(true), TimeSpan.Zero);
        var cutover = () => builder.UseCutoverWhen((_, _) => ValueTask.FromResult(true), TimeSpan.FromSeconds(-1));
        var format = () => builder.UseWriteFormatWhen((_, _) => ValueTask.FromResult<string?>(null), TimeSpan.Zero);

        library.Should().Throw<ArgumentOutOfRangeException>();
        cutover.Should().Throw<ArgumentOutOfRangeException>();
        format.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task A_call_reads_the_cached_group_and_cutover_settings_and_never_invokes_them()
    {
        var reads = 0;
        var node = NewNode(
            useLibrary: _ =>
            {
                reads++;
                return true;
            },
            cutoverWhen: _ =>
            {
                reads++;
                return true;
            },
            cutoverStore: _store);
        node.EvaluateCutovers();
        await node.Core.Cutovers!.RefreshAsync(Ct);
        var polled = reads;

        await node.Cache.TryGetAsync("k", Ct);
        await node.Cache.SetAsync("k", new Item("v"), default, Ct);
        await node.Cache.GetOrAddAsync("other", _ => Task.FromResult<Item?>(new Item("made")), default, Ct);
        node.Core.Cutovers!.EvaluateCutovers();

        reads.Should().Be(polled);
    }

    [Fact]
    public void A_write_and_a_pass_read_the_cached_write_format_and_never_invoke_it()
    {
        var reads = 0;
        var core = new RouterCore(_time, TestSettings.Of(_ => false), NullLogger.Instance);
        var format = TestSettings.Of<string?>(
            _ =>
            {
                reads++;
                return "messagepack";
            },
            _time);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(_ => true), _store, "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { WriteFormat = format };
        var selector = new WriteFormatSelector(format, cutovers, NullLogger.Instance);
        var cutover = cutovers.GroupFor("g");
        var polled = reads;

        cutovers.EvaluateCutovers();
        selector.Select(cutover).Dispose();
        selector.CurrentPolicy(cutover).Dispose();

        reads.Should().Be(polled);
    }

    [Fact]
    public async Task A_group_setting_that_has_never_been_read_takes_the_source_path_with_predicate_error_and_a_failed_read_keeps_the_last_answer()
    {
        var fails = false;
        var seen = new PolledGroups<bool>(["g"], (_, _) => fails ? throw new InvalidOperationException("flags down") : ValueTask.FromResult(true), GroupInterval, _time);
        var neverRead = new PolledGroups<bool>(["g"], (_, _) => throw new InvalidOperationException("flags down"), GroupInterval, _time);

        Route Resolve() => RoutePrecedence.Resolve(false, false, FlagState.Off, true, seen, "g");

        Resolve().Should().Be(new Route(RoutePath.Source, Route.PredicateError), "no read has landed");
        await seen.RefreshAsync(Ct);
        Resolve().Should().Be(new Route(RoutePath.Library, Route.Flag));
        fails = true;
        await seen.RefreshAsync(Ct);
        Resolve().Should().Be(new Route(RoutePath.Library, Route.Flag), "a read that fails keeps the last answer");
        fails = false;
        await seen.RefreshAsync(Ct);
        Resolve().Should().Be(new Route(RoutePath.Library, Route.Flag));
        RoutePrecedence.Resolve(false, false, FlagState.Off, true, seen, "unknown").Reason.Should().Be(Route.PredicateError, "a group that was never named has no read");
        await neverRead.RefreshAsync(Ct);
        RoutePrecedence.Resolve(false, false, FlagState.Off, true, neverRead, "g").Reason.Should().Be(Route.PredicateError, "a first read that fails leaves nothing to keep");
    }

    [Fact]
    public async Task A_failed_cutover_read_keeps_the_last_answer_and_is_logged_once_per_streak_and_a_cutover_never_read_leaves_the_group_as_it_was()
    {
        var logger = new CountingLogger();
        var fails = false;
        var setting = new PolledGroups<bool>(["g"], (_, _) => fails ? throw new InvalidOperationException("flags down") : ValueTask.FromResult(true), CutoverInterval, _time);
        var core = new RouterCore(_time, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, setting, _store, "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), logger);
        cutovers.GroupFor("g");

        cutovers.EvaluateCutovers().Should().BeFalse("nothing has been read, so nothing is cutOver");
        logger.Warnings.Should().Be(0, "a read that has not landed is not a failure");
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        fails = true;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers().Should().BeFalse();
        cutovers.EvaluateCutovers();
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();

        CutoverTests.Tokens(cutovers).Should().Contain("cut=g", "an unreadable setting does not withdraw the cutover of a group");
        logger.Warnings.Should().Be(1);
        fails = false;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        fails = true;
        await setting.RefreshAsync(Ct);
        cutovers.EvaluateCutovers();
        logger.Warnings.Should().Be(2, "a read that lands ends the streak");
    }

    [Fact]
    public async Task A_write_format_never_read_writes_the_envelope_and_a_failed_read_keeps_the_last_answer_and_is_logged_once_per_streak()
    {
        var logger = new CountingLogger();
        var fails = true;
        var setting = new PolledGroups<string?>(["g"], (_, _) => fails ? throw new InvalidOperationException("no such tenant") : ValueTask.FromResult<string?>("messagepack"), GroupInterval, _time);
        var core = new RouterCore(_time, TestSettings.Of(_ => false), NullLogger.Instance);
        var cutovers = new CutoverCoordinator(core, TestSettings.Of(_ => true), _store, "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { WriteFormat = setting };
        var selector = new WriteFormatSelector(setting, cutovers, logger);
        var cutover = cutovers.GroupFor("g");

        selector.PolicyFor(cutover).Should().BeSameAs(WriteFormats.Envelope, "no read has landed");
        logger.Warnings.Should().Be(0);
        await setting.RefreshAsync(Ct);
        for (var i = 0; i < 5; i++)
        {
            selector.PolicyFor(cutover).Should().BeSameAs(WriteFormats.Envelope);
            using var lease = selector.CurrentPolicy(cutover);
            lease.Policy.Should().BeSameAs(WriteFormats.Envelope);
        }

        logger.Warnings.Should().Be(1, "one failure streak is one log line, however many writes it covers");
        cutover.Wanted.Should().BeFalse();
        fails = false;
        await setting.RefreshAsync(Ct);
        selector.Select(cutover);
        cutover.Wanted.Should().BeTrue("the next read that lands is used");
        fails = true;
        await setting.RefreshAsync(Ct);
        for (var i = 0; i < 5; i++)
        {
            selector.Select(cutover);
        }

        cutover.Wanted.Should().BeTrue("a read that fails keeps the last answer");
        logger.Warnings.Should().Be(2, "the new streak is one more line");
    }

    [Fact]
    public async Task A_change_lands_after_the_clock_passes_the_interval_and_not_before()
    {
        var value = false;
        var core = new RouterCore(_time, new PolledGroups<bool>(["g"], (_, _) => ValueTask.FromResult(value), GroupInterval, _time), NullLogger.Instance);
        var changed = Next(core.LibrarySetting);
        core.StartPollers();
        await changed;
        RoutePrecedence.Resolve(false, false, FlagState.Off, true, core.LibrarySetting, "g").Path.Should().Be(RoutePath.Source);
        changed = Next(core.LibrarySetting);
        value = true;

        _time.Advance(GroupInterval - TimeSpan.FromSeconds(1));

        changed.IsCompleted.Should().BeFalse("the interval has not passed");
        RoutePrecedence.Resolve(false, false, FlagState.Off, true, core.LibrarySetting, "g").Path.Should().Be(RoutePath.Source);
        _time.Advance(TimeSpan.FromSeconds(1));
        await changed.WaitAsync(Ct);

        RoutePrecedence.Resolve(false, false, FlagState.Off, true, core.LibrarySetting, "g").Path.Should().Be(RoutePath.Library);
        core.CancelBackground();
        await core.StopPollersAsync();
    }

    [Fact]
    public async Task A_cutover_change_is_applied_and_asks_for_a_pass_at_once_without_waiting_for_the_loop()
    {
        var cutOver = false;
        var setting = new PolledGroups<bool>(["g"], (_, _) => ValueTask.FromResult(cutOver), CutoverInterval, _time);
        var core = new RouterCore(_time, TestSettings.Of(_ => false, _time), NullLogger.Instance) { StartBound = TimeSpan.FromSeconds(3) };
        var cutovers = new CutoverCoordinator(core, setting, _store, "app", TimeSpan.FromSeconds(15), TimeSpan.FromMinutes(2), NullLogger.Instance) { OwnField = "n1" + RouterAdvertisement.FieldSuffix, PollInterval = Loop };
        core.Cutovers = cutovers;
        core.AddPolled(setting);
        cutovers.GroupFor("g");
        core.StartPollers();
        await Task.Run(() => cutovers.Initialize(TimeSpan.FromSeconds(3), _time), Ct);
        cutovers.Start();
        await _time.WaitForTimerAsync(Loop, Ct);
        var passes = _store.Log.Count(entry => entry == "nodes");
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cutovers.Changed += () => applied.TrySetResult();
        cutOver = true;

        _time.Advance(CutoverInterval);
        await applied.Task.WaitAsync(Ct);

        cutovers.GroupFor("g").Applied.Should().BeTrue("the poller applied the cutover before the loop ticked");
        _store.Log.Count(entry => entry == "nodes").Should().Be(passes, "the pass waits for the loop, but it is asked for");
        _time.Advance(Loop - CutoverInterval);
        await _time.WaitForTimerAsync(Loop, Ct);
        _store.Log.Count(entry => entry == "nodes").Should().BeGreaterThan(passes, "a changed cutover asks for a pass before the next 15 seconds are over");
        core.CancelBackground();
        await core.StopPollersAsync();
    }

    private static Task Next(PolledGroups<bool> setting)
    {
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        setting.Changed += _ => changed.TrySetResult();
        return changed.Task;
    }
}
