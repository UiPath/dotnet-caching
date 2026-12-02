using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.FeatureFlags;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class RouterFlagsTests : RouterTestBase
{
    private static readonly TimeSpan GroupInterval = TimeSpan.FromSeconds(30);

    private readonly Dictionary<string, string?> _flags = [];
    private readonly List<(string Key, string Default)> _asked = [];
    private readonly SignalingTimeProvider _time = new(new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero));

    [Fact]
    public async Task Each_setting_reads_its_own_key_with_the_group_in_it_and_an_empty_default()
    {
        _flags["Caching.Router.Bypass"] = "false";
        _flags["Caching.Router.Library.orders"] = "true";
        _flags["cutover/orders"] = "true";
        _flags["format/orders"] = "messagepack";
        var builder = new RouterBuilder().UseFlags(GetAsync, keys =>
        {
            keys.Cutover = "cutover/{group}";
            keys.WriteFormat = "format/{group}";
        });

        (await builder.BypassFlag!(Ct)).Should().BeFalse();
        (await builder.LibraryPredicate!("orders", Ct)).Should().BeTrue();
        (await builder.CutoverPredicate!("orders", Ct)).Should().BeTrue();
        (await builder.WriteFormatPredicate!("orders", Ct)).Should().Be("messagepack");

        _asked.Should().Equal(
            ("Caching.Router.Bypass", string.Empty),
            ("Caching.Router.Library.orders", string.Empty),
            ("cutover/orders", string.Empty),
            ("format/orders", string.Empty));
    }

    [Fact]
    public void The_settings_take_their_default_intervals()
    {
        var builder = new RouterBuilder().UseFlags(GetAsync, keys =>
        {
            keys.Cutover = "cutover/{group}";
            keys.WriteFormat = "format/{group}";
        });

        builder.BypassPollInterval.Should().Be(TimeSpan.FromSeconds(2));
        builder.CutoverPollInterval.Should().Be(TimeSpan.FromSeconds(2));
        builder.LibraryPollInterval.Should().Be(GroupInterval);
        builder.WriteFormatPollInterval.Should().Be(GroupInterval);
    }

    [Theory]
    [InlineData("true", true)]
    [InlineData("True", true)]
    [InlineData("FALSE", false)]
    [InlineData("false", false)]
    [InlineData("  true  ", true)]
    [InlineData(" False\t", false)]
    public async Task A_bool_flag_reads_true_or_false_ignoring_case_and_whitespace(string answer, bool expected)
    {
        _flags["Caching.Router.Bypass"] = answer;
        _flags["Caching.Router.Library.g"] = answer;
        var builder = new RouterBuilder().UseFlags(GetAsync, keys => keys.Cutover = "cutover/{group}");
        _flags["cutover/g"] = answer;

        (await builder.BypassFlag!(Ct)).Should().Be(expected);
        (await builder.LibraryPredicate!("g", Ct)).Should().Be(expected);
        (await builder.CutoverPredicate!("g", Ct)).Should().Be(expected);
    }

    [Theory]
    [InlineData("yes")]
    [InlineData("1")]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("on")]
    [InlineData(null)]
    public async Task Any_other_answer_is_a_failed_read(string? answer)
    {
        _flags["Caching.Router.Bypass"] = answer;
        _flags["Caching.Router.Library.g"] = answer;
        var builder = new RouterBuilder().UseFlags(GetAsync, keys => keys.Cutover = "cutover/{group}");
        _flags["cutover/g"] = answer;

        var bypass = async () => await builder.BypassFlag!(Ct);
        var library = async () => await builder.LibraryPredicate!("g", Ct);
        var cutover = async () => await builder.CutoverPredicate!("g", Ct);

        await bypass.Should().ThrowAsync<InvalidOperationException>();
        await library.Should().ThrowAsync<InvalidOperationException>();
        await cutover.Should().ThrowAsync<InvalidOperationException>();
    }

    [Theory]
    [InlineData("messagepack")]
    [InlineData("json")]
    [InlineData(" odd ")]
    [InlineData(null)]
    public async Task The_write_format_passes_the_answer_through(string? answer)
    {
        var builder = new RouterBuilder().UseFlags(GetAsync, keys => keys.WriteFormat = "format/{group}");
        _flags["format/g"] = answer;

        (await builder.WriteFormatPredicate!("g", Ct)).Should().Be(answer);
    }

    [Fact]
    public void A_null_key_leaves_its_setting_unset_and_the_cutover_and_the_write_format_are_unset_by_default()
    {
        var defaults = new RouterBuilder().UseFlags(GetAsync);
        var none = new RouterBuilder().UseFlags(GetAsync, keys =>
        {
            keys.Bypass = null;
            keys.Library = null;
        });

        defaults.BypassFlag.Should().NotBeNull();
        defaults.LibraryPredicate.Should().NotBeNull();
        defaults.CutoverPredicate.Should().BeNull();
        defaults.WriteFormatPredicate.Should().BeNull();
        none.BypassFlag.Should().BeNull();
        none.LibraryPredicate.Should().BeNull();
    }

    [Theory]
    [InlineData("Library")]
    [InlineData("Cutover")]
    [InlineData("WriteFormat")]
    public void A_per_group_key_without_the_placeholder_or_an_empty_key_is_refused(string setting)
    {
        void Set(RouterFlagKeys keys, string? value)
        {
            switch (setting)
            {
                case "Library":
                    keys.Library = value;
                    break;
                case "Cutover":
                    keys.Cutover = value;
                    break;
                default:
                    keys.WriteFormat = value;
                    break;
            }
        }

        var flat = () => new RouterBuilder().UseFlags(GetAsync, keys => Set(keys, "Caching.Router.Flat"));
        var empty = () => new RouterBuilder().UseFlags(GetAsync, keys => Set(keys, " "));

        flat.Should().Throw<ArgumentException>().WithMessage($"*{setting}*{{group}}*");
        empty.Should().Throw<ArgumentException>().WithMessage($"*{setting}*empty*");
    }

    [Fact]
    public void The_bypass_key_needs_no_placeholder_and_the_getter_is_required()
    {
        var builder = new RouterBuilder().UseFlags(GetAsync, keys => keys.Bypass = "one.flag");
        var none = () => new RouterBuilder().UseFlags(null!);

        builder.BypassFlag.Should().NotBeNull();
        none.Should().Throw<ArgumentNullException>();
    }

    [Fact]
    public async Task A_router_driven_by_one_getter_flips_a_group_after_the_clock_passes_the_interval()
    {
        _flags["Caching.Router.Library.g"] = "false";
        var builder = new RouterBuilder().UseFlags(GetAsync);
        var core = new RouterCore(_time, new PolledGroups<bool>(["g"], builder.LibraryPredicate!, builder.LibraryPollInterval, _time), NullLogger.Instance);
        var changed = Next(core.LibrarySetting);
        core.StartPollers();
        await changed;
        Path(core).Should().Be(RoutePath.Source);
        changed = Next(core.LibrarySetting);
        _flags["Caching.Router.Library.g"] = "true";

        _time.Advance(GroupInterval - TimeSpan.FromSeconds(1));

        changed.IsCompleted.Should().BeFalse("the interval has not passed");
        Path(core).Should().Be(RoutePath.Source);
        _time.Advance(TimeSpan.FromSeconds(1));
        await changed.WaitAsync(Ct);

        Path(core).Should().Be(RoutePath.Library);
        _flags["Caching.Router.Library.g"] = "maybe";
        changed = Next(core.LibrarySetting);
        _time.Advance(GroupInterval);
        await changed.WaitAsync(Ct);
        Path(core).Should().Be(RoutePath.Library, "an answer that is not true or false keeps the last good value");
        core.CancelBackground();
        await core.StopPollersAsync();
    }

    private static RoutePath Path(RouterCore core) => RoutePrecedence.Resolve(false, false, FlagState.Off, true, core.LibrarySetting, "g").Path;

    private static Task Next(PolledGroups<bool> setting)
    {
        var changed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        setting.Changed += _ => changed.TrySetResult();
        return changed.Task;
    }

    private ValueTask<string?> GetAsync(string key, string defaultValue, CancellationToken cancellationToken)
    {
        _asked.Add((key, defaultValue));
        return ValueTask.FromResult(_flags.GetValueOrDefault(key));
    }
}
