using Microsoft.Extensions.DependencyInjection;
using UiPath.Caching.Locking;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Tests.Redis;

// A cold node keeps the Redis copy it adopted until the end of the key's window on the monotonic clock. The UTC clock
// moves back as that end passes, so only the monotonic bound can tell the copy has ended.
[Collection("RedisIntegration")]
[Trait("Category", "Integration")]
public sealed class ConfirmedCopyBoundIntegrationTests(RedisContainerFixture fixture) : IAsyncDisposable
{
    private const string Tag = "tag-from-a";
    private const string FreshTag = "tag-fresh";
    private static readonly TimeSpan Life = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan PastWindow = FrameWriteRig.Window;
    private static readonly CachePolicy FailSafe = FrameWriteRig.Windowed(distributed: Life);

    private readonly FrameWriteRig _rig = new(fixture);
    private readonly CacheKey _key = new($"confirmed-bound:{Guid.NewGuid():N}");

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public ValueTask DisposeAsync() => _rig.DisposeAsync();

    [Fact]
    public async Task A_confirmation_that_returns_after_the_window_ended_is_not_stored()
    {
        var b = await ColdNodeAsync();
        var contexts = new List<GeneratorContext<string>>();

        var value = await RefreshConditionallyAsync(b, (context, _) =>
        {
            contexts.Add(context);
            if (!context.HasPreviousValue)
            {
                return Task.FromResult(context.Modified("fresh", FreshTag, null, Ahead()));
            }

            PassTheWindowWithUtcBack();
            return Task.FromResult(context.NotModified(Ahead()));
        });

        await AssertRegeneratedAsync(value, contexts);
    }

    [Fact]
    public async Task A_confirmation_whose_window_ends_before_the_store_is_not_stored()
    {
        var b = await ColdNodeAsync();
        var contexts = new List<GeneratorContext<string>>();
        b.ConfirmedStoreStarting = () =>
        {
            b.ConfirmedStoreStarting = null;
            PassTheWindowWithUtcBack();
        };

        var value = await RefreshConditionallyAsync(b, (context, _) =>
        {
            contexts.Add(context);
            return Task.FromResult(context.HasPreviousValue
                ? context.NotModified(Ahead())
                : context.Modified("fresh", FreshTag, null, Ahead()));
        });

        await AssertRegeneratedAsync(value, contexts);
    }

    /// <summary>A deadline far enough ahead that the monotonic minute the test passes does not end it.</summary>
    private DateTimeOffset Ahead() => _rig.Manual.GetUtcNow() + TimeSpan.FromMinutes(5);

    private void PassTheWindowWithUtcBack()
    {
        _rig.Manual.Advance(PastWindow);
        _rig.Manual.StepUtc(-PastWindow);
    }

    private async Task AssertRegeneratedAsync(string? value, List<GeneratorContext<string>> contexts)
    {
        value.Should().Be("fresh");
        contexts.Should().HaveCount(2);
        contexts[0].ETag.Should().Be(Tag);
        contexts[1].HasPreviousValue.Should().BeFalse();
        var (bytes, _) = await _rig.ReadRawAsync(_key.Name);
        EntryFrame.TryRead(bytes, out var frame).Should().BeTrue();
        frame.ETag.Should().Be(FreshTag);
    }

    /// <summary>Node a writes the value with a 10 second life and a 60 second window; node b reads it 11 seconds later, inside the window.</summary>
    private async Task<MultilayerCache> ColdNodeAsync()
    {
        var a = (await NodeAsync()).Layered;
        var b = (MultilayerCache)(await NodeAsync()).Layered;
        (await RefreshConditionallyAsync(a, (context, _) => Task.FromResult(context.Modified("value", Tag)))).Should().Be("value");
        _rig.Manual.Advance(Life + TimeSpan.FromSeconds(1));
        return b;
    }

    private Task<FrameWriteRig.Node> NodeAsync() =>
        _rig.NodeAsync(
            configure: options => options.AwaitRefresh = true,
            services: collection => collection.AddSingleton<IDistributedLock>(NullDistributedLock.Instance),
            layered: options =>
            {
                options.BroadcastEnable = true;
                options.ClearLocalOnReconnect = false;
            });

    private ValueTask<string?> RefreshConditionallyAsync(ICache cache, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>> generator) =>
        cache.GetOrAddAsync<string, Func<GeneratorContext<string>, CancellationToken, Task<GeneratorResult<string>>>>(
            _key, generator, static (run, context, token) => run(context, token), FailSafe, Ct);
}
