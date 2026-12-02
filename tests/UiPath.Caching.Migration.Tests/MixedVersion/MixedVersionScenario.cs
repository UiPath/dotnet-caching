using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal enum InvalidationDelivery
{
    Unpublished,
    Delivered,
    Dropped,
}

internal sealed class MixedVersionScenario : IAsyncDisposable
{
    public static readonly TimeSpan LocalCap = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan DeliveryDelay = TimeSpan.FromMilliseconds(5);
    private readonly LibraryPeer _current;
    private readonly LibraryPeer _otherCurrent;
    private readonly PeerProcess _legacy;
    private readonly HashSet<string> _keys = [];

    private MixedVersionScenario(string endpoint, string scope, bool broadcast)
    {
        _current = new LibraryPeer(endpoint, scope, "current", LocalCap, broadcast);
        _otherCurrent = new LibraryPeer(endpoint, scope, "other", LocalCap, broadcast);
        _legacy = new PeerProcess(endpoint, scope, "legacy", LocalCap, broadcast);
        Current = new HarnessPeer("current", _current.ExecuteAsync, _keys);
        OtherCurrent = new HarnessPeer("other current", _otherCurrent.ExecuteAsync, _keys);
        Legacy = new HarnessPeer("3.1.2", _legacy.ExecuteAsync, _keys);
    }

    public HarnessPeer Legacy { get; }
    public HarnessPeer Current { get; }
    public HarnessPeer OtherCurrent { get; }

    public static async Task<MixedVersionScenario> StartAsync(RedisFixture fixture, bool broadcast, CancellationToken token)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var scenario = new MixedVersionScenario(fixture.ConnectionString, $"mixed{Guid.NewGuid():N}", broadcast);
        try
        {
            var version = await scenario.Legacy.SendAsync(new PeerCommand("version"), token);
            Assert.Equal("3.1.2", version?.Split('+')[0]);
            return scenario;
        }
        catch
        {
            await scenario.DisposeAsync();
            throw;
        }
    }

    public static Task ProbeAsync(HarnessPeer writer, HarnessPeer[] readers, bool deliver, CancellationToken token) =>
        ProbeAsync(writer, readers, deliver ? InvalidationDelivery.Delivered : InvalidationDelivery.Unpublished, token);

    public static async Task ProbeAsync(HarnessPeer writer, HarnessPeer[] readers, InvalidationDelivery delivery, CancellationToken token)
    {
        var key = Guid.NewGuid().ToString("N");
        await writer.SendAsync(new PeerCommand("seed", key, "before"), token);
        foreach (var reader in readers)
        {
            if (delivery != InvalidationDelivery.Unpublished)
            {
                await reader.SendAsync(new PeerCommand("watch", key), token);
            }

            Assert.Equal("before", await reader.SendAsync(new PeerCommand("read", key), token));
        }

        await writer.WriteAsync(key, "after", token);
        foreach (var reader in readers)
        {
            if (delivery == InvalidationDelivery.Dropped)
            {
                await reader.SendAsync(new PeerCommand("drop"), token);
            }

            var deliver = delivery == InvalidationDelivery.Delivered;
            await CheckFreshnessAsync(reader, key, deliver ? DeliveryDelay : LocalCap, deliver, token);
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            foreach (var key in _keys)
            {
                await _current.ExecuteAsync(new PeerCommand("cleanup", key), CancellationToken.None);
            }
        }
        finally
        {
            await using var current = _current;
            await using var other = _otherCurrent;
            await _legacy.DisposeAsync();
        }
    }

    private static async Task CheckFreshnessAsync(HarnessPeer reader, string key, TimeSpan bound, bool deliver, CancellationToken token)
    {
        var samples = new[] { TimeSpan.Zero, bound / 2, bound - TimeSpan.FromTicks(1), bound, bound + TimeSpan.FromTicks(1) };
        var previous = TimeSpan.Zero;
        TimeSpan? oldest = null;
        foreach (var age in samples)
        {
            await reader.SendAsync(new PeerCommand("advance", Ticks: (age - previous).Ticks), token);
            if (deliver && age == bound)
            {
                await reader.SendAsync(new PeerCommand("receive"), token);
            }

            var value = await reader.SendAsync(new PeerCommand("read", key), token);
            Assert.True(value is "before" or "after", $"{reader.Name} missed the cache at {age}.");
            if (value == "before")
            {
                oldest = age;
            }
            previous = age;
        }

        TestContext.Current.TestOutputHelper?.WriteLine($"{reader.Name}: largest observed stale age {oldest?.ToString() ?? "none"}, bound {bound}.");
        Assert.True(oldest is null || oldest < bound, $"{reader.Name} served an old value at age {oldest}, at or after {bound}.");
        Assert.True(oldest.HasValue, $"{reader.Name} did not exercise a stale local hit.");
    }
}

internal sealed class HarnessPeer(string name, Func<PeerCommand, CancellationToken, Task<PeerReply>> execute, HashSet<string> keys)
{
    public string Name { get; } = name;

    public Task WriteAsync(string key, string value, CancellationToken token) => SendAsync(new PeerCommand("write", key, value), token);

    public Task<string?> ReadSharedAsync(string key, CancellationToken token) => SendAsync(new PeerCommand("shared", key), token);

    public Task RemoveAsync(string key, CancellationToken token) => SendAsync(new PeerCommand("remove", key), token);

    public async Task<string?> SendAsync(PeerCommand command, CancellationToken token)
    {
        if (command.Operation is "seed" or "write")
        {
            keys.Add(command.Key);
        }
        return (await execute(command, token)).Value;
    }
}
