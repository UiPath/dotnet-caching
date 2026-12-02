using StackExchange.Redis;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal sealed class GoldenPeers(string endpoint, ConnectionMultiplexer redis, bool broadcast) : IAsyncDisposable
{
    private readonly Dictionary<PeerBinary, PeerProcess> _processes = [];
    private readonly Dictionary<PeerBinary, HarnessPeer> _peers = [];
    private readonly HashSet<string> _keys = [];

    public string Scope { get; } = $"golden{Guid.NewGuid():N}";

    public IDatabase Db => redis.GetDatabase();

    public HarnessPeer Source => _peers[PeerBinary.Source];

    public HarnessPeer Legacy => _peers[PeerBinary.Released];

    public HarnessPeer Current => _peers[PeerBinary.Current];

    public IEnumerable<HarnessPeer> All => _peers.Values;

    public static async Task<GoldenPeers> StartAsync(RedisFixture fixture, bool broadcast, CancellationToken token)
    {
        Assert.SkipUnless(fixture.Enabled, "Set RUN_REDIS_INTEGRATION_TESTS=1 and REDIS_CONNECTION_STRING to run.");
        var redis = await ConnectionMultiplexer.ConnectAsync(fixture.ConnectionString);
        var peers = new GoldenPeers(fixture.ConnectionString, redis, broadcast);
        try
        {
            foreach (var binary in Enum.GetValues<PeerBinary>())
            {
                await peers.StartReplacementAsync(binary, token);
            }
            return peers;
        }
        catch
        {
            await peers.DisposeAsync();
            throw;
        }
    }

    public Task StopAsync(PeerBinary binary) => _processes[binary].KillAsync();

    public async Task<HarnessPeer> StartReplacementAsync(PeerBinary binary, CancellationToken token)
    {
        if (_processes.Remove(binary, out var previous))
        {
            await previous.DisposeAsync();
        }

        var name = binary.ToString().ToLowerInvariant();
        var process = new PeerProcess(endpoint, Scope, name, MixedVersionScenario.LocalCap, broadcast, binary, golden: true);
        _processes.Add(binary, process);
        var peer = new HarnessPeer(name, process.ExecuteAsync, _keys);
        var version = await peer.SendAsync(new PeerCommand("version"), token);
        switch (binary)
        {
            case PeerBinary.Released:
                Assert.Equal("3.1.2", version?.Split('+')[0]);
                break;
            case PeerBinary.Current:
                Assert.Equal(LibraryPeer.Version, version);
                break;
            default:
                Assert.Equal("v0", version);
                break;
        }

        _peers[binary] = peer;
        return peer;
    }

    public async ValueTask DisposeAsync()
    {
        var failures = new List<Exception>();
        foreach (var process in _processes.Values)
        {
            try
            {
                await process.DisposeAsync();
            }
            catch (Exception error)
            {
                failures.Add(error);
            }
        }

        try
        {
            await using var connection = redis;
            foreach (var key in _keys)
            {
                await Db.KeyDeleteAsync(GoldenStorage.Key(Scope, key));
            }
        }
        catch (Exception error)
        {
            failures.Add(error);
        }

        if (failures.Count > 0)
        {
            throw new AggregateException("Golden peer cleanup failed.", failures);
        }
    }
}
