using System.Reflection;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests;

public sealed class LayeredHashCancelledSharedLoadTests : CancelledSharedLoadContract, IDisposable
{
    private readonly MultilayerHashCache _cache = InMemoryMultilayer.HashCache();

    public void Dispose() => _cache.Dispose();

    protected override async Task<string?> LoadAsync(Func<CancellationToken, Task<string?>> generator, CancellationToken token)
    {
        var hash = await _cache.GetOrAddAsync<string>("k", async ct => new Dictionary<string, string?> { ["f"] = await generator(ct) }, TimeSpan.FromMinutes(1), policy: null, token);
        return hash["f"];
    }

    private protected override RunTableHook HookLoads()
    {
        var hook = new RunTableHook();
        typeof(MultilayerHashCache).GetField("_generations", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(_cache, new InFlight<InFlightKey, object?>(hook.Comparer<InFlightKey>()));
        return hook;
    }
}
