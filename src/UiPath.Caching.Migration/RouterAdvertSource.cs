using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

internal sealed class RouterAdvertSource(RouterAdvertisementStore store) : IAdvertSource
{
    /// <summary>Also lists the processes that are only starting. The start of an instance move waits for them; a step of a key move cannot, as they acknowledge nothing yet.</summary>
    public bool ShowsStarting { get; init; }

    public async Task<IReadOnlyList<NodeAdvert>> ReadAsync(CancellationToken cancellationToken) =>
        [.. (await store.ReadAsync(cancellationToken).ConfigureAwait(false)).Where(e => !e.Advertisement.Left && (ShowsStarting || !e.Advertisement.Has(RouterAdvertisement.Starting))).Select(e => new NodeAdvert(e.Field, e.Age, e.Advertisement.Tokens, e.Stamp))];
}
