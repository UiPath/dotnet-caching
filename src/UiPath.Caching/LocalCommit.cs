namespace UiPath.Caching;

/// <summary>The memory cache's own entry of a background write's first store, which the write's promotion extends in place.</summary>
internal sealed class LocalCommit
{
    private object? _held;

    public Microsoft.Extensions.Caching.Memory.ICacheEntry? Entry =>
        _held as Microsoft.Extensions.Caching.Memory.ICacheEntry ?? (_held as RefreshMetadataState)?.MemoryEntry;

    public RefreshMetadataState? State => _held as RefreshMetadataState;

    public void Hold(Microsoft.Extensions.Caching.Memory.ICacheEntry entry, RefreshMetadataState? state = null)
    {
        if (state is not null)
        {
            state.MemoryEntry = entry;
            _held = state;
            return;
        }

        _held = entry;
    }
}
