namespace UiPath.Caching.Redis;

/// <summary>Reuses the holders that carry a retried write into each attempt of its pipeline, so the pipeline state stays one reference and a warm write allocates none for it. A write rents a holder before its pipeline and returns it once the pipeline has answered. The write pipeline never abandons a callback, so no attempt still reads a returned holder; the payloads a write disposes after its pipeline rely on the same.</summary>
internal sealed class AttemptPool<T>
    where T : class, new()
{
    /// <summary>The holders kept; a write that finds none makes its own, and one returned to a full pool is dropped.</summary>
    private const int Capacity = 128;

    private readonly Lock _gate = new();
    private readonly T?[] _items = new T?[Capacity];
    private int _count;

    public T Rent()
    {
        lock (_gate)
        {
            if (_count > 0)
            {
                var item = _items[--_count]!;
                _items[_count] = null;
                return item;
            }
        }

        return new T();
    }

    public void Return(T item)
    {
        lock (_gate)
        {
            if (_count < Capacity)
            {
                _items[_count++] = item;
            }
        }
    }
}
