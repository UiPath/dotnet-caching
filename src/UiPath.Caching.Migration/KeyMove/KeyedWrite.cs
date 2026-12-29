namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A transaction for <see cref="ServerBarrier"/>, the key that says which master it goes to, and what must run right before every send of it.</summary>
internal readonly record struct KeyedWrite(RedisKey Key, Action<ITransaction> Queue, Func<Task>? Prepare = null)
{
    public Task PrepareAsync() => Prepare?.Invoke() ?? Task.CompletedTask;
}
