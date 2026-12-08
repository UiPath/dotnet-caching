using UiPath.Caching.Policies;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A pipeline of the set client: it counts its calls and runs a hook before each, and it can fail a call or give it up as a broken circuit does.
internal sealed class RecordingPipeline : IResiliencePipeline
{
    public int Calls { get; private set; }

    // Runs before call n (counted from 1), before the call reaches Redis.
    public Action<int>? Before { get; set; }

    public Exception? Fail { get; set; }

    public bool GiveUp { get; set; }

    public ValueTask<TResult> ExecuteAsync<TResult>(Func<CancellationToken, ValueTask<TResult>> callback, TResult defaultValue, CancellationToken cancellationToken = default) =>
        Enter() ? callback(cancellationToken) : ValueTask.FromResult(defaultValue);

    public ValueTask<TResult> ExecuteAsync<TResult, TState>(Func<TState, CancellationToken, ValueTask<TResult>> callback, TState state, TResult defaultValue, CancellationToken cancellationToken = default) =>
        Enter() ? callback(state, cancellationToken) : ValueTask.FromResult(defaultValue);

    private bool Enter()
    {
        Calls++;
        Before?.Invoke(Calls);
        return Fail is null ? !GiveUp : throw Fail;
    }
}
