namespace UiPath.Caching.Migration;

/// <summary>The load a routed cache shares between the callers that miss one key, with the token of the caller that started it.</summary>
internal sealed class SharedLoad<TResult>(Task<TResult> task, CancellationToken leaderToken)
{
    public Task<TResult> Task { get; } = task;

    public CancellationToken LeaderToken { get; } = leaderToken;
}
