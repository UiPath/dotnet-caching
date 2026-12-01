namespace UiPath.Caching.Migration;

/// <summary>The delete of a versioned cache: the own version first, then every other version together, each through its own client.</summary>
internal static class UnionDelete
{
    /// <summary>Committed only when every version committed. Nothing more runs when the own delete was not sent, so a fallback to the other path repeats none of it; any other version that did not commit, failed or was cancelled makes the call unknown.</summary>
    /// <param name="clients">The clients of the other versions; null while the library is not up, so none of them can be sent.</param>
    /// <param name="failed">Told of each version whose delete did not commit, one the caller's cancellation stopped included, so that version's retry worker sends it again.</param>
    /// <param name="cancellationToken">The caller's token: once it is cancelled, the call throws after every version's delete ended, and the caller keeps the key pending.</param>
    public static async ValueTask<WriteResult> RunAsync<TClient>(WriteResult own, string[] others, VersionClients<TClient>? clients, Func<TClient, ValueTask<WriteResult>> delete, Action<string> failed, CancellationToken cancellationToken, Func<string, ValueTask<WriteResult>>? sourceDelete = null)
        where TClient : class
    {
        if (own.Outcome == WriteOutcome.NotSent)
        {
            return own;
        }

        var steps = new Task<WriteResult>[others.Length];
        for (var i = 0; i < others.Length; i++)
        {
            steps[i] = StepAsync(delete, clients, others[i], sourceDelete, cancellationToken);
        }

        await ((Task)Task.WhenAll(steps)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var result = own;
        for (var i = 0; i < others.Length; i++)
        {
            if (steps[i].IsCanceled)
            {
                // The own delete was sent: the caller's cancellation leaves the other version to its retry worker, bound to the router's stop, not to the caller.
                failed(others[i]);
                continue;
            }

            var step = await steps[i].ConfigureAwait(false);
            if (step.Outcome != WriteOutcome.Committed)
            {
                failed(others[i]);
                result = new WriteResult(WriteOutcome.Unknown, Longer(result.SettleWithin, step.SettleWithin));
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return result;
    }

    // Once the own delete was sent, the call has an effect: a failure or a cancellation of another version that the caller did not ask for is an unknown outcome, never a throw.
    private static async Task<WriteResult> StepAsync<TClient>(Func<TClient, ValueTask<WriteResult>> delete, VersionClients<TClient>? clients, string version, Func<string, ValueTask<WriteResult>>? sourceDelete, CancellationToken cancellationToken)
        where TClient : class
    {
        try
        {
            if (sourceDelete is not null)
            {
                return await sourceDelete(version).ConfigureAwait(false);
            }

            return clients is null ? WriteOutcome.NotSent : await delete(clients.For(version)).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return WriteOutcome.Unknown;
        }
    }

    private static TimeSpan? Longer(TimeSpan? a, TimeSpan? b)
    {
        if (a is not { } first)
        {
            return b;
        }

        return b is { } second && second > first ? second : first;
    }
}
