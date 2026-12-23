namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How long each side of an instance move has shown the same membership, on the leader's clock. The leader feeds it on every pass, so the time counts from when the leader first saw the view and not from the first pass that reached a gate.</summary>
internal sealed class SideViewStability(TimeProvider time, TimeSpan advertFresh)
{
    // An advert that expired and renewed between two samples looks fresh in both, so the sides also watch the continuity of each advert.
    private readonly ViewStability _source = new(time, continuous: true);
    private readonly ViewStability _destination = new(time, continuous: true);

    /// <summary>The observation a side's gate view makes of the adverts it reads.</summary>
    public Func<string, IReadOnlyList<NodeAdvert>, TimeSpan> Observer(RecordSide side)
    {
        var tracker = side == RecordSide.Src ? _source : _destination;
        return (group, fleet) => tracker.Observe(group, fleet, advertFresh);
    }

    /// <summary>Starts a side's view over, for a gate read of its adverts that failed.</summary>
    public Action<string> Forgetter(RecordSide side)
    {
        var tracker = side == RecordSide.Src ? _source : _destination;
        return tracker.Reset;
    }

    /// <summary>Observes the destination adverts a pass already read, and returns how long that view has stayed the same.</summary>
    public TimeSpan ObserveDestination(string group, IReadOnlyList<NodeAdvert> destination)
    {
        ArgumentNullException.ThrowIfNull(destination);
        return _destination.Observe(group, destination, advertFresh);
    }

    /// <summary>Reads and observes the source adverts: one more read of a node list per pass. A source that cannot be read starts its view over, and so does a read that another caller cancelled while sharing it: only the caller's own cancellation ends the pass.</summary>
    /// <returns>The source adverts read; null when they could not be read.</returns>
    public async Task<IReadOnlyList<NodeAdvert>?> ObserveSourceAsync(string group, IAdvertSource source, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(source);
        try
        {
            var adverts = await source.ReadAsync(cancellationToken).ConfigureAwait(false);
            _source.Observe(group, adverts, advertFresh);
            return adverts;
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException or InvalidOperationException or IOException || (ex is OperationCanceledException && !cancellationToken.IsCancellationRequested))
        {
            // A view that could not be read is not one that stayed the same.
            _source.Reset(group);
            return null;
        }
    }

    /// <summary>Starts both sides over, as the driver's own tracker does when this node stops leading the group or cannot read the node list.</summary>
    public void Forget(string group)
    {
        _source.Reset(group);
        _destination.Reset(group);
    }
}
