namespace UiPath.Caching.Redis;

/// <summary>A write's life counted from its call. Each send carries the life less the time since the call on this node's monotonic clock, so a retry, or a send after a round trip, keeps the call's deadline instead of a fresh full TTL. <see cref="TimeSpan.MaxValue"/> is "no TTL" and stays so.</summary>
internal readonly record struct SendLife(TimeSpan Life, long Since)
{
    /// <summary>A key's own life less the time spent since the call; a life without a TTL stays so.</summary>
    public static TimeSpan Less(TimeSpan life, TimeSpan spent) => life == TimeSpan.MaxValue ? life : life - spent;

    /// <summary>The TTL to send now; not positive once the life has run out, and then nothing is sent.</summary>
    public TimeSpan Left(TimeProvider clock) => Life == TimeSpan.MaxValue ? Life : Life - clock.GetElapsedTime(Since);

    /// <summary>The time spent since the call, given the life left now; zero for a life without a TTL.</summary>
    public TimeSpan Spent(TimeSpan left) => Life == TimeSpan.MaxValue ? TimeSpan.Zero : Life - left;
}
