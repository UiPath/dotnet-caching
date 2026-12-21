using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The life that a conditional write sends to the server, taken from its options as late as the call allows.</summary>
internal static class ConditionalLifetime
{
    /// <summary>
    /// A merge that names no expiry keeps the life the hash has, and one that asked for none takes it off. A relative life counts from here, and an absolute one goes to the server as it is,
    /// so the server judges it on its own clock. A deadline that has passed by now turns the call into a delete under the same guard: <paramref name="effect"/> becomes null.
    /// </summary>
    public static (long Life, bool Absolute) Of(ref InstanceHashEffect? effect, HashWriteOptions options, TimeProvider clock)
    {
        if (effect is null || options.Persist)
        {
            return (MoveScripts.NoExpiry, false);
        }

        if (options.Relative is { } span)
        {
            return ((long)Math.Max(1, Math.Ceiling(span.TotalMilliseconds)), false);
        }

        if (options.Deadline is not { } deadline)
        {
            return (MoveScripts.KeepLife, false);
        }

        if (deadline <= clock.GetUtcNow())
        {
            effect = null;
            return (MoveScripts.NoExpiry, false);
        }

        return ((long)Math.Ceiling((deadline - DateTimeOffset.UnixEpoch).TotalMilliseconds), true);
    }
}