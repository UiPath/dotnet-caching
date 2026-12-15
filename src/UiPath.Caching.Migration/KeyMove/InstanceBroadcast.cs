namespace UiPath.Caching.Migration.KeyMove;

internal enum InstanceBroadcast
{
    Unknown,
    Streams,
    PubSub,

    // The stack runs with broadcast off: no transport, so no event to carry or lose.
    Disabled,
}
