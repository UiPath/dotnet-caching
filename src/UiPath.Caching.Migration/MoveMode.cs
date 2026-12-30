namespace UiPath.Caching.Migration;

/// <summary>The move a router is registered with.</summary>
public enum MoveMode
{
    /// <summary>Values move to new keys on one Redis instance: register with <see cref="RouterBuilder.UseKeyMove"/>.</summary>
    KeyMove,

    /// <summary>Values move from one Redis instance to another: register with <see cref="RouterBuilder.UseInstanceMove"/>.</summary>
    InstanceMove,
}
