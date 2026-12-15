namespace UiPath.Caching.Migration.KeyMove;

/// <summary>One side's own state and adverts, before age and identity checks.</summary>
internal sealed record InstanceSideView(StateRecord? State, IReadOnlyList<NodeAdvert> Adverts, TimeSpan StableFor, FlagVerdict? Flag = null);
