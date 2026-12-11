namespace UiPath.Caching.Migration;

/// <summary>What makes the mover's run of the promotion steps differ from a read-through's: the minimum remaining life, the supersession seam, and the duplicate rule.</summary>
internal sealed record MoverFlavor(TimeSpan MinTtl, ISupersessionHandler Supersession, Action<long, long>? ObserveSourceTtl = null);
