namespace UiPath.Caching;

/// <summary>A miss the tier could not confirm: its read failed, timed out or was refused by an open circuit, so the key may hold a value.</summary>
/// <remarks>A layered cache keeps what it generates after such a miss in its local tier only, as while the tier is disconnected, and does not write it to the tier that failed.</remarks>
internal interface IUnconfirmedMiss;
