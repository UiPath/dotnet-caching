namespace UiPath.Caching.KeyMove;

/// <summary>One reading of the decommission report of an instance move.</summary>
/// <param name="SrcRetired">The source may be stopped: <see cref="Waiting"/> is empty.</param>
/// <param name="Soaked">How long every fresh advert has shown the retirement, under the stored sweep and release.</param>
/// <param name="Waiting">What still holds the stop back, in a fixed order.</param>
internal sealed record InstanceDecommissionReport(string Group, bool SrcRetired, TimeSpan Soaked, IReadOnlyList<string> Waiting);
