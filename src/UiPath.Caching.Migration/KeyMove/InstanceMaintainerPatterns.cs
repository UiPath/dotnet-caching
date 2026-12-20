namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMaintainerPatterns(string ConnectionPrefix, string? SourcePattern, string DestinationPattern, string NativeStreamPrefix, string NativeStreamKey, KeyComposer? Composer = null)
{
    private const string Gate = "instance.maintainer_pattern";

    public GateFailure? Check() => CheckDestination() ?? (NativeStreamKey.Length == 0 ? null : CheckSource());

    /// <summary>Only the destination's pattern: it stays in the stream namespace and matches the stream's own key.</summary>
    public GateFailure? CheckDestination()
    {
        // A group with no stream, as with broadcast off, has no maintainer to check.
        if (NativeStreamKey.Length == 0)
        {
            return null;
        }

        // The pattern must stay in the stream namespace and match the stream's own key. A source prefix may overlap the namespace, as 'app:' with 'app:st:'.
        if (NativeStreamPrefix.Length == 0 || !Composer.OwnsKey(NativeStreamKey, NativeStreamPrefix) ||
            !Composer.GlobStaysInside(DestinationPattern, NativeStreamPrefix) ||
            !GlobPatterns.Matches(DestinationPattern, NativeStreamKey))
        {
            return new GateFailure(Gate, "destination_pattern");
        }

        return null;
    }

    private GateFailure? CheckSource()
    {
        var sourcePattern = SourcePattern ?? KeyComposer.EscapeGlob(ConnectionPrefix) + DestinationPattern;
        return Composer.GlobStaysInside(sourcePattern, NativeStreamPrefix, ConnectionPrefix) && GlobPatterns.Matches(sourcePattern, ConnectionPrefix + NativeStreamKey)
            ? null
            : new GateFailure(Gate, "source_pattern");
    }
}
