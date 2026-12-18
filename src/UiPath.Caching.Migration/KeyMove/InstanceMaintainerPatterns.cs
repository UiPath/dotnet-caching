namespace UiPath.Caching.Migration.KeyMove;

internal sealed record InstanceMaintainerPatterns(string ConnectionPrefix, string? SourcePattern, string DestinationPattern, string NativeStreamPrefix, string NativeStreamKey)
{
    private const string Gate = "instance.maintainer_pattern";

    public GateFailure? Check()
    {
        // A group with no stream, as with broadcast off, has no maintainer to check.
        if (NativeStreamKey.Length == 0)
        {
            return null;
        }

        // The pattern must stay in the stream namespace and match the stream's own key. A source prefix may overlap the namespace, as 'app:' with 'app:st:'.
        if (NativeStreamPrefix.Length == 0 || !NativeStreamKey.StartsWith(NativeStreamPrefix, StringComparison.Ordinal) ||
            !DestinationPattern.StartsWith(MasterScanner.EscapeGlob(NativeStreamPrefix), StringComparison.Ordinal) ||
            !GlobPatterns.Matches(DestinationPattern, NativeStreamKey))
        {
            return new GateFailure(Gate, "destination_pattern");
        }

        var sourcePattern = SourcePattern ?? MasterScanner.EscapeGlob(ConnectionPrefix) + DestinationPattern;
        var sourceNamespace = MasterScanner.EscapeGlob(ConnectionPrefix + NativeStreamPrefix);
        return sourcePattern.StartsWith(sourceNamespace, StringComparison.Ordinal) && GlobPatterns.Matches(sourcePattern, ConnectionPrefix + NativeStreamKey)
            ? null
            : new GateFailure(Gate, "source_pattern");
    }
}
