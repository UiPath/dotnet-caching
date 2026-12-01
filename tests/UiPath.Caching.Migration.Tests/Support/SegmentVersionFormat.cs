namespace UiPath.Caching.Migration.Tests.Support;

/// <summary>A key format with one <c>version</c> part between a head and a tail: <c>{head}{version}{tail}{key}</c>.</summary>
internal sealed class SegmentVersionFormat(string head, string tail) : IStandardKeyFormat
{
    private static readonly string[] Names = ["version"];

    public IReadOnlyList<string> Parts => Names;

    public static StandardKeyParts Of(string version) => new(Names, version);

    public string Format(string key, StandardKeyParts parts) => head + parts["version"] + tail + key;

    public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
    {
        key = string.Empty;
        parts = StandardKeyParts.None;
        var end = standardKey.StartsWith(head, StringComparison.Ordinal) ? standardKey.IndexOf(tail, head.Length, StringComparison.Ordinal) : -1;
        if (end <= head.Length)
        {
            return false;
        }

        key = standardKey[(end + tail.Length)..];
        parts = new StandardKeyParts(Names, standardKey[head.Length..end]);
        return true;
    }

    public string Pattern(StandardKeyParts parts)
    {
        var version = parts == StandardKeyParts.None ? null : parts["version"];
        return head + (version ?? "*") + tail + "*";
    }
}
