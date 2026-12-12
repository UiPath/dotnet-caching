namespace UiPath.Caching.Migration.Tests.Support;

internal sealed class DelegateStandardKeyFormat(string pattern, Func<string, string> format, Func<string, string?> parse) : IStandardKeyFormat
{
    public IReadOnlyList<string> Parts => [];

    public string Format(string key, StandardKeyParts parts) => format(key);

    public string Pattern(StandardKeyParts parts) => pattern;

    public bool TryParse(string standardKey, out string key, out StandardKeyParts parts)
    {
        var parsed = parse(standardKey);
        key = parsed ?? string.Empty;
        parts = StandardKeyParts.None;
        return parsed is not null;
    }
}
