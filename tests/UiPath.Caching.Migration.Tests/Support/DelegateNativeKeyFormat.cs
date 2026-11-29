namespace UiPath.Caching.Migration.Tests;

internal sealed class DelegateNativeKeyFormat(string pattern, Func<string, string> format, Func<string, string?> parse) : INativeKeyFormat
{
    public IReadOnlyList<string> Parts => [];

    public string Format(string key, NativeKeyParts parts) => format(key);

    public string Pattern(NativeKeyParts parts) => pattern;

    public bool TryParse(string nativeKey, out string key, out NativeKeyParts parts)
    {
        var parsed = parse(nativeKey);
        key = parsed ?? string.Empty;
        parts = NativeKeyParts.None;
        return parsed is not null;
    }
}
