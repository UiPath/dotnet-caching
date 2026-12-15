using System.Buffers;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The rule every standard key part value follows, a version included: 1–64 characters from [A-Za-z0-9._-].</summary>
internal static class StandardKeyPartValue
{
    private static readonly SearchValues<char> Allowed = SearchValues.Create("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._-");

    public static bool IsValid(ReadOnlySpan<char> value) => value.Length is >= 1 and <= 64 && !value.ContainsAnyExcept(Allowed);
}
