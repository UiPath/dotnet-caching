namespace UiPath.Caching.Migration.Tests.Support.SurfaceRules;

/// <summary>What one surface call answered, as a word a table can hold.</summary>
internal static class SurfaceResults
{
    public const string Name = "name";

    /// <summary>Null, an empty hash, no expiry, or every key of a batch null.</summary>
    public const string Miss = "miss";

    public const string Hit = "hit";

    /// <summary>The value the call's own generator made.</summary>
    public const string Made = "made";

    public const string True = "true";

    public const string False = "false";

    /// <summary>The Failed outcome of a swap or of a fill.</summary>
    public const string Failed = nameof(ChangeOutcome.Failed);

    /// <summary>Refused by design with a NotSupportedException.</summary>
    public const string Refused = "refused";

    private static readonly char[] NameEnds = ['(', '<'];

    /// <summary>The name of a member without its type and parameter lists.</summary>
    public static string MemberName(string member) => member.Split(NameEnds, 2)[0];

    public static string Of(bool answer) => answer ? True : False;

    public static string Of(Item? item) => item is null ? Miss : Named(item);

    public static string Of(IEnumerable<Item?> items)
    {
        var held = items.Where(i => i is not null).ToList();
        return held.Count == 0 ? Miss : Named(held[0]!);
    }

    public static string Of(IDictionary<string, Item?>? hash) => hash is null ? Miss : Of(hash.Values);

    public static string OfExpiry<TExpiry>(TExpiry? expiry)
        where TExpiry : struct => expiry is null ? Miss : Hit;

    private static string Named(Item item) => item.Name == SurfaceProbe.MadeName ? Made : Hit;
}
