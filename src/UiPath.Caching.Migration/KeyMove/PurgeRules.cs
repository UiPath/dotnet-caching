using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a standard key must pass at the moment the purge before copying deletes it. The rules come from the state the start wrote, never from the settings of the node that runs the purge, so a leader with other settings purges by what the start accepted.</summary>
/// <param name="RequireExpiry">A key with no TTL is left.</param>
/// <param name="MaxKeys">The keys the start counted and accepted, which is the most the purges of that start may delete in all; null for a start that accepted none, whose purge has no count to hold to.</param>
internal sealed record PurgeRules(bool RequireExpiry = false, long? MaxKeys = null)
{
    /// <summary>The value of <see cref="StateFields.StandardNoCount"/> a start that accepted no key stores.</summary>
    public const string NoCount = "1";

    /// <summary>The rules for a state whose field is missing or cannot be read: no key passes, so nothing is deleted.</summary>
    public static PurgeRules Unreadable { get; } = new(true, 0);

    /// <summary>The field a start that accepted <paramref name="keys"/> keys stores with its transition.</summary>
    public static string Encode(long keys, bool requireExpiry) =>
        string.Create(CultureInfo.InvariantCulture, $"{keys}:{(requireExpiry ? 1 : 0)}");

    /// <summary>The rules of the start that made the move of <paramref name="state"/>: the ones it stored, or those of a start that says it accepted no key.
    /// Every start stores one or the other, so a state with neither says nothing of what its start accepted, and its purge deletes no key.</summary>
    public static PurgeRules Of(StateRecord state)
    {
        var stored = state.Field(StateFields.StandardRules);
        if (stored.Length == 0)
        {
            return state.Field(StateFields.StandardNoCount) == NoCount ? new PurgeRules() : Unreadable;
        }

        return stored.Split(':') is [var keys, "0" or "1"] parts && long.TryParse(keys, NumberStyles.None, CultureInfo.InvariantCulture, out var accepted)
            ? new PurgeRules(parts[1] == "1", accepted)
            : Unreadable;
    }

    /// <summary>The keys the purges of this start have reserved to delete so far; an unreadable count leaves none.</summary>
    public static long Spent(StateRecord state)
    {
        var stored = state.Field(StateFields.StandardPurged);
        if (stored.Length == 0)
        {
            return 0;
        }

        return long.TryParse(stored, NumberStyles.None, CultureInfo.InvariantCulture, out var spent) ? spent : long.MaxValue;
    }
}
