using System.Globalization;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a standard key must pass at the moment the purge before copying deletes it. The rules come from the state the start wrote, never from the settings of the node that runs the purge, so a leader with other settings purges by what the start accepted.</summary>
/// <param name="RequireExpiry">A key with no TTL is left.</param>
/// <param name="MaxKeys">The keys the start counted and accepted, which is the most the purges of that start may delete in all; null for a start that accepted none, whose purge has no count to hold to.</param>
internal sealed record PurgeRules(bool RequireExpiry = false, long? MaxKeys = null)
{
    private const string NoCount = "*";

    /// <summary>The rules for a state whose field is missing or cannot be read: no key passes, so nothing is deleted.</summary>
    public static PurgeRules Unreadable { get; } = new(true, 0);

    /// <summary>The field a start stores with its transition: the keys it accepted, or no count for a start that accepted none. Every start stores one, so a state without the field was not written by the start of its move.</summary>
    public static string Encode(long? keys, bool requireExpiry) =>
        string.Create(CultureInfo.InvariantCulture, $"{keys?.ToString(CultureInfo.InvariantCulture) ?? NoCount}:{(requireExpiry ? 1 : 0)}");

    /// <summary>The rules of the start that made the move of <paramref name="state"/>. A state that stores none says nothing of what its start accepted, so its purge deletes no key.</summary>
    public static PurgeRules Of(StateRecord state)
    {
        if (state.Field(StateFields.StandardRules).Split(':') is not [var keys, "0" or "1"] parts)
        {
            return Unreadable;
        }

        var requireExpiry = parts[1] == "1";
        if (keys == NoCount)
        {
            return new PurgeRules(requireExpiry);
        }

        return long.TryParse(keys, NumberStyles.None, CultureInfo.InvariantCulture, out var accepted) ? new PurgeRules(requireExpiry, accepted) : Unreadable;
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
