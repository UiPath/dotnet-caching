namespace UiPath.Caching.Migration.KeyMove;

/// <summary>
/// The record of the allowed keys a move started with: the start writes it once to both instances, before the state leaves off, and nothing syncs, backfills or rewrites it during the move.
/// Every reader takes the keys from it, and takes none when either copy is missing, unreadable or different from the other.
/// </summary>
internal interface IInstanceAllowedKeyRecords
{
    /// <summary>The logical name of the record on the destination, the name a guarded state write binds.</summary>
    RedisKey Key(string group);

    /// <summary>The keys both copies hold; null when either copy is missing or unreadable, or the two differ.</summary>
    Task<InstanceAllowedKeys?> ReadAsync(string group, CancellationToken cancellationToken);

    /// <summary>Writes the start's record to both instances, replacing a record an unfinished start left, and reads both back; false when either write or the read back fails.</summary>
    Task<bool> WriteAsync(string group, long moveId, (string Source, string Destination) keys, CancellationToken cancellationToken);

    /// <summary>Deletes the record from both instances.</summary>
    Task DeleteAsync(string group, CancellationToken cancellationToken);
}
