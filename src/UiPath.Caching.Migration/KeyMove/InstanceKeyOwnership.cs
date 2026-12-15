namespace UiPath.Caching.Migration.KeyMove;

/// <summary>How an instance move of one group treats a key found under its scans.</summary>
internal enum InstanceKeyOwnership
{
    /// <summary>No cache outside the group owns the key, so the group moves it, as it moves an unowned key or one of an unread or dead version.</summary>
    Group,

    /// <summary>Only caches of other groups own the key, so their own moves take it.</summary>
    Foreign,

    /// <summary>Caches inside and outside the group own the key, so no move may take it and the pass fails.</summary>
    Shared,
}
