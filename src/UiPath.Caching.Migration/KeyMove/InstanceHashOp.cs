namespace UiPath.Caching.Migration.KeyMove;

/// <summary>What a hash effect of an instance write does to the hash.</summary>
internal enum InstanceHashOp
{
    /// <summary>The hash is replaced by the fields written.</summary>
    Replace,

    /// <summary>The fields written are set; the other fields stay.</summary>
    Merge,

    /// <summary>The fields named are deleted; the expiry stays.</summary>
    DeleteFields,
}
