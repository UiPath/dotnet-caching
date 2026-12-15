namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Why a hash snapshot carries no fields.</summary>
internal enum InstanceHashRefusal
{
    /// <summary>The snapshot holds the fields, or the key is absent.</summary>
    None = 0,

    /// <summary>The hash has more fields than a copy takes.</summary>
    TooLarge = 1,

    /// <summary>A field of the hash has its own TTL, which a copy does not carry.</summary>
    FieldTtl = 2,

    /// <summary>The key is not a hash.</summary>
    WrongType = 3,

    /// <summary>The side runs no scripts, which a hash copy needs.</summary>
    NoScripts = 4,
}
