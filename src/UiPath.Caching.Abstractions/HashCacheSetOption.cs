namespace UiPath.Caching;
public enum HashCacheSetOption
{
    /// <summary>Sets the specified fields, overwriting those that exist and leaving the others untouched.</summary>
    HashReplace,
    /// <summary>Removes the whole hash at the key, then sets the specified fields.</summary>
    KeyReplace,
}
