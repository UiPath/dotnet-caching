namespace UiPath.Caching.Migration;

/// <summary>A batch load whose store does not check the keys, so it is told what happened to them meanwhile.</summary>
internal interface IBatchLoad
{
    /// <summary>One caller at a time; a null <paramref name="key"/> stands for every key.</summary>
    void Hear(string? key, PeerChangeKinds change);
}
