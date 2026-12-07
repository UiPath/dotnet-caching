namespace UiPath.Caching.Migration;

/// <summary>A path client that bounds how many origin loads run at once, while its store cannot answer.</summary>
internal interface IOriginCap
{
    /// <summary>False when the cap is full. <paramref name="counted"/> says whether <see cref="ExitOrigin"/> must follow.</summary>
    bool TryEnterOrigin(out bool counted);

    void ExitOrigin();
}
