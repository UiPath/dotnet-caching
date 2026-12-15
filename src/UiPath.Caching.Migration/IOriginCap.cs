namespace UiPath.Caching.Migration;

/// <summary>A path client that bounds how many origin loads run at once, while its store cannot answer.</summary>
internal interface IOriginCap
{
    /// <summary>False when the cap is full. <paramref name="counted"/> says whether <see cref="ExitOrigin"/> must follow.</summary>
    bool TryEnterOrigin(out bool counted);

    /// <summary>Waits up to <paramref name="wait"/> for a slot of a full cap; false when none came free. <see cref="ExitOrigin"/> follows a true.</summary>
    Task<bool> WaitOriginAsync(TimeSpan wait, CancellationToken cancellationToken);

    void ExitOrigin();
}
