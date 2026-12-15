namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Tells the key-move mover how hard it may push Redis: it raises its rate on green, halves it on amber and pauses on red.</summary>
internal interface IKeyMoveHealthSource
{
    /// <summary>Reads the current health.</summary>
    ValueTask<KeyMoveHealth> GetHealthAsync(CancellationToken cancellationToken);

    /// <summary>The reason the mover must pause for memory now, or null.</summary>
    ValueTask<string?> PauseReasonAsync(CancellationToken cancellationToken);
}
