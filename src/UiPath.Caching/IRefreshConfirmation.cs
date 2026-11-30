namespace UiPath.Caching;

/// <summary>What a NotModified of the miss path confirmed, and how to ask again.</summary>
internal interface IRefreshConfirmation<T>
{
    /// <summary>The kept value the NotModified confirmed.</summary>
    StaleValue Kept { get; }

    WriteAnchor? Anchor { get; }

    /// <summary>Runs the generator with an empty context, under its own factory timeout.</summary>
    Task<GeneratorResult<T>> RegenerateAsync(CancellationToken token);
}
