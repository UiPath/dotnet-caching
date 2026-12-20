namespace UiPath.Caching;

/// <summary>The base of every key strategy: it says how its names are laid out, so the library never has to guess.</summary>
public interface IKeyLayoutSource
{
    /// <summary>The layout of the names the strategy builds; <see cref="KeyLayout.Opaque"/> when they cannot be described.</summary>
    KeyLayout Layout { get; }
}
