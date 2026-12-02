namespace UiPath.Caching.Migration;

/// <summary>The flag keys <see cref="RouterBuilder.UseFlags"/> reads; a null key leaves its setting unset.</summary>
public sealed class RouterFlagKeys
{
    /// <summary>Holds <c>{group}</c> in the keys of the per-group settings; it is replaced with the group name.</summary>
    public const string GroupPlaceholder = "{group}";

    /// <summary>The key of the bypass flag; default <c>Caching.Router.Bypass</c>.</summary>
    public string? Bypass { get; set; } = "Caching.Router.Bypass";

    /// <summary>The key template of the group predicate, which must hold <c>{group}</c>; default <c>Caching.Router.Library.{group}</c>.</summary>
    public string? Library { get; set; } = "Caching.Router.Library.{group}";

    /// <summary>The key template of the cutover, which must hold <c>{group}</c>; null leaves the cutover unset.</summary>
    public string? Cutover { get; set; }

    /// <summary>The key template of the write format, which must hold <c>{group}</c>; null leaves the write format unset.</summary>
    public string? WriteFormat { get; set; }
}
