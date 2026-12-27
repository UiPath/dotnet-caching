namespace UiPath.Caching.Policies;

/// <summary>Binds the <c>ResiliencePolicies</c> section of one caching configuration, known by its type so a named stack can tell the section from the settings made in code.</summary>
internal sealed class ResilienceSection(IConfiguration caching) : IConfigureOptions<ResilienceOptions>
{
    private readonly IConfigurationSection _section = caching.GetSection("ResiliencePolicies");

    public bool IsEmpty => !_section.Exists();

    public void Configure(ResilienceOptions options) => _section.Bind(options);

    /// <summary>Whether both read the same settings from the same path.</summary>
    public bool IsSameAs(ResilienceSection other) =>
        string.Equals(_section.Path, other._section.Path, StringComparison.OrdinalIgnoreCase)
        && _section.AsEnumerable(makePathsRelative: true).SequenceEqual(other._section.AsEnumerable(makePathsRelative: true));
}
