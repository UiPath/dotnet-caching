namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Version evidence tied to a scan. A confirming scan is discarded if its evidence changes during the scan.</summary>
internal sealed class VersionScan(IGroupKeySpace space, string group)
{
    private readonly IGroupKeySpace _original = space;

    public IGroupKeySpace Space { get; private set; } = space;

    public VersionEvidence? Evidence { get; private set; }

    public bool Confirming { get; private set; }

    public bool Ready => !_original.ChecksVersions(group) || Evidence is not null;

    public async Task ReadAsync(bool confirmDead, CancellationToken cancellationToken)
    {
        if (_original.ChecksVersions(group))
        {
            Evidence = await _original.ReadVersionEvidenceAsync(group, cancellationToken).ConfigureAwait(false);
            Space = Evidence is { } evidence ? _original.WithVersionEvidence(evidence, confirmDead) : _original;
            Confirming = Evidence is not null && confirmDead;
        }
    }

    public async Task<bool> IsCurrentAsync(CancellationToken cancellationToken) =>
        Evidence is { } before && await _original.ReadVersionEvidenceAsync(group, cancellationToken).ConfigureAwait(false) is { } after && before.SameAs(after);
}
