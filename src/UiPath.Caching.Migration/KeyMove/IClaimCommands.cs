namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The operator's claim commands on the claim field a node's mode keeps for a group.</summary>
internal interface IClaimCommands
{
    /// <summary>Deletes the group's claim field while it holds <paramref name="expected"/>.</summary>
    Task<ClaimCommandOutcome> ReleaseAsync(string group, string expected, string confirm, CancellationToken cancellationToken);

    /// <summary>Settles the group's open claim field with the end its move shows.</summary>
    Task<ClaimCommandOutcome> CertifyAsync(string group, string expected, string confirm, CancellationToken cancellationToken);

    /// <summary>The exact value of the claim field the commands act on, or null when it is absent.</summary>
    Task<string?> ReadAsync(string group);
}
