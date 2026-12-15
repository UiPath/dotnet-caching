namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Whether Resume cleared the holds and the keys that still need reconciliation.</summary>
public sealed class ContractResumeResult
{
    internal const string PendingDetail = "Reconcile the pending checked keys before resuming.";

    internal ContractResumeResult(bool resumed, IReadOnlyList<string> pendingKeys, string? detail = null)
    {
        Resumed = resumed;
        PendingKeys = pendingKeys;
        Detail = detail;
    }

    /// <summary>Whether the operation cleared the requested holds.</summary>
    public bool Resumed { get; }

    /// <summary>The keys that still need contract reconciliation before the move can resume.</summary>
    public IReadOnlyList<string> PendingKeys { get; }

    /// <summary>The reason Resume was refused, or <see langword="null"/> when it succeeded.</summary>
    public string? Detail { get; }
}
