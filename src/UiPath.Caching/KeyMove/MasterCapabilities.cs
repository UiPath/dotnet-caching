using System.Net;

namespace UiPath.Caching.KeyMove;

/// <summary>What one master of a side can do, as probed.</summary>
/// <param name="EndPoint">The master the probe ran on.</param>
/// <param name="Scripts">One script of the control record's hash commands ran.</param>
/// <param name="Transactions">A watched transaction of the same commands executed.</param>
/// <param name="Hashes">The hash commands of the control records ran outside a script.</param>
/// <param name="Wait">A replica acknowledged a probe write.</param>
/// <param name="Replicas">Null when the server refused ROLE.</param>
/// <param name="EvictionPolicy">Null when the server refused to tell.</param>
internal sealed record MasterCapabilities(
    EndPoint EndPoint,
    Version Version,
    bool Scripts,
    bool Transactions,
    bool Hashes,
    bool Wait,
    int? Replicas,
    string? EvictionPolicy)
{
    /// <summary>Two clients observed the checked script's fence, data effect and token as a single step.</summary>
    public bool ScriptAtomic { get; init; }

    /// <summary>The master passed both the command checks and the script interference probe.</summary>
    public bool CheckedScripts => Scripts && ScriptAtomic;

    /// <summary>The connection cannot use <c>DEL</c> to delete keys on this master.</summary>
    public bool DeleteUnavailable { get; init; }

    /// <summary>The write probes were skipped because both <c>DEL</c> and <c>PEXPIRE</c> were unavailable.</summary>
    public bool UnsafeProbeWrites { get; init; }

    /// <summary>The master answers <c>TYPE</c>, which distinguishes strings from hashes after an untyped scan.</summary>
    public bool KeyType { get; init; }

    /// <summary>The master answers <c>PEXPIRETIME</c> with an absolute expiration deadline in Unix milliseconds.</summary>
    public bool PExpireTime { get; init; }

    /// <summary>The master answers <c>EXPIRETIME</c> with an absolute expiration deadline in Unix seconds.</summary>
    public bool ExpireTime { get; init; }

    /// <summary>The master answers <c>PTTL</c> with a key's remaining lifetime in milliseconds.</summary>
    public bool PTtl { get; init; }

    /// <summary>The master accepts <c>PEXPIRE</c> to set a key's remaining lifetime in milliseconds.</summary>
    public bool PExpire { get; init; }

    /// <summary>The master can enumerate hash fields with <c>HSCAN</c>.</summary>
    public bool HashScan { get; init; }

    /// <summary>The primary accepts the commands for the contract journal and token inventory.</summary>
    public bool ContractMetadata { get; init; } = true;

    /// <summary>The master accepts <c>HEXPIRE</c>, <c>HPEXPIRE</c>, <c>HPERSIST</c> and <c>HTTL</c> for hash field expiration.</summary>
    public bool HashFieldTtl { get; init; }

    /// <summary>The master accepts <c>XADD</c> for stream writes and <c>XREADGROUP</c> for consumer group reads.</summary>
    public bool Streams { get; init; }

    /// <summary>Whether Redis append-only file persistence is enabled on this master, with <see langword="null"/> when the probe cannot determine the setting.</summary>
    public bool? AppendOnlyPersistence { get; init; }

    /// <summary>The server denied <c>CLIENT ID</c>, so a WAIT cannot be proven to run on the connection that wrote.</summary>
    public bool ClientIdDenied { get; init; }

    /// <summary>The server denied <c>INFO server</c>, so a WAIT cannot be proven to run on the connection that wrote.</summary>
    public bool InfoDenied { get; init; }

    /// <summary>The client refused <c>CLIENT ID</c> or <c>INFO</c> because the connection lacks allowAdmin.</summary>
    public bool NeedsAdmin { get; init; }

    public bool FallbackAllowed => Version >= MoveScripts.FallbackMinimum;

    /// <summary>Control records are never evicted: <c>noeviction</c> or a <c>volatile-*</c> policy; unknown needs the operator's attestation.</summary>
    public bool? EvictionSafe => EvictionPolicy is null ? null : EvictionPolicy == "noeviction" || EvictionPolicy.StartsWith("volatile-", StringComparison.Ordinal);

    public IEnumerable<string> Failures(string side, string commandRefusals = "")
    {
        if (UnsafeProbeWrites)
        {
            yield return $"{side}: {EndPoint} skipped the hash, script and watched transaction probes because neither DEL nor PEXPIRE was available";
        }
        else
        {
            if (DeleteUnavailable)
            {
                yield return $"{side}: {EndPoint} refuses DEL, which the move needs to delete its keys";
            }

            if (!Hashes)
            {
                yield return $"{side}: {EndPoint} refuses the hash commands of the control records{commandRefusals}";
            }

            if (!ContractMetadata)
            {
                yield return $"{side}: {EndPoint} refuses contract journal commands{commandRefusals}";
            }

            if (!DeleteUnavailable && !CheckedScripts && !(FallbackAllowed && Transactions))
            {
                yield return WritePathFailure(side, commandRefusals);
            }
        }

        if (EvictionSafe == false)
        {
            yield return $"{side}: {EndPoint} maxmemory-policy {EvictionPolicy} can evict control records";
        }
    }

    public IEnumerable<string> WaitNotes(string side)
    {
        if (ClientIdDenied)
        {
            yield return $"{side}: {EndPoint} denies CLIENT ID, so a WAIT cannot be proven";
        }

        if (InfoDenied)
        {
            yield return $"{side}: {EndPoint} denies INFO, so a WAIT cannot be proven";
        }
    }

    private string WritePathFailure(string side, string commandRefusals) =>
        FallbackAllowed
            ? $"{side}: {EndPoint} lacks verified atomic scripts and watched transactions, so neither scripts nor the fallback run{commandRefusals}"
            : $"{side}: {EndPoint} lacks verified atomic scripts and Redis {Version} is older than {MoveScripts.FallbackMinimum}, so neither scripts nor the fallback run{commandRefusals}";
}
