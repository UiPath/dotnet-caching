using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace UiPath.Caching.Migration.KeyMove;

internal sealed record StateRecord(
    string State,
    string Direction,
    long Ep,
    string Id,
    bool Durable,
    int NPop,
    string Prev,
    long? MoveId,
    string Caches,
    string CacheSet,
    string AllAck,
    string Swept,
    string Claim,
    string Release,
    string Move = "",
    string HoldOp = "",
    string HoldAuto = "",
    IReadOnlyDictionary<string, long>? Residue = null,
    IReadOnlyList<string>? FieldNames = null,
    IReadOnlyDictionary<string, string>? Values = null)
{
    private const char CacheSeparator = '+';

    public string Identity => $"{Ep}:{Id}";

    /// <summary>A checked write broke the move's contract. The group waits for operator reconciliation.</summary>
    public bool HasContractHold => HoldAuto.StartsWith(StateFields.ContractHoldPrefix, StringComparison.Ordinal);

    /// <summary>The durable Off an instance enrollment starts in and nothing has moved past: the bootstrap identity that created it still names it, it has no earlier state, no move and no hold, and no key was ever populated under it. A state a forced initialization wrote carries the same markers and is not one, and neither is one that holds an acquisition marker of a start that did not finish.</summary>
    public bool IsInitialEnrollment => HasInitialEnrollmentShape && Field(StateFields.PendToken).Length == 0 && Field(StateFields.PendUncertain).Length == 0;

    /// <summary>The markers of <see cref="IsInitialEnrollment"/> without its condition on acquisition markers: a state that is only on its way to being used still can be in conflict with a newer identity, but is no longer one that nothing has touched.</summary>
    public bool HasInitialEnrollmentShape =>
        Durable && State == KeyMoveStates.Off && Direction == "none" && NPop == 0 && MoveId is null && HoldOp.Length == 0 && HoldAuto.Length == 0
        && Field(StateFields.FreshInstance) == Id && Prev == FormatPrev(KeyMoveStates.Off, "none", 0, Ep, Id) && Field(StateFields.ForceInitIdentity) != Id;

    public bool ContractJournalUnavailable { get; init; }

    public bool ContractJournalChecked { get; init; }

    /// <summary>The copying acknowledgement time in Unix milliseconds, when it belongs to this state ID.</summary>
    public long? S3AckedAt =>
        AllAck == Id && long.TryParse(Field(StateFields.T3At), NumberStyles.None, CultureInfo.InvariantCulture, out var at) ? at : null;

    /// <summary>The forward generation the markers of this run are bound to; empty before the start and after the way back began.</summary>
    public string ForwardGeneration => Field(StateFields.Fg);

    /// <summary>The generation that is retiring in returning; empty elsewhere.</summary>
    public string RetiringGeneration => Field(StateFields.Rg);

    /// <summary>The move is done and swept, so no control record of it is left to write.</summary>
    public bool MoveFinished => Durable && State == KeyMoveStates.Done && Swept == Id;

    /// <summary>The replica modes this pending start approved, up to its commit marker; null past it, or when the field is another start's or does not parse.</summary>
    public (ReplicaMode Source, ReplicaMode Destination)? UncommittedApprovedModes =>
        Field(StateFields.CommitBegun) != Id && Field(StateFields.ApprovedReplicaModes).Split(':') is [var id, var source, var destination] && id == Id &&
        ModeNamed(source) is { } from && ModeNamed(destination) is { } to
            ? (from, to)
            : null;

    /// <summary>The commit marker of this identity is set, so the transition can only complete.</summary>
    public bool HasBegunCommit => Field(StateFields.CommitBegun) == Id;

    public IReadOnlyList<string> CacheIds => DecodeCaches(Caches);

    /// <summary>The managed cache ids as the hash stores them: sorted, joined with a character no cache name may hold.</summary>
    public static IReadOnlyList<string> DecodeCaches(string caches) => caches.Length == 0 ? [] : caches.Split(CacheSeparator);

    public static string EncodeCaches(IEnumerable<string> cacheIds)
    {
        var sorted = cacheIds.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
        foreach (var cid in sorted)
        {
            MoveKeyNames.ValidateName(cid, nameof(cacheIds));
        }

        return string.Join(CacheSeparator, sorted);
    }

    public static string HashOfCaches(string encodedCaches) =>
        Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(encodedCaches))[..8]).ToLowerInvariant();

    /// <summary>The previous-state text <c>st:dir:nPop:ep:id</c> that a transition and DURABLE keep.</summary>
    public static string FormatPrev(string state, string direction, int nPop, long ep, string id) =>
        string.Create(CultureInfo.InvariantCulture, $"{state}:{direction}:{nPop}:{ep}:{id}");

    /// <summary>The text of <see cref="StateFields.ApprovedReplicaModes"/>.</summary>
    public static string FormatApprovedModes(string id, ReplicaMode source, ReplicaMode destination) => $"{id}:{source}:{destination}";

    /// <summary>Record equality compares the collections by reference; this compares what they hold.</summary>
    public static bool SameContent(StateRecord? a, StateRecord? b)
    {
        if (ReferenceEquals(a, b))
        {
            return true;
        }

        if (a is null || b is null)
        {
            return false;
        }

        return a with { Residue = null, FieldNames = null, Values = null } == b with { Residue = null, FieldNames = null, Values = null }
            && SameEntries(a.Residue, b.Residue)
            && (ReferenceEquals(a.FieldNames, b.FieldNames) || (a.FieldNames is not null && b.FieldNames is not null && a.FieldNames.SequenceEqual(b.FieldNames, StringComparer.Ordinal)))
            && SameEntries(a.Values, b.Values);
    }

    /// <summary>Null for no hash. A hash that holds no readable identity throws: an unreadable state is never taken for an absent one.</summary>
    public static StateRecord? Parse(HashEntry[] entries)
    {
        if (entries.Length == 0)
        {
            return null;
        }

        var fields = entries.ToDictionary(e => e.Name.ToString(), e => (string?)e.Value, StringComparer.Ordinal);
        string Text(string name) => fields.TryGetValue(name, out var v) && v is not null ? v : string.Empty;
        var ep = Text(StateFields.Ep);
        var id = Text(StateFields.Id);
        var state = Text(StateFields.State);
        if (!long.TryParse(ep, NumberStyles.None, CultureInfo.InvariantCulture, out var epoch) || id.Length == 0 || state.Length == 0)
        {
            throw new FormatException("The state hash holds no readable identity.");
        }

        long? moveId = long.TryParse(Text(StateFields.MoveId), NumberStyles.None, CultureInfo.InvariantCulture, out var m) ? m : null;
        _ = int.TryParse(Text(StateFields.NPop), NumberStyles.None, CultureInfo.InvariantCulture, out var nPop);
        return new StateRecord(
            state,
            Text(StateFields.Direction),
            epoch,
            id,
            Text(StateFields.Durable) == "1",
            nPop,
            Text(StateFields.Prev),
            moveId,
            Text(StateFields.Caches),
            Text(StateFields.CacheSet),
            Text(StateFields.AllAck),
            Text(StateFields.Swept),
            Text(StateFields.Claim),
            Text(StateFields.Release),
            Text(StateFields.Move),
            Text(StateFields.HoldOp),
            Text(StateFields.HoldAuto),
            ReadResidue(fields),
            [.. fields.Keys],
            fields.Where(f => f.Value is not null).ToDictionary(f => f.Key, f => f.Value!, StringComparer.Ordinal));
    }

    /// <summary>A field of the hash by name, empty when it is absent.</summary>
    public string Field(string name) => Values is not null && Values.TryGetValue(name, out var value) ? value : string.Empty;

    /// <summary>A cache whose residue count is above zero or unknown keeps the source fallback read; an absent count is unknown.</summary>
    public bool KeepsSourceFallback(string cacheId) => Residue is null || !Residue.TryGetValue(cacheId, out var count) || count > 0;

    /// <summary>The control record this state asks every slot to hold, with a fresh open gate per managed cache.</summary>
    public ControlRecord ToControlRecord(IReadOnlyList<(string Cid, string Nonce)> gates)
    {
        var prev = Prev.Split(':');
        if (prev.Length != 5)
        {
            throw new FormatException("The state hash holds no valid previous state to copy into the control records.");
        }

        return new ControlRecord(Ep, Id, State, Direction, NPop.ToString(CultureInfo.InvariantCulture), prev[0], prev[1], prev[2], prev[3], prev[4], gates)
        {
            BindingField = ForwardGeneration.Length > 0 || RetiringGeneration.Length > 0 ? StateFields.Fg : string.Empty,
            ForwardGeneration = ForwardGeneration,
            RetiringGeneration = RetiringGeneration,
            OffPredecessorProof = Field(StateFields.OffPredecessorProof) == prev[4] ? prev[4] : string.Empty,
            RequireFreshSlot = Field(StateFields.FreshInstance) == Id,
            WitnessRepairId = Field(InstanceWitness.RepairIdentity) == Id || InstanceWitness.IsQuarantined(this) || Field(InstanceWitness.QuarantineRelease) == Id ? Id : string.Empty,
        };
    }

    private static ReplicaMode? ModeNamed(string name) => name switch
    {
        nameof(ReplicaMode.Confirmed) => ReplicaMode.Confirmed,
        nameof(ReplicaMode.Unconfirmed) => ReplicaMode.Unconfirmed,
        _ => null,
    };

    private static Dictionary<string, long> ReadResidue(Dictionary<string, string?> fields) =>
        fields.Where(f => f.Key.StartsWith(StateFields.ResiduePrefix, StringComparison.Ordinal) && long.TryParse(f.Value, NumberStyles.None, CultureInfo.InvariantCulture, out _))
            .ToDictionary(f => f.Key[StateFields.ResiduePrefix.Length..], f => long.Parse(f.Value!, CultureInfo.InvariantCulture), StringComparer.Ordinal);

    private static bool SameEntries<TValue>(IReadOnlyDictionary<string, TValue>? a, IReadOnlyDictionary<string, TValue>? b)
    {
        if (ReferenceEquals(a, b))
        {
            return true;
        }

        if (a is null || b is null || a.Count != b.Count)
        {
            return false;
        }

        foreach (var (key, value) in a)
        {
            if (!b.TryGetValue(key, out var other) || !EqualityComparer<TValue>.Default.Equals(value, other))
            {
                return false;
            }
        }

        return true;
    }
}
