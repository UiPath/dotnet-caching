using System.Security.Cryptography;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Control expectations for a recovery attempt. Checkpointed recovery also saves a proof of each eligible Dst predecessor.</summary>
internal sealed record RecoveryAdmission(
    GenerationPair Generations,
    Dictionary<int, RecoveryControlIdentity> Src,
    Dictionary<int, RecoveryControlIdentity> Dst,
    IReadOnlyDictionary<(RecordSide Side, int Slot), ServerGeneration> Owners)
{
    private const int ProofBytes = 32;
    private const string PackedProofs = "b:";
    private const int MaxPackedLength = ((HashSlot.Count * ProofBytes + 2) / 3) * 4;
    private const int MaxLegacyLength = HashSlot.Count * ((2 * ProofBytes) + 1);

    public string SourceDigest => SideDigest(Src);

    public static RecoveryAdmission From(
        GenerationPair generations,
        IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> controls,
        IReadOnlyDictionary<(RecordSide Side, int Slot), ServerGeneration> owners) =>
        new(generations, ForSide(controls, RecordSide.Src), ForSide(controls, RecordSide.Dst), owners);

    public static bool Required(StateRecord state) => state.Field(StateFields.RecoveryAdmissionId) == state.Id;

    public static string ControlDigest(RecoveryControlIdentity control) => Hash(writer => WriteControl(writer, control));

    public static string DestinationProof(int slot, RecoveryControlIdentity control) => Hash(writer =>
    {
        writer.Write(slot);
        WriteControl(writer, control);
    });

    public static HashSet<string> ReadDestinationProofs(string encoded)
    {
        if (!encoded.StartsWith(PackedProofs, StringComparison.Ordinal))
        {
            // Old pending states saved comma-separated hexadecimal digests.
            return encoded.Length <= MaxLegacyLength
                ? encoded.Split(',', StringSplitOptions.RemoveEmptyEntries).ToHashSet(StringComparer.Ordinal)
                : [];
        }

        var payload = encoded.AsSpan(PackedProofs.Length);
        if (payload.Length > MaxPackedLength)
        {
            return [];
        }

        var bytes = new byte[(payload.Length / 4) * 3];
        if (!Convert.TryFromBase64Chars(payload, bytes, out var length) || length % ProofBytes != 0 || length / ProofBytes > HashSlot.Count)
        {
            return [];
        }

        var proofs = new HashSet<string>(StringComparer.Ordinal);
        for (var index = 0; index < length; index += ProofBytes)
        {
            proofs.Add(Convert.ToHexString(bytes.AsSpan(index, ProofBytes)));
        }

        return proofs;
    }

    public ServerGeneration ControlGeneration(RecordSide side, int slot) =>
        Owners.GetValueOrDefault((side, slot), side == RecordSide.Src ? Generations.Src : Generations.Dst);

    public StateTarget Apply(StateTarget target)
    {
        var fields = new List<(string Field, string Value)>
        {
            (StateFields.RecoveryAdmissionId, target.Id),
            (StateFields.RecoveryAdmission, Digest()),
            (StateFields.RecoverySourceAdmission, SourceDigest),
        };
        if (target.ReleaseWitnessQuarantine is { Length: > 0 } quarantineId && target.Prev.Split(':') is [_, _, _, var epoch, var id] && id == quarantineId)
        {
            fields.Add((StateFields.RecoveryDestinationAdmission, EncodeDestinationProofs(control => control.IsQuarantinePredecessor(id, epoch))));
        }
        else if (target.Recovery && InstanceWitness.IsTwoCopyStage(target.State, target.Direction))
        {
            fields.Add((StateFields.RecoveryDestinationAdmission, EncodeDestinationProofs(static control => control.CanReinstall)));
        }

        return target with { Admission = this, Set = [.. target.Set ?? [], .. fields] };
    }

    // When an installed target survived, its receipt substitutes for the original control digest.
    public string Digest(IReadOnlyDictionary<(RecordSide Side, int Slot), string>? receipts = null) => Hash(writer =>
    {
        WriteGenerations(writer);
        WriteDigests(writer, Src, RecordSide.Src, receipts);
        WriteDigests(writer, Dst, RecordSide.Dst, receipts);
        foreach (var (position, generation) in Owners.OrderBy(static item => item.Key))
        {
            writer.Write((int)position.Side);
            writer.Write(position.Slot);
            writer.Write(generation.RunId);
            writer.Write(generation.ReplicationId);
        }
    });

    // A pending transition persisted by the preceding format remains resumable while its original controls survive.
    public string LegacyDigest() => Hash(writer =>
    {
        WriteGenerations(writer);
        WriteLegacySide(writer, Src);
        WriteLegacySide(writer, Dst);
    });

    private static Dictionary<int, RecoveryControlIdentity> ForSide(
        IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> controls,
        RecordSide side) =>
        controls.Where(control => control.Side == side).ToDictionary(control => control.Slot, control => RecoveryControlIdentity.From(control.Fields));

    private static string SideDigest(Dictionary<int, RecoveryControlIdentity> controls) => Hash(writer => WriteDigests(writer, controls, RecordSide.Src, null));

    private static string Hash(Action<BinaryWriter> write)
    {
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer);
        write(writer);
        return Convert.ToHexString(SHA256.HashData(buffer.GetBuffer().AsSpan(0, (int)buffer.Length)));
    }

    private static void WriteDigests(
        BinaryWriter writer,
        Dictionary<int, RecoveryControlIdentity> controls,
        RecordSide side,
        IReadOnlyDictionary<(RecordSide Side, int Slot), string>? receipts)
    {
        writer.Write(controls.Count);
        foreach (var (slot, control) in controls.OrderBy(item => item.Key))
        {
            writer.Write(slot);
            writer.Write(receipts?.GetValueOrDefault((side, slot)) ?? ControlDigest(control));
        }
    }

    private static void WriteLegacySide(BinaryWriter writer, Dictionary<int, RecoveryControlIdentity> controls)
    {
        writer.Write(controls.Count);
        foreach (var (slot, control) in controls.OrderBy(item => item.Key))
        {
            writer.Write(slot);
            WriteControl(writer, control);
        }
    }

    private static void WriteControl(BinaryWriter writer, RecoveryControlIdentity control)
    {
        writer.Write(control.Present);
        foreach (var field in control.Fields())
        {
            writer.Write(field is not null);
            if (field is not null)
            {
                writer.Write(field);
            }
        }
    }

    private string EncodeDestinationProofs(Func<RecoveryControlIdentity, bool> eligible)
    {
        using var buffer = new MemoryStream();
        foreach (var (slot, control) in Dst.OrderBy(entry => entry.Key))
        {
            if (slot is >= 0 and < HashSlot.Count && eligible(control))
            {
                buffer.Write(Convert.FromHexString(DestinationProof(slot, control)));
            }
        }

        return PackedProofs + Convert.ToBase64String(buffer.GetBuffer(), 0, (int)buffer.Length);
    }

    private void WriteGenerations(BinaryWriter writer)
    {
        writer.Write(Generations.Src.RunId);
        writer.Write(Generations.Src.ReplicationId);
        writer.Write(Generations.Dst.RunId);
        writer.Write(Generations.Dst.ReplicationId);
    }
}
