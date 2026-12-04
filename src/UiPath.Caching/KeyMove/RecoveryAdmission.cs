using System.Security.Cryptography;

namespace UiPath.Caching.KeyMove;

/// <summary>Control expectations for a recovery attempt. Only the canonical digest persists in the state hash.</summary>
internal sealed record RecoveryAdmission(GenerationPair Generations, Dictionary<int, RecoveryControlIdentity> Src, Dictionary<int, RecoveryControlIdentity> Dst, string Digest)
{
    public static RecoveryAdmission From(GenerationPair generations, IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> controls)
    {
        var source = ForSide(controls, RecordSide.Src);
        var destination = ForSide(controls, RecordSide.Dst);
        using var buffer = new MemoryStream();
        using var writer = new BinaryWriter(buffer);
        writer.Write(generations.Src.RunId);
        writer.Write(generations.Src.ReplicationId);
        writer.Write(generations.Dst.RunId);
        writer.Write(generations.Dst.ReplicationId);
        WriteSide(writer, source);
        WriteSide(writer, destination);
        return new RecoveryAdmission(generations, source, destination, Convert.ToHexString(SHA256.HashData(buffer.GetBuffer().AsSpan(0, (int)buffer.Length))));
    }

    public static bool Required(StateRecord state) => state.Field(StateFields.RecoveryAdmissionId) == state.Id;

    public StateTarget Apply(StateTarget target) => target with
    {
        Admission = this,
        Set = [.. target.Set ?? [], (StateFields.RecoveryAdmissionId, target.Id), (StateFields.RecoveryAdmission, Digest)],
    };

    private static Dictionary<int, RecoveryControlIdentity> ForSide(
        IReadOnlyList<(RecordSide Side, int Slot, IReadOnlyDictionary<string, string> Fields)> controls, RecordSide side) =>
        controls.Where(control => control.Side == side).ToDictionary(control => control.Slot, control => RecoveryControlIdentity.From(control.Fields));

    private static void WriteSide(BinaryWriter writer, Dictionary<int, RecoveryControlIdentity> controls)
    {
        writer.Write(controls.Count);
        foreach (var (slot, control) in controls.OrderBy(item => item.Key))
        {
            writer.Write(slot);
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
    }
}
