namespace UiPath.Caching.Migration.KeyMove;

internal static class SampleMerge
{
    public static ControlSample? Highest(ControlSample? src, ControlSample? dst)
    {
        if (src is null || dst is null)
        {
            return src ?? dst;
        }

        if (src.Ep > dst.Ep)
        {
            // The lower destination record is dropped from the merge, but what it holds is kept as evidence.
            return src with { Destination = (dst.Ep, dst.Id), DestinationConflicting = dst.Conflicting };
        }

        if (dst.Ep > src.Ep)
        {
            return dst;
        }

        var agree = src.Id == dst.Id && src.State == dst.State && src.Direction == dst.Direction && !dst.Conflicting;
        return dst with
        {
            Durable = src.Durable || dst.Durable,
            Conflicting = !agree,
            NPop = src.NPop,
            SrcHome = true,
            SrcDurable = src.Durable,
            Destination = (dst.Ep, dst.Id),
            DestinationConflicting = dst.Conflicting,
            HasWitnessRepairIdentity = src.HasWitnessRepairIdentity || dst.HasWitnessRepairIdentity,
        };
    }
}
