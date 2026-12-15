namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The result of one step of the mover.</summary>
internal sealed record InstanceMoverStep(InstanceMoverStepKind Kind, string? Reason = null, InstanceMoverPass? Ended = null, InstanceDrainCertificate? Certificate = null)
{
    public static InstanceMoverStep Moving { get; } = new(InstanceMoverStepKind.Moving);

    public static InstanceMoverStep Waiting(string reason) => new(InstanceMoverStepKind.Waiting, reason);

    public static InstanceMoverStep Stopped(string reason) => new(InstanceMoverStepKind.Stopped, reason);
}
