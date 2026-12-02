namespace UiPath.Caching.Negotiation;

internal sealed class GatedFrameWrites(bool configured, IFormatWriteGate? gate, ILogger logger) : IEntryFrameWrites
{
    public static GatedFrameWrites Never { get; } = new(false, null, NullLogger.Instance);

    public bool Configured => configured;

    public bool Allowed => configured && (gate is null || HoldOf(gate, logger) is null);

    internal static string? HoldOf(IFormatWriteGate gate, ILogger logger)
    {
        try
        {
            return gate.Hold();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            logger.LogWarning(ex, "The format write gate threw; treated as closed.");
            return "gate_error";
        }
    }
}
