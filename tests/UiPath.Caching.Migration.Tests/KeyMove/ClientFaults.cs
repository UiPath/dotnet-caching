namespace UiPath.Caching.Migration.Tests.KeyMove;

internal static class ClientFaults
{
    /// <summary>The fault is an exception no client declares.</summary>
    public static bool Undeclared(this ClientFault fault) => fault is ClientFault.Throws or ClientFault.Cancels or ClientFault.TimesOut;

    /// <summary>The read of the client gets no answer.</summary>
    public static bool ReadsNothing(this ClientFault fault) => fault == ClientFault.NoAnswer || fault.Undeclared();

    public static ReadOutcome Read(this ClientFault fault) => fault switch
    {
        ClientFault.NoAnswer => ReadOutcome.Unavailable,
        ClientFault.ClosedWrites or ClientFault.NotSent => ReadOutcome.Absent,
        _ => throw fault.Failure(),
    };

    public static TResult Write<TResult>(this ClientFault fault, TResult notSent) => fault switch
    {
        ClientFault.NotSent => notSent,
        ClientFault.NoAnswer or ClientFault.ClosedWrites => throw new CacheUnavailableException("The group is closed to writes."),
        _ => throw fault.Failure(),
    };

    public static TResult? Ask<TResult>(this ClientFault fault)
        where TResult : struct => fault switch
        {
            ClientFault.ClosedWrites or ClientFault.NotSent => null,
            ClientFault.NoAnswer => throw new CacheUnavailableException("The group cannot answer."),
            _ => throw fault.Failure(),
        };

    private static Exception Failure(this ClientFault fault) => fault switch
    {
        ClientFault.Cancels => new OperationCanceledException(),
        ClientFault.TimesOut => new TimeoutException("The store did not answer in time."),
        _ => new InvalidOperationException("The client met a state it does not know."),
    };
}
