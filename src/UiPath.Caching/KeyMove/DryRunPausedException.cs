namespace UiPath.Caching.KeyMove;

/// <summary>The leader's start dry run found the health read failing and stopped rather than wait; the message says why.</summary>
[SuppressMessage("Design", "S3871:Exception types should be \"public\"", Justification = "A signal from the leader's start dry run to its step, caught there, and never reaching a caller of the library.")]
internal sealed class DryRunPausedException : Exception
{
    public DryRunPausedException(string detail)
        : base(detail)
    {
    }
}
