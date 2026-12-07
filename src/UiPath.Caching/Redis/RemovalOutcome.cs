namespace UiPath.Caching.Redis;

/// <summary>How a checked removal ended: the pipeline gave it up, the key was deleted, or it had changed since the read and stays.</summary>
internal enum RemovalOutcome : byte
{
    Unanswered,
    Deleted,
    Changed,
}
