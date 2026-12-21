namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>How a recording server answers INFO.</summary>
public enum InfoFault
{
    None,
    Fail,
    NoRunId,
    Denied,

    // The client refuses INFO for want of admin mode and the server refuses the script that reads it instead.
    Refused,
}
