namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>How a recording server answers INFO.</summary>
public enum InfoFault
{
    None,
    Fail,
    NoRunId,
    Denied,
}
