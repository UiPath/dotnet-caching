namespace UiPath.Caching.Migration;

/// <summary>Whether the application's service collection actually registers the stream maintainer as a hosted service, read when asked, once every registration is in. The maintainer is registered by the options in force when the streams are added, which a later configuration may no longer match.</summary>
internal sealed class ApplicationMaintainerEvidence(Func<bool> registered)
{
    public bool Registered => registered();
}
