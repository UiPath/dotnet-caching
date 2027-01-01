namespace UiPath.Caching.Migration.KeyMove;

/// <summary>The one WAIT at the start of a host for a primary that shows no replica: the connection it goes on and its timeout, null for the default.</summary>
internal readonly record struct UnlistedWait(IDatabase On, TimeSpan? Timeout = null);
