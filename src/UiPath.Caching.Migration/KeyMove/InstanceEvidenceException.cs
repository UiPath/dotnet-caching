namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Names a refused instance read without including Redis data in the diagnostic.</summary>
internal sealed class InstanceEvidenceException(string reason) : InvalidOperationException(reason);
