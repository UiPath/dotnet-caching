namespace UiPath.Caching.Tests;

public sealed partial class ManualTimeProvider
{
    static partial void OnArmed() => Broadcast.OperationSignals.Shared.Completed();
}
