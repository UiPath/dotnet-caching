namespace UiPath.Caching.FeatureFlags;

/// <summary>One group read: the value of the last success, whether any read has succeeded, and the failure of the last read, if it failed.</summary>
internal sealed class GroupReading<T>(T value, bool read, Exception? failure)
{
    public T Value { get; } = value;

    public bool Read { get; } = read;

    public bool Failed => Failure is not null;

    public Exception? Failure { get; } = failure;
}
