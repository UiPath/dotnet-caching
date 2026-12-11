namespace UiPath.Caching.Migration;

internal readonly record struct ReadStep<T>(PathRead<T> Read, bool Rerun = false, bool Restart = false, bool ConfirmStandard = false)
    where T : class
{
    public static ReadStep<T> Again => new(default, true);

    public static ReadStep<T> Retry => new(default, false, true);

    public static ReadStep<T> Of(PathRead<T> read) => new(read);

    public static ReadStep<T> Of(ReadOutcome kind) => new(PathRead<T>.Of(kind));


}
