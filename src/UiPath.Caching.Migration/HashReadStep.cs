namespace UiPath.Caching.Migration;

internal readonly record struct HashReadStep<T>(HashRead<T> Read, bool Rerun = false)
    where T : class
{
    public static HashReadStep<T> Again => new(default, true);

    public static HashReadStep<T> Of(HashRead<T> read) => new(read);
}
