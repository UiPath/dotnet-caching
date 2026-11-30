namespace UiPath.Caching.Migration;

/// <param name="Rerun">A script answered that the identity changed: the unit starts again under the rules now in force.</param>
internal readonly record struct HashReadStep<T>(HashRead<T> Read, bool Rerun = false)
    where T : class
{
    public static HashReadStep<T> Again => new(default, true);

    public static HashReadStep<T> Of(HashRead<T> read) => new(read);
}
