namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove.Harness;

internal sealed record WriterOp(string? Value, long Px = -1)
{
    public static WriterOp Delete { get; } = new((string?)null);

    public bool IsDelete => Value is null;

    public static WriterOp Set(string value, long px = -1) => new(value, px);
}
