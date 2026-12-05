using System.Text;
using UiPath.Caching.Migration.Tests.Support;
using UiPath.Caching.Redis;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// A library codec cache over Item: the name as UTF-8 text, a cached null as the empty value, and the library's own frame split. A leading 0xFF is junk it cannot read.
internal sealed class FramedItemCache : IByteCodecCache
{
    public const byte Junk = 0xFF;

    public bool CachesNulls => true;

    public bool WritesPreciseFrames { get; set; } = true;

    public static LibraryKeyMoveCodec<Item> Codec() => new(new FramedItemCache(), 1024 * 1024);

    public static byte[] Windowed(string name, DateTimeOffset expiration, TimeSpan window) => EntryFrame.Write(Encoding.UTF8.GetBytes(name), expiration, window, null);

    public static byte[] Validated(string name) => EntryFrame.Write(Encoding.UTF8.GetBytes(name), DateTimeOffset.MaxValue, TimeSpan.Zero, EntryValidators.From("v1", null));

    public TResult WithPreciseFrameWrite<TResult>(Func<bool, TResult> submit) => submit(WritesPreciseFrames);

    public byte[] Encode<T>(T value, CachePolicy? policy) => Encoding.UTF8.GetBytes(((Item)(object)value!).Name);

    public (SnapshotOutcome Outcome, T? Value) Decode<T>(byte[] stored, CachePolicy? policy, bool quiet = false) => stored switch
    {
        [] => (SnapshotOutcome.Absent, default),
        [EntryFrame.Header, ..] or [Junk, ..] => (SnapshotOutcome.Unreadable, default),
        _ => (SnapshotOutcome.Found, (T)(object)new Item(Encoding.UTF8.GetString(stored))),
    };

    public bool TryUnframe(byte[] stored, out FrameInfo info) => EntryFrame.TryUnframe(stored, out info);
}
