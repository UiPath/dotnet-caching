using System.Net;

namespace UiPath.Caching.Redis;

/// <summary>An inclusive range of hash slots and the primary that owns it.</summary>
internal readonly record struct SlotRangeOwner(EndPoint Owner, int From, int To);
