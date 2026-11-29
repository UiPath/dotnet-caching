using StackExchange.Redis.Profiling;

namespace UiPath.Caching.Redis;

internal sealed record ProfileInfo(int Count, string? SessionId, IEnumerable<IProfiledCommand> Commands);
