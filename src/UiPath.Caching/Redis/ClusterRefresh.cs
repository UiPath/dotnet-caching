using System.Net;

namespace UiPath.Caching.Redis;

/// <summary>The configurations a refresh read anew, and those each server held before it.</summary>
internal sealed record ClusterRefresh(List<object> Read, IReadOnlyDictionary<EndPoint, object> Held);
