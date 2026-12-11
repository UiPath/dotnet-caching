namespace UiPath.Caching.Migration;

/// <summary>How a hash write lands: a replace of the key or a merge of the fields, until when, and with which user metadata.</summary>
internal readonly record struct HashWriteOptions(HashCacheSetOption Mode, DateTimeOffset? Deadline, IDictionary<string, string?>? Metadata = null);
