namespace UiPath.Caching.Migration;

/// <summary>What a read-only probe of one key found.</summary>
internal readonly record struct DryRunProbe(string Class, long? SourceBytes, long? EncodedBytes, bool Decoded = false);
