namespace UiPath.Caching.Migration;

/// <summary>A read and the validity captured with that exact source value.</summary>
public readonly record struct SourceSnapshot<T>(SourceRead<T> Read, SourceValidity? Validity = null)
    where T : class;
