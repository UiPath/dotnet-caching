namespace UiPath.Caching.Migration;

internal readonly record struct SwapResult<T>(ChangeResult<T> Change, WriteResult Write);
