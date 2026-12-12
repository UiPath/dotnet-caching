namespace UiPath.Caching;

/// <summary>A memory cache factory whose caches honor an absolute expiration set on an entry they already hold, as <c>MemoryCache</c> does: it reads the deadline at every check and keeps no index of it.</summary>
internal interface IExtendsInPlace
{
}
