using Microsoft.Extensions.Hosting;

namespace UiPath.Caching.Benchmarks;

public sealed record Entry<T>(IHost Host, ICache<T> Cache, Task Start);

