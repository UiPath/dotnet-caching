using System.Diagnostics;
using System.Globalization;
using Microsoft.Extensions.Hosting;
using StackExchange.Redis;

namespace UiPath.Caching.Benchmarks;

/// <summary>
/// What one entry of the local tier of a two-tier cache costs: the bytes it retains after a full collection, the objects behind them by type, the
/// time and allocation of a local hit, and the time and allocation of the store. Three shapes: no broadcast, broadcast, and broadcast with fail-safe.
/// Two ways to fill: a generated value that the node writes, and a value another node wrote that the node reads from Redis.
/// </summary>
internal static class EntrySizeHarness
{
    private const int Warm = 512;
    private const int HitRounds = 5;

    // Of this process alone, since the keys are removed by it and another run may share the server; always as long, since the entries retain their keys.
    private static readonly string KeyNamespace = $"es{Guid.NewGuid():N}"[..9];
    private static readonly EntrySample Shared = new("tenant-7f3a", "https://service.internal.example:8443/api/v2", 3);

    public static async Task RunAsync(string endpoint, int entries, string shapes, string fills, int runs)
    {
        try
        {
            foreach (var fill in fills.Split(','))
            {
                foreach (var shape in shapes.Split(','))
                {
                    var results = new List<Result>();
                    for (var run = 0; run < runs; run++)
                    {
                        results.Add(await MeasureAsync(endpoint, entries, shape, fill, detail: run == 0));
                    }

                    Console.WriteLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"entrysize shape={shape} fill={fill} entries={entries} bytes/entry={Median(results, r => r.Bytes):F0} [{string.Join(", ", results.Select(r => r.Bytes.ToString("F0", CultureInfo.InvariantCulture)))}] objects/entry={Median(results, r => r.Objects):F2} census-bytes/entry={Median(results, r => r.CensusBytes):F0} hit={Median(results, r => r.HitNs):F1} ns {Median(results, r => r.HitBytes):F1} B store={Median(results, r => r.StoreMicros):F1} us wall {Median(results, r => r.StoreCpuMicros):F1} us cpu {Median(results, r => r.StoreBytes):F0} B"));
                }
            }
        }
        finally
        {
            await RemoveKeysAsync(endpoint);
        }
    }

    /// <summary>Removes what the runs stored. Each run stores its entries for an hour, so a few runs would leave a million keys on the server.</summary>
    private static async Task RemoveKeysAsync(string endpoint)
    {
        await using var redis = await ConnectionMultiplexer.ConnectAsync(endpoint + ",abortConnect=false");
        var database = redis.GetDatabase();
        foreach (var server in redis.GetServers())
        {
            if (server.IsReplica)
            {
                continue;
            }

            var removals = new List<Task>();
            await foreach (var key in server.KeysAsync(pattern: KeyNamespace + ":*", pageSize: 1000))
            {
                removals.Add(database.KeyDeleteAsync(key));
                if (removals.Count == 1000)
                {
                    await Task.WhenAll(removals);
                    removals.Clear();
                }
            }

            await Task.WhenAll(removals);
        }
    }

    private static double Median(List<Result> results, Func<Result, double> of)
    {
        var values = results.Select(of).Order().ToArray();
        return values[values.Length / 2];
    }

    private static string Key(string run, int i) => string.Create(CultureInfo.InvariantCulture, $"entry:{run}:{i:D8}:0123456789abcdef0123456789abcdef");

    private static async Task<Result> MeasureAsync(string endpoint, int entries, string shape, string fill, bool detail)
    {
        var run = Guid.NewGuid().ToString("N")[..8];
        var extra = new Dictionary<string, string?>
        {
            { "Caching:Connections:Redis:ConnectionString", endpoint + ",abortConnect=false" },
            { "Caching:KeyNamespace", KeyNamespace },
            { "Caching:InMemoryRedis:BroadcastEnable", shape == "plain" ? "false" : "true" },
            { "Caching:InMemoryRedis:LocalMaxExpiration", "01:00:00" },
            { "Caching:DefaultCachePolicy:FailSafeEnabled", shape == "failsafe" ? "true" : "false" },
            { "Logging:LogLevel:Default", "Warning" },
        };
        using var host = HostHelper.GetHost(0, cache: KnownCacheProviderNames.InMemoryRedis, topic: "RedisStreams", extra: extra);
        await host.StartAsync();
        var cache = host.Services.GetRequiredService<ICache<EntrySample>>();

        IHost? writerHost = null;
        ICache<EntrySample>? writer = null;
        if (fill == "read")
        {
            writerHost = HostHelper.GetHost(1, cache: KnownCacheProviderNames.Redis, topic: "RedisStreams", extra: extra);
            await writerHost.StartAsync();
            writer = writerHost.Services.GetRequiredService<ICache<EntrySample>>();
        }

        try
        {
            await FillAsync(cache, writer, run + "w", Warm);
            await SettleAsync();
            var bytesBefore = GC.GetTotalMemory(forceFullCollection: true);
            var censusBefore = HeapCensus.Take(host);

            if (writer is not null)
            {
                await WriteAsync(writer, run, entries);
                await SettleAsync();
            }

            var allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);
            var cpuBefore = Process.GetCurrentProcess().TotalProcessorTime;
            var watch = Stopwatch.StartNew();
            await FillAsync(cache, null, run, entries);
            watch.Stop();
            var storeCpu = (Process.GetCurrentProcess().TotalProcessorTime - cpuBefore).TotalMicroseconds / entries;
            var storeBytes = (GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore) / (double)entries;

            await SettleAsync();
            var bytesAfter = GC.GetTotalMemory(forceFullCollection: true);
            var censusAfter = HeapCensus.Take(host);
            var (moved, censusBytes) = HeapCensus.Difference(censusBefore, censusAfter, entries / 20);
            if (detail)
            {
                Console.WriteLine($"entrysize shape={shape} fill={fill}: objects kept per entry, by type");
                foreach (var (type, count, bytes) in moved)
                {
                    Console.WriteLine(string.Create(CultureInfo.InvariantCulture, $"  {count / (double)entries,6:F2} x {bytes / (double)count,7:F1} B = {bytes / (double)entries,7:F1} B  {Name(type)}"));
                }
            }

            var (hitNs, hitBytes) = await HitAsync(cache, run, entries);
            return new Result(
                (bytesAfter - bytesBefore) / (double)entries,
                moved.Sum(m => m.Count) / (double)entries,
                censusBytes / (double)entries,
                hitNs,
                hitBytes,
                watch.Elapsed.TotalMicroseconds / entries,
                storeCpu,
                storeBytes);
        }
        finally
        {
            if (writerHost is not null)
            {
                await writerHost.StopAsync();
                writerHost.Dispose();
            }

            await host.StopAsync();
        }
    }

    /// <summary>With no writer the node generates each value and writes it; with one, the writer stored the values and the node reads them from Redis.</summary>
    private static async Task FillAsync(ICache<EntrySample> cache, ICache<EntrySample>? writer, string run, int count)
    {
        if (writer is not null)
        {
            await WriteAsync(writer, run, count);
            await SettleAsync();
        }

        for (var i = 0; i < count; i++)
        {
            _ = await cache.GetOrAddAsync(Key(run, i), Shared, static (sample, _) => Task.FromResult<EntrySample?>(sample))
                ?? throw new InvalidOperationException("The cache answered no value.");
        }
    }

    private static async Task WriteAsync(ICache<EntrySample> writer, string run, int count)
    {
        for (var i = 0; i < count; i++)
        {
            if (!await writer.SetAsync(Key(run, i), Shared))
            {
                throw new InvalidOperationException("The writer's value was not stored.");
            }
        }
    }

    /// <summary>The time and the allocation of a read that the local tier answers, over every key, so the entries are not all in the processor's cache.</summary>
    private static async Task<(double Nanoseconds, double Bytes)> HitAsync(ICache<EntrySample> cache, string run, int entries)
    {
        var keys = new CacheKey[entries];
        for (var i = 0; i < entries; i++)
        {
            keys[i] = Key(run, i);
        }

        var times = new double[HitRounds];
        var bytes = new double[HitRounds];
        for (var round = -1; round < HitRounds; round++)
        {
            var allocated = GC.GetAllocatedBytesForCurrentThread();
            var watch = Stopwatch.StartNew();
            for (var pass = 0; pass < 20; pass++)
            {
                foreach (var key in keys)
                {
                    var read = cache.GetAsync(key);
                    if (!read.IsCompletedSuccessfully)
                    {
                        await read;
                        throw new InvalidOperationException("A read was not answered by the local tier.");
                    }
                }
            }

            watch.Stop();

            // The first round compiles the path.
            if (round >= 0)
            {
                times[round] = watch.Elapsed.TotalNanoseconds / (20.0 * entries);
                bytes[round] = (GC.GetAllocatedBytesForCurrentThread() - allocated) / (20.0 * entries);
            }
        }

        Array.Sort(times);
        Array.Sort(bytes);
        return (times[HitRounds / 2], bytes[HitRounds / 2]);
    }

    /// <summary>Lets the events of the writes arrive and the evictions of replaced entries run, then collects twice so what finalizers freed is gone too.</summary>
    private static async Task SettleAsync()
    {
        await Task.Delay(TimeSpan.FromSeconds(1.5));
        for (var i = 0; i < 2; i++)
        {
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
        }
    }

    private static string Name(Type type)
    {
        var name = type.FullName ?? type.Name;
        var generic = name.IndexOf("[[", StringComparison.Ordinal);
        return generic < 0 ? name : name[..generic] + "<" + string.Join(", ", type.GetGenericArguments().Select(a => a.Name)) + ">";
    }

    private sealed record Result(double Bytes, double Objects, double CensusBytes, double HitNs, double HitBytes, double StoreMicros, double StoreCpuMicros, double StoreBytes);
}

/// <summary>The value the entry size harness stores.</summary>
public sealed record EntrySample(string Tenant, string Address, int Weight);
