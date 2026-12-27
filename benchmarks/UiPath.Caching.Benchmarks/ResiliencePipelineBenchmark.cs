using System.Threading.Tasks.Sources;
using UiPath.Caching.Config;
using UiPath.Caching.Policies;
using UiPath.Caching.Polly;

namespace UiPath.Caching.Benchmarks;

/// <summary>What a resilience pipeline adds to one successful command, as the container builds it: none, the Polly package's and the built-in one.</summary>
[MemoryDiagnoser]
public class ResiliencePipelineBenchmark
{
    private readonly CancellationTokenSource _caller = new();
    private readonly PendingSource _source = new();
    private ServiceProvider _services = null!;
    private IResiliencePipeline _pipeline = null!;

    public enum Kind
    {
        Empty,
        Polly,
        BuiltIn,
    }

    [Params(Kind.Empty, Kind.Polly, Kind.BuiltIn)]
    public Kind Pipeline { get; set; }

    [Params(ResiliencePipelineNames.Read, ResiliencePipelineNames.Write)]
    public string Name { get; set; } = null!;

    [GlobalSetup]
    public void Setup()
    {
        var services = new ServiceCollection();
        services.AddCaching(builder =>
        {
            switch (Pipeline)
            {
                case Kind.Empty:
                    builder.Services.Configure<ResilienceOptions>(o => o.Enabled = false);
                    break;
                case Kind.Polly:
                    builder.AddResilienceStrategies(_ => { });
                    break;
            }
        });
        _services = services.BuildServiceProvider();
        _pipeline = _services.GetRequiredService<IResiliencePipelineProvider>().Get(Name);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _services.Dispose();
        _caller.Dispose();
    }

    /// <summary>The callback has its answer when it returns.</summary>
    [Benchmark]
    public ValueTask<int> CompletesAtOnce() =>
        _pipeline.ExecuteAsync(static (state, _) => new ValueTask<int>(state), 1, 0, _caller.Token);

    /// <summary>The callback is pending when it returns and ends on the same thread, so no hop is measured.</summary>
    [Benchmark]
    public ValueTask<int> CompletesLater()
    {
        var pending = _pipeline.ExecuteAsync(static (state, _) => state.Start(), _source, 0, _caller.Token);
        _source.Complete(1);
        return pending;
    }

    /// <summary>The callback ends on a pool thread, as a reply of the Redis client does.</summary>
    [Benchmark]
    public ValueTask<int> CompletesOnAnotherThread() =>
        _pipeline.ExecuteAsync(
            static (state, _) =>
            {
                var pending = state.Start();
                ThreadPool.UnsafeQueueUserWorkItem(static source => source.Complete(1), state, preferLocal: false);
                return pending;
            },
            _source,
            0,
            _caller.Token);

    /// <summary>A pending result that is reused, so the callback itself allocates nothing.</summary>
    private sealed class PendingSource : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;

        public ValueTask<int> Start()
        {
            _core.Reset();
            return new ValueTask<int>(this, _core.Version);
        }

        public void Complete(int value) => _core.SetResult(value);

        public int GetResult(short token) => _core.GetResult(token);

        public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

        public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
            _core.OnCompleted(continuation, state, token, flags);
    }
}
