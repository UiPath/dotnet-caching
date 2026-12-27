using Microsoft.Extensions.Logging.Abstractions;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Policies;

/// <summary>Many calls at once on real timers, so timeouts, cancellations and late completions race; every result has to belong to its own call.</summary>
public class DefaultResiliencePipelineStressTests
{
    private const int Workers = 32;
    private const int CallsPerWorker = 500;

    [Theory]
    [InlineData(ResiliencePipelineNames.Read)]
    [InlineData(ResiliencePipelineNames.Write)]
    public async Task Every_result_belongs_to_its_own_call(string name)
    {
        var options = new ResilienceOptions { RequestTimeout = TimeSpan.FromMilliseconds(4), RetryCount = 1, ExceptionsAllowedBeforeBreaking = int.MaxValue };
        var sut = new DefaultResiliencePipelineProvider(options, RealClock.Instance, NullLoggerFactory.Instance, NullTelemetryProvider.Instance, null).Get(name);
        var totals = new Totals();

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(worker => Task.Run(() => WorkAsync(sut, worker, totals), TestContext.Current.CancellationToken)))
            .WaitAsync(TimeSpan.FromMinutes(1), RealClock.Instance, TestContext.Current.CancellationToken);

        totals.Wrong.Should().BeEmpty();
        totals.Values.Should().BePositive();
        totals.Faults.Should().BePositive();
        totals.Canceled.Should().BePositive();
        if (name == ResiliencePipelineNames.Read)
        {
            totals.TimedOut.Should().BePositive();
        }
    }

    private static async Task WorkAsync(IResiliencePipeline sut, int worker, Totals totals)
    {
        // Seeded per worker; the interleaving stays the machine's.
        var random = new Random(worker);
        for (var i = 0; i < CallsPerWorker; i++)
        {
            var id = (worker * CallsPerWorker) + i + 1;
            var ending = random.Next(0, 10);
            var completeAfter = random.Next(0, 9);
            using var caller = new CancellationTokenSource();
            if (random.Next(0, 5) == 0)
            {
                // Before the call starts when it draws 0, so each pipeline has calls it must end as canceled: a write whose attempt fails after its caller canceled ends with that failure.
                var after = random.Next(0, 6);
                if (after == 0)
                {
                    await caller.CancelAsync();
                }
                else
                {
                    caller.CancelAfter(after);
                }
            }

            try
            {
                var result = await sut.ExecuteAsync(static (state, _) => state.RunAsync(), new Call(id, ending, completeAfter), -id, caller.Token);
                if (result != id)
                {
                    totals.Wrong.Enqueue($"call {id} got {result}");
                }

                Interlocked.Increment(ref totals.Values);
            }
            catch (CallFailedException ex)
            {
                if (ex.Id != id)
                {
                    totals.Wrong.Enqueue($"call {id} got the failure of {ex.Id}");
                }

                Interlocked.Increment(ref totals.Faults);
            }
            catch (OperationCanceledException ex)
            {
                if (ex.CancellationToken != caller.Token)
                {
                    totals.Wrong.Enqueue($"call {id} was canceled by another token");
                }

                Interlocked.Increment(ref totals.Canceled);
            }
            catch (TimeoutException)
            {
                Interlocked.Increment(ref totals.TimedOut);
            }
        }
    }

    private sealed record Call(int Id, int Ending, int CompleteAfterMs)
    {
        public ValueTask<int> RunAsync()
        {
            if (Ending == 0)
            {
                return new ValueTask<int>(Id);
            }

            // Pending and deaf to the token: it ends by its own timer, before, at or after the timeout.
            var pending = new Pending(this);
            pending.Start();
            return new ValueTask<int>(pending.Task);
        }
    }

    private sealed class Pending(Call call)
    {
        // Rooted until its timer fires: the collector drops a timer nothing refers to, and a write would then wait for ever.
        private static readonly System.Collections.Concurrent.ConcurrentDictionary<Pending, Timer> Running = new();

        private readonly TaskCompletionSource<int> _end = new(call.Ending % 2 == 0 ? TaskCreationOptions.RunContinuationsAsynchronously : TaskCreationOptions.None);

        public Task<int> Task => _end.Task;

        public void Start()
        {
            var timer = new Timer(static state => ((Pending)state!).End(), this, Timeout.Infinite, Timeout.Infinite);
            Running[this] = timer;
            timer.Change(call.CompleteAfterMs, Timeout.Infinite);
        }

        private void End()
        {
            if (Running.TryRemove(this, out var timer))
            {
                timer.Dispose();
            }

            if (call.Ending <= 2)
            {
                _end.TrySetException(new CallFailedException(call.Id));
            }
            else
            {
                _end.TrySetResult(call.Id);
            }
        }
    }

    // Never reached the client, so a write is retried too.
    private sealed class CallFailedException(int id) : ObjectDisposedException("client")
    {
        public int Id => id;
    }

    private sealed class Totals
    {
        public int Values;
        public int Faults;
        public int Canceled;
        public int TimedOut;

        public System.Collections.Concurrent.ConcurrentQueue<string> Wrong { get; } = new();
    }
}
