using UiPath.Caching.Policies;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Policies;

/// <summary>One circuit breaker under many callers on the real clock, with the default minimum of calls.</summary>
public class CircuitBreakerConcurrencyTests
{
    private const int Workers = 8;
    private const int OpenPeriods = 50;

    [Fact]
    public async Task Probes_never_overlap_and_every_refused_call_is_reported_once()
    {
        var sut = new CircuitBreaker(new ResilienceOptions().ExceptionsAllowedBeforeBreaking, TimeSpan.FromMilliseconds(1), RealClock.Instance);
        var failure = new InvalidOperationException();
        var running = 0;
        var overlaps = 0;
        var opened = 0;
        var closed = 0;
        var refused = 0L;
        var reported = 0L;

        await Task.WhenAll(Enumerable.Range(0, Workers).Select(worker => Task.Run(() => Work(worker), TestContext.Current.CancellationToken)))
            .WaitAsync(TimeSpan.FromMinutes(1), RealClock.Instance, TestContext.Current.CancellationToken);

        overlaps.Should().Be(0);
        closed.Should().BePositive();
        opened.Should().BeGreaterThanOrEqualTo(OpenPeriods);

        // Closes the circuit if a worker left it open, which also ends the count of its last period.
        while (sut.Enter() is var last && last != CircuitBreaker.Admission.Admitted)
        {
            if (last == CircuitBreaker.Admission.Probe)
            {
                sut.Succeeded(probe: true).Should().BeTrue();
            }
            else
            {
                Count(last);
                await Task.Yield();
            }
        }

        reported += sut.TakeUnreported();
        reported.Should().Be(refused).And.BePositive();

        void Work(int seed)
        {
            // Seeded per worker; the interleaving stays the machine's.
            var random = new Random(seed);
            while (Volatile.Read(ref opened) < OpenPeriods)
            {
                var admission = sut.Enter();
                if (admission is CircuitBreaker.Admission.Refused or CircuitBreaker.Admission.FirstRefused)
                {
                    Count(admission);
                    Thread.Yield();
                    continue;
                }

                var probe = admission == CircuitBreaker.Admission.Probe;
                if (probe && Interlocked.Increment(ref running) > 1)
                {
                    Interlocked.Increment(ref overlaps);
                }

                Thread.Yield();
                if (probe)
                {
                    Interlocked.Decrement(ref running);
                }

                var fails = random.Next(3) == 0;
                if (fails ? sut.Failed(failure, probe) : sut.Succeeded(probe))
                {
                    Interlocked.Add(ref reported, sut.TakeUnreported());
                    Interlocked.Increment(ref fails ? ref opened : ref closed);
                }
            }
        }

        void Count(CircuitBreaker.Admission admission)
        {
            Interlocked.Increment(ref refused);
            if (admission == CircuitBreaker.Admission.FirstRefused)
            {
                Interlocked.Increment(ref reported);
            }
        }
    }
}
