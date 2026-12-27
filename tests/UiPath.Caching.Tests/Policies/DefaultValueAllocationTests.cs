using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using UiPath.Caching.Policies;
using UiPath.Caching.Telemetry;
using UiPath.Caching.Tests.Fakes;

namespace UiPath.Caching.Tests.Policies;

/// <summary>The circuit of a call is found by its default value, so a default whose type compares through <see cref="object"/> boxes on every call. One case for each type the caches hand to a pipeline.</summary>
public class DefaultValueAllocationTests
{
#pragma warning disable CA1034 // A theory's data type has to be as visible as the test.
    public interface IDefault
    {
        long LowestBytes(object pipeline);
    }
#pragma warning restore CA1034

    public static TheoryData<IDefault> Defaults() =>
    [
        new Default<bool>(false),
        new Default<bool?>(null),
        new Default<int>(0),
        new Default<int?>(null),
        new Default<long>(0),
        new Default<long>(-1),
        new Default<long?>(null),
        new Default<long[]?>(null),
        new Default<TimeSpan?>(null),
        new Default<DateTimeOffset?>(null),
        new Default<RedisValue>(RedisValue.Null),
        new Default<RedisValue?>(null),
        new Default<RedisValue[]>([]),
        new Default<HashEntry[]>([]),
        new Default<HashEntry[]?>(null),
        new Default<RemovalOutcome>(RemovalOutcome.Unanswered),
        new Default<(RedisValue, KeyLife)>((RedisValue.Null, KeyLife.Unknown)),
        new Default<(RedisValue[], KeyLife[])?>(null),
        new Default<(RedisValue Id, bool Rung)>((RedisValue.Null, false)),
        new Default<(bool, long)>((false, 0)),
        new Default<(bool, RedisValue)>((false, RedisValue.Null)),
        new Default<(bool, RedisValue[]?)>((false, null)),
    ];

    [Theory]
    [MemberData(nameof(Defaults), DisableDiscoveryEnumeration = true)]
    public void A_warm_call_allocates_nothing(IDefault value)
    {
#if DEBUG
        Assert.Skip("Allocation pins are measured in Release.");
#endif
        ArgumentNullException.ThrowIfNull(value);
        foreach (var name in new[] { ResiliencePipelineNames.Read, ResiliencePipelineNames.Write })
        {
            var pipeline = new DefaultResiliencePipelineProvider(new ResilienceOptions(), RealClock.Instance, NullLoggerFactory.Instance, NullTelemetryProvider.Instance, null).Get(name);

            value.LowestBytes(pipeline).Should().Be(0, $"{value} through the {name} pipeline");
        }
    }

    [Fact]
    public void Every_struct_a_default_can_hold_compares_without_boxing()
    {
        // Private to the caches, so not a case above.
        var fill = typeof(RedisCache).GetNestedType("FillRaw", System.Reflection.BindingFlags.NonPublic)!;

        foreach (var type in new[] { fill, typeof(KeyLife) })
        {
            type.Should().BeAssignableTo(typeof(IEquatable<>).MakeGenericType(type));
        }
    }

    [Fact]
    public void Two_lives_are_equal_only_when_every_part_is()
    {
        KeyLife[] lives =
        [
            KeyLife.Unknown, KeyLife.Judged, KeyLife.Embedded, KeyLife.Client, KeyLife.Carried, KeyLife.Late(null), KeyLife.Late(DateTimeOffset.UnixEpoch), KeyLife.Late(DateTimeOffset.UnixEpoch.AddTicks(1)),
            KeyLife.Of(null, 1), KeyLife.Of(TimeSpan.Zero, 1), KeyLife.Of(TimeSpan.Zero, 2),
        ];

        lives.Should().OnlyHaveUniqueItems();
        KeyLife.Of(TimeSpan.FromSeconds(1), 5).Should().Be(KeyLife.Of(TimeSpan.FromSeconds(1), 5));
        KeyLife.Of(TimeSpan.FromSeconds(1), 5).GetHashCode().Should().Be(KeyLife.Of(TimeSpan.FromSeconds(1), 5).GetHashCode());
    }

    private sealed class Default<TResult>(TResult value) : IDefault
    {
        public long LowestBytes(object pipeline)
        {
            var sut = (IResiliencePipeline)pipeline;
            var lowest = long.MaxValue;
            for (var i = 0; i < 200; i++)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
#pragma warning disable CA2012 // the call has completed, and an await would add the test's own allocations
                sut.ExecuteAsync(static (result, _) => new ValueTask<TResult>(result), value, value, CancellationToken.None).GetAwaiter().GetResult();
#pragma warning restore CA2012
                lowest = Math.Min(lowest, GC.GetAllocatedBytesForCurrentThread() - before);
            }

            return lowest;
        }

        public override string ToString() => typeof(TResult).ToString();
    }
}
