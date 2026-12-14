using UiPath.Caching.Telemetry;

namespace UiPath.Caching.Tests.Telemetry;

public class ObservableTelemetryTests
{
    private const string Stack = "s";

    [Fact]
    public void A_stack_over_an_observable_provider_registers_with_the_stack_tag()
    {
        var inner = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var observableInner = (IObservableTelemetryProvider)inner;
        var gaugeHandle = Substitute.For<IDisposable>();
        var counterHandle = Substitute.For<IDisposable>();
        var captured = new List<string>();
        observableInner.RegisterObservableGauge(Arg.Any<string>(), Arg.Any<Func<double?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(call =>
            {
                captured.Add($"{call.ArgAt<string>(0)}: {Snapshot(call.ArgAt<TelemetryTags<string>>(2))}");
                return gaugeHandle;
            });
        observableInner.RegisterObservableCounter(Arg.Any<string>(), Arg.Any<Func<long?>>(), Arg.Any<TelemetryTags<string>>())
            .Returns(call =>
            {
                captured.Add($"{call.ArgAt<string>(0)}: {Snapshot(call.ArgAt<TelemetryTags<string>>(2))}");
                return counterHandle;
            });
        var sut = new ObservableStackTelemetryProvider(inner, Stack);

        var gauge = sut.RegisterObservableGauge("gauge", () => 1d, [new("k", "v")]);
        var counter = sut.RegisterObservableCounter("counter", () => 1L);

        gauge.Should().BeSameAs(gaugeHandle);
        counter.Should().BeSameAs(counterHandle);
        captured.Should().Equal($"gauge: k=v,{StackTelemetryProvider.StackProperty}={Stack}", $"counter: {StackTelemetryProvider.StackProperty}={Stack}");
    }

    [Fact]
    public void A_stack_over_a_push_only_provider_is_not_observable()
    {
        var inner = Substitute.For<ICachingTelemetryProvider>();

        ObservableTelemetry.TryGet(new StackTelemetryProvider(inner, Stack), out var observable).Should().BeFalse();
        observable.Should().BeNull();
    }

    [Fact]
    public void A_stack_over_an_observable_provider_is_observable()
    {
        var inner = Substitute.For<ICachingTelemetryProvider, IObservableTelemetryProvider>();
        var stack = new ObservableStackTelemetryProvider(inner, Stack);

        ObservableTelemetry.TryGet(stack, out var observable).Should().BeTrue();
        observable.Should().BeSameAs(stack);
    }

    [Fact]
    public void A_push_only_provider_still_receives_metrics_through_the_stack()
    {
        var inner = Substitute.For<ICachingTelemetryProvider>();
        var stack = new StackTelemetryProvider(inner, Stack);

        ObservableTelemetry.TryGet(stack, out _).Should().BeFalse();
        stack.TrackMetric("metric", 1d);

        inner.Received(1).TrackMetric("metric", 1d, (TelemetryTags<string>)[new(StackTelemetryProvider.StackProperty, Stack)]);
    }

    private static string Snapshot(TelemetryTags<string> tags)
    {
        var parts = new string[tags.Count];
        for (var i = 0; i < tags.Count; i++)
        {
            parts[i] = $"{tags[i].Key}={tags[i].Value}";
        }

        return string.Join(',', parts);
    }
}
