using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

// The flag the set client reads to skip the other instance's check: false until a sample shows both control records in one state, and false again when it fails or goes stale.
public sealed class InstanceControlWatchTests
{
    private const string Id = "move-1";

    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(30);

    private readonly ManualTimeProvider _time = new(DateTimeOffset.UnixEpoch);
    private readonly Reader _reader = new();
    private readonly InstanceControlWatch _watch;

    public InstanceControlWatchTests() => _watch = new InstanceControlWatch("g", _reader, _time, Interval);

    [Fact]
    public void It_does_not_agree_before_the_first_sample() => _watch.Agrees(Id).Should().BeFalse();

    [Fact]
    public async Task Two_equal_durable_records_agree_for_their_move_only()
    {
        _reader.Source = Record();
        _reader.Destination = Record();

        await _watch.SampleAsync(TestContext.Current.CancellationToken);

        _watch.Agrees(Id).Should().BeTrue();
        _watch.Agrees("another").Should().BeFalse();
    }

    [Theory]
    [InlineData("id")]
    [InlineData("state")]
    [InlineData("np")]
    [InlineData("direction")]
    [InlineData("conflicting")]
    [InlineData("durable")]
    [InlineData("missing")]
    public async Task Records_that_differ_or_are_missing_do_not_agree(string difference)
    {
        _reader.Source = Record();
        _reader.Destination = difference switch
        {
            "id" => Record("another"),
            "state" => Record(state: KeyMoveStates.Switching),
            "np" => Record(nPop: 1),
            "direction" => Record() with { Direction = MoverPasses.Reverse },
            "conflicting" => Record() with { Conflicting = true },
            "durable" => Record(durable: false),
            _ => null,
        };

        await _watch.SampleAsync(TestContext.Current.CancellationToken);

        _watch.Agrees(Id).Should().BeFalse();
    }

    [Fact]
    public async Task A_failed_sample_clears_the_flag()
    {
        _reader.Source = Record();
        _reader.Destination = Record();
        await _watch.SampleAsync(TestContext.Current.CancellationToken);
        _reader.Fails = true;

        await _watch.SampleAsync(TestContext.Current.CancellationToken);

        _watch.Agrees(Id).Should().BeFalse();
    }

    [Fact]
    public async Task A_sample_counts_for_three_intervals_and_no_longer()
    {
        _reader.Source = Record();
        _reader.Destination = Record();
        await _watch.SampleAsync(TestContext.Current.CancellationToken);

        _time.Advance((Interval * 3) - TimeSpan.FromTicks(1));
        _watch.Agrees(Id).Should().BeTrue();

        _time.Advance(TimeSpan.FromTicks(1));
        _watch.Agrees(Id).Should().BeFalse();
    }

    [Fact]
    public async Task The_loop_samples_again_after_each_interval()
    {
        _reader.Source = Record();
        _reader.Destination = Record();
        using var stop = new CancellationTokenSource();
        var loop = _watch.RunAsync(stop.Token);
        await _time.WaitForTimersAsync(1);
        _reader.Destination = Record("another");

        _time.Advance(Interval);
        await _time.WaitForTimersAsync(2);

        _watch.Agrees(Id).Should().BeFalse();
        await stop.CancelAsync();
        await FluentActions.Awaiting(() => loop).Should().ThrowAsync<OperationCanceledException>();
    }

    private static ControlSample Record(string id = Id, string state = KeyMoveStates.Preparing, int nPop = 0, bool durable = true) =>
        new(1, id, state, MoverPasses.Forward, durable, NPop: nPop);

    private sealed class Reader : IInstanceStateReader
    {
        public ControlSample? Source { get; set; }

        public ControlSample? Destination { get; set; }

        public bool Fails { get; set; }

        public Task<StateRecord?> ReadAsync(string group, CancellationToken cancellationToken) => Task.FromResult<StateRecord?>(null);

        public Task<ControlSample?> ProbeAsync(string group, CancellationToken cancellationToken) => Task.FromResult(Destination);

        public Task<ControlSample?> SampleAsync(string group, CancellationToken cancellationToken) => Task.FromResult(Destination);

        public Task<ControlSample?> ProbeSourceAsync(string group, CancellationToken cancellationToken) =>
            Fails ? Task.FromException<ControlSample?>(new TimeoutException("down")) : Task.FromResult(Source);

        public Task<ControlSample?> SampleDestinationAsync(string group, CancellationToken cancellationToken) => Task.FromResult(Destination);

        public Task<FormatMoveCheck> CheckFormatMoveAsync(string group, string id, CancellationToken cancellationToken) => Task.FromResult(FormatMoveCheck.Other);

        public IReadOnlyList<string> EnrollmentRecordNames(string group) => [];

        public Task<bool> EnrollmentOwnedAsync(string group, StateRecord state, CancellationToken cancellationToken) => Task.FromResult(true);
    }
}
