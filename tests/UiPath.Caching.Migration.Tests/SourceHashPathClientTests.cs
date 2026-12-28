namespace UiPath.Caching.Migration.Tests;

public sealed class SourceHashPathClientTests : RouterTestBase
{
    private readonly Dictionary<string, StoredHash> _store = [];

    [Fact]
    public async Task A_source_that_throws_is_unavailable_for_a_read_and_unknown_for_a_write_and_never_throws()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        source.Failure = new InvalidOperationException("down");
        IDictionary<string, Item?> fields = new Dictionary<string, Item?> { ["a"] = new Item("1") };

        (await client.ReadAsync("k", null, Ct)).Kind.Should().Be(ReadOutcome.Unavailable);
        (await client.SetAsync("k", fields, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await client.RemoveAsync("k", Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await client.RemoveFieldsAsync("k", ["a"], Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await client.FillAsync("k", fields, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
    }

    [Fact]
    public async Task A_conditional_write_to_a_source_that_throws_is_unknown_and_one_that_carries_metadata_is_refused()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        IDictionary<string, Item?> fields = new Dictionary<string, Item?> { ["a"] = new Item("1") };
        var withMetadata = new HashWriteOptions(HashCacheSetOption.HashReplace, null, new Dictionary<string, string?> { ["m"] = "x" });
        var refused = async () => await client.SetFieldsIfAsync("k", "T", new Item("1"), fields, withMetadata, Ct);
        await refused.Should().ThrowAsync<NotSupportedException>().WithMessage($"*{CacheName}*");

        source.Failure = new InvalidOperationException("down");

        (await client.SetFieldsIfAsync("k", "T", new Item("1"), fields, new HashWriteOptions(HashCacheSetOption.HashReplace, null), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
        (await client.RemoveIfAsync("k", "T", new Item("1"), Ct)).Outcome.Should().Be(WriteOutcome.Unknown);
    }

    [Fact]
    public async Task A_cancellation_of_the_callers_token_is_not_swallowed()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        source.Failure = new OperationCanceledException(cts.Token);

        var read = async () => await client.ReadAsync("k", null, cts.Token);
        var write = async () => await client.RemoveAsync("k", cts.Token);

        await read.Should().ThrowAsync<OperationCanceledException>();
        await write.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task An_empty_dictionary_is_absent_and_a_hash_is_found_with_only_the_fields_asked_for()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        _store["empty"] = new StoredHash();
        _store["full"] = new StoredHash { Fields = new Dictionary<string, Item?> { ["a"] = new Item("1"), ["b"] = new Item("2") } };

        (await client.ReadAsync("empty", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        (await client.ReadAsync("none", null, Ct)).Kind.Should().Be(ReadOutcome.Absent);
        var subset = await client.ReadAsync("full", ["b", "x"], Ct);
        subset.Kind.Should().Be(ReadOutcome.Found);
        subset.Fields!.Keys.Should().Equal("b");
        subset.Expiration.Should().BeNull("the source reports no expiry");
        (await client.ReadAsync("full", null, Ct)).Fields.Should().HaveCount(2);
        source.ReadOverride = ReadOutcome.Unreadable;
        (await client.ReadAsync("full", null, Ct)).Kind.Should().Be(ReadOutcome.Unreadable, "the other kinds of a source read map straight through");
    }

    [Fact]
    public async Task A_write_that_carries_metadata_is_refused_before_the_source_is_asked()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        var options = new HashWriteOptions(HashCacheSetOption.KeyReplace, null, new Dictionary<string, string?> { ["m"] = "x" });

        var set = async () => await client.SetAsync("k", new Dictionary<string, Item?> { ["a"] = new Item("1") }, options, Ct);
        var fill = async () => await client.FillAsync("k", new Dictionary<string, Item?> { ["a"] = new Item("1") }, options, null, Ct);

        await set.Should().ThrowAsync<NotSupportedException>().WithMessage($"*{CacheName}*");
        await fill.Should().ThrowAsync<NotSupportedException>();
        source.Writes.Should().Be(0);
    }

    [Fact]
    public async Task A_write_hands_the_source_its_mode_and_its_deadline_and_a_fill_is_a_whole_replace()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        var deadline = Clock.GetUtcNow().AddMinutes(3);
        IDictionary<string, Item?> fields = new Dictionary<string, Item?> { ["a"] = new Item("1") };

        await client.SetAsync("k", fields, new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);
        source.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.HashReplace, deadline));
        await client.SetAsync("k", fields, new HashWriteOptions(HashCacheSetOption.KeyReplace, null), Ct);
        source.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.KeyReplace, DateTimeOffset.MaxValue));
        await client.FillAsync("fill", fields, new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), new HashFillBox<Item>(), Ct);
        source.LastOptions.Should().Be(new HashWriteOptions(HashCacheSetOption.KeyReplace, deadline));
        await client.RemoveFieldsAsync("k", ["a"], Ct);
        source.LastRemovedFields.Should().Equal("a");
    }

    [Fact]
    public async Task A_conditional_write_hands_the_source_a_relative_life_as_one_counted_from_when_it_is_sent_and_a_deadline_as_it_is()
    {
        var source = Source();
        var client = new SourceHashPathClient<Item>(source, CacheName, Clock);
        IDictionary<string, Item?> fields = new Dictionary<string, Item?> { ["a"] = new Item("1") };
        var life = TimeSpan.FromSeconds(45);
        var deadline = Clock.GetUtcNow().AddMinutes(3);
        _store["k"] = new StoredHash { Fields = new Dictionary<string, Item?> { ["T"] = new Item("1") } };

        await client.SetFieldsIfAsync("k", "T", new Item("1"), fields, new HashWriteOptions(HashCacheSetOption.HashReplace, null) { Relative = life }, Ct);
        source.LastConditionalExpiry.Should().Be(CacheExpiry.At(Clock.GetUtcNow() + life), "a source adapter reads only the deadline of an expiry");
        source.LastConditionalExpiry!.Value.Relative.Should().BeNull();
        _store["k"].Expiration.Should().Be(Clock.GetUtcNow() + life, "an adapter that reads only the deadline gives the hash that life");
        await client.SetFieldsIfAsync("k", "T", new Item("1"), fields, new HashWriteOptions(HashCacheSetOption.HashReplace, deadline), Ct);
        source.LastConditionalExpiry.Should().Be(CacheExpiry.At(deadline));
    }

    [Fact]
    public async Task A_presence_check_is_not_answered_and_an_expiry_and_both_refreshes_are_refused()
    {
        var client = new SourceHashPathClient<Item>(Source(), CacheName, Clock);

        (await client.ContainsAsync("k", Ct)).Should().BeNull();
        client.SettleWithin.Should().BeNull();
        var refused = new Func<Task>[]
        {
            async () => await client.ExpireTimeAsync("k", Ct),
            async () => await client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(1)), Ct),
            async () => await client.RefreshAsync("k", CacheExpiry.After(TimeSpan.FromMinutes(1)), null, Ct),
        };
        foreach (var call in refused)
        {
            await call.Should().ThrowAsync<NotSupportedException>().WithMessage($"*{CacheName}*");
        }
    }

    [Theory]
    [InlineData("source")]
    [InlineData("bypass")]
    [InlineData("fallback")]
    public async Task A_hash_written_to_the_source_while_the_generator_runs_stays_and_is_returned(string way)
    {
        await using var node = Node(way);

        var result = await node.Surface.GetOrAddAsync("k", _ => WriteNewerThenMake("k"), Ct);

        result.Keys.Should().Equal("newer");
        _store["k"].Fields.Keys.Should().Equal("newer");
        node.Source.Creates.Should().Be(1);
        node.Source.Reads.Should().Be(2, "the miss and the read of the winner");
        node.Source.Writes.Should().Be(0);
        node.Library.Writes.Should().Be(0, "a lost fill goes to no other client");
        node.Library.Fills.Should().Be(0);
    }

    [Fact]
    public async Task A_miss_on_the_source_is_one_read_and_one_create()
    {
        await using var node = Node("source");

        (await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Hash("made")), Ct)).Keys.Should().Equal("made");

        node.Source.Reads.Should().Be(1);
        node.Source.Creates.Should().Be(1);
        node.Source.Writes.Should().Be(0, "nothing is replaced");
        node.Source.LastOptions!.Value.Deadline.Should().Be(DateTimeOffset.MaxValue, "a hash with no expiry stays without one");
    }

    [Fact]
    public async Task A_create_the_source_did_not_send_falls_back_to_the_library()
    {
        await using var node = Node("source");
        node.Source.CreateOverride = AddOutcome.NotSent;

        (await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Hash("made")), Ct)).Keys.Should().Equal("made");

        node.Library.Fills.Should().Be(1);
    }

    [Fact]
    public async Task An_empty_row_on_the_source_is_replaced_so_the_generator_does_not_run_on_every_call()
    {
        await using var node = Node("source");
        _store["k"] = new StoredHash();
        var runs = 0;
        Task<IDictionary<string, Item?>> Generate(CancellationToken token)
        {
            runs++;
            return Task.FromResult<IDictionary<string, Item?>>(Hash("made"));
        }

        await node.Surface.GetOrAddAsync("k", Generate, Ct);
        (await node.Surface.GetOrAddAsync("k", Generate, Ct)).Keys.Should().Equal("made");

        runs.Should().Be(1);
        _store["k"].Fields.Keys.Should().Equal("made");
    }

    [Fact]
    public async Task A_fill_the_library_refused_keeps_the_newer_hash_the_source_holds()
    {
        await using var node = Node("library");
        node.Library.RefusesFill = true;
        node.Library.ReadOverride = ReadOutcome.Absent;

        var result = await node.Surface.GetOrAddAsync("k", _ => WriteNewerThenMake("k"), Ct);

        result.Keys.Should().Equal("newer");
        _store["k"].Fields.Keys.Should().Equal("newer");
        node.Library.Fills.Should().Be(1);
        node.Source.Creates.Should().Be(1);
    }

    [Fact]
    public async Task A_deadline_that_has_passed_is_not_sent()
    {
        await using var node = Node("source");

        await node.Surface.GetOrAddAsync("k", _ => MakeLate(), Clock.GetUtcNow().AddMinutes(1), Ct);

        node.Source.Creates.Should().Be(0);
        node.Source.Writes.Should().Be(0);
    }

    [Theory]
    [InlineData(AddOutcome.Added, WriteOutcome.Committed)]
    [InlineData(AddOutcome.NotSent, WriteOutcome.NotSent)]
    [InlineData(AddOutcome.Unknown, WriteOutcome.Unknown)]
    public async Task A_fill_answers_as_its_create_did(AddOutcome created, WriteOutcome expected)
    {
        var source = Source();
        var settle = TimeSpan.FromSeconds(7);
        source.CreateOverride = new AddResult(created, created == AddOutcome.Unknown ? settle : null);

        var result = await Fill(source, new HashFillBox<Item>());

        result.Outcome.Should().Be(expected);
        result.SettleWithin.Should().Be(created == AddOutcome.Unknown ? settle : null);
        source.Writes.Should().Be(0);
        source.Reads.Should().Be(0);
    }

    [Fact]
    public async Task A_fill_that_lost_to_an_unreadable_hash_replaces_it()
    {
        var source = Source();
        _store["k"] = new StoredHash { Fields = Hash("old") };
        source.ReadOverride = ReadOutcome.Unreadable;
        var box = new HashFillBox<Item>();

        (await Fill(source, box)).Outcome.Should().Be(WriteOutcome.Committed);

        _store["k"].Fields.Keys.Should().Equal("made");
        box.Lost.Should().BeFalse();
    }

    [Theory]
    [InlineData(ReadOutcome.Absent)]
    [InlineData(ReadOutcome.Unavailable)]
    public async Task A_fill_that_lost_to_a_hash_it_cannot_read_back_stores_nothing_and_has_no_winner(ReadOutcome read)
    {
        var source = Source();
        source.CreateOverride = AddOutcome.Exists;
        source.ReadOverride = read;
        var box = new HashFillBox<Item>();

        (await Fill(source, box)).Outcome.Should().Be(WriteOutcome.NotSent);

        box.Lost.Should().BeTrue();
        box.Stored.Should().BeNull();
        source.Writes.Should().Be(0);
        source.Reads.Should().Be(1);
    }

    [Fact]
    public async Task A_create_that_throws_is_unknown_and_a_cancelled_one_throws()
    {
        var source = Source();
        source.CreateFailure = new TimeoutException("Create timed out.");
        (await Fill(source, null)).Outcome.Should().Be(WriteOutcome.Unknown);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        source.CreateFailure = new OperationCanceledException(cts.Token);
        var cancelled = async () => await new SourceHashPathClient<Item>(source, CacheName, Clock).FillAsync("k", Hash("made"), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), null, cts.Token);

        await cancelled.Should().ThrowAsync<OperationCanceledException>();
        source.Writes.Should().Be(0);
    }

    // The source may also answer the read of a cancelled call, here with a row that is replaced for any other call.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_call_cancelled_while_it_reads_the_winner_ends_cancelled_with_no_write(bool throws)
    {
        await using var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Task<IDictionary<string, Item?>> Make(CancellationToken token)
        {
            node.Source.ReadOverride = throws ? null : ReadOutcome.Unreadable;
            node.Source.AfterRead = async () =>
            {
                await cts.CancelAsync();
                if (throws)
                {
                    cts.Token.ThrowIfCancellationRequested();
                }
            };
            return WriteNewerThenMake("k");
        }

        var call = async () => await node.Surface.GetOrAddAsync("k", Make, cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeys().Should().BeEmpty("the create wrote nothing");
        _store["k"].Fields.Keys.Should().Equal("newer");
    }

    [Fact]
    public async Task A_caller_that_shares_the_load_of_a_cancelled_one_gets_the_winner()
    {
        await using var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task<IDictionary<string, Item?>> Make(CancellationToken token)
        {
            entered.SetResult();
            await gate.Task;
            node.Source.AfterRead = async () =>
            {
                node.Source.AfterRead = null;
                await cts.CancelAsync();
                cts.Token.ThrowIfCancellationRequested();
            };
            return await WriteNewerThenMake("k");
        }

        var leader = node.Surface.GetOrAddAsync("k", Make, cts.Token).AsTask();
        await entered.Task;
        var follower = node.Surface.GetOrAddAsync("k", Make, Ct).AsTask();
        gate.SetResult();

        await leader.Invoking(task => task).Should().ThrowAsync<OperationCanceledException>();
        (await follower).Keys.Should().Equal("newer");
    }

    [Fact]
    public async Task A_call_cancelled_during_the_create_leaves_the_key_pending()
    {
        await using var node = Node("source");
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        node.Source.BeforeWrite = async () =>
        {
            await cts.CancelAsync();
            cts.Token.ThrowIfCancellationRequested();
        };

        var call = async () => await node.Surface.GetOrAddAsync("k", _ => Task.FromResult<IDictionary<string, Item?>>(Hash("made")), cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeys().Should().ContainSingle();
    }

    private static Dictionary<string, Item?> Hash(string field) => new() { [field] = new Item(field) };

    private Task<IDictionary<string, Item?>> MakeLate()
    {
        Clock.Advance(TimeSpan.FromMinutes(2));
        return Task.FromResult<IDictionary<string, Item?>>(Hash("made"));
    }

    private Task<IDictionary<string, Item?>> WriteNewerThenMake(string key)
    {
        _store[key] = new StoredHash { Fields = Hash("newer") };
        return Task.FromResult<IDictionary<string, Item?>>(Hash("made"));
    }

    private ValueTask<WriteResult> Fill(FakeHashBackend source, HashFillBox<Item>? box) =>
        new SourceHashPathClient<Item>(source, CacheName, Clock).FillAsync("k", Hash("made"), new HashWriteOptions(HashCacheSetOption.KeyReplace, null), box, Ct);

    private HashTestNode Node(string way)
    {
        var node = HashTestNode.Create(Clock, CacheName, useLibrary: _ => way is "fallback" or "library", bypass: way == "bypass" ? TestFlag.On : null, store: _store);
        if (way == "fallback")
        {
            node.Library.ReadOverride = ReadOutcome.Unavailable;
        }

        return node;
    }

    private FakeHashBackend Source() => new(_store, Clock);
}
