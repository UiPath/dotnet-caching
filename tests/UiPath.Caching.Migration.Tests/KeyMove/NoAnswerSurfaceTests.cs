using UiPath.Caching.Migration.Tests.Support.SurfaceRules;

namespace UiPath.Caching.Migration.Tests.KeyMove;

// While a group's keys move the caller has no other client. Every member of the cache surface then answers as the rule table says, whatever the client did: no exception reaches the caller.
public sealed class NoAnswerSurfaceTests : RouterTestBase
{
    private const string Key = "k";

    public static TheoryData<ClientFault, string> CacheRows() => Rows(CacheMemberCalls.Table.Keys);

    public static TheoryData<ClientFault, string> HashRows() => Rows(HashMemberCalls.Table.Keys);

    public static TheoryData<string> CacheMembers() => [.. CacheMemberCalls.Table.Keys];

    public static TheoryData<string> HashMembers() => [.. HashMemberCalls.Table.Keys];

    [Fact]
    public void Every_member_with_a_rule_has_a_call_and_a_result_for_a_call_that_got_no_answer()
    {
        CacheMemberCalls.Table.Keys.Should().BeEquivalentTo(CacheMemberRules.Table.Keys);
        HashMemberCalls.Table.Keys.Should().BeEquivalentTo(HashMemberRules.Table.Keys);
        CacheMemberRules.Table.Keys.Select(CacheMemberRules.NoAnswer).Should().OnlyContain(r => r.Length > 0);
        HashMemberRules.Table.Keys.Select(HashMemberRules.NoAnswer).Should().OnlyContain(r => r.Length > 0);
        HashMemberRules.Table.Keys.Where(m => HashMemberRules.NoAnswer(m) == SurfaceResults.Refused).Should().ContainSingle("only the metadata-only write is refused, on every path");
    }

    [Theory]
    [MemberData(nameof(CacheRows))]
    public async Task A_cache_member_answers_as_its_rule_says_when_the_client_of_a_moving_group_fails(ClientFault fault, string member)
    {
        var client = new FaultingPathClient(fault);
        var node = NewNode(library: client, localCap: TimeSpan.Zero);
        using var meters = new MeterCollector(node.CacheName);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());

        var answer = await CacheMemberCalls.Table[member](node.Cache, probe, Ct);

        answer.Should().Be(CacheMemberRules.NoAnswer(member));
        probe.GeneratorRuns.Should().Be(CacheMemberCalls.RunsGenerator(member) ? 1 : 0);
        (node.SourceBackend.Reads, node.SourceBackend.Writes, node.SourceBackend.Removes).Should().Be((0, 0, 0), "a moving group never reaches the other client");
        Store.Should().BeEmpty();
        if (CacheMemberCalls.RunsGenerator(member) && fault.ReadsNothing())
        {
            client.Writes.Should().Be(0, "a value made after a read with no answer is not stored");
        }

        if (CacheMemberRules.NoAnswer(member) != SurfaceResults.Name)
        {
            (client.Reads + client.Writes).Should().BeGreaterThan(0);
            meters.Count(RouterTelemetry.RouterClientFault).Should().Be(fault.Undeclared() ? client.Reads + client.Writes : 0);
        }
    }

    [Theory]
    [MemberData(nameof(HashRows))]
    public async Task A_hash_member_answers_as_its_rule_says_when_the_client_of_a_moving_group_fails(ClientFault fault, string member)
    {
        var client = new FaultingHashClient(fault);
        var node = Own(HashTestNode.Create(Clock, CacheName, library: client));
        using var meters = new MeterCollector(node.CacheName);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());

        var answer = await HashMemberCalls.Table[member](node.Surface, probe, Ct);

        answer.Should().Be(HashMemberRules.NoAnswer(member));
        probe.GeneratorRuns.Should().Be(HashMemberCalls.RunsGenerator(member) ? 1 : 0);
        (node.Source.Reads, node.Source.Writes, node.Source.Removes).Should().Be((0, 0, 0), "a moving group never reaches the other client");
        if (HashMemberCalls.RunsGenerator(member) && fault.ReadsNothing())
        {
            client.Writes.Should().Be(0, "a hash made after a read with no answer is not stored");
        }

        if (HashMemberRules.NoAnswer(member) is not (SurfaceResults.Name or SurfaceResults.Refused))
        {
            (client.Reads + client.Writes).Should().BeGreaterThan(0);
            meters.Count(RouterTelemetry.RouterClientFault).Should().Be(fault.Undeclared() ? client.Reads + client.Writes : 0);
        }
    }

    [Theory]
    [MemberData(nameof(CacheMembers))]
    public async Task A_cache_member_called_after_the_router_stopped_answers_as_its_rule_says_and_reaches_no_client(string member)
    {
        var node = NewNode(localCap: TimeSpan.Zero);
        await node.StopAsync();
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());

        var answer = await CacheMemberCalls.Table[member](node.Cache, probe, Ct);

        answer.Should().Be(CacheMemberRules.NoAnswer(member));
        probe.GeneratorRuns.Should().Be(CacheMemberCalls.RunsGenerator(member) ? 1 : 0);
        (node.LibraryBackend.Reads, node.LibraryBackend.Writes, node.LibraryBackend.Removes).Should().Be((0, 0, 0));
        (node.SourceBackend.Reads, node.SourceBackend.Writes, node.SourceBackend.Removes).Should().Be((0, 0, 0));
    }

    [Theory]
    [MemberData(nameof(HashMembers))]
    public async Task A_hash_member_called_after_the_router_stopped_answers_as_its_rule_says_and_reaches_no_client(string member)
    {
        var node = Own(HashTestNode.Create(Clock, CacheName));
        await node.StopAsync();
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());

        var answer = await HashMemberCalls.Table[member](node.Surface, probe, Ct);

        answer.Should().Be(HashMemberRules.NoAnswer(member));
        probe.GeneratorRuns.Should().Be(HashMemberCalls.RunsGenerator(member) ? 1 : 0);
        (node.Library.Reads, node.Library.Writes, node.Library.Removes).Should().Be((0, 0, 0));
        (node.Source.Reads, node.Source.Writes, node.Source.Removes).Should().Be((0, 0, 0));
    }

    [Theory]
    [InlineData(ClientFault.NoAnswer, RouterTelemetry.RouterUnavailable)]
    [InlineData(ClientFault.ClosedWrites, RouterTelemetry.RouterFillDropped)]
    [InlineData(ClientFault.Throws, RouterTelemetry.RouterClientFault)]
    public async Task A_read_through_that_could_not_use_the_store_is_counted_by_its_cause(ClientFault fault, string counter)
    {
        var node = NewNode(library: new FaultingPathClient(fault), localCap: TimeSpan.Zero);
        using var meters = new MeterCollector(node.CacheName);
        var probe = new SurfaceProbe(Key, Clock.GetUtcNow());
        ICache<Item> cache = node.Cache;

        (await cache.GetOrAddAsync(probe.Key, probe.Make, Ct)).Should().Be(new Item(SurfaceProbe.MadeName));

        meters.Count(counter).Should().Be(1);
        meters.Count(RouterTelemetry.RouterFactoryRuns).Should().Be(1);
    }

    [Fact]
    public async Task The_callers_own_cancellation_and_the_error_of_its_generator_still_reach_the_caller()
    {
        var node = NewNode(library: new FaultingPathClient(ClientFault.Cancels), localCap: TimeSpan.Zero);
        ICache<Item> cache = node.Cache;
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();

        var cancelledCall = async () => await cache.GetAsync(new CacheKey(Key), cancelled.Token);
        var failingGenerator = async () => await cache.GetOrAddAsync(new CacheKey(Key), _ => throw new FormatException("origin"), Ct);

        await cancelledCall.Should().ThrowAsync<OperationCanceledException>();
        await failingGenerator.Should().ThrowAsync<FormatException>();
    }

    private static TheoryData<ClientFault, string> Rows(IEnumerable<string> members)
    {
        var rows = new TheoryData<ClientFault, string>();
        foreach (var fault in Enum.GetValues<ClientFault>())
        {
            foreach (var member in members)
            {
                rows.Add(fault, member);
            }
        }

        return rows;
    }
}
