using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests;

public sealed class PathTests : RouterTestBase
{
    [Fact]
    public async Task The_call_reads_the_cached_setting_and_the_whole_call_stays_on_that_path()
    {
        var library = true;
        var reads = 0;
        var node = NewNode(useLibrary: _ =>
        {
            reads++;
            return library;
        });
        var polled = reads;

        Task<Item?> Make(CancellationToken token)
        {
            library = false;
            node.PollSettings();
            return Task.FromResult<Item?>(new Item("made"));
        }

        var value = await node.Cache.GetOrAddAsync("k", Make, default, Ct);

        value.Should().Be(new Item("made"));
        reads.Should().Be(polled + TestSettings.GroupCount, "only the poll in the factory read the setting");
        node.LibraryBackend.Reads.Should().Be(1);
        node.LibraryBackend.Writes.Should().Be(1, "the write follows the path the read took");
        node.SourceBackend.Reads.Should().Be(0);
        node.SourceBackend.Writes.Should().Be(0);
    }

    [Fact]
    public async Task A_predicate_that_throws_sends_the_call_to_the_source()
    {
        using var meters = new MeterCollector(CacheName);
        var node = NewNode(useLibrary: _ => throw new InvalidOperationException("flag store down"));

        await node.Cache.GetOrAddAsync("k", _ => Task.FromResult<Item?>(new Item("made")), default, Ct);

        node.SourceBackend.Reads.Should().Be(1);
        node.SourceBackend.Writes.Should().Be(1);
        node.LibraryBackend.Reads.Should().Be(0);
        meters.Count(RouterTelemetry.RouterMiss, "path_reason", "predicate_error").Should().Be(1);
        meters.Count(RouterTelemetry.RouterMiss, "path", "source").Should().Be(1);
    }

    [Fact]
    public async Task The_setting_is_read_for_the_group_of_the_cache()
    {
        var node = NewNode(useLibrary: group => group == "g");

        await node.Cache.TryGetAsync("k", Ct);

        node.LibraryBackend.Reads.Should().Be(1);
        node.SourceBackend.Reads.Should().Be(0);
    }

    [Fact]
    public async Task A_flip_changes_which_client_reads_on_a_miss_and_not_the_local_copy()
    {
        var library = true;
        var node = NewNode(useLibrary: _ => library);
        Store["k"] = new Item("stored");
        (await node.Cache.TryGetAsync("k", Ct)).Should().Be(new Item("stored"));
        library = false;
        node.PollSettings();

        var again = await node.Cache.GetOrAddAsync("k", _ => throw new InvalidOperationException("no factory run for a stored entry"), default, Ct);

        again.Should().Be(new Item("stored"));
        node.SourceBackend.Reads.Should().Be(0, "the local copy served the call");
        node.LibraryBackend.Reads.Should().Be(1);
    }
}
