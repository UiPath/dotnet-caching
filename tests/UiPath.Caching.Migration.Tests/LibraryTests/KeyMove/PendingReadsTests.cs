using System.Net;
using UiPath.Caching.Migration.KeyMove;

namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

public class PendingReadsTests
{
    [Fact]
    public void A_read_that_callers_join_and_give_up_on_has_one_fault_observer()
    {
        var reads = new PendingReads();
        var node = new DnsEndPoint("hung", 6379);
        var hung = new TaskCompletionSource<int>();
        var fault = new InvalidOperationException("the hung read failed");
        var observed = 0;
        void OnObserved(Task task, AggregateException? exception)
        {
            if (ReferenceEquals(task, hung.Task) && ReferenceEquals(exception?.InnerException, fault))
            {
                Interlocked.Increment(ref observed);
            }
        }

        PendingReads.Observed += OnObserved;
        try
        {
            for (var round = 0; round < 50; round++)
            {
                reads.StartOrJoin(node, () => hung.Task).Should().BeSameAs(hung.Task);
            }

            hung.SetException(fault);

            observed.Should().Be(1, "the observer is registered once, when the read starts");
        }
        finally
        {
            PendingReads.Observed -= OnObserved;
        }
    }

    [Fact]
    public void Finished_reads_of_endpoints_that_come_and_go_are_not_kept()
    {
        var reads = new PendingReads();

        for (var i = 0; i < 100; i++)
        {
            reads.TryStart(new DnsEndPoint($"node-{i}", 6379), () => Task.FromResult(i)).Should().NotBeNull();
        }

        reads.Count.Should().BeLessThanOrEqualTo(8);
    }

    [Fact]
    public void Reads_that_finish_at_once_do_not_grow_the_map_past_the_endpoints_in_use()
    {
        var reads = new PendingReads();
        var nodes = new[] { new DnsEndPoint("a", 6379), new DnsEndPoint("b", 6379), new DnsEndPoint("c", 6379) };

        for (var round = 0; round < 1_000; round++)
        {
            foreach (var node in nodes)
            {
                reads.TryStart(node, () => Task.FromResult(round)).Should().NotBeNull();
            }
        }

        reads.Count.Should().Be(3);
    }

    [Fact]
    public void A_read_that_is_still_out_is_kept_through_the_churn_and_released_when_it_finishes()
    {
        var reads = new PendingReads();
        var slow = new DnsEndPoint("slow", 6379);
        var hung = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        reads.TryStart(slow, () => hung.Task).Should().NotBeNull();

        for (var i = 0; i < 100; i++)
        {
            reads.TryStart(new DnsEndPoint($"node-{i}", 6379), () => Task.FromResult(i));
        }

        reads.TryStart(slow, () => Task.FromResult(0)).Should().BeNull("its read has not come back");

        hung.SetResult(1);
        reads.TryStart(slow, () => Task.FromResult(0)).Should().NotBeNull("and it is read again once it has");
    }
}
