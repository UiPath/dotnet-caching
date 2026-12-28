using System.Collections.Concurrent;

namespace UiPath.Caching.Migration.Tests;

public sealed partial class SourceCapabilitiesTests : RouterTestBase
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Earlier_source_deadline_bounds_the_hit_and_the_local_copy(bool physicalFirst)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var now = Clock.GetUtcNow();
        var first = now.AddSeconds(1);
        var last = now.AddSeconds(30);
        source.Put("key", new Item("value"), new(physicalFirst ? last : first, physicalFirst ? first : last));

        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(new Item("value"));
        node.IsLocal("key").Should().BeTrue();
        Clock.Advance(TimeSpan.FromSeconds(1));
        (await node.Cache.TryGetAsync("key", Ct)).Should().BeNull();
        node.IsLocal("key").Should().BeFalse();
        source.PointReads.Should().Be(2);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Refresh_uses_source_outcomes_and_never_creates_a_missing_key(bool useLibrary)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary);
        var cache = node.Router.Get<Item>(CacheName);
        source.Put("key", new Item("value"));
        var deadline = Clock.GetUtcNow().AddMinutes(3);

        (await cache.RefreshAsync("missing", deadline, Ct)).Should().BeFalse();
        (await node.Cache.RefreshAsync("missing", CacheExpiry.At(Clock.GetUtcNow()), Ct)).Should().BeTrue();
        source.Rows.ContainsKey("foreign/missing").Should().BeFalse();
        Bus.Published.Should().Be(1);
        source.Put("expires", new Item("delete me"));
        (await node.Cache.RefreshAsync("expires", CacheExpiry.At(Clock.GetUtcNow()), Ct)).Should().BeTrue();
        source.Rows.ContainsKey("foreign/expires").Should().BeFalse();
        Bus.Published.Should().Be(2);
        (await cache.GetAsync("key", Ct)).Should().Be(new Item("value"));
        (await cache.RefreshAsync("key", deadline, Ct)).Should().BeTrue();

        source.Refreshes.Should().Equal(("missing", deadline), ("key", deadline));
        source.Rows.Keys.Should().Equal("foreign/key");
        node.IsLocal("key").Should().BeFalse();
        Bus.Published.Should().Be(3);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Clear_is_denied_before_local_eviction_or_notifications_until_the_source_enables_it(bool useLibrary)
    {
        var source = new ClearableSource();
        var node = await OpenAsync(source, useLibrary);
        source.Put("key", new Item("value"));
        await node.Cache.TryGetAsync("key", Ct);

        await Assert.ThrowsAsync<NotSupportedException>(() => node.Router.ClearAsync(CacheName, Ct));
        node.IsLocal("key").Should().BeTrue();
        source.Clears.Should().Be(0);
        Bus.Published.Should().Be(0);

        source.ClearEnabled = true;
        await node.Router.ClearAsync(CacheName, Ct);
        node.IsLocal("key").Should().BeFalse();
        source.Clears.Should().Be(1);
        Bus.Published.Should().Be(2);
    }

    [Fact]
    public void Invalid_final_entries_keep_definitive_progress_and_the_send_bound()
    {
        var progress = new SourceBatchProgress(4);
        var bound = TimeSpan.FromMinutes(1);
        progress.Complete(0, WriteOutcome.Committed);
        progress.Complete(1, WriteOutcome.NotSent);
        progress.Sending(2, bound);
        var invalid = new WriteResult((WriteOutcome)99, TimeSpan.FromSeconds(1));

        var sealedResults = progress.Seal([invalid, invalid, invalid, invalid]);

        sealedResults.Should().Equal(
            WriteResult.FromOutcome(WriteOutcome.Committed),
            WriteResult.FromOutcome(WriteOutcome.NotSent),
            WriteResult.UnknownWithin(bound),
            WriteResult.UnknownWithin(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task A_source_without_a_clear_opt_in_cannot_clear()
    {
        var node = await OpenAsync(new InPlaceSource());

        await Assert.ThrowsAsync<NotSupportedException>(() => node.Router.ClearAsync(CacheName, Ct));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Shutdown_drains_normal_and_late_clear_lease_release(bool lateLease)
    {
        var acquiring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishAcquiring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(17);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforeReturningLease = lateLease ? () =>
            {
                acquiring.SetResult();
                return finishAcquiring.Task;
            } : null,
            DuringRelease = () =>
            {
                releasing.SetResult();
                return finishRelease.Task;
            },
        };
        var node = await OpenAsync(source, sourceTimeout: timeout);
        var clear = node.Router.ClearAsync(CacheName, Ct);
        bool drainedDuringRelease;
        Task dispose;
        try
        {
            var entered = lateLease ? acquiring.Task : releasing.Task;
            await entered.WaitAsync(Ct);
            await node.Time.WaitForTimerAsync(timeout, Ct);
            Clock.Advance(timeout);
            await Assert.ThrowsAsync<TimeoutException>(() => clear);

            dispose = node.StartDispose();
            finishAcquiring.TrySetResult();
            await releasing.Task.WaitAsync(Ct);
            drainedDuringRelease = node.Core.OperationsDrained.IsCompleted;
        }
        finally
        {
            finishAcquiring.TrySetResult();
            finishRelease.TrySetResult();
        }

        await dispose.WaitAsync(Ct);
        drainedDuringRelease.Should().BeFalse();
        source.Clears.Should().Be(lateLease ? 0 : 1);
    }

    [Fact]
    public async Task A_clear_opt_in_without_a_lease_fails_closed()
    {
        var source = new ClearableSource { ClearEnabled = true, RefuseLease = true };
        var node = await OpenAsync(source);
        var original = new Item("retained");
        source.Put("key", original);
        await node.Cache.TryGetAsync("key", Ct);

        await Assert.ThrowsAsync<NotSupportedException>(() => node.Router.ClearAsync(CacheName, Ct));

        source.Clears.Should().Be(0);
        source.Rows["foreign/key"].Read.Value.Should().Be(original);
        node.IsLocal("key").Should().BeTrue();
        Bus.Published.Should().Be(0);
    }

    [Fact]
    public async Task A_lease_that_arrives_after_the_acquisition_timeout_is_released_without_scanning()
    {
        var acquiring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var acquired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforeReturningLease = () =>
            {
                acquiring.SetResult();
                return acquired.Task;
            },
        };
        var timeout = TimeSpan.FromSeconds(17);
        var node = await OpenAsync(source, sourceTimeout: timeout);
        var clear = node.Router.ClearAsync(CacheName, Ct);
        try
        {
            await acquiring.Task.WaitAsync(Ct);
            Clock.Advance(timeout);
            await Assert.ThrowsAsync<TimeoutException>(() => clear);

            var write = node.Cache.SetAsync("after", new Item("new"), cancellationToken: Ct).AsTask();
            write.IsCompleted.Should().BeFalse();
            acquired.TrySetResult();

            (await write).Should().Be(WriteOutcome.Committed);
            source.Clears.Should().Be(0);
            Bus.Published.Should().Be(1);
        }
        finally
        {
            acquired.TrySetResult();
        }
    }

    [Fact]
    public async Task Revoking_clear_during_pre_scan_publication_prevents_the_scan()
    {
        var source = new ClearableSource { ClearEnabled = true };
        var publishing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bridge = new FakeChannelBridge { Changes = Changes, PublishGate = publishing };
        var node = await OpenAsync(source, bridge: bridge);
        source.Put("key", new Item("old"));
        (await node.Cache.TryGetAsync("key", Ct)).Should().Be(new Item("old"));
        node.IsLocal("key").Should().BeTrue();
        var clear = node.Router.ClearAsync(CacheName, Ct);
        await UntilAsync(() => bridge.Published.Count > 0);
        node.IsLocal("key").Should().BeFalse();

        source.ClearEnabled = false;
        publishing.SetResult();

        await Assert.ThrowsAsync<NotSupportedException>(() => clear);
        source.Clears.Should().Be(0);
        source.Rows["foreign/key"].Read.Value.Should().Be(new Item("old"));
        bridge.Published.Should().HaveCount(2);
    }

    [Fact]
    public async Task Clear_reopens_its_local_fence_when_source_release_times_out()
    {
        var releasing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var scanCanceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writeReachedSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforeWriterAdmission = () => writeReachedSource.SetResult(),
            DuringRelease = () =>
            {
                releasing.SetResult();
                return finishRelease.Task;
            },
        };
        var timeout = TimeSpan.FromSeconds(17);
        var node = await OpenAsync(source, sourceTimeout: timeout);
        var clear = node.Router.ClearAsync(CacheName, Ct);
        try
        {
            await releasing.Task.WaitAsync(Ct);
            using var registration = source.ScanToken.Register(() => scanCanceled.TrySetResult());
            await node.Time.WaitForTimerAsync(timeout, Ct);
            Clock.Advance(timeout);

            (await Task.WhenAny(clear, scanCanceled.Task).WaitAsync(Ct)).Should().BeSameAs(clear);
            await Assert.ThrowsAsync<TimeoutException>(() => clear);
            var write = node.Cache.SetAsync("after", new Item("new"), cancellationToken: Ct).AsTask();
            await writeReachedSource.Task.WaitAsync(Ct);
            write.IsCompleted.Should().BeFalse();
            source.Rows.Should().BeEmpty();

            finishRelease.TrySetResult();
            (await write).Should().Be(WriteOutcome.Committed);
        }
        finally
        {
            finishRelease.TrySetResult();
        }
    }

    [Fact]
    public async Task A_stalled_writer_drain_times_out_and_reopens_the_writer_fence()
    {
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(17);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforePointWrite = () => writing.TrySetResult() ? finishWrite.Task : Task.CompletedTask,
        };
        var node = await OpenAsync(source, sourceTimeout: timeout);
        var write = node.Cache.SetAsync("stalled", new Item("old"), cancellationToken: Ct).AsTask();
        await writing.Task.WaitAsync(Ct);

        var clear = node.Router.ClearAsync(CacheName, Ct);
        try
        {
            Clock.HasTimerDueIn(timeout).Should().BeTrue();
            Clock.Advance(timeout);
            await Assert.ThrowsAsync<TimeoutException>(() => clear);

            (await node.Cache.SetAsync("independent", new Item("new"), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
            write.IsCompleted.Should().BeFalse();
            source.Clears.Should().Be(0);
        }
        finally
        {
            finishWrite.TrySetResult();
            await write;
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(false, true)]
    public async Task A_stalled_scan_keeps_the_local_and_shared_fences_after_clear_returns(bool cancel, bool canBeCanceled)
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var scanning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writeReachedSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(17);
        var scanTimeout = TimeSpan.FromSeconds(23);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            IgnoreScanCancellation = true,
            BeforeWriterAdmission = () => writeReachedSource.TrySetResult(),
            DuringScan = () =>
            {
                scanning.SetResult();
                return finishScan.Task;
            },
        };
        var node = await OpenAsync(source, sourceTimeout: timeout, clearScanTimeout: scanTimeout);
        var clear = node.Router.ClearAsync(CacheName, canBeCanceled ? operation.Token : CancellationToken.None);
        try
        {
            await scanning.Task.WaitAsync(Ct);
            if (cancel)
            {
                await operation.CancelAsync();
            }
            else
            {
                await node.Time.WaitForTimerAsync(scanTimeout, Ct);
                Clock.Advance(scanTimeout);
            }

            await node.Time.WaitForTimerAsync(timeout, Ct);
            Clock.Advance(timeout);
            if (cancel)
            {
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => clear);
            }
            else
            {
                await Assert.ThrowsAsync<TimeoutException>(() => clear);
            }

            var write = node.Cache.SetAsync("after", new Item("new"), cancellationToken: Ct).AsTask();
            writeReachedSource.Task.IsCompleted.Should().BeFalse();
            write.IsCompleted.Should().BeFalse();

            finishScan.TrySetResult();
            await writeReachedSource.Task.WaitAsync(Ct);
            (await write).Should().Be(WriteOutcome.Committed);
            source.Rows["foreign/after"].Read.Value.Should().Be(new Item("new"));
        }
        finally
        {
            finishScan.TrySetResult();
        }
    }

    [Fact]
    public async Task Shutdown_keeps_the_final_invalidation_of_a_clear_that_outlives_its_caller()
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var scanning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(17);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            IgnoreScanCancellation = true,
            BeforeScanDeletes = () =>
            {
                scanning.SetResult();
                return finishScan.Task;
            },
            DuringRelease = () =>
            {
                releasing.TrySetResult();
                return Task.CompletedTask;
            },
        };
        var node = await OpenAsync(source, sourceTimeout: timeout);
        var peer = await OpenAsync(source);
        // The publisher for this test can send while the router still owns the library stack.
        Bus.OnAttempt = () => Bus.FailPublish = node.Core.StartedParts is null;
        var original = new Item("late deletion");
        source.Put("key", original);
        (await peer.Cache.TryGetAsync("key", Ct)).Should().Be(original);
        var clear = node.Router.ClearAsync(CacheName, operation.Token);
        bool drainedWhileScanning;
        Task dispose;
        try
        {
            await scanning.Task.WaitAsync(Ct);
            peer.IsLocal("key").Should().BeFalse();
            await operation.CancelAsync();
            await node.Time.WaitForTimerAsync(timeout, Ct);
            Clock.Advance(timeout);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => clear);

            dispose = node.StartDispose();
            drainedWhileScanning = node.Core.OperationsDrained.IsCompleted;
            var stop = node.StartStop(Ct);
            if (!drainedWhileScanning)
            {
                await node.Time.WaitForTimerWhileRunningAsync(TimeSpan.FromSeconds(5), stop, Ct);
                Clock.Advance(TimeSpan.FromSeconds(5));
            }

            await stop.WaitAsync(Ct);
            if (drainedWhileScanning)
            {
                await dispose.WaitAsync(Ct);
            }

            (await peer.Cache.TryGetAsync("key", Ct)).Should().Be(original);
            peer.IsLocal("key").Should().BeTrue();
        }
        finally
        {
            finishScan.TrySetResult();
        }

        await releasing.Task.WaitAsync(Ct);
        await dispose.WaitAsync(Ct);
        source.Rows.Should().BeEmpty();
        peer.IsLocal("key").Should().BeFalse();
        drainedWhileScanning.Should().BeFalse();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_healthy_clear_scan_can_outlast_the_source_timeout(bool canBeCanceled)
    {
        var scanning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            DuringScan = () =>
            {
                scanning.SetResult();
                return finishScan.Task;
            },
        };
        var node = await OpenAsync(source);
        var clear = node.Router.ClearAsync(CacheName, canBeCanceled ? Ct : CancellationToken.None);
        await scanning.Task.WaitAsync(Ct);

        Clock.Advance(TimeSpan.FromMinutes(1));
        finishScan.SetResult();

        await clear;
        source.Clears.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_release_failure_preserves_a_primary_scan_error(bool scanFails)
    {
        var scanError = new InvalidOperationException("scan failed");
        var releaseError = new InvalidOperationException("release failed");
        var source = new ClearableSource
        {
            ClearEnabled = true,
            DuringScan = () => scanFails ? Task.FromException(scanError) : Task.CompletedTask,
            DuringRelease = () => Task.FromException(releaseError),
        };
        var node = await OpenAsync(source);

        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => node.Router.ClearAsync(CacheName, Ct));

        error.Should().BeSameAs(scanFails ? scanError : releaseError);
    }

    [Fact]
    public async Task A_second_router_cannot_write_behind_the_clear_scan()
    {
        var scanning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishScan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            DuringScan = async () =>
            {
                scanning.SetResult();
                await finishScan.Task.WaitAsync(Ct);
            },
        };
        var first = await OpenAsync(source);
        var second = await OpenAsync(source);
        var clear = first.Router.ClearAsync(CacheName, Ct);
        await scanning.Task.WaitAsync(Ct);

        var write = second.Cache.SetAsync("passed-key", new Item("new"), cancellationToken: Ct).AsTask();
        var storedDuringScan = source.Rows.ContainsKey("foreign/passed-key");
        finishScan.SetResult();

        await clear;
        (await write).Should().Be(WriteOutcome.Committed);
        storedDuringScan.Should().BeFalse();
        source.Rows["foreign/passed-key"].Read.Value.Should().Be(new Item("new"));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Interrupted_batch_keeps_the_committed_sent_and_unsent_states(bool cancel)
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var source = new InPlaceSource
        {
            InterruptBatch = () =>
            {
                if (cancel)
                {
                    operation.Cancel();
                    operation.Token.ThrowIfCancellationRequested();
                }

                throw new TimeoutException();
            },
        };
        var node = await OpenAsync(source);
        foreach (var key in new[] { "first", "sent", "unsent" })
        {
            source.Put(key, new Item("old"));
            await node.Cache.TryGetAsync(key, Ct);
        }

        CacheKey[] keys = ["first", "sent", "unsent"];
        var write = node.Router.Get<Item>(CacheName).RemoveAsync(keys, operation.Token).AsTask();
        if (cancel)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => write);
        }
        else
        {
            (await write).Should().BeFalse();
        }

        node.IsLocal("unsent").Should().BeTrue();
        node.IsLocal("first").Should().BeFalse();
        node.IsLocal("sent").Should().BeFalse();
        node.Cache.PendingKeys().Select(key => (key.Key, key.Until)).Should().Equal(("sent", Clock.GetUtcNow().AddMinutes(2)));
        await node.Time.WaitForTimerAsync(TimeSpan.FromMinutes(2), Ct);
        Clock.Advance(TimeSpan.FromMinutes(2));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Clear_drains_a_writer_and_honors_revocation_or_cancellation(bool revoke, bool cancel)
    {
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforePointWrite = async () =>
            {
                writing.SetResult();
                await finishWrite.Task.WaitAsync(Ct);
            },
        };
        var node = await OpenAsync(source);
        source.Put("other", new Item("untouched"));
        await node.Cache.TryGetAsync("other", Ct);
        var write = node.Cache.SetAsync("key", new Item("new"), cancellationToken: Ct).AsTask();
        await writing.Task.WaitAsync(Ct);
        var clear = node.Router.ClearAsync(CacheName, operation.Token);
        var scansDuringWrite = source.Clears;
        source.ClearEnabled = !revoke;
        if (cancel)
        {
            await operation.CancelAsync();
        }

        finishWrite.SetResult();
        await write;
        if (cancel)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => clear);
        }
        else if (revoke)
        {
            await Assert.ThrowsAsync<NotSupportedException>(() => clear);
        }
        else
        {
            await clear;
        }

        scansDuringWrite.Should().Be(0);
        source.Clears.Should().Be(revoke || cancel ? 0 : 1);
        node.IsLocal("other").Should().Be(revoke || cancel);
    }

    [Fact]
    public async Task The_local_writer_fence_drains_a_writer_and_stays_closed_during_lease_acquisition()
    {
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var acquiring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishAcquiring = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writerAttempts = 0;
        var acquiredBeforeWriterReleased = false;
        var source = new ClearableSource
        {
            ClearEnabled = true,
            BeforeWriterAdmission = () => Interlocked.Increment(ref writerAttempts),
            BeforePointWrite = () => writing.TrySetResult() ? finishWrite.Task : Task.CompletedTask,
            OnAcquireAttempt = () => acquiredBeforeWriterReleased = !finishWrite.Task.IsCompleted,
            BeforeReturningLease = () =>
            {
                acquiring.SetResult();
                return finishAcquiring.Task;
            },
        };
        var node = await OpenAsync(source);
        var firstWrite = node.Cache.SetAsync("before", new Item("old"), cancellationToken: Ct).AsTask();
        await writing.Task.WaitAsync(Ct);
        var clear = node.Router.ClearAsync(CacheName, Ct);
        try
        {
            var laterWrite = node.Cache.SetAsync("after", new Item("new"), cancellationToken: Ct).AsTask();
            Volatile.Read(ref writerAttempts).Should().Be(1);

            finishWrite.TrySetResult();
            await acquiring.Task.WaitAsync(Ct);
            source.AcquireAttempts.Should().Be(1);
            acquiredBeforeWriterReleased.Should().BeFalse();
            Volatile.Read(ref writerAttempts).Should().Be(1);
            source.Clears.Should().Be(0);

            finishAcquiring.TrySetResult();
            await clear;
            (await firstWrite).Should().Be(WriteOutcome.Committed);
            (await laterWrite).Should().Be(WriteOutcome.Committed);
            source.Rows["foreign/after"].Read.Value.Should().Be(new Item("new"));
        }
        finally
        {
            finishWrite.TrySetResult();
            finishAcquiring.TrySetResult();
        }
    }

    [Fact]
    public async Task Clear_reports_a_timeout_while_a_source_command_can_still_land()
    {
        var source = new ClearableSource { ClearEnabled = true };
        var timeout = TimeSpan.FromSeconds(17);
        var node = await OpenAsync(source, sourceTimeout: timeout);
        source.WriteFailures["late"] = WriteResult.UnknownWithin(TimeSpan.FromMinutes(1));
        await node.Cache.SetAsync("late", new Item("late write"), cancellationToken: Ct);
        await node.Time.WaitForTimerAsync(TimeSpan.FromMinutes(1), Ct);

        var clear = node.Router.ClearAsync(CacheName, Ct);
        var pendingWindow = TimeSpan.FromSeconds(30);
        await node.Time.WaitForTimerAsync(pendingWindow, Ct);
        Clock.Advance(timeout);
        clear.IsCompleted.Should().BeFalse("the clear waits for pending writes for the registration's pending window, which is longer than the source timeout");
        Clock.Advance(pendingWindow - timeout);
        await Assert.ThrowsAsync<TimeoutException>(() => clear);

        source.Clears.Should().Be(0);
        node.Cache.PendingKeys().Should().ContainSingle().Which.Key.Should().Be("late");
        (await node.Cache.SetAsync("other", new Item("new"), cancellationToken: Ct)).Should().Be(WriteOutcome.Committed);
        Clock.Advance(TimeSpan.FromMinutes(1));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Fact]
    public async Task Clear_waits_for_a_pending_command_before_authorizing_the_scan()
    {
        var source = new ClearableSource { ClearEnabled = true };
        var node = await OpenAsync(source, sourceTimeout: TimeSpan.FromMinutes(3));
        source.WriteFailures["key"] = WriteResult.UnknownWithin(TimeSpan.FromMinutes(2));
        await node.Cache.SetAsync("key", new Item("new"), cancellationToken: Ct);
        var clear = node.Router.ClearAsync(CacheName, Ct);
        var scansWhilePending = source.Clears;

        await node.Time.WaitForTimerAsync(TimeSpan.FromMinutes(2), Ct);
        Clock.Advance(TimeSpan.FromMinutes(2));
        await clear;

        scansWhilePending.Should().Be(0);
        source.Clears.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_missing_or_short_batch_reply_uses_the_recorded_send_state(bool noReply)
    {
        var source = new InPlaceSource { MalformedBatch = noReply ? "null" : "short" };
        var node = await OpenAsync(source);
        CacheKey[] keys = ["sent", "unsent"];

        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeFalse();

        node.Cache.PendingKeys().Should().ContainSingle().Which.Key.Should().Be("sent");
        Bus.Published.Should().Be(1);
        await node.Time.WaitForTimerAsync(TimeSpan.FromMinutes(2), Ct);
        Clock.Advance(TimeSpan.FromMinutes(2));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task A_failed_batch_without_progress_treats_every_key_as_uncertain(bool throws)
    {
        var source = new InPlaceSource { UnreportedBatchFailure = throws ? "throw" : "short" };
        var node = await OpenAsync(source);
        foreach (var key in new[] { "first", "second" })
        {
            source.Put(key, new Item("old"));
            await node.Cache.TryGetAsync(key, Ct);
        }

        CacheKey[] keys = ["first", "second"];
        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeFalse();

        source.Rows.ContainsKey("foreign/first").Should().BeFalse();
        node.Cache.PendingKeys().Select(entry => entry.Key).Should().BeEquivalentTo("first", "second");
        node.IsLocal("first").Should().BeFalse();
        node.IsLocal("second").Should().BeFalse();
        Bus.Published.Should().Be(2);
        await node.Time.WaitForDelayAsync(TimeSpan.FromSeconds(30), Ct);
        await node.Time.WaitForDelayAsync(TimeSpan.FromSeconds(30), Ct);
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_full_batch_reply_preserves_definite_outcomes_beside_an_unexpected_one()
    {
        var source = new InPlaceSource { ReportBatchProgress = false };
        var node = await OpenAsync(source);
        source.WriteFailures["invalid"] = (WriteOutcome)int.MaxValue;
        source.WriteFailures["unsent"] = WriteOutcome.NotSent;
        CacheKey[] keys = ["committed", "invalid", "unsent"];
        foreach (var key in keys)
        {
            source.Put(key.ToString(), new Item("old"));
            await node.Cache.TryGetAsync(key.ToString(), Ct);
        }

        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeFalse();

        node.Cache.PendingKeys().Should().ContainSingle().Which.Key.Should().Be("invalid");
        node.IsLocal("unsent").Should().BeTrue();
        source.Rows.ContainsKey("foreign/committed").Should().BeFalse();
        Bus.Published.Should().Be(2);
        await node.Time.WaitForDelayAsync(TimeSpan.FromSeconds(30), Ct);
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Fact]
    public async Task A_wait_for_the_pending_delay_ignores_the_setting_poll_of_the_same_period()
    {
        var source = new InPlaceSource { ReportBatchProgress = false };
        var node = await OpenAsync(source);
        source.WriteFailures["invalid"] = (WriteOutcome)int.MaxValue;
        var waiterGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        node.Cache.Pending.BeforeWaiterLooks = _ => waiterGate.Task;
        CacheKey[] keys = ["committed", "invalid"];

        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeFalse();

        // The library setting polls every 30 s, the default pending window. A test that advanced on that timer would move the clock
        // before the waiter arms its delay; a waiter that had already read the time left would then arm 30 s too late.
        Task armed;
        try
        {
            Clock.PeriodicTimerCount(TimeSpan.FromSeconds(30)).Should().BePositive();
            armed = node.Time.WaitForDelayAsync(TimeSpan.FromSeconds(30), Ct);
            armed.IsCompleted.Should().BeFalse("the pending waiter is held before it arms its delay");
        }
        finally
        {
            waiterGate.SetResult();
        }

        await armed;
        Clock.Advance(TimeSpan.FromSeconds(30));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Fact]
    public void Batch_progress_ignores_reports_after_taking_a_snapshot()
    {
        var bound = TimeSpan.FromMinutes(2);
        var progress = new SourceBatchProgress(2);
        progress.Sending(0, bound);
        var results = progress.Seal();

        progress.Complete(0, WriteOutcome.Committed);
        progress.Sending(1, bound);

        results.Should().Equal(WriteResult.UnknownWithin(bound), WriteOutcome.NotSent);
        progress.Seal().Should().Equal(results);
    }

    [Fact]
    public async Task A_long_batch_send_bound_stays_pending_until_the_full_window_ends()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var window = TimeSpan.FromDays(60);
        var deadline = Clock.GetUtcNow() + window;
        source.WriteFailures["late"] = WriteResult.UnknownWithin(window);

        CacheKey[] keys = ["late"];
        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeFalse();
        node.Cache.PendingKeys().Should().ContainSingle().Which.Until.Should().Be(deadline);

        var slice = TimeSpan.FromDays(30);
        await node.Time.WaitForTimerAsync(slice, Ct);
        Clock.Advance(slice);
        await node.Time.WaitForTimerAsync(slice, Ct);
        Clock.Advance(TimeSpan.FromDays(29));

        var settled = node.Cache.WhenPendingSettledAsync();
        settled.IsCompleted.Should().BeFalse();
        Clock.Advance(TimeSpan.FromDays(1));
        await settled.WaitAsync(Ct);
        node.Cache.PendingKeys().Should().BeEmpty();
        Bus.Published.Should().Be(2);
    }

    [Fact]
    public async Task Empty_batches_complete_without_contacting_the_source()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var cache = node.Router.Get<Item>(CacheName);

        (await cache.SetAsync([], Ct)).Should().BeTrue();
        (await cache.RemoveAsync([], Ct)).Should().BeTrue();

        source.BatchWrites.Should().Be(0);
        source.PointWrites.Should().Be(0);
        Bus.Published.Should().Be(0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Empty_batches_observe_cancellation_and_answer_after_the_stop(bool inPlace)
    {
        var node = inPlace
            ? await OpenAsync(new InPlaceSource())
            : Own(TestNode.Create(Bus, Clock, Store, CacheName, lazyLibrary: () => Parts(new FakeMigrationCache())));
        await WaitForLibraryAsync(node.Router, Ct);
        var cache = node.Router.Get<Item>(CacheName);
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        await operation.CancelAsync();
        var sets = Array.Empty<KeyValuePair<CacheKey, Item?>>();
        var removes = Array.Empty<CacheKey>();

        if (inPlace)
        {
            var canceledSet = cache.SetAsync(sets, operation.Token).AsTask();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceledSet);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await cache.RemoveAsync(removes, operation.Token));
        }

        await node.StartStop(Ct);
        (await cache.SetAsync(sets, Ct)).Should().BeTrue("an empty batch has nothing to send, stopped or not");
        (await cache.RemoveAsync(removes, Ct)).Should().BeTrue();
    }

    [Fact]
    public async Task A_failed_batch_publish_slice_keeps_later_announcements_and_the_first_error()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        var first = new OutOfMemoryException("first publish failure");
        var second = new OutOfMemoryException("later publish failure");
        Bus.OnAttempt = () => Bus.FailWith = Bus.Attempts switch
        {
            1 => first,
            17 => second,
            _ => null,
        };
        var keys = Enumerable.Range(1, 40).Select(i => (CacheKey)$"key-{i}").ToArray();

        var failure = await Assert.ThrowsAsync<OutOfMemoryException>(() => node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct).AsTask());

        failure.Should().BeSameAs(first);
        Bus.Attempts.Should().Be(40);
        Bus.Published.Should().Be(38);
    }

    [Fact]
    public async Task A_large_batch_publishes_all_keys_through_the_bounded_bridge()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bridge = new FakeChannelBridge { Changes = Changes, PublishGate = gate };
        var source = new InPlaceSource();
        var node = await OpenAsync(source, bridge: bridge);
        var keys = Enumerable.Range(1, 40).Select(i => (CacheKey)$"key-{i}").ToArray();
        var write = node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct).AsTask();
        try
        {
            await UntilAsync(() => bridge.Published.Count == 16);
            write.IsCompleted.Should().BeFalse();
        }
        finally
        {
            gate.TrySetResult();
        }

        (await write).Should().BeTrue();
        bridge.Published.Select(message => message.Key).Should().BeEquivalentTo(Enumerable.Range(1, 40).Select(i => $"key-{i}"));
    }

    [Fact]
    public async Task Batch_publications_respect_the_configured_bridge_capacity()
    {
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bridge = new FakeChannelBridge { Changes = Changes, PublishGate = gate };
        var source = new InPlaceSource();
        var node = await OpenAsync(source, bridge: bridge, bridgeMaxPending: 1);
        source.Put("first", new Item("old"));
        source.Put("second", new Item("old"));
        CacheKey[] keys = ["first", "second"];
        var remove = node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct).AsTask();
        try
        {
            await UntilAsync(() => bridge.Published.Count == 1);
            remove.IsCompleted.Should().BeFalse();
            source.Rows.Should().BeEmpty();
        }
        finally
        {
            gate.TrySetResult();
        }

        (await remove).Should().BeTrue();
        bridge.Published.Select(message => message.Key).Should().Equal("first", "second");
    }

    [Fact]
    public async Task Repeated_keys_use_point_writes()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);
        CacheKey[] keys = ["key", "key"];

        (await node.Router.Get<Item>(CacheName).RemoveAsync(keys, Ct)).Should().BeTrue();

        source.PointWrites.Should().Be(2);
        source.BatchWrites.Should().Be(0);
    }

    [Fact]
    public async Task Batch_sets_that_expire_waiting_for_a_writer_become_removes()
    {
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finishWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var source = new InPlaceSource
        {
            BeforePointWrite = async () =>
            {
                writing.SetResult();
                await finishWrite.Task.WaitAsync(Ct);
            },
        };
        var node = await OpenAsync(source);
        var point = node.Cache.SetAsync("key", new Item("old"), cancellationToken: Ct).AsTask();
        await writing.Task.WaitAsync(Ct);
        KeyValuePair<CacheKey, Item?>[] entries = [new("key", new Item("expired"))];
        var batch = node.Router.Get<Item>(CacheName).SetAsync(entries, TimeSpan.FromSeconds(1), Ct).AsTask();
        Clock.Advance(TimeSpan.FromSeconds(1));
        finishWrite.SetResult();

        await point;
        (await batch).Should().BeTrue();
        source.Rows.Should().BeEmpty();
        source.BatchDeadline.Should().BeNull();
    }

    [Fact]
    public async Task Batch_reads_keep_order_and_apply_validity_to_each_hit()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary: false);
        using var meter = new MeterCollector(CacheName);
        source.Put("hit", new Item("value"));
        source.Put("expired", new Item("expired"), new(Clock.GetUtcNow(), Clock.GetUtcNow().AddMinutes(1)));
        source.ReadFailures["bad"] = SourceRead<Item>.Unreadable;
        source.ReadFailures["offline"] = SourceRead<Item>.Unavailable;
        CacheKey[] keys = ["miss", "hit", "expired", "bad", "offline", "hit"];

        var result = await node.Router.Get<Item>(CacheName).GetAsync(keys, Ct);

        result.Select(pair => pair.Key).Should().Equal(keys);
        result.Select(pair => pair.Value).Should().Equal(null, new Item("value"), null, null, null, new Item("value"));
        node.IsLocal("hit").Should().BeTrue();
        node.IsLocal("expired").Should().BeFalse();
        source.PointReads.Should().Be(0);
        source.BatchReads.Should().Be(1);
        meter.Count(RouterTelemetry.RouterUnreadable).Should().Be(1);
        meter.Count(RouterTelemetry.RouterUnavailable).Should().Be(1);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Partial_batch_results_evict_only_changed_or_uncertain_keys(bool remove)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary: !remove);
        CacheKey[] keys = ["unknown", "committed", "not-sent"];
        foreach (var key in new[] { "unknown", "committed", "not-sent" })
        {
            source.Put(key, new Item("old"));
            await node.Cache.TryGetAsync(key, Ct);
        }

        source.WriteFailures["not-sent"] = WriteOutcome.NotSent;
        source.WriteFailures["unknown"] = WriteResult.UnknownWithin(TimeSpan.FromMinutes(2));
        var expiry = Clock.GetUtcNow().AddSeconds(10);
        var cache = node.Router.Get<Item>(CacheName);
        var result = remove
            ? await cache.RemoveAsync(keys, Ct)
            : await cache.SetAsync([.. keys.Select(key => KeyValuePair.Create<CacheKey, Item?>(key, new Item("new")))], expiry, Ct);

        result.Should().BeFalse();
        source.BatchWrites.Should().Be(1);
        source.PointWrites.Should().Be(0);
        source.BatchDeadline.Should().Be(remove ? null : expiry);
        Bus.Published.Should().Be(2);
        node.IsLocal("committed").Should().BeFalse();
        node.IsLocal("not-sent").Should().BeTrue();
        node.IsLocal("unknown").Should().BeFalse();
        node.Cache.PendingKeys().Should().ContainSingle()
            .Which.Until.Should().Be(Clock.GetUtcNow().AddMinutes(2));
        await node.Time.WaitForTimerAsync(TimeSpan.FromMinutes(2), Ct);
        Clock.Advance(TimeSpan.FromMinutes(2));
        await node.Cache.WhenPendingSettledAsync().WaitAsync(Ct);
    }

    [Fact]
    public async Task Conditional_create_keeps_the_existing_outcomes()
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source);

        (await node.Cache.TryCreateAsync("key", new Item("first"), cancellationToken: Ct)).Should().Be(AddOutcome.Added);
        (await node.Cache.TryCreateAsync("key", new Item("second"), cancellationToken: Ct)).Should().Be(AddOutcome.Exists);
        source.Rows["foreign/key"].Read.Value.Should().Be(new Item("first"));
        Bus.Published.Should().Be(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_call_cancelled_while_it_reads_the_in_place_winner_ends_cancelled_with_no_write(bool batch)
    {
        var source = new InPlaceSource();
        var node = await OpenAsync(source, useLibrary: false);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        Item Make()
        {
            source.Put("key", new Item("other"));
            source.AfterPointRead = () =>
            {
                cts.Cancel();
                cts.Token.ThrowIfCancellationRequested();
            };
            return new Item("made");
        }

        KeyValuePair<CacheKey, int>[] entries = [new("key", 1)];
        Func<Task> call = batch
            ? async () => await node.Router.Get<Item>(CacheName).GetOrAddAsync(entries, (_, _) => Task.FromResult<KeyValuePair<int, Item?>[]>([new(1, Make())]), cts.Token)
            : async () => await node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(Make()), default, cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeyCount.Should().Be(0, "the create wrote nothing");
        source.Rows["foreign/key"].Read.Value.Should().Be(new Item("other"));
    }

    [Fact]
    public async Task A_call_cancelled_during_the_in_place_create_leaves_the_key_pending()
    {
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var source = new InPlaceSource
        {
            BeforeCreate = async _ =>
            {
                await cts.CancelAsync();
                cts.Token.ThrowIfCancellationRequested();
            },
        };
        var node = await OpenAsync(source, useLibrary: false);

        var call = async () => await node.Cache.GetOrAddAsync("key", _ => Task.FromResult<Item?>(new Item("made")), default, cts.Token);

        await call.Should().ThrowAsync<OperationCanceledException>();
        node.Cache.PendingKeyCount.Should().Be(1);
    }

    private async Task<TestNode> OpenAsync(InPlaceSource source, bool useLibrary = true, IChannelBridge? bridge = null, TimeSpan? sourceTimeout = null, TimeSpan? clearScanTimeout = null, TimeSpan? localCap = null, int bridgeMaxPending = BridgeHost.DefaultMaxPending, CachePolicy? sourcePolicy = null)
    {
        source.Clock = Clock;
        var node = Own(TestNode.Create(Bus, Clock, Store, CacheName, useLibrary: _ => useLibrary, lazyLibrary: () => Parts(new FakeMigrationCache()), sourceAdapter: source, bridge: bridge, sourceTimeout: sourceTimeout, clearScanTimeout: clearScanTimeout, localCap: localCap, bridgeMaxPending: bridgeMaxPending, sourcePolicy: sourcePolicy));
        await WaitForLibraryAsync(node.Router, Ct);
        return node;
    }

    private sealed class ClearableSource : InPlaceSource, IInPlaceSourceCache<Item>
    {
        private int _acquireAttempts;

        public bool ClearEnabled { get; set; }
        public bool CanClear => ClearEnabled;
        public bool RefuseLease { get; init; }
        public Action? OnAcquireAttempt { get; init; }
        public Func<Task>? BeforeReturningLease { get; init; }
        public Func<Task>? DuringRelease { get; init; }
        public CancellationToken ScanToken { get; private set; }
        public int AcquireAttempts => Volatile.Read(ref _acquireAttempts);

        public async ValueTask<ISourceClearLease?> AcquireClearAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _acquireAttempts);
            OnAcquireAttempt?.Invoke();
            if (!ClearEnabled || RefuseLease)
            {
                return null;
            }

            await StorageGate.EnterClearAsync(cancellationToken);
            if (BeforeReturningLease is { } before)
            {
                await before();
            }

            return new ClearLease(this);
        }

        private sealed class ClearLease(ClearableSource source) : ISourceClearLease
        {
            public async ValueTask<bool> TryClearAsync(CancellationToken cancellationToken)
            {
                if (!source.ClearEnabled)
                {
                    return false;
                }

                source.ScanToken = cancellationToken;
                await source.ClearAsync(cancellationToken);
                return true;
            }

            public async ValueTask DisposeAsync()
            {
                if (source.DuringRelease is { } during)
                {
                    await during();
                }

                source.StorageGate.ExitClear();
            }
        }
    }

    private class InPlaceSource : IInPlaceSourceCache<Item>
    {
        public ConcurrentDictionary<string, SourceSnapshot<Item>> Rows { get; } = new(StringComparer.Ordinal);
        public Dictionary<string, SourceRead<Item>> ReadFailures { get; } = [with(StringComparer.Ordinal)];
        public Dictionary<string, WriteResult> WriteFailures { get; } = [with(StringComparer.Ordinal)];
        public List<(string, DateTimeOffset?)> Refreshes { get; } = [];

        public bool ReportBatchProgress { get; init; } = true;
        public int Clears { get; private set; }
        public int PointReads { get; private set; }
        public int PointWrites { get; private set; }
        public int BatchReads { get; private set; }
        public int BatchWrites { get; private set; }
        public DateTimeOffset? BatchDeadline { get; private set; }
        public Func<Task>? BeforeScanDeletes { get; init; }
        public Func<Task>? DuringScan { get; init; }
        public bool IgnoreScanCancellation { get; init; }
        public Func<Task>? BeforePointWrite { get; init; }
        public Action? BeforeWriterAdmission { get; init; }
        public Func<string, Task>? BeforeCreate { get; init; }
        public Action? InterruptBatch { get; init; }
        public string? MalformedBatch { get; init; }
        public string? UnreportedBatchFailure { get; init; }
        public Action? AfterPointRead { get; set; }
        public string? BatchReadFailure { get; init; }
        public Func<CancellationToken, Task>? BeforeBatchRead { get; set; }
        public Action? BeforeRefreshWrite { get; set; }
        public TimeProvider Clock { get; set; } = null!;
        protected WriteFence StorageGate { get; } = new();

        public void Put(string key, Item item, SourceValidity? validity = null) =>
            Rows[Physical(key)] = new(SourceRead<Item>.Found(item), validity ?? new(null, null));

        public async ValueTask<SourceRead<Item>> GetAsync(string key, CancellationToken cancellationToken) =>
            (await ReadSnapshotAsync(key, cancellationToken)).Read;

        public ValueTask<SourceSnapshot<Item>> ReadSnapshotAsync(string key, CancellationToken cancellationToken)
        {
            PointReads++;
            var result = Read(key);
            AfterPointRead?.Invoke();
            return ValueTask.FromResult(result);
        }

        public async ValueTask<SourceSnapshot<Item>[]> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken)
        {
            BatchReads++;
            if (BeforeBatchRead is { } before)
            {
                await before(cancellationToken);
            }

            return BatchReadFailure switch
            {
                "throw" => throw new TimeoutException(),
                "short" => [],
                "null" => null!,
                _ => [.. keys.Select(Read)],
            };
        }

        public ValueTask<WriteResult> SetAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) =>
            PointWriteAsync(key, value, cancellationToken);

        public ValueTask<WriteResult> RemoveAsync(string key, CancellationToken cancellationToken) =>
            PointWriteAsync(key, null, cancellationToken);

        public ValueTask<WriteResult[]> WriteManyAsync(IReadOnlyList<KeyValuePair<string, Item?>> entries, CacheExpiry expiry, SourceBatchProgress progress, CancellationToken cancellationToken) =>
            WithWriterAsync(
                () =>
                {
                    BatchWrites++;
                    BatchDeadline = expiry.Deadline;
                    if (InterruptBatch is { } interrupt)
                    {
                        progress.Sending(0, TimeSpan.FromMinutes(2));
                        progress.Complete(0, Write(entries[0].Key, entries[0].Value));
                        progress.Sending(1, TimeSpan.FromMinutes(2));
                        interrupt();
                    }

                    if (UnreportedBatchFailure is { } unreported)
                    {
                        Write(entries[0].Key, entries[0].Value);
                        return unreported == "throw" ? throw new TimeoutException() : ValueTask.FromResult<WriteResult[]>([]);
                    }

                    if (MalformedBatch is { } malformed)
                    {
                        progress.Sending(0, TimeSpan.FromMinutes(2));
                        return ValueTask.FromResult<WriteResult[]>(malformed == "null" ? null! : []);
                    }

                    return ValueTask.FromResult(WriteBatch(entries, progress));
                },
                cancellationToken);

        public ValueTask<AddResult> TryAddAsync(string key, Item value, CacheExpiry expiry, CancellationToken cancellationToken) =>
            WithWriterAsync(
                async () =>
                {
                    if (BeforeCreate is { } before)
                    {
                        await before(key).WaitAsync(cancellationToken);
                    }

                    return TryAdd(key, value, expiry);
                },
                cancellationToken);

        public ValueTask<WriteResult> RefreshAsync(string key, CacheExpiry expiry, CancellationToken cancellationToken) =>
            WithWriterAsync(
                () =>
                {
                    Refreshes.Add((key, expiry.Deadline));
                    if (!Rows.TryGetValue(Physical(key), out var row) || !IsFresh(row.Validity))
                    {
                        return ValueTask.FromResult<WriteResult>(WriteOutcome.NotSent);
                    }

                    BeforeRefreshWrite?.Invoke();
                    var refreshed = row with { Validity = new(expiry.Deadline, expiry.Deadline) };
                    return ValueTask.FromResult<WriteResult>(IsFresh(row.Validity) && Rows.TryUpdate(Physical(key), refreshed, row) ? WriteOutcome.Committed : WriteOutcome.NotSent);
                },
                cancellationToken);

        public async ValueTask ClearAsync(CancellationToken cancellationToken)
        {
            Clears++;
            if (BeforeScanDeletes is { } before)
            {
                await before().WaitAsync(IgnoreScanCancellation ? CancellationToken.None : cancellationToken);
            }

            Rows.Clear();
            if (DuringScan is { } during)
            {
                await during().WaitAsync(IgnoreScanCancellation ? CancellationToken.None : cancellationToken);
            }
        }

        private static string Physical(string key) => $"foreign/{key}";

        private AddResult TryAdd(string key, Item value, CacheExpiry expiry)
        {
            var physical = Physical(key);
            var candidate = new SourceSnapshot<Item>(SourceRead<Item>.Found(value), new(expiry.Deadline, expiry.Deadline));
            while (true)
            {
                if (!Rows.TryGetValue(physical, out var current))
                {
                    if (Rows.TryAdd(physical, candidate))
                    {
                        return AddOutcome.Added;
                    }
                }
                else if (IsFresh(current.Validity))
                {
                    return AddOutcome.Exists;
                }
                else if (Rows.TryUpdate(physical, candidate, current))
                {
                    return AddOutcome.Added;
                }
            }
        }

        private ValueTask<WriteResult> PointWriteAsync(string key, Item? value, CancellationToken token) =>
            WithWriterAsync(
                async () =>
                {
                    PointWrites++;
                    if (BeforePointWrite is { } before)
                    {
                        await before();
                    }

                    return Write(key, value);
                },
                token);

        private async ValueTask<TResult> WithWriterAsync<TResult>(Func<ValueTask<TResult>> command, CancellationToken token)
        {
            BeforeWriterAdmission?.Invoke();
            await StorageGate.EnterWriteAsync(token);
            try
            {
                return await command();
            }
            finally
            {
                StorageGate.ExitWrite();
            }
        }

        private SourceSnapshot<Item> Read(string key) =>
            ReadFailures.TryGetValue(key, out var failure) ? new(failure) : Rows.GetValueOrDefault(Physical(key), new(SourceRead<Item>.Absent));

        private WriteResult[] WriteBatch(IReadOnlyList<KeyValuePair<string, Item?>> entries, SourceBatchProgress progress)
        {
            var outcomes = new WriteResult[entries.Count];
            for (var i = 0; i < entries.Count; i++)
            {
                if (ReportBatchProgress)
                {
                    progress.Sending(i, TimeSpan.Zero);
                }

                var (key, value) = entries[i];
                outcomes[i] = Write(key, value);
                if (ReportBatchProgress)
                {
                    progress.Complete(i, outcomes[i]);
                }
            }

            return outcomes;
        }

        private bool IsFresh(SourceValidity? validity)
        {
            var now = Clock.GetUtcNow();
            return (validity?.FreshUntil is not { } fresh || fresh > now) &&
                (validity?.PhysicalUntil is not { } physical || physical > now);
        }

        private WriteResult Write(string key, Item? value)
        {
            if (WriteFailures.TryGetValue(key, out var failure))
            {
                return failure;
            }

            if (value is null)
            {
                Rows.TryRemove(Physical(key), out _);
            }
            else
            {
                Put(key, value);
            }

            return WriteOutcome.Committed;
        }
    }
}
