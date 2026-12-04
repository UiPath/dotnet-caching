using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using UiPath.Caching.Tests.Telemetry;

namespace UiPath.Caching.Tests.Broadcast;

public sealed class ChangeTokenTests : IAsyncLifetime
{
    private readonly IFixture _fixture = AutoFixtureCreator.NSubstitute();

    private readonly RecordingTelemetryProvider _telemetryProvider = new();

    private string _key = default!;
    private TopicKey _topicKey = default!;
    private ITopic<ICacheEvent> _topic = default!;
    private CacheClearEventFormatterProxy _formatter = default!;
    private Uri? _source = null;
    private ISet<string>? _acceptedEvents = null;
    private SystemJsonByteSerializerProxy _serializer = default!;
    private ChangeToken<byte[]>? _sut = null;
    private ChangeToken<byte[]> Sut => _sut ??= new ChangeToken<byte[]>(_key, _topic, _source, _serializer, _fixture.Freeze<ILogger<ChangeToken<byte[]>>>(), _telemetryProvider, _acceptedEvents);

    public static TheoryData<TestCacheEvent> InvalidEvents() =>
    [
        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Data = new CacheEventData(Guid.NewGuid().ToString()),
        },
        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(Guid.NewGuid().ToString()),
        },
        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = null,
        },
        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
        },
        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(Guid.NewGuid().ToString()),
        },

        new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = null,
        },
    ];

    [Fact]
    public void Verify_ActiveChangeCallbacks()
    {
        Sut.ActiveChangeCallbacks.Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(InvalidEvents), DisableDiscoveryEnumeration = true)]
    public void OnNext_NoChanges_wheniInvalid_event(TestCacheEvent cloudEvent)
    {
        object? actualState = null;
        var callbackCalled = false;
        var expectedState = _fixture.Create<object>();
        void Callback(object? state)
        {
            callbackCalled = true;
            actualState = state;
        }
        var d = Sut.RegisterChangeCallback(Callback, expectedState);

        Sut.OnNext(cloudEvent);
        Sut.HasChanged.Should().BeFalse();
        callbackCalled.Should().BeFalse();
    }

    [Theory]
    [InlineData("urn:machine", false)]
    [InlineData("urn:another-machine", true)]
    [InlineData(null, true)]
    public void OnNext_Changes_when_corect_key(string? source, bool hasChanged)
    {
        if (!string.IsNullOrWhiteSpace(source))
        {
            _source = new Uri(source);
        }

        object? actualState = null;
        var callbackCalled = false;
        var expectedState = _fixture.Create<object>();
        void Callback(object? state)
        {
            callbackCalled = true;
            actualState = state;
        }

        var d = Sut.RegisterChangeCallback(Callback, expectedState);
        var cloudEVent = new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key),
        };
        Sut.OnNext(cloudEVent);
        Sut.HasChanged.Should().Be(hasChanged);
        callbackCalled.Should().Be(hasChanged);
    }


    [Fact]
    public void OnComplete()
    {
        object? actualState = null;
        var callbackCalled = false;
        var expectedState = _fixture.Create<object>();
        void Callback(object? state)
        {
            callbackCalled = true;
            actualState = state;
        }

        var d = Sut.RegisterChangeCallback(Callback, expectedState);
        Sut.OnCompleted();
        Sut.HasChanged.Should().BeFalse();
        callbackCalled.Should().BeFalse();
    }

    [Fact]
    public void OnError()
    {
        object? actualState = null;
        var callbackCalled = false;
        var expectedState = _fixture.Create<object>();
        void Callback(object? state)
        {
            callbackCalled = true;
            actualState = state;
        }

        var d = Sut.RegisterChangeCallback(Callback, expectedState);
        Sut.OnError(_fixture.Create<Exception>());
        Sut.HasChanged.Should().BeTrue();
        callbackCalled.Should().BeTrue();
    }

    [Theory]
    [InlineData("event", false)]
    [InlineData("loss", true)]
    [InlineData("error", true)]
    public void The_invalidating_callback_runs_before_the_token_changes(string cause, bool lost)
    {
        var seen = new List<(object? State, bool Lost, bool HasChanged)>();
        var state = new object();
        ((IInvalidationSource)Sut).RegisterInvalidatingCallback((s, l) => seen.Add((s, l, Sut.HasChanged)), state);

        switch (cause)
        {
            case "event":
                Sut.OnNext(new TestCacheEvent { Id = "1", Source = new Uri("urn:peer"), Data = new CacheEventData(_key), Type = _fixture.Create<string>() });
                break;
            case "loss":
                ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
                break;
            default:
                Sut.OnError(_fixture.Create<Exception>());
                break;
        }

        Sut.HasChanged.Should().BeTrue();
        seen.Should().Equal((state, lost, false));
    }

    [Fact]
    public void An_invalidating_callback_registered_after_the_token_changed_runs_at_once()
    {
        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        var seen = new List<bool>();

        ((IInvalidationSource)Sut).RegisterInvalidatingCallback((_, l) => seen.Add(l), null);

        seen.Should().Equal(true);
    }

    [Fact]
    public void The_invalidating_callback_runs_for_a_peer_update_the_holder_applied()
    {
        var seen = 0;
        ((IInvalidationSource)Sut).RegisterInvalidatingCallback((_, _) => seen++, null);
        ((IPeerUpdateSource)Sut).PeerUpdateHandler = _ => true;

        Sut.OnNext(new TestCacheEvent
        {
            Id = "1",
            Source = new Uri("urn:peer"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                [KnownFieldNames.VersionKey] = 2L,
                [KnownFieldNames.PeerFieldsKey] = new Dictionary<string, string?> { ["a"] = "1" },
            }),
            Type = _fixture.Create<string>(),
        });

        Sut.HasChanged.Should().BeFalse();
        seen.Should().Be(1);
    }

    [Fact]
    public void A_change_runs_every_registered_callback_in_order()
    {
        List<object?> called = [];
        Sut.RegisterChangeCallback(called.Add, 1);
        Sut.RegisterChangeCallback(called.Add, 2);
        Sut.RegisterChangeCallback(called.Add, 3);

        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);

        called.Should().Equal(1, 2, 3);
    }

    [Fact]
    public void OnEventsMissed_expires_the_entry()
    {
        var callbackCalled = false;
        Sut.RegisterChangeCallback(_ => callbackCalled = true, null);

        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);

        Sut.HasChanged.Should().BeTrue();
        callbackCalled.Should().BeTrue();
    }

    [Theory]
    [InlineData(false, MissedEventsReason.SubscriptionGap, true)]
    [InlineData(true, MissedEventsReason.SubscriptionGap, false)]
    [InlineData(true, MissedEventsReason.Lost, true)]
    public void A_token_that_ignores_subscription_gaps_still_expires_on_a_known_loss(bool ignoreSubscriptionGaps, MissedEventsReason reason, bool changed)
    {
        var sut = new ChangeToken<byte[]>(_key, _topic, _source, _serializer, _fixture.Freeze<ILogger<ChangeToken<byte[]>>>(), _telemetryProvider, _acceptedEvents, KeyMasker.Off, entryType: null, callerKey: _key, ignoreSubscriptionGaps);

        ((IMissedEventsObserver)sut).OnEventsMissed(reason);

        sut.HasChanged.Should().Be(changed);
    }

    [Fact]
    public void A_callback_registered_after_the_token_changed_runs_at_once()
    {
        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        var called = false;

        Sut.RegisterChangeCallback(_ => called = true, null);

        called.Should().BeTrue();
    }

    [Fact]
    public void A_registration_does_not_wait_for_the_callbacks_of_a_change()
    {
        var registered = false;
        Sut.RegisterChangeCallback(_ => registered = CompletesOnAnotherThread(() => Sut.RegisterChangeCallback(_ => { }, null), TimeSpan.FromSeconds(5)), null);

        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);

        registered.Should().BeTrue("a memory cache registers under its entry's lock, which a callback that replaces the entry waits for");
    }

    [Fact]
    public void A_registration_does_not_wait_for_the_callback_of_a_late_one()
    {
        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        var registered = false;

        Sut.RegisterChangeCallback(_ => registered = CompletesOnAnotherThread(() => Sut.RegisterChangeCallback(_ => { }, null), TimeSpan.FromSeconds(5)), null);

        registered.Should().BeTrue();
    }

    [Fact]
    public void A_change_waits_for_the_callbacks_of_the_one_before_it()
    {
        using var started = new ManualResetEventSlim();
        var loss = new Thread(() =>
        {
            started.Set();
            ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        }) { IsBackground = true };
        var calls = 0;
        var overlapped = true;
        Sut.RegisterChangeCallback(
            _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    loss.Start();
                    started.Wait(TimeSpan.FromSeconds(10));
                    overlapped = loss.Join(TimeSpan.FromMilliseconds(200)) || Sut.Expiration is null;
                }
            },
            null);

        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?> { ["_expiration_"] = DateTimeOffset.UnixEpoch.AddMinutes(5) }),
            Type = _fixture.Create<string>(),
        });

        started.IsSet.Should().BeTrue("the loss must be under way, or the test proves nothing");
        overlapped.Should().BeFalse("a loss must not clear the expiry while a callback rebuilds the entry with it");
        loss.Join(TimeSpan.FromSeconds(10)).Should().BeTrue();
        calls.Should().Be(2, "each change runs the callbacks");
        Sut.Expiration.Should().BeNull();
    }

    [Fact]
    public void A_registration_does_not_wait_for_a_late_invalidating_callback()
    {
        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        var registered = false;

        ((IInvalidationSource)Sut).RegisterInvalidatingCallback((_, _) => registered = CompletesOnAnotherThread(() => Sut.RegisterChangeCallback(_ => { }, null), TimeSpan.FromSeconds(5)), null);

        registered.Should().BeTrue();
    }

    [Fact]
    public async Task Concurrent_notifications_and_registrations_do_not_collide()
    {
        var calls = 0;
        using var start = new Barrier(3);
        void Register()
        {
            start.SignalAndWait(TestContext.Current.CancellationToken);
            for (var i = 0; i < 20_000; i++)
            {
                Sut.RegisterChangeCallback(_ => Interlocked.Increment(ref calls), null);
            }
        }

        void Notify()
        {
            start.SignalAndWait(TestContext.Current.CancellationToken);
            for (var i = 0; i < 200; i++)
            {
                ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
            }
        }

        var register = Task.Run(Register, TestContext.Current.CancellationToken);
        var notify = Task.Run(Notify, TestContext.Current.CancellationToken);

        start.SignalAndWait(TestContext.Current.CancellationToken);

        await FluentActions.Awaiting(() => Task.WhenAll(register, notify)).Should().NotThrowAsync();
    }

    [Fact]
    public void A_peer_set_taken_by_the_refresh_hook_leaves_the_token_unchanged()
    {
        var state = new object();
        var seen = new List<object?>();
        var changed = false;
        Sut.RegisterChangeCallback(_ => changed = true, null);
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(s => { seen.Add(s); return true; }, state);

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        seen.Should().Equal(state);
        Sut.HasChanged.Should().BeFalse();
        changed.Should().BeFalse();
    }

    [Fact]
    public void A_peer_set_the_hook_declines_changes_the_token()
    {
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => false, null);

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        Sut.HasChanged.Should().BeTrue();
    }

    [Fact]
    public void A_peer_set_the_hook_declines_clears_a_refreshed_expiration()
    {
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => false, null);
        Sut.OnNext(PeerEvent(KnownEventTypes.CacheRefreshed, new Dictionary<string, object?> { ["_expiration_"] = DateTimeOffset.Now.AddMinutes(5) }));
        Sut.Expiration.Should().NotBeNull();

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        Sut.Expiration.Should().BeNull();
    }

    [Fact]
    public void A_peer_set_whose_hook_throws_still_changes_the_token()
    {
        var changed = false;
        Sut.RegisterChangeCallback(_ => changed = true, null);
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => throw new InvalidOperationException("hook failed"), null);

        Sut.Invoking(s => s.OnNext(PeerEvent(KnownEventTypes.CacheSet))).Should().NotThrow();

        Sut.HasChanged.Should().BeTrue();
        changed.Should().BeTrue();
    }

    [Fact]
    public void A_pending_peer_set_whose_hook_throws_still_changes_the_token()
    {
        var calls = 0;
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => ++calls == 1 ? true : throw new InvalidOperationException("hook failed"), null);
        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        Sut.Invoking(s => s.OnNext(PeerEvent(KnownEventTypes.CacheSet))).Should().NotThrow();

        Sut.HasChanged.Should().BeTrue();
        calls.Should().Be(2);
    }

    [Fact]
    public void A_peer_removal_never_reaches_the_refresh_hook()
    {
        var calls = 0;
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => { calls++; return true; }, null);

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheRemoved));

        calls.Should().Be(0);
        Sut.HasChanged.Should().BeTrue();
    }

    [Fact]
    public void A_refresh_event_after_a_pending_peer_set_drops_the_entry()
    {
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => true, null);
        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheRefreshed, new Dictionary<string, object?> { ["_expiration_"] = DateTimeOffset.Now }));

        Sut.HasChanged.Should().BeTrue();
        Sut.Expiration.Should().BeNull();
        Sut.MetadataHasChanged.Should().BeFalse();
    }

    [Fact]
    public void A_second_peer_set_while_pending_reaches_the_hook_again()
    {
        var calls = 0;
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => { calls++; return true; }, null);

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));
        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        calls.Should().Be(2);
        Sut.HasChanged.Should().BeFalse();
    }

    [Fact]
    public void A_loss_while_a_refresh_is_pending_still_drops()
    {
        var calls = 0;
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => { calls++; return true; }, null);
        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);

        Sut.HasChanged.Should().BeTrue();
        calls.Should().Be(1);
    }

    [Fact]
    public void The_invalidating_callback_runs_before_the_refresh_hook()
    {
        var order = new List<string>();
        ((IInvalidationSource)Sut).RegisterInvalidatingCallback((_, _) => order.Add("invalidating"), null);
        ((IPeerRefreshSource)Sut).RegisterPeerRefresh(_ => { order.Add("refresh"); return true; }, null);

        Sut.OnNext(PeerEvent(KnownEventTypes.CacheSet));

        order.Should().Equal("invalidating", "refresh");
    }

    [Fact]
    public void AcceptedEvents()
    {
        _acceptedEvents = new[] { Guid.NewGuid().ToString(), Guid.NewGuid().ToString() }.ToHashSet();
        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key),
            Type = _fixture.Create<string>(),
        });
        Sut.HasChanged.Should().BeFalse();

        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key),
            Type = _acceptedEvents.First(),
        });
        Sut.HasChanged.Should().BeTrue();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_removal_or_a_loss_after_a_refresh_leaves_nothing_to_refresh_with(bool loss)
    {
        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                ["_expiration_"] = DateTimeOffset.Now,
                ["_metadata_"] = new Dictionary<string, string?> { ["key"] = _key },
            }),
            Type = _fixture.Create<string>(),
        });

        if (loss)
        {
            ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
        }
        else
        {
            Sut.OnNext(new TestCacheEvent { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine"), Data = new CacheEventData(_key), Type = _fixture.Create<string>() });
        }

        Sut.HasChanged.Should().BeTrue();
        Sut.MetadataHasChanged.Should().BeFalse("the refresh callback would otherwise put the old value back");
        Sut.Expiration.Should().BeNull();
        Sut.Metadata.Should().BeNull();
    }

    [Theory]
    [InlineData("loss")]
    [InlineData("gap")]
    [InlineData("removal")]
    [InlineData("error")]
    public void A_refresh_delivered_after_a_removal_or_a_loss_leaves_nothing_to_refresh_with(string expiry)
    {
        var refreshable = new List<bool>();
        Sut.RegisterChangeCallback(_ => refreshable.Add(Sut.MetadataHasChanged || Sut.Expiration is not null), null);
        switch (expiry)
        {
            case "loss":
                ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.Lost);
                break;
            case "gap":
                ((IMissedEventsObserver)Sut).OnEventsMissed(MissedEventsReason.SubscriptionGap);
                break;
            case "removal":
                Sut.OnNext(new TestCacheEvent { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine"), Data = new CacheEventData(_key), Type = _fixture.Create<string>() });
                break;
            default:
                Sut.OnError(_fixture.Create<Exception>());
                break;
        }

        // The dispatcher already held this observer when the loss was reported.
        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                ["_expiration_"] = DateTimeOffset.Now.AddMinutes(5),
                ["_metadata_"] = new Dictionary<string, string?> { ["key"] = _key },
            }),
            Type = _fixture.Create<string>(),
        });

        refreshable.Should().Equal([false, false], "the refresh callback would otherwise put the old value back");
        Sut.Expiration.Should().BeNull();
        Sut.Metadata.Should().BeNull();
    }

    [Theory]
    [InlineData("no handler", 7L)]
    [InlineData("handler declines", 7L)]
    [InlineData("malformed version", 0L)]
    public void A_write_event_carrying_fields_that_is_not_applied_expires_the_entry_so_a_later_refresh_cannot_renew_it(string case_, long version)
    {
        var refreshable = new List<bool>();
        Sut.RegisterChangeCallback(_ => refreshable.Add(Sut.MetadataHasChanged || Sut.Expiration is not null), null);
        if (case_ == "handler declines")
        {
            ((IPeerUpdateSource)Sut).PeerUpdateHandler = _ => false;
        }

        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                [KnownFieldNames.VersionKey] = version,
                [KnownFieldNames.PeerFieldsKey] = new Dictionary<string, string?> { ["a"] = "1" },
            }),
            Type = _fixture.Create<string>(),
        });
        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?> { ["_expiration_"] = DateTimeOffset.Now.AddMinutes(5) }),
            Type = _fixture.Create<string>(),
        });

        refreshable.Should().Equal([false, false], "the refresh callback would otherwise put the old value back");
        Sut.Expiration.Should().BeNull();
    }

    [Fact]
    public void Two_refreshes_both_carry_their_expiration()
    {
        foreach (var minutes in new[] { 5, 10 })
        {
            Sut.OnNext(new TestCacheEvent
            {
                Id = Guid.NewGuid().ToString(),
                Source = new Uri("urn:machine"),
                Data = new CacheEventData(_key, new Dictionary<string, object?> { ["_expiration_"] = DateTimeOffset.UnixEpoch.AddMinutes(minutes) }),
                Type = _fixture.Create<string>(),
            });
        }

        Sut.Expiration.Should().Be(DateTimeOffset.UnixEpoch.AddMinutes(10), "only an expiry ends refreshing");
    }

    [Fact]
    public void Events_with_extended_data()
    {
        Sut.OnNext(new TestCacheEvent
        {
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                ["_expiration_"] = DateTimeOffset.Now,
                ["_metadata_"] = new Dictionary<string, string?>
                {
                    ["key"] = _key,
                },
            }),
            Type = _fixture.Create<string>(),
            
        });
        Sut.HasChanged.Should().BeTrue();
        Sut.MetadataHasChanged.Should().BeTrue();
        Sut.Metadata.Should().NotBeNull();
    }

    [Fact]
    public void Accepted_event_emits_telemetry_on_read()
    {
        var transportId = "123456789013-1";
        Sut.OnNext(new TestCacheEvent
        {
            TransportId = transportId,
            Id = Guid.NewGuid().ToString(),
            Source = new Uri("urn:machine"),
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                ["_expiration_"] = DateTimeOffset.Now,
                ["_metadata_"] = new Dictionary<string, string?>
                {
                    ["key"] = _key,
                },
            }),
            Type = _fixture.Create<string>(),

        });
        _telemetryProvider.Metrics.Should().ContainSingle(m =>
            m.Name == Metrics.GetReadTopicMetricName(_topicKey) && m.Value == 123456789013);
        Sut.HasChanged.Should().BeTrue();
        Sut.MetadataHasChanged.Should().BeTrue();
        Sut.Metadata.Should().NotBeNull();
    }

    [Fact]
    public void Accepted_event_emits_telemetry_on_unaccepted_read()
    {
        var transportId = "123456789013-1";
        Sut.OnNext(new TestCacheEvent
        {
            TransportId = transportId,
            Id = Guid.NewGuid().ToString(),
            Source = _source,
            Data = new CacheEventData(_key, new Dictionary<string, object?>
            {
                ["_expiration_"] = DateTimeOffset.Now,
                ["_metadata_"] = new Dictionary<string, string?>
                {
                    ["key"] = _key,
                },
            }),
            Type = _fixture.Create<string>(),

        });
        _telemetryProvider.Metrics.Should().ContainSingle(m =>
            m.Name == Metrics.GetReadTopicMetricName(_topicKey) && m.Value == 123456789013);
    }


    [Fact]
    public void Dispose_token()
    {
        var disposable = _fixture.Create<IDisposable>();
        _topic.Subscribe(Arg.Any<IObserver<ICacheEvent>>())
            .Returns(disposable);
        Sut.Dispose();
        disposable.Received(1).Dispose();
    }

    public ValueTask DisposeAsync()
    {
        return ValueTask.CompletedTask;
    }

    public ValueTask InitializeAsync()
    {
        _key = _fixture.Freeze<string>();
        _topicKey = (TopicKey)_fixture.Create<string>();
        _fixture.Inject(_topicKey);
        _fixture.Freeze<ILogger<ChangeToken<byte[]>>>();
        _topic = _fixture.Freeze<ITopic<ICacheEvent>>();
        _formatter = new CacheClearEventFormatterProxy();
        _serializer = new SystemJsonByteSerializerProxy();
        _fixture.Inject<IEventFormatterProxy<ICacheEvent>>(_formatter);
        return ValueTask.CompletedTask;
    }

    private static bool CompletesOnAnotherThread(Action action, TimeSpan timeout)
    {
        var thread = new Thread(() => action()) { IsBackground = true };
        thread.Start();
        return thread.Join(timeout);
    }

    private TestCacheEvent PeerEvent(string type, Dictionary<string, object?>? properties = null) =>
        new() { Id = Guid.NewGuid().ToString(), Source = new Uri("urn:machine"), Data = new CacheEventData(_key, properties), Type = type };
}
