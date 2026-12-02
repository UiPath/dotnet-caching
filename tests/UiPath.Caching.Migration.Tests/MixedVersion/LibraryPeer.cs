using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using StackExchange.Redis;
using UiPath.Caching.Broadcast;
using UiPath.Caching.Config;
using UiPath.Caching.Migration.Tests.Support;

namespace UiPath.Caching.Migration.Tests.MixedVersion;

internal sealed class LibraryPeer : IAsyncDisposable
{
    private static readonly TimeSpan SharedLifetime = TimeSpan.FromMinutes(10);
    private static readonly CachePolicy InvalidateOnPeerWrite = new() { RefreshLocalOnPeerWrite = false };
    private readonly TaskCompletionSource _subscribed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly ManualTimeProvider _clock = new(DateTimeOffset.UnixEpoch);
    private readonly ServiceProvider _services;
    private readonly ICache _shared;
    private readonly ICache _layered;
    private readonly string _scope;
    private readonly Action? _subscriptionHeld;
    private IDisposable? _watch;
    private Receipt? _receipt;
    private TaskCompletionSource<Action>? _heldMessage;

    public LibraryPeer(string endpoint, string scope, string name, TimeSpan localCap, bool broadcast, Action? subscriptionHeld = null, bool golden = false)
    {
        _scope = scope;
        _subscriptionHeld = subscriptionHeld;
        var services = new ServiceCollection().AddLogging().AddSingleton<TimeProvider>(_clock);
        if (golden)
        {
            services.AddSingleton<ISerializerProxy<byte[]>, GoldenEnvelope>();
        }

        var redisKeys = golden ? new GoldenRedisKeys(scope) : null;
        _services = services.AddCaching(
            builder =>
            {
                builder.AddRedisConnection(options =>
                {
                    options.ConnectionString = endpoint;
                    options.ConnectionFactory = ConnectAsync;
                });
                builder.AddRedis(options =>
                {
                    options.RedisKeyStrategyFactory = redisKeys;
                    options.CacheKeyStrategy = redisKeys;
                });
                builder.AddRedisPubSub(options =>
                {
                    options.Enabled = broadcast;
                    options.SubscriberDueTime = TimeSpan.Zero;
                });
                builder.AddInMemoryRedis(options =>
                {
                    options.BroadcastEnable = broadcast;
                    options.CacheKeyStrategy = redisKeys;
                    options.LocalMaxExpiration = localCap;
                    options.LocalMaxExpirationDisconnected = localCap;
                });
            },
            options =>
            {
                options.AppShortName = scope;
                options.KeyCasing = golden ? CacheKeyCasing.Sensitive : CacheKeyCasing.Insensitive;
                options.SourceUri = new Uri($"urn:{scope}-{name}");
                options.BroadcastEnabled = broadcast;
                options.DefaultTopic = KnownTopicNames.RedisPubSub;
            }).BuildServiceProvider();
        var factory = _services.GetRequiredService<ICacheFactory>();
        _shared = factory.CreateCache(KnownCacheProviderNames.Redis);
        _layered = factory.CreateCache(KnownCacheProviderNames.InMemoryRedis);
    }

    public static string? Version => typeof(ICacheFactory).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;

    public async Task<PeerReply> ExecuteAsync(PeerCommand command, CancellationToken token)
    {
        var key = new CacheKey(command.Key);
        switch (command.Operation)
        {
            case "version":
                return new PeerReply(Version);
            case "write":
                await WriteAsync(_layered, key, command.Value, token);
                break;
            case "seed":
                await WriteAsync(_shared, key, command.Value, token);
                break;
            case "read":
                return new PeerReply(await _layered.GetAsync<string>(key, InvalidateOnPeerWrite, token));
            case "shared":
                return new PeerReply(await _shared.GetAsync<string>(key, token));
            case "remove":
                if (!await _layered.RemoveAsync<string>(key, token))
                {
                    throw new InvalidOperationException($"Could not remove {command.Key}.");
                }
                break;
            case "cleanup":
                await _shared.RemoveAsync<string>(key, token);
                break;
            case "watch":
                await WatchAsync(command.Key, token);
                break;
            case "receive":
                await CompleteDeliveryAsync(deliver: true, token);
                break;
            case "drop":
                await CompleteDeliveryAsync(deliver: false, token);
                break;
            case "advance":
                _clock.Advance(TimeSpan.FromTicks(command.Ticks));
                break;
            default:
                throw new InvalidOperationException($"Unknown peer operation {command.Operation}.");
        }

        return new PeerReply();
    }

    public ValueTask DisposeAsync()
    {
        _watch?.Dispose();
        return _services.DisposeAsync();
    }

    private static async Task WriteAsync(ICache cache, CacheKey key, string? value, CancellationToken token)
    {
        if (!await cache.SetAsync(key, value, SharedLifetime, token))
        {
            throw new InvalidOperationException($"Could not write {key}.");
        }
    }

    private async Task WatchAsync(string key, CancellationToken token)
    {
        var provider = _services.GetRequiredService<ITopicFactory>().Get();
        if (provider.Name != KnownTopicNames.RedisPubSub)
        {
            throw new InvalidOperationException($"Expected Redis Pub/Sub, found {provider.Name}.");
        }

        var topic = provider.Create(new DefaultTopicKeyStrategy().GetTopicKey(typeof(string)));
        _watch?.Dispose();
        _receipt = new Receipt(key);
        _watch = topic.Subscribe(_receipt);
        _clock.Advance(TimeSpan.Zero);
        await _subscribed.Task.WaitAsync(token);
        Volatile.Write(ref _heldMessage, new TaskCompletionSource<Action>(TaskCreationOptions.RunContinuationsAsynchronously));
    }

    private async Task CompleteDeliveryAsync(bool deliver, CancellationToken token)
    {
        var held = Volatile.Read(ref _heldMessage) ?? throw new InvalidOperationException("No invalidation was requested.");
        var dispatch = await held.Task.WaitAsync(token);
        Volatile.Write(ref _heldMessage, null);
        if (deliver)
        {
            dispatch();
            await _receipt!.Delivered.Task.WaitAsync(token);
        }
    }

    private async ValueTask<IConnectionMultiplexer> ConnectAsync(ConfigurationOptions options, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var mux = await ConnectionMultiplexer.ConnectAsync(options);
        return InterceptingProxy.Wrap<IConnectionMultiplexer>(mux, (method, args) =>
            method.Name == nameof(IConnectionMultiplexer.GetSubscriber)
                ? Observe(mux.GetSubscriber(args[0]))
                : InterceptingProxy.Proceed);
    }

    private ISubscriber Observe(ISubscriber subscriber)
    {
        Action<RedisChannel, RedisValue>? original = null;
        Action<RedisChannel, RedisValue>? wrapped = null;
        return InterceptingProxy.Wrap(subscriber, (method, args) =>
        {
            if (args is not [RedisChannel channel, Action<RedisChannel, RedisValue> handler, CommandFlags flags] ||
                !channel.ToString().Contains(_scope, StringComparison.Ordinal))
            {
                return InterceptingProxy.Proceed;
            }

            if (method.Name == nameof(ISubscriber.Subscribe))
            {
                if (_subscriptionHeld is { } held)
                {
                    held();
                    return null;
                }

                original = handler;
                wrapped = (topic, message) => Dispatch(() => handler(topic, message));
                subscriber.Subscribe(channel, wrapped, flags);
                _subscribed.TrySetResult();
                return null;
            }

            if (method.Name == nameof(ISubscriber.Unsubscribe) && handler == original)
            {
                subscriber.Unsubscribe(channel, wrapped, flags);
                return null;
            }

            return InterceptingProxy.Proceed;
        });
    }

    private void Dispatch(Action dispatch)
    {
        // Hold one real Redis message until the scenario advances the reader's clock to delivery.
        if (Volatile.Read(ref _heldMessage)?.TrySetResult(dispatch) != true)
        {
            dispatch();
        }
    }

    private sealed class Receipt(string key) : IObserver<ICacheEvent>
    {
        public TaskCompletionSource Delivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void OnNext(ICacheEvent value)
        {
            if (value.Data?.Key.EndsWith(key, StringComparison.Ordinal) == true)
            {
                Delivered.TrySetResult();
            }
        }

        public void OnCompleted() => Delivered.TrySetCanceled();

        public void OnError(Exception error) => Delivered.TrySetException(error);
    }
}
