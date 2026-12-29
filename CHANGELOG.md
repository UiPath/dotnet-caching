# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/)

## [4.0.0] - Unreleased

- **Breaking: targets net10.0 and net11.0; net8.0 is no longer supported.**
- **Breaking: Redis calls have a timeout, a retry and a circuit breaker by default.** An application that adds no resilience package now gets a 1 s timeout on each read attempt, 1 retry, and a circuit breaker that opens for 10 s when 10% of at least 200 calls in 30 s fail; while it is open a read is a miss and the write of a value is dropped and answers `false`, but a delete and a topic event are still sent, since a dropped one would leave the old value in Redis or in the memory of the other nodes. A write is repeated when it never ran, and after a lost connection only when running it twice leaves the same value (`SET`, `DEL`, an expiry); it is never repeated after a client timeout, and conditional writes (`SET NX`, fills, compare-and-set), set cache adds and removes, topic messages, and hash writes that merge fields or count a version are never repeated once they may have run. Before, such an application had none of them. The settings are the `Caching:ResiliencePolicies` section or `services.Configure<ResilienceOptions>(...)`; a `RequestTimeout` outside 10 ms to 1 day or a `DurationOfBreak` outside 500 ms to 1 day fails with an `OptionsValidationException`, as the Polly package refuses them too. To turn it off, set `Caching:ResiliencePolicies:Enabled` to `false`, or `services.Configure<ResilienceOptions>(o => o.Enabled = false)`. An application that calls `AddResilienceStrategies` or registers its own `IResiliencePipelineProvider` keeps exactly that one. An application that has a `ResiliencePolicies` section but never called `AddResilienceStrategies` now has that section applied. A named caching stack takes these settings from the application, those set in code included, or shares the application's own provider, unless its section or chain sets its own. The router's stacks always run the built-in pipeline with the application's settings, since a provider that repeats a write after a client timeout could undo what another node stored since. A set cache whose `ResilienceKeyName` is `write` now runs its pops through that pipeline without the Polly package too, and repeats only a pop that never ran; leave the name empty for no pipeline. See [Timeout, retry and circuit breaker](docs/how-to/resilience.md#timeout-retry-and-circuit-breaker).
- **Breaking: every key strategy reports its layout.** `IKeyLayoutSource` is the new base of `ICacheKeyStrategy`, `IRedisKeyStrategy`, `IRedisStreamKeyStrategy`, `ITopicKeyStrategy` and `IDistributedLockKeyStrategy`, with one required member, `KeyLayout Layout { get; }`, and no default implementation. A custom strategy must implement it before it compiles against this version: return a `KeyLayout` with the separator, the placement (`KeyPlacement.Prefix` or `Suffix`), the cache part and the hash tag flag, `KeyLayout.Verbatim` when the strategy adds no cache part, or `KeyLayout.Opaque` when its names cannot be described. A subclass of `PrefixRedisKeyStrategy` that overrides `GetRedisKey` must override `Layout` too. The library never probes a strategy's keys to guess the layout. See [Reporting a key layout](docs/how-to/telemetry-and-strategies.md#reporting-a-key-layout).
- **A key move needs one key layout.** Every string cache, hash cache and set cache a key move registers must report the same placement and separator, whether it takes its strategy from the application's options or builds it from a factory with options of its own. Each kind keeps its own affix (`app:s:`, `app:h:` and `app:se:` by default). A move that mixes placements or separators, such as suffix string caches with prefix sets, is refused when the router is created, with a message that names each kind and its layout; an opaque layout is refused too and names the strategy. Mixed layouts are not supported.
- **Breaking: every instrument name now starts with `uipath.caching.`.** The router counters of meter `UiPath.Caching.Migration` (`local_hit`, `miss`, `mode_change` and the rest) are now `uipath.caching.router.<name>`. The key move counters `move_<name>` and `cache.keymove.<name>` are now `uipath.caching.keymove.<name>`, with `move_moved` as `keys_moved`, `move_skipped` as `keys_skipped`, `move_paused` as `mover_paused` and `move_health` as `mover_health`. The metric and event names on `uipath.caching.metric` and `uipath.caching.event` move from `cache.<family>.<name>` to `uipath.caching.<family>.<name>`. Those shipped in 3.1.4 are `cache.peer_refresh.{started,kept,discarded,dropped,read_ms}`, `cache.rehydrate.{triggered,succeeded,failed,deduped,timed_out}`, `cache.background_write.{failed,fill_refused,coalesced}`, `cache.distributedlock.{acquired,timeout,unavailable}`, `cache.topic.{doorbell_missed,doorbell_recovered}`, `cache.batch.topic_invalidation` and `cache.factory.timed_out`; update queries that name them. The `Metrics` constants keep their member names with the new values. Tag keys such as `cache.name` and `cache.key`, the `Caching.Stats.*` names, meter and activity source names, and alert codes are unchanged. Every meter and activity source of the library now carries its version.

### Added

- **A custom serializer can read a value without a copy.** `IMemorySerializerProxy` gains `DeserializeFromMemory<T>`, which is given borrowed memory for a value that does not fill its own array, such as a framed one. It is optional: the default copies the memory and calls `Deserialize`.
- **Breaking: `ICache<T>` gains `ClearAsync`.** `ValueTask ClearAsync(CancellationToken token = default)` removes every string cache key under the prefix the cache's key strategy declares in its layout, as `PrefixCacheKeyStrategy` does. A cache whose key strategy gives no such prefix throws `NotSupportedException`. A hand-written implementation of `ICache<T>` must add the member; a mock needs nothing. See [Clearing one cache](docs/concepts.md#clearing-one-cache).
- **An instance move runs on servers that hide or lack replicas.** The start sends a real write and `WAIT` to each side and stores its mode, `confirmed` or `unconfirmed`. A `confirmed` side holds the move when no replica confirms, and an `unconfirmed` side goes on with the `replica_unconfirmed` alert. A server that refuses `WAIT` makes its side `unconfirmed` too; allow `WAIT` for the user before a new start. The new gate is `instance.replica_evidence`, and `older_node_refuses_writes` names a node of an earlier build that refuses writes during the move. Before you deploy an earlier build, end every move and check that the stored modes (`mx:{<app>}:replicas:src` and `:replicas:dst`) are gone: an earlier build counts them as invalid keys and refuses later starts. See [Replicas of an instance move](docs/how-to/key-move.md#replicas-of-an-instance-move).
- **Replica counts per side.** `InstanceMove:Source:ExpectedReplicasPerMaster` and `InstanceMove:Destination:ExpectedReplicasPerMaster` set the count of one side of an instance move. Unset takes `KeyMove:ExpectedReplicasPerMaster`.
- **Go on without a replica.** `IKeyMoveOperations.AcceptUnconfirmedWritesAsync` lets an open instance move go on when a side lost its replicas, and accepts that a failover can lose the last writes. A refused call raises `replica_unconfirmed_refused`.
- **An instance move takes caches with no origin that accept a refill.** Such a cache needs no `Durable` and no `confirmed` side, and the start raises `refill_accepted` for it.
- **An instance move can accept foreign source keys that expire.** `InstanceMove:Leftovers:AcceptForeignKeys`, with an optional `MaxForeignKeys` limit, leaves unclaimed keys outside the data affix on the source, and the router's own acknowledgement hashes of groups no longer registered no longer count as foreign; an `AllowedForeignSourceKeyCount` approved with such hashes in the listing must be approved again after the upgrade is complete.
- **Abandon one stream consumer group.** `IKeyMoveOperations.ApproveStreamGroupAbandonAsync` lets the next drain of an instance move skip a consumer group, and `ApproveStreamDiscardAsync` deletes a drained stream with the entries it still holds.
- **The router's own streams expire once no router runs.** The `router:` streams get an expiry of 30 days, renewed every 30 minutes while the router's library runs, on the router's Redis and, during an instance move, on the source's. Before this they had no expiry and stayed after an application stopped using the router. There is no setting. See [Router stream length](docs/how-to/router.md#router-stream-length).
- **The router logs why the write format gate is closed.** A Debug message names the group and the reason, once per change of reason, including when the last view becomes too old; a reason that arose while Debug was off is logged once it is on. `UseWriteFormatWhen` applies to in-place keys only, and the router and key move pages now say so: standard keys follow the application's own serializer configuration.
- **Node list stability of an instance move counts from the leader's first look.** The leader now feeds each side's stability tracker on every pass, so `start.node_list` passes once the view has been stable for the window since the leader first saw it, not since the first pass that reached the gate, which an inventory cycle could delay by minutes. The window and the rule are unchanged: 2 x `Redis:FormatNegotiation:LivenessWindow` (240 seconds by default) unless `KeyMove:NodeListStableWindow` is set, the same set of nodes, and a restart on a join, a departure or a lapse. The `view_changed` reason now shows the time over the window, such as `start.node_list:view_changed:stable=37s/240s`, with the side (`src` or `dst`) after it on an instance move. Match on the `view_changed` prefix, not on the whole reason. The leader reads the source node list once more on each pass of an instance move group that is not done. An advert that lapsed and renewed between two passes also starts a side's view over, so an instance move now needs `Redis:FormatNegotiation:LivenessWindow` of at least 2 x the leader's step interval (a fixed 2 seconds, not a setting) + `Redis:FormatNegotiation:AdvertiseInterval`, and the router is refused when it is created if the window is shorter. The message names the window, the advertise interval and the minimum, and says to raise `LivenessWindow` or lower `AdvertiseInterval`. The defaults (120 seconds and 15 seconds) pass. A step that runs longer than the window starts the time over and adds one more wait. A side whose node list shows other nodes than the destination's reads `view_changed:src:differs_from_dst` in place of the time. The alert for a changing view is raised once per wait, with the time of its first pass, and again each minute.
- **Standard keys left before a key move start.** `KeyMove:Leftovers` (`MaxStandardKeys`, `MaxStandardPercent`, `RequireExpiry`, `LogKeyNames`) lets the start accept a capped number of standard keys of registered caches that have a TTL, such as ones a deploy in the library path wrote before the move. The leader still deletes them before `Copying`, so they never win over an in-place value. The start stores the number of keys it accepted and whether a TTL is required, and every leader purges by those stored rules: the server checks the type and the TTL of each key in the step that deletes it, and the purges of one start delete no more keys than the start counted, a count the leader confirms on every replica of the state before it deletes. A state that stores no rules, or one rebuilt over a stored state older than its control records, deletes none. A key that fails is left, the `standard_key_unsafe` alert says why, and the step holds with `standard_keys_unsafe`; a purge that could not run holds with `standard_purge_failed:<reason>`. The gate reason shows `standard_keys:N/CAP,standard_no_ttl:K` and a tolerated start raises one `standard_keys_tolerated` alert when it commits. The default tolerates none.
- **Cache definitions.** `CacheDefinition.Create<T>(name, provider, keys, policy)` names a cache by its provider, key strategy and policy, and `factory.CreateCacheFrom(definition)` builds it. `KeyMoveBuilder.AddFactoryCache(definition)` tells an instance move to leave the cache's keys alone on both instances: the move computes their literal prefixes from the application's key strategies and adds them as allowed key prefixes. A key under such a prefix is left out of the inventories only when no cache, set, stream or move record claims it, the start refuses a prefix that meets a registered cache's scan pattern, a cache claim or a name of the move, and a mover pass that meets one in a cache's scan fails with `instance_allowed_prefix_conflict`. The allowed-keys record keeps the prefixes as `v2:`, which an earlier build cannot read, and the start refuses a fleet whose nodes advertise other prefixes or none.
- **Typed key cache.** `ICache<TKey, TValue>` is a cache whose keys are values of your own type. `CacheDefinition.Create<TKey, TValue>(name, provider, keys, policy, keyFormat)` names it, with a default key format for `string`, `int`, `long` and `Guid`, `factory.CreateCacheFrom(definition)` builds it, and `KeyMoveBuilder.AddFactoryCache(definition)` takes it too. `TryGetAsync` returns `CacheValue<TValue>`, whose `Found` is false for a miss and for a stored null, and plain structs such as `bool` and `int` are cached as `TValue?`. See [Typed keys](docs/concepts.md#typed-keys).
- **`IRedisConnectorDecorator`.** A connector that wraps another implements it, with `Inner` returning the wrapped connector, so an instance move reaches the configured `RedisConnector` underneath and copies its credentials, such as ones a configurator sets in code, to its own connections. Without it the move falls back to the connection string of the multiplexer, which drops those credentials, and the start is refused with `generation_unreadable`. Implement it only when the move may use the wrapped connector's configured options; if its connection factory changes endpoints, TLS or credentials, do not.
- **`InstanceMoveOptions.Destination`** names the connector an instance move goes to. The router's stack, node entries, cutover records, node list, mover scans and leader leases then use it, and the application's own connector keeps serving the caches outside the move, such as direct `ICacheFactory` caches. Without it the destination stays the application's connector, as before. The source and the destination must be separate connectors. The destination connector's own key prefix is used and its reads go to the primary, the application's Redis options keep describing the application's connector, the stream reader check still scans the application's streams over the application's connector, and the router's stack runs its own stream maintainer on the destination.
- **`InMemoryRedisStreams` and `InMemoryRedisPubSub`.** The memory plus Redis cache is now available on both broadcast transports at once. `InMemoryRedis` stays the name apps use and becomes an alias for the flavor of the default transport (`InMemoryRedis:Topic`, or `DefaultTopic` when it is unset), so `CreateCache("InMemoryRedis")` and the flavor's name return the same cache. A flavor is available only while its transport is enabled, reads the `InMemoryRedis` section as its base and takes an optional `InMemoryRedisStreams` or `InMemoryRedisPubSub` section on top, and a flavor section that names the other transport fails host start. With broadcast off, `InMemoryRedis` stays one plain instance and neither flavor is available. Telemetry and logger names report the flavor name, not `InMemoryRedis`, while key masking policies still see `InMemoryRedis` (or `InMemory`) as the cache name. `CacheNullValues` must match between the base and both flavors, and `CacheFactory.ProviderNames` lists an alias only while it serves its own instance. See [Flavors of `InMemoryRedis` and `InMemory`](docs/how-to/broadcast.md#flavors-of-inmemoryredis-and-inmemory).
- **`InMemoryStreams` and `InMemoryPubSub`.** The memory-only `InMemory` cache gets the same two flavors, with `InMemory` as the alias for the flavor of `InMemory:Topic` or `DefaultTopic`, the same instance, and per-flavor `InMemoryStreams` and `InMemoryPubSub` sections over the `InMemory` base. A flavor is available while `InMemory:BroadcastEnable` (off by default) and its transport are on. With broadcast off, `InMemory` stays one plain instance, as before. `AddMemory` registers the change-token and cache-event services itself, so broadcast on `InMemory` no longer needs `AddInMemoryRedis`. Both names are known to `DisabledProviderFallback`.
- **`IKeyMoveSource<T>.MoveWriteSetsExpiry`** lets an in-place move source declare that its `write_move` sets the key's expiry itself. The library then sends no second `PEXPIRE` or `PERSIST` with each source write, which saves one Redis command per write while a group writes its source. Other sources keep the library's expiry command.
- **Public instance move registration.** `RouterBuilder.UseInstanceMove(InstanceMoveOptions, configure)` registers a move of groups from another Redis instance to the router's own connection. `InstanceMoveOptions.SlotIndependent` is the app's promise that no code relies on moved keys sharing a slot, which the start needs. A key prefix needs a hash tag only on a clustered side, or on a source that enforces hash slots or refuses scripts, so a standalone source keeps a prefix such as `app:`. The pause settings of the move bind live from `KeyMove:Pause`, and `KeyMove:ClockSkewBound` sets the server clock bound for both move kinds. With broadcast off on both sides a group holds and drains no stream, and the start accepts it. See [Register an instance move](docs/how-to/key-move.md#register-an-instance-move).
- **Instance move dry run.** The leader of an instance move group runs its dry run over the source before the start, so the start gate no longer waits forever for a stamp. It counts the keys the mover moves and their size for the memory check, and waits on keys the mover would fail on.
- **Instance moves on a shared Redis.** The `instance.source_inventory` and `instance.destination_empty` gates now scan only the keys under each side's connector key prefix, with `SCAN MATCH` on every primary, in the plain and the hash-tagged form. Other applications' keys on the same server are not counted, listed or hashed, so the start no longer needs a count and digest that change every few minutes. Keys under the prefix are classified as before: library data, control records, broadcast streams, the node list and the stream maintainer's keys never block, and any other key still blocks, so two deployments that share a prefix block each other's moves. New settings `InstanceMove:AllowedSourceKeys` and `InstanceMove:AllowedDestinationKeys` list exact keys, without the connector prefix, that do not block, such as the router's `router:inventory`. The start refuses with `start.allowed_key` an allowed key that a registered cache could own or scan or that is a library record, stream, node list or maintainer key, so the move never selects an allowed key; a raw move record name on the source is refused too. The start stores the approved keys in the move's allowed-keys record on both instances, and the mover, the marker sweeper, the close canary and the dry run enforce that stored set rather than a node's settings, so a new leader with other settings cannot copy or delete an allowed key. A missing or unreadable set stops them with the `instance_allowed_keys_unreadable` alert. The copy, destination and close inventories of a started move use the stored set too, the mover checks it again with every state it reads, the refusal covers the sweep patterns of routed caches outside the move, and the dry run ignores a list the start would refuse. `InstanceMove:AllowedForeignSourceKeyCount` and `AllowedForeignSourceKeyListingSha256` still apply to what is left under the prefix. A side with no connector prefix keeps the whole-database inventory. See [Review an instance move's foreign source key listing](docs/how-to/key-move.md#review-an-instance-moves-foreign-source-key-listing).
- **Force init of an instance move group after a total loss.** `IKeyMoveOperations.ForceInitializeAsync(group, confirm, operatorId, reason)` starts the group over in Off with an epoch above the highest one the node acts on or a stable, fresh node list acknowledges, and never below the server clock, and records the operator and the reason. A node that never knew a state of the group advertises `<group>@-` and adds no epoch. It refuses, with a `force_init_refused` alert, while that floor is not proved or a control record of the group survives. A resend with the same texts replaces a pending forced Off that a raised floor stranded, with a `force_init_replaced` alert.
- **First enable of an instance move group.** `IKeyMoveOperations.EnableInstanceMoveAsync(group, confirm)` creates the enrollment and the Off state of an instance move group. It answers `KeyMoveEnableResult` and needs the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)` returns. Only the node that leads the group runs it, and the others answer `LeaseBusy`.
- **Headered JSON on the value serializer seam.** `AddJsonValueSerializer(name = "json-headered", options = null)` registers JSON under the new format id `CacheValueFormats.Json` (`0x01`). Behind the header it writes the bytes the default JSON proxy writes, so `MigrateOnRead` moves headerless values to it without loss. Headerless JSON stays the default, and a cache that does not call it writes the same bytes as before. See [Headered JSON](docs/how-to/extending.md#headered-json).
- **A router cache can be registered with no source.** `RouterCacheRegistration<T>.Source` and `RouterHashCacheRegistration<T>.Source` are now optional, and a registration with a null source sets `WithoutSource` to say so: a null source without the flag, or the flag with a source, is refused when the cache is added. A key move cannot start on a group that has such a cache (`InitializeAsync` throws and the start gate `start.sourceless_cache` blocks), since a node that restarted during the move could not attach it. A router whose groups are all Done and swept runs on the library path with no source. The library route of a cache of a key move group attaches only once its group is Done and swept, and the start fails with a message naming the cache and the group until then. A read that takes the source path misses. A write in bypass returns `NotSent`, and a write outside bypass is resent on the library and commits there. `ClearAsync` throws `NotSupportedException` for the cache. See [Without a source](docs/how-to/router.md#without-a-source).
- **Set caches in a key move.** `RouterBuilder.AddSet(RouterSetCacheRegistration)` registers an `ISetCache` with the router, and `IRouter.GetSet(name)` returns it, so a class that implements `IRouter` must add the method. A set cache that no key move group names is served at once. One that a group names must be a `RedisSetCache` (the router refuses any other when it is built), and it refuses calls until the library path is up. A set is never copied: while its group moves, adds go to one side after a check of the other, and reads and removes take both, so a member is on one side only. Calls during a move use the set cache's serializer, expiration, resilience pipelines, logging and telemetry, and outside a move a call costs what the set cache costs. An add with no expiration gives a new set on the target the remaining life of the set on the other side, and none only when that set has none. `ClearAsync` throws `NotSupportedException`, and a group with a set cache cannot start a move on a server that refuses scripts (`drain_requires_scripts`). Close waits until the old side holds no set (`close.sets_drained`), the start refuses a set on the new side (`start.receiving_sets`), and the way back to Off waits for the new side to be empty (`receiving_not_empty`). The approval `KeyMoveApprovalKinds.DrainDiscard` deletes the sets left on that side when it covers their exact member counts. `RemoveGroup` refuses a done group while its set cache still keys on the old side. A second `AddSet` overload takes a factory that builds the set cache from the container when the router is created, and the router is not created when a moving set cache is not a `RedisSetCache`.
- **Key move server facts for standalone and managed Redis.** Two router settings under `KeyMove` let `start.server_preflight` pass where Redis does not tell the facts itself. `KeyMove:ExpectedReplicasPerMaster` (0 or more) gives the replica count a standalone Redis needs; unset, the start still blocks with `replicas_unknown`. More connected replicas than it says block with the new `replicas_mismatch`, on a cluster too. `KeyMove:EvictionPolicy` attests the `maxmemory-policy`. The leader now reads the policy from `INFO memory` when Redis refuses `CONFIG GET`, also on its admin connection when the application connection has `AllowAdmin` off, and uses the attested name only when Redis gives neither. A reported policy that differs from the attested one blocks with the new `eviction_policy_mismatch`, and an attested `allkeys-*` policy still blocks. The router refuses an invalid value at startup. See [Start evidence](docs/how-to/key-move.md#start-evidence).
- **Fail-safe soft timeout for the Redis read.** `CachePolicy.FailSafeDistributedReadTimeout` (off by default). On a single-key `GetOrAdd` miss of `InMemoryRedis` with a kept fail-safe value, a Redis read that runs this long is left to finish in the background and the generator runs, bounded by `FailSafeTimeout`. The kept value is served only if the generator fails or times out. A key with no kept value, or a call with the distributed lock on, waits as before. The option requires `FailSafeTimeout`, and it adds generator load during a Redis latency spike. See [Fail-safe](docs/how-to/resilience.md#fail-safe).
- **Separate local lifetimes for writes and reads, and local jitter.** `CachePolicy.LocalExpirationOnRead` caps a copy kept from a Redis read (the copy lives for the entry's remaining Redis life, capped by it), while writes keep `LocalExpiration`. `CachePolicy.LocalJitterMaxDuration` adds a random spread to the local cap, apart from `JitterMaxDuration`, which still jitters Redis only. Both are off by default. See [settings](docs/reference/settings.md).
- **A generator chooses where its value is kept.** `GeneratedValue<T>.Storage` takes `GeneratedStorage.Both` (default, unchanged), `MemoryOnly` (this node's local tier, no Redis write, no peer event) or `None` (returned, kept nowhere), on `GetOrAddWithExpirationAsync` of the `InMemory`, `InMemoryRedis` and `Redis` providers and the key move router. With `SkipFailSafe`, a `MemoryOnly` or `None` value also removes the expired copy Redis still holds for the key, only while the key holds that copy and only under a policy with `FailSafeEnabled` and `FailSafeDistributedEnabled`. If Redis reads as down at that moment, or the removal fails or is given up, the layered node refuses any copy that is not newer than the value until its note ends: the note is made for `FailSafeMaxStaleAge` and is removed when a removal of the key is confirmed, when a value or a newer copy is read, or, once its time has passed, at the cap or when Redis is back. At 1024 noted keys the node refuses every expired copy from Redis until the longest of those ages has passed. A `SkipFailSafe` value of `Both` that is not written to Redis is noted the same way. A Redis-only cache keeps no note, so a failed removal there is logged at Debug when the pipeline gave it up and as a Warning otherwise. The removal follows the policy of the caller whose run generated the value, so a key read under different policies has that caller's guarantee only. A late fail-safe value with `None` reports the outcome `not_stored`. An undefined `Storage` throws `ArgumentOutOfRangeException`. See [A generator that knows its value's lifetime](docs/how-to/choosing-a-get-or-add-overload.md#a-generator-that-knows-its-values-lifetime).
- **Create a typed cache by provider, key strategy and policy in one call.** `factory.CreateCache<T>(providerName, keyStrategy, policy)` and `factory.CreateHashCache<T>(providerName, keyStrategy)` call `CreateCache(providerName)` or `CreateHashCache(providerName)` and wrap the result. A null key strategy keeps the default one, and a one-argument `CreateCache<T>(providerName)` call still binds to the existing overload. See [factory extension methods](docs/recipes/factory-extension-methods.md).
- **Opt-in fallback from a disabled provider.** `Caching:DisabledProviderFallback` is unset by default, and `CreateCache(providerName)` and `CreateHashCache(providerName)` then behave as before. When it is set, a known provider that is disabled or not registered gives the fallback, a disabled fallback gives the null cache, and an unknown name throws `ArgumentException`. The fallback name is checked when the factory is built. A null or blank provider name gives `DefaultCache` either way. Apps that should keep caching locally when Redis is off set it to `InMemory`. See [settings](docs/reference/settings.md#caching-cacheoptions).
- **Conditional refresh.** `ICache` and `ICache<T>` gain sealed `GetOrAddAsync` overloads for conditional refresh. On C# 12, a parameterless anonymous method (`delegate { ... }`) passed to `GetOrAddAsync` on `ICache<T>`, or with an explicit policy on `ICache`, can now be ambiguous (CS0121), so write a lambda instead. The generator receives a `GeneratorContext<T>` with the previous value and its `ETag` and `LastModified` validators, and returns a `GeneratorResult<T>` from `Modified` for a fresh value or `NotModified` to confirm the previous value and renew its expiration. Use `RehydrateEnabled` to refresh live entries conditionally in the background and fail closed after expiry, or `FailSafeEnabled` to refresh an expired value conditionally and use it as the fallback. Custom caches can opt in through the public `IConditionalRefreshCache` and `IConditionalRefreshCache<T>` interfaces. With `EntryMetadataEnabled` and an open [frame write gate](docs/concepts.md#entry-frames), Redis stores the validators so other nodes can use them for conditional refresh. This version supports single `CacheKey` calls only. See [Conditional refresh](docs/how-to/choosing-a-get-or-add-overload.md#conditional-refresh-with-getoraddasync).
- **`RedisCacheOptions.FrameClock`** (`Server` by default). `Client` reads a value held in an entry frame with a stale window by one `GET` with no `PTTL` and judges it by the frame's own expiration on the reading node's clock, so skew between node clocks moves the end of the frame. `Server` keeps today's reads. A `Client` read goes to the primary only, so it never reads a replica during a failover. `Client` is ignored with `ReadFrom = Replica`, with one warning at startup, the router's stack refuses it, and a get-or-add and a result call keep sharing one run. A value read of a Redis-only cache still serves a value without a stale window while its key exists. With `EntryMetadataEnabled` and an open frame write gate, `Client` stores the key's deadline in every value without a stale window, which makes it 11 bytes larger. An entry read is then one `GET` (one `MGET` for a batch) with no `PTTL`, and so is the Redis read of a layered cache after a local miss. The entry's expiration is the deadline in the value, judged on the reading node's clock. A reader whose clock is behind keeps its local copy that much longer, never past its own read cap. A reader ahead asks the server with one `PTTL` once the deadline has passed on its clock. See [Entry frames](docs/concepts.md#entry-frames) and [settings](docs/reference/settings.md).
- **Readable key move stages.** Stages are now off, preparing, switching, copying, copied and done. Reverse stages display as returning, copying-back and copied-back, then off after release. `StringFlagStageSource` accepts `off`, `copying`, `copied`, and `done`, case-insensitively, plus numeric strings `0` through `5`, ignoring surrounding whitespace. Intermediate, reverse and former stage names are rejected as flags. Numeric flags `1` and `2` still mean off. Integer flags and stored values remain compatible.
- The inventory counters `cache.keymove.written_after_s3` and `cache.keymove.inventory_written_after_s3` are now `cache.keymove.written_after_copying` and `cache.keymove.inventory_written_after_copying`.
- **The in-place write format does not switch while a group's keys move.** A group that asks for MessagePack during a key move (Preparing to Copied) keeps writing the envelope and waits to switch until the move is over; the wait counts `format_switch_held` (tags `group`, `pending`) and raises the key move alert of the same name. The switch then goes ahead on the next write, with no restart.
- **A delete of a versioned router cache reaches every live version.** `RouterCacheRegistration` and `RouterHashCacheRegistration` gain `StandardKeyFormat` and `Parts`, as on `KeyMoveCacheRegistration`, and `PreviousVersion`. The Redis key of any version is the format's key with that version, after the prefix `RedisKey` puts before it. **Breaking:** a registration with `Version` now needs a `StandardKeyFormat` with a `version` part whose own-version key is the one `RedisKey` gives, and a key move registration of the cache must declare the same parts with the same values (`Version` has not shipped, so no released code breaks). A delete, an expired write, a batch delete, a hash delete and a hash field delete remove the key of each other live version after the own one, all other versions at once, through a client of that version that runs the same key move steps over its own keys. A string cache also publishes the removal on that version's topic, retried by a worker per version, and a Clear clears those local tiers too. A batch delete reaches the own version first, then each other version by one batch command of its own (or one pipeline of its keys), never one union delete per key. A Clear also removes the keys of every other live version, with or without key move: after the own clear, and outside its write fence, it scans every primary for the format's pattern with the version unset and unlinks, per slot, only keys the format reads back with the cache's own parts. If the library sweep is unavailable and other live versions exist, Clear reports a partial clear after clearing the own version. The connector's key prefix is read once when the library starts, and one that is not UTF-8 fails the start of a router with a versioned cache. A call that did not reach every version or failed after the own delete returns `Unknown`, counted in `move_version_delete_failed`, logged as a warning at most every 30 s, and sent again to that version by a worker per version until the cache's `DefaultExpiry` (at least its `PendingWindow`) has passed; past 1024 waiting keys the worker sweeps that version instead. A cancellation of the caller's token after the own delete throws, keeps the key pending and hands the versions it stopped to their workers. A retried delete is unconditional, so it can cost a newer value of that version a miss, never a stale read; a failed field delete is retried as a delete of the whole hash. A bypassed delete that cutover sends to the library meanwhile reaches every version. The live versions are `PreviousVersion` and, in a key move group, a durable set per cache (`mg:{group}:vers:<cache>`): a starting node stamps its own version, seeds `PreviousVersion` once and reads back its version and anchor before it uses the library. Source routing and fallback remain available under the usual rules. While a stamp is pending, the source path deletes the other live versions’ in-place keys. Nodes advertise `v:<cache>=<version>`, and the leader stamps the versions it sees. `PreviousVersion` counts until a read of the set shows it pruned, so a pruned previous version costs no further delete or sweep. It prunes a version only after `MaxSourceTtl` and once no standard key and no router key of it is left, scanning at most once per quarter of that life, and never removes a version a node stamped meanwhile. A cache without `MaxSourceTtl` keeps every version. During a key move the mover moves a key of another live version through that version's own keys and fences, and the inventory counts it as residue; the inventory (`InventoryResult`), mover and dry run re-read the version set and fresh adverts and rescan before accepting a dead-version skip. A version absent from both sources is counted as `dead_version`. A live version without an anchor blocks moves and inventory for its cache. `KeyMoveCacheRegistration.CompatibleWith` opts a version into one standard key with the versions it lists, named by the first member’s durable root. An empty list, a repeated or own version, a value outside the part rule, or standard keys without a version are refused. Each node stamps its version and standard-key anchor in one transaction and reads the durable anchor map after the version set, so any leader uses the shared key. In Done, a union delete sends a plain standard-key delete once per shared key. While keys move, each version keeps its source delete and fence bump. `RouterConformance.CheckCompatibleAsync` checks both type round-trips through the current build's codec. A cache or a prune candidate whose step fails raises `versions_failed` and the others go on. Only a versioned router cache has a version set: a key move `Version` alone names the standard keys and nothing more. A versioned cache outside a key move group logs a warning at start that the set is unavailable, and a bound versioned cache whose key move registration maps no version to its own standard key is refused when its client is built.
- **Key moves use standard key formats with named parts.** `RedisStandardKeyFormat` keeps existing key text when no parts are declared. A format with parts requires a key move `Version` and an `InPlacePattern` that covers every version. Unowned foreign keys block drain confirmation on either side. Previously unversioned standard keys block reverse drains until they expire or are removed. An old-version in-place key with no TTL blocks the drain until it is removed.
- **`KeyMoveBuilder.AttestInPlaceReadersDeployed(group, evidenceId)`**: Close, the point of no return of a key move, now waits until the app attests that the code that reads and writes the group's in-place keys is still deployed (gate `close.in_place_readers`, no override), so a step back past Close stays possible for a release. Two new counters on the `UiPath.Caching.KeyMove` meter: `cache.keymove.gate_overrides` (tags `group`, `gate`) counts each gate a forcing approval let through, and `cache.keymove.canary_keys` (tag `group`) counts the keys each inventory pass found written after every node stopped writing the source side.
- **`IKeyMoveOperations` lets an operator run a key move group.** `UseKeyMove` with at least one group registers it. It reads a group's status, initializes the group, holds and resumes it, stores an approval and runs the dry run, all against the group's state in Redis. `WaitUntilStartedAsync` completes once the router's library has started, so an app can initialize a group once instead of retrying; if starts keep failing it throws `InvalidOperationException` with the last failure after 30 seconds, unless a bypass flag has stopped the attempts since; 30 seconds with no failed attempt is logged as a Warning and the wait goes on. The status names the stage (`KeyMoveStage`), the holds, the valid approvals, the residue, and the reasons the move waits with the time they were first seen. `KeyMoveApprovalKinds` lists the approval kinds. An approval that goes past a check (`close_force`, `force_reverse`, `skip_barrier`, `abandon`) now needs its exact text, which `KeyMoveApprovalKinds.ConfirmTextOf` gives. **Docs: [Operating a key move](docs/how-to/key-move.md)** walks through the stages, approvals, confirm texts and rollback paths.
- **Router nodes and direct-cache nodes can hear each other.** `RouterBuilder.UseDirectPeerTopics(ITopicKeyStrategy? topicKeys = null)` (off by default) makes each router string cache also publish its key events and clears on the topic a direct `ICache<T>` of its value type uses, and listen to it, so a rolling deploy that mixes router nodes and direct nodes evicts stale local copies on both sides. Each node applies an event once. Without it nothing changes. See [router](docs/how-to/router.md#node-identity).
- **The router works without an older-client envelope.** `UseEnvelope` is now optional on `AddCachingRouter`. Leave it out when both sides of a move are library formats, such as a key separator change or a move to a new Redis instance without the connection prefix: the router's library cache then uses the library's own value format and the in-place keys keep the library's system fields. `UseChannelBridge` without `UseEnvelope` fails at registration, since there is no older client to bridge.
- **`ITopic<T>` gains `Transport` and `Refused`, both with default implementations.** `Transport` names what a topic's events travel over (`streams`, `pubsub` or `off`) for the topic read metric, and is null by default. `Refused` is raised when the server refuses one of the topic's commands for good (unknown command or missing permission); by default it is never raised. Existing topics compile unchanged. The Redis topics implement both, and a wrapper topic should forward both to the topic it wraps.
- **`InMemoryRedisCacheOptions.RepeatInvalidationAfter`** (off by default). On Redis Active-Active, the invalidation can reach a region before the value, and the next read refills the local tier with the old value. With this set, a node drops its local copy of a key when a peer's invalidation arrives and again after the delay, so a refill that raced the replication is read again. Set it above the replication lag, for example 1 s. It costs one extra Redis read per remote invalidation; losses and a node's own writes do not schedule it.
- **`eng/compat-matrix.sh` runs the integration suite against a local Redis cluster.** The `redis-cluster` entry starts three cluster-enabled `redis:7.4` masters on the host network, joins them with `redis-cli --cluster create`, and connects to one as `localhost`, which the cluster lists again by its address, so the entry endpoint shows up as it does on Azure Managed Redis. The test helpers that read keys, commandstats and ACL logs now go through every primary, and the tests that count subscribers on one server skip on a cluster or where `PUBSUB NUMSUB` is not a client count.
- **`eng/keymove-kit.sh` starts the Redis servers of the key move tests**, the same on CI and on a developer machine: a cluster of three masters with a replica each, or a primary with a replica, at a port base you choose. CI runs the cluster tests on every pull request against it, and the fault tests (failover, restart, pause; `Category=Chaos`) on pushes to `main` and nightly.
- **Redis Streams topics fall back to Pub/Sub on a server that does not run Streams.** Each connection probes once, by behaviour and not by `INFO`: an `XGROUP CREATE ... MKSTREAM` on a throwaway key, then a check that a stream deleted and written again answers `NOGROUP`. `RedisStreamsTopicOptions.StreamsUnsupported` (`StreamsUnsupportedAction`, default `PubSub`, app-wide) chooses the outcome: `PubSub` broadcasts over plain Pub/Sub with one warning, `Disable` turns broadcast off for the topic, `Fail` fails host start when a probe within 2 s proves Streams missing (a server that is down at start never fails it). Topics start on Streams without waiting, so a normal Redis behaves as before; on a server without Streams, writes in the first milliseconds can return `false`. A switch tells subscribers once that events were lost. Garnet (no stream commands) now broadcasts over Pub/Sub. Mixed server types in one fleet are unsupported, and stream keys left behind are not removed. See [Broadcast](docs/how-to/broadcast.md#when-the-server-has-no-streams).
- **Docs: [Server support](docs/reference/server-support.md)** lists the supported servers and managed services with their known limits, including Active-Active. **[Cloud IAM authentication](docs/recipes/cloud-iam-authentication.md)** shows AWS and Google Cloud IAM tokens through `IRedisConnectionConfigurator`, with no new package.
- **Kvrocks needs `protocol=resp2`.** Over RESP3 it sends Pub/Sub messages as plain arrays, and StackExchange.Redis drops the subscription connection on each one, so every node clears its local tier and misses the event. With RESP2 the integration suite passes. See [Server support](docs/reference/server-support.md#known-limits-per-server).
- **A server that ignores `SELECT` is reported.** With a non-zero `defaultDatabase`, each connector writes a throwaway key to that database after its first connection and checks database 0; if the key is there, one error says that the databases share their keys. It runs in the background once per connector, never delays the connection, skips clusters, and logs a failed check at Debug. See [Server support](docs/reference/server-support.md).
- **`RedisStreamsTopicOptions.UseStreamsOnQuirkServers`** (default `false`). Kvrocks keeps the consumer groups of a deleted stream, so the probe sends it to Pub/Sub, and a Kvrocks node sees one `Lost` at startup. Set it to `true` to skip that check and run Streams there.
- **The Streams doorbell moves to plain Pub/Sub when sharded Pub/Sub is refused.** A server that refuses `SPUBLISH`/`SSUBSCRIBE` (`NotifyShardedPubSub: true`) now gets `PUBLISH`/`SUBSCRIBE` with one warning, where the doorbell used to stay denied.
- **A topic turns off when the server refuses Pub/Sub as well.** After Streams and Pub/Sub, a topic is off with one error and publishes `true`, like `NullTopic`.
- **A `Transport` tag and a `TransportChanged` event.** The topic metrics of the Streams path carry `Transport` (`streams`, `pubsub` or `off`), and each switch tracks `Caching.Stats.TransportChanged` once with `TopicName`, `From`, `To` and `Reason`. The `Metrics` constants `Transport`, `TransportStreams`, `TransportPubSub`, `TransportOff`, `TransportChanged`, `TransportFrom`, `TransportTo` and `TransportReason` are new.

- **`ICache.TryFillAsync` and `ICache.SetIfChangedAsync`** write without the event traffic of `SetAsync` and `TryAddAsync`. `TryFillAsync(key, value, expiration, policy)` writes only if the key is absent, announces nothing (as the fill after a `GetOrAddAsync` miss does), never waits for a generator of the key, and answers `FillResult<T>`: `Added`, `Existed` with the value found, `Unreadable` (the key holds a value no registered serializer reads, which is left in place), or `Failed` (the store could not answer; it never throws for a store fault). `SetIfChangedAsync(key, value, comparer, expiration, policy)` fills an absent key quietly, leaves an equal value alone (no write, no event, no TTL refresh), and replaces a different one against the exact bytes read, then announces it as `SetAsync` does; a lost compare-and-set is read and compared again, three tries in all, then done as a plain write. It answers `ChangeResult<T>` with `Filled`, `Unchanged`, `Replaced` or `Failed`; both results carry `Expiration`, when the stored entry leaves storage, which a layered cache reports as `null`. The `default` of both result types is `Failed`, so an unconfigured mock never reads as success. A value found, stored or replaced this way is kept in the local tier only if no local write or peer event came during the call; a replacement whose keep is refused still evicts the local copy and is announced. A value that fails to be stored is kept for the disconnected lifetime under the same rule, except when the key holds a value that cannot be read, which is left in place and kept nowhere. The deadline is read again before each write, and one that has passed writes nothing and answers `Failed`. A null is equal only to another null, and the comparer is never asked about one. A write that timed out after it landed can answer `Existed` with the caller's own value. Typed forms are on `ICache<T>`; short forms without a policy are in `CacheExtensions`. See [Quiet fills](docs/how-to/quiet-fills.md).
- **`TryGetAsync` on `IHashCache` and `IHashCache<T>`** tells a hash that is not there from a read that failed, which `GetAsync` and `GetCacheEntryAsync` both answer with an empty hash. It returns a `SnapshotRead<T>` with the outcome `Found`, `Absent`, `Unreadable` or `Failed`, and the entry when the hash was found. The Redis, layered and in-memory hash caches and the router's hash caches support it. A cache without `ISpanKeyHashCache` throws `NotSupportedException`.
- **`IMigrationCache`** is a new interface for code that moves cache data between stores; every member reports what happened as an outcome instead of throwing or answering a miss. `ReadSnapshotAsync<T>` returns a `SnapshotRead<T>`: the value and its remaining TTL come from one transaction on the primary, and the outcome is `Found`, `Absent`, `Unreadable` (the value is left in place whatever `RemoveUnreadable` says) or `Failed` (the store could not answer). A layered cache reads the distributed tier and bypasses the local one; a local-only cache returns its local entry, reporting the deadline the local tier evicts it at, which the local cap can make earlier than the expiration it was written with. `WriteAsync<T>` and `DeleteAsync<T>` announce as `SetAsync` and `RemoveAsync` do and return a `StoreOutcome`: `NotSent` (refused before any byte left: cancelled, not connected, or the key or value failed first), `Committed`, `Unknown` (sent, but a timeout or a lost connection left the result unknown) or `Failed`; only `NotSent` means nothing was sent, and `Unknown` and `Failed` may have landed. Cancellation during a read throws. The layered cache awaits the store write even under `BackgroundDistributedWrite`. The Redis, layered and null caches implement it, and `cache.AsMigrationCache()` returns it from an `ICache` or throws `NotSupportedException`. It is not part of `ICache` or `ICache<T>`.

- **`UiPath.Caching.Migration`** moves cache groups between an application's existing Redis client (an `ISourceCache<T>` adapter) and the library, both directions on any call, with the same Redis key text and value bytes on both. One local tier per node serves both paths: fills are rejected if their key was evicted or its cache cleared after the read started, a write evicts and publishes after the Redis command, a write of unknown outcome is evicted and published again after `PendingWindow`, and peers evict on key events and clear on topic invalidation or any missed-events signal. A library path that cannot answer never runs the factory, an unreadable value is retried on the other client, a write is retried on the other client only when it was never sent, and concurrent misses share one load that a later write, remove or clear fences off. The library path uses `IMigrationCache`: a failed read is unavailable and never a miss, and a write the cache never sent is told apart from one whose result is unknown. `AddCachingRouter` builds a Redis-only named stack on the application connector. Stop waits a bounded time; a pending key keeps its timer and its final announcement until its command can no longer land, and nothing is disposed before the calls that outlived the wait and the final announcements have ended, and `DisposeAsync` waits for all of it. The settle bound of a library write follows the connected multiplexer's effective timeouts, or `RouterBuilder.UseLibrarySettleBound`. Counters under the meter `UiPath.Caching.Migration`. See [Router](docs/how-to/router.md).
- **`UiPath.Caching.Migration` depends on exactly its own version of `UiPath.Caching` and `UiPath.Caching.Queue`.** It calls their internals, so `AddCachingRouter` throws `InvalidOperationException` when another version of either is loaded, and the message names each one. Update every UiPath.Caching package together.
- **The router serves hash caches.** `RouterBuilder.AddHash<T>(RouterHashCacheRegistration<T>)` registers a hash cache over an `ISourceHashCache<T>` adapter, and `IRouter.GetHash<T>(name)` returns it as the library's own `IHashCache<T>` (and `ISpanKeyHashCache<T>`). It routes as the string caches do (group predicate, bypass, cutover, the pending window of a write of unknown outcome, one generator run per key); a hash has no local tier yet, so `LocalCap` must be zero, and no event is published. A write that carries metadata is refused on the source path and is never retried there when the library did not send it; `SetMetadataAsync` throws `NotSupportedException` on every path, and `Refresh`, `TimeToLive` and `ExpireTime` do while the source serves. A `GetOrAddAsync` whose generator makes an empty hash stores nothing. `MaxHashFields` caps the fields of a hash that a key move promotes. The library path needs the stack's Redis hash cache without a local tier, or the library start fails and the router stays on the source. See [Router](docs/how-to/router.md).
- **Breaking: conditional hash writes, `SetFieldsIfFieldEqualsAsync` and `RemoveIfFieldEqualsAsync`, return a `ConditionalWriteResult`.** On `IHashCache` and `IHashCache<T>`, a merge of fields, or a delete of the whole hash, that applies only while a guard field holds a given value, in one atomic Lua step (`HGET`, then `HSET` or `DEL`) on the Redis hash cache. Both return a `ConditionalWriteResult`, not a `bool`: `Applied` (the guard matched and the change is stored), `ConditionNotMet` (the guard did not match, or the hash or the guard field is missing; nothing changed), `Unavailable` (nothing was sent, or the keys are in a move state that does not support conditional writes; nothing changed, try later) and `Unknown` (the command may have run and its reply was lost; read the hash again before acting). The guard compares the stored bytes of the field with the value encoded as the cache encodes a field it writes, so a caller that read the value back from the cache passes it as it is. A conditional merge never creates a hash. A merge that names no expiry keeps the lifetime the hash has, and `DateTimeOffset.MaxValue` takes the expiry off; a time to live that is not positive throws before any route is chosen. Only the Redis hash cache with no local tier and the router's hash cache over it support the members: a hash cache with a local memory tier, and a memory-only one, throw `NotSupportedException`. The members are `sealed` defaults served by `ISpanKeyHashCache` and its `<T>` sibling, as `RemoveFieldsAsync` is, so an implementer of `IHashCache` is not broken; a hash cache without the capability throws `NotSupportedException`. `IMigrationHashCache` gains `WriteIfAsync` and `DeleteIfAsync` for the router. See [Conditional writes](docs/how-to/hash-cache.md#conditional-writes).
- **Breaking: `ISourceHashCache<T>` gains `TryAddAsync`, `SetFieldsIfFieldEqualsAsync` and `RemoveIfFieldEqualsAsync`.** `TryAddAsync` writes the whole hash and its expiry in one atomic step, only when the key is absent. The router forwards a conditional hash write to the application's older client on the source path, so an adapter implements both conditional writes: apply the merge or the delete only while the guard field holds the guard value, in one atomic step on the source, and return a `WriteResult` with the new `ConditionNotMet` property set when the condition did not hold. The `expiry` of the merge is `default` when the call names none (keep the lifetime the hash has), a deadline, or a deadline of `DateTimeOffset.MaxValue` for no expiry. The router maps the answer to a `ConditionalWriteResult`. The conditional writes take the same route, write fence and key lock as `SetAsync` and `RemoveAsync`; in an instance move or a key move they run in the one-copy states (off, and done after the sweep), and in a state that writes two copies they are `Unavailable` and write nothing.
- **The router can run on the source alone, and a library that fails to start no longer stops the host.** `IRouter` gains `Mode` (`Library` or `BypassLibrary`), `ModeReason`, `ModeChanged`, `EnterBypassAsync` and `LeaveBypassAsync`, and `RouterBuilder` gains `UseBypassWhen` (a live setting polled in the background), `UseSourceTimeout` and `UseNodeIdentity`. In bypass every call takes the source path with no shared-tier hit or fill; entering clears the tier and waits for calls started in library mode, and leaving waits for `ITopicSubscriptionState.IsSubscribed`, pending writes and calls started in bypass before the tier serves again. The router now owns the whole lifecycle of its library stack, and the stack's own hosted service is no longer registered: a stack that cannot be built or started, or hangs, never fails or delays the host. Creation waits at most five seconds for the first start; failing or late, the router runs in bypass (reason `LibraryUnavailable`), logs, counts `library_start_failed`, retries with backoff and leaves bypass when it starts (a settle bound beyond the horizon still fails the host). The source timeout defaults to the source client's own timeout when `UseSourceConnection` is set (the larger of its sync and async timeouts, at most 30 seconds, read on first use) and to 30 seconds otherwise or when the client cannot be read (with a warning); `UseSourceTimeout` still wins, and the startup line says which one is in force. A leave is bounded by the source timeout, and by the longest registration `PendingWindow` while it waits for pending writes, since a write of unknown outcome stays pending that long; it stays in bypass and retries if the subscriptions or pending writes do not settle (`leave_timed_out`), and finishes once committed whatever the caller does; `ModeChanged` handlers run outside the lock; in bypass a source write hands its library announcement to a bounded worker and every publish is bounded by the source timeout. A stopping router removes its own Streams consumer groups; a crashed process leaves its groups behind, since the stream maintainer keeps groups that are caught up. The router's source identity now carries a per-process part (`urn:host-p{processId}?stack=...`), so two processes on one host hear each other's events (and each adds a consumer group per router topic); the application's stack and `CacheOptions.MachineUri` are unchanged. The startup log lists the settings and the precedence (cutover, bypass, group predicate). Counters `mode_change` and `library_start_failed`; path reasons `bypass`, `bypass_flag_error` and `library_unavailable`. See [Router](docs/how-to/router.md).
- **The router advertises itself in the node list.** Every `Redis:FormatNegotiation:AdvertiseInterval` of the router's configuration section, and at once on a mode change, the router writes its own entry in its stack's node hash, under its source identity plus `#router`: the identity, its build and the `mig` tokens (`byp` while in `BypassLibrary`). The entry carries no read list, so format negotiation does not count it. It is written over the connection that `RouterBuilder.UseSourceConnection` supplies (the source client's database, with no key prefix of its own), or else over the application's connection. It needs no started library, never throws to a caller, retries with backoff while Redis is down, and counts for the liveness window plus two intervals. A stopping router writes a departing entry, and routers prune entries past the gone age. See [Router](docs/how-to/router.md).
- **Router registrations are checked, can be excluded, and come with a conformance check.** Building the router fails when its library stack would change what the application's own client sees: the stack's Redis options are set by the router alone, so their checks (key strategy factory, `CacheKeyStrategy`, `EntryFactory`, `RemoveUnreadable`, `ReadFrom`) catch a library default that changes, and the `CacheOptions` it inherits from the router's section must not set a `DefaultCachePolicy` serializer policy. The startup log lists the value of every library option of the stack. `RouterBuilder.Exclude(cacheName, reason)` lists a cache that stays on the application's client (a lock, or a map cache the library cannot match): the startup log names it, and `IRouter.Get` for it fails with the reason. `RouterConformance.CheckAsync(services, cacheName, samples)` is the parity check for an application's CI, against a test Redis: what the source writes the library reads and the reverse, both clients write the same bytes and the same deadline, and the report names samples by position only. See [Router](docs/how-to/router.md).
- **Router conditional create, version-named caches and cached nulls.** `IRouter.Get<T>` returns `ICache<T>`. On the library path, `TryAddAsync` returns true only when the create is confirmed. An unknown create keeps the key pending. The router exposes cache-wide clears through `IRouter.ClearAsync`. `ISourceCache` gains `TryAddAsync` (returning `AddResult`), and `IMigrationCache` gains `TryCreateAsync` (`SET NX` with the deadline on Redis). `RouterCacheRegistration.Version` names a cache whose older client puts a type version in its keys: its events and topic use `{name}@{version}`, so peers on another version do not hear them. `RouterCacheRegistration.CacheNulls` reads a null the source stores as a hit on both paths and in the local tier; a null from a factory is still not stored. See [Router](docs/how-to/router.md).
- **The router hosts a bridge to the older client's invalidation channel.** `RouterBuilder.UseChannelBridge(IChannelBridge)` takes the application's adapter. Every key write, delete and create the router commits, and every clear, is published on it as a `BridgeMessage` (`Key`, `Clear`) carrying the router's identity, on either path and in `BypassLibrary`, since the bridge needs no started library. A received `Key` message evicts that key's local copy, a `Clear` drops the cache's local copies and a `Tag` drops every cache's, since the router keeps no tags; a message carrying the router's own identity is ignored, and nothing received is published again, so no echo can start. A publish runs off the caller's thread and is cancelled at the source timeout, at most 16 run at once by default (more are dropped; `PublishAsync` must not block), a throwing `Subscribe` is retried in the background, and every failure is counted (`bridge`), never thrown; the local cap bounds how long a peer serves its copy. The adapter for a real older client is the application's. See [Router](docs/how-to/router.md).
- **A router group can cut over to the library path, and a switch is durable.** `RouterBuilder.UseCutoverWhen` moves groups off the source path (polled every 2 seconds by default): a group that has cut over ignores bypass and the group predicate and never falls to the source, answering unavailable instead. A node advertises `cut=<group>` only after calls that started on the old path have ended, with an `ap` token naming its application so applications sharing one node hash do not count each other. The switch state of a group is a durable Redis key, `{prefix}mg:{app:group}:sw`, recorded by a script when a format write needs it and only while every live node's acknowledgement record is unchanged, and a withdrawal is recorded in the same step as the read that confirms it (the cutover needs scripts); a switched group stays on the library or unavailable through a restart, a failed library start, a throwing predicate and bypass, which changes the router's rule that a throwing predicate means the source. State is read before the first call and refreshed; an unknown state fails a group that has not cut over closed. Non-JSON value writes stay held, as part of the existing format hold and on a custom serializer proxy too, until every router group has cut over; a gate that closes, even briefly, restarts the hold. Counter path reasons `cutover` and `cutover_state_unknown`. The format gate can report `cutover_lost`, and the key move gate reports `start.cutovers` when a node still needs to cut over or is in bypass. The application is the router section's `KeyNamespace`, or the application's `CacheOptions.KeyNamespace` when the section has none; the same namespace names the cutover records, the key move gate's foreign-node check and the version evidence, and the router's library stack takes it too. `UseCutoverWhen` with no namespace in either place fails router creation. See [Router](docs/how-to/router.md).
- **The stream maintainer removes the consumer groups of departed nodes.** A group is named for its node, so the maintainer checks the node list once per pass (only when a stream has a group with consumers) and quarantines, then deletes, a group whose node left (`left=1`), whose entry is older than the gone window, or, on Redis 7.2 and later in a fleet that advertises, whose entry was pruned and whose consumers have all been idle past the gone window and the quarantine. Everything else is kept, as is every group while the node list cannot be read. Metric `Caching.Stats.DepartedGroupDeleted` by reason. Before this, groups of crashed nodes stayed on quiet streams for good. See [Broadcast](docs/how-to/broadcast.md).
- **An inventory by reason and a bounded sweep of stored values.** `RedisCacheProvider.CountFormatsByReasonAsync(keyPattern, token)` (or `(keyPattern, group, token)`, which sets the `group` tag) returns a `FormatInventoryReport` (`ByFormat`, `ByReason`, `Scanned`) whose reasons are `format_json`, `format_<name>`, `format_unknown`, `format_frame`, `format_frame_windowed`, `empty`, `oversize`, `no_ttl` and `hash_sampled`; each string costs a `PTTL` and a headerless one a `STRLEN`, so it is for an operator and not for a request. `SweepFormatsAsync<T>(keyPattern, options, token)` rewrites strings stored in another format into the default policy's write format in place, with the conversion of `MigrateOnRead`: lossless check, compare-and-set that keeps the exact TTL, transaction when scripts are refused, no origin call and no event, so a writer or a delete that comes meanwhile wins and no key is created. It takes its own `FormatSweepOptions.RatePerSecond`, shares the one-minute claim window and byte budget of `MigrateOnRead`, asks the node list again for each key (the first refusal ends the pass), and a `Budget` and a `Cursor` make it resumable (`FormatSweepReport.NextCursor`, `Completed`). It leaves the empty, `default(T)`, oversize and lossy values and reports each under its reason; hashes are never swept (only the inventory reports them, as `hash_sampled`). Metrics `uipath.caching.format.sweep{outcome,group}` and `uipath.caching.format.inventory{reason,group}`. Every inventory, `CountFormatsAsync` and `CountFormatsByKeyAsync` included, now counts an entry frame as `frame`, and one with a stale window as `frame_windowed` too, so `frame_windowed` overlaps `frame` and the counts can add up to more than the keys; a frame is never `oversize`; the sweep leaves frames as they are and counts them in `FormatSweepReport.Framed`. See [concepts](docs/how-to/extending.md#counting-by-reason-and-sweeping-what-reads-do-not-reach).
- **`IHeaderFreeSerializerProxy`** marks a custom byte serializer proxy whose values never start with a format header byte. Such a proxy is treated as the default JSON proxy is: reads tell its values from a registered format by the first byte under every policy, the node advertises the formats it reads instead of `nosniff`, a write the format negotiation holds back falls back to the proxy's bytes, and `MigrateOnRead` converts its values when the proxy writes the value back byte for byte. The router marks its envelope this way, and an envelope write whose first byte would read as a header fails with `InvalidOperationException`.
- **A router group can write MessagePack while the others keep the envelope.** `RouterBuilder.UseValueSerializers` registers value serializers in the router's stack and `UseWriteFormatWhen(group => "messagepack" | "json" | null)` is a live setting read on every library write; both need `UseCutoverWhen`. A group writes MessagePack only while it is cut over, acknowledged and switched and the gate is open, and the envelope otherwise, including when the setting throws or names an unknown format. The gate now covers the groups that ask for MessagePack, so a group that does not ask holds nothing and is never recorded as switched; with no `UseWriteFormatWhen`, the gate is over every group as before. With `UseWriteFormatWhen`, the stack's format negotiation takes `Redis:FormatNegotiation` from the router's configuration section, as the cutover already validated it; a router without it keeps the stack's own defaults, so a malformed section still only skips the advertisement. A setting that throws clears the group's wanted bit, so the group holds the gate no longer, and a read of a group that is not switched and durable carries the envelope policy, so a default `MigrateOnRead` never rewrites it. See [Router](docs/how-to/router.md).
- **The router group settings are polled in the background.** `RouterBuilder.UseLibraryWhen`, `UseCutoverWhen` and `UseWriteFormatWhen` take an async reader, `(group, token) => ValueTask`, and an optional `pollInterval`. The router reads each setting for every registered group on a timer (30 seconds for the group predicate and the write format, 2 seconds for the cutover) and every call reads the cached answer, so no call waits on the settings service. A read that fails keeps the last good value; a setting never read, because the first read failed or has not landed, has no value: the source path with `predicate_error` for the group predicate, the group as it was for the cutover, the envelope for the write format. A changed cutover starts a cutover pass at once. The first read of each setting is awaited within the router's start bound. `RouterBuilder.UseFlags(getString, keys)` wires all four settings from one `(key, default, token)` string getter, the shape `StringFlagStageSource` takes; `RouterFlagKeys` sets the keys (`Caching.Router.Bypass` and `Caching.Router.Library.{group}` by default, a cutover and a write format only when a key is given, and `{group}` required in the per-group keys). Keep the cutover interval short: a node can keep acknowledging a cutover that was turned off until its next read.
- **`CacheKey.Verbatim(name)`** builds a key whose name is exactly the text given: no trim, no casing change, whatever `CacheKey.DefaultCasing` is. It reports the new `CacheKeyCasing.Verbatim` value (code that treats "not `Sensitive`" as insensitive must handle it), which `WithName` and the library's key strategies carry over, so the Redis key, local key and event key hold the given name. A key prefix is still lowercased by `PrefixCacheKeyStrategy` and `PrefixRedisKeyStrategy`, so the guarantee covers the name only. A custom `ICacheKeyStrategy` must build its result with `WithName` to keep it. A null, empty or whitespace-only name throws `ArgumentException`; `WithName` with whitespace on a verbatim key throws too, where other modes return an empty key. `Verbatim` is not a valid `CacheOptions.KeyCasing`. Peer events now match a key by ordinal comparison, so keys that differ only in case no longer share invalidations. `RedisCacheProvider.CountFormatsByKeyAsync(CacheKey)` counts a verbatim pattern. `CacheKeyComparer.Insensitive` folds verbatim keys too. A strategy that returns verbatim keys must decline the span path (`ISpanCacheKeyStrategy.TryGetCacheKey` returns false), and the `IDistributedCache` adapter trims the caller's key before its strategy runs.
- **`RedisKeyFormat` and `RedisCacheOptions.KeyFormat`** make the join of a Redis key a value: `{app}{sep}{keyspace}{sep}{name}` with the prefix lowercased and the name verbatim. `RedisKeyFormat.Colon`, `RedisKeyFormat.Dollar` and `RedisKeyFormat.Create(separator, shardKey)` build keys with `Build` and read them back with `TryParse`. A format changes only the join: `CacheOptions.Separator` and `CacheOptions.KeySeparator` keep composing names, so key strategies of the application keep their names. With `KeyFormat` unset (the default) every key is built as before, byte for byte. `KeyFormat` cannot be combined with a custom `RedisKeyStrategyFactory`. Broadcast stream and channel names still join with `CacheOptions.Separator`.
- Configure client connect, synchronous and asynchronous timeouts independently with `ConnectTimeout`, `SyncTimeout` and `AsyncTimeout` under `Caching:Connections:Redis`. Named connections inherit each setting individually. Each typed timeout takes precedence over its connection-string setting. The router honors the obsolete `RedisCacheOptions.Timeout` settle setting until 4.0. The property remains binary-compatible. Using it in code raises compiler warning CS0618 and fails builds that treat warnings as errors.
- **`RedisCacheOptions.RemoveUnreadable`** (default `true`, the existing behaviour). Set to `false` and a string value whose format header no registered serializer owns is still a counted miss (`uipath.caching.serializer.unreadable`), but the key is left in place until a write replaces it: a `GetOrAdd` runs its generator and writes over it. With the default JSON serializer and no registered serializer, the headers are classified in this mode too. Off, `TryAddAsync` returns `false` and `ContainsAsync` returns `true` for such a key until it expires or a write replaces it. The classification applies to string values only; hash values are never removed.
- **`RedisCacheOptions.RemoveTombstone`** (default `null`, off). Set it, to the longest generator time for example, and a remove of a string key writes a tombstone that lives that long instead of deleting the key; every read treats it as a miss. A fill after a generator does not write over a tombstone written after that generator started: the value is returned to the caller and kept on no node, and `FillOutcome.Removed` reports it. This holds for the value a generator makes in the layered caches, including a late fail-safe store, and in the Redis-only string cache's `GetOrAdd` in every overload, including when it replaces a stored value no serializer can read (a compare-and-set on those bytes, decided again if a removal landed); a stored value that is there when such a fill ends is the answer, as for a layered fill. A refresh never changes a tombstone: without scripts it is a transaction that commits only while the key is as inspected. A tombstone older than the generator is replaced; one with no deadline, or one past its grace, counts as younger. The age is read on the server and compared with the time the generator ran plus the time of the read, so a slow link makes a refusal more likely, not a resurrection. Every tombstone carries a nonce, so a second remove is never mistaken for the first. The tombstone starts with the byte `0x0F`, which is now reserved: a value serializer can no longer register it. A node that does not set the option reads a tombstone as a miss, counts nothing and deletes nothing, but a fill on that node writes over it. Not fenced: hash caches, which are still deleted, an explicit `Set`, `TryAdd` and `SetIfChanged`, and a generator that outlives the grace. An eviction policy that evicts keys with a TTL, or a failover that loses the tombstone, can drop it. A removed key stays in Redis for the grace. With the option off, behaviour and allocations are unchanged.
- **`RedisCacheOptions.WriteStamp`** (default `false`, off). Writes the node's clock into each string entry's frame and each removal's tombstone, so a later replay of a write that missed the shared tier can tell a newer write or removal from an older one. Stamps are written only while every node advertises `frame-stamp` and the node's clock is within one second of the server's. A set is stamped as it is stored, and a get-or-add or a fill when its generator started. A stamp is dropped when the gate closes before the send, and when the clock steps. A copy that the instance move writes carries no stamp. An older build reads a stamped entry as unreadable, so turn the option off and wait out the longest TTL before a rollback.
- **`InMemoryRedisCacheOptions.DisconnectedWriteReplayLimit`** (default `0`, off). Keeps up to that many keys of the explicit sets and removals made while the shared tier was down, and sends them again once it is back and a fresh node list view and clock sample allow it. A write lands only when its stamp is newer than what the tier holds by more than 2 seconds, so a peer's newer write or removal stays. A background write that fails after the call and a `WriteAsync` or `DeleteAsync` of the layered cache's migration seam that the tier did not take are kept too. The router's library path is kept through the router's own setting `Redis:DisconnectedWriteReplayLimit`, for a group that has cut over to MessagePack only (see [Router](docs/how-to/router.md)). A fill, a rehydration and a write made with no stamp are not kept. Needs `RedisCacheOptions.WriteStamp`; a limit above zero without it throws when the cache is first built.
- **The router keeps the writes of a cut-over group made while Redis is down.** Set `Redis:DisconnectedWriteReplayLimit` (default `0`, off) in the router's configuration section; it needs `UseWriteFormatWhen`, or the router's creation fails. The library path then keeps up to that many keys of the sets, removals and swaps made while its connection is down, and sends them again once Redis is back, on the rules of the layered cache's replay. Only a group that has cut over and writes MessagePack is kept. Its entries carry a write stamp in a frame and its removals leave a stamped tombstone for 10 minutes, decided on each call from the group's policy, so a group before its cutover writes the bytes it wrote before, and with the limit at `0` the router's path does no extra work. A kept write answers unknown for the note's window plus the settle bound, so the router does not also write it through the other client. A note asks the group's policy again at each send and ends unsent when the group has gone back to the envelope. A create, a fill and a write made before the cutover are not kept, and nothing is kept for a group before its cutover. The stack's own `EntryMetadataEnabled`, `WriteStamp` and `RemoveTombstone` are still refused. A removal of a cut-over group, single or in a batch, leaves a tombstone, which reads as a miss, unless the node list view drops the limit, and then it deletes the key as before. Every node of the key space therefore needs the limit above `0` and a build that reads the tombstone, or a node without it would run the origin for a removed key until the tombstone ends. A batch that writes or removes a key drops the note of that key, and a replayed write tells the peers once it has landed, as the layered cache's replay does. The limit also turns on the replay script and the one-step refresh and add that leave a tombstone alone: the read path's scripts stay as `ReadScriptsEnabled` sets them.
- **`KeyMoveBuilder.UseMoveMinTtl(group, minTtl)` and `KeyMoveCacheRegistration.MoveMinTtl`** set the remaining life below which the key-move mover leaves a key alone and counts it `short_ttl` (a read promotes it when it is used; it expires on its own when it is not). The default is 10 minutes, zero moves every key, a cache's own value overrides its group's, a key with no expiry is never short, and a `NoOrigin` cache is always moved in full. A read-through promotion ignores it.
- **`UseKeyMove` runs the key-move mover.** Each key move group gets a mover on every node, started with the library after the key move node and stopped before it. All groups share one rate per process, paced by Redis health and the node's cap (`KeyMoveMoverOptions`, checked at startup). A cache joins the mover once the router binds its client, and the mover helps clean a key with a live supersession marker the way the client does.
- **The key-move mover moves hash caches.** A hash cache of a key move group becomes a mover target when the router binds its client, with the supersession handler of the client, and the mover scans the keys of a hash cache for hashes and every other cache for strings, once for each type a pattern holds, so a key of another type is never handed to a target and a pass over a pattern shared by both kinds finishes only after both scans. A hash is promoted as a read-through promotes it, a hash above the field cap or one that changes under the promotion is left for the next pass, and the drain check no longer refuses a group because it has a hash cache (the `no_hash_promotion` alert is gone). The mover applies `MoveMinTtl` to hashes in caches with an origin.
- **The key-move mover paces itself.** Each scan unit starts at 100 keys and 1 MiB per second and raises its rate by 10 percent every 60 seconds, up to a per-unit maximum, but only while the health is green, the unit moved keys since the last reading and nothing holds it (a schedule, an out-of-memory backoff, a memory rule or red). It halves the rate on amber and pauses on red. One cap for keys and bytes holds per node, across every group and host in the process, not across nodes, and an optional schedule of UTC windows pauses the mover outside them. Every key is charged before it is captured. The bytes of a value are charged after its publish, with no wait, as a debt on the node's rate that outlives the runner; the unit pays it before it captures the next key, so nothing waits while a fence is held and a stop can leave at most one value unpaid. Every rate and cap has a floor (0.1 keys and 1 KiB per second), and a long wait renews the unit's lease. The health reads `INFO` from each primary and every replica of it (CPU, replication lag, link) and the mover's own per-key latency, whose samples age out of a window, and timeouts; it does not use the application's own Redis latency, because the library keeps no such histogram yet. A replica that the topology names but the connection cannot reach counts as down. Whatever the health says, the mover pauses at 95 percent of `maxmemory` (and refuses to publish there under `noeviction`), when memory grows faster than a set rate, when `evicted_keys` rises, and for minutes after an out-of-memory reply. Nothing fails open: an `INFO` reply that lacks a required field (`used_memory`, `maxmemory`, `maxmemory_policy`, `evicted_keys`, the CPU fields, the replication offsets, `master_link_status` on a replica) or cannot be parsed, a health reading that throws, times out (a source that ignores its token is given up on too) or gives no verdict, and memory that cannot be read all read red, and the mover waits. `INFO` is sent as a command that StackExchange.Redis allows only on a connection with `allowAdmin` (or, on a server, an ACL that permits `INFO`); without it the library reads the same text through a script, and holds the start rates when that is refused too (see the entry on a connection without `allowAdmin`). The limits of the pace are read live, and are validated at startup and at each reload.
- **A package built on public API alone can publish a topic invalidation, learn when a subscription is in place and share the application's connection.** `CacheEventPublisher.TopicInvalidatedAsync(TopicKey)` is public: every subscriber of the topic on the other nodes gets `OnEventsMissed(MissedEventsReason.Lost)`, and the publishing node, which does not hear its own events, gets nothing. `ITopicSubscriptionState.IsSubscribed` is implemented by `RedisPubSubTopic<T>` (the server has confirmed the subscription and no subscription connection is down) and `RedisStreamsTopic<T>` (the consumer group existed at the last read, the connector is connected, the reader runs and its last read succeeded). It is a point-in-time answer, not a loss signal: `IMissedEventsObserver` reports losses, a Streams topic replays what the stream retained after a reconnect, and a group deleted on the server goes unnoticed until the next read. `AddNamedCachingOnPrimaryConnection` is `AddNamedCaching` on the application's own `IRedisConnector`: it opens no connection, does not expose the connector or planned maintenance under its name, runs no `RedisStreamHealthMaintainer` of its own, and is a node of its own, with `?stack={name}` added to the source URI, so its Streams consumer group is separate from the application's and both hear every event of a topic key they share. It throws at registration if `Connections:{name}` holds settings, since they would be ignored. Disposing the application's container before the stack makes the stack's topics throw `ObjectDisposedException`.
- **An event format registers through a public seam.** `AddEventFormat(name, formatId, factory, write)` registers an `IEventFormatterProxy<ICacheEvent>` for bodies that start with the one byte `formatId` (`0x01`-`0x0F` except `0x09`, `0x0A`, `0x0D`, or `0x10`-`0x1E`). The library keeps the JSON decoder, decodes every registered format by its first byte and writes at most one, the format registered with `write: true`; the tokens a node advertises in `er` come from the declared ids, so a MessagePack-only node still advertises `er=json,02` and writes bodies that start with `0x02`. Every check runs at the call and a failing call registers nothing: a name or id used twice, an id out of range, a second writer and the name `json` throw, so a second `AddMessagePackEvents` call now throws instead of replacing the first one's `write`. A body that does not start with its format's declared id is written as JSON and logged once as an error. `CacheEventPropertyNames` makes the six typed event property names public, so a format can encode them. `AddMessagePackEvents` is built on it, the `UiPath.Caching.MessagePack` package compiles against public API only, and the `InternalsVisibleTo` for it is gone.
- **Entry frame.** `RedisCacheOptions.EntryMetadataEnabled` (default `false`) lets a node write values in an entry frame, which holds a logical expiration and a stale window ahead of the value's bytes, and refresh through a server-side script. Roll it out in this order: deploy the build everywhere with the option off, turn the option on, then enable `FailSafeDistributedEnabled`; roll back in reverse and wait until the inventory counts no windowed frame (`frame_windowed`) before the option goes off, and no `frame` at all before a 3.1.x binary starts. No 3.1.x node may read a key space that holds frames: with the default JSON serializer it misses, and with `RawByteSerializerProxy` on a byte type or a custom serializer it can return the frame's bytes as the value. Every node from 4.0.0 reads frames, option or not. A node with the option refreshes through a script, so its Redis user needs `EVAL`. The policy options `FailSafeDistributedEnabled` and `FailSafeDistributedMaxStaleAge` (default `null`: `FailSafeMaxStaleAge`, then 1 day) keep each value in Redis for that window past its expiry; they need `FailSafeEnabled` and `EntryMetadataEnabled`. On a node with `EntryMetadataEnabled` on, `RefreshAsync` never extends a key stored with a window: it returns `false`, and the value ends at its logical expiration. A node with the option off refreshes such a key as it does a plain value. See [Fail-safe from the Redis copy](docs/how-to/resilience.md#fail-safe-from-the-redis-copy).
- **Fail-safe** (per policy, off by default). On an `InMemory` or `InMemoryRedis` cache, a `GetOrAdd` whose generator throws, or runs past
  `FailSafeTimeout`, returns the value the node last held for the key; a late generator finishes in the background and announces the value it writes to the other nodes. A later miss does not wait for it and runs a generator of its own, so a slow source may see more calls. `FailSafeEnabled` turns it on,
  `FailSafeMaxStaleAge` (default 1 day) bounds the value's age, `FailSafeCooldown` (default 30 s) serves it without retrying after a fallback, and
  `FailSafeTimeout` is the soft timeout. `GeneratedValue<T>.SkipFailSafe` keeps one value out. A value lives in two places. The node's memory holds
  the kept value, which nothing writes to Redis, and it is dropped on any removal, peer event or lost event. With `FailSafeDistributedEnabled` on a
  policy (also needs `FailSafeEnabled`, `RedisCacheOptions.EntryMetadataEnabled` and, on `InMemoryRedis`, broadcast; a policy that lacks one fails
  validation), Redis also keeps the value for `FailSafeDistributedMaxStaleAge` past its expiry (default `FailSafeMaxStaleAge`, then 1 day), and a
  node that holds nothing of its own serves that copy when its generator fails. Redis then holds each key for its lifetime plus that window. Two things an application
  meets under it: with `EntryMetadataEnabled` on, `RefreshAsync` leaves such a value as it was and answers `false`, so write the value again to extend it, and a read is a
  transaction on the master (`MULTI`, `GET`, `PTTL`, `EXEC`) unless `ReadScriptsEnabled` is on. A miss that finds an expired copy reads it again
  on the master, one more round trip: one script on Redis 7 or later with `ReadScriptsEnabled` on, otherwise that transaction, so then the fallback needs `MULTI` and `EXEC`. `uipath.caching.fail_safe.served` gains the tag `source`,
  `local` or `redis`. With `SizeLimit`, the one limit covers the local entries and these values: a value takes its entry's size
  when that entry expires, at low priority, and a full cache does not keep it. Once a cache has used fail-safe, the local tier's statistics (entry
  count, hits, misses) include these values and their lookups, and a custom `IMemoryCacheFactory` cache receives keys that are not strings. Batch
  `GetOrAdd` and hash caches ignore it. On the Redis-only provider, each opted-in single-key caller reads on the master (one script, or the transaction where scripts do not run) after a generator fails and can serve the copy within its stale age.
  A zero `FailSafeMaxStaleAge` is refused at startup when it would set that window: `FailSafeDistributedEnabled` on and `FailSafeDistributedMaxStaleAge` unset.
  `FailSafeAllowStaleReads` opts single-key plain reads in to expired values from local memory on
  `InMemory` or from the confirmed primary copy on Redis-backed caches. `GetCacheEntryAsync` marks
  them with `IsStale`, and event `uipath.caching.fail_safe.stale_read` (tags `cache.name`, `source`; metric `count`) reports them at most once per source every 30 s. See [Resilience](docs/how-to/resilience.md#fail-safe) and
  [Stale values on plain reads](docs/how-to/resilience.md#stale-values-on-plain-reads).
- **Start-up warm-up.** At host start, `Caching:StartupWarmUp` runs the miss, local hit and Redis miss paths once, on a layered cache and a hash cache of its own, on reserved keys under `uipath-caching-warmup-`, so the first request does not compile them. The Redis hit and write paths, and the app's own value types and serializers, are still compiled by the first request. It runs in the application container only, not in named caching stacks. It sends at most four reads to Redis (one command each where read scripts run (Redis 7 and later), a read plus `PTTL` otherwise, and a resilience pipeline with retries can repeat a read), writes nothing there, and skips the Redis paths when the connection does not come up. `Background` (the default) runs it after host start, and host start does not wait for it. `BeforeReady` makes host start wait for it, at most 10 seconds, so a service behind a readiness check takes traffic only after it. `Off` skips it. The run stops at 10 seconds and on host stop, and a failure never fails the start. Its own caches send nothing to the app's telemetry or logs; the app's Redis tier counts the reads as its own. A Redis user limited to key patterns needs read access to `uipath-caching-warmup-*`. It runs only where the host starts hosted services. See [Settings](docs/reference/settings.md).
- **Scripted hash merges.** `Redis:ScriptedHashMerges` (off by default) sends a `HashReplace` write as one script in place of the transaction: one `EVALSHA` where the transaction sends `MULTI`, `HSET`, `HDEL`, `PEXPIRE` or `PERSIST`, and `EXEC`. The script sets the fields, removes the `_tags_` and `_version_` fields and sets or clears the expiration together or not at all, so the write stays atomic, with or without an expiration and with up to `HashFieldBatchSize` fields. On a local Redis 6.0, a write of one field followed by its removal allocated 3.8 KB on the client against 6.9 KB, and a miss that loads and writes five fields 6.4 KB against 9.9 KB. The connection's user needs `EVAL` and `EVALSHA`; a server that refuses the script gets that write and every later one as the transaction, with one warning. One difference: a merge into a key that holds another type fails and changes nothing, where the transaction answers `true` and gives that key the expiration of the write. A write with `KeyReplace`, a fill, a counted write and a traced write keep the transaction, and the script wins over `PipelinedHashMerges` when both are on. See [Scripted merges](docs/how-to/hash-cache.md#scripted-merges).
- **Pipelined hash merges.** `Redis:PipelinedHashMerges` (off by default) sends a `HashReplace` write that carries an expiration as one `HSET` and one `PEXPIRE` in a pipeline, with no transaction around them: two commands where the transaction sends `MULTI`, `HSET`, `HDEL`, `PEXPIRE` and `EXEC`. For a cache that adds single fields often, a merge of two fields on a local Redis allocated 1.8 KB on the client against 3.9 KB, used about half the client CPU, and took 1.4 µs of server time against 2.1 µs. The two commands are not atomic: when the connection fails between them, a hash the write created stays without an expiration until the next write. The write leaves the `_tags_` and `_version_` fields as they are, and the router refuses the setting on its own stack. A write with `KeyReplace`, a merge with no expiration, a write of more than `HashFieldBatchSize` fields, a fill, a counted write and a traced write keep the transaction. See [Pipelined merges](docs/how-to/hash-cache.md#pipelined-merges).

### Changed

- **A layered string cache with broadcast keeps one observer on a topic for all its local entries, not a change token per entry.** Each local entry of a cache over a shared tier had a change token and a subscription to the topic of its own: 11 objects and about 600 bytes beside the entry. The cache now joins a topic once, with its first store under it, and looks the key of an event up in the local tier; an entry gets a token only when an event arrives for it. With 20,000 entries (`entrysize` in the benchmarks project) a local entry retains 395 bytes in 4 objects where it retained 1,002 in 15, the same as with broadcast off, and with `FailSafeEnabled` 786 bytes in 11 objects where it retained 1,297 in 19. A local hit takes about 115 ns where it took 140, and 126 where it took 154 with fail-safe, since the memory cache has no token to check; a store allocates about 800 bytes less. A removal, a peer's write or lost events that arrive at any moment of a store are applied as before. The store reads a counter of its key where its token joined the topic, and commits under a lock only while the counter stands; the observer moves the counter under the same lock before it looks the key up. So the store is dropped, or the lookup finds the entry and takes it out. What differs: a store that an event for its key overtakes is dropped with what the key held, so the next read is a miss also where a peer's write used to be handed to the refresh of the older entry, and so is a store that two or more events for other keys of its counter (one of 1,024) overtake. The cache hears every event of its topic and looks each key up once; with `TrackStatistics` these lookups count as hits and misses of the memory cache. Lost events walk the keys of the local tier once for each topic. An event for an entry that has expired and has not left the memory cache yet now counts as one for a key with no local entry: it no longer schedules the repeated removal of `RepeatInvalidationAfter`, and with `ReadFrom` set to `Replica` it no longer starts `RedisCacheOptions.MasterReadWindow` for the key, so a read right after it can refill the local tier from a lagging replica. The Trace line `Waiting for message` is no longer written for these entries. Hash caches, entries read from a frame with a stale window, and caches with a custom memory cache, entry factory, change token factory or topic keep a token per entry.
- **A read of a whole hash sends a `PTTL` and an `HGETALL`, not a script.** On Redis 7 and later the read script made the server copy every field once more, which slowed the read of a large hash. The two commands go out together, still one round trip. They are not atomic: a key that expires between them is a miss, and a key written between them can have more time left than the entry says, or read as one without a TTL. A hash of more than ten times `HashFieldBatchSize` fields is still read by `HSCAN` pages with `ReadScriptsEnabled` on, now from a node's second read of it: the first one is an `HGETALL` and learns the size. String reads and fills keep their scripts.
- **A batch read of a Redis-only cache allocates less.** `TryGetAsync(keys)` of an `ICache<TKey, TValue>` takes its answers from the read by position, with no array of pairs, no dictionary to match them by name and no second async frame, and an `MGET` of keys that need no split by slot, as on any server that is not a cluster, is sent without grouping them. A read of two short values allocates 1.0 KB on the client against 2.7 KB, and one of eight 2.5 KB against 4.9 KB; the client's own `MGET` of two keys takes 0.6 KB of that. `GetAsync(keys)` and the batch writes gain from the second part. A stored value under 19 bytes is no longer copied to check it for a tombstone.
- **A local hit by key is answered before the miss is prepared.** `GetOrAddWithExpirationAsync` by `CacheKey`, with or without state, reads the local tier first, as the span overloads do: a hit no longer builds the entry options, draws the write deadline or looks for a cooling fail-safe value. Under the default key strategy a `CacheKey.Verbatim` key, or a key of a casing other than the default, is found by the first local read too, so a hit of `GetAsync`, `GetOrAddAsync` or `GetOrAddWithExpirationAsync` by such a key allocates nothing and binds no state. When an entry and a cooling fail-safe value of one key both exist, the entry is returned, as the other overloads already did.
- **Removing a hash that is not there answers `true`.** `RemoveAsync` of a hash cache answered `false` for an absent key as well as for a failed command. It now answers `true` once Redis answered, as the string cache does, so `false` means that the removal was not confirmed. `RemoveManyAsync` no longer lists an absent hash as failed. A `SetAsync` of a hash that ends as a delete, with a deadline in the past or with no fields, answers the same way, and the layered cache then tells its peers even when Redis no longer had the hash. For a deadline in the past the peers are told of a removal, not of a write, so one with `RefreshLocalOnPeerWrite` drops its copy at once. The set cache of `UiPath.Caching.Queue` answers its `RemoveAsync` the same way. To learn whether a hash or a set exists, use `ContainsAsync`.
- **`SetAsync` of a null reports a removal that did not run.** With `CacheNullValues` off, a null is written as a removal. `SetAsync` answered `true` even when that removal failed or an open circuit dropped it; it now answers `false`, as for a value that was not stored.
- **A hash cache no longer throws when a value cannot be serialized.** `SetAsync` logs the failure and returns `false`, and `GetOrAddAsync` returns the generated fields without storing them, as the string cache already did. What is stored stays. The conditional writes (`SetFieldsIfFieldEqualsAsync`, `RemoveIfFieldEqualsAsync`) still throw.
- **Cache key names are composed and matched through one internal key composer.** The separator, whether the cache part leads or trails the name, the hash tag of a sharded name, the casing and the glob escaping of a cache key name now live in one place, and a key strategy reports its layout to it. The keys every built-in strategy writes are byte for byte what they were, so no stored key name changes. The instance move's ownership, overlap and stream namespace checks (the stream maintainer patterns, the library prefix ownership of a registered cache key, the owned library prefixes of a side and the split of a standard key format) read the layout instead of assuming a leading prefix and a one character separator, so they hold for a separator other than a colon and for a trailing cache part. The move's own records keep their fixed form, and so do the keys that spell a colon out (
- **An instance move runs on a server that loads modules, such as every Redis 8.** The inventory refused any server whose `INFO modules` listed a module, with `inventory_native_types_unverified`, so no move could start on Redis 8, which always loads `vectorset`. It now reads the type of every key as before, and an owned key of a type no cache stores counts as invalid and blocks the start. A foreign key of a module type is listed like any other foreign key.
- **The router's streams keep fewer entries by default.** The router's own streams, and those of an instance move's source, now trim at about 2,048 entries (`MaxLength`) instead of the library default of 32,768. A busy router stream measured about 12 MB at the old bound. Its events are key names, and a node that falls behind the trimmed window reports missed events and clears its local tier for that cache. Set `Broadcast:RedisStreams:MaxLength` in the router's configuration section, or call `UseStreamMaxLength`, to change it; the builder method wins over the setting. The library default and the application's own streams are unchanged. A router with `UseDirectPeerTopics` keeps the old bound unless a length is set, since it also writes the streams the direct caches read. See [router settings](docs/how-to/router.md#router-stream-length).
- **Breaking: a routed cache call no longer throws for a store that cannot answer or for a key move.** `Get`, `Contains` and every `GetOrAdd` of a routed `ICache<T>` and `IHashCache<T>` no longer throw `CacheUnavailableException`: a read with no answer is a miss, and `GetOrAdd` runs the factory once, returns its value and stores nothing. Before, the call failed and the factory did not run. While a group's keys move, `RefreshAsync` returns false and `SetIfChangedAsync` reports `Failed` instead of throwing `NotSupportedException`, and a hash write or refresh that carries metadata the in-place format cannot hold returns false. A cache call after the router stopped answers a miss, the factory's value or false instead of throwing `ObjectDisposedException`. An unexpected error of a store step is answered the same way. While the source instance is down, at most 64 origin loads run at once per node, across the caches of the group. A load over the cap waits for a slot for up to the router's source timeout (`UseSourceTimeout`; by default the source client's timeout with `UseSourceConnection`, at most 30 seconds, else 30 seconds), then runs. A value the store did not take during a move is kept in the local tier up to `LocalCap`, for caches with an origin that are subscribed to peer events. New counters: `uipath.caching.router.fill_dropped`, `uipath.caching.router.client_fault`, `uipath.caching.router.origin_over_cap` and `uipath.caching.keymove.member_refused`. `ClearAsync`, `SetMetadataAsync`, set caches and the members a source route refuses throw as before. See [what a call answers during a move](docs/how-to/key-move.md#what-a-call-answers-during-a-move).
- **Faster host start.** `AddCaching` starts a background thread that compiles the library's start methods while the host builds its container, on hosts with two or more cores and a JIT. The AppContext switch `UiPath.Caching.DisableStartupPrecompile` turns it off. Registration and start also skip work an app does not use: flavor sections are not bound when `AddCaching` gets no configuration, and a memory provider with broadcast off no longer constructs a registered `ICacheEventFactory` or `IChangeTokenFactory`. See [settings](docs/reference/settings.md#caching-cacheoptions).
- **The key mover's adaptive rate rises every 10 seconds by default.** `KeyMove:Mover:IncreaseInterval` is now `00:00:10` (was `00:01:00`), the same as `EvaluationInterval`, so the rate rises by `IncreaseStep` at each green reading while the unit moves keys. One halving now recovers in about 75 seconds instead of about 7 minutes, so an amber reading every few minutes no longer drives the rate down to its floor. Set `IncreaseInterval` back to `00:01:00` for the old pace.
- **Key mover widths are wider by default.** The mover moves up to 32 keys of a batch at the same time (was 16), the instance mover up to 64 (was 16), and the dry run probes up to 128 keys of a scan page at the same time (was 32). A width sweep on a 16 vCPU Azure VM picked these. At the default pace the adaptive rate still caps throughput, so a wider setting helps once the rate rises.
- **Key move ships in `UiPath.Caching.Migration`, not in `UiPath.Caching`.** Its public types move to the namespace `UiPath.Caching.Migration.KeyMove` (was `UiPath.Caching.KeyMove`), so a `using UiPath.Caching.KeyMove;` becomes `using UiPath.Caching.Migration.KeyMove;`. The meter keeps its name `UiPath.Caching.KeyMove`. An app that uses key move calls `RouterBuilder.UseKeyMove`, so it already references the Migration package. An app on a 4.0.0 preview updates both packages together.
- **Behavior change: apps with a Redis provider open the Redis connection at host start.** The start-up warm-up (`Caching:StartupWarmUp`, default `Background`) reads through the connection in the background after host start, so the connection and its auth set-up (an Entra token, for example) now run at start. Host start does not wait for them. Before, the connection opened on the first cache command unless `RedisConnectionOptions.WarmUpOnStart` was set. Set `Caching:StartupWarmUp` to `Off` to keep the lazy connection.
- **Behavior change: Redis Pub/Sub broadcast is on by default.** `RedisPubSubTopicOptions.Enabled` now defaults to `true`, so an app that calls `AddBroadcast` or `AddInMemoryRedis` opens a pub/sub subscription at start, next to Redis Streams, and both `InMemoryRedis` flavors are available. Set `Broadcast:RedisPubSub:Enabled` to `false` to keep the old behavior.
- **`RedisCacheOptions.ReadScriptsEnabled` is now on by default.** A benchmark showed read scripts use 3-6% less CPU on a warm read sweep and 6% fewer Redis commands per request. A `GetOrAdd` miss fill keeps its `SET NX` per key, a batch in one flush per slot, since a script costs the client and Redis more. A fill under a policy that keeps an expired copy in Redis (`FailSafeDistributedEnabled`) sends one script (`EVAL`/`EVALSHA`, on Redis 6 too, no version gate) per key, since a refill there meets the expired copy and its `SET NX` would lose. The option also turns on the `Serializer.MigrateOnRead` rewrite script and the write replay script. Set `Caching:Redis:ReadScriptsEnabled=false` to keep the `GET` and `PTTL` pair. A server that refuses scripts still switches to `GET` and `PTTL` for good, with one warning, as before; a fill falls back to `SET NX` the same way, and a first fill script the server replies to with an error counts as a refusal, unless the reply is transient (`LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`).
- **An atomic read on the primary is one script instead of a five-command transaction on Redis 7 and later.** This covers the single-key snapshot read, which a migration router uses for its point reads, and the single-key fail-safe read of an expired copy. A batch read on the primary, the read of a fill's winner under a remove tombstone, and the hash cache still use the transaction, so an ACL must still allow `MULTI` and `EXEC`. The script is read-only (`EVAL_RO`) and is sent to the primary. The transaction (`MULTI`, `GET`, `PTTL`, `EXEC`) remains the fallback when the server is older than Redis 7, `ReadScriptsEnabled` is off, or the server refuses scripts. In one load test, about 600 such reads a second accounted for about 2,400 commands a second beyond the reads themselves.
- **Breaking: a key move source Clear needs an attestation.** A cache whose in-place source is moved by a key move now clears that source only after `KeyMoveBuilder.AttestSharedSourceFence()`, which attests that every writer of the source takes its shared clear fence. Without it `ClearAsync` throws `NotSupportedException`, where it cleared before while the move was idle. The library cannot see older or unadvertised writers, so it no longer assumes they fence. See [Behaviour](docs/how-to/router.md#behaviour).
- **A peer refresh allocates less per batch.** The refresher reuses one list for its batches, and reads a batch whose keys share one policy without grouping or copying it. A local probe of a peer batch write measured about 800 to 1,600 fewer bytes per refreshed key.
- **StackExchange.Redis 3.5.0.** The package floor rises from 3.4.35 to 3.5.0, which brings RESPite 3.5.0. Its other dependency floors are unchanged.
- **Breaking for a project that pins `Microsoft.Extensions.*`: the floor is 10.0.16 on net10.0 and 11.0.1 on net11.0.** Both fix GHSA-jhxf-6qff-p2jg and GHSA-mr7c-36pq-2g89, and 3.1.5 is already on 10.0.16. A project that pins the family lower, directly or through central package management, fails restore with NU1605 or NU1109 (detected package downgrade). Raise its pins to 10.0.16 or later on net10.0, and to 11.0.1 or later on net11.0.
- **A reauthentication drop is not reported as a connection failure.** When `ReauthenticateAsync` recycles a connection to pick up new credentials, StackExchange.Redis raises `ConnectionFailed` with `ConnectionFailureType.Reauthentication`. It is tracked as `Redis.Reauthentication`, like a maintenance handoff, and still raised to subscribers of `OnConnectionFailed`.
- **`AppShortName` is now `KeyNamespace`.** The old property and the `Caching:AppShortName` key still work in 4.0.0 and are removed in 4.1.x. A configuration that sets both to different values fails at startup.
- **`pm` is a reserved Redis keyspace.** The planned-maintenance probe now writes under it. An app that already uses `pm` as its own reserved keyspace or distributed-cache differentiator fails at startup and must rename it.
- **A value generated after a failed Redis read is not written to Redis.** `GetOrAddAsync`, `GetOrAddWithExpirationAsync`, `GetOrAddResultAsync` and the batch `GetOrAddAsync` on `InMemoryRedis` used to treat a read that threw, timed out or was refused by an open circuit as a miss like any other: the generator ran and its value was written back, so a slow or saturated Redis took a write for every read it failed, each as large as the value. Such a read is now a miss Redis did not confirm, and the generated value is kept in the local tier only, for `LocalMaxExpirationDisconnected` (30 seconds by default, or the policy's `LocalExpirationDisconnected`), as it is while Redis is disconnected. Callers in that time reuse the local copy, and the next read after it asks Redis again. A batch decides per key, so on a cluster only the keys of a slot whose read failed are kept locally. A key Redis answers as absent, and a stored value that cannot be deserialized, are written as before. The local copy is not kept when the key is written or removed while the generator runs. Under a distributed lock the read under the lock decides, and a fail-safe value that arrives after `FailSafeTimeout` is kept locally too. A read under `FailSafeAllowStaleReads`, and hash caches, still write after a failed read. Nothing to configure; a service that counted on the write-back to fill Redis after one failed read now fills it on the first read Redis answers. See [Concepts](docs/concepts.md).
- **No fallback layer without a circuit breaker.** The resilience fallback answers only a broken circuit, so a pipeline without a breaker (`DurationOfBreak` zero or `ExceptionsAllowedBeforeBreaking` 1 or less) no longer adds it. Each Redis call skips one async layer (about 560 B per read). A `ResiliencePipelineFactory` subclass that adds its own breaker in `GetBuilder` while the built-in one is off now sees `BrokenCircuitException` from it: add a fallback in the override, or turn the built-in breaker on.
- **Lighter change tokens.** A locally cached entry with broadcast invalidation keeps 3 fewer objects alive (about 160 B): its token holds the first change callback inline and creates its notification lock only when notified, and a key with one token stores it without an array. Behaviour is unchanged.
- **Cheaper memory-only writes and removals.** A cache with no distributed tier now stores and removes locally in the calling frame, with no inner write, ordering turn or extra state machine, and a batch miss no longer hashes a key for the factory timeout event unless a timeout is set. Behaviour is unchanged.
- **Tagged Redis hashes miss on full, entry, and named-field reads.** Named reads include `_tags_` in the same Redis command. `GetOrAddAsync` replaces a tagged hash on fill, and a `HashReplace` write clears the marker while merging fields, so subsequent reads can see the hash. `GetItemAsync`, `GetMetadataAsync`, and `ContainsAsync` can still see data or presence because their Redis commands do not inspect the marker.

- **Breaking: in-memory `TrackStatistics` now defaults to `false`** on `InMemoryCacheOptions`, `InMemoryRedisCacheOptions`, `InMemoryQueueCacheOptions` and `InMemoryRedisQueueCacheOptions`. The local tier's hit and miss statistics and the memory cache metrics are no longer published unless the app sets `TrackStatistics=true`; counting them cost a counter update on every operation.
- **Breaking: `RouterBuilder.UseBypassWhen` takes an async flag and polls it.** The signature is now `UseBypassWhen(Func<CancellationToken, ValueTask<bool>> flag, TimeSpan? pollInterval = null)`. The router reads the flag in the background every 2 seconds by default and every call reads the cached value, so no call waits on the flag service. A flag whose read fails keeps its last value; one never read, because the first read failed or has not landed when the router starts, counts as bypass with reason `bypass_flag_error` until a read succeeds. Replace `UseBypassWhen(() => flag)` with `UseBypassWhen(_ => ValueTask.FromResult(flag))`, or pass your flag client directly.
- **The circuit breaker defaults are 200 calls and a 10 s break** (were 500 and 1 minute). `ExceptionsAllowedBeforeBreaking` is the minimum number of calls in the 30 s window, and the breaker opens when 10% or more of them fail; at 500 a process with fewer calls than that never tripped. Replayed against production Redis traffic, 200 cut more timeouts during a sustained outage and opened on no rollout or normal-traffic window, and a 10 s break added fewer source-of-truth loads per timeout it cut than 1 minute and recovers within seconds. Apps that set both values are unchanged. The resilience docs now describe the failure-rate breaker.

- **`IEventSourceMatcherProvider` is removed.** `CreateSourceMatcher` is now a member of `IEventFormatterProxy<T>`, so a custom formatter implements it (return null when it cannot tell the source).
- **Breaking: `IResiliencePipelineFactory` is removed.** `AddResilienceStrategies` registers `ResiliencePipelineFactory` as itself. Resolve `ResiliencePipelineFactory` instead, and register a subclass that overrides `Create` or `GetBuilder` as `ResiliencePipelineFactory`.

- **`IProfilingSessionCommandReader`, `ProfilingSessionCommandReader` and `ProfileInfo` are removed.** The Redis profiler reads its sessions itself, and `IProfiledCommandProcessor` stays the way to change what each profiled command reports.

- **The server version is a hint, not a gate.** Redis-compatible servers misreport it (Valkey always reports `7.2.4`, Dragonfly `7.4.0`, Kvrocks `7.0.0` or `4.0.0`). A cache no longer sends `EXPIRETIME`, so a server that lacks it serves every read. `RedisStreamHealthMaintainer` stops trimming by `MINID` after one refusal (unknown command, `NOPERM` or `syntax error`) and logs one warning; other errors propagate as before. A consumer group that already exists is recognized by its `BUSYGROUP` code whatever text follows it, and a missing stream by `no such key` with or without the `ERR` prefix.

- **`ICache` and `ICache<T>` gain abstract members** (`TryFillAsync`, `SetIfChangedAsync`). **Breaking** for every type outside the library that implements `ICache` or `ICache<T>`: custom caches, wrappers and decorators, and hand-written test doubles must add them, and the code stops compiling until they do. A mock library's loose mock answers `default`, which is `Failed`. Until they are added, a fill can be `GetOrAddAsync` with a value lambda, and a conditional write `GetOrAddAsync`, a compare, then `SetAsync`.

- **Concurrent miss fills of one key agree on one stored value.** The write after a `GetOrAddAsync` miss (in the foreground and under `BackgroundDistributedWrite`), a late fail-safe store, each key of a batch (one pipelined call per cluster slot, the keys independent) and a hash cache's whole-hash fill now write only if the key is absent, with no event, as `TryFillAsync` does. The inner write of such a fill is reported in dependency telemetry as `TryFillAsync` where it was `SetAsync`. A call that loses gets the stored value, and the value its generator made is discarded: two nodes that miss at once with generators that differ now return and keep the same value, where each used to keep its own until its local lifetime ended. A cached null a peer stored counts as a stored value. With scripts off (the default) a win is one command and a loss is one more, an atomic read; a stored value no serializer reads is still replaced, but only while it is still the bytes the fill read (a hash: the fields it read), so a write or removal that landed since stands. A write that timed out after it landed, or was retried, can no longer overwrite what another node stored since. Under `BackgroundDistributedWrite` the local copy held ahead of the write is replaced by the stored value when the write loses. A `GetOrAddAsync` over a hash with `HashCacheSetOption.HashReplace` now means fill only if the key is absent: the generated hash is never merged into a hash a peer wrote, and a hash too large for one transaction is written to a staging key and renamed with `RENAMENX`. A hash fill whose transaction carries the new `EXISTS` condition costs one more round trip on a win (the client's `WATCH`); a hash fill with no fields, or whose expiration has passed, writes nothing and deletes nothing, since a peer may have stored the key meanwhile. A fill is checked for a change of its key just before its command, so only a change that lands after it can still be overwritten by it.
- **A fill whose key was written or removed while its generator ran is not stored or kept.** Each fill, a hash fill included, watches its own key from before the generator until its local keep, which for a `BackgroundDistributedWrite` fill is after its queued write has been checked: a local `SetAsync`, `RemoveAsync`, `TryAddAsync` or batch write of the key, a peer's event for it, a topic invalidation or a subscription gap marks it superseded, and the generated value is then returned to its caller and neither written nor kept locally: the fill sends no `SET NX` at all, where a literal NX fill would still have written an absent key, so a key a `RemoveAsync` has just deleted is not resurrected by it. Hash fills carry the same flag. Unlike the stripe counter that guards read fills, the flag is per key, so an unrelated key does not refuse it. Counted in `uipath.caching.background_write.fill_refused` with `reason` `superseded`. A fill that is kept locally after its write is refused the same way. A custom `ITopic` that delivers events after the keys' tokens narrows the protection to the local writes.
- **A rehydration's store compares against what its adoption read saw.** When the distributed tier is the library's Redis cache, the value a rehydration generates is written only if the key still holds the bytes the adoption read found (or is still absent, and a key that is gone when the compare loses is filled if it is still absent); a write that landed meanwhile stands, is kept locally, and is not overwritten or announced. A rehydration whose adoption read failed or timed out fills only an absent key. Batch rehydration and hash rehydration still write over the key.
- **A call whose token is cancelled reaches its caller instead of being answered as a Redis failure.** The Redis string and hash caches, the distributed lock and the topics' `PublishAsync` rethrow the `OperationCanceledException` of a cancelled token without a warning, a failure event or a hit or miss count; before, a read answered a miss and a write, remove, refresh or publish answered `false` (a lock acquire answered a no-op lease and reported itself unavailable), all logged as a Redis failure. `MultilayerCache` and `MultilayerHashCache` `Contains` and `Refresh` then throw for a cancelled caller where they answered `false`. Unchanged: `TimeToLive` and `ExpireTime` still answer a miss for a cancelled token, without a warning; the cleanup of an unreadable value after a read stays best effort and silent; `MultilayerCache` `Set` still answers `false` for a cancelled caller, now without a warning; a delete a cancelled caller ends mid-flight is still announced to the other nodes, and a cancelled batch set still drops this node's local copies, as when the write fails; `RedisCache.TryAdd` already threw; a timeout the library sets (request timeout, factory timeout, adoption read budget, peer refresh timeout) is classified by the code that set it, as before; the health check rethrows a cancelled token, which the health check service reports as unhealthy past its own timeout and rethrows on host shutdown.
- **A cancelled set cache call reaches its caller too.** `RedisSetCache` `AddAsync`, `PopAsync` and `MembersAsync` rethrow the `OperationCanceledException` of a token cancelled before an attempt or between retries, without a warning or a hit or miss count; before, they answered `false`, no item or an empty set and logged a Redis failure. A command in flight is not stopped, since StackExchange.Redis commands take no token: only a resilience pipeline that observes the token itself ends the call then, as the built-in read pipeline does for `MembersAsync`. The other set cache calls already threw. A count pop that meets a value the serializer refuses logs it once and answers the readable items, where it answered none. Unchanged: a single pop or a members read logs such a value and answers no item; such a pop or read now counts as a hit. The hit and miss duration of a pop or members read no longer includes deserialization, which now runs after the timer stops.
- **The two queue options types share a base class.** `InMemoryQueueCacheOptions` and `InMemoryRedisQueueCacheOptions` derive from the new `MultilayerSetCacheOptions`, which holds the settings both had. Their names, defaults and configuration sections are unchanged, and code that uses them compiles as before. Reflection that asks only for the members a type declares itself no longer finds the settings on the two types.

- **A connector that prefixes its keys keeps the one-command entry and doorbell.** Since 3.1.1 such a connector sent the `XADD` and the doorbell as two commands, on the belief that the script could not prefix its channel. The script's channel never needed the key prefix, since the subscription has none. Only a multiplexer `ChannelPrefix` now turns the script off, and a reconnect to a multiplexer without one turns it on again.

- **`NotifiedPollInterval` defaults to 1 s, was 5 s.** A doorbell lost while its subscription still looks live now costs up to 1 s instead of 5 s. An idle topic costs about 4 server-executed commands a second per process at 1 s, against 0.8 at 5 s and 15 at 250 ms. Set `NotifiedPollInterval` to `0:00:05` for the previous cadence. An app that sets `NotifiedPollInterval` or `PollInterval` keeps its values.

- **`GeneratedValue<T>` equality and `ToString` include `SkipFailSafe`.** Two values that differ only in it are no longer equal.

- **A value serializer declares its format ids when it is registered.** `AddValueSerializer(name, formatIds, factory)` checks the ids at the call: `0x01`-`0x0C` (except `0x09` and `0x0A`), `0x10`-`0x1E` or `0x100`-`0x1FF`, one header length, none claimed twice, and a failing call registers nothing. The serializer's `FormatIds` must then equal them as a set, with no id repeated, or the registry build throws an `InvalidOperationException` that names both lists. Any serializer can claim an allocated id listed in the [format id table](docs/reference/format-ids.md). The library reserves `0x0E` for the entry frame and `0x0F` for a remove tombstone. The core names no serializer package: `MessagePackFormats` in `UiPath.Caching.MessagePack` holds `Value` (`0x02`), `ValueLz4` (`0x03`), `Event` (`0x02`) and `ValueIds`. A body that starts with any format header byte, not only `0x02`, `0x03` and the consumer ids, counts as a format this node cannot read: a Pub/Sub or stream event with such a first byte is a topic loss instead of being skipped. `ICacheValueSerializer` documents that `Serialize` must be deterministic.

- **A peer drops its local copy on a refresh event.** On an `InMemoryRedis` cache, a node that receives another node's refresh or metadata update for a key it holds no longer renews its local copy with the expiration the event carries, which Redis may not have accepted. It drops the copy, and its next read of the key takes the value and its expiration from Redis. That costs one Redis read per node that held the key and reads it again, and the dropped copy takes its `ETag` and `LastModified` validators with it. The `InMemory` provider and the hash caches renew the copy as before.

- **A custom entry factory makes the miss entry of an entry read only on a miss, after the Redis read.** An entry read on the Redis tier (`GetCacheEntryAsync`, and the read of the shared tier under `InMemoryRedis`) used to ask `RedisCacheOptions.EntryFactory` for its miss entry before it sent the read, on every call. It now asks only when Redis returned no entry, so a factory that throws for the miss entry no longer fails a hit, and fails a miss after the Redis read, which is counted as a miss. A read is counted as a hit only for an entry that Redis returned, whatever `Found` of the factory's miss entry says. The built-in factory behaves as before.

- **A background write stores its local entry once.** When its Redis write lands, the entry it stored for the disconnected cap gets the normal local lifetime in place. It no longer stores the entry a second time, which saved about 0.9 KB per background write in a local probe. The entry keeps its change token and leaves at the same deadline, for the same reasons, as before. A custom `IMemoryCacheFactory`, or a cache over an inner tier that is not shared, keeps the second store.
- **The key move mover and the dry run start at 1,000 keys per second and 10 MiB per second.** Each Redis primary used to start at 100 keys and 1 MiB per second, so a default-pace move of 100k keys now takes minutes less. Set `KeyMove:Mover:StartKeysPerSecond` and `StartBytesPerSecond` to keep the old pace.
- **An instance move's mover keeps the key move mover's pace.** It used to move as fast as the servers allowed. It now reserves each key and its bytes against the `KeyMove:Mover` rates, with each group as one unit: the same start, ramp, floor and ceiling, node caps and live reload. The rate's pauses and schedule windows do not hold it, and it ramps only while the health read succeeds and no pause of the rate is in force, so when neither admin mode nor a script can read the health it stays at the start rates. Its memory headroom check still applies.
- **The key move mover no longer reads the move state for each key above 1,000 keys per second.** A pace shorter than 1 ms is carried, and a later key waits it out once it reaches 1 ms, so the rate holds within 1 ms. The mover used to read the state and renew its lease on every key.
- **The key move mover waits only while it is ahead of its rate.** A key that took longer than its share of the rate leaves the unit behind, and the next key starts at once. The mover used to wait its full share after every key, on top of the time the key took, so it ran below its rate. A key's share starts no earlier than the work of the key before it, so the rate and the node caps still hold over any second, and a unit that idles, pauses or is held after paying for a key gains no burst. This applies to the instance mover and the dry run as well.
- **The key move inventory leaves a large source to the mover while it copies.** While the group copies and the mover has not reported a finished pass, the next inventory of the group waits four times as long as the last one took, at least 30 seconds as before and at most 5 minutes. It still runs, so keys written to the old side after the switch are still caught while the mover copies, at most 5 minutes later than before. After the pass, and in every other state, the inventory runs as before.
- **Memory cache statistics are observed, and hits and misses are deltas.** When the telemetry provider supports observable instruments (`IObservableTelemetryProvider`), the memory cache size, entry count, `TotalHits` and `TotalMisses` are observable gauges and counters and no flush timer runs. On the `TrackMetric` path, `TotalHits` and `TotalMisses` now carry the change since the previous flush (sum them over a window); the first flush sends the total since the cache started, and a temporary drop in the totals (the memory cache's statistics can dip while a thread's counts are being folded in) sends 0 and does not lower the baseline; the observed counters never go down. The `CurrentEstimatedSize` metric is sent only when the cache tracks size, and every metric carries a `provider` tag next to `name`.
- **Stream statistics are observed and carry bounded tags.** The stream gauges are `Metrics.StreamLength`, `StreamConsumerGroupCount`, `StreamRadixTreeKeys` and `StreamRadixTreeNodes` per stream, and `StreamGroupLag`, `StreamGroupPendingMessageCount`, `StreamGroupEntriesRead`, `StreamGroupConsumerCount`, `StreamGroupLastDeliveredAge`, `StreamGroupConsumersMaxIdle` and `StreamGroupConsumersPending` per group. They carry the tags `stream` and `group` only: consumer names and message ids are dropped, and the consumers of a group are aggregated into `ConsumersMaxIdle` and `ConsumersPending`, which are left out for a group whose consumers were not read in that pass. When the telemetry provider supports observable instruments they are observable gauges, and a push-only provider still gets them through `TrackMetric`. A node reports only while its maintainer lease lasts and stops when the lease ends, including when it releases the lock after an error, so two nodes never report the same group at once; the gauges can be absent for up to one check period while no node holds the lock. The `group` tag is the node's source URI. The old `Stream`, `StreamGroup` and `StreamConsumer` metric names are no longer sent, and `Metrics.StreamConsumer` is marked obsolete.
- **Per-message and per-node values are gone from metric tags.** The topic read and write metrics no longer carry `SequenceNumber` (the value is unchanged), and `Metrics.FormatBlockers` carries a `kind` tag (`nodes`, `unaccounted_subscriber_channels` or `missing_subscriber_channels`) in place of the joined `nodes`, `channels` and `short_channels` lists, which stay in the logs. `unaccounted_subscriber_channels` counts subscribers no advertisement accounts for, and `missing_subscriber_channels` counts channels with fewer subscribers than the advertisements claim. The `Keys` tag of the hit and miss metrics is a bucket (`0`, `1`, `2-10`, `11-100` or `>100`) instead of the count. Update dashboards and queries that read these tags.
- **The OpenTelemetry event and exception counters carry only bounded tags.** `uipath.caching.event` and `uipath.caching.exception` keep `event.name` or `exception.type`, `CachingStack`, and the library tags whose values come from a fixed set (cache, topic and profile names, kinds, outcomes, reasons, booleans and type names). Every other property, such as cache keys, ids, timestamps, endpoints and messages, no longer becomes a counter tag; it goes to the current span, as an event named after the event on an activity that records data, and as extra fields of its `exception` event for an exception; the exception event is added only to a span that records data. The provider also has the observable instruments `uipath.caching.gauge` and `uipath.caching.counter`, for providers that implement `IObservableTelemetryProvider`. The guarantee covers the library's own events: an application's own event names and properties are the application's responsibility, and only `CachingStack` reaches the counter for an event the library does not know.
- **`Metrics.TransportReason` is a category and the text is `Metrics.TransportReasonDetail`.** The `Reason` tag of the `TransportChanged` event is one of `unsupported`, `refused`, `switch_failed` or `error`. The text that it used to hold moves to the new `ReasonDetail` tag (`Metrics.TransportReasonDetail`), which is not a counter tag (push-only providers still receive it).
- **A Redis Streams reader polls an idle stream less often while its doorbell is live.** A reader polled every `NotifiedPollInterval` (1 s) however quiet the stream was, so an application with many streams, such as a router with one per group, sent that many `XREADGROUP` a second per process with no traffic. Each poll that finds no doorbell and no entry of another node now doubles the next wait, up to the new `RedisStreamsTopicOptions.IdlePollInterval`. Unset, it is 5 s where the live cadence is longer than `PollInterval`, and no back-off where `PollInterval` is also the live cadence. A doorbell or an entry of another node brings the wait back to `NotifiedPollInterval`, and an empty poll after it doubles it again. Behaviour change: when a doorbell is lost on a stream that had been idle, the entry is read up to `IdlePollInterval` later instead of up to `NotifiedPollInterval`. Two unannounced entries with no doorbell between them still switch the reader to `PollInterval`, which also ends the back-off; until then each sparse entry can be up to `IdlePollInterval` late. Set `IdlePollInterval` to `NotifiedPollInterval` or less to keep one cadence. The wait stays within half of `FormatNegotiation.LivenessWindow`, so a short window does not hide a running reader from the node list.
- **A router group name with `+ @ = { }` fails registration, with or without a cutover setting.** Only a router with `UseCutoverWhen` checked group names, at router creation. Without one, such a name was accepted, although the node entry joins tokens with `+`, tokens use `=` and `@`, and Redis keys use `{}` as a hash tag. `RouterBuilder.Add`, `AddHash` and `AddSet` now throw `ArgumentException` for such a name. A name that worked before without a cutover setting, such as `tenant{1}`, now fails at startup; rename the group.
- **A cutover setting without `UseSourceConnection` logs a warning at router creation.** Without a source connection, the router's node entry is written over the application's Redis connection only. If that connection is lost for longer than the node's liveness window, the entry goes stale and the other nodes stop counting this node. A router that has a source client should pass `UseSourceConnection`; a router with an instance move or with no source on any cache does not get the warning.
- **The cutover gate counts the nodes of an older application build that read the application's streams.** A node on UiPath.Caching 3.1.x writes no node entry, so the gate could open while it still read the keys. For an application that registers a Redis Streams transport and has it and broadcast on, the gate now also reads the consumer groups on the application's stream keys: the keys `RedisStreamsTopicOptions.MaintainerSearchPattern` names or, when it is not set, the stream maintainer's default (from the application's `RedisStreamKeyStrategy`, else under its `KeyNamespace`, or the router section's) and the prefix its connector really prepends (both matched as they are written, byte for byte, with the glob characters before and after the stream name escaped; a key strategy that does not put the name in the key as it is written fails the listing until `MaintainerSearchPattern` is set), scanned with the router's node hash connection on every primary at once; a primary whose scan fails stops the scans of the others. The prefix is asked of the connector's database and never guessed: a probe that fails, or that answers no prefix while `KeyPrefix` is set, fails the listing, as does a cluster with no primary to ask. The probe's answer is kept for the connector's connection, so a connector that returns a new database object on every access is probed once; for a decorator that forwards `ExecuteAsync` unprefixed, give `MaintainerSearchPattern` with the stored prefix, which needs no probe. The stream of each topic that has a `RedisStreamKeyStrategy` of its own (`ConfigureRedisStreamsTopic`) is listed with them, and the keys are read as they are stored, byte for byte, so a stream that a given pattern matches outside the connector's prefix is read too, and so is one whose key is not UTF-8 text. The listing runs in a loop of its own, never inside a refresh pass: the groups are read once per refresh interval, the keys are listed again after half of `UpgradeHold`, 5 minutes at most (1 minute at most while no stream is found), and again before a switch is recorded (the gate reports `stream_keys_pending` meanwhile; a group that cuts over while a listing runs, or that withdraws or stops asking and comes back, waits for one that began after it did), and a listing is given up after `MaxViewAge`. Keys as old as `UpgradeHold` count as no listing. A group that a live router entry accounts for is not looked up (it is listed as read at that moment), and neither is a group with no consumer. A group a consumer read within `LivenessWindow`, that is not a group of the router's own stacks, and that no fresh router entry accounts for holds the gate as `stream_reader_without_router`, and the router logs the group names. A group of a named stack belongs to the node whose `as`, without its query string, its name starts with. Whose entry accounts is decided stream by stream: on the streams the derived pattern names, and on the stream of a topic that goes back to the default key strategy, only a router entry of the same application accounts for a group; on a stream that a given pattern or a key strategy of your own names, an entry of any application does, and one topic with a key strategy of its own changes nothing for the other streams. A departing entry (`left=1`) keeps accounting for its node's group until it ages out, so a stop or a scale-in does not close the gate; a read more than two refresh intervals later than the entry is another process's and holds the gate. A read is placed from the time its lookup answered, so a listing that takes long does not make it look older. The node list is judged first. With no listing yet, or one older than `MaxViewAge`, the gate is closed as `stream_readers_unreadable`; a gate that was open keeps its last listing until then. The gate's view now ages from the oldest read it rests on, not from the end of the pass, and a switch is not recorded on a view older than `MaxViewAge` (`view_stale`), counted from the start of the key listing, or on stream keys as old as `UpgradeHold`; both are checked again right before the switch is recorded, as is the listing the group waits for, which a group that withdrew or stopped asking meanwhile no longer has. On a server before Redis 7.2, where only a delivery resets a consumer's idle time, a group that is idle past the window still counts while the stream holds no entry past the group's last delivery. The router entry has a new `as=<id>` token, the application's own source identity (the lowercased source URI, which names its library advertisement and stream group), so an application stack's library advertisement is no longer `unattributed_node` when its router identity differs. `Cutover:IgnoreStreamReaders` (`true`) turns the check off (a value that is not `true` or `false` is logged and keeps it on), and `Cutover:IgnoredStreamReaders` (an array of group names) skips named groups; both are your word that those nodes read the new format. An application with no Redis Streams transport, with the transport (`RedisStreamsTopicOptions.Enabled`) or broadcast off, or with no `MaintainerSearchPattern`, no `RedisStreamKeyStrategy`, no `KeyNamespace` in its container or the router's section, and no topic with a key strategy of its own, skips the check, logged once at startup. See [Router](docs/how-to/router.md#cutover).
- **With `UseSourceConnection`, the router's node entry is written under the connector's key prefix.** A source database prepends nothing, and the node hash key did not carry `RedisCacheOptions.KeyPrefix` as the cutover records do. On a connector that prefixes its keys, the router wrote `caching:nodes` while its stack's library nodes wrote `<prefix>caching:nodes`, so the gates did not read the two together. The key now carries the prefix. A rollout that mixes an earlier 4.0.0 preview with this build has router entries in both hashes, so finish it before a cutover. A router with no instance move no longer prunes the unprefixed `caching:nodes` hash after that, so the entries the earlier preview wrote stay in it. Delete that hash once every node runs this build and nothing writes its nodes there any more. Keep it while an application with no key prefix uses that Redis, or while an instance move has this Redis as its source through a connector that adds no key prefix, because the move mirrors its node entries to the hash under the source connector's prefix. `KeyPrefix` must name the prefix the connector prepends, as it must for the cutover records. Afterwards the hash without the prefix can be deleted, once no other application on that Redis writes its nodes there.
- **With an instance move, `UseSourceConnection` no longer carries the router's node entry.** The database that `UseSourceConnection` returns belongs to the old client, which in an instance move is on the move's source instance, while the library's connection is the destination. The router's node hash, its cutover records and its stream reader check were wired to that source database under the destination's key prefix, so the destination had no router entry and the prefixed hash on the source could show up as a foreign key in the move's start gates. They now go through the library's connection, which adds its own prefix; the router's entry on the move's source instance is unchanged. The entry is therefore not kept while the library's connection is down. A router without an instance move is unchanged. With an instance move, `UseSourceConnection` still sets the default source timeout. The delete of other versions' in-place keys never runs for a cache of the move, which has no versions; a versioned cache of a group outside the move still deletes through this database. Delete a `<KeyPrefix>caching:nodes` hash left on the source instance by an earlier 4.0.0 preview, once no other application on it writes its nodes there. Upgrade note: a router with `UseSourceConnection` writes the durable switch records (`{prefix}mg:{app:group}:sw`) through the source connection, and with an instance move that connection is on the move's source instance. The router now reads the records on the destination, so a switch that was recorded on the source instance is no longer seen there, and a cutover setting that is off can reopen the source path for that group. Two deployments are affected: one that ran an earlier 4.0.0 preview with an instance move and `UseSourceConnection`, and one that recorded a switch with `UseSourceConnection` and turns an instance move on afterwards. Before the first node starts with this build or with the instance move, copy each switch record from the source instance to the destination. The name after the prefix, `mg:{app:group}:sw`, stays the same, and the prefix is the destination's key prefix, which can differ from the source's. Keep the cutover setting on for those groups until every node runs it. The setting alone is not enough: a node whose first read of the setting fails resolves the group from the record, and with no record on the destination it would reopen the source path. Remove the old `mg:...:sw` keys on the source instance afterwards. Do not roll this build over an earlier 4.0.0 preview that ran an instance move with `UseSourceConnection` while a format switch can happen: the nodes of that preview advertise and read their streams on the source instance only, and this build counts the readers on the destination. Upgrade every node first, then allow the switch.
- **In an instance move, a slow write of the router's node entry on one instance no longer delays the refresh of the entry on the other.** The router writes its node entry to the destination and to the move's source once per advertisement interval. The time a write or a prune took was added to the wait, unless a cap of one interval ended it. With a 15 second interval, an instance that answered after 10 seconds left 25 seconds between two refreshes of the entry on the other instance, and a short liveness window could count that entry as stale and hold the move's gates. The time a pass takes now comes off the next wait. Without an instance move nothing changes.
- **The router merges the removals of one cache that arrive while an entry is being sent into one stream entry.** An application that removes a tenant's keys together used to put one entry on the cache's router topic for every key. A removal that finds nothing being sent is published at once, on its caller, as before; the removals that arrive while it is in flight now share the next entry, so a burst costs its first key and one entry per round after it: at most 128 keys or 16,384 characters of keys per entry, and at most 8 full entries and the one being filled waiting for a cache, after which a removal is published alone at once, as before. A lone removal is the same event as before, and a key that is already waiting is sent once. A merged entry is a topic invalidation that names its keys, so a node that reads it evicts those keys and keeps the rest of the cache. The direct peer topics, the topics of other versions and the instance move are unchanged. A node on an older 4.0.0 preview that reads a merged entry clears that cache's local entries, because its topic reports every invalidation as missed events. That is correct, but its next reads go to Redis again, so finish the rollout before you judge the local hit rate. See [Router](docs/how-to/router.md#merged-removals).

### Added

- **`UiPath.Caching.MessagePack`, a MessagePack value serializer.** `AddMessagePackSerializer()` registers it as `messagepack`, and a policy opts in per policy with `Serializer.Write = "messagepack"`; every other policy keeps writing JSON. It writes format id `0x02`, or `0x03` when the value's MessagePack bytes reach `CompressionThresholdBytes` (default 1024) and LZ4 compression makes them smaller, so an incompressible value stays `0x02`; LZ4 comes from `MessagePack.LZ4`, which runs on native libraries for x64 and arm64. The default options are MessagePack's defaults for untrusted data plus contractless, and `SerializerOptions` replaces them. A value with a null in a member declared non-nullable cannot be written (the cache logs it and does not store the value), and a stored value with one, or without a required member, is a miss; the resolver's `ValidateNullableAnnotations` and `ValidateRequiredMembers` turn that off. `MaxDecompressedBytes` defaults to 64 MiB: deserializing can allocate several times the decompressed size, so size it to available memory. A tuple or custom struct used as a dictionary key hashes with its own `GetHashCode`. Register it on every node and finish that deploy before any policy writes it, since a node that cannot read the format misses and regenerates the value. Like JSON, contractless MessagePack writes property names, so renaming or retyping a property silently loses that data for values written before the change; `[MessagePackObject]` with `[Key]` avoids that. The package accepts MessagePack `[4.1.2, 5.0)`; an app that also loads a library built against MessagePack 2 or 3, such as the SignalR Redis backplane, cannot use it yet. See [MessagePack](docs/how-to/extending.md#messagepack).
- **A seam for value serializers.** `ICacheValueSerializer` and `CacheValueFormats` define a buffer-based serializer whose output starts with a one-byte format id, `AddValueSerializer(name, formatIds, factory)` registers one by name, and `CachePolicy.Serializer` (`Write`, `Read`, `MigrateOnRead`) names it per policy. `AddValueSerializer` throws at the call, and registers nothing, for a name used twice on one builder, for `json`, or for ids that are outside the allowed ranges, repeated, of mixed header lengths or already claimed by another serializer. A policy that names an unregistered or blank serializer, has an empty `Read`, or writes a format its `Read` leaves out fails with an `OptionsValidationException`; these are checked when the policy factory is first resolved, on first cache use rather than at host start. A custom `ICachePolicyFactory` whose policy names an unregistered serializer fails the same way when the Redis provider builds its cache. Serializers the container created are disposed with it, through `DisposeAsync` when they only implement `IAsyncDisposable`, so a factory must return a new instance rather than one resolved from DI. A policy that sets `Write` makes `RedisCache` and `RedisHashCache` write their values, hash fields and hash metadata with that serializer, and every read picks the serializer by the format id, whatever the policy writes. A value in a format no registered serializer owns is a miss, counted in `uipath.caching.serializer.unreadable` and removed only if the key still holds the bytes that were read, so a newer value written in between survives; a hash with such a field misses whole and is left in place. A value whose registered serializer throws is a logged miss and the key stays, like one that is not headered and fails to parse as JSON, because the bytes may be good for another version of the type during a rolling deploy; this departs from the design spec, which removed it, and an `OutOfMemoryException` from its payload is never swallowed, while one from a value with no header (JSON) is a logged miss as it is with no serializer registered. `RedisHashCache.TryDecodeFields` now treats any exception except `OutOfMemoryException` as a refresh, since a registered serializer can throw any type, where it caught four. A node with no serializer registered logs the `JsonException` and keeps the key. A policy passed to a single call that names an unregistered serializer throws `OptionsValidationException` before anything is written. The reader only looks for a header with the default JSON serializer or under a policy whose effective `Write` is a serializer other than `json` (`Read` does not count), so `byte[]` values stored through `RawByteSerializerProxy` or `AddDistributedCache` are never reinterpreted. A policy that sets no serializer, or only `Read`, takes the default policy's `Write`. The default stays JSON with no header, and `AddDistributedCache` ignores `Serializer`: its own policy always writes and reads JSON with no migration, so the caller's bytes never get a format header. A hash write that names a serializer leaves `_metadata_` out when the metadata is empty and nulls are not cached, and a `HashReplace` one deletes the field an earlier write left. Hash system field names are compared as bytes instead of strings. See [value serializers](docs/how-to/extending.md#value-serializers) and [rolling a serializer out](docs/how-to/extending.md#rolling-out-a-serializer-change).
- **`ITelemetryListening`, an optional interface for telemetry providers.** A provider that implements it reports through `IsListening` whether any signal it records itself would be recorded, so the library skips building telemetry nothing would record; one that does not is treated as listening. `CachingTelemetryProvider` and `NullTelemetryProvider` implement it.

- **A binary event formatter for `UiPath.Caching.MessagePack`.** `AddMessagePackEvents(write)` reads JSON and binary events, told apart by the first byte (`0x02` for binary). `write: false` still writes JSON, byte for byte what the default formatter writes, and `write: true` writes a MessagePack map with integer keys, a binary GUID id, an integer event type and the peer fields as raw bytes, once every live node can read it (see the automatic switch below). Never retire the JSON decoder; an older node skips binary events, logging a warning for every 100th and tracking telemetry, but never treating one as a loss. It wraps the JSON formatter that would otherwise be registered, `AddCloudEvents` included in either order, so the JSON wire is unchanged. See [MessagePack events](docs/how-to/extending.md#messagepack-events).

- **`Serializer.MigrateOnRead` rewrites values into the policy's write format as they are read.** A policy that sets it rewrites a value it read from Redis in another readable format (JSON, or another registered serializer's format) into its `Write` format, in the background, with a compare-and-set that keeps the TTL and publishes nothing. Upward only: while `FormatNegotiation` holds the format back at JSON nothing is rewritten, a policy that writes JSON rewrites nothing, and a value outside `Read` or in an unknown id is never rewritten. A value served from the local tier is never offered. A rewrite is skipped, and counted `lossy`, when the value would not come out the same or the target serializer throws for it (the exception is logged; a JSON document is compared as a document, so member order and the spelling of a number do not count, and a read into a type with fewer members is left alone), and an empty value and `_version_` are never rewritten. A hash is decided per field and `_metadata_` is left in its format. A key (a hash field, for a hash) is offered at most once a minute, at most 100 offers are taken a second, 1024 wait and 32 MiB wait; these, and the 256 KiB a value may weigh, are fixed and have no options. The job reads its own copy of the value, and asks the node list again right before it writes, so a format the node list has since held back is never written (counted `held`). A rewrite sends a script only with `ReadScriptsEnabled` and falls back to a transaction for good when the server refuses it. See [migrating stored values](docs/how-to/extending.md#migrating-stored-values-to-the-new-format).
- **`uipath.caching.serializer.read`, `uipath.caching.serializer.write` and `uipath.caching.serializer.rewrite` metrics.** The first two count each value read from or written to Redis by format (`json` or the serializer's name), per field for a hash, and the third what became of each rewrite (`done`, `changed`, `lossy`, `held`, `ratelimited`, `dropped`, `failed`). A JSON write made while the format is held back is counted whichever call made it (`Set`, `TryAdd` or `GetOrAdd`). Only an app with a serializer registered emits them. `Metrics.SerializerRead`, `SerializerWrite` and `SerializerRewrite` name them.
- **`RedisCacheProvider.CountFormatsAsync(keyPattern, token)` counts stored values per format.** It derives the keys from the caches' key strategy (`orders:*` is `{app}:s:orders:*` and `{app}:h:orders:*`), scans them under the connector's `KeyPrefix` on every primary, 500 keys a SCAN page, and returns the strings and hashes counted as `json`, a registered serializer's name or `CacheValueFormats.UnknownName`; a hash is counted under each format any of its first 256 user fields is in. With `uipath.caching.serializer.read` it tells when the values of an old format are gone.

### Changed

- **`Serializer.Read` limits what a policy reads.** A value stored in a format outside the list, JSON or a registered id, is a miss counted under `uipath.caching.serializer.unreadable` (tagged `headerless` for bytes with no header) and the key is kept, for a string and a hash alike: another policy or node reads it, and the regenerate overwrites it (a hash `GetOrAdd` that found such a field writes with `KeyReplace`, also under `InMemoryRedis`). For a string value, an id no serializer is registered under is still removed, as before; a hash field or metadata with such an id is left in place. The format the policy writes is always readable, and a name no serializer is registered under still fails when the policies are built. With `FormatNegotiation.Mode` at `Auto`, the default, and a Redis connection on the default JSON proxy, a `Read` without `json` now fails validation, since the writer falls back to JSON until every node reads its format; add `json` to it, or set `Mode` to `Force`, and a `Force` node with such a list logs a warning, since a node still in `Auto` writes JSON. Nothing changes for a policy that sets no `Read`.
- **A policy's non-JSON `Serializer.Write` is written only while every node can read it.** With the new `RedisCacheOptions.FormatNegotiation` (`Mode` `Auto` by default), each node advertises the formats it reads in a Redis hash stamped with the server's clock and reads the node list, with the Streams consumer groups, on a 15-second timer, off the read and write paths. A policy writes its format once every fresh advertisement lists it, no live node is unaccounted for, and that has held for `UpgradeHold` (an hour by default; zero switches at once); a node that cannot read it stops the writes at once, and an unreadable node list keeps the decision for `MaxViewAge` (two minutes), then writes JSON. A node with a serializer registered advertises what it reads in either mode, even if none of its policies writes a non-JSON format, so a reader-only or `Force` node never blocks the writers (an app with no Streams or Pub/Sub transport neither advertises nor reads advertisements); in `Auto` it decides for every registered serializer, so a policy built at the call site is held to it too. An advertisement outlives the consumer group of a node that crashed, and a node that stops writes a departing advertisement, so a node that leaves never drops the fleet to JSON or restarts the hold, which a join or a restart does. After a Redis outage the decision is kept for two advertise intervals while peers advertise again. `AssumeAllNodesCanRead` covers only nodes that advertise nothing; with no Streams or Pub/Sub transport it switches after the hold with nothing that can stop it. An advertisement older than its group's last read does not account for the group, so a restart under the same id is seen at once, and a node list that fails to read restarts the hold. The advertisement follows what a node's reads really do: on a custom proxy a policy that writes no non-JSON format advertises JSON only, which keeps writers on JSON, and a policy on such a proxy always writes its configured format, since raw bytes have no JSON to fall back to and could read back as a header. Advertise and node list reads run on their own intervals, and a topic's stream is forgotten when the topic is removed. An app with no serializer registered does nothing new. An app that cannot see its peers (`BroadcastEnabled` off, or no Streams or Pub/Sub topic) writes JSON unless `AssumeAllNodesCanRead` is set. `Mode = Force` writes exactly what each policy configures, as before. New metrics `uipath.caching.format.effective`, `uipath.caching.format.fallback`, `uipath.caching.format.nodes` and `uipath.caching.format.view.age`. See [choosing when a format is written](docs/how-to/extending.md#choosing-when-a-format-is-written).
- **Binary events are written only while every live node can read them, over Streams and over Pub/Sub.** `AddMessagePackEvents(write: true)` now means that; `write: false` always writes JSON and `FormatNegotiation:Mode = Force` writes binary at once, as before. Each advertisement lists the event formats the node decodes (`er`): an app with the decoder lists JSON and binary, a node with a serializer and no decoder lists JSON, and a node before this version lists nothing and blocks through the node list. Events are decided apart from values, with the same rules: a fall back is immediate, an upgrade waits for `UpgradeHold`, the decoder always reads both formats, and the formatter reads the cached decision per event with no call to Redis and no allocation. An app with the decoder and no value serializer advertises and decides too. An old (3.0 or 3.1) node blocks binary events while it is live in the node list; its stale local entries are possible in the join window, when a Pub/Sub node that advertises nothing takes a freed subscription slot (hidden for up to the advertisement lifetime plus two views, about 180 s by default, during which it skips binary events), and when a node judged dead returns on the same source id, bounded by its own `LocalMaxExpiration`, so set a short one on old nodes before enabling `write: true`. **Pub/Sub deployments no longer always write JSON.** With no consumer groups to list, the node list sums `PUBSUB NUMSUB` of each channel over every server (primaries and replicas) and subtracts the subscriptions the advertisements claim (`sub`), which a node writes only once the server has confirmed its subscription, and writes again at once. A subscriber nobody claims keeps values and events on JSON; it takes two views in a row to count, and an upgrade needs two clean views over the same number of servers. Fewer subscribers than are claimed (a node that crashed, whose advertisement outlives it) is also unknown, so JSON after two views, and as a departure it never restarts the hold, a deficit confirmed in two views included: once the advertisement expires and the counts match for two views, the earlier decision resumes. An app with no Redis connection has no node list, and writes JSON events unless `AssumeAllNodesCanRead` or `Force`. A node that is stopping lists the subscriptions it still holds in its departing advertisement, which count as optional for its lifetime, so a slow shutdown never takes the fleet to JSON. A deficit that clears while the claim is still fresh is a join and restarts the hold; a one-view blip pauses a hold and no longer restarts it. A server the node knows about but is not connected to fails the whole view instead of being left out of the sum. The same round trip reads `PUBSUB NUMPAT`, nodes advertise the pattern subscriptions they hold (`psub`), and unclaimed patterns on the servers, another app's included, keep formats on JSON unless `AssumeAllNodesCanRead`. The channel names sent to `PUBSUB NUMSUB` carry the connection's `ChannelPrefix`. The node list sends one `PUBSUB NUMSUB` per server per view, logs a Warning once when it is refused, and treats a pattern or sharded channel strategy as uncountable, so JSON unless attested. Advertisements are written one at a time and none after the departing one. A server that refuses `PUBSUB NUMSUB` makes the count unknown, so JSON, unless `AssumeAllNodesCanRead`. New metric `Caching.Stats.FormatBlockers` carries who blocks, on its own and not on the bounded `uipath.caching.format.*` metrics; `uipath.caching.format.effective` and `uipath.caching.format.fallback` gain a `kind` tag (`value` or `event`) and the reasons `unaccounted_subscriber` and `subscriber_deficit`. See [choosing when a format is written](docs/how-to/extending.md#choosing-when-a-format-is-written).
- **An event in a known format that cannot be decoded is a topic loss.** The Streams reader acknowledges the entry and reports a loss, and counts such an entry as one it would have acted on when it checks what a new group skipped; the Pub/Sub reader expires through the coalesced dropped-event path, off the delivery thread, so it holds for caches that keep their tier over a subscription gap. The Streams reader reports once per batch. This applies to a body whose first byte is a format header byte (`0x01`-`0x1F` except `0x09`, `0x0A`, `0x0D`), such as a binary event on a node that cannot read it. Any other body that does not decode, another producer's first byte included, is still skipped as junk.
- **Cache event properties are read as typed values.** The built-in event formatters parse `_version_`, the expirations, the metadata and the peer fields straight into `long`, `DateTimeOffset`, string dictionaries and byte arrays instead of a `JsonElement` that was parsed again by the value serializer, which saves a clone, a box and a second parse per property of a peer-update event. The event bytes on the wire are unchanged. A custom `ISerializerProxy<byte[]>` no longer sees these properties in `TryDeserialize(object)` when the built-in formatters decode the event.
- **Decoded `ICacheEvent.Data.Properties` hold typed values.** From the built-in formatter and the CloudEvents fast path they are `long`, `DateTimeOffset`, `Dictionary<string, string?>` and byte-valued peer fields instead of `JsonElement`, so a custom subscriber that casts a property to `JsonElement` must handle those types.
- **Each rehydration does one shared-tier read before it generates.** The read counts in the Redis read metrics, and `uipath.caching.rehydrate.succeeded` no longer counts runs that adopted a fresh shared copy (`uipath.caching.rehydrate.adopted` does); a batch that adopted some keys adds an `adopted` tag with their count to `succeeded`. Dashboards that count `succeeded` as refresh volume should add `adopted`.
- **Telemetry work is skipped while nothing listens.** `CachingTelemetryProvider` checks each instrument and the activity source before building tags, and the Redis-tier operation timer and the topic metrics skip their work when the provider reports nothing would be recorded. Per-key read telemetry, stream events and the Redis profiler are unchanged; emitted names, tags and values are unchanged.

### Removed

- **Breaking: `LockProfile.LocalLockEnabled` and `LocalLockTimeout`** are removed; use `LocalSingleFlightEnabled` and `LocalSingleFlightTimeout`.
- **Breaking: `IMultilayerCacheOptions`, `InMemoryCacheOptions` and `InMemoryRedisCacheOptions` lose `LocalLockEnabled` and `LocalLockTimeout`**; use `LocalSingleFlightEnabled` and `LocalSingleFlightTimeout`.
- **Breaking: `RedisCacheOptions.Timeout` and `ICacheOptions.Timeout`** are removed. Only the router read the Redis one, for its settle bound; it now assumes the 1 second default. `InMemoryCacheOptions.Timeout` and `InMemoryRedisCacheOptions.Timeout` stay as properties of those classes. Configure client timeouts with `RedisConnectionOptions.ConnectTimeout`, `SyncTimeout` and `AsyncTimeout`.
- **Breaking: `RedisConnectionOptions.ProfilerFeatureFlagKey`** is removed. The library never read it; each app owns its profiler flag.
- The old configuration keys `LocalLockEnabled`, `LocalLockTimeout`, `ProfilerFeatureFlagKey` and `Timeout` (on the Redis cache) are now ignored by binding, without an error.

### Fixed

- **A cancelled load no longer fails the callers that only waited for it.** Concurrent `GetOrAddAsync` calls for one key share one load. When the generator of the caller that started it threw `OperationCanceledException` for a cancellation the cache never saw, such as the abort of that caller's own request, every waiting caller got the exception. A waiting caller whose own token is not cancelled now joins the next load or runs its own generator, in the Redis, layered and layered hash caches, in the layered batch call, and in the router's caches. It does so twice at most, and a cancellation whose inner exception is a `TimeoutException`, as `HttpClient` throws on its timeout, still reaches every caller.
- **A `GetOrAddAsync` fill on the source no longer replaces a newer hash.** A hash that another client wrote while the generator ran was overwritten by the generated one. The fill now uses `ISourceHashCache<T>.TryAddAsync`, and a caller whose fill lost gets the stored hash. An unreadable or empty hash is still replaced.
- **A partial hash write no longer fails when it meets a key move's mover on the same hash.** The mover publishes the hash under its new key and deletes the old key a moment later, and longer for a hash of many fields. A `HashReplace` set in between found both keys, tried three times without a wait and answered `false` with nothing written. It now waits 50 ms before it tries again, twice at most. The refresh of a hash that a key move brings back waits the same way.
- **A value `GetOrAddAsync` makes during an instance move is stored.** While both instances could hold a key, the generated value was refused, so the generator ran on every call, or on every node once per `LocalCap`. It is now stored in one command, only when the key has not changed since the read, so a write or a delete in between wins. Each value of a batch `GetOrAddAsync` is stored the same way. The new counter `uipath.caching.keymove.fill_not_stored` counts the values not stored, by `reason`.
- **A batch `GetOrAddAsync` of the router no longer stores a value older than a removal.** While a group's keys moved, for a group registered for an instance move, and for a cut-over group with `UseWriteFormatWhen`, the router read each missing key a second time after the generator, and only a change after that read stopped the store. A write, a removal or a clear that came while the generator ran was missed, and the old value stayed for its lifetime. Each value is now held to the first read of its key. A missing key costs one read less and counts one `miss` and one `factory_runs`, and a cached null is returned without running the generator.
- **A batch `GetOrAddAsync` of the router leaves out a value whose key was removed or written while its generator ran.** On the plain library path the value was stored all the same. With broadcast it was removed again a moment later, together with a newer value a `SetAsync` had stored; without broadcast it stayed until it expired. The caller still gets the value, and the other keys are stored. A removal by the same node that lands during the store now takes the value back without broadcast too.
- **A `GetOrAddAsync` of the router no longer overwrites a value another client wrote to the source.** On the source path the generated value was stored with `ISourceCache<T>.SetAsync`, so a value the older client wrote while the generator ran was replaced by the older one. The router now stores it with `ISourceCache<T>.TryAddAsync`, for one key and for a batch. When the key is there by then, it reads the key once more and returns that value. A value it cannot read is still replaced. A source must implement `TryAddAsync`: when that method throws, a generated value is returned but not stored.
- **A generated value stored just after another node removed the key no longer stays.** The check before the store cannot see a removal whose event is still on its way, so the old value stayed for its whole lifetime. A node now remembers the values it generated and stored for 10 seconds, at most 4,096 per cache, and removes the key again when it hears of a peer's removal or clear, unless a write or removal of its own has replaced the value since. It applies to the layered string and hash caches and to the router's string caches, and costs a miss at most. Events carry their cause in the new property `_cause_`, and a clear by prefix its prefix in `_prefix_`; older nodes ignore both, and read an event with a cause as one without properties, because it also carries `_version_` with no value. The counters are `uipath.caching.fill.undone` and `uipath.caching.router.fill_undone`. A lost event, one later than 10 seconds, a `Redis` cache with no local tier, a routed hash cache, a store whose outcome is not known and that lands after the key was removed again, a many-key `GetOrAddAsync` that generates again in the background, and a removal that an older client announces over the bridge are not covered.
- **A local copy no longer stays behind a peer's write that lands beside a write of the node.** An awaited write whose reply came after a peer's later write was heard kept its own, older value locally, and a `HashReplace` merged over a hash whose invalidation was being delivered kept the merge without the peer's fields, both until the local expiration. So did a value written or filled while the node was still subscribing to the topic, and the stored value a background `GetOrAddAsync` takes in place of its generated one. The node now keeps no local copy in any of these cases and the next read takes the key from Redis.
- **Two awaited writes of one key that overlap in one node no longer leave an older local copy.** The node kept each value when its reply was handled, which can be in another order than Redis took the writes, so a replaced or removed value stayed until the local expiration. This holds for sets, removals, refreshes, conditional writes, fills and batches. A value whose write overlapped another write of the key is now not kept, and the next read takes it from Redis. With `PeerFieldUpdates` on, a hash stays where the write count tells the order, which it does not for a `HashReplace` in chunks, over `HashFieldBatchSize` fields. A batch write also drops the older copies of the keys after one that could not be kept. A cache without a distributed tier is unchanged.
- **A `HashReplace` over a generated hash that was not stored no longer leaves its fields in memory.** With `BackgroundDistributedWrite` on, `GetOrAddAsync` keeps the hash ahead of its write to Redis. When that write gave way to a later one, or found the key, a background `HashReplace` made over the kept hash stayed with fields that Redis did not have, until the local expiration. It now goes with the hash it was made over, and the next read takes the key from Redis.
- **A peer's refresh no longer puts back a copy the node replaced or removed meanwhile.** The hash, or without a distributed tier also the string, was built again from the entry the refresh event had found, over the newer one. Without a distributed tier this can still happen when the event arrives while a local write of the key, or of another key that shares its lock, is running.
- **A late event no longer removes a newer write of a custom entry factory.** With a custom `EntryFactory`, a peer's event told to an entry that a whole write had just replaced removed the new value too, and when Redis was away and never got that write, nothing brought it back. The new value now goes only when it was built from the entry the event changed, such as a merge over it, also without a distributed tier.
- **Dropping a local copy without a distributed tier no longer hangs or throws.** With a clock before 1970 the drop never ended. A custom memory cache that throws on a removal broke the notification of the event; the failure is now logged.
- **A node with `CacheOptions.SourceUri` set to null knows its own events.** Change tokens, the peer write guard and the kept fail-safe values compared against null while events carry the machine URI, so a topic that delivers a node's own events back made the node treat them as a peer's.
- **A removal of hash fields is no longer lost beside another write of the hash.** With `PeerFieldUpdates` on, `RemoveFieldsAsync` sent a transaction that a concurrent write aborts, and returned true while the fields stayed. It is one `HDEL` per batch now, and each batch takes the write count with it. The field removal of an instance move in the stages that write one instance had the same fault and has the same fix.
- **`PeerFieldUpdates` off leaves no write count.** A `GetOrAddAsync` fill of a layered hash cache added `_version_` whatever the option said. A `HashReplace` or a removal of fields by a node with the option off now deletes the count, so no other node patches a copy that missed the change, and a hash that lost its last field is gone.
- **A merge in chunks that fails halfway leaves no write count.** Each chunk of a `HashReplace` over `HashFieldBatchSize` fields deletes `_version_` with its write, so no node patches a copy that lacks the chunks that landed.
- **A refresh on a cache with no distributed tier keeps the entry.** On a cache with no distributed tier, `RefreshAsync` answered `true` and dropped the entry. It now gives the entry the new lifetime in place, with no value stored again (its fail-safe window moves with it), and answers `true`. It answers `false` when the key has no entry, the event was not published, the entry was replaced or removed meanwhile, the new lifetime, after the local cap, is not in the future, with a custom `ICacheEntryFactory` or `IMemoryCacheFactory`, and for a hash refresh that carries metadata.
- **A key move rolls back a group with hash caches or caches that have no origin.** The way back stopped at `copying-back`: the mover did not copy a hash back to its in-place key, and it refused every key of a cache with no origin. It now moves both back with their remaining life, and the dry run and the inventory of the way back count them as movable. A cache with no origin takes writes again from `copying-back` on, where it took none until the group was back at `Off`; it still takes none in `returning`. In `copying-back` a write of some fields or a removal of fields moves a hash that is still on its standard key back whole first, and a refresh does so in `copied-back` too. So does an overwrite in a cache with no origin, which then replaces the value in one step, so a failure between the steps costs no value and no read misses one. A standard value that no read can serve is the exception: it is deleted before the write, so a failure after that delete leaves the key empty, and the call answers `Unknown`. A `TryAddAsync` in `copied-back` beside a cached null on the standard key answers that the key exists, where it stored a value that no read served. On the way back `MaxHashFields` counts the fields of the caller only, and a hash of a cache with an origin that is too large to move back no longer holds the step. The conditional hash writes stay `Unavailable` until the move is over. A cache with no origin that shares a standard key between versions (`CompatibleWith`) still cannot be rolled back, and the dry run counts its keys as `no_reverse`; see [Hashes and caches with no origin on the way back](docs/how-to/key-move.md#hashes-and-caches-with-no-origin-on-the-way-back).
- **A cached null that reads go past no longer replaces the in-place value on the way back.** When the standard format stores no nulls and the in-place format does, the mover, a read or an overwrite copied such a null over the value, and a cache with no origin lost it. The way back now only deletes the standard key, also when neither format stores nulls, where the mover skipped the key as `null_not_cached`.
- **The mover deletes the older in-place value of more standard keys that it leaves in place on the way back.** Reads returned that older value once the standard key ended. As it did for a value that is too large, the mover now deletes it when the standard key hides it with a null that the in-place format does not store, a value or hash that fails to decode or encode, or one that Redis refuses to copy because its life is over.
- **An overwrite on the way back replaces a hash whose only fields have names that are not UTF-8.** No read can ask for such a field, but in a cache with no origin an unreadable hash of such fields counted as one that a read could still serve, so every overwrite was `NotSent` until the key was deleted. The overwrite now deletes that hash first, as it does any other that no read can serve. The same holds for an unreadable hash that has only system fields.
- **A refresh of a hash during a key move leaves no older in-place copy.** The refresh changed the life of the standard hash only, so reads returned the older in-place one once the standard hash ended. In `copying`, `copied`, `returning` and in `done` before the sweep, the refresh now deletes that copy first, and answers `false` when the standard hash ends before its new life is set. It asks for the in-place hash before each of these refreshes, except in `copied` for a cache whose keys have all been copied. Beside an in-place hash, it answers `false` and changes nothing when the standard key is of another Redis type or, in `copying` and `copied`, holds only system fields. In a cache with no origin, it leaves the in-place hash beside a standard hash that does not decode in full, and refreshes the standard one.
- **A fill beside an in-place hash that can be read only in part removes that hash.** A whole read cannot decode such a hash, so the value was loaded and stored on the standard key, but once that key ended a read of a single field returned the older one. In `copying`, `copied` and `returning`, and when the group reaches `done` while the value is loaded, the fill now deletes the in-place hash, before its own write in a cache with an origin and after it in a cache with none. In a cache with none, the older hash stays if the node stops or the group turns back between the two steps; when the group turns back, the fill reports an unknown outcome. A fill after any other miss sends no more commands than before.
- **A slow fill no longer hides a newer in-place value.** When the load began before `copying` and its fill came in `copying` or later, the made value went to the standard key and hid, and for a hash could delete, a value that was written in place meanwhile. Such a fill now looks at the in-place key first: it stores nothing beside a value or beside a hash that this node cannot decode in full, and the call returns the value that a read on the primary would return, if there is one. That is the standard value where a write has already stored it and has still to delete the in-place one. An in-place value that a write with no origin made obsolete, or that a remove deleted meanwhile, is never returned. A recovery of the state of the move counts as a new part of it, since in-place values can be written again after it. A fill in the same part of the move as its read sends no more commands than before; one whose read is not known, such as `TryFillAsync`, sends one read more, and two or three more beside an in-place value. In `done` before the sweep, `TryFillAsync` answers `Failed` while an in-place key is there.
- **A fill or a refresh of a hash deletes the older in-place copy only while it is a hash.** The type was checked one step before the delete, so a key of another type that was written between the two was deleted.
- **A hash fill whose deadline passes while it deletes the older in-place copy stores nothing.** A fill or a refresh that deleted that copy and then changes nothing else has the outcome unknown instead of not sent, so a load that began before it does not keep what it read.
- **On a server without scripts, the delete of an in-place hash that is already gone replaces its fence too**, as the script does.
- **A waiting delete of an older in-place hash is no longer dropped when `copied` goes back to `copying`**, or when the node did not know the move at the time of the fill. It is dropped when the state of the move was recovered since.
- **A refresh of a hash beside an older in-place copy no longer reads the whole standard hash** in a cache with an origin, unless the server refuses `HSCAN`.
- **A hash that is too large to move back and ends while the mover reads it leaves no older in-place copy.** The mover read the number of fields and the remaining life with two commands, so it took a hash that ended between them for one that another node had moved back. It now reads both in one transaction.
- **A key whose in-place copy is gone before its standard key is deleted no longer counts as moved back.** The standard key stays in that case. The mover now tries once more, then skips the key as `refused` and takes it again in the next pass, and a read keeps the value it found on the standard key, where one in its stale window became a miss.
- **A group with a `Durable` cache can start an instance move.** The start refused it with `wait_or_aof_unavailable`, because the replica check ran only once a group moved.
- **`Durable` reaches the client that writes hash fields to an instance.** A durable hash cache did not wait for a replica on that path.
- **A replaced node no longer blocks the close or the way back of an instance move.** The drain destroys the consumer group of a node with no entry in the node list once it has stood behind, or on Redis 7.2 or later stayed idle, past the gone window.
- **Quarantine hashes of the stream maintainer no longer block an instance move.** On the source, the hashes of the application's own maintainer counted as unclaimed keys when `InstanceMoveOptions.Source` was another connector than the application's, so `instance.source_inventory` could refuse the start. They now count as the library's keys, as the maintainer's lock does. An `AllowedSourceKeys` entry that names one stays valid.
- **A quarantine hash of the stream maintainer expires from its first write.** The maintainer set the expiry only on its next pass, so a node that stopped before that left a hash that never expired. The write and the expiry now go in one transaction. The hash lives ten times the longer of `MaintainerQuarantineInterval` and `MaintainerCheckInterval`, where it lived ten times the first: with a quarantine far shorter than the check interval it expired before the next pass, and the group was never removed.
- **A finished or rolled back instance move leaves no copy record on the destination.** A move copies a value that has an expiry together with a small record of that expiry, and the end of the move deleted every record of the key but this one. The records stayed until the value's expiry, and a new move of the group was refused with `instance.destination_empty` until then.
- **An instance move can be enabled on servers that have replicas.** The first enable refused every pair where `ROLE` lists a replica, whatever `KeyMove:ExpectedReplicasPerMaster` said, because it required a list of promotion nodes that no setting provides. With no such list, every replica that `ROLE` lists must now acknowledge the enrollment, so a later promotion cannot bring back an unused enrollment and start the group over. The setting covers both servers, so both still need the same number of replicas.
- **An instance move rollback finishes while the application keeps writing.** At `copied-back`, nodes still published every invalidation on the destination as well as the source. The way back retires the destination's topic streams only once every consumer group has read the last entry, so a steady publisher kept adding entries and `way_back.streams_drained` could stay `NotDrained` (`drain_pending`) indefinitely. A node that adopts `copied-back` now publishes on the source alone, as at `Off`. Every node already listens on the source there: the move reaches `copying-back` only after every node acknowledged `returning`, and only `Off` follows. The destination's streams stop growing, the consumers catch up, and the retire passes its unchanged drain test. A node in forward `Copying` or `Copied` now takes invalidations from both instances, where it took the destination alone, and only a node that leaves an instance clears its local tier. A node whose advert went stale is left out of the acknowledgements of a turn back and may still be on one of those states with a warm local tier. It now hears the source writes of `copied-back` and `Off` until it reads the newer state, where before it heard nothing at `Off`. An extra eviction costs a local miss, never a stale value. Nodes of this release advertise `im_lsb`, which says they take both instances in forward `Copying` and `Copied`. The leader turns on source-only publishing for one `copied-back` identity by writing the state field `wbSrcOnly` with that identity, and nodes publish on the source alone only under that stamp. It writes the stamp once every fresh node acknowledged `copied-back` and every node on either node list, the source's and the destination's, stale ones included, acknowledged it, or carries `im_lsb` on every advert it has on both lists. A pass that cannot read the source node list writes no stamp, and a stamp, with the acknowledgement of every node that the retire needs, is written while the contract journal cannot be read, as the rest of the rollback is, but not under a contract hold. A group with no broadcast stream, on Pub/Sub or with broadcast off, gets no stamp and steps out of `copied-back` as before. In a mixed fleet, or while a node of an earlier build that fell behind at forward `Copying` or `Copied` is still advertised, the leader writes no stamp. Nodes keep publishing on both instances as before, the step waits with `stage_pending` `way_back.source_only:` and the node names, and the stamp follows once that node acknowledges or its advert leaves the node list. A move already at `copied-back` when the fleet becomes mixed keeps a stamp it already has: every node then advertised had acknowledged `copied-back` or takes both instances, and a node of an earlier build that joins later reads `copied-back` and listens on the source. A leader of an earlier build writes no stamp. Over two instances the way back retires no destination stream before the stamp is written, and a stream it already marked that holds entries again, or pending deliveries of entries trimmed since, written by a node that had not read the stamp yet, is drained again before the move returns to `Off`. One made again empty, as a subscriber that makes its consumer group again leaves it, is left alone. An approved stream discard now also names the last entry of the stream it inspected, so it never deletes a stream written again after it, and reads the counts, the group positions and that entry in one script; a discard approved by an earlier build no longer applies and must be approved again. A discard is good for one retire: it is spent before the delete, so a retire that fails or finds other counts needs a new approval, and it never covers a stream made again with the same entry id and counts. A stream group abandonment approved before a stream was retired skips nothing once the stream is written again, and none is taken for such a stream, because a subscriber may make the group again at the same position. A node of an earlier build keeps publishing on the destination under the stamp, and a retire that waits on it reports `way_back.source_only:publishing=` and the node names. The forward close is unchanged, because a move can still turn back from `Copied`.
- **Every record of an in-place key move is under the connector's key prefix.** The state hash, the dry run reports, the version records, the leader lease and the clear lock were written without `KeyPrefix`, so two applications with the same group name on one Redis shared them. They now carry the prefix, as the other records of the move already did, and an instance move reads the source's state there and no longer scans record names outside the prefix. Records an earlier 4.0.0 preview wrote without the prefix are not read or migrated: before upgrading a prefixed application, take a move to `done` or back to `off` and copy its state under the prefix, an aborted move included, since a node that reads no state for it fails writes closed, as [A key move that an earlier 4.0.0 preview ran on a prefixed connection](docs/how-to/key-move.md#a-key-move-that-an-earlier-400-preview-ran-on-a-prefixed-connection) describes. The short-lived durability probes of an instance move stay outside the prefix, so each primary is still probed.
- **An instance move at Done stops raising `sweep_pending` once its sweep is stored.** When the destination connection has a key prefix, the leader confirmed the stored sweep by writing the state hash and checking the lease without that prefix, where neither exists. The confirmation never succeeded, so from `SweepPendingAlert` (6 hours) after Done every leader raised `sweep_pending` about once a minute, in new processes too. The confirmation now writes on the prefixed view where an instance move stores its state and lease. The leader also tries the confirmation before it reports the age, so a process that starts long after Done raises no `sweep_pending` for a sweep it confirms on its first pass.
- **A group that has cut over is answered by the library on a node that starts with the bypass flag on.** The flag kept the library from starting, so such a node served the group's caches from neither client: every read was a miss and every write `NotSent`, until the flag went off. The flag now keeps the library off only while no group has cut over. With a cutover applied, the library starts at once and the node waits the usual start bound for it; a cutover that applies later starts it at once, or 1 s after a start that just failed. Groups that have not cut over stay in bypass on the source, and the router mode is still bypass.
- **A group stays on the library path while its key move is under way or done.** The cutover setting alone took the group there, so with the setting off or missing a node used the older client: it missed the standard keys and wrote in-place keys that no other node reads. The router now reads the recorded stage with the switch state, before the first call, and anything but `Off` keeps the group on the library path whatever the settings say. While only the key move holds the group, the node does not agree to the MessagePack switch, logs a warning and raises the new `cutover_setting_missing` alert, both after 60 seconds, so a setting that is only late at the start of a node raises nothing. A router without `UseCutoverWhen` does not read the stage.
- **The stream maintainer runs its first pass soon after start, not after a full check interval.** The first pass now runs 1 to 5 minutes after start, at a random point, or after `MaintainerCheckInterval` when that is shorter. Before, it waited one whole interval (30 minutes by default), so a node that lived for less ran no pass, and its streams were never trimmed by age, its departed consumer groups never destroyed and its abandoned streams never deleted. Later passes still follow every `MaintainerCheckInterval`, and the lock is still held for that interval after a pass, so one pass runs per interval across all nodes.
- **A Redis connection no longer stops sending for good.** A connection could stop sending for good, and every command on it then timed out until the connection was replaced. `StackExchange.Redis` moves from 3.5.15 to 3.6.0, which fixes it; 3.0.7 to 3.5.15 have the bug. A project that references `StackExchange.Redis` itself can get the new warning `SER309` where it prints or logs a configuration that may hold the password.
- **Read-only scripts stay read-only behind a key prefix.** `StackExchange.Redis` moves from 3.5.0 to 3.5.15. In 3.5.0 a database wrapped with `WithKeyPrefix` sent a read-only script as `EVAL` or `EVALSHA` instead of `EVAL_RO` or `EVALSHA_RO`, so the read scripts of a host that wraps the database with a key prefix lost their read-only guarantee. They now go out as the read-only commands.
- **A key the Redis ACL refuses no longer turns read scripts off.** A `NOPERM` for a key on a read script used to switch the process to a `GET` plus `PTTL` per read for good. Now only a refused command does; the key-level refusal fails that read, as the pair would.
- **A timeout no longer turns read scripts off.** Until a read script had worked, any failure of one, a timeout or a lost connection included, switched the process to a `GET` plus `PTTL` per read for good. Now only an error the server replies with does; a timeout, a lost connection or a transient reply (`LOADING`, `BUSY`, `MASTERDOWN`, `TRYAGAIN`, `CLUSTERDOWN`) fails that read, as it does once a script has worked.
- **One slow period halves the key mover's adaptive rate once.** The mover's p99 is read over a 60 second window and the health every 10 seconds. At a low rate the window kept the slow keys of one period, so every reading in the next minute was amber and halved the rate again: one period took 1,000 keys per second down to about 16. A halving now answers the keys timed before it, and the p99 is judged again only on keys timed after it, as the CPU and the timeouts already are. A red p99 still holds until its samples leave the window.
- **An instance move close now converges on large groups.** The exit's witness scan, which reads every moved key on both sides, ran after the gate approval, which lasts a few seconds. On a large group the approval expired during the scan, so the exit fenced both control records and then could not publish. The retry scanned again under the fences, the control upkeep rebuilt the group, and every close started over. The leader now scans once per Copied state before it asks for the approval. An approval too short for the write leaves no fence. An approval that expires under the fences lifts them at once without a second attempt, and a Redis failure after the fences, an unreadable lease included, goes on to the retry and the lift. A scan that finds no clean pair runs again on the next attempt. New alerts `exit_not_published` and `exit_lift_failed` report an exit that did not publish and fences that could not be lifted. A lost lease and a contract hold raise no `exit_not_published`, and the alert details name the exception type, never its message.
- **A Redis read no longer judges an entry's freshness by the server's clock.** With read scripts on (the default) on Redis 7, the single, batch and hash reads took the key's deadline from `PEXPIRETIME`, a time on the server's clock, and compared it with the node's clock. A node whose clock ran behind the server saw its entries as fresher than they were and did not rehydrate or adopt them in time; one ahead saw them as older. Every read and `ExpireTimeAsync` (string and hash) now takes the time left (`PTTL`) and adds it to the node's clock, as the `GET` and `PTTL` pair and Redis 6 already did. `ExpireTimeAsync` on Redis 7 no longer sends `EXPIRETIME`, and the "EXPIRETIME is unavailable" warning is gone.
- **A Redis write no longer stores an expiry computed on the node's clock as a server time.** A refresh sent `PEXPIREAT`, the tombstone and frame refresh scripts sent `PEXPIREAT` or `PXAT`, and the hash and set cache writes and refreshes sent an absolute expiry, all instants on the node's clock that the server read on its own clock. A node whose clock ran an hour behind the server wrote keys that expired at once; one ahead wrote keys that lived an hour too long. Every write now sends the time left, the deadline minus the node's time at the send, so the stored life matches the caller's deadline whatever the clock skew. A write retried or replayed after an outage sends the life left to its original deadline, not a fresh full lifetime, and a write whose TTL would be under 1 ms by its send is not sent. Key move copies between servers are unchanged. The commands change with it, which matters to a Redis user restricted by ACL: a set with a relative life sends `PSETEX` where it sent `SETEX`, and `SETEX` only when the life left is whole seconds; a refresh and the hash and set cache writes send `PEXPIRE`, or `EXPIRE` for whole seconds, where they sent `PEXPIREAT`; the refresh script runs `PEXPIRE` and `SET ... PX` where it ran `PEXPIREAT` and `SET ... PXAT`.
- **A retried hash write, hash refresh or set cache add sends its transaction again.** StackExchange.Redis runs a transaction once: executing the same transaction again sends nothing and answers true. These writes built their transaction once and executed it on each attempt of the write pipeline, so a retry after a failed commit, a lost connection or a timeout, reported success while Redis kept the old hash or none, and a layered cache kept the new value while its peers read the old one. Each attempt now builds its own transaction, with the life left at that attempt; the values are still serialized once, before the pipeline, so a value that cannot be serialized is no Redis failure. An attempt whose life left is under 1 ms sends nothing and answers false, so a retry after the deadline no longer sends a negative expiry that removes the key. The removal of a hash that a read finds tagged or unreadable had the same fault and is fixed too.
- **An instance move start after a format move no longer counts the format move's dry run report as a foreign source key.** The leader's start dry run leaves its report hash beside the state on the source, outside the connection prefix, for `DryRunMaxAge` (7 days by default), and every instance start was refused with `foreign_source_keys`. A `dry` or `dry:rev` report hash under the library's own record names, on the source's own database, now counts as a record of the library, for any group. Any other name, type or database stays foreign.
- **An instance move start after a format move no longer counts a versioned cache's version records as foreign source keys.** An in-place node with a versioned cache keeps its version set (`vers`, a sorted set), anchors (`vers-anchor`, a hash) and seed (`vers-seed`, a string) beside the state on the source, outside the connection prefix and with no expiry, so every instance start of such a group was refused with `foreign_source_keys`. Those three names, each with its own type, under the library's own record names and on the source's own database, now count as records of the library, for any group. Any other name, type or database stays foreign, and a record with an invalid group name is invalid.
- **The first enable or force init of an instance move group after its format move no longer refuses forever.** The finished format move left its control records on the source, and the enable answered `record_survives` on every send. Both now clear those records first, only when the source state is done, swept and its claim closed, and each record still shows that move's id at its last stage. A refused enable raises `enable_refused` once per group and reason.
- **An instance move with broadcast off is no longer refused for its stream maintainer.** Such a group holds no stream, yet the start gate checked the maintainer pattern against an empty stream key and always refused with `destination_pattern`. A group with no stream now skips that check. With broadcast on, every stream key must still match.
- **A key move works under a connector whose database applies the key prefix.** With `RedisCacheOptions.KeyPrefix` mirroring such a connector, the move applied the prefix twice to its control records and wrote its state under the prefix, where the state channel never reads. The dry run read every scanned key under a doubled prefix too, so it counted none, with or without a prefixing connector. Every view now starts from the database without a prefix and applies it once. An in-place key move whose `KeyPrefix` does not equal the prefix its connector database applies is now refused at start, including a connector that applies none with `KeyPrefix` set.
- **A key move node paces its scans and runs its inventories off the step.** The node's own scans of the key space (the drain, standard and gate inventories, the version and set checks, the sweeps) wait `MinScanInterval` before each SCAN page that continues a cursor. Before, they ran back to back and could keep Redis CPU over the amber threshold, which slowed only the mover. The drain, residue, standard, set drain and instance gate inventories now run in the background, one at a time per group, and a step reads the last one finished, so a long scan no longer delays flags, holds or rollbacks. A finished inventory is fresh for 30 seconds from its end, and the drain keeps it while a confirmation is pending, so a scan of a large key space no longer starts again on every step. A drain inventory of copying or copying back starts only after the acknowledgement, and a scan for a state, generation or layout that moved on is cancelled. An instance gate that only waits for its inventory scans is reported as pending, not refused.
- **The planned-maintenance probe writes under `KeyNamespace`.** Its key is now `<keynamespace>:pm:probeRedis_<machine>`, built by the app's Redis key strategy (`RedisCacheOptions.KeyFormat`, a custom `RedisKeyStrategyFactory`, or the default) under the new reserved keyspace `pm` (`RedisKeyspaces.Maintenance`), so a Redis user restricted to the app's key pattern can run the probe. The old `probeRedis_<machine>` key expires within a day. A `RedisPlannedMaintenance` built with the three-argument constructor keeps the old key. The format negotiation's subscriber-count probe now subscribes under `<appshortname>:ps:` too, so a user restricted to the app's channels can run it.
- **The first transaction with a condition on a new connection no longer waits for the client's timeout.** StackExchange.Redis reports a connect from inside its reader, which then still writes on that connection. A transaction with a condition sent in that gap, such as a hash refresh with `CacheNullValues` or a key move renew, kept the write lock while it waited for replies that only that reader could bring. It gave up after the async timeout (5 s by default), and the commands right after it could fail with no connection available. The connector now waits for one `PING` reply from each connected server before it hands out a connection, on the first connect and on a forced reconnect. A reconnect that the client makes on its own is not covered.
- **A refresh event no longer deadlocks with a local write of the same key.** A change token ran its callbacks under the lock that a registration takes. A refresh event replaced the local entry from such a callback, and waited for the entry's lock inside the memory cache, while a write that committed the entry held that lock and waited to register on the token. Both threads stayed blocked until the process restarted: the topic delivered no more events, and every later read of the key, or fill of a key in the same stripe, blocked one more thread. It needs a cache with a local tier and broadcast on, and a refresh event that arrives while the key is written locally. `RefreshAsync` calls make it more likely, and so does a sliding `IDistributedCache` entry on the `InMemoryRedis` tier, whose every read refreshes it. Present since 3.0.0. The callbacks now run outside that lock. Events of one token on different threads still take turns; a callback registered after the token changed runs at once and no longer waits for its turn.
- **A batch `GetOrAddAsync` on Redis no longer writes the nulls its generator returns.** A null for a missed key was sent as a transactional delete on every call; it is now returned to the caller and not stored, unless `CacheNullValues` is on, and a batch with nothing to store sends no write, and a `TimeSpan` expiration that is not positive throws before the generator runs.
- **The key move writes the in-place keys in the format the group writes now.** Its writes, promotions and reverse moves of L used the stack's default format, the envelope, even for a group that had switched to MessagePack; they now take the group's current format, the envelope before its switch and MessagePack after it, for string and hash caches.
- **A server whose `PUBSUB NUMSUB` is not a client count no longer blocks the format negotiation with false warnings.** Azure Managed Redis answers the same cluster-wide number on every endpoint, and that number is not the clients subscribed. Before the first count is trusted, the negotiation subscribes once to a throwaway channel and sums `NUMSUB` for it: one means the counts are reliable, more than one means they are not. An unreliable server logs one warning, and the subscribers read as unknown, so writes stay on the current format and no node is reported as advertising nothing. A probe that does not show within a second reads as unknown and is repeated on the next read. More than one latches only when the next check, on a fresh channel, says so too, because StackExchange.Redis can restore one subscription on two cluster nodes after a dropped connection.
- **A cluster reached through an entry endpoint no longer counts a shard twice.** On Azure Managed Redis or an ElastiCache configuration endpoint, the entry endpoint is a server of its own beside the node it resolves to, so the format inventory counted that shard twice and the Pub/Sub subscriber counts included it twice. Walks over the primaries now keep only the servers the cluster's own configuration lists as nodes.
- **No false missed-events report on Dragonfly for a group a node makes after the stream was trimmed empty.** Dragonfly accepts `XGROUP CREATE ... ENTRIESREAD` but reports no count, so an entry added before the first check looked like a trim. The node now keeps the count it made the group with. A group made by another node on Dragonfly can still report one false loss after a full trim.
- **Fail-safe keeps the last value when its local entry expires before the keep runs.** A write under fail-safe keeps its value after the local commit; when that step ran late (a starved thread pool, or a local lifetime shorter than the write path), the local entry had already expired and the value was dropped as if a peer had removed it, so a failing generator later found nothing to fall back to. The kept value now stays, at the entry's size, when the entry left by its own expiry, and is still dropped when a removal, an invalidation, a newer write or the tier's compaction took it. A cache configured with fail-safe in its default or a named policy tracks this from construction; one given fail-safe only at a call site starts at its first fail-safe write, so a write already under way then is not tracked.
- **Redis Pub/Sub events reach the other nodes when the connector's database prefixes its keys.** The Pub/Sub topic published through the connector's `Database`, so a `WithKeyPrefix` database put the key prefix in front of the channel, while the subscription carried none. Every event was lost: Pub/Sub has no poll to fall back on. It now publishes through the multiplexer's own database, like the subscription. A connector whose `Database` is a decorator of its own no longer sees these publishes; the stream entries and cache commands still go through it.

- **The Redis Streams doorbell reaches the other nodes when the connector's database prefixes its keys.** A connector whose `Database` is a `WithKeyPrefix` database published the doorbell on the channel with the key prefix in front, while the subscription, taken through `Subscriber`, carried none. No node was ever woken, the subscription still read as live, and an invalidation reached the other nodes up to one `NotifiedPollInterval` late (5 s by default, or `PollInterval` when that is set). Every release with the doorbell publishes this way; it became visible in 3.1.0, when the notified interval went to 5 s. The doorbell is now published through the multiplexer's own database, so it gets the multiplexer's `ChannelPrefix`, as the subscription does, and no key prefix. A connector whose `Database` is a decorator of its own no longer sees the doorbell.

- **A Redis Streams reader whose doorbell does not deliver goes back to `PollInterval` by itself.** A reader kept `NotifiedPollInterval` for as long as its doorbell subscription read as live, also when no doorbell ever arrived: a writer that does not ring, or one that rings another channel name, left every invalidation up to one notified interval late with nothing in the logs. A wait that began with the doorbell live, ran its whole interval and then found another node's entry is now counted as an unannounced read. After two in a row, with no doorbell arriving between them, the reader logs a warning ("Entries of other nodes reached topic ... with no doorbell"), records the telemetry event `uipath.caching.topic.doorbell_missed` with a `topic` tag, and polls at `PollInterval`. It returns to `NotifiedPollInterval`, with an information log line and `uipath.caching.topic.doorbell_recovered`, once a doorbell arrives and no read was unannounced for 12 notified intervals, or when the subscription is taken again. Nothing changes for a topic whose doorbells arrive, or with `NotifiedPollInterval` equal to `PollInterval`. A stream that mixes ringing and silent writers may not trigger it; set `NotifiedPollInterval` to `PollInterval` there.

- **The Redis Streams probe leaves no stream behind when a node dies in the middle of it.** The probe set the expiry of its key only after the reply to the `XGROUP CREATE` that makes the stream, and the check for a server that keeps the consumer groups of a deleted stream deleted the key and added it again with no expiry at all. A stream left by a node that died at either point stayed for good. The expiry is now sent right behind each of the two commands, before its reply.

- **Rehydration adopts a fresh shared value instead of generating it again.** A node that wins the per-key lock now reads the key from the shared tier first. When that copy is not yet past the rehydrate threshold (more than `1 - Threshold` of the duration left), as after another node refreshed it, the node keeps it locally and skips the generator; `uipath.caching.rehydrate.adopted` is tracked instead of `uipath.caching.rehydrate.succeeded`. A missing, aged or deadline-less copy, a copy that could not be kept because the key changed meanwhile, a failed read, or a read slower than a quarter of the rehydrate timeout (2 s at most, added on top of the timeout) runs the generator as before, and a failed or slow read is reported as `uipath.caching.rehydrate.adopt_read_failed` with a `reason` of `error` or `timeout`. Adoption needs the built-in Redis caches, which take that read as one snapshot of value and remaining lifetime in a single transaction on the primary, so the shared copy is never an old value with a new lifetime; other inner caches generate as before. A batch does the same per key and generates only the rest; if its generator then fails, only the generated keys count as failed and keep their cooldown. The lock of each key in a batch now lasts the run timeout plus that key's own cooldown, not the worst key's.

- **The memory cache statistics no longer start a metric series per flush.** With `TrackStatistics` on, each flush sent `CurrentEntryCount`, `CurrentEstimatedSize`, `TotalHits` and `TotalMisses` as tags of the cache's metric, so an OpenTelemetry exporter made a new series every flush and could grow a Prometheus scrape past its body size limit. The metric now carries only the `name` tag and the entry count as its value, and the other three are their own metrics, `<name>.CurrentEstimatedSize`, `<name>.TotalHits` and `<name>.TotalMisses`. Update queries that read those tags.

- **A connector whose `IsConnected` throws no longer crashes the process.** The connection monitor reads `IsConnected` of each connection state, also from its poll timer. A connector that throws while it cannot create its connection yet, such as one that waits for an Entra ID token, now reads as not connected, and the poll keeps running until it connects. The first failure of each state after a good read of that state is tracked as `Redis.StateReadFailed` with the exception type. Before, the exception on the timer thread crashed the process. A read that finds a state down after polling stopped starts the poll again, so the monitor sees the state come back without a connection event. The OpenTelemetry event counter keeps the exception type of `Redis.StateReadFailed`.

- **An instance move to a named destination keeps its stream holds exact, and makes the operator assert that the destination is isolated.** The application's stream maintainer holds the move's streams for the whole move and does not trim their names while it runs. The hold covers only the exact topic stream of each moved cache, not every stream that shares its prefix (an instance move refuses versioned caches), so cleanup of unrelated streams like `orders@v2` is not suppressed. The destination maintainer owns, and the start inventory exempts, only the streams of caches that have a topic, as a hash or set cache writes no stream. The inventory proves every maintainer's lock by its lease, which needs an expiry (a remaining time of 0 counts), and takes a lock whose lease expires between `GET` and `PTTL` and is replaced as the maintainer's. A versioned cache owns only its version topics. A set cache no move touches is no longer checked on each call, and the router infers nothing from key prefixes or key maps; the mover and the inventory ask a registered set cache's key map the same guarded way (a parser that throws counts as claimed). **With a named destination, a Redis set cache outside the move (a RedisSetCache, or a multilayer set with a Redis backing), or an application stream maintainer beside the router stack's, makes the start refuse unless the operator sets `InstanceMove:DestinationIsolated` (`InstanceMoveOptions.DestinationIsolated`) to assert that the destination is isolated from the application.** The library never proves the assertion and the operator guarantees it. The start checks configuration only, with no connection and no `INFO`: it refuses when the destination and the application (or a set's connector) are configured with an identical endpoint, host and port, whatever the database index, since a server may accept `SELECT` and ignore it. Only the configured endpoints count, not those discovered from the topology, such as a replica two configurations share. It catches nothing else: aliases, proxies, replicas and DNS names are the operator's to guarantee. Set caches with no Redis behind them are never gated, and the Redis ones refuse every call until a start has passed. While an instance move can run, the application's stream maintainer must be registered the standard way, by type through the library's own registration, so it is built from the DI options that carry the move's hold and the key exemptions; a ready-made instance, a factory that declares the maintainer as its result (also as a method group) or a derived type refuses the router start, and the reason names the kind. A factory that does not declare what it builds is unknown and is not refused, since finding out would build every hosted service of the application early. The registration by type counts as the application's maintainer whatever its options say. The destination maintainer runs only when the stack's topic factory selects Redis Streams. The topic provider of a stack is resolved once per start attempt and belongs to that stack, so two routers that share a stateful topic factory never replace each other's provider. The application maintainer holds the move's streams only when a stack publishes over Redis Streams, the router's or the source's, so with Pub/Sub or no broadcast on both sides no cleanup is suppressed. When a Redis set needs the assertion, the application's connector is also checked against the destination's, with or without a maintainer, and the configuration checks run before the destination is connected or any topic factory is asked. The selection is reset at the start of each attempt, also with no named destination, so a retry from Pub/Sub to Streams checks the application maintainer's scan pattern. The move checks the scan pattern of the maintainer that serves the destination as that maintainer resolves it (a blank pattern is the one derived from its key strategy), and none when the destination's transport is not Redis Streams or no maintainer serves it. A destination with no maintainer names its stream namespace escaped, and the stream inventory escapes it too, so a namespace with glob characters, such as a bracket character class, is no longer refused or misread. The check that no cache claims a key the destination maintainer writes probes the exact topics the stack owns, and only the quarantine keys of the topics the maintainer scans. The factory is asked in the start attempt and never while the router is built, so a failing formatter factory leaves the source route available. A stack that writes no Redis Stream leaves the move no stream key to exempt from the inventory, drain or retire, so a stream with a cache's name is left alone, and an operator may allow it by its exact name; the topic caches still feed the destination subscription readiness and the drain need on Pub/Sub, a hold an earlier Streams attempt took is let go only once the state confirms it, and the presence of a topic factory is read without activating one. The isolation requirement of a named destination (`DestinationIsolated`) depends only on the registrations and the configuration, never on the transport a topic factory selects: it is required when a Redis set outside the move exists or when a second stream maintainer is registered beside the stack's, so an operator on Pub/Sub may need to set it. It is checked once, when the router is created, and a refusal throws `InvalidOperationException` before anything starts, so no server is contacted and no topic factory or formatter is resolved; the endpoint overlap check is unchanged. The cutover, the node entry and its source mirror start with the router as before. The transport is still asked afresh in each library start attempt, for the maintainer pattern, the stream hold and the stream keys. An instance move allows no mixed transport: the source stack and the router's stack must both use Redis Streams or both use Pub/Sub. Each library start attempt checks it after the per-attempt selection, and a mixed selection refuses the attempt with a message naming both transports, so the sets stay closed and a later attempt retries. The check compares the actual transports: Redis Streams, Pub/Sub, broadcast off and an unknown provider are four different cases, so Pub/Sub on one stack and broadcast off on the other, or a transport the library cannot identify, refuses the attempt too, and the message names both. The stream names of the library are classified the same way on every path (allowance, unclaimed check and inventory): with no stack writing Redis Streams, a stream of the namespace that an operator allows by its exact name no longer counts in the inventory, so it blocks neither the destination admission nor the source retirement, and it still counts as a stream when a stack writes Streams. An endpoint whose port the client has not resolved (0) matches only another unresolved port of the same host, as the default port depends on TLS.

- **A router registration serves one service provider.** The router builder binds to the first service provider that resolves the router, and a different provider that resolves it gets an `InvalidOperationException`: build a new service collection for each provider. `InstanceMove:DestinationIsolated` is read only when the move has a named destination, so a value that is not a boolean no longer breaks a router with no such destination. The reserved maintainer keyspace is set on every start attempt and cleared when a retry runs no stream maintainer.

- **`RedisConnector.GetEndPoints(configuredOnly: true)` lists the configured endpoints before the connector connects.** Before, an unconnected connector listed none. It now reads them once from its configuration, with no connection and no logging, and keeps using the multiplexer's configured endpoints after it connects. A host given with no port lists the default port, as the client takes it on connect. `GetEndPoints(false)` still lists none before connecting. An endpoint an `IRedisConnectionConfigurator` hook adds or changes is seen only after the connector connects.

- **An instance move keeps its allowed keys in one immutable record, written at the start on both instances.** The start writes the approved sets once to `mg:{group}:allowed` on the source and the destination, before the state leaves `Off`: the guarded state write of the start is bound to the record's checksum, so no state past `Off` exists without it. The record holds a version, the start epoch, the two sets and a SHA-256 checksum; it is never synced, backfilled or rewritten, and a record with other content is a conflict. The gates, the mover, the marker sweeper, the close canary, the drain certificate and recovery all read the record from both instances and refuse with `allowed_keys_unreadable:abort_the_move_and_start_it_again` when either copy is missing or the two differ, so the sets can no longer vary with the leader, the sync path, an interrupted commit or a partial field. The state hash and the control records no longer carry `ak:src` and `ak:dst`, the control sync fills in nothing, and recovery never restores allowed keys into a rebuilt state: it checks that the record exists and agrees, and the move goes on with the recorded keys, also when the state hash was lost in Copying. Every later gated write stays bound to the record's checksum, fixed for the move's life. The abort to `Off` stays open when the record is missing, and the record is deleted when the state is back at `Off` and when the sweep of a finished move is confirmed. A move started by a build that kept the keys in the state hash has no record and is refused until it is aborted and started again. The switch, and the recovery of a pending switch, refuses instead of entering Switching and never leaving it when the record cannot be read. A replacement leader reads its own `AllowedSourceKeys` and `AllowedDestinationKeys` only for a fresh start, and a reserved name with a malformed group in them is refused with `start.allowed_key` instead of throwing. A single string in either setting is refused at startup, naming the setting, instead of being read as unset, also when another provider supplies indexed entries beside it. With no allowed key, the mover builds and encodes no opposite key.

- **A router that fails to start keeps showing its first error, and the instance move source inventory knows the application's maintainer lock and checks its sets.** A container that does not keep a failed singleton calls the router factory again with another service provider object; that call used to throw the one-provider refusal and hide the real error, and now rethrows the exception of the failed creation, with its stack (a first call that succeeded still refuses a different provider, and the provider the builder is bound to may try again). The `instance.source_inventory` gate counted the lock of the application's own stream maintainer on the source as a foreign source key; it now takes it for a library name, from the application's key strategy, once a lease value proves it. Under a suffix layout, a key that matches a registered set's scan pattern is now counted as that set only when the set's key parser and ownership predicate agree, as the set drain does. An instance move of a group still starts only after a key move of the same group reached Done; the how-to now spells out the order.

- **An instance move can leave a capped number of leftover in-place keys on the source.** `InstanceMove:Leftovers:MaxInPlaceKeys` and `MaxInPlacePercent` (both `0` by default, which changes nothing; the larger cap applies) let the start pass when the source holds that many in-place keys of the move's string and hash caches that no scan of the move can select. The source inventory counts them apart from invalid and foreign keys, the gate line shows `in_place=<count>/<cap>,in_place_no_ttl=<count>,base=<count>`, and a start above the cap is refused with `in_place_over_cap`. `InstanceMove:Leftovers:RequireExpiry` (default `true`) tolerates only a leftover that has an expiry, read with a pipelined `PTTL` of the leftovers alone, so a rollback to a build that reads in-place names serves an old value only until it expires; `in_place_no_ttl` shows on the gate line, and `false` accepts permanent leftovers. `LogKeyNames` (default `false`) adds the 20 smallest tolerated key names to the start alert; the names are collected only then, a name over 1024 bytes is skipped (the alert then says `names_skipped=true`), so the read holds about 40 KiB of names at most. A set whose key map throws on a key now counts as invalid when the drain of its group reaches that map before the key's owner, whichever set of the group the key's pattern belongs to. A tolerated key stays on the source and is never copied, read or deleted by the instance move, its sweep after Done included, until it expires or the source is retired. Tolerance is on while either cap is above zero, and with no cap the start reads leftovers as the foreign or invalid keys they were before. The close never refuses a leftover that passed the safety test, whatever the caps of its leader, and the percent counts each owned key once. The leftover listing has its own budget (`ForeignSourceKeyListingMaxBytes` applies to foreign keys only) and counts what it cannot list without failing. The close gate only raises `instance_leftovers_grew` when a cap above zero is passed, also for a leader that takes over a pending close. The start alert names the 20 smallest keys. A set whose key map throws on a key its pattern matches is now counted as invalid, not listed as a foreign key that the close would later fail on. New gauges `uipath.caching.keymove.leftover_keys` and `leftover_cap`. See [the key move guide](docs/how-to/key-move.md).

- **An instance move can leave a capped number of unclaimed keys on the source.** `InstanceMove:Leftovers:MaxUnclaimedKeys` and `MaxUnclaimedPercent` (both `0` by default, which changes nothing) let the start leave keys under the data affix that no cache of the move claims, no final-format scan can select and no library name covers, as they combine like the in-place caps: the larger of the count and the percent of the distinct owned data keys applies, `RequireExpiry` and `LogKeyNames` apply to both kinds, and a key without an expiry blocks the start. The tolerated keys are never copied, read or deleted, the sweep after Done included, and the destination stays strict. The `instance.source_inventory` gate line gains `unclaimed=C/CAP,unclaimed_no_ttl=K` before `base=`, an over-cap start is refused with `unclaimed_over_cap`, the `instance_leftovers_tolerated` alert carries the unclaimed counts and digest, and the gauges `leftover_keys` and `leftover_cap` report a `kind` of `unclaimed` beside `in_place`. Unlike an in-place leftover, an unclaimed key is read at the close with the current leader's caps: with both unclaimed caps at zero it is an invalid key and blocks the close, as before the kind existed, and with a cap above zero the close never refuses it and raises `instance_leftovers_grew` only when the count passes that cap.

- **An instance move refuses to start when its nodes advertise different leftover caps.** A node that tolerates leftovers now advertises `InstanceMove:Leftovers` caps and `RequireExpiry` in the `lc=` token of its router entry, and the leader of a fresh start refuses with `instance.fleet:leftover_caps_differ:<values>` when a fresh node advertises another value than its own, listing the distinct values with their node counts and no node name. A node whose caps are all zero advertises nothing, as a build that predates the caps does, so a fleet that tolerates nothing starts as before; a leader that tolerates leftovers refuses while an older node is in the fleet. The comparison is made again on the node views the start reads last. The caps are not stored with the move, so a leader that takes over a pending start or a close reads its own: keep the caps the same across the fleet for the whole move.

- **A key move on an application connection without `allowAdmin` reads its health through a script instead of pausing.** The health read needs `INFO`, which the client refuses without admin mode, and the start dry run and the mover read that refusal as red and waited. The mover, the start dry run and the done sweep now try `INFO` and, on that refusal, read the same text through `EVAL redis.call('INFO')`, sent to the node being read with no key, so the memory, CPU, replication-lag and latency rules apply and the rate ramps as with admin mode, and a move without admin copies and reaches done. Only when the server refuses the script too (an ACL, a disabled command, a service without scripting) does the key move hold `StartKeysPerSecond` and `StartBytesPerSecond` without ramping, as an instance move does, and raise the `health_admin_unavailable` alert once for the group, however many units hold, however long it lasts and whether the dry run, the mover or the done sweep sees it, and again only after a read that worked in between; then the memory rules, the load limits and the mover latency backoff of the running mover are not evaluated, while the start memory headroom gate, the OOM backoff and the schedule windows still apply. Any other failure of the read still reads red, and when the nodes fail differently, a failure that is no refusal is the one that counts. When only some nodes refuse, the nodes that answered are judged first: a red or amber verdict among them (memory, a replica down, load) pauses or slows the move as usual, and only when they are green do the refused nodes hold the rate at its start. The alert still names the refusal then, once until a complete reading with no refusal ends the episode, and an amber dry run keeps its slower rate when a refusal follows. A replica that refuses the read of its run id is left to the primary for the scan, in the start dry run too. The alert is raised while the move or the dry run is paused as well, and the done check treats a refused run id as no evidence instead of failing. A start whose primary run id is refused with `allowAdmin=true` by an ACL is blocked as `start_blocked`, not as a failed step. A key move still needs the run id of each primary over the application connection to scan, so the start now blocks with `start.server_preflight:server_identity_admin_or_script_required` when neither admin mode nor a script can read it, instead of passing and then copying nothing.

- **A group enabled for an instance move before its key move now reports a distinct reason while its writes fail closed.** The key move gives the group a newer identity on the source's control record, so the older instance state on the destination conflicted with it and the nodes reported only `identity_conflict`. When the destination holds only the unused initial Off enrollment and the source shows a finished key move of the group with a higher identity, the nodes and the leader's control upkeep now report `instance_state_before_key_move` instead, with a detail that names the group and both identities and points to the guide. Writes still fail closed, and the detail names no record to delete. An instance enrollment made before the key move has to be removed before the first instance enable, after checking each of its records; see [Register an instance move](docs/how-to/key-move.md#register-an-instance-move).
- **The report for an instance state older than a finished key move no longer blames an enrollment that a start has moved on, and never delays claim recovery.** An enrollment with a pending acquisition is no longer taken for the unused initial enrollment, and keeps the plain `identity_conflict` where it conflicts. The nodes and the leader's control upkeep also keep the plain `identity_conflict` when the destination's own control records show a newer or conflicting identity, including a record level with the source's. The specific alert now replaces the plain one instead of following it: a node raises the plain alert only after it has read the key move. The upkeep drops its report when the enrollment moved on while it looked, and recovers the claims before the optional look at the source; the whole look has one deadline of a retry interval and leaves the plain conflict when it runs out, so a stalled read delays neither this group nor later ones. A node's `instance_state_before_key_move` alert carries the detail of the view that raised it, the leader's report names its group, and a refused cache read no longer waits on the look.
- **The reports for an instance state older than a finished key move stay in step with the view they were read for.** The source's key move is still read outside the node's read hold, but its answer is applied, and the alerts taken, under that hold and only for the view it was read for: an answer for an enrollment that was replaced meanwhile is dropped. The leader's step stays closed on the conflict but holds back its plain `identity_conflict` notification while the key move is being read, so the specific alert replaces it. Destination control slots that disagree at the enrollment's epoch keep the plain conflict even when the source holds a higher record, and the leader's control upkeep tells the plain conflict when the final reread of the enrollment fails, not only when it runs out of time, and applies the same rule to destination slots that differ in state or direction. The leader also drops a plain `identity_conflict` that the view upgraded after the step was planned, and a conflict that comes back after an enrollment change or an outage gets a diagnosis of its own.
- **The `identity_conflict` report of a group under an instance move holds up against races and callback failures.** A diagnosis that was in flight while the conflict cleared and came back is dropped, so the returning conflict is read again. The leader takes the pending diagnosis and the view under one lock, and keeps the plain alert whenever the rules of the view report it, as they can during a destination outage. An exception thrown by the alert callback of the control upkeep is logged and goes no further: it is no longer taken for a failed read, which raised `identity_conflict` after a successful diagnosis, nor reported as `upkeep_failed`, and it no longer ends the upkeep unless the upkeep itself is cancelled.

- **`abandon` is refused on an instance move group.** The approval was accepted at `Done`, but once the sweep had finished the abandon could not reopen the move claim, and the `cold` marker it wrote made the group retry it on every leader pass. `ApproveAsync` now answers `NotApplicable` and stores nothing, and the leader removes an `abandon` approval or a `cold` marker already on a done instance move group, with the alert `abandon_marker_cleared`. On an instance move `Done` has no exit: roll back before `Done`. Key moves abandon as before.
- **A busy machine no longer makes the start preflight report a clock skew that was not there.** A thread pause between the two local clock reads looked like a stepped clock and failed the check with `clock_skew`. The same false reading also raised the `clock_skew` alert of a running move. The pause now widens the uncertainty of the reading, so only one near `KeyMove:ClockSkewBound` still reports.
- **A key move dry run no longer counts the keys of another group.** A key that only caches of other registered groups own, and that the group's scan pattern also matches, was counted as `no_target` or `ambiguous`, so the start waited with `start.unsettled_keys`. The dry run now leaves it out of the report, as the mover leaves it alone.
- **A read during `returning` no longer goes back to an older value after a write that failed halfway.** A write of a cache with an origin set the standard key and then deleted the in-place key. When that delete failed, or the group moved to its next stage between the two steps, the older in-place value stayed behind the new one, and readers got it back once the standard key expired or was deleted. Whole writes and deletes of string and hash caches now delete the in-place key first, so an older in-place value never stays behind a newer standard one. When a write stops halfway, the new value is not stored: readers get the value the standard key still holds until the write or delete is repeated or that value ends, or a miss when it holds none. The write or delete of the standard key is not retried after the call, because a late retry could undo a newer write of another node: the call answers `Unknown`. When the group changes stage between the steps, the call runs again under the new stage. In every stage, the life of a string set is now counted from its deadline when the value is written, so a slow earlier step no longer makes the value live longer.

## [3.1.1] - 2026-11-10

### Added

- **A code fix for the two 3.1 interpolated-key compile errors.** Under C# 12 or older, a constant interpolated key (`$"fixed"`, `$"{Const}:x"`) is ambiguous
  (CS0121): the fix makes it a plain string (`"fixed"`, `Const + ":x"`). In an expression tree, such as a Moq `Setup` lambda, an interpolated key does not compile (CS8952):
  the fix wraps it in `FormattableString.Invariant($"user:{id}")`, which keeps the key text. Fix All applies either to a document, project or solution. It ships in
  `UiPath.Caching.Abstractions` with the UIPCACHE001 fix.
- **Warning for an uncapped local tier.** `InMemoryRedis` logs one warning, when the provider is first created, if neither `LocalMaxExpiration` nor `DefaultCachePolicy.LocalExpiration` is set (`TimeSpan.MaxValue` counts as unset), since a local copy can then outlive what the application expects if a peer's invalidation is lost.

### Changed

- **Dependency floors.** Unchanged from 3.1.0. Only the test pins in `Directory.Packages.props` moved.
- **A Redis Streams entry and its doorbell go out in one command, and an array remove announces its keys together.** While no doorbell is in flight, a publish on the stream's default channel runs the entry and its doorbell in one Lua script, so the doorbell costs no command of its own and, on a cluster, peers are woken a round trip sooner; a publish while a doorbell is in flight adds a plain entry and folds its ring into the next one. A server that refuses scripts (ACL, scripting disabled, or no PUBLISH from a script) turns the script off for that topic, which then sends the two commands as before; a busy or loading server does not turn it off, a script that adds the entry but may not publish keeps that one entry and rings with a doorbell of its own, a connection that prefixes keys or channels sends the two commands too, and a failed add sends no doorbell. `RemoveAsync` with an array of keys now starts every key's invalidation together instead of one after another, so the batch costs one round trip and its doorbells fold into one; each key is still announced and logged on its own, and a key whose announcement fails is reported as a failed remove without keeping the others from being announced.
- **No read mark when `RefreshLocalOnPeerWrite` is off.** A local hit no longer marks the entry as read when the policy sets `RefreshLocalOnPeerWrite` to false, which saves a clock read and a write per hit.

### Fixed

- **Interpolated keys format with the invariant culture.** `CacheKeyHandler` formatted holes with the current culture, so nodes with different cultures built different keys for one value and missed each other's invalidations; a negative number under a culture whose minus sign is U+2212 was one case. Keys whose holes are culture-sensitive, for example `DateTime`, `DateTimeOffset`, `DateOnly`, `decimal`, `double`, `float`, and negative numbers under some cultures, can change once on upgrade, but only when the node's culture formats that value differently from the invariant culture (a `double` under en-US does not change; dates under en-US and numbers under de-DE do). A 3.1.0 node and a 3.1.1 node build different keys for those values until every node runs 3.1.1, so while both run, an invalidation from one version does not reach the entries the other stored under its key; those stay stale until they expire or are removed or overwritten, and an entry with no expiry can stay stale indefinitely, which matters for caches such as permissions. A `string` key built with `$"..."` for an entry also read through an interpolated key must now use `FormattableString.Invariant` or `string.Create(CultureInfo.InvariantCulture, ...)` to keep matching.
- The Redis profiler no longer starts its flush timer before its dependencies are set. A constructor that stalled past the first flush interval made the flush loop fail with a `NullReferenceException`, stop flushing, and rethrow on `Dispose`.
- **No false stream loss on Redis 6 after a lost group create.** A create at the head of an empty stream whose reply was lost may still make the group. When the next
  read found that group rather than a retry, a check before the read took the stream's first entry for a trim and cleared the topic's local tier. The reader now records the empty
  head when the create fails, as it already did for a create at `0-0`.
- **A queued subscribe tick no longer retries a disposed connector.** A disposed connector is no longer retried by a subscribe tick already queued on the thread pool.
- **The large-value audit logs writes, as documented.** With `AuditEnabled`, a value over `LargeValueThreshold` logged a `Warning` on every Redis read
  of it, so one large value stored by design warned on every read. Reads no longer warn. Writes now do, where the caller can shrink the value: one
  `Warning` per oversized string value, hash field or hash metadata written by `RedisCache` and `RedisHashCache`, so an app may see warnings it never saw
  before. The log names the caller's key, so a key masking policy applies as it does elsewhere. A write that only deletes an expired entry is not
  audited, and a `LargeValueThreshold` of zero or less turns the hash audit off, as it already did for strings. An app that raised `LargeValueThreshold`
  to quiet the read warnings can lower it again.

### Documentation

- **A peer's write drops a local copy nobody read.** `RefreshLocalOnPeerWrite` keeps and refreshes only a copy a local hit read since it was stored and within its local expiration; any other copy is dropped on a peer's write. The `CachePolicy` XML doc and the settings reference now say so, as [concepts](docs/concepts.md#refresh-on-a-peers-write) already did. A test that stores a key, changes the distributed tier behind the cache and then expects the local copy must allow for that drop.
- **Mocks must set up the `GetOrAdd*` members.** Code moved from a `GetAsync` and `SetAsync` pair to `GetOrAddAsync` calls a member a test mock may not have set up, and a loose mock returns the default (`null`) without running the generator. Set up the members listed in [choosing a GetOrAdd overload](docs/how-to/choosing-a-get-or-add-overload.md#what-runs-and-what-a-test-sees), or test against the in-memory provider.
- `RedisStreamsTopicOptions.NotifyMinInterval`: keep it at zero, the default since 3.1.0, for any cache where a stale entry is wrong, such as permissions or addresses that change often. A positive value lets other nodes serve the old value for up to that long. The broadcast guide now has a [doorbell spacing](docs/how-to/broadcast.md#doorbell-spacing-notifymininterval) section, and the 3.1.0 entry no longer says 25 ms.

## [3.1.0] - 2026-11-05

### Added

- **`GetOrAddResultAsync`.** Returns `CacheResult<T>(Value, Expiration, WasGenerated)` so a caller knows whether its own generator produced the value: `false` for a hit and for a call
  that waited on a concurrent caller's generation. `Expiration` is the entry's stored expiration (null when unknown, when the entry has no expiry, or when nothing was stored). Available on `ICache` and `ICache<T>` in the closure, state and
  owner-and-argument forms; a cache outside the library gets a default that wraps the generator, at two allocations per call for the closure form and four for the state and owner-and-argument forms, plus a boxed state machine when the call completes asynchronously; it reports `Expiration` only for the `DateTimeOffset` form when its generator ran and returned a value other than null or default.
- **Owner and argument for a static generator.** `cache.GetOrAddAsync($"user:{id}", this, id, static (self, id, ct) => self.LoadAsync(id, ct), policy, ct)` hands the generator
  an owner and one argument, so a call that needs `this` and one value has no closure and no tuple. Extensions on `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>` for every
  state `GetOrAdd*` operation and `GetOrAddResultAsync`, with `CacheKey` and interpolated keys; a hit allocates nothing.
- **Interpolated keys on every `ICache` and `IHashCache` operation.** Pass `$"{tenantId}:{userId}"` where a key goes, on `ICache`,
  `ICache<T>`, `IHashCache` and `IHashCache<T>` (and `NullCache`, `NullHashCache`): the text is written to a 256-character stack buffer (a longer key rents from `ArrayPool`), so a local hit
  allocates nothing. Values format in the current culture, as in any string interpolation. A string
  or `default` key binds to the `CacheKey` member as before; a constant interpolated string binds to the interpolated member under C# 13 (see Changed). Implementers add `ISpanKeyCache`, `ISpanKeyCache<T>`,
  `ISpanKeyHashCache` or `ISpanKeyHashCache<T>` to serve the key without a string; any other cache gets the `CacheKey` member.
- **`RefreshLocalOnPeerWrite`** (per policy, on by default). When a peer writes a key held in the local tier and read within its policy's local expiration, the node
  keeps serving its copy and refreshes it from the distributed tier in the background instead of dropping it. An entry no local read has hit
  in that time (or since it was stored) is dropped as before, with no master read; a refreshed copy keeps the last read time of the one it replaces. Removals, topic-wide invalidations, subscription gaps
  and a disconnected distributed tier still drop at once. Set it to `false` for data that must be read after a peer's write, such as revocations.
  Outcomes are reported as the metrics `cache.peer_refresh.started`, `.kept`, `.discarded`, `.dropped` (tag `reason`, including `idle`) and
  `.read_ms`, per drained batch; a drop with reason `timed_out` or `failed` also raises an event. `InMemoryRedisCacheOptions.Timeout` now rejects
  zero and negative values other than `Timeout.InfiniteTimeSpan` at registration, which leaves the refresh's queue wait and read unbounded.
- **`RefreshLocalRetryWindow`** (per policy, default 100 ms). For this long after the first peer write a held copy misses, a refresh that could not settle (a peer wrote the key
  again, a key sharing its stripe changed under the read, its read timed out or waited past `Timeout`) is read again and the copy stays served, instead of being dropped so that the
  next call reads the distributed tier on the request path. In a multi-node load test with peers writing a hot key many times a second, about 1.7 % of requests found their copy
  dropped this way and paid a Redis read in the p98-p99.5 band. The copy is served stale for at most the window plus two `Timeout`s, so the default leaves the documented bound of
  about 4 x `Timeout` unchanged. Zero drops after one re-read, as before. A failed read, a key gone from the distributed tier, a peer's removal, losses and a disconnected tier still drop at once.
- **`cache.background_write.fill_refused`** metric (tag `reason`: `changed`, `in_flight` or `untracked`), counted each time a local fill from a distributed read is
  refused because the key's stripe changed since the read began, a write of the key or stripe was in flight, or the read began before counting started.

- **`RedisStreamsTopicOptions.AutoAck`** (off by default). Reads with `NOACK` and sends no `XACK`, so the group keeps no pending list and
  the pending-entry recovery is skipped after the entries an earlier run left pending are read once at start. A read that fails may
  have been delivered, so it is reported as missed events and the local tier is cleared rather than left stale, when a failure streak
  starts and again when a read ends it.

- **`InMemoryRedisCacheOptions.PeerFieldUpdates`** (off by default; `PeerFieldUpdateMaxFields`, 16, and `PeerFieldUpdateMaxBytes`, 1024). A small
  `HashReplace` write tells the other nodes which fields it wrote, and a node whose local copy of the hash is exactly one write behind (its own writes that the copy already holds do not count, and the copy waits for the events of the other nodes' writes that landed before them) adds
  them to a copy of its own instead of dropping it and reading the whole hash on its next call. A copy that is further behind, has no version,
  or a write that is a replacement of the key, a removal, over the limits or by a node that does not count, is dropped as before, except an event that is no newer
  than the copy and of the same epoch of the hash, which the copy already has and which is ignored (a late event used to drop the copy, and the read it caused was then hit by the next late event). The count's high bits name the
  epoch, drawn when a write makes the hash, so a hash made again after a removal, an expiry or an eviction is never taken for an earlier state of the old one. A failover that loses
  acknowledged writes can move the count backwards inside one epoch; the events of the writes it repeats are then ignored rather than dropped, until the reconnect clears the local tier or the TTL ends. Every write of a
  hash then also counts the hash's writes in a reserved `_version_` field (hidden from reads, rejected on writes), in the write's own
  transaction, so the TTL and the fields stay atomic. A `RemoveFieldsAsync` that empties a hash leaves the count behind until the key expires.
  Turn it on once every node that writes the hashes runs this version.

- **`RedisStreamsTopicOptions.NotifyMinInterval`.** The least time between two doorbells, zero by default and at most 1 s.
  Rings during the interval fold into the next doorbell, so a burst of writes wakes each consumer at most once per interval instead of
  once per write; the first ring after a quiet period still goes out at once.

- **`RemoveFieldsAsync` on `IHashCache` and `IHashCache<T>`.** Removes the named fields with `HDEL` (in commands of
  `RedisCacheOptions.HashFieldBatchSize` fields, 1000 by default, all in flight together), drops the hash from the local tier of the
  writing node, and announces the key as removed, so every node, an older one too, drops its whole local copy of the hash: an entry is replaced
  whole, never patched, which keeps a read that races the removal from bringing a removed field back. A hash left without fields is gone. A
  reserved `_word_` field name is rejected, as on a write. The `CacheKey` overload is a `sealed` member served by `ISpanKeyHashCache` and its `<T>` sibling, on the
  library's hash caches and `HashCache<T>`; any other hash cache throws `NotSupportedException`, as does an `ISpanKeyHashCache`
  that does not override it.

- **`RemoveManyAsync` and `SetManyAsync`** on `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>` (`sealed` members served by
  `ISpanKeyCache`, `ISpanKeyCache<T>`, `ISpanKeyHashCache` and `ISpanKeyHashCache<T>` on the library's caches, `Cache<T>` and `HashCache<T>`,
  which gain them with default bodies so an existing implementation still loads; any other cache gets the same calls through its
  single-key members). They take an `IEnumerable` and return the keys that
  failed, empty when all succeeded. One command per key, so no `CROSSSLOT` on a cluster, with the commands of a chunk all in flight before
  any is awaited and then the chunk's events likewise: about two round trips of wall time per chunk, whatever the key count or slots.
  The input is read in chunks (`InMemoryRedisCacheOptions.BatchChunkSize`, 500; `BatchConcurrentChunks`, 2), so memory stays with the chunk
  and a million keys is fine; only the failures are kept. A failure never stops the rest. The call is awaited under
  `BackgroundDistributedWrite` too, and waits for the pending background writes of its keys, and only those. A removal drops L1 first and is
  announced even when its delete failed, as `RemoveAsync` does; a set whose write failed gets no event. The caller's cancellation throws,
  between chunks and within one; what ran stays done. A key named twice in a chunk ends as its writes in order would leave it; across
  chunks, which run two at a time, their order is not set.
  `InMemoryRedisCacheOptions.BatchTopicInvalidationThreshold` (off by default) replaces the per-key events of an input of known size above
  it by one `TopicInvalidated` event after the writes, which makes every node drop its local tier of the topic, for every cache sharing it, and is counted as the
  `cache.batch.topic_invalidation` event. A node that does not know the event ignores it: turn the threshold on once all nodes run this
  version. If that event fails, every key of the call is returned.
  The hash `SetManyAsync` takes one `HashCacheEntryOptions` for all its hashes; the overload without one replaces each key. `RemoveAsync(CacheKey[])` and the batch `SetAsync` are
  separate calls, and on a cluster they too run one command per slot (see the slot entry under Fixed).

- **`CachePolicy.BackgroundDistributedWrite`.** Opt-in per policy (`Caching:Policies`, or the default policy for the
  whole cache): single-key `SetAsync` and the write after a `GetOrAddAsync` miss, on the cache and on the hash cache, return once the
  value is in L1, and the L2 write, then a set's event, run detached. The value is local for `LocalMaxExpirationDisconnected` until the L2 write
  succeeds, then for its normal lifetime; writes to one key keep their order; `InMemoryRedisCacheOptions.MaxBackgroundWrites`
  (default 8192) bounds them, with the foreground as the overflow; `BackgroundWriteDrainTimeout` bounds the wait for them
  when the cache is disposed (`Timeout.InfiniteTimeSpan` waits for them all; those it cancels stay local only and are counted
  under the `drain_cancelled` stage). Batch writes, `RemoveAsync`, `TryAddAsync`, refresh, metadata writes and a fill under the distributed lock are
  unchanged, and wait for the background writes of their key; a background write in turn waits for every write of its key
  issued before it, and an awaited write that lands after a newer background one leaves that one's value local, as does an L2 read
  that began before a write or removal of the key; such a read is not kept locally, nor is one of a key sharing the
  written key's stripe (one in 1024), and the next read keeps it. The caller's token ends the wait. The `IDistributedCache` adapter always writes in the
  foreground, as its payload may be memory the caller reclaims on return. A failed background step is logged and counted as the `cache.background_write.failed` event.

- **`IPolicyDefaults`.** `ICacheFactory.PolicyFactory` moves to this interface, which `CacheFactory` implements, and
  `Cache<T>` and `HashCache<T>` read it from a factory that implements it. `ICacheFactory` is left with no default
  member, so `new Cache<T>(factory)` over an NSubstitute substitute no longer throws `ArgumentNullException` on
  Castle.Core 5.2.1, which fails on a call to a default interface member (castleproject/Core#684).

- **State overloads on the hash caches.** `IHashCache` and `IHashCache<T>` gain `GetOrAddAsync` members that take a
  `TState state` before a `Func<TState, CancellationToken, Task<IDictionary<string, T?>>>` generator, for every
  expiration, set-option and policy variant of the closure ones (the policy-less `IHashCache` ones in
  `HashCacheExtensions`). The `CacheKey` ones are plain interface members, and an interpolated key goes to
  `ISpanKeyHashCache` (`ISpanKeyHashCache<T>`), which gains the same members, or else the `CacheKey` state member. Every
  library hash cache, Redis included, hands the state to the generator without a closure.
- **A state overload of `GetOrAddWithExpirationAsync`** on `ICache` and `ICache<T>` (the policy-less `ICache` one in
  `GeneratedExpirationExtensions`), a plain member every cache implements; the library's caches, Redis included, hand
  the state to the generator without a closure.
- **A batch `GetOrAddAsync` with one argument for the whole call.** `GetOrAddAsync<T, TState, TArg>(entries,
  argument, generator, ...)` on `ICache` (and `<TState, TArg>` on `ICache<T>`), for each expiration variant of the
  batch overload, hands the generator `argument` before the states of the keys that missed, so it can be static. The
  argument is not a per-entry state. It is a member every cache implements: the library's multilayer and in-memory
  caches and `Cache<T>` bind a closure only for a miss or a rehydrate, and Redis and `NullCache` hand the argument to the
  generator without one.

  None of the new overloads takes a call written for an existing one: a generator that throws or returns `default` has
  no natural type and cannot be a state or an argument, and where both apply the closure member is the more specific
  (`OverloadShapeTests`).
  `Cache<T>`, `HashCache<T>`, `NullCache` and `NullHashCache` declare the new overloads as public members too, so a call
  on a public cache class takes them (`ConcreteCacheCallShapeTests`).
- **Analyzer `UIPCACHE001`: a generator that allocates on every call.** `UiPath.Caching.Abstractions` now ships an
  analyzer and code fix (under `analyzers/dotnet/cs`; a project that references `UiPath.Caching` gets them too). It
  reports, at Info severity, a generator passed to `GetOrAddAsync` or `GetOrAddWithExpirationAsync` on `ICache`, `IHashCache`,
  `ISpanKeyCache`, `ISpanKeyHashCache` and their `<T>` forms, or a class that implements one, that captures `this`, a local or a parameter (itself or through a local
  function), or is an instance method group, when a state (or batch argument) overload exists for the call; and a
  capturing lambda passed to a state overload. The fix, *Pass captured values as state*, moves the call to that
  overload with a `static` lambda: one capture is the state (`this` becomes `self`), two become an owner and an argument
  (falling back to a named tuple when no such overload binds, such as an `ICache` call without a policy or a batch call), three or more become a tuple with PascalCase element names (`(Self: this, TenantId: tenantId, OrderId: orderId)`, read as `s.TenantId`), a captured variable assigned before the call is
  passed as it is, and spelled type arguments get the state's type. It is not offered when the move could
  change what the generator reads (a captured variable assigned in or after the call's statement, inside the lambda or another function, in a loop around the call, through a `ref` alias, or in a method with a label or a `goto case`, `base`, a capturing local function), and
  only when the rewritten call compiles in place without an error. The blocking `GetOrAdd` wrappers in
  `CacheSyncExtensions` and `HashCacheSyncExtensions` now pass their generator as state themselves. The plain lambda
  stays the default, so the rule is Info; **on a .NET 10 hot path, set `dotnet_diagnostic.UIPCACHE001.severity = warning` in `.editorconfig`** so a new capturing lambda shows in the build. On .NET 8 keep it at Info: there the owner-and-argument and tuple forms the fix writes for two or more captures are slower on a hit than the closure. It has a category of its own, `UiPath.Caching`, so raising a category such as `Performance` leaves it alone.
  See `docs/how-to/choosing-a-get-or-add-overload.md`.
- **`RedisConnectionOptions.DedicatedThreads`** (off by default). StackExchange.Redis 3.x reads replies on thread-pool threads, where 2.x had a dedicated thread; set it to `true` to have each interactive connection read and write on threads of its own, so commands keep flowing while the pool is starved, at a reader and a writer thread per connection. The pub/sub subscription connection stays on the thread pool. It sets the StackExchange.Redis `DedicatedThreads` feature flag before the cache connects; the flag is read when a socket opens, so it applies to every StackExchange.Redis socket the process opens afterwards, not only the cache's, leaves sockets already open as they are until they reconnect, and is never reset.

### Changed

- **Dependency floors.** What a consumer's restore has to satisfy, taken from the packed packages:

  | Package | 3.0.0 | 3.1.0 |
  |---|---|---|
  | `StackExchange.Redis` (`UiPath.Caching`, `UiPath.Caching.Queue`) | 3.3.1 | 3.4.29 |
  | `Microsoft.Extensions.*` on net10.0 (every package) | 10.0.12 | 10.0.13 |
  | `Microsoft.Extensions.Logging.Abstractions` on net8.0 (`UiPath.Caching`, `UiPath.Caching.CloudEvents`, `UiPath.Caching.Polly`, `UiPath.Caching.Queue`) | 10.0.12 | 10.0.13 |
  | `Microsoft.Extensions.Options` on net8.0 (`UiPath.Caching.Azure`) | 10.0.12 | 10.0.13 |

  The Polly and `Microsoft.Azure.StackExchangeRedis` floors are unchanged. `StackExchange.Redis` 3.4.29 asks for `Microsoft.Extensions.Logging.Abstractions` 10.0.13 on every target, net8.0 included, so that floor holds whatever the other floors are, and only going back to `StackExchange.Redis` 3.3.1 would lower it. A project that pins the `Microsoft.Extensions` family below 10.0.13, directly or through central package management, fails restore with NU1605 (detected package downgrade); raise its pins to 10.0.13 or later.

- **A read on Redis below 7.0 costs one round trip, not three.** Without the Redis 7.0 script, every read in use is still checked for a trim past the group's
  position, but the `XINFO STREAM` now goes out with the `XREADGROUP` behind it on the same connection to the primary, so the state it reports is the one
  the read starts from and no round trip is added; the `XINFO GROUPS` that asks the server for the group's position runs once a `PollInterval`, after a
  reconnect and after a full batch, as with the script, and in between the check compares against the last id this node read. A doorbell-woken read
  went from `XINFO`, `XINFO`, `XREADGROUP` awaited in turn to one pipelined round trip. The same applies on 7.0 and later when scripts are refused,
  where the position is still asked of the server on every read.
- **Peers see a write sooner on the Redis Streams transport.** The doorbell that wakes the other nodes now goes out as soon as the previous one
  is answered (`NotifyMinInterval` defaults to zero, was 25 ms), so a burst of writes no longer holds each doorbell up to 25 ms, and with a single
  primary it is sent behind the `XADD` on the same connection rather than after its reply, one round trip sooner. One doorbell is in flight per
  topic and node, so there are never more doorbells than writes, and a consumer reads at most once per round trip whatever the number of rings;
  refresh reads follow the smaller batches. Set `NotifyMinInterval` to space doorbells apart again.
- **A Redis Streams consumer woken while a wake-up is pending throws nothing.** A doorbell or notify change that arrived while the fetch loop already had a wake-up pending released its semaphore again and caught the `SemaphoreFullException`; under IP churn in a consumer app that was about 35 first-chance exceptions a second per process. It now returns before the release, and the wake-ups still collapse to one.
- **A small batch allocates a chunk of its own size.** `RemoveManyAsync` and `SetManyAsync` (cache and hash cache) size each key chunk to what is left of a counted input, up to `BatchChunkSize`, not always to `BatchChunkSize`: a 10-key `RemoveManyAsync` on the memory tier allocates 1.8 KB, not 9.6 KB.
- **`Cache<T>` array batches copy no keys under the default key strategy.** The batch `GetAsync`, `GetOrAddAsync`, `SetAsync` and `RemoveAsync` pass the caller's array on instead of copying it with unchanged keys: a 100-key `GetOrAddAsync` that hits the local tier allocates 3.4 KB, not 5.8 KB. A custom strategy still composes every key.
- **Memory-only read miss.** A read miss on a memory-only cache returns without building entry options or a second local lookup.
- **Memory-only GetOrAdd miss.** A single-key `GetOrAdd*` miss on a memory-only cache generates without an inner read and keeps the value locally without a background-write turn; the `GetOrAdd` and `GetOrAddWithExpiration` state overloads also bind no closure. Concurrent callers still share one run.
- **The caller that starts a `GetOrAdd*` run awaits it directly.** A single-key miss that starts the key's shared run awaits the generation's own task, which takes the run out of the single-flight table before it completes; the retry after a batch or `TryAdd` gives up a key it held is left to the callers that joined it. The same goes for a Redis-only `GetOrAdd*` run, and the run locks on itself. A memory-only miss allocates two state machines less (about 400 B), a Redis-only hit about 200 B less.
- **A batch `GetOrAdd*` whose first key misses locally allocates no result array for it.** The check for an all-local hit filled an array the size of the batch while it probed; it now probes the first key before allocating, so a cold batch no longer discards that array (1.6 KB at 100 keys, 160 KB at 10,000). A full hit costs what it did.
- **Per-key read telemetry builds its tags inline.** With `KeyReadTelemetryEnabled`, a reported read no longer allocates two five-tag arrays and copies one into the tags of each dependency: each outcome's tags are built once, on its first key. A reported read allocates 208 B less.
- **A local hit on a layered cache reads a cheaper clock.** The read mark that peer refresh keeps per entry takes its second from `Environment.TickCount64` when the cache runs on `TimeProvider.System`, not from a timestamp and a 64-bit division; an injected `TimeProvider` is still read as before. The clock read went from about 35 ns to 2 ns of each local hit on `InMemoryRedis`.
- **Breaking at C# 12 and older: a constant interpolated key is ambiguous.** With C# 12 or older (the default of net8.0), `$"fixed"` and `$"{Const}:x"` report CS0121 between the `CacheKey` and the interpolated-key members. Use a plain string (`"fixed"`, `Const + ":x"`), or C# 13 (.NET 9 SDK, or `<LangVersion>13</LangVersion>`), where they bind to the interpolated member. A non-constant `$"{s}:{id}"`, a string and a variable bind the same at every language version. A bare `default` behaves as on 3.0: it binds to the `CacheKey` member at C# 13, and at C# 12 it is ambiguous with the batch overload on `ICache` and `ICache<T>`, as before.
- **Breaking: an interpolated key no longer compiles inside an expression tree, such as a Moq `Setup` or `Verify` lambda.** On 3.0, `mock.Setup(c => c.GetAsync<string>($"user:{id}", null, default))` converted the string to `CacheKey`; it now binds to the interpolated-key member, which an expression tree cannot hold (CS8952). Inside the lambda, pass a string (`"user:" + id`, or a `string key = $"user:{id}"` built before it), or `It.IsAny<CacheKey>()`.

- **A peer's write refreshes the local copy by default (was a drop).** This changes the read-after-peer-write contract: after another node
  writes a key it has read, this node serves its old copy until the background refresh lands (typically one round trip, at most about
  4 x `Timeout` with the one re-read) instead of reading the new value on its next call. Set `RefreshLocalOnPeerWrite: false` on a policy to keep the drop for that data.

- **`InMemoryRedisCacheOptions.Timeout` of zero or negative now fails at registration.** `Timeout.InfiniteTimeSpan` is still accepted and leaves the
  peer refresh's queue wait and read unbounded.

- **Reads go to the master by default (was `PreferReplica`).** This is a default behavior change: unless you opt in, every Redis read
  (values, hashes, sets, TTLs, read scripts) is sent to the master. On an Azure Redis 6 cluster a replica round trip measured about 3 times the
  master's (1.6 ms against 0.55 ms), and a replica that still holds a key the master has removed could refill an entry with stale data right
  after an invalidation. Set **`RedisCacheOptions.ReadFrom`** to `Replica` to read from replicas as before; it is `Master` by default. With `Replica`, a read of a key this node
  wrote or removed within **`RedisCacheOptions.MasterReadWindow`** (1 second by default; set it above the expected replica lag), or heard an
  invalidation for through a live local entry, still goes to the master. A fire-and-forget TTL write (`AwaitRefresh` off) starts the window when
  it is queued. A key with no local entry is not guarded against another node's write, and neither is a lost-events clear on a node holding no local entries.

- **Breaking for implementers of `IHashCache`, `IHashCache<T>`, `ISpanKeyHashCache` and `ISpanKeyHashCache<T>`.** The
  state `GetOrAddAsync` overloads are now members to implement, not `sealed` defaults over the closure ones. A mock of
  `IHashCache` or `IHashCache<T>` must set up the state member itself: a state call (and the `HashCacheSyncExtensions`
  `GetOrAdd` on `IHashCache<T>`, which calls it) no longer falls back to the closure overload's setup. `RedisHashCache`
  now throws `ArgumentNullException` for a `null` generator from the `GetOrAddAsync` call itself, as the other caches do,
  instead of from the task it returns.

- **Breaking for implementers and mocks of `ICache` and `ICache<T>`: `IStatefulCache` and `IGeneratedExpirationCache`
  are folded into them.** `IStatefulCache`, `IStatefulCache<T>`, `IGeneratedExpirationCache` and
  `IGeneratedExpirationCache<T>`, which shipped in 3.0, are removed. Their members, the `CacheKey` state `GetOrAddAsync`
  overloads and `GetOrAddWithExpirationAsync` with and without state, are now members of `ICache` and `ICache<T>` to
  implement, not `sealed` defaults; an interpolated key stays a `sealed` member that calls `ISpanKeyCache` (`ISpanKeyCache<T>`),
  whose implementers already provide the span forms, or else the `CacheKey` member. A cache outside the library implements the new
  members; one that implemented the removed interfaces drops them from its base list and keeps its methods. A mock of
  `ICache` or `ICache<T>` must set up the member it is called through: a state call (and the `CacheSyncExtensions`
  `GetOrAdd`, which calls the state `GetOrAddAsync`) no longer falls back to the closure overload's setup, and
  `GetOrAddWithExpirationAsync` no longer reads through `GetCacheEntryAsync` (`GetAsync` and `ContainsAsync` on
  `ICache<T>`) and writes through `SetAsync`. `GeneratedExpirationExtensions` and `StatefulCacheExtensions` keep their
  policy-less overloads, which call the members. Code that tested `cache is IStatefulCache` or `cache is
  IGeneratedExpirationCache` drops the test: every `ICache` has the members. The batch `GetOrAddAsync` with an argument
  is folded the same way: its three members on `ICache` and `ICache<T>` are to implement, and a mock must set them up,
  since a call (and the multi-key `CacheSyncExtensions.GetOrAdd`, which calls it) no longer falls back to the batch
  closure overload's setup.

- **StackExchange.Redis 3.4.29 (was 3.3.1).** It fixes a corrupted reply stream: a connection that reused a read-buffer segment
  another connection had released (3.3.1 and 3.4.20) kept that segment's old offset, so it read replies at the wrong position. It
  also fixes transactions on an idle connection being torn down as a dead socket when the
  replies are slower than one heartbeat (the hash writes are `MULTI`/`EXEC`), and `IBatch` commands that never completed after a
  connection drop. Commands that a dropped connection fails now throw `RedisConnectionException` instead of a raw transport or
  cancellation exception. Under RESP3 (the Azure Entra default) pub/sub now uses its own connection, opened at the first subscribe,
  so a server sees one more client per node. `Microsoft.Extensions.Logging.Abstractions` rises to 10.0.13, the floor StackExchange.Redis 3.4.29 declares.

- **`RedisStreamsTopicOptions.PollBatchSize` defaults to 1024 instead of 4096.** It is the `COUNT` of each
  `XREADGROUP`, and the reply shares the cache's connection: the commands behind it wait for it, and with a short
  `syncTimeout` on a small server a 4096-entry reply of a node catching up could take most of the timeout by itself.
  A full batch is read again at once, so catching up costs a round trip per 1024 entries. A `PollBatchSize` set in
  configuration is kept. The documentation no longer says `Limit` caps a read: neither the reader nor the publisher uses it.

- **The Redis Streams consumer polls every 5 s while its notify doorbell is live, unless `PollInterval` is set.**
  `RedisStreamsTopicOptions.NotifiedPollInterval` (`TimeSpan?`, bound from the same section and per topic) is the
  cadence while the doorbell subscription is confirmed live. Unset, it is 5 s when `PollInterval` was not set, and
  `PollInterval` when it was, so an app that configured `PollInterval` keeps its cadence. A `PollInterval` key in
  configuration counts as set even at its 250 ms default, and a global one counts as set for every topic. Only
  `AddRedisStreams(sectionName)` and the `Topics[]` entries keep an absent key unset: an app that binds the options
  itself (`AddRedisStreams(o => section.Bind(o))`, `services.Configure<RedisStreamsTopicOptions>(section)`,
  `ConfigureRedisStreamsTopic(name, o => section.Bind(o))`) counts as having set it, so set `NotifiedPollInterval`
  explicitly there for the long cadence. A reader takes the long interval from its own subscription, so entries from a
  writer that does not ring the doorbell (`NotifyEnabled: false`, another app sharing the stream, a version from before
  the doorbell) reach it up to `NotifiedPollInterval` late; where some writers do not ring, set
  `NotifiedPollInterval` to `PollInterval`, or keep `PollInterval` set. A restore of the subscription connection
  reads once, since a ring sent before the subscription is taken again is lost.
  `PollInterval` stays the cadence before the first subscribe, after a forced reconnect until the topic subscribes again, while a subscription
  connection is down, when the server refuses the subscription, and with `NotifyEnabled: false`. A set value must be positive
  and at least `PollInterval` (`OptionsValidationException` from `AddRedisStreams`, and when a topic with an override
  is made). A subscription connection failing ends a wait in progress at the long interval; a failed command
  connection does not. Failure retries and the `XINFO GROUPS` position check stay on `PollInterval`. Idle cost per
  process with 3 topics against a local Redis: 44.4 server-executed commands a second at 250 ms, 12.0 at 1 s, 6.0 at
  2 s, 2.4 at 5 s, 1.2 at 10 s; invalidation visibility with the doorbell is the same at each (median 14 ms, 90th
  percentile under 19 ms). What the long interval costs is the window left by a doorbell lost while its subscription
  still looks live (a dropped `PUBLISH`): up to one `NotifiedPollInterval` instead of one `PollInterval`. 5 s is where
  the saving levels off. Set `NotifiedPollInterval` to `PollInterval` for the old cadence.

- **A hash of many fields no longer goes to Redis in one command.** On `RedisHashCache`, with `RedisCacheOptions.HashFieldBatchSize` (1000) fields per command:
  a write of more fields is split into `HSET` commands in flight together. A `KeyReplace` write fills a staging key on the slot of the key and renames
  it over the key, so it still takes the old hash's place at once and expires as before (the `MULTI`/`EXEC` it replaces held every field in one
  command); a `HashReplace` merge goes straight into the hash and is not atomic across its chunks. A staging key left by a crash expires on its own, and one whose
  slot cannot be matched to the key's (a prefix with a key that has no hash tag, on a cluster) falls back to the single transaction.
  `GetAsync(key, fields)` splits a long field list into `HMGET`s likewise. A read of the whole hash (`GetAsync(key)`,
  `GetCacheEntryAsync`, the read of `GetOrAddAsync`) where read scripts run takes a hash of more than ten batches of fields by `HSCAN` pages
  instead of one `HGETALL`; its pages are not one snapshot. Smaller hashes cost what they did.

- **A single-key `SetAsync` writes the value before it publishes the event**, as the batch one does; so do the hash cache's `SetAsync` and the single-key and batch rehydrate writes. It published first, so
  a node the event woke could re-read the old value from L2 and keep it for its whole local lifetime. A single-key write
  the inner tier refuses sends no event; one it takes whose event fails returns `false` with the value in place. A batch
  rehydration announces every key of a group even when its write reports a failure, as the batch `SetAsync` does, since a
  write over several slots may have landed in part.

- **More members on the `ISpanKey*` capability interfaces.** `ISpanKeyCache` and `ISpanKeyCache<T>` gain `Span<char>` forms of
  `GetOrAddWithExpirationAsync` (with and without state), `SetAsync`, `TimeToLiveAsync` and `ExpireTimeAsync`; `ISpanKeyHashCache` and
  `ISpanKeyHashCache<T>` gain `SetAsync`, `TimeToLiveAsync`, `ExpireTimeAsync`, the field-subset `GetAsync` and `GetMetadataAsync`. The
  library's multilayer and in-memory caches, the Redis hash cache, `Cache<T>`, `HashCache<T>`, `NullCache` and `NullHashCache` implement
  them; an interpolated key on `ICache` or `IHashCache` reaches them, and any other cache is called through its `CacheKey` member.
  **Breaking** for an implementation of those interfaces outside the library, which must add the new members.

- **The script-free read is now a non-atomic `GET` and `PTTL` pair.** A single or batch `RedisCache` read sends a pipelined
  `GET` and `PTTL`, and a `RedisHashCache` entry read an `HGETALL` and a `PTTL` (one round trip, no MULTI/EXEC), on every Redis
  version. The pair is not atomic, so a key that expires between them reads as a value without a TTL. `ReadScriptsEnabled` stays
  `false` by default, because the `EVAL_RO` read cost the server 4 to 15 times the time of a plain read on Azure Managed Redis with
  no gain in client latency. Set it to `true` to read with one script on Redis 7 and later.

- **The Redis Streams notify doorbell is on by default, with a cheap wake.** `RedisStreamsTopicOptions.NotifyEnabled`
  now defaults to `true`: the publisher rings a Pub/Sub channel after every `XADD`, so the other nodes read the
  stream at once instead of at their next `PollInterval` tick. Measured between two hosts on one machine against a
  local Redis (`benchmarks` `doorbell` mode), a `SetAsync` became visible to the other host's local tier in 2.7 ms at
  the median and 3.3 ms at the 99th percentile, against 112 ms at the median and 218 ms at the worst with the poll
  alone. The poll stays as the safety net.
  What a broadcast now costs on the server: the `XADD`, one fire-and-forget `PUBLISH`, and on every other node one
  script (`XINFO STREAM` and `XREADGROUP` in one round trip) and one `XACK`. The doorbell carries the publisher's
  consumer name, so a node does not wake for its own ring. Every read is still checked for entries trimmed past the
  group's position, but a woken node checks against the position it knows, and the check that also asks the server
  for it (`XINFO GROUPS`, which grows with the number of nodes) keeps the poll's cadence (once a poll interval, after
  a reconnect and after a full batch); doorbells that arrive during a read collapse into one more read; and a read
  that drained the stream waits for the next ring or poll instead of reading again. A node's own entries, which
  nothing rings for, are read every `MaxLength / 2` of its own publishes as well as at the poll, so a burst of them
  cannot be trimmed unread and reported as a loss. The per-node subscription is one Pub/Sub channel per topic; where
  the server refuses it (`NOPERM`, or `SUBSCRIBE` disabled) the topic logs one warning and polls only, and a
  connection error is retried at `NotifySubscriberTimeout` with one warning per streak. Set `NotifyEnabled: false`
  to poll only.
  On a Redis Cluster a plain `PUBLISH` is forwarded over the cluster bus to every node; `NotifyShardedPubSub` keeps
  it on the stream's shard where Redis 7.0 and a hash-tagged stream key allow it, and stays off by default because
  neither can be assumed.

- **The state `GetOrAddAsync` and `GetOrAddWithExpirationAsync` are interface members.** The `CacheKey` ones are plain members
  of `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>` (see the breaking entry above), and each interface has a `sealed`
  interpolated-key sibling: a cache that implements the capability interface (`ISpanKeyCache`, `ISpanKeyHashCache` and their
  siblings) takes its allocation-free path; any other cache, including a Moq or NSubstitute proxy, is called through its
  `CacheKey` members, so a test's `CacheKey` setups answer it. The policy-less state and `GetOrAddWithExpirationAsync` overloads of
  `ICache` stay extensions, as the other policy-less overloads do. A class does not inherit an interface's members, so `NullCache`
  adds the policy-bearing state `GetOrAddAsync` overloads and `GetOrAddWithExpirationAsync`, and the public caches declare the
  shapes the removed extensions served. A bare `default` key binds to the `CacheKey` member.

- **A Redis write of up to 16 KB allocates one exact-size array.** With the built-in JSON serializer, a payload of up to 16 KB
  is copied into its own array and the writer keeps its pooled buffer for the next write, instead of holding a buffer rented from
  `ArrayPool<byte>.Shared` until the write completes. A larger payload still keeps its rented buffer until then.

- **`DistributedLockSkipReread`: a local miss under the distributed lock can read Redis once when the lock is free.** Single-key
  `GetOrAddAsync` reads L2, takes the lock, and reads L2 again. With the option on (`IMultilayerCacheOptions` or `LockProfile`),
  when the Redis lock is taken at its first attempt, the caller's miss stands for the second read. It is off by default because
  a peer that stores and releases within that round trip (longer with `PreferReplica`) is then not seen, and both nodes generate,
  which the lock is there to prevent. After a wait, a timeout, or with a custom `IDistributedLock`, the read under the lock stays.
  An `IMultilayerCacheOptions` implementation outside the library that does not declare it keeps it off.
- **A node's own Redis Streams entries are dropped before they are decoded.** Every node's consumer group reads every entry, its own included, and
  an own entry was decoded in full (about 2.2-2.6 KB of JSON, `Uri` and dictionary allocations each, about 4.5 MB per periodic backlog read
  in the load test) only to be dropped as this node's. The writer now puts the event's source in a `src` field after the payload, and a reader that
  finds its own source there acknowledges the entry and moves the group on without decoding it; the gap check, loss reporting and ordering are
  unchanged. Nodes on 3.0 and 3.1 share a stream during a rolling deploy: a 3.0 reader takes the payload by its field name and ignores the
  extra field, and a 3.1 reader decodes an entry without it and compares the source as before. With `EmitStreamReceivedEvent` on, own
  entries are still decoded so the receipt carries the event id. The read metric's topic name is built once per topic, not per entry.
- **A node's own Redis Pub/Sub messages are dropped before they are decoded.** A subscriber also receives what its node publishes, and decoded
  each such message in full (about 1.75 KB) only to drop it as its own. The default `CacheEventFormatter` and the CloudEvents formatter now
  implement `IEventSourceMatcherProvider`: the subscriber reads only the payload's top-level source and drops the message unread when it is
  this node's exactly as written, with no allocation. The wire format is unchanged; any other source, a case-only difference, a missing or
  repeated source and malformed JSON are decoded and compared as before, as is every message while the subscriber's debug or trace log is on.
  A custom formatter can implement the interface to opt in.

### Removed

- **`ICacheFactory.PolicyFactory`.** It is on `IPolicyDefaults` now. A factory that returned its own policy factory
  implements `IPolicyDefaults` as well; one that relied on the `null` default drops nothing. A `PolicyFactory` property
  on a class that does not implement `IPolicyDefaults` still compiles and is no longer read. Code that read
  `factory.PolicyFactory` reads `(factory as IPolicyDefaults)?.PolicyFactory`, or takes `ICachePolicyFactory` from
  DI. A test that set it up on a substitute creates it with `Substitute.For<ICacheFactory, IPolicyDefaults>()`
  (Moq: `.As<IPolicyDefaults>()`).

- **The 3.0 extensions the interface members replace.** `SpanKeyExtensions` is gone, with all 36 of its methods (the
  `Span<char>` `GetAsync`, `ContainsAsync`, `GetOrAddAsync`, `GetCacheEntryAsync`, `GetItemAsync` and `RemoveAsync`
  over `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>`), and `ICache`, `ICache<T>`, `IHashCache` and `IHashCache<T>` take no
  `Span<char>` key. A 3.0 call with a span moves to an interpolated key, which allocates nothing up to 256 characters
  (`cache.GetAsync<string>(span, null)` becomes `cache.GetAsync<string>($"{tenant}:{id}", null)`), to `new CacheKey(span)`, or, in code
  that is about the span capability, to a cast to `ISpanKeyCache`, `ISpanKeyHashCache` or their `<T>` siblings. `Cache<T>`, `HashCache<T>`,
  `NullCache`, `NullHashCache` and the library's caches keep the span members that implement those interfaces, but not
  `RemoveAsync(Span<char>)`. `StatefulCacheExtensions` loses its `GetOrAddAsync<T,
  TState>` overloads that take a `CachePolicy?` on `ICache` and all three over `ICache<T>`; `GeneratedExpirationExtensions`
  loses the `GetOrAddWithExpirationAsync<T>` that takes a `CachePolicy?` on `ICache` and the one over `ICache<T>`. The
  policy-less `ICache` overloads of both classes stay. Recompiled, a state or generated-expiration call binds to the interface member
  (or the class member, on a public cache class) with no change, except a call on `ICache<T>`, `IHashCache<T>`,
  `Cache<T>` or `HashCache<T>` that spells the value type as a type argument. The extensions were generic in it; the
  members take it from the cache, so drop it: `typed.GetOrAddWithExpirationAsync<string>(key, generator)` becomes
  `typed.GetOrAddWithExpirationAsync(key, generator)`, and `typed.GetOrAddAsync<string, int>(key, state, generator)` becomes
  `typed.GetOrAddAsync(key, state, generator)` or `typed.GetOrAddAsync<int>(...)`. A call written as a static method
  (`SpanKeyExtensions.GetAsync<T>(cache, ...)`) becomes an instance call on the cache. An assembly compiled against 3.0
  that calls a removed method and is not recompiled fails when the JIT first compiles the method holding the call, with
  `TypeLoadException` for a `SpanKeyExtensions` call and `MissingMethodException` for the others; rebuild it against
  3.1.

### Fixed

- **Background writes of one key coalesce.** A hot key's queued background write is replaced by a newer write of the same key, so the key no longer fills the background-write cap and pushes other writes to the foreground. Hash-cache field writes are not coalesced: each one still reaches the inner tier. A write that sends no event (a fill) never replaces a queued one that does, and each replacement is counted in the `cache.background_write.coalesced` metric. A write let in past the cap because it could replace a queued one goes to the foreground if that queued write started before it ran, so the cap holds. Awaited writes interleaved on a hot key still each take a place, so the cap can still fill in that case.
- **Disposing the cache host disposes its broadcast topics, and the notify subscription stops retrying.** A disposed host left its topics running, and each topic's doorbell subscribe retried against the disposed connection every period, throwing each time.
- **A Redis Pub/Sub subscribe that fails, or completes after the topic is disposed, no longer leaves its handler registered.** A subscribe that completed after the topic was disposed stayed registered on the shared connection, holding the topic's writer, and a timer tick queued before disposal could subscribe again; such a subscribe now unsubscribes at once, and a tick after disposal does nothing. A subscribe that fails, for example on a timeout, now also removes its handler, which the connection had kept and resubscribed on reconnect, so the retry no longer adds a second one.
- **The Streams transport reads without the Lua script on Redis below 7.0.** The `XREADGROUP` inside Lua cost the server
  several times a plain read on every batch. The gap check still runs, using the oldest entry past the group's position, but as separate
  `XINFO STREAM` and `XINFO GROUPS` commands before the read, so it is no longer atomic with it and each read takes more round trips.
- **A local hit is cheaper.** A key's casing is checked with vector instructions rather than character by character, and a read by span under the default key strategy composes the key once instead of twice. Keys are unchanged.
- **A local miss whose distributed read began before a peer's write of the key no longer keeps the older value.** A node that did not hold
  the key had no change token to hear the peer's event, so the value its read found before the write was kept locally until it expired. Each
  cache with a shared distributed tier and broadcast now hears every peer `CacheSet`, `CacheRemoved` and metadata change on its topics, before
  the keys' own tokens, and refuses such a fill; a topic-wide invalidation, a loss, a subscription gap or a topic that ends refuses every fill
  begun before it. From its first distributed read the cache counts changes, and writes in flight, per stripe of keys, which costs an awaited
  write a stripe lock or two; the write order is still kept only from the first background write. A fill is refused for two causes: a change
  since the read began, such as a peer's event, which also refuses the fill of a key sharing the stripe (1 in 8192 keys, up from 1 in 1024 as
  the stripes grew to 8192, about 147 KB per cache with a shared tier and broadcast, from about 61 KB), and a write of the key or its stripe still in
  flight. A subscription gap refuses every fill in flight, even for a cache that keeps its entries over gaps. Each refusal costs that key one
  more read and is counted in `cache.background_write.fill_refused`.
- **A peer refresh keeps no superseded copy alive.** The refresher recorded each copy it kept against the entry it replaced, in a weak table whose
  handles the collector scans once per link, so a key peers write often chained its copies old to new: one superseded copy still reachable kept
  every later one alive, and an ephemeral collection that met the chain spent tens of milliseconds on it. A replaced entry and its copy now carry
  the refresh's number instead, and neither references the other; a late event on the replaced entry's token still drops the copy, and only it.
  An entry from a custom `EntryFactory` cannot carry the number, so a peer's write drops it, as before `RefreshLocalOnPeerWrite`.

- **A stream deleted and made anew under a node no longer loses the entries whose ids do not pass the last one read.** A read that
  found its group gone made it again at the last id read, which is right when only the group was removed, but a stream made anew by
  the next `XADD` starts its ids over (a clock stepped back widens this), so entries at or below that id, including writes after the loss was
  reported, were never delivered. The node now reads that one entry back (`XRANGE`, one round trip on this recovery path only) and
  resumes there only if the stream still holds it byte for byte; otherwise the group is made at `0-0` and the stream is read from its
  start, a replay that at worst drops local copies. The loss is reported as before.
- **A group this node made on an empty stream no longer reports its first entry as lost on Redis 6.** Without `max-deleted-entry-id`,
  an entry added after a group made at `0-0` looked trimmed, so the node logged "entries were removed before they were read" and cleared its
  whole local tier. The node now remembers it made the group on a stream that had never held an entry, and reports no gap for it unless the stream
  has reached `MaxLength`, where a trim may really have happened. A group that was found, or made on a stream that had held entries, is checked as before.

- **A topic name that selects a disabled or unregistered provider now fails host start.** `CacheOptions.DefaultTopic`, or the `Topic` of an
  `InMemoryCacheOptions` or `InMemoryRedisCacheOptions` with broadcast on, naming a provider that is off (`Broadcast:RedisPubSub:Enabled` is
  false by default) or not registered used to resolve to the null topic provider, so broadcast was off with no signal. Start now throws an
  `OptionsValidationException` that names the provider and the setting to enable it; an empty `DefaultTopic` is rejected too. Nothing is checked
  while `BroadcastEnabled` is false. **Upgrade check:** an app that sets `Broadcast:RedisStreams:Enabled` to false and has a cache with no `Topic`
  resolves to the default `RedisStreams` and now fails start. Set `Caching:BroadcastEnabled` to false if it wants no broadcast, or point
  `DefaultTopic` at an enabled provider.

- **A Redis Streams read that times out no longer loses its invalidations.** Redis hands the entries of a read to the
  consumer and moves the group past them even when the answer never reaches the client, and the reader only ever asked
  for new entries, so those stayed pending and their invalidations were never applied: the node kept the old values
  until they expired. The reader now reads its own pending entries when it starts and after every failed read, before
  going back to new ones. A pending entry deleted from the stream before it was read is acknowledged and reported as
  missed, which clears the local tier for the topic, since its invalidation is lost. A read timeout is logged as a
  Warning once per 100, and at Debug otherwise, rather than as an Error every time. An entry that cannot be decoded is
  acknowledged and dropped, not reported as a missed message: a bad payload is not a lost invalidation, and reporting it
  would let one bad writer clear the local tier of every node. Each one is tracked as the
  `Caching.RedisStreamSubjectWriter.DispatchEventsAsync.UndecodableEvent` telemetry event and logged as a Warning once
  per 100.

- **The stream maintainer no longer deletes the consumer group of a live subscriber on a quiet stream.** A group with
  consumers counted as stale once its last delivery was older than `MaintainerTrimInterval`, even when nothing newer had
  been written, so on a stream with no traffic every live group was quarantined and then deleted after
  `MaintainerQuarantineInterval`, and its reader recreated it on the next `NOGROUP`. A group whose last delivery is the
  stream's last entry is now healthy, and a quarantine it was under is cleared.

- **Multi-key calls over keys of several Redis Cluster slots run, one command per slot, instead of throwing
  `CrossSlotKeysException`.** `GetAsync(CacheKey[])`, `GetCacheEntriesAsync`, the batch `SetAsync` and `RemoveAsync(CacheKey[])`
  refused such a batch, and with them the batch `GetOrAddAsync`, which reads its keys with `GetCacheEntriesAsync` and stores
  its misses with the batch `SetAsync`; on a cluster endpoint, keys without a shared hash tag made every such call throw. The
  keys are now grouped by slot (with the connector's key prefix, as before) and each group is sent as its own `MGET`, read
  transaction, write transaction or `DEL`, all in flight together, up to 1000 at a time; keys of one slot, and every batch on a server that is not a
  cluster, are still one command. The batch `SetAsync` is atomic per slot, not across slots: when one slot's transaction does not
  commit it returns `false` and the other slots may be written. A read whose slot fails reads that slot's keys as misses and
  keeps the others; a remove reports `false` when any slot fails. The multi-layer cache announces every key of a batch set it
  could not confirm, since some may be written, and drops its own copies of them. `CrossSlotKeysException` stays in the API and is no longer thrown.

- **A profiled Redis command's dependency names the configured server, not the cluster node.** The target was the
  endpoint that served the command, so on a cluster each shard's IP and port showed as its own dependency target. It is
  now the endpoints of `RedisConnectionOptions.ConnectionString` (`host:port`, with the default port filled in), and the
  node moves to the new `RedisNode` property (`ProfiledCommandProcessor.NodeField`). Without a connection string, as with
  a `ConnectionFactory`, or with a Sentinel `serviceName`, whose endpoints are not the servers that answer, the node stays the target. Queries and alerts on the dependency target need the new value.

- **A named caching stack's telemetry carries its name.** Everything a stack from `AddNamedCaching` reports through the
  application's `ICachingTelemetryProvider` (Redis dependencies, `Caching.Stats.*` metrics, events, exceptions) has a
  `CachingStack` property set to the stack's name, so stream and topic metrics of two connections no longer mix. The
  application's own stack adds none. A provider that `configureServices` registers is the stack's own and is left as it is.

- **A named caching stack's profiled commands keep the request's profiling session.** The stack has its own
  `IRedisProfiler`, and a session opened on the application's one did not reach it, so the stack's commands went to its
  default session without the request's session id. Each session the application's profiler opens is now opened on the
  stack's as well, and processed by it when closed. An application that forwards its profiler to the stack through
  `configureServices` gets the stack's commands with its own connection as their target and without `CachingStack`; it
  can drop that forwarding now.

- **`PollInterval` must be positive.** Zero or negative failed later, when the poll loop waited on it; it is now
  refused by the options validator with the other Redis Streams options.

- **`IHashCache.GetCacheEntryAsync` on Redis is one round trip, as documented.** It asked the server whether the key exists before
  reading it; the read of an absent key already answers a miss, so the first trip is gone.

- **A `HashReplace` write left the hash cache's local tier with only the fields it wrote.** The store merges the fields into the hash, but L1
  kept the partial dictionary, so a read on the writing node lost every other field until the entry expired. The write now merges
  into the hash L1 holds, keeping its metadata, and leaves nothing in L1 when it holds none, so the next read fetches the whole hash. A
  `KeyReplace` write is unchanged, and so is an empty `HashReplace` write with `CacheNullValues` on: it replaces the hash with an empty one
  in both tiers, as the store always wrote it.

- **The notify doorbell of a Redis Streams topic is one `PUBLISH` at a time.** It was one per event, so a burst of many thousand events
  overflowed the subscriber connection's output buffer (`client-output-buffer-limit pubsub`) and Redis closed it, failing the
  commands queued on it. The rings that arrive while one is in flight are sent as one more, and a ring stalled on
  Redis holds them for at most one second.

- **A subscribe to a Redis Streams topic no longer blocks the caller.** A subscribe that found no consumer group created
  it synchronously while holding a lock the reader also takes. Every cache write subscribes a change token, so under a
  burst on a fresh process the request threads queued on that lock while the holder waited on a Redis reply that needed
  a thread-pool thread, and the pool starved: a load test of a fresh process served 0 of 1,500 requests. A subscribe now
  neither waits nor sends a command; with no group known it marks the topic in use and wakes the reader, which makes
  the group. Before making it at the head, the reader reads the server's clock and the stream's newest entry in one
  script; the subscribers that joined first are told of a loss only if an entry another node would act on was added
  since the first of them joined, which it checks by reading back what the group skipped (up to 256 entries) and
  ignoring its own and invalid ones. A fresh process on a quiet stream, or one whose own writes raced its group,
  reports nothing. The same check runs for a group found after a create that seemed to fail, such as one that timed
  out after the server ran it. Below Redis 7.0 the group is made at the newest entry the script read rather than at
  `$`, so what is added between the two is delivered. With scripts or `XINFO` refused, or the skipped entries
  unreadable, the subscribers are told; a cold start on such a server now expires the entries they cached before the
  group existed. `Subscribe` no longer throws when Redis cannot create the group; the reader retries, as it already
  did for a group lost while in use.

- **The connector key prefix, three edge cases.** An `ECHO` answered with no prefix no longer overrides a non-empty
  `RedisCacheOptions.KeyPrefix`: the configured value is used, with a warning, since a decorator may send `ECHO` past
  its own prefixing. Running out of probe attempts is now warned about, naming the `KeyPrefix` fallback used until the
  process restarts; it was silent, and with an empty `KeyPrefix` the maintainer again found nothing. A prefix skipped
  for its SCAN glob characters is skipped for stream discovery only: the cluster slot check hashes with it, since it is
  what the server receives.

- **Stream discovery reaches every shard through a connector of the application's own.** The maintainer asked
  `IRedisConnector.GetPrimaries()` for the servers to `SCAN`, and an implementation outside this library inherits
  its empty default, so each pass warned `No primary could be enumerated for stream discovery` and scanned only the
  routed server. On a cluster that is one shard: streams on the others went untrimmed and their abandoned consumer
  groups were never reaped. An empty answer now falls back to the connected primaries of `Database.Multiplexer`.
  A non-clustered Redis was unaffected beyond the warning.

- **Each primary is scanned in the connector's database.** The per-primary `SCAN` ran in the configured default
  database rather than `Database.Database`, so a connector on `GetDatabase(n)` with another `n` discovered no streams
  through it.

- **The first subscribe of a Redis Streams topic no longer risks a spurious loss.** A read issued before the subscribe
  created the consumer group, and answered `NOGROUP` after it, was reported as entries lost, so the local tier could be
  expired for nothing right after a process started. Such an answer now reports a loss only when the group was known to
  exist, and a loss already reported is not reported again when the recreate had to be retried.

- **A failed multi-key `RemoveAsync` still clears this node's local entries and sends every invalidation.** The
  `CacheKey[]` overload on the multilayer cache returned as soon as the inner delete failed, before it cleared the
  local entries, so after a transient Redis failure the removed values stayed in this node's memory until they
  expired; and it stopped at the first invalidation that failed, so the other nodes kept the rest of the keys. It now
  does what one single-key remove per key does: the local entries go first, every key's invalidation is sent even
  when another fails, and the call still returns `false` when the delete or any invalidation failed.

- **A Redis restart no longer leaves the Streams reader waiting out its back-off when the connection monitor is
  off.** The fetch loop's error back-off (three retries at `PollInterval`, then doubling up to 30 s) was ended only by
  the connection monitor's recovery events, so with `ConnectionMonitorEnabled: false` the reads that failed while
  Redis was down went on pacing the ones after it came back, and the doorbell could not wake the loop: the first
  invalidation after a restart waited out the remaining back-off. The reader now listens to the connection's own
  restored and reconnected events, which end the back-off and its failure streak with or without the monitor, so the
  group lost with the server is recreated and read at the poll's pace, and the next ring is answered at once. A
  recovery that lands between a read's failure and its back-off ends that back-off too, and that failure is not
  counted against the reads after it.

- **A hash `SetManyAsync` keeps the version each of its writes took, with `PeerFieldUpdates` on.** The batch dropped the count its
  writes returned, so a write of the same key that returned after a later batch write laid its older fields over the batch's local copy,
  and a batch write that returned after a later single write replaced that write's copy, while the distributed tier held the newer value:
  the node served the stale hash until the next peer event or its expiry. The batch now records each write's version as a single write
  does, so the write that returns out of order leaves the newer copy alone, or drops its own.
- **`Cache<T>` and `HashCache<T>` batch writes report the caller key whose write failed when a key strategy maps two keys to one.** The failed stored key was given back as the first caller key that mapped to it, or every one, even when that key's write, in an earlier chunk, had landed. Each chunk's failures now go back to the caller keys of that chunk.
- **A background write's local copy is refreshed, not evicted, when a peer writes the same key before the background write finishes.** The copy kept while a `BackgroundDistributedWrite` write was in flight carried no policy, so a peer's write dropped it and the next read went to Redis. Applies to the plain and the hash cache.

### Documentation

- `broadcast.md` says an explicit `MaintainerSearchPattern` must carry the connector's `WithKeyPrefix` prefix, and its
  broken em dashes are restored. `second-redis-connection.md` no longer suggests `KeyPrefix` for separate keyspaces: it
  prepends nothing itself.

- `docs/reference/interfaces.md` says how the capability calls behave over a mock (the interpolated-key and stateful calls go to
  the proxy's `CacheKey` member, `GetOrAddWithExpirationAsync` reads, generates and sets; none coalesces) and how to
  test what the library does instead: over the in-memory cache, named explicitly, since an
  unnamed `CreateCache()` resolves `CacheOptions.DefaultCache` (`InMemoryRedis`) and falls back to `NullCache` when only
  `AddMemory()` is registered.

- **Which `GetOrAddAsync` shape to call.** `docs/how-to/choosing-a-get-or-add-overload.md` makes the plain lambda the
  documented default and measures the alternatives: a lambda costs 64 to 96 bytes per call; a delegate built once and
  the state overloads make a local hit allocate nothing. On a miss the lambda still costs its bytes, small next to the
  generator and the write. It says when the state and interpolated-key
  overloads pay (a hot path a profiler has shown), how to write each shape, which one a wrapper should wrap, what runs
  behind the extension classes, and what a Moq or NSubstitute proxy sees. The README and quickstart point to it, and
  the XML docs of the capability interfaces name the classes that implement them. `GeneratorShapeBenchmark` in
  `benchmarks/UiPath.Caching.Benchmarks` is the measurement.

## [3.0.0] - 2026-10-13

### Added

- **Reads by `Span<char>`.** `SpanKeyExtensions` adds `GetAsync`, `ContainsAsync` and `GetOrAddAsync` over `ICache`,
  `ICache<T>`, `IHashCache` and `IHashCache<T>`, `GetCacheEntryAsync` over `ICache`, `IHashCache` and
  `IHashCache<T>`, and `GetItemAsync` over the hash surfaces, reading by the key's text without building a `CacheKey`.
  `GetOrAddAsync` builds the key only on a miss, or when the policy rehydrates, since rehydration keeps the key; the
  generator then runs exactly as it would on the `CacheKey` path.
  `NullCache` and `NullHashCache` implement the capability interfaces explicitly, so their public surface keeps only
  the `CacheKey` overloads; a span read reaches them through the extensions.
  The text is normalized as `new CacheKey(text)` normalizes it. A cache that implements `ISpanKeyCache`,
  `ISpanKeyCache<T>`, `ISpanKeyHashCache` or `ISpanKeyHashCache<T>` serves the read itself, as the library's caches
  do: over the in-memory tier on .NET 9 and later, under a key strategy that composes by span, as both built-ins do,
  a local hit allocates nothing. Any other cache, an outside implementation or a Moq or NSubstitute proxy, is read
  through its `CacheKey` overload, so a test that sets that overload up answers the span read too. The reads are
  extensions rather than interface members because a proxy generator emits invalid IL for a method that takes a
  `Span<char>`. The parameter is `Span<char>` rather than `ReadOnlySpan<char>`: a read-only span overload on the
  capability interfaces would make a call with a string ambiguous against the `CacheKey` overload. Through a
  library class, a bare `default` key, as in `cache.GetAsync<T>(default, policy)`, still binds to the `CacheKey`
  overload under a C# 13 compiler (.NET 9 SDK or later). Under an older compiler it is ambiguous (CS0121); cast it
  to `CacheKey`.
  On a cache of a nullable value type, such as `ICache<Guid?>`, a generator that returns the non-nullable type fails to
  infer (CS1503); pass the type argument, `GetOrAddAsync<Guid?>(...)`, or return `(Guid?)` from the generator.

- **`GetOrAddAsync` with generator state.** `GetOrAddAsync<T, TState>(key, state, (state, ct) => ..., ...)` over `ICache`
  and `ICache<T>`, by `CacheKey` or `Span<char>`, with the same expiration variants as the closure overloads. A static
  lambda and its state replace a capturing lambda, so a call that hits the local tier allocates no closure and no
  delegate. The built-in caches implement the new `IStatefulCache` and `IStatefulCache<T>`, and `ISpanKeyCache` and
  `ISpanKeyCache<T>` gain the span forms; `StatefulCacheExtensions` and `SpanKeyExtensions` prefer them and otherwise
  close over the state and call the existing overload, so a mock or an outside `ICache` keeps working. The Redis
  provider builds the factory-timeout wrapper only on a miss.

- **`RemoveAsync` by `Span<char>`.** `SpanKeyExtensions.RemoveAsync` over `ICache`, `ICache<T>`, `IHashCache` and
  `IHashCache<T>` removes by the key's text, normalized as `new CacheKey(text)` normalizes it, so a caller that
  formats its key on the stack need not build the `CacheKey` itself. Every tier needs the key as a string, so the
  extension builds it and calls the `CacheKey` overload; there is no capability interface to implement.

- **A generator that returns its value's expiration.** `GetOrAddWithExpirationAsync` takes a
  `Func<CancellationToken, Task<GeneratedValue<T>>>`; `GeneratedValue<T>(Value, Expiration)` carries the instant the
  value stops being valid, for a token whose lifetime is in the token. The entry is stored until that instant; a null
  `Expiration` takes the policy's lifetime, and one that has already passed returns the value without storing it.
  Single-flight, the locks and `FactoryTimeout` apply as they do to `GetOrAddAsync`; rehydration does not, since there
  is no configured lifetime to measure a threshold against. It is a separate method name because `GetOrAddAsync<T>`
  on `ICache` would bind first and cache the `GeneratedValue<T>` itself. The built-in caches implement
  `IGeneratedExpirationCache` and `IGeneratedExpirationCache<T>`. On a cache that does not (a mock, an outside
  implementation) the extension reads, and on a miss runs the generator and sets its value with the returned
  expiration, or with the policy's lifetime when there is none; it does not coalesce. A cached default value (`0`,
  `false`, a cached `null`) is a hit on `ICache`; the typed `ICache<T>` has no entry read, so it asks
  `ContainsAsync` when the value reads as the default. It has no clock to tell that an
  expiration has passed, so a set that rejects it with `ArgumentOutOfRangeException` leaves the value returned and not
  stored, as the capable caches do. Moq and NSubstitute proxies take this path.

- **`CacheKey(ReadOnlySpan<char>)`** and `CacheKey(ReadOnlySpan<char>, CacheKeyCasing)` build a key from text that
  is not yet a string, normalizing while copying, so a key formatted on the stack costs one string rather than two.

- **`IResiliencePipeline.ExecuteAsync<TResult, TState>`.** Hands a state value to a static callback, so a Redis
  command no longer allocates a closure and a delegate. The Polly pipeline boxes the state once instead, since Polly
  copies its state into each strategy's state machine. Its default implementation forwards to the existing overload,
  so a custom pipeline keeps compiling; implement it to drop the closure there too.

- **`RedisCacheBase.RunAsync`, `KeyTimeToLiveAsync`, `KeyExpireTimeAsync` and `SupportsExpireTime`.** The
  one-command shape the Redis caches repeat, in one place: a pipeline call timed by a telemetry operation, tracked
  as a hit by a predicate, and on failure logged and answered with a fallback. The thirteen single-command members
  of `RedisCache`, `RedisHashCache` and `RedisSetCache` forward to it; the TTL and expiration reads, with the
  pre-Redis-7 fallback from TTL to expiration, live in the base once instead of in each cache; and `RedisHashCache`
  reads a hash's fields in one method instead of two copies of the loop. Protected, for a subclass that adds a
  command of its own. `SupportsExpireTime` resolves the server version on first use, so constructing a cache
  that never reads an expiration, such as `RedisSetCache`, does not connect.

### Changed

- **Dependency floors.** What a consumer's restore has to satisfy, taken from `Directory.Packages.props`:

  | Package | 2.1.0 | 3.0.0 |
  |---|---|---|
  | `StackExchange.Redis` (`UiPath.Caching`, `UiPath.Caching.Queue`) | 3.3.0 | 3.3.1 |
  | `AsyncKeyedLock` (`UiPath.Caching`) | 8.1.2 | no longer referenced |

  The `Microsoft.Extensions.*`, Polly and `Microsoft.Azure.StackExchangeRedis` floors are unchanged.

- **`RedisCacheOptions.ReadScriptsEnabled` reads with one read-only script.** Opt-in, off by default. On Redis 7
  or later, `RedisCache` and `RedisHashCache` then read a value (or all hash fields) and its expiration with one
  `EVAL_RO` script instead of a MULTI/EXEC transaction, still atomically and still from a replica when one is
  preferred; a batch read runs one script for all its keys. A miss through the in-memory and Redis tiers allocates about
  2.5 KB less (8.7 KB to 6.2 KB on net10), a miss under the distributed lock about 5 KB less and a hash hit about
  1.9 KB less; round trips are unchanged. The connection's user needs `@scripting`. Before Redis 7, if the first script
  fails for any reason, or once the server refuses one as unknown or not permitted, reads use the transaction; the
  switch is logged as a warning. After a script has worked, timeouts and connection errors do not switch it.

- **The first Redis connect no longer blocks a thread.** `RedisConnector.Database` waits for the first connect
  synchronously, so on a new instance every concurrent first call held a thread-pool thread until it finished. The Redis
  caches, the distributed lock and the health check now wait for the connector with `ConnectAsync` before they read
  `Database`; the cache commands do it inside the resilience pipeline, so the wait is cancellable and bounded by the
  request timeout, like the command. `RedisConnector.ConnectAsync` costs nothing once connected. The synchronous
  `Database` and `Subscriber` accessors are unchanged for other callers. `WarmUpOnStart` stays `false`: it opens a
  connection, and runs any authentication configurator, at every host start, which a consumer that never reaches Redis
  should not pay; with the wait asynchronous, the first call no longer needs it to stay off the thread pool.

- **The Redis provider's `GetOrAddAsync` reads Redis once and runs one generator per key at a time.** Concurrent
  misses on one key in a process each ran the generator, since the Redis provider has no lock, and every caller read
  the key first. Every caller now goes straight to one run per key: the run reads Redis once, returns what it finds
  (concurrent hits share that one read), and on a miss generates and writes once. Callers that arrive meanwhile join
  the run and take its result or its failure. The run is on its own token, cancelled once every caller has cancelled,
  and `FactoryTimeout` applies to it. The first caller's generator and expiration are the ones used. N concurrent
  callers on a key send one `GET` (and one `SET` on a miss) instead of N, and a read that failed counts as a miss for all of
  them, as before. The hit and miss counts record the reads sent, one per run, not one per caller. This also holds while
  Redis is unreachable, when every call is a miss. The Redis provider takes no distributed lock, so none is involved;
  the multilayer provider's `Lock` settings are unchanged.

- **A caller whose wait for the local lock times out joins the generator in flight.** `GetOrAddAsync` on the multilayer
  and hash caches used to run the caller's own generator once `LocalLockTimeout` (500 ms by default) expired, so a
  loader slower than that was run by every caller that arrived while it did. The caller now re-reads the cache as before
  and then joins the load running for the key, sharing its result or its failure, and starts its own only when none is
  running. The shared load runs on its own token: a caller that cancels stops waiting, and the load is cancelled once
  every caller has. **Breaking** in what it observes: callers that waited out the lock no longer run separate
  generators, so a generator that failed for one of them now fails them all, and the generator that runs is the first
  caller's, with its expiration and policy. With `LocalLockEnabled` off nothing is shared, as before. Batch
  `GetOrAddAsync` does the same per key: a key whose generator run is in flight, from a single-key call or another
  batch, is joined, including by a batch that only partly overlaps it, and the generator receives only the keys no run
  covers. A joined key shares the run's failure; if the batch that started the run cancels, its joiners re-read the
  cache and take the key over together, one of them generating it for the rest. A single-key call joins a batch's run
  for its key the same way, and a batch and a single-key call never generate one key twice. A caller that takes a
  key looks it up once more in the local tier, and only there, so a key another run of this process finished since the
  caller's read is returned, to its joiners too, and not generated; a batch generates only the keys still missing. A run
  writes the local tier before it leaves the table, which is what makes that lookup enough. With the local tier
  disabled or the entry evicted the lookup finds nothing and the key is generated once more, after the earlier run, never
  beside it. The Redis-only provider has no local tier; it reads Redis once per run instead. The starting caller's locks
  stay held until the shared load ends, even when that caller cancels and stops waiting, in the hash cache as in the
  multilayer cache. A load every caller has left does not store its result, so a generator that ignores its
  cancellation cannot overwrite what a newer load wrote. A batch that stops early, whether it failed or was
  cancelled, stops counting as a waiter on the loads it joined, so they are cancelled once nobody else waits. The hash
  cache has no batch overload.

- **A Redis outage is served from the local tier by default.** `CacheOptions.ConnectionMonitorEnabled` and
  `UseLocalOnlyWhenDisconnected` now default to `true`: while the inner tier is disconnected, reads are served from
  the local tier and writes kept there, capped at `LocalMaxExpirationDisconnected` (30 seconds by default). The new
  `ClearLocalOnReconnect`, also `true` by default, expires the local entries of a Redis Pub/Sub topic when its
  connection is restored, since the invalidations sent while it was down never arrived. The topic expires them through
  their change tokens, so it works on any local tier, a custom `IMemoryCacheFactory` one included. A forced reconnect counts too: swapping the connection
  can drop publications although it never read as down. A Pub/Sub topic also subscribes only after a delay, at first
  and after a reconnect, so once its subscription is in place it expires the entries cached before then; a cache with
  `ClearLocalOnReconnect` off keeps them. Redis Streams replay what was sent meanwhile, so their local tier is kept.
  The monitor setting is app-wide, so the broadcast providers' connection monitor turns on too. **Breaking** for an app that relied on a disconnected tier answering
  misses: set `UseLocalOnlyWhenDisconnected` to `false`, or `ConnectionMonitorEnabled` to `false` for the previous
  behavior. **Breaking** too for a custom `IMultilayerCacheOptions` implementation, which must add
  `ClearLocalOnReconnect`.

- **`RedisConnector.IsConnected` is `false` only when a connection exists and reports itself down.** Before the
  first connect, while it is pending and after it faulted, it is now `true`, so a command goes through and opens or
  retries the connection; it used to be `false`, and the operations that check it first, L2 reads and every
  `ISetCache` call, did nothing until a write had connected. Observable to code that reads `IRedisConnector.IsConnected`
  directly, such as a status endpoint: use `RedisHealthCheck` to learn whether the server is reachable.

- **Concurrent single-key reads share one inner read.** On a local miss, concurrent single-key `GetAsync`,
  `GetCacheEntryAsync` and hash reads of one key, and the read `GetOrAddAsync` makes before its lock, wait for a
  single inner-tier read and share its result or failure. Reads share only when they read the same value type with
  the same `LocalExpiration` and `LocalExpirationDisconnected`, since the shared read keeps its hit for those
  lifetimes; reads that differ in any of them read separately. Multi-key reads still read every missing key
  themselves. A caller that cancels stops waiting; the shared read is cancelled only once every caller waiting on it
  has cancelled.

- **`GetOrAddAsync` keeps a value the inner tier refused.** When the inner write fails or throws, the generated value
  is kept in the local tier for `LocalMaxExpirationDisconnected`, by the batch overload too, so the callers waiting on
  the local lock reuse it instead of each running the generator again.

- **A string key reads the local tier by its text.** On .NET 9 and later, `GetAsync`, `GetItemAsync`,
  `ContainsAsync`, `GetCacheEntryAsync` and `GetOrAddAsync` with a `CacheKey` look the in-memory tier up as the span
  reads do, and `Cache<T>` and `HashCache<T>` compose their strategy's key on the stack instead of through
  `GetCacheKey`. A local hit through a typed cache with a prefix strategy, the common shape, no longer allocates the
  prefixed key, its entry options or, for `GetOrAddAsync`, the rehydration closure, with no change at the call site.
  A key built with a casing other than `CacheKey.DefaultCasing`, a strategy that declines `TryGetCacheKey`, and
  .NET 8 under a custom strategy take the path they took before. Under `DefaultCacheKeyStrategy` the lookup is by the
  key's text on every runtime and over any `IMemoryCache`, so a miss costs one lookup instead of the span composition.

- **A `GetOrAddAsync` miss does less work before it generates.** A call that has just missed the local tier goes
  straight to the inner tier instead of reading the local tier again, and a span key's miss no longer reads it a
  second time on the way to the `CacheKey` path; the hash cache likewise. After a caller takes its key it looks the
  local tier up once more only when something in the process wrote that tier since the caller's first read, counted
  per cache, instead of on every miss.

- **The caller that starts a shared run waits on the work, not on the run's published task.** A miss that starts the
  generator used to resume through a thread-pool hop, since the shared task completes its continuations asynchronously
  so that a joined caller never runs another caller's code inline. The starter now resumes where the work ends, as an
  awaited call does, which saves the hop and the shared task: a run nobody joins builds none. Callers that join the run
  resume asynchronously as before. A starter that cancels still gets a `TaskCanceledException`, and a failure of the
  work still reaches it, and every joiner, as the exception the work threw.

- **The write, remove and broadcast paths allocate less.** The local setter and the event publisher take the entry
  options as they are, unboxed; the null change token is not wired to the local entry, so a replace or remove no
  longer queues a thread-pool work item for its eviction callback; a factory with no timeout hands back its own task;
  no event is built for the null topic; a key's observers live in an array instead of a dictionary per key; and the
  local tier keeps the entry built for the caller. On net10, a remove then re-add on the in-memory cache drops from
  1.6-2.2 us and 1416 B to 0.84 us and 616 B, a fresh in-memory miss from 1.27 KB to 688 B, and a miss on the
  in-memory tier over Redis from 10.45 KB to 8.5-9.2 KB. With `TrackStatistics` on, the memory cache now counts one
  extra hit per local write, from the lookup that tells whether it kept the entry (see Fixed).

- **The Redis provider shares a run by Redis key and value type, and builds less per call.** The run table is keyed by
  the `RedisKey` itself, per value type, instead of the key's rendered text, so a prefixed key is no longer turned
  into a string on every `GetOrAddAsync`, and the run's result is neither boxed nor cast. As before, two calls share a run only
  when the key strategy maps them to the same Redis key, so a strategy that reads ambient state, such as a tenant, and
  maps one cache key to different Redis keys keeps them apart. The two async frames wrapped around the run are gone.

- **A miss takes its key before any lock when no distributed lock is held.** With the local lock on, the default, and
  `DistributedLockEnabled` off, the default, `GetOrAddAsync` on the multilayer and hash caches takes the key's run in
  the process first and runs the generator in the caller that took it; a caller that arrives while it runs joins it at
  once. The keyed local lock, the read under it, its lock key and its async frames are not used on this path, and a
  miss that never waits builds no async state machine, so a miss costs one read of the local tier, and of the inner
  tier, instead of two. Batch `GetOrAddAsync` takes its keys the same way, per key, with no composite lock key and no
  second probe, and copies nothing when every key is its own. With a distributed lock enabled the caller that takes the run takes the lock; see the next entry.
  **Breaking** in what it observes: `LocalLockTimeout` no longer bounds a `GetOrAddAsync` wait on this path, since a
  caller that arrives while a run is in flight joins it however long it takes, and stops waiting only through its token,
  where it used to wait for the lock up to `LocalLockTimeout` and only then join; a generator that fails now fails
  every caller that arrived while it ran, where the callers queued on the lock each ran their own generator in turn
  and only those that timed out shared the failure; and `GetOrAddAsync` no longer excludes `TryAddAsync` through the
  lock. `TryAddAsync` keeps the exclusion in the process by taking the key's run for the length of its add: it waits up
  to `LocalLockTimeout` for a run that holds the key, as it waited for the lock, and loses if one still does, and a
  `GetOrAddAsync` that arrives during an add joins it and takes its value, or takes the key over if the add lost. A
  generator therefore does not store over a value `TryAddAsync` added in the same process while the local tier still
  holds it; a miss whose inner read began before the add and whose local copy of the added value is gone by the time
  its run starts, after an eviction or a short `LocalMaxExpiration`, can still generate and store over it, as the lock
  path's second inner read used to prevent. A failed add leaves nothing held. Across processes nothing changes: only the inner tier arbitrates there. A load every caller has left still
  does not store its result.

- **The in-process lock is gone; `ILocalLock`, `AsyncKeyedLocalLock` and `NullLocalLock` are removed.** One run per key
  in the process, the run table, does what the local lock did, without making a caller wait. `GetOrAddAsync` on the
  multilayer and hash caches, single key and batch, takes the key's run first and, when a distributed lock is enabled,
  only the caller that runs the generator takes it: after the run is reserved, it reads both tiers again under the
  lock, runs the generator on a miss and releases the lock when the run ends, even if that caller has stopped waiting.
  Callers that join the run never touch the Redis lock, so N concurrent callers take it once instead of N times, and a
  batch takes one lock over the keys it runs. `TryAddAsync` no longer takes any lock; it keeps the run reservation
  described above. `Lock.LocalLockEnabled` and `Lock.LocalLockTimeout` are renamed to `Lock.LocalSingleFlightEnabled`
  ("callers of one process share a run per key") and `Lock.LocalSingleFlightTimeout` ("how long `TryAddAsync` waits for
  a run that holds its key"), with the same defaults, on the provider options, `IMultilayerCacheOptions` and
  `LockProfile`. The old names stay as `[Obsolete]` aliases, in code and in configuration, that read and write the new
  ones; when both keys are configured the new one wins. A per-call profile still overrides them.
  `LocalSingleFlightEnabled=false` with `DistributedLockEnabled=true` is still rejected: with no shared run every caller
  of the process competes for the Redis lock. With a distributed lock, a timeout or failure taking it now fails every
  caller that joined the run, where each caller used to take the lock itself and fail alone. The set and queue
  caches' in-memory tier serialises writers of one key with a striped monitor (128 stripes chosen by the key's hash)
  instead of an async lock; their critical sections never await. **Breaking**: remove `ILocalLock` registrations and
  `AddLocalLock()` calls (they are unused), the `MultilayerCacheBase`, `InMemoryCacheProvider`,
  `InMemoryRedisCacheProvider`, `InMemoryQueueCacheProvider` and `InMemoryRedisQueueCacheProvider` constructors lose
  their `ILocalLock` parameter, `CacheOptions.LocalLockPoolSize` and `LocalLockPoolInitialFill` are removed (delete them
  from configuration: `AddCaching` now refuses to start while the `Caching` section still sets either), and the `AsyncKeyedLock` package is no longer a
  dependency. A subclass of `MultilayerCacheBase` that calls the protected `RunUnderLocksAsync` gets the distributed
  lock only, with no pre-read when none is enabled.

- **`ICachingTelemetryProvider` takes `TelemetryTags<T>` and has no default bodies.** `TrackDependency`, `TrackEvent`,
  `TrackException` and `TrackMetric` take `TelemetryTags<string>` properties and `TelemetryTags<double>` metrics in
  place of `ReadOnlySpan<KeyValuePair<…>>`. The struct holds up to nine pairs inline and more in one array, so the
  call stays allocation-free for the tags the library sends; a collection expression, a span or an array builds it
  implicitly, and it compares by value. With a span parameter, a Moq or NSubstitute mock of the interface threw
  `InvalidProgramException` on the first call and could not match the tags it received; now both work.
  `TelemetryTags.ToDictionaryOrNull` takes the struct. **Breaking** for every provider outside the library: change
  the parameter types, and implement all four methods, since the no-op default bodies are gone.

- **`ISpanCacheKeyStrategy.TryGetCacheKey<T>(ReadOnlySpan<char>, Span<char>, out int)`.** The span form of the
  composition, behind the `Span<char>` reads: the text arrives normalized, the strategy writes what `GetCacheKey`
  would build, and the library normalizes the result as `CacheKey.WithName` would. `DefaultCacheKeyStrategy` and
  `PrefixCacheKeyStrategy` implement it. A strategy outside the library implements it to keep a span read's local
  hit allocation-free; one that does not is read through `GetCacheKey`, as before. It is apart from
  `ICacheKeyStrategy` so a mock of the strategy never has to proxy a span.

- **The local tier is keyed by the key's text.** `IMemoryCache` receives `CacheKey.Name` rather than the boxed
  struct: no box per lookup, one object less per resident entry, and `MemoryCache`'s string-keyed dictionary
  instead of its object-keyed one. Observable only through a custom `IMemoryCacheFactory` that shares one
  `IMemoryCache` with other string-keyed entries, which can now collide on equal text. A key strategy that returns
  an empty key is refused with `InvalidOperationException` before any tier is touched; the local tier used to file
  every such key under one nameless entry.

- **A local write fills its entry in place.** The expiration, change token, eviction callback, size and value are
  set on the entry `CreateEntry` returns, instead of on a `MemoryCacheEntryOptions` that was copied into the entry
  and discarded, lists included. `PrefixCacheKeyStrategy` concatenates its prefix and separator, computed once,
  instead of interpolating them per key.

- **`PrefixRedisKeyStrategy` carries its prefix as the key's byte prefix.** `GetRedisKey` no longer concatenates a
  string per key: the prefix is encoded once and StackExchange.Redis writes it next to the key name. The key the server
  receives and its cluster slot are unchanged. **Breaking**: the protected `Prefix` and `Separator` setters are
  removed, since changing them would no longer change the keys, and a surrogate `separator` throws
  `ArgumentException`, since encoded apart from the name it could no longer pair with a name that starts with its
  low half.

- **The Redis caches write through a pooled buffer.** With the built-in JSON serializer, a value is serialized
  into a buffer rented from `ArrayPool<byte>.Shared` and returned once the write has completed, instead of an array
  the size of the payload for every write. The bytes match `Serialize`, custom `JsonSerializerOptions` included. A
  subclass of it, like any other serializer, keeps lending its own memory.
  Only writes use it: the write pipeline never abandons a command, so a buffer is never returned while the client
  may still be sending it.

- **Implementation classes moved to `UiPath.Caching`.** `SystemJsonByteSerializerProxy`, `RawByteSerializerProxy`,
  `Cache<T>`, `HashCache<T>`, `CacheFactoryExtensions`, `CacheExpiration`, `CacheKeyComparer`, `TelemetryTags` and
  `BatchGetOrAdd`, which is now public. The abstractions package keeps to interfaces, null implementations, DTOs and
  the extensions over them. Namespaces are unchanged. **Breaking** for code that references only
  `UiPath.Caching.Abstractions` and uses one of them: add a `UiPath.Caching` reference, or inject `ICache<T>` and
  `IHashCache<T>`, which `AddCaching` registers, instead of calling `CreateCache<T>`. A binary compiled against the
  old location fails with `TypeLoadException`, since the abstractions package cannot forward types to a package that
  depends on it.

- **`ICache`'s batch `GetOrAddAsync<T, TState>` overloads have no default implementation.** The default called
  `BatchGetOrAdd`, which left the abstractions package with the other implementations. `NullCache` implements them
  with the result `BatchGetOrAdd` gives over a cache that never hits. **Breaking** for an `ICache` implementation
  outside the library: implement the three overloads, forwarding to `BatchGetOrAdd.RunAsync` for the behavior the
  default had. An implementation compiled against the old interface fails to load with `TypeLoadException`.

### Removed

- **`ITelemetryOperation`, `TelemetryOperation`, `NullTelemetryOperation` and `ICachingTelemetryProvider.StartOperation`.**
  The caches time each operation with `TelemetryScope`, a struct read from the cache's `TimeProvider`, instead of
  allocating an operation object per call with telemetry on. It reports through the provider's `TrackMetric` and
  `TrackDependency` with the same metric names and tags, so a provider that implements those, as a provider
  normally does, needs no change. **Breaking** for code that calls `StartOperation`, overrides it, or references
  the removed types: time an operation with `new TelemetryScope(provider, timeProvider, providerName, method, type)`
  instead. `TelemetryScope` ships in `UiPath.Caching`, since the abstractions package holds no implementations. The tag
  constants moved from `TelemetryOperation` to `TelemetryScope`, and `NullTelemetryProvider` lost its
  `StartOperation` overloads.

### Fixed

- **A key rewritten from many threads no longer piles up change-token subscriptions.** A local write whose entry the
  memory cache did not keep, because a concurrent write to the key committed after it or it expired on insert, kept
  its change token subscribed until the cache's eviction callback ran on the thread pool, and a write that threw kept
  it until the topic closed. With 64 threads rewriting one key that reached hundreds of thousands of subscriptions on
  the key. The write now releases the token before it returns; the peak measured is 47.

- **Events dropped at a full dispatcher channel expire what the topic keeps.** A Redis Pub/Sub topic whose channel
  was full in `Wait` mode discarded the event, and the drop modes (`DropOldest`, `DropNewest`, `DropWrite`) discarded
  one silently on either transport; the invalidation it carried was lost. Each drop now expires the topic's local
  entries, coalesced to one expiry at a time.

- **A removal after a refresh expires the local entry.** A change token kept the metadata and expiration of an earlier
  refresh, so a later removal or loss, which carries neither, re-inserted the old value under a fresh token. It now
  clears them first, and a refresh delivered after the removal or loss no longer brings them back.

- **A refresh is broadcast as `CacheRefreshed`.** `CacheEventPublisher.CacheRefreshedAsync`, which `RefreshAsync`
  raises, sent the `CacheRemoved` type. The library's own receivers treat both alike, so only a subscriber that
  filters by event type sees the difference.

- **A Redis Streams topic that loses entries before this node reads them expires what it kept.** Before each read
  the consumer checks whether entries past its last delivery were trimmed (`MaxLength`, or the maintainer's trim) or deleted,
  since a trim can reach unread entries between any two polls, and a consumer group or stream removed while in use
  counts as a loss too. The check and the read run in one script, so a trim cannot land between them; where scripts
  are refused, they run apart, and where `XINFO` is denied, each reconnect counts as a loss. A gap is reported
  once: until the group reads past it or more entries are trimmed, later checks find the same one. The local entries on that topic then
  expire, in every cache that uses it, whatever `ClearLocalOnReconnect` says. They used to be kept, so a change
  whose invalidation was trimmed was served stale until the entry expired. Below Redis 7.0, which does not count
  the entries a group read, any trim past this node's last delivery counts as a loss, even one that removed only
  entries this node had read. From 7.0, the consumer group is created with the count of entries before it
  (`ENTRIESREAD`), so a trim before its first read shows and entries trimmed before it existed do not count.
  Where Redis cannot tell the count, as after a read past a deleted entry, the count last found at the same
  position stands in; with none found, a trim past the last delivery counts as a loss. The topic
  signals the loss through the new
  `IEventSubject<T>.Invalidate(MissedEventsReason)`: `Lost` for a Streams loss, which every cache honors, and
  `SubscriptionGap` for the Pub/Sub delay above. **Breaking** for a custom subject passed to the `RedisPubSubTopic` or
  `RedisStreamsTopic` constructor: implement `Invalidate` to expire what its observers keep. The library's change
  tokens implement the new public `IMissedEventsObserver`, so such a subject calls `OnEventsMissed(reason)` on each
  observer that implements it. A custom `IChangeTokenFactory` needs no change: for a cache that keeps its entries
  over a subscription gap, it is handed a view of the topic whose observers do not hear the gap.

- **Multi-key reads keep a usable local copy.** `GetAsync` and `GetCacheEntriesAsync` over several keys stored each
  inner-tier hit locally as a key-value pair rather than as the value, so no later read found it and every one went
  back to the inner tier. A hit is now kept as a single-key read keeps it, for `LocalMaxExpirationDisconnected` while
  the inner tier is disconnected.

- **The key prefix no longer depends on `RedisCacheOptions.KeyPrefix` being set.** A connector whose `IDatabase` is
  wrapped with `WithKeyPrefix` stores every key under that prefix, and two places need it: the stream maintainer, to
  scan for and strip it, and the cluster slot check, to hash the key the server receives. Both relied on `KeyPrefix`
  repeating the value, so a deployment that left it empty had a maintainer that found none of its streams, since the
  default SCAN pattern named keys without the prefix. The prefix is now read from the connector's database: directly
  from StackExchange.Redis's own wrapper, or, behind a decorator, by sending `ECHO` with a key argument once per
  connector, which the wrapper prefixes. `KeyPrefix` remains the fallback when neither answers, and an error is logged
  once when a configured value disagrees with the connector. A connector prefix that is not UTF-8 or
  holds a SCAN glob character (`*`, `?`, `[`, `]`, `\`) is skipped with a warning, and `KeyPrefix` is used instead.
  A `KeyPrefix` holding one of those glob characters is skipped the same way, and no prefix is assumed, since `*` or `?`
  would widen the maintainer's SCAN to other keyspaces. An explicit `MaintainerSearchPattern` is still used as written.

## [2.1.0] - 2026-09-28

### Added

- **`ResiliencePoliciesOptions.DisruptionRequestTimeout`.** Replaces `RequestTimeout` while an announced
  window is open, so a cap tight enough to fall through to another tier does not cut short a window the
  client is deliberately relaxing its own timeouts for. Resolved per operation through Polly's timeout generator
  rather than read at build time, so a window opening after startup is honoured. Left unset, the tier's own
  suggestion applies — `IDisruptionState.SuggestedTimeout`, which the Redis tier offers only for an announced
  push window, since the Azure probe route opens no native relaxation. The Azure route does not widen the cap
  either: its probe run lasts ten minutes whatever the maintenance did. Neither can shorten `RequestTimeout`, and
  with no `IDisruptionState` registered one timeout applies throughout.

- `IDisruptionState`, the two-member seam the pipeline asks whether the tier behind it is disrupted and what it is
  relaxing to. Without a registration, behaviour is unchanged.

- **Maintenance notifications from either source.** `RedisPlannedMaintenance` recognised only
  `AzureMaintenanceEvent`, the pub/sub notifications Azure Cache for Redis publishes, and returned on anything else —
  so the RESP3 push notifications Redis Enterprise and Redis Cloud send as `PushMaintenanceEvent` were discarded —
  as will Azure Managed Redis be, once its rollout lands and the option is set for it. Both are handled now, and a source neither of them models is recorded from
  the base event rather than dropped, so a provider added upstream is visible rather than silent.
  `RedisConnectionOptions.MaintenanceNotifications` opts in, defaulting to the client's own behaviour. It takes
  `RedisMaintenanceNotifications`, a neutral enum of this library's own, because the StackExchange type is marked
  experimental and would otherwise raise `SER010` in every consumer that set the option. A value outside the
  enum is refused with an `InvalidOperationException` — it arrives from configuration, not as an argument. Notifications
  arrive from the connection carrying commands, through the new `IRedisConnector.ServerMaintenance`, and one can be
  delivered more than once -- Azure's is a broadcast a retiring connection still forwards alongside its replacement,
  and a push frame is replayed to a connection that reconnects. A copy matching one recorded in
  the retention window is therefore dropped, on the notification's own identity rather than on which connection
  ought to have had it. The retention is the maximum window plus its post-event tail, floored at 30 seconds --
  see the fix below for why a fixed interval was not enough. A push notification opens a maintenance window rather than probing — the client hands the
  connection off itself, and probing would force a reconnect against it — for as long as the server announced,
  clamped to the range the client relaxes its own timeouts over (`MaintenanceRelaxedTimeout` to
  `MaintenanceRelaxedWindowMax`) and held through `MaintenancePostEventRelaxedDuration` after a completion, so the
  two agree by construction; and tracked per operation family, so one completion cannot close another's window. The
  bounds are read from the connection that delivered the notification, configurators included, so a window is sized
  right from the first notice. The
  two routes report one pair of `Redis.MaintenanceStarted`/`Ended` events between them rather than one pair each,
  since they can overlap.
- `IRedisConnector.ServerMaintenance`, the maintenance the server announced on the connection carrying commands.
  Defaulted to never raising, so an existing implementer is unaffected. It exists because the connector is what
  rebuilds that connection, so one subscription here survives a `ForceReconnect` where subscribing to the
  multiplexer directly would not.
- `IRedisConnector.GetPrimaries()`, the connected primaries a server-scoped command such as `SCAN` has to be sent to
  one by one. Defaulted to an empty sequence, so an existing implementer neither breaks nor changes behaviour.

### Changed

- **Dependency floors.** What a consumer's restore has to satisfy, taken from `Directory.Packages.props`:

  | Package | 2.0.1 | 2.1.0 |
  |---|---|---|
  | `StackExchange.Redis` (`UiPath.Caching`, `UiPath.Caching.Queue`) | 3.2.1 | 3.3.0 |
  | `AsyncKeyedLock` (`UiPath.Caching`) | 8.0.2 | 8.1.2 |

  The `Microsoft.Extensions.*` and Polly groups are unchanged. The `OpenTelemetry` packages also moved, but only tests
  and samples reference them, so they are pins of this repository, not floors on consumers.

- **`RedisConnectionOptions.ConnectionFactory` is asynchronous.** It is now
  `Func<ConfigurationOptions, CancellationToken, ValueTask<IConnectionMultiplexer>>` and is awaited. The synchronous
  `Func<ConfigurationOptions, IConnectionMultiplexer>` was called from inside the async connect, so a factory that
  needed async work, such as acquiring a token or retrying `ConnectAsync`, had to block a thread-pool thread for
  the whole attempt. The token is the connector's lifetime: one connection serves every caller, so it is cancelled
  when the connector is disposed rather than by any one caller. **Breaking**: a factory assigned in code no longer
  compiles; use an async lambda, for example
  `async (options, token) => await ConnectionMultiplexer.ConnectAsync(options)`. For Entra authentication,
  `AddAzureEntraAuthentication()` needs no factory at all.

- **The read pipeline now returns at `RequestTimeout`.** Polly's timeout is cooperative: it bounds a callback that
  observes the token it arms, and the Redis client takes no cancellation token, so on those paths `RequestTimeout`
  bounded nothing and the retry, breaker and fallback downstream never saw a failure to act on. The read pipeline
  now races the callback against that token, which carries the request timeout and the caller's own token alike,
  so control returns to the caller when either fires. This is fixed rather than configurable, and only the read
  pipeline does it: a write can carry memory the caller reclaims on return, and a custom pipeline can guard a
  destructive read such as `SPOP`. The abandoned call still runs underneath and its later failure is observed.
  A timeout is no longer retried, since the abandoned command is still in flight, and a caller's own cancellation
  no longer counts toward the circuit breaker. **This changes caller-visible timing on reads:** an operation that
  previously ran past `RequestTimeout` now returns at it.

- **`RedisConnectionOptions.FailFastBacklogPolicy` now defaults to `true`.** Queuing while disconnected makes a
  command wait out the connection's timeout with nothing to wait for. Set `false` to restore
  `BacklogPolicy.Default`. **This changes behaviour for disconnected commands**: they now fail fast rather than
  queue. `null` no longer means the library default: it fails fast like `true`, and so does a JSON `null`, as the
  shipped `appsettings.all.json` had it, whether the binder leaves the new default or writes `null`. Only `false`
  restores queuing. The Azure maintenance probe allows for this: a probe rejected while the client is reconnecting
  on its own no longer forces a reconnect, unless the disconnect outlasts the ten-second hanging time. That holds on a
  cluster where only the probe key's node is away, when the connection as a whole still reports connected, and each
  probe run counts the disconnect afresh. The ten-minute run is measured on the injected `TimeProvider`.


- **A departed cluster node is dropped in about a minute rather than six.** `StaleEndpointThreshold` defaults to one
  minute instead of five, and a reconfiguration the client reports through `ConfigurationChanged` runs the scan five
  seconds later without waiting the threshold out. Neither loosens what decides a rebuild: the node must still be
  absent from, or flagged failed in, the topology the client refreshes. That check is the only gate other clients
  use — Lettuce and ioredis close connections to nodes the refreshed topology no longer lists — and cloud guidance
  for them refreshes every 5 to 60 seconds. A burst of reconfigurations is judged once, and the scan's own refresh,
  which the client reports later on a worker, is not taken for a change.

- **A maintenance handoff is no longer reported as a connection failure.** When the client moves off an endpoint the
  server said is going away, it raises `ConnectionFailed` with `ConnectionFailureType.MaintenanceHandoff`. That was
  tracked as `Redis.ConnectionFailed` — by `RedisConnector` and again by `ConnectionStateMonitor` — which would
  alert on exactly the event advance notice exists to make uneventful. Both now track it as
  `Redis.MaintenanceHandoff`. The event is still raised to subscribers — the connection did drop — and only the
  telemetry name distinguishes them.
- `RedisHealthCheck` reports "Redis maintenance in progress" rather than naming Azure Cache for Redis, now that
  either route can open the window.
- Bumped `StackExchange.Redis` from 3.2.1 to 3.3.0. No public API change here, and nothing in this repository calls
  an API 3.2.15 or 3.3.0 altered. Three things in the range are worth knowing:
  - `SwitchPrimary` now retires the servers its rebuild drops (upstream #3225). They previously stayed in the server
    snapshot — connected and selectable — and the snapshot is what `IConnectionMultiplexer.GetServers()` reports, so
    on a Sentinel-managed connection `IRedisConnector.GetPrimaries()` could hand the stream maintainer a node no
    longer part of the service, and occasionally the same address twice.
  - `IServer.Execute` supplies the configured default database rather than refusing a database-specific command
    (upstream #3237). The maintainer passes the database explicitly regardless, so it does not depend on this.
  - Server-native maintenance notifications arrive as opt-in, through `maintNotifications` on the connection string
    or `ConfigurationOptions.MaintenanceNotifications`. Surfacing them is a behavioural decision rather than part of
    a version bump, and is covered by the `MaintenanceNotifications` entry under **Added** above.
- Dropped the `SER007` suppression in `RedisStreamSubjectWriterTests`. `RedisErrorKind` is no longer marked
  `[Experimental]` in 3.3.0, so the pragma suppressed a diagnostic that is no longer raised.

### Removed

- **`RedisPlannedMaintenance`'s constructors.** It takes `(ICachingTelemetryProvider, IRedisConnector, TimeProvider)`
  now; the configuration provider, multiplexer factory, logger, options and configurators went with the connection
  they built. Resolving it from the container is unaffected. **Binary-breaking** for code that constructs it directly.
- **`RedisConnectionOptions.PlannedMaintenanceConnectionRetryCount` and `PlannedMaintenanceConnectionRetryDelay`**,
  shipped in 1.1.0. They tuned the connection planned maintenance no longer opens. Configuration that still sets them
  binds without error and is ignored; code that sets them no longer compiles.

### Fixed

- **Planned maintenance kept a second Redis connection that retried departed nodes forever.**
  `RedisPlannedMaintenance` opened a multiplexer of its own at startup to listen for Azure's maintenance broadcast.
  When a cluster moves a shard to another node, every connection keeps the node that left, and StackExchange.Redis
  retries it for the life of the process, logging each refused handshake as an error. The stale-endpoint scan
  rebuilds only the connector's connection, so this one went on retrying each departed node every twenty seconds
  until the process restarted. Notices now come only through `IRedisConnector.ServerMaintenance`, from the
  connection carrying commands, which already delivered Azure's broadcast as well as push frames, so the rebuild
  covers everything the service listens on. It opens no connection, so with `WarmUpOnStart` off the first
  connection, and any Entra token, waits for the first cache use again. A custom `IRedisConnector` that leaves
  `ServerMaintenance` at its never-raising default now delivers no notices at all.

- **No task the library lets go of can surface as an unobserved exception.** Commands queued on a transaction,
  background loops, fire-and-forget work and probes abandoned at their timeout were discarded without anything
  observing a later failure, which `TaskScheduler.UnobservedTaskException` then reported. Each now observes its own.

- **A refused `Redis.Maintenance` record no longer releases the notification's deduplication claim.**
  Recording a notification also opens and closes health windows, so releasing the claim when the record
  failed let a replayed frame apply the same state change twice — a second operation no single completion
  closes, or a close while maintenance is still running. The record is guarded instead: a refused one is
  reported and dropped, and the claim stands. Losing an event is the lesser harm.
- **`MaintenanceRelaxedWindowMax` caps a larger `MaintenanceRelaxedTimeout`.** The floor was applied after
  the maximum, so an announcement below the floor returned the floor even when it exceeded the documented
  cap, and health suppression outlived the window the client actually relaxes over.
- **A replayed push frame could open a second operation or close someone else's.** The deduplication claim
  was retained for a fixed 30 seconds while an announced window can run far longer, so a frame replayed to a
  reconnecting connection after the claim lapsed was taken as new: a starter appended an operation the one
  real completion could not close, and a completion removed another operation still running. The retention
  now covers `MaintenanceRelaxedWindowMax` plus `MaintenancePostEventRelaxedDuration`, the full span over which
  a window can still be holding the state, whenever that exceeds the 30-second floor.
- **An explicit `maintRelaxedTimeout` in the connection string is no longer derived over.** With the typed
  option unset, the derived value replaced whatever the string supplied — while `maintRelaxedWindowMax` in
  the same string was preserved. A value from either input now counts as configured, detected by the key's
  presence rather than its value — an explicit setting that happens to equal the client's default is still
  a setting.

- **A throwing subscriber cost the remaining ones their notification.** `RedisConnector` and
  `ConnectionStateMonitor` raised their connection events with a plain multicast invoke, which stops at the first
  handler that throws; `ForceReconnect` caught the exception, but around the whole invocation list rather than around
  each handler, so the outcome was the same. Reconnection is how the pub/sub writer, the stream notify channel and the
  stream subject writer re-subscribe, and the pub/sub writer's handler can throw `ObjectDisposedException` when a
  dispose races the notification — one such throw left every subscriber after it in the list detached until the next
  reconnect. Handlers are now invoked one at a time with per-handler tracking, on every event of both types. This also
  covers the new `ServerMaintenance`, which the client raises on its own dispatch thread and which had no guard at
  all, and `ConnectionStateMonitor`, whose own re-multicast to `IConnectionState` subscribers sits inside the
  connector's — so a throw from one of those aborted the connector's list as well. Reporting the
  caught failure is itself guarded, since a sink that cannot take the report would otherwise put the exception
  back on the path the boundary exists to keep clear.

- **A notification whose recording threw was suppressed for the next 30 seconds.** `RedisPlannedMaintenance`
  claimed a notification's identity in its deduplication set before handling it, so a handler that threw --
  starting the Azure probe loop, or emitting the `Redis.Maintenance` event -- recorded nothing while every
  matching copy was collapsed into a record that did not exist. The claim is still taken up front, so a
  concurrent copy from another connection still collapses, but it is committed to the retention queue only once
  the recording succeeded and released otherwise. It is timestamped on commit rather than on claim, so the
  queue stays ordered by expiry when two copies record concurrently. Cancelling the service is guarded the same
  way: `CancellationTokenSource.Cancel` runs its registrations inline, so it raises what a caller's callback
  threw, and that left `StopReacting` before its open windows had been closed. A probe run now marks
  itself started only once `Redis.MaintenanceStarted` has been emitted, so a run that could not announce its
  start no longer emits `Redis.MaintenanceEnded` against nothing, and clears `InProgress` ahead of the rest of
  its cleanup, since leaving it set would make the guard refuse every later run. Reporting a failed probe no
  longer precedes the `ForceReconnect` it must not cost, and neither interval announcement can end the run:
  a sink that refused `Redis.MaintenanceStarted` used to kill the worker before it reached the probe loop,
  so the Azure route stopped recovering at all.

- **A rejected connection candidate stayed the newest multiplexer.** `RedisConnector` marks each candidate as
  the incoming generation before its handlers go on, so a `MOVING` arriving before the swap is still taken.
  A candidate the swap then rejected — a disposal or a newer reconnect won the race — was disposed without
  clearing that marker, leaving a disposed multiplexer referenced until the next reconnect replaced it. The
  marker is now compare-and-cleared as that instance is disposed, before its handlers come off. The maintenance
  handler also closes over the connection it was attached to rather than reading the event's sender, since a
  composite multiplexer can attach it to its children and raise with a child, which belongs to no generation
  the connector knows about — a `MOVING` for the connection carrying commands would have been dropped. The
  raiser is still used, for the opposite question: a group attaches the handler to every member, so a `MOVING`
  is taken only when it came from the member currently carrying commands. `IConnectionGroup.ActiveMember` is
  public but `ConnectionGroupMember.Multiplexer` is not, so that link is read reflectively and the check is
  skipped whenever it cannot be made — a spare notice costs a record, a lost one costs the handoff.

- **A refused telemetry report could defeat the catch that made it.** Every `catch` in `RedisConnector` and
  `RedisPlannedMaintenance` exists so the surrounding work carries on, and each reported through the sink
  directly — so a sink that threw took the recovery with it. They report through the guarded helper now. The
  worst of them was `GetVersion`, the factory behind a `Lazy<Version>`: a `Lazy` caches what its factory threw,
  so `IRedisConnector.Version` would have thrown for the life of the process instead of falling back once.
  The same holds for recording an event where recovery follows it: a refused `Redis.ForcedReconnect` skipped
  both the `OnReconnected` multicast and disposal of the retired connection, and a refused
  `Redis.StaleEndpointDetected` or `Redis.HangDetected` skipped the `ForceReconnect` it exists to announce.
  Every record raised on StackExchange.Redis's own dispatch thread is guarded for the same reason, and
  `ConnectionStateMonitor` guards its records in one place, since each precedes both a state reset and a
  multicast to its own subscribers.

- **Azure notifications the client could not parse shared one identity.** Such a payload leaves every field at
  its default, `RawMessage` included, so the deduplication key was the same for all of them and two unrelated
  ones arriving within the retention window collapsed into one record. They are recorded individually now, the
  way a push frame whose sequence could not be read already was. A notification whose *type* is unrecognised
  but whose other fields parsed still has an identity and still collapses. `Redis.Maintenance` also records
  `ReceivedTimeUtc` and `StartTimeUtc` in the round-trip format on every route, rather than the general
  invariant pattern on two of the three, so a query over the field does not have to guess which route wrote it.

- **A consumer group with a stale last-delivered-id skipped its quarantine.** The maintainer quarantines such a group
  by recording the instant in a hash field and deleting it once `MaintainerQuarantineInterval` has passed — which is
  what `CheckEmptyStreamGroupAsync` does for a group with no consumers. The stale-last-delivered-id path wrote the
  same timestamp but never read it back, deleting on the field's mere presence. Two maintenance passes that overlap —
  which the distributed lock permits, since it expires on `MaintainerCheckInterval` rather than when the pass
  finishes — therefore collapsed the wait to nothing: one pass wrote the record, the other deleted the group on it in
  the same cycle. Even without an overlap the wait was `MaintainerCheckInterval` (30 min by default) rather than the
  documented `MaintainerQuarantineInterval` (1 h). Both paths now read the recorded instant through one helper, so a
  group is deleted only once it has actually served the interval. The timestamp is read from the primary, like every
  other command this maintainer issues: a replica that had not caught up could report one the primary had
  already deleted, and the group would be reaped without serving any wait at all.

- **Stream maintenance reached only one shard.** `RedisStreamHealthMaintainer` discovered streams with a keyless
  `SCAN` sent on `IDatabase`. A keyless command carries no slot for the client to route by, so it reaches whichever
  single server the multiplexer picks, and its cursor walks that server's keyspace alone. On a cluster every broadcast
  stream whose slot lived on another primary was never discovered, and so never trimmed to `MaintainerTrimInterval`,
  never group-reaped and never deleted — held only by the `MAXLEN` each `XADD` carries, which leaves the last
  `MaxLength` entries (32,768 by default) in place of the intended window, on a key that has no TTL and so is not
  reclaimable under a `volatile-*` eviction policy. The maintainer now scans every connected primary, each with its own
  cursor, each scan carrying the configured database so it reaches the same keyspace the routed one did. The scans run
  concurrently, so a pass costs the slowest shard rather than the sum of them, and their results are merged as a set,
  so a slot caught mid-migration on both its source and its target primary is still maintained once. A connector that
  reports no primary keeps the previous single-server scan, and a primary that cannot be reached costs only its own
  shard that cycle instead of aborting the pass. Present since the maintainer was first added and invisible on a
  single-shard server, which is why it went unnoticed — and because the slot-to-shard mapping moves when a cluster is
  resized, which streams went unmaintained moved with it.
## [2.0.1] - 2026-09-21

### Changed

- **Dependency floors.** What a consumer's restore has to satisfy, taken from `Directory.Packages.props`:

  | Package | 2.0.0 | 2.0.1 |
  |---|---|---|
  | `StackExchange.Redis` (`UiPath.Caching`, `UiPath.Caching.Queue`) | 3.1.31 | 3.2.1 |
  | `Polly.Core`, `Polly.Extensions` (`UiPath.Caching.Polly`) | 8.7.0 | 8.8.0 |

  The `Microsoft.Extensions.*` groups are unchanged. `Aspire.Hosting.Redis`, `Microsoft.Testing.Extensions.CodeCoverage`
  and `OpenTelemetry.Instrumentation.StackExchangeRedis` also moved, but only tests and samples reference them, so they
  are pins of this repository, not floors on consumers.

### Fixed

- **The cluster slot check honors `RedisCacheOptions.KeyPrefix`.** An `IRedisConnector` whose `IDatabase` is wrapped
  with `WithKeyPrefix` prepends that prefix to every command, so the key the server hashes is the prefixed one — but
  the check hashed the composed key without it. An application whose prefix carries the hash tag, which is how a
  deployment keeps its whole keyspace on one slot, had every multi-key batch refused with `CrossSlotKeysException`
  although Redis would have run it: found on an Azure Managed Redis (OSS cluster policy) where a `{tag}:` prefix turned
  `GetCacheEntriesAsync` into a 500. The check now hashes the key as it is sent. Nothing changes when the prefix is
  empty, and a batch that genuinely spans slots is still refused.

## [2.0.0] - 2026-09-15

### Added

- **Named caching stacks: a second Redis connection.** `services.AddNamedCaching(name, configuration, chain)` registers a
  complete second caching stack on its own Redis server: `ICache`, `IHashCache`, `ICache<T>`, `IHashCache<T>`,
  `IDistributedLock`, `ILocalLock`, broadcast topics, warm-up and planned maintenance, all again, reached through keyed
  services under the stack's name (`[FromKeyedServices(name)]`), the stack's `ICacheKeyStrategy` and
  `ICachePolicyFactory` included, so its typed caches address the same keys as its unkeyed ones. The stack reads the same `Caching` section as the
  primary, so every cache option is shared, and its connection is `Connections:{name}` laid over `Connections:Redis`, so
  a connection key it leaves unset is inherited. It has its own L1 memory caches, locks and hosted services; logging,
  telemetry, the clock and key masking are shared with the application. `INamedCaching.Expose<T>()` reaches anything
  else the chain registers; the Queue package's `ExposeQueueCaches()` adds `ISetCache`, `ISetCache<T>` and
  `IQueueCacheFactory`. Registration refuses a stack with no `ConnectionString` of its own unless `configureConnection`
  supplies one, the name `Redis`, and a duplicate name; first resolution refuses a chain that adds its own connection, a
  connection that resolves to nothing or to the application's primary one, and a `KeyCasing` that differs from the
  application's, wherever it was set. Recipe:
  [docs/recipes/second-redis-connection.md](docs/recipes/second-redis-connection.md). The sample app runs two stacks
  against two Redis containers provisioned by the Aspire host.

- **Key masking in logs (#129).** A cache key is the caller's, so it can be a secret; the library names keys in log
  lines throughout. `builder.AddKeyMasking(prefixes)` turns masking on, and `AddKeyMasking<TPolicy>()` takes an
  `IKeyMaskingPolicy` of your own, which is asked whether one key is secret and is given the key, what the cache holds
  when the site knows it, and which provider is logging. A masked key keeps its first three characters, so two lines
  about one entry still correlate; a key of three characters or fewer keeps none. Whatever the key strategy composed around the key stays readable, and a key that is
  plainly an identifier, a number or a GUID, is left alone. Off by default: the container resolves
  `NullKeyMaskingPolicy` and nothing changes. Nothing is rendered, masked, or even converted to text unless the line is
  actually written, so a disabled level costs nothing. It reaches every component that names a key, including the
  multilayer local setter, the rehydration coordinator, the broadcast change token and the event publisher, not only
  the caches. `AddDistributedCache` is not subject to the application's policy: `IDistributedCache` keys belong to the
  consumer, so the adapter and the private tiers it configures always mask.

- **`IDistributedCache` adapter.** `builder.AddDistributedCache(providerName)` registers a
  `Microsoft.Extensions.Caching.Distributed.IDistributedCache` backed by this library's pipeline —
  shared Redis connection, resilience, telemetry — so consumers that require it (ASP.NET Core session
  state, OpenIddict, DataProtection, rate limiters, and `HybridCache` as an L2) stop running a second,
  parallel Redis stack. The backing tier is a required argument
  (`Redis` recommended, `InMemoryRedis`, or `InMemory`); full absolute + sliding expiration and
  `Refresh` semantics are supported. Keys are **always case-sensitive**, independent of
  `CacheOptions.KeyCasing`, because `IDistributedCache` keys are opaque and case-significant.
  Entries are stored as a Redis hash (`data`, `absexp`, `sldexp` — the conventional layout for this
  contract) in a keyspace disjoint from the application's own caches, so `Refresh` reads
  only the expiration metadata rather than transferring the payload. Keyspace separation is
  configurable at both levels: `CacheKeyStrategy` prefixes the `CacheKey` itself (`d:` by default) so a
  distributed entry cannot be reached through the application's own `ICache`/`IHashCache` with the bare
  caller key, and `RedisKeyDifferentiator` plus `RedisKeyStrategyFactory` separate the physical Redis
  keyspace (`dh` by default, inheriting the application's factory). A differentiator matching one of the
  application's own reserved keyspaces is rejected at registration, and because a differentiator only
  separates anything if the factory honors it, resolving the cache also proves the composed key differs
  from what the application's caches would produce. Configurable via
  `UiPathDistributedCacheOptions`: `PolicyName`, `DefaultEntryExpiration`, and
  `AllowUnboundedEntries`. Writes with no caller expiration take a bounded default rather than living
  forever in shared storage; an unset default resolves to `CachePolicy.DefaultDistributedExpiration`,
  and only `AllowUnboundedEntries` reaches "until removed".
- **`IBufferDistributedCache`** (`net9.0`+). The adapter registered by `AddDistributedCache` also
  implements the buffer-based half of the `IDistributedCache` contract, so a caller reads into an
  `IBufferWriter<byte>` and writes from a `ReadOnlySequence<byte>` instead of trading a fresh array per
  operation — `HybridCache` as an L2, output caching and session state all take that path once they find
  it. Discovery is the framework's own: a type check on the resolved `IDistributedCache`, so nothing
  extra is registered and no consumer code changes. Both halves share one read and write path — same
  keyspace, expiration, sliding and stored fields — so an entry written through either is readable
  through the other and by any other client on the conventional layout. `TryGet` reports hit and payload
  separately, the one thing the array half cannot express: an entry stored empty is a hit that writes no
  bytes, where `Get` returns an empty array for that and for a miss alike. What happens to the caller's
  buffer on a write depends on the tier: on `Redis` a single-segment sequence is handed to the connection
  as the caller's own memory — no array in between — and a segmented one is flattened into a rented
  buffer that is returned once the write has been awaited; the memory tiers keep what they are handed, so
  there the sequence is copied into an owned array. Either way a pooled buffer is safe to reuse the moment
  the call returns. The adapter's values travel as `ReadOnlyMemory<byte>` throughout, and its expiration
  fields are parsed and formatted straight from UTF-8 with no intermediate string.
  `NullDistributedCache` implements it too, so switching caching off does not change which half a
  consumer discovers. Not present on `net8.0`: that floor pins
  `Microsoft.Extensions.Caching.Abstractions` to 8.0.0, which predates the interface, and the type check
  simply comes up empty there.
- **`IMemorySerializerProxy`**, an optional refinement of `ISerializerProxy<byte[]>` for a serializer that
  can hand back memory without materializing an array: `ReadOnlyMemory<byte> SerializeToMemory<T>(T? value)`.
  `SystemJsonByteSerializerProxy` implements it as its array output wrapped — a byte payload is still
  base64 inside JSON, so the wire format is one thing whichever member a tier calls — and
  `RawByteSerializerProxy` passes a `ReadOnlyMemory<byte>` or `Memory<byte>` through untouched. `RedisCache`
  and `RedisHashCache` ask for memory when the configured serializer offers it. The memory is borrowed: it
  may alias the value it came from and is valid only until the operation completes, which the Redis tier
  honors by copying it into the connection's buffer as the command is written and awaiting the write to
  completion. That last part is a contract on `IResiliencePipeline` too — its `ExecuteAsync` must not
  complete before the callback has — and the Polly pipeline this library ships awaits throughout.
- **`ReadOnlyMemory<byte>` is a cacheable value type.** `NotCacheableException` admits it alongside classes
  and nullable structs: its default is empty memory, which the storage tiers already read as absent, so a
  miss has something to return. The raw serializer had special-cased the type in both directions without
  any cache being able to reach it. Like a zero-length payload, an empty `ReadOnlyMemory<byte>` value is
  indistinguishable from absent. `Memory<byte>` stays out — a cache must not hand back a window it can be
  written through.
- **Topic keys are computed once per type.** `DefaultTopicKeyStrategy` memoizes the key it derives from a
  value type. It runs on every operation of the memory-backed tiers, and for a generic value type — a
  `List<T>`, and now the distributed adapter's `ReadOnlyMemory<byte>` — the friendly name was rebuilt with a
  `StringBuilder` each time, about 260 bytes per call; a non-generic type's name was a cached lookup, so the
  cost went unnoticed. The keys themselves are unchanged.
- **Benchmarks.** `DistributedCacheBenchmark` covers both halves of the contract per tier and payload size
  with allocation columns; the harness now finds the sample's `appsettings.json` under `samples/`, which had
  moved from under it.
- **`CacheOptions.KeyCasing`** selects how keys built without an explicit mode are normalized —
  `Insensitive` (trim + lowercase, the historical behavior and the default) or `Sensitive` (preserve
  the caller's casing). `CacheKey` gained a `(string?, CacheKeyCasing)` constructor, a `Casing`
  property, and `WithName` so key transformations preserve the mode. Changing the app-wide setting
  relocates every cache key, so existing entries are rewritten under the new spelling.
- **`CacheKeyComparer`** exposes cached `Sensitive` / `Insensitive` equality comparers over
  `CacheKey`, in the `StringComparer` shape.
- **`ISerializerProxy<byte[]>`** is now the library's only serialization seam, replacing
  `ISerializerProxy<RedisValue>` everywhere — see **Removed** below. The serialization contract no
  longer names a Redis type, so a custom serializer needs no dependency on StackExchange.Redis, and
  one registration covers `ICache`, `IHashCache` and `ISetCache`. Swapping in a binary serializer
  such as MessagePack is one class and one registration — see
  [how-to/extending.md](docs/how-to/extending.md). Two implementations ship:
  - `SystemJsonByteSerializerProxy` (the default) is UTF-8 JSON for every value, which is
    byte-for-byte the format `SystemJsonSerializerProxy` wrote — **no cache entry needs migrating**,
    byte payloads and nulls included.
  - `RawByteSerializerProxy` stores byte payloads verbatim — no base64, no JSON, no encoding layer —
    and JSON for every other type. `AddDistributedCache` constructs this for the provider it builds
    rather than resolving one from DI, because an `IDistributedCache` payload is caller bytes the
    caller has already serialized and re-encoding them would be both wasteful and wrong; that also
    means replacing the app-wide serializer does not change what the adapter stores. Registering it
    app-wide is available as an opt-in, and *is* a wire-format change: it returns stored bytes as-is
    rather than base64-decoding them, so relocate the keyspace (a version segment in `AppShortName`
    or the cache-key strategy) when switching an existing deployment over.
- **`RedisCacheOptions.AwaitRefresh`** (default `false`) waits for the server to apply a refresh instead of
  sending `KEYEXPIRE`/`PERSIST` fire-and-forget. Off by default, which keeps the round trip off the
  sliding-expiration path — it runs on every read of a sliding entry — and preserves existing behavior.
  `AddDistributedCache` enables it on the private provider it builds, because a silently dropped refresh
  shortens a session and fire-and-forget cannot report one. Honored by both `RedisCache` and
  `RedisHashCache`.
- **Conditional add: `ICache.TryAddAsync` / `ICache<T>.TryAddAsync` (+ blocking `ICache<T>.TryAdd`).**
  Writes a key only if it does not already exist, returning `true` only to the caller that created it.
  On Redis-backed caches this is StackExchange.Redis `When.NotExists` — `SET key value EX … NX` — a
  single atomic round-trip with the TTL applied by the same command, so exactly one caller across all
  nodes wins a given key and a won key is never briefly immortal. Intended for at-most-once semantics
  keyed by something: idempotency keys, dedup markers whose TTL is the dedup window, electing which
  replica runs a job. `false` deliberately conflates "the key already existed" with "the write could
  not be completed" (disconnected, threw, or a `null`/`default` value the cache cannot represent) —
  fail-closed, so a caller treating `true` as "I own this key" is never wrongly told it won; the same
  conflation `IDistributedLock.TryAcquireAsync` already documents. Unlike `SetAsync`, it never
  deletes: where `SetAsync` removes the key when handed a `null` with `CacheNullValues` off,
  `TryAddAsync` reports `false` and leaves the key untouched. Per tier: `RedisCache` issues the `NX`
  write; `MultilayerCache` runs one sequence for every provider — take the local lock, probe the
  local tier, ask the L2, populate L1 (plus an invalidation broadcast) on a win, best-effort. A
  broadcast or L1 failure never downgrades a real win to `false`, since that would strand the entry
  with no owner; with the L2 disconnected the call returns `false` rather than granting a local-only
  claim every node would also be granted (`SetAsync` degrades to a local write there). The probe is
  what bounds exclusion at one winner per process, and the only thing doing so on the `InMemory`
  provider, whose `NullCache` L2 tells every caller it added the key; it also reports a local hit as
  a loss without asking the L2, which is fail-closed but costs a win the L2 would have granted when
  the local copy outlived the shared one. The local lock is what makes that probe-then-write atomic,
  so a conditional add takes it regardless of `Lock.LocalLockEnabled` (which trades single-flight for
  throughput on `GetOrAddAsync` and must not be able to hand one key to two callers), and a caller
  that cannot acquire it within `Lock.LocalLockTimeout` is told it lost rather than proceeding
  unserialized. The L2 itself is only ever asked, never classified by type or provider name, so a
  provider a consumer registers participates on the same terms — with the corollary that an L2
  arbitrating in-process only is trusted as though it arbitrated for every sharer. On the `InMemory`
  provider no invalidation broadcast is published: `ChangeTokenFactory` accepts only `CacheRemoved`
  and `CacheRefreshed` there, so peers ignore `CacheSet` — deliberately, since each node's memory is
  the store rather than a copy of a shared one.
  An expiration that is not in the future reports `false` on every tier: the entry would be evicted on
  arrival, so a `true` would be handed to every later caller as well. `NullCache` returns `false` —
  the one member where it does not degrade to "caching is off, carry on", because it cannot complete
  the write (which is exactly what a fail-closed `false` means) and because `true` there would hand
  every caller a claim of exclusive ownership; it is reached by accident, being what
  `ICacheFactory.CreateCache` resolves to when the requested provider is absent or has
  `Enabled=false`. Added to both interfaces as **default interface methods**, so
  **required** members rather than default interface methods: a probe followed by a write is not
  atomic, and no fallback body could stand in for one without either voiding the guarantee or hiding
  which stores can arbitrate, so an implementation states what its own store can do. **This is
  source-breaking for hand-written `ICache` / `ICache<T>` implementations,** which must add the three
  overloads. `NullCache` returns `true`, as its `SetAsync` does — the null store retains nothing, so
  no key pre-exists and no caller loses; note that it provides no exclusion at all and is what
  `ICacheFactory.CreateCache` resolves to for an absent or disabled provider, so assert the provider
  you expect at startup when the `true` branch runs a side effect that must not repeat. `CacheExtensions` carries the token-positional overloads
  (`TryAddAsync(key, value, token)` and the `TimeSpan?`/`DateTimeOffset?` pairs), matching `SetAsync`.
  No multi-key overload: Redis has no atomic multi-key `NX`, and all-or-nothing versus per-key
  semantics would be a guess. This is a cache primitive, not a lock — no ownership token, no early
  release, and a later `SetAsync`/`RemoveAsync` ignores the claim; for a fencing token and explicit
  release use `IDistributedLock`. No conditional-add member was added to the hash surface, where `NX`
  is per-field (`HSETNX`) and a different shape.
- A cancellation raised while the `SET … NX` write is in flight now propagates instead of being
  reported as `false`, which would have claimed the key belongs to someone else — a fact the cancelled
  call never established. The write itself stays on the shared `Write` resilience pipeline: retries
  fire on exceptions only, and re-issuing `NX` is harmless, since an attempt whose reply was lost is
  refused by the key it just wrote and reports the same `false` the exception would have, while an
  attempt that never reached Redis is recovered as the `true` it should have been.
- **Stale cluster endpoint detection.** `RedisConnector` now rebuilds the multiplexer when a cluster
  node it discovered has left the cluster but is still being retried. StackExchange.Redis never forgets
  a server it has seen, so when a node is replaced — an Azure Managed Redis patch swaps the node VMs
  and retires their endpoints — the old address is retried and logged as an error every few seconds
  for the life of the process; only a fresh multiplexer re-reads the topology. Every
  `StaleEndpointScanInterval` (default 30 s) the connector notes which topology-discovered servers are
  disconnected; one that stays down for `StaleEndpointThreshold` (default 5 min) is checked against
  `CLUSTER NODES` on a connected server, and if it is no longer a member the connector emits
  `Redis.StaleEndpointDetected` and calls `ForceReconnect()`. Configured endpoints are never judged
  stale, a node that is down but still in the cluster is left to StackExchange.Redis, and a
  non-cluster server is ignored. Opt out with `EnableStaleEndpointDetection = false`. `RedisConnector`
  gains a constructor overload that takes a `TimeProvider`; the existing one keeps using `TimeProvider.System`.
  `RedisHealthCheck` reports the disconnected endpoints under
  `ConnectionMultiplexer.DisconnectedEndPoints`.

### Changed

- **A cache key that cannot carry a hash tag is refused rather than wrapped.** `ShardPrefixRedisKeyStrategy` used
  to wrap any key without a valid tag, but wrapping one that already holds a brace pairs the added `{` with it: the
  tag Redis reads is then only a prefix of the key, so unrelated keys quietly collapse onto one slot — `bla{}bla`
  wrapped to `{bla{}bla}` hashes as `bla{`. Such a key now throws `InvalidOperationException` naming the strategy,
  which is the rule `StreamSuffixShardedChannelStrategy` already applied to stream keys; both go through one helper
  now. `bla{bla` previously wrapped to a correct tag by accident and now throws as well, as does an empty key,
  which wrapped to `{}` — a brace pair Redis reads as no tag at all. Non-empty keys with no braces, and keys with
  a valid tag, are unaffected.

- **BREAKING: `RedisTypePrefixes` is now `RedisKeyspaces`.** The library called the same thing two
  names — the short segment between `AppShortName` and the cache key was a "type prefix" in the core
  and a "keyspace" in the reservation API that packages register against. It is a keyspace
  everywhere now: the class, the error messages, and the docs. Only the type rename is a break;
  `IReservedRedisKeyspace` ships for the first time in this release, so its `Keyspace` member had no
  earlier spelling to migrate from. The constant values are
  untouched (`"s"`, `"h"`, `"ps"`, `"st"`), so no Redis key changes and no data moves; only the
  identifiers do. Replace `RedisTypePrefixes` with `RedisKeyspaces` at the call site. "Prefix" now
  means only what it says: `UiPathDistributedCacheOptions.CacheKeyStrategy`'s key prefix,
  `PrefixStrategy`, and StackExchange's own `KeyPrefix`.
- **BREAKING:** an unset expiration no longer means "keep this forever". `CachePolicy` gained
  `DefaultDistributedExpiration` (1 hour), applied as the floor under
  `CachePolicy.DistributedExpiration` and the providers' `DefaultExpiration` on every write that
  carries no caller expiration. Previously the whole chain was nullable with nothing underneath it,
  so a provider whose `DefaultExpiration` was set to `null` — in code or bound from configuration —
  wrote entries with no TTL into shared storage. The 1 hour that four options classes each declared
  as a property initializer now comes from that one constant, so the value is stated once.
  Unbounded entries are still available and now have to be asked for: configure a lifetime of
  `TimeSpan.MaxValue`, which is what the providers already read as "no TTL" (`SET` with no TTL,
  `PERSIST` on refresh). `TimeProvider.ToDateTimeOffset` is the single place a duration becomes a deadline, and it
  saturates at `DateTimeOffset.MaxValue` rather than overflowing, so `TimeSpan.MaxValue` reaches the
  providers as the sentinel they read as "no TTL". The memory-only set tier and the rehydrate write
  each did that conversion themselves with a bare `Add` and threw on it; both go through the clock
  now.
  Jitter leaves that sentinel alone: jitter spreads an expiry that is coming, and clamping an
  unbounded lifetime would put the key back on the `EXPIRE` path.

  The floor is on the **write** paths only — `MultilayerCacheBase.ResolveWriteDuration`,
  `RedisCacheBase.PolicyDuration` / `GetExpiration` — deliberately not in the
  resolved default policy, so "nothing configured" stays observable as `null` and a *read* never
  consults a default: a key that genuinely has no TTL in Redis reports `DateTimeOffset.MaxValue`
  rather than a fabricated `now + default`.
  `MultilayerCacheBase.ResolveWriteDuration` returns `TimeSpan` rather than `TimeSpan?` as a result.
- **BREAKING:** `CacheClock` is gone (see **Removed**); the clock is `System.TimeProvider`. No default
  expiration is carried anywhere near the clock any more. Previously a configured `DefaultExpiration`
  was also filled in on **reads** — `GetCacheEntryAsync` on a key with no TTL in Redis reported
  `now + DefaultExpiration`, while `ExpireTimeAsync` on the same key returned `null` — and the
  fabricated deadline doubled as a hidden L1 cap: the L1 copy of a no-TTL key turned over every
  `DefaultExpiration`. Reads now report `DateTimeOffset.MaxValue` for such a key, and the L1 copy
  lives until a broadcast invalidation or `LocalMaxExpiration` evicts it, which is what that knob is
  for. Write paths are unaffected: every one resolves its lifetime before asking the clock.

  `GetOrAddAsync` resolves the lifetime **once** and uses it for both the write deadline and the
  rehydrate threshold. These were two separate chains, and the floor would otherwise have applied to
  only one of them: entries written under the default would expire after an hour while proactive
  rehydration, still bottoming out at `null`, never fired. Only the write is jittered: the rehydrate
  threshold and timeout are measured against the configured, unjittered lifetime, so a hit crosses
  the soft-TTL threshold at the same point on every read rather than against a fresh random draw.
  Rehydration is skipped for an unbounded lifetime, which has no deadline to pre-empt.
- **BREAKING:** every conversion from a duration to a deadline goes through the `TimeProvider`, so a
  per-call `TimeSpan.MaxValue` means "no TTL" on every surface. It already did on `RedisCache.SetAsync`
  (the driver maps it) and on the set caches, but `MultilayerCache.SetAsync`, `RefreshAsync` and
  `GetOrAddAsync`, `RedisCache.RefreshAsync`, and `RedisHashCache.GetOrAddAsync` / `RefreshAsync` /
  `SetAsync` each added the duration to the clock themselves and threw `ArgumentOutOfRangeException`
  from `DateTimeOffset.Add` instead; a `LocalMaxExpiration` of `TimeSpan.MaxValue` threw on every L1
  write. The sentinel now survives the other direction too: a per-call deadline of
  `DateTimeOffset.MaxValue` becomes a duration of `TimeSpan.MaxValue` rather than a finite eight
  thousand years, so the rehydrate guard recognizes it. With the downstream add saturating, the two
  pre-clamps that protected it are gone — `MultilayerCacheBase.ApplyJitter` no longer trims the
  jittered lifetime to the clock's remaining range (and takes one clock reading per write fewer), and
  the `IDistributedCache` adapter hands `TimeSpan.MaxValue` to the backing cache untouched.
  `ApplyJitter` is now `(TimeSpan, TimeSpan?) -> TimeSpan`; `RedisCacheBase.GetExpiration(TimeSpan)`
  is added.
- **BREAKING: one clock.** `System.TimeProvider` is the single source of "now". `AddCaching` registers
  `TimeProvider.System` unless the container already has a `TimeProvider`, and every provider, cache
  base class, helper, the profiler and the stream maintainer take it from DI. No library clock type
  remains: the BCL's own seam is the one, and any `TimeProvider` subclass drives it in tests. The per-options `Clock`
  properties are gone (see **Removed**): they let each cache carry its own clock while the
  `IMemoryCache` judging its deadlines ran on the DI-wide one, so a configured clock made L1 entries
  expire early or late against the ambient clock, and the memory-only set tier read
  `DateTimeOffset.UtcNow` directly and ignored a clock altogether. The conversion from a lifetime to
  an expiration is `TimeProviderExtensions.ToDateTimeOffset(...)` in the abstractions package, so a
  fake converts exactly like the real clock. To control time, register a `TimeProvider` before
  `AddCaching`; an `ISystemClock` registration is no longer consulted.
- **`IMultilayerSetCacheOptions`** is what `MultilayerSetCache` reads its settings from — the memory
  tier's knobs through `IMemoryCacheOptions`, plus `DefaultExpiration`, `LocalMaxExpiration`,
  `ConnectionMonitorEnabled`, `ConnectionMonitorPeriod`, `UseLocalOnlyWhenDisconnected` and
  `LocalMaxExpirationDisconnected` — instead of each setting as a constructor argument. Both queue
  options types implement it: `InMemoryRedisQueueCacheOptions` gains `DefaultExpiration`, which — like
  `InMemoryRedisCacheOptions.DefaultExpiration` — outranks the Redis tier's own default for sets written
  through the provider (`null`, the default, inherits as before), and `InMemoryQueueCacheOptions` gains
  the connection and local-cap settings for parity, which have nothing to observe on a provider with no
  backing tier and default to off.
- **BREAKING:** `AddDistributedCache` no longer fails at registration when no bounded default
  resolves, because that state no longer exists — an unset default now resolves to the floor. The
  `"would store entries without an expiration"` throw is removed; the non-positive check stays,
  since a value someone configured as zero or negative is still a real misconfiguration.
  `UiPathDistributedCacheOptions.AllowUnboundedEntries` keeps its meaning and is now the only way
  to reach an unbounded entry through that adapter without naming a lifetime.
- **BREAKING:** the per-call `expiration` is no longer nullable. Every write on `ICache`,
  `ICache<T>`, `IHashCache`, `IHashCache<T>`, `ISetCache`, `ISetCache<T>` and their extension
  surfaces takes `TimeSpan` / `DateTimeOffset` instead of `TimeSpan?` / `DateTimeOffset?`. The
  nullable was a redundant third state: each of these members already has a sibling overload with no
  `expiration` parameter, and passing `null` meant exactly the same thing as not passing it — fall
  back to `CachePolicy.DistributedExpiration`, then the provider's `DefaultExpiration`. It also made
  `cache.SetAsync(key, value, null)` ambiguous (`CS0121`) between the `TimeSpan?` and
  `DateTimeOffset?` overloads, which is why the forwarders had to spell out `(CachePolicy?)null`.
  Callers passing a real value are unaffected; a caller forwarding its own `TimeSpan?` now branches
  on it and calls the overload without an expiration for the null case. Nullability stays where it
  means *inherit* — `CachePolicy.LocalExpiration` / `DistributedExpiration`, the providers'
  `DefaultExpiration`, `HashCacheEntryOptions.ExpireTime` / `TimeToLive` — and on reads, where
  `TimeToLiveAsync` / `ExpireTimeAsync` still return `null` for a key with no TTL.
- **BREAKING:** a per-call `expiration` that cannot be honored is now rejected instead of silently
  absorbed. A `TimeSpan` that is not strictly positive, or a `DateTimeOffset` at or before the
  cache's current time, raises `ArgumentOutOfRangeException` (`ParamName` `"expiration"`) and nothing
  is written. Previously such a value was quietly treated as "no expiration" and, on `TryAddAsync`,
  answered `false` — the same answer as "somebody else holds the key". With the nullable gone there
  is no third state left to carry that meaning, so the argument is refused at the boundary. The new
  public `CacheExpiration` helper (`ThrowIfNotPositive`, `ThrowIfNotFuture`, `ToDuration`) holds the
  guard for out-of-tree implementations. `TimeSpan.MaxValue` and `DateTimeOffset.MaxValue` remain
  valid — they are how the providers spell "no TTL". `NullCache`, `NullHashCache` and `NullSetCache`
  read no argument at all and so enforce nothing, keeping "caching is off, carry on".
- **BREAKING:** `ICache.Compat.cs`, `IHashCache.Compat.cs` and `ISetCache.Compat.cs` are gone. The
  pre-`CachePolicy` convenience overloads they carried as default interface methods —
  `GetAsync<T>(key, token)`, `SetAsync<T>(key, value, expiration, token)`,
  `TryAddAsync<T>(key, value, token)`, `AddAsync<T>(key, item, token)`, `PopAsync<T>(key, token)` and
  the rest — now live as extension methods on the new `CacheExtensions`, `HashCacheExtensions` and
  `SetCacheExtensions` static classes in the same `UiPath.Caching` namespace (`SetCacheExtensions`
  ships in `UiPath.Caching.Queue`, alongside `ISetCache`). Production call sites are unchanged and need
  no edit; the interfaces shrink to just the policy-bearing members, so an implementation now has one
  member to write per operation instead of one plus an inherited forwarder it could accidentally
  override. **Moq tests that mock the short forms do break, and not at compile time:** Moq reads the
  `Setup`/`Verify` expression and refuses a call to a static method, so `GetAsync<T>(key, token)` or
  `SetAsync(key, value, expiration, token)` inside one throws `NotSupportedException` when the test
  runs. Re-target the setup at the member the extension forwards to, with `It.IsAny<CachePolicy>()` in
  the new slot, since the extension passes `null` there. NSubstitute is unaffected: it records the call
  the extension actually makes on the substitute, so `Returns` and `Received()` on the short form keep
  working. See [Upgrading to 2.0](docs/upgrade-to-2.0.md#tests-that-mock-icache).
- **BREAKING:** `ICacheOfT.Sync.cs`, `IHashCacheOfT.Sync.cs` and `ISetCacheOfT.Sync.cs` are gone the
  same way. The 59 blocking forwarders they carried as default interface methods — `Get`, `GetOrAdd`,
  `Set`, `TryAdd`, `Refresh`, `Remove`, `Contains`, `TimeToLive`, `ExpireTime`, the hash surface's
  `GetItem`, `GetCacheEntry`, `GetMetadata` and `SetMetadata`, and the set surface's `Add`, `Pop`,
  `Members`, `ContainsItem`, `Count`, `RemoveItem` and `RemoveItems` — now live on the new
  `CacheSyncExtensions`, `HashCacheSyncExtensions` and `SetCacheSyncExtensions` static classes
  (`SetCacheSyncExtensions` ships in `UiPath.Caching.Queue`). Each still blocks on the async member
  via `.AsTask().GetAwaiter().GetResult()`; nothing about the blocking behavior changed. `T` becomes a
  method type parameter inferred from the receiver, so call sites are unchanged, and they stay
  reachable through the concrete `Cache<T>` / `HashCache<T>` / `SetCache<T>` classes as well as the
  interfaces. `partial` comes off `ICache<T>`, `IHashCache<T>` and `ISetCache<T>`, which nothing else
  extends now, leaving all three as pure async contracts: an implementation writes only the members it
  actually implements, rather than inheriting blocking forwarders it could accidentally override.
- **BREAKING:** `CachePolicy? policy` is now a **required** parameter on every `ICache`,
  `IHashCache` and `ISetCache` member that takes one, along with the `expiration` / `setOption`
  parameters that precede it — the `= null` defaults are removed. `CacheExtensions` /
  `HashCacheExtensions` / `SetCacheExtensions` supply the short forms, so
  `cache.GetAsync<T>(key, token)` and `cache.SetAsync(key, value, expiration)` still
  compile; what no longer compiles is an interface call that relied on the defaults to skip the policy
  slot positionally. This is also what makes the extensions load-bearing rather than decorative: while
  the interface still declared `policy = null`, an applicable interface overload existed for every
  short call and instance members always beat extension members, so `cache.GetAsync<T>(key, token)`
  kept binding to the interface and the extension was never reached. With `policy` required, no
  interface overload is applicable to the short forms and there is exactly one way to spell "no
  policy". Implementations (`MultilayerCache`, `RedisCache`, their hash
  counterparts, `NullCache`, `NullHashCache`, `MultilayerSetCache`, `RedisSetCache`, `NullSetCache`)
  drop the defaults too, so behavior is identical whether the call goes through the interface or the
  concrete type. The typed `ICache<T>` / `IHashCache<T>` / `ISetCache<T>` façades are unchanged —
  they never had a `policy` parameter, since they resolve one at construction.
- **BREAKING:** `CacheKey.Equals` and `GetHashCode` are now ordinal rather than
  `InvariantCultureIgnoreCase`. Insensitive keys are still lowercased at construction, so the stored
  key and every comparison between insensitive keys are unchanged; what changes is that equality is
  now consistent with `GetHashCode` (the previous pairing could report two keys equal while hashing
  them into different buckets) and that keys built with `CacheKeyCasing.Sensitive` compare
  case-sensitively.
- **Dependency floors.** What a consumer's restore has to satisfy, taken from `Directory.Packages.props`
  rather than from memory — an earlier draft of this entry said 10.0.11 and left StackExchange.Redis out:

  | Package | 1.3.0 | 2.0.0 |
  |---|---|---|
  | `StackExchange.Redis` | 3.1.13 | 3.1.31 |
  | `Microsoft.Extensions.*` (`net10.0` group) | 10.0.10 | 10.0.12 |
  | `Microsoft.Extensions.Logging.Abstractions` (both TFMs) | 10.0.11 | 10.0.12 |

  The `net8.0` group is unchanged at 8.0.x. `UiPath.Caching.OpenTelemetry` references no OpenTelemetry
  package, so the 1.18.0 family this repository's samples moved to is a pin of the samples, not a floor
  on consumers; `OpenTelemetry.Instrumentation.StackExchangeRedis` only needs to be a version without an
  upper bound on StackExchange.Redis 3.x.
- **BREAKING (source, not data):** every cache now serializes through `ISerializerProxy<byte[]>`.
  `RedisCache`, `RedisHashCache`, `RedisSetCache`, the memory set tier and all four providers take
  `ISerializerProxy<byte[]>` in place of `ISerializerProxy<RedisValue>`, and the broadcast change
  token is built as `ChangeTokenFactory<byte[]>`. **No stored entry changes format and nothing needs
  migrating** — the default serializer emits exactly what `SystemJsonSerializerProxy` emitted.
  Consumers who pass these constructors a serializer directly, or who register a custom one, need a
  one-line type change; `AddCaching` now throws at startup if a leftover
  `ISerializerProxy<RedisValue>` registration is present, rather than ignoring it and silently
  falling back to JSON. The check runs whether or not `CacheOptions.Enabled` is set, so a disabled
  test profile reports the same leftover the production profile would.
- **Multi-key commands are checked against the Redis Cluster slot map before they run.** `GetAsync(CacheKey[])`, `GetCacheEntriesAsync`, the multi-key `SetAsync` and `RemoveAsync(CacheKey[])` each reach Redis as one command on one node, so a batch whose keys span slots is answered with an error, which the caches log and report as a miss: migrating an app onto a cluster turned a working batch read into a cache that never hits, with nothing thrown to say so. Each of those paths now compares the slots first and throws `CrossSlotKeysException`, naming the two keys that disagree and how to fix it. A non-clustered server maps every key to the same slot, so nothing changes off a cluster, and a disconnected cache skips the check and keeps answering from its own disconnected branch.
- **`ShardKeyEnabled` leaves a key that already carries a hash tag alone.** The shard strategy used
  to wrap every key in braces, so a caller who had placed its own `{tag}` in the key ended up with
  `app:s:{authz_{orgid}_groups_1}` — Redis hashes from the first `{` to the next `}`, so the tag was
  the accidental `authz_{orgid` rather than the org the caller asked for. A key with a valid hash tag
  (non-empty content between the first `{` and the next `}`) is now prefixed and left as-is, so the
  caller's tag picks the slot and multi-key commands land where the caller intended, given a brace-free prefix. Non-empty keys with no
  braces are wrapped exactly as before; keys whose braces form no valid tag were wrapped by this change too, and
  are refused outright by *A cache key that cannot carry a hash tag is refused rather than wrapped* later in this
  release. This relocates existing entries only for apps
  that run `ShardKeyEnabled: true` *and* put braces in their keys.

### Deprecated

- **`CacheOptions.ShardKeyEnabled`.** It wraps a brace-free cache key in a `{...}` hash tag so the slot follows
  the key rather than `AppShortName` and the differentiator. That changes *which* keys share a slot, not how
  evenly they spread: the tag becomes the whole key, unique per key just as the untagged key was, so it spreads no better, and
  it cannot make a multi-key batch land on one node. A key that already carries a valid `{tag}` is rendered
  identically on either setting, so the flag makes no difference to batching in either direction; a key whose
  braces form no valid tag is refused outright when it is set. What it does do is co-locate one key across every
  cache that renders through `DefaultRedisKeyStrategyFactory`, and across apps with a different `AppShortName` —
  neither of which anyone asked for. What does matter on a cluster is unconditional: a caller's own tag survives,
  and a cross-slot batch is refused with a message naming the two keys that disagree. The property is still read,
  because a deployment that set it would relocate every brace-free key if it stopped being honored; to batch
  across keys on a cluster, give the keys a shared hash tag yourself. All of this assumes `AppShortName`,
  `Separator` and the differentiator are brace-free, since braces there change which span Redis hashes.

### Removed

- **BREAKING:** `SystemJsonSerializerProxy` and the `ISerializerProxy<RedisValue>` registration.
  `SystemJsonByteSerializerProxy` (in `UiPath.Caching.Abstractions`) is the single default and writes
  the same bytes. The generic `ISerializerProxy<T>` interface itself is unchanged.
- **BREAKING:** `IEventFormatterProxy<T>.Decode(string)` and `EncodeAsString(T)`, both obsolete since
  the broadcast path moved to `ReadOnlyMemory<byte>` and both unused — nothing in the library called
  them and no implementation overrode the default bodies. Use `Decode(ReadOnlyMemory<byte>)` and
  `Encode(T)`.
- **BREAKING:** `CacheClock.DefaultDateTimeOffset()`, `CacheClock.ToTimeSpan(DateTimeOffset?)` and
  `CacheClock.ToTimeSpan(TimeSpan?)`. Nothing called them, and the first `ToTimeSpan` was another
  place a configured `TimeSpan.MaxValue` overflowed. `ToDateTimeOffset` is the conversion that remains,
  now as a `TimeProvider` extension.
- **BREAKING:** `CacheClock` itself. `System.TimeProvider` is the clock; nothing wrapped
  `Microsoft.Extensions.Internal.ISystemClock` any more, so the type had no job left.
- **BREAKING:** the per-options `Clock` properties: `ICacheOptions.Clock` and its implementations on
  `InMemoryCacheOptions`, `InMemoryRedisCacheOptions` and `RedisCacheOptions`, and
  `RedisConnectionOptions.Clock`. Time comes from the one `TimeProvider` in DI — see **Changed**. `MemoryCacheFactory`, `UiPathDistributedCache`, the provider constructors,
  `MultilayerCacheBase`, `RedisCacheBase`, `RedisProfiler` and `RedisStreamHealthMaintainer` take an
  `TimeProvider` instead of an `ISystemClock?` or nothing.
- **BREAKING:** the `[Obsolete]` options properties. The rename aliases `PrimaryMaxExpiration`,
  `PrimaryMaxExpirationDisconnected` and `UsePrimaryOnlyWhenDisconnected` on `IMultilayerCacheOptions`,
  `InMemoryCacheOptions` and `InMemoryRedisCacheOptions` — use `LocalMaxExpiration`,
  `LocalMaxExpirationDisconnected` and `UseLocalOnlyWhenDisconnected`, which they forwarded to — and
  `RedisConnectionOptions.ThreadPoolSocketManager`, a no-op since StackExchange.Redis 3.0. The binder
  skips a key it cannot place without a word, so a `PrimaryMaxExpiration` left in `appsettings.json`
  would not fail the build, startup or a log line — the L1 cap would simply be gone. The section-bound
  overloads (`AddMemory(sectionName)`, `AddInMemoryRedis(sectionName)`, `AddRedisConnection(sectionName)`
  and the `(sectionName, configure)` form) therefore **throw `InvalidOperationException` at registration**
  when one of the four removed keys is present under the section, naming the section, every offending key
  and its replacement. The check runs whether or not the provider is enabled, since a disabled profile is
  usually the non-production copy of one that is on elsewhere. The code-only overloads are not checked:
  the property no longer exists to assign.

### Fixed

- **The streams maintainer no longer depends on its quarantine hash sharing a Redis Cluster slot with the stream.**
  Two faults, one cause. The maintainer built its quarantine key by rendering a *prefix* through
  `IRedisKeyStrategy.GetRedisKey` and concatenating the stream key onto it, but that method renders a complete
  key: with `ShardKeyEnabled` the rendered prefix carried its own `{...}`, so every quarantine hash inherited one
  constant tag and all of them landed on a single slot. And `CheckEmptyStreamAsync` deleted the stream and its
  quarantine hash in one multi-key `KeyDelete`, which Redis Cluster answers with `CROSSSLOT` unless both keys hash
  to the same slot — so the empty-stream cleanup never completed on a cluster. The key is built in one call now,
  so it spreads with the stream key that names it, and the pair is deleted one command at a time. Co-locating them
  instead would not have been sound: the configured `IRedisKeyStrategy` and any connection key prefix both shape
  the key that reaches Redis, and either can put the two on different slots whatever the library composes. A
  trailing terminator keeps `CacheKey`'s trim — which runs even under sensitive casing — from collapsing two
  stream keys that differ only by surrounding whitespace. Quarantine entries written under the old key are
  orphaned. Most carry the TTL the maintainer attaches, `MaintainerQuarantineInterval` × 10, and expire on their
  own; one created after its stream's last expiry-attaching pass carries none — the transaction's empty `HashSet`
  creates no key for the adjacent `KeyExpire` to land on, and the per-group `HashSet` that does create the hash
  sets no expiry — and has to be deleted by hand.

- **Multi-key `RemoveAsync` honors its cancellation token again.** The `CacheKey[]` overload built
  each entry's options without the token, so an already-cancelled call did the work anyway and only
  noticed at the removal itself. It now forwards the token, matching the single-key overload. The
  rest of this change is build-warning cleanup with no behavior change: the periodic-timer loops in
  `CacheMemoryMonitor` and the stream health maintainer, and the planned-maintenance probe task, now
  say explicitly that they opt out of token propagation, each with the reason — disposal is what
  stops the loops, and the probe delegate must always run so its `finally` clears the in-progress
  flag. Test fakes moved off the obsolete `RedisServerException(string)` constructor.

- **Reserved Redis keyspaces are extensible across packages (#130).** `AddDistributedCache` used to
  compare `RedisKeyDifferentiator` against a hardcoded list of the core's Redis keyspaces, so a
  package layered on top — `UiPath.Caching.Queue`'s set cache on `"se"` — was invisible to it and a
  differentiator landing on those keys was accepted. Packages now declare the keyspaces they occupy
  through `IServiceCollection.ReserveRedisKeyspace` (`IReservedRedisKeyspace`); the core reserves its
  four and `AddQueueRedis` / `AddQueueInMemoryRedis` reserve `"se"`, whether or not that backing is
  enabled. `AddDistributedCache` reserves its own differentiator the same way, so one registry answers
  every case: the second party to claim a keyspace is rejected whichever it is, in either order, across
  separate `AddCaching` calls, and even when `CacheOptions.Enabled` is false — a collision is a
  configuration error rather than a runtime condition. Two packages claiming one keyspace is rejected
  too, where before the later reservation was silently dropped; a repeat by the same owner is still
  ignored. A keyspace, `RedisKeyDifferentiator` included, must be one segment of letters and digits, so
  none can span segments under a punctuation separator; `CacheOptions.Separator` may itself be
  alphanumeric, so one keyspace nesting inside another under the configured separator is rejected when the
  options resolve. The resolution-time probe that guards a custom `IRedisKeyStrategyFactory` enumerates the
  same reservations, skipping any the factory refuses to build a key for, and the default
  differentiator is checked too in case a package reserves it.
- **Stale endpoint detection works under the default `allowAdmin=false`.** The membership check
  issued `CLUSTER NODES`, which StackExchange.Redis refuses client-side unless admin mode is on, so on
  a default connection every scan recorded a `RedisCommandException` and never reconnected. The scan
  now refreshes the client's own cluster topology (`IConnectionMultiplexer.ConfigureAsync`, whose
  `CLUSTER NODES` is an internal call) and reads the `ClusterConfiguration` it records on the
  configured endpoints, judging only once the refresh has replaced it. When a refreshed node has none
  on three consecutive refreshes — a non-cluster server, or a Redis user that may not run
  `CLUSTER NODES` — the scan emits one `Redis.StaleEndpointScanDisabled` event and stops, instead of
  reporting the same failure every interval. A down node the topology still lists is re-checked only
  once per threshold and reported once through `Redis.StaleEndpointStillAMember`; a refresh that keeps
  throwing backs off exponentially, up to an hour between attempts.
- **`RefreshAsync` on Redis reported nothing.** Both Redis caches sent their standalone
  `KEYEXPIRE`/`PERSIST` fire-and-forget, so the call returned `false` whether the refresh succeeded, failed
  or the key did not exist, the server's reply was never seen — a rejected command was neither logged nor
  retried by the resilience pipeline — and telemetry recorded every refresh as unsuccessful. Setting
  `RedisCacheOptions.AwaitRefresh` makes the result meaningful; the default is unchanged, so existing
  callers see the previous behavior until they opt in. The fire-and-forget flags inside the write
  transactions are untouched: those replies are discarded, but the transaction itself is awaited.
- **`AddCaching(IConfigurationSection)` never bound `CacheOptions`.** The overload passed its options
  binder positionally, so it landed on the `configure` parameter and type-checked as
  `Action<ICachingBuilder>` — leaving `configureOptions` null, the section unread, and the config bound
  onto the builder object instead. Every `CacheOptions` value supplied through that entry point was
  silently ignored; `Enabled`, `AppShortName`, `KeyCasing` and the rest now take effect, which changes
  behavior for anyone who was unknowingly running on the defaults.
### Documentation

- New recipe [`conditional-add.md`](docs/recipes/conditional-add.md) — claiming a key exactly once with
  `TryAddAsync`, why check-then-set is not equivalent, and when to reach for `IDistributedLock`
  instead. `interfaces.md` documents the member on both cache surfaces with a per-provider table of
  who arbitrates and how far exclusion reaches; `concepts.md` places it next to the two lock
  abstractions, whose goal is reducing redundant work rather than a decision the caller can branch on.
  The recipe's worked example is a daily digest rather than a payment capture, and says why: a claim
  marker records that someone *started*, never that anyone finished, so an operation that must
  eventually happen needs a recorded outcome instead. Both documents also state plainly that the
  ambiguity in `false` is not recoverable — a serialization or command failure returns `false` with
  the connection snapshot still healthy — rather than pointing at `IConnectionState` as an escape
  hatch, and both explain why the `NX` write is safe to retry where `SPOP` is not.
- New `IConnectionState` section in `interfaces.md`, a public type that was documented nowhere (and
  that the `TryAddAsync` guidance linked to through an anchor resolving to `IDistributedLock`). It is
  described as what it is — a cache-health snapshot for probes, metrics and backoff — not as a way to
  explain a negative result.
- Corrected `interfaces.md`, which described the `IHashCache<T>.SetAsync(…, HashCacheEntryOptions, …)`
  overload as offering "conditional set, individual field TTL". `HashCacheEntryOptions` carries
  neither: `HashCacheSetOption` selects write *scope* (`HashReplace` merges fields, `KeyReplace` drops
  the key first), and there is no per-field TTL.

## [1.3.0] - 2026-08-19

### Added

- **Batch `GetOrAddAsync` with caller state.** `ICache`, `ICache<T>` and `Cache<T>` gained multi-key
  `GetOrAddAsync` overloads that pair each key with an opaque caller state (`TState`) — a database id,
  a request object, whatever identifies the entry in the caller's own vocabulary. The generator is
  invoked at most once on the calling path, receiving only the states of the entries that missed every
  cache layer, never the keys; results come back keyed by state, one entry per distinct requested
  state, in first-occurrence order. Cache operations de-duplicate by `CacheKey` (one probe, one write
  per distinct key); results de-duplicate by state — when two states share a key the generator is
  asked once, about the first state seen for that key, and the value is reported under both. A state
  the generator omits is returned as `default(T)` and left uncached, so the next call retries the
  source. A caller whose keys are their own identity pairs each key with
  itself (`TState = CacheKey`); the blocking `GetOrAdd` facade on `ICache<T>` accepts `CacheKey[]`
  directly and does that pairing for you. On `MultilayerCache` the generator call is guarded by
  a single composite lock derived from the missing key set, and proactive rehydration of hit keys is
  coalesced into one background call that locks per key, so overlapping aging sets on different
  nodes refresh each shared key once. Added to `ICache` as default interface methods, so existing
  `ICache` implementations keep compiling; the `ICache<T>` overloads are **abstract** — see the
  breaking note under **Changed**.
- **`InMemoryRedisCacheOptions.BroadcastEnable`** (default `true`) turns cross-node L1 invalidation off for the `InMemoryRedis` provider alone, so L1+L2 tiering can be used without broadcast traffic. Intended for single-node deployments, where cross-node invalidation buys nothing, and for Redis-compatible backends whose Streams support does not cover `XREADGROUP`. When `false` the provider gets `NullTopicFactory` / `NullChangeTokenFactory` / `NullCacheEventFactory`, mirroring what `InMemoryCacheProvider` already did for `InMemoryCacheOptions.BroadcastEnable`. The flag can only narrow `CacheOptions.BroadcastEnabled`, never widen it; note its default is the opposite of the `InMemory` equivalent, which is opt-in. ([#103](https://github.com/UiPath/dotnet-caching/issues/103))

### Changed

- **BREAKING:** `ICache<T>` gains three **abstract** multi-key `GetOrAddAsync` members. They could not
  ship as default interface methods: `ICache<T>` has no `GetCacheEntriesAsync`, so a default body
  could not tell a miss from a cached null. This is **source- and binary-breaking** for any
  hand-written `ICache<T>` implementation (test fakes, typically) — source-breaking because such a
  type no longer compiles until the members are added, and binary-breaking because an already-compiled
  assembly implementing `ICache<T>` throws `TypeLoadException` when loaded against the new
  `UiPath.Caching.Abstractions`, with no recompile involved. Consumers that pick the new abstractions
  up transitively must rebuild, not just restore. The `ICache` overloads are default interface
  methods, so `ICache` implementations are unaffected.

### Fixed

- The Redis Streams fetch loop no longer hammers a server that does not implement `XREADGROUP`. It previously re-issued the command and logged `Fetch events loop error` once per `PollInterval` (250 ms by default) forever. The unsupported-command case is now reported once at `Critical` with the available remedies, then retried every 30 s; a successful fetch lifts the quarantine and logs recovery, and a connection-restored/reconnected event wakes the loop early so recovery does not wait out the backoff. Recovery does not depend on those events: with the connection monitor off (the default) the timed retry still gets there. Other consecutive fetch failures now back off exponentially from `PollInterval` up to 30 s instead of retrying at the poll rate. ([#103](https://github.com/UiPath/dotnet-caching/issues/103))
- **`CacheOptions.BroadcastEnabled` now actually disables broadcast.** It was read only by `RedisStreamHealthMaintainer`, so setting it through the `AddCaching` options lambda stopped the maintainer while the Streams fetch loop kept running, despite sharing a name with the configuration key that does perform the real opt-out. `TopicFactory` now resolves every topic to `NullTopicProvider` and reports no provider names when the flag is `false`. ([#103](https://github.com/UiPath/dotnet-caching/issues/103))

### Documentation

- `concepts.md` now states that `AddInMemoryRedis()` wires broadcast internally and that a code-only `AddBroadcast(enabled: false)` does not stick, and links to the broadcast how-to. The how-to gains a section on disabling broadcast for `InMemoryRedis` alone and a troubleshooting entry for `ERR unknown command` against Redis-compatible backends. ([#103](https://github.com/UiPath/dotnet-caching/issues/103))

## [1.2.0] - 2026-08-04

### Added

- Set caches in the `UiPath.Caching.Queue` package gained **`InMemory` and `InMemoryRedis` backings** alongside Redis, via a provider model that mirrors the core cache. New per-backing registrations `AddQueueMemory` / `AddQueueRedis` / `AddQueueInMemoryRedis` on `ICachingBuilder` (each with a config-section overload binding the same `KnownCacheProviderNames` sections the core providers use); a new `IQueueCacheProvider` (one per backing — `InMemoryQueueCacheProvider` / `RedisQueueCacheProvider` / `InMemoryRedisQueueCacheProvider`); and `QueueCacheFactory` now selects a provider by name via `CacheOptions.DefaultCache` (or an explicit name, falling back to the default then `NullSetCache`), and is `IDisposable` with `AddProvider` — exactly like `ICacheFactory`. The `InMemoryRedis` backing is a multilayer set cache: a local in-process snapshot (L1) over the Redis set cache (L2), with the same connection-monitor / local-only-when-disconnected behavior as the core `InMemoryRedis` cache. New options `InMemoryQueueCacheOptions` / `InMemoryRedisQueueCacheOptions` (shared by all collection kinds of a backing, like `InMemoryCacheOptions`) and `RedisSetCacheOptions.Enabled`.

### Changed

- Bumped the OpenTelemetry package family from 1.16.0 to 1.17.0 (`OpenTelemetry`, `OpenTelemetry.Exporter.OpenTelemetryProtocol`, `OpenTelemetry.Exporter.Console`, `OpenTelemetry.Extensions.Hosting`, `OpenTelemetry.Instrumentation.AspNetCore`, `OpenTelemetry.Instrumentation.Http`, `OpenTelemetry.Instrumentation.Runtime`, and `OpenTelemetry.Instrumentation.StackExchangeRedis` 1.16.0-beta.1 → 1.17.0-beta.1). Bumped as one set so the family stays version-consistent.
- **BREAKING:** `SetCacheCollectionExtensions` and its `AddRedisSetCache` overloads (both `IServiceCollection` and `ICachingBuilder`) are removed. Register the Redis set cache via `AddCaching(... builder.AddQueueRedis())` (same `RedisSetCacheOptions`, same behavior). Registration now always goes through the `ICachingBuilder`, which guarantees the core caching services are present and honors the builder's `Enabled` flag. (`AddRedisSetCache` shipped only in 1.1.0.)
- **BREAKING:** the parameterless `IQueueCacheFactory.CreateSetCache()` / `QueueCacheFactory.CreateSetCache()` members and the parameterless `CreateSetCache<T>(this IQueueCacheFactory)` extension are removed in favor of a single `CreateSetCache(string? providerName = null)`, exactly like `ICacheFactory.CreateCache`. Source-compatible (`factory.CreateSetCache()` still compiles and means "default provider"), but binary-breaking — recompile against the new package. (Shipped only in 1.1.0.)
- **BREAKING:** the `QueueCacheFactory(ISetCache)` constructor is removed — the factory is provider-based only, like `CacheFactory`. To pin a fixed `ISetCache` (e.g. in tests), register it through a stub `IQueueCacheProvider` and point `CacheOptions.DefaultCache` at its name. (Shipped only in 1.1.0.)

## [1.1.0] - 2026-07-17

### Added

- `RedisCollectionExtensions.AddRedisConfigurationOptionsProvider(this ICachingBuilder, Func<IServiceProvider, IRedisConfigurationOptionsProvider>)` — registers a custom `IRedisConfigurationOptionsProvider` via a factory delegate, replacing the default `RedisConfigurationOptionsProvider`. Order-independent (uses `Replace`), so it can be called before or after `AddRedisConnection` and the supplied factory always wins. Previously a custom provider required manually pre-registering it so the `TryAdd` default backed off.

### Changed

- Bumped `StackExchange.Redis` from 2.10.1 to 2.13.17 (latest 2.x), the first step of the staged upgrade toward 3.0. No public API or runtime behavior change.
- Bumped `Microsoft.Extensions.Logging.Abstractions` on `net8.0` from 8.0.3 to 10.0.10 (matching the `net10.0` pin). Prerequisite for `StackExchange.Redis` 3.0, which requires `>= 10.0.5`; `net8.0` consumers now transitively resolve the 10.x abstractions package (compatible — it targets net8.0).
- Bumped `StackExchange.Redis` from 2.13.17 to 3.0.17. 3.0 is an internal IO-core rewrite that mirrors 2.13.17's public API, so there is no public API change here. The live hang-detection and profiling reflection paths were verified against a real Redis on both target frameworks.
- **Obsolete:** `RedisConnectionOptions.ThreadPoolSocketManager` no longer has any effect and is marked `[Obsolete]`. StackExchange.Redis 3.0 removed `SocketManager` (its IO core no longer uses one), so the setting is now a no-op; it will be removed in a future major release.

### Performance

- Serialization now stays on UTF-8 bytes end-to-end instead of round-tripping through UTF-16 `string`s. JSON is UTF-8 on the wire, so the string hop was a pure allocation + transcode on every read/write. Measured with BenchmarkDotNet (`SerializerBenchmark`), this roughly **halves allocations** on the serialize/deserialize paths (e.g. large-payload deserialize `1,385,629 B → 607,714 B`, serialize `778,689 B → 389,660 B`) with equal-or-better throughput. No public API changes.
  - `SystemJsonSerializerProxy` (the default proxy shared by `RedisCache`, `RedisHashCache`, `RedisSetCache`, `RedisCacheProvider`) serializes via `JsonSerializer.SerializeToUtf8Bytes` and deserializes from the `RedisValue` payload as `ReadOnlySpan<byte>`. The benchmark also measured a `ReadOnlySequence<byte>`/`Utf8JsonReader` variant; it allocated identically to the span path but was slower for these (single-segment) payloads, so the span path was chosen.
  - `CacheEventFormatter.Encode` uses `SerializeToUtf8Bytes` (dropping the intermediate string + `Encoding.UTF8.GetBytes`); the Redis broadcast publish paths (`RedisPubSubTopic`, `RedisStreamsTopic`) publish the encoded bytes as a `RedisValue` directly instead of via `EncodeAsString`; and the subscribe paths (`RedisPubSubSubjectWriter`, `RedisStreamSubjectWriter`) decode from the `RedisValue` bytes instead of `value.ToString()`.
  - Wire format is unchanged everywhere — values written by the previous string paths still deserialize.

### Deprecated

- `IEventFormatterProxy<T>.Decode(string)` and `IEventFormatterProxy<T>.EncodeAsString(T)` are marked `[Obsolete]`. They forced a UTF-16 transcode and are no longer used by the library; use the byte-based `Decode(ReadOnlyMemory<byte>)` / `Encode(T)` instead.

## [1.0.1] - 2026-07-15

### Changed

- Repository extracted from `UiPath/ServiceCommon` to the public `UiPath/dotnet-caching` repository under the MIT license. PackageIds are renamed `UiPath.Platform.Caching.*` → `UiPath.Caching.*` at the first nuget.org release.
- **BREAKING:** `IConnectionMultiplexerFactory` is now async-only — the synchronous `Create(ConfigurationOptions)` member is removed and `CreateAsync(ConfigurationOptions, CancellationToken)` is the sole member. Custom factory implementors must implement `CreateAsync`. `RedisConnector` now caches the connection as `Lazy<Task<IConnectionMultiplexer>>` (one shared creation for async warm-up and sync first-use, with faulted-task self-heal), `IsConnected`/`GetEndPoints` are non-blocking snapshots (never block or throw), and `RedisPlannedMaintenance` is an `IHostedService` that connects/subscribes off the startup critical path with bounded retry + warning logging and deterministic shutdown.

### Added

- `UiPath.Caching.Azure` package + `ICachingBuilder.AddAzureEntraAuthentication(...)` — Microsoft Entra ID authentication for Azure Managed Redis. The core stays Azure-free via a new async extension point `IRedisConnectionConfigurator` (in `UiPath.Caching`), applied to the `ConfigurationOptions` once per connect (before `IConnectionMultiplexerFactory`); the Azure package implements it through `Microsoft.Azure.StackExchangeRedis`, which owns automatic token refresh. External apps implement `IRedisConnectionConfigurator` for other schemes (AWS IAM, custom tokens) with no core change. With no configurator registered, behavior is unchanged. `IRedisConnector` gains a `ConnectAsync` warm-up as a default-interface method (existing implementors unaffected). Entra connections default to TLS (`AzureEntraOptions.RequireSsl`) and RESP3 (`AzureEntraOptions.RequireResp3`) so pub/sub survives token rotation. Credential selection: an explicit `Credential`, else `ManagedIdentityCredential` from `ManagedIdentityOptions` when set (its `ManagedIdentityId` — set on `ManagedIdentityCredentialOptions` at construction — chooses the identity, defaulting to system-assigned; sovereign-cloud `AuthorityHost` supported here), else a user-assigned `ManagedIdentityCredential` from a non-empty `ManagedIdentityClientId`, else `DefaultAzureCredential`. `ManagedIdentityOptions` takes precedence over `ManagedIdentityClientId`; to combine a user-assigned identity with custom options, construct `ManagedIdentityOptions` with `ManagedIdentityId.FromUserAssignedClientId(clientId)`.
- `RedisConnectionOptions.WarmUpOnStart` (default `false`) — opt-in hosted-service warm-up that establishes the Redis connection at host startup (running any registered `IRedisConnectionConfigurator`s); best-effort, never blocks or fails startup. Left `false`, the connection is established lazily on first cache use. `RedisConnectionOptions.PlannedMaintenanceConnectionRetryCount` (default `5`) / `PlannedMaintenanceConnectionRetryDelay` (default `5s`, negative/zero clamped to `1s`) tune the planned-maintenance subscription's background retry.

- The hit/miss metric (`Caching.Stats.Hits`/`Misses`) is now emitted **once per read operation** with a `Keys` dimension carrying the number of keys in the operation (a batch's outcome is hit when any key hit). A multi-key `MGET` no longer fans out into one elapsed-time sample per key, which would skew the metric's latency distribution by batch size. Every hit/miss metric carries the `Keys` dimension (`1` for single-key and non-read operations such as writes/deletes/TTL, the batch size for multi-key reads and bulk set/remove) so the dimension is consistent across the metric name and group-by-`Keys` queries don't bucket operations into a null dimension.
- `RedisCacheOptions.KeyReadTelemetryEnabled` (default `false`) — opt-in per-key read attribution for `RedisCache` and `RedisHashCache`. When enabled, the read paths additionally emit a dependency **per key** with `type = "Redis"`, the Redis key in `data`, hit/miss carried by `resultCode` (`Hit`/`Miss`) plus an `Outcome` property, `Provider`/`Method`/`Type` properties, and a `BatchId` shared by all keys of one operation so the keys read together can be correlated (`summarize by BatchId` — a `Guid` minted per operation, since neither Redis nor StackExchange.Redis exposes a transaction id). The dependency's `success` is always `true` (a cache miss is not a failure, and `type = "Redis"` is shared with the profiler's dependency telemetry, so misses must not skew dependency-failure dashboards). For `RedisHashCache` it is **one dependency per hash key** (not per field) — an HGETALL on a hash with thousands of fields must not fan out into thousands of telemetry items — so `data` is the hash key and the field set is not enumerated. It lands in the same `dependencies` table the Redis profiler uses, so existing key-level KQL keeps working — restoring the "which keys are being read" attribution the profiler can no longer provide once batched reads are bundled into a single `MULTI`/`EXEC` transaction (the keys are no longer visible on the wire). It is opt-in because raw keys are high-cardinality. Surfaced through two new `ITelemetryOperation` members — `Track(bool hit, int keyCount)` (per-operation hit/miss metric with key count) and `TrackKeyReads((string Key, bool Hit)[] reads)` (opt-in per-key dependencies sharing a `BatchId`) — implemented by `TelemetryOperation` and no-op'd by `NullTelemetryOperation`. The per-key dependency's start time is captured at operation start (not at emit time).
- `IQueueCacheFactory` / `QueueCacheFactory` (+ `QueueCacheFactoryExtensions.CreateSetCache<T>()`) in `UiPath.Platform.Caching.Queue` — a dedicated set-cache factory that lets you create a typed set the same ergonomic way you create a cache: `queueCacheFactory.CreateSetCache<T>()`. It mirrors `CacheFactory.CreateCache` / `CacheFactoryExtensions.CreateCache<T>` for Redis sets. It is a separate factory (not a method on `ICacheFactory`) because the entire set implementation lives in the optional `Caching.Queue` package, which is downstream of `ICacheFactory` in `Caching.Abstractions` — so `ICacheFactory` cannot reference `ISetCache`. `QueueCacheFactory` hands out the singleton `ISetCache` registered by `AddRedisSetCache` (sets have a single Redis backing); `CreateSetCache<T>()` wraps it in `SetCache<T>` with no policy factory, exactly like `CreateCache<T>` (the underlying `RedisSetCache` still applies the global default policy). Registered automatically by `AddRedisSetCache`; inject `IQueueCacheFactory` where you need sets.
- `NullQueueCacheFactory` (in `UiPath.Caching`) — a no-op `IQueueCacheFactory` whose `CreateSetCache()` returns the singleton `NullSetCache.Instance`. `AddRedisSetCache` now registers `NullSetCache`, `NullQueueCacheFactory`, and `SetCache<>` when caching is disabled (`ICachingBuilder.Enabled == false`), mirroring how the core cache degrades to no-ops. Previously the disabled branch registered nothing, so any service depending on `ISetCache` / `IQueueCacheFactory` failed to resolve (and `ValidateOnBuild` threw) when caching was turned off; dependents now construct against the null set cache instead.
- `IResiliencePipelineProvider` — a name-based factory (`IResiliencePipeline Get(string? name)`) that replaces `IResiliencePipelineHolder`. It builds and caches a `ResiliencePipelineWrapper` for any **registered** name on first use, and returns a noop `EmptyResiliencePipeline` for a null/empty/unregistered name, so every component resolves the pipeline it needs through DI instead of receiving a fixed holder. The default registration is `EmptyResiliencePipelineProvider.Instance` (all-noop); `AddResilienceStrategies` registers the real `ResiliencePipelineProvider`. **BREAKING:** `IResiliencePipelineHolder` / `ResiliencePipelineHolder` are removed in favor of `IResiliencePipelineProvider`; the cache and topic components now take an `IResiliencePipelineProvider` constructor parameter. Consumers using the shipped DI wiring are unaffected; direct callers must pass the provider (use `EmptyResiliencePipelineProvider.Instance` to opt out of resilience).
- `CachingBuilderExtensions.AddResiliencePipeline(name, Action<ResiliencePoliciesOptions>)` — registers a named resilience pipeline, where `name` is the scope passed to `IResiliencePipelineProvider.Get(name)`. Each name gets its own `ResiliencePoliciesOptions` (resolved via `IOptionsMonitor` named options), so different scopes can carry different retry/timeout/circuit-breaker settings. `AddResilienceStrategies` predefines `ResiliencePipelineNames.Read` and `Write` from the base configuration; consumers can add new pipelines or retune the built-ins. Only registered names resolve to a real pipeline. The `ResiliencePipelineFactory` constructor now takes `IOptionsMonitor<ResiliencePoliciesOptions>` instead of `IOptions<ResiliencePoliciesOptions>` so it can resolve per-scope options; `Create<TResult>` selects the options for its scope via `optionsMonitor.Get(scope)`.
- `RedisSetCacheOptions.ResilienceKeyName` — the name of the resilience pipeline used for the **destructive-read** `SPOP` operations behind `RedisSetCache.PopAsync` (both overloads). The pipeline is resolved generically via `IResiliencePipelineProvider.Get(ResilienceKeyName)`, so a consumer who needs special handling for non-idempotent commands (e.g. a no-retry pipeline — a retry after a lost response would re-run `SPOP` server-side and silently drop members the first attempt already popped) registers their own scope and points `ResilienceKeyName` at it. When `ResilienceKeyName` is null/empty (the default), pops run with no resilience pipeline (`EmptyResiliencePipeline`), i.e. **at-most-once** with no retry. Wire it via `AddRedisSetCache(opt => opt.ResilienceKeyName = "...")`. The idempotent read/write operations continue to use the `Read` / `Write` pipelines.
- `ICachingTelemetryProvider` is now span-based: `TrackDependency`, `TrackEvent`, `TrackException`, and `TrackMetric` take `ReadOnlySpan<KeyValuePair<string, string>>` / `ReadOnlySpan<KeyValuePair<string, double>>` instead of `IDictionary`. `NullTelemetryProvider` is span-aware as a true no-op (zero allocation when telemetry is disabled). `CachingTelemetryProvider` (the adapter to `UiPath.Platform.Telemetry.ITelemetryProvider`) materializes the span once at the boundary via `TelemetryTags.ToDictionaryOrNull` to forward to the dict-based upstream. All hot-path call sites in `Caching.Runtime` migrated to span — cold-miss `RedisDistributedLock` events, Redis connection/maintenance events, memory-cache setter failure events, and stream subject writer events no longer allocate a tag dictionary at the call site.
- `ICache.GetCacheEntryAsync<T>` and `ICache.GetCacheEntriesAsync<T>` — bundled GET + TTL reads. Implementations may fetch the value and its remote expiration in a single network round-trip; `RedisCache` uses a `MULTI`/`EXEC` transaction (mirroring the hash-cache pattern).
- `RedisStreamsTopic` supports an optional Pub/Sub notify doorbell (`NotifyEnabled`) that drops publish-to-deliver latency from the poll interval to network RTT, while preserving stream durability and consumer-group semantics. Channel name defaults to the stream's Redis key joined with `NotifyChannelName` (default `"notify"`) using the same `CacheOptions.Separator` as the rest of the key scheme. Set `NotifyShardedPubSub = true` to use sharded Pub/Sub (`SPUBLISH`/`SSUBSCRIBE`, requires Redis 7.0+) so the doorbell does not fan out across cluster nodes; the sharded strategy wraps the stream key as a Redis Cluster hash tag (or inherits an existing one) so the channel and stream share the same slot — `XADD` and `SPUBLISH` go to the same node. Otherwise regular `PUBLISH`/`SUBSCRIBE` is used. Override the channel entirely via `NotifyChannelStrategy`. Pub/Sub is best-effort — the existing poll continues to run as a safety net.
- Single-flight locking on `MultilayerCache.GetOrAddAsync` / `MultilayerHashCache.GetOrAddAsync` via two new abstractions: `ILocalLock` (in-process serialization per cache key, default impl `AsyncKeyedLocalLock` backed by `AsyncKeyedLock`) and `IDistributedLock` (cross-process coordination, default impl `RedisDistributedLock` using `LockTakeAsync`/`LockReleaseAsync` with a `SourceUri`-prefixed token). Both are layered behind double-checked reads so a single generator runs per key on cache miss; lock-take failures fall back to a no-op disposable so a Redis outage degrades to thundering-herd behavior rather than stalling. New options on `IMultilayerCacheOptions`: `LocalLockEnabled`, `DistributedLockEnabled`, `DistributedLockTimeout` (default 500 ms), `DistributedLockExpiry` (default 5 s), `LockKeyStrategy` (default appends `:lck`). New options on `CacheOptions`: `LocalLockPoolSize` (default 100), `LocalLockPoolInitialFill` (default 10). Wire via `AddLocalLock()` / `AddRedisDistributedLock()` on `ICachingBuilder`; `AddMemory` and `AddInMemoryRedis` register them automatically. `CachingBuilder.Complete` registers `NullLocalLock` / `NullDistributedLock` as singletons via `TryAddSingleton`, so providers that do not register a lock get a safe no-op. Direct (non-DI) callers can also pass `NullLocalLock.Instance` / `NullDistributedLock.Instance` (both `public`) to opt out of locking.

### Changed

- **BREAKING:** `ITelemetryOperation` gains two members — `Track(bool hit, int keyCount)` (per-operation hit/miss metric carrying the key count) and `TrackKeyReads((string Key, bool Hit)[] reads)` (opt-in per-key dependencies). External implementers of `ITelemetryOperation` must add them; the shipped implementations (`TelemetryOperation`, `NullTelemetryOperation`) already do. `TrackKeyReads` is invoked only when `RedisCacheOptions.KeyReadTelemetryEnabled` is enabled; the keyless `Track(bool)` path is unchanged for existing consumers.
- `MultilayerCache` and `MultilayerHashCache` no longer issue a separate `ExpireTimeAsync` call after a cache-miss read. They now use the bundled `ICacheEntry.Expiration` returned by the inner cache. For Redis-backed multilayer caches this collapses N + 1 sequential commands to one transaction (one round-trip, one `EXEC` dependency in telemetry) when fetching N keys, eliminating per-key `PTTL`/`EXPIRETIME` traffic on the read path. Public APIs are unchanged.
- **BREAKING:** `ICachingBuilder.RegisterOnCompleteCallback(Action<ICachingBuilder>)` is replaced by `RegisterOnCompleteCallback(object key, Action<ICachingBuilder>)`. `CachingBuilder` keeps a per-builder set of seen keys and ignores re-registrations against an already-seen key on the same instance. Callers should pass a deterministic key (typically `typeof(YourExtensionsClass)`).
- **BREAKING:** `Caching.Polly.CachingBuilderExtensions.ConfigureTelemetry(this ICachingBuilder, bool, Action<TelemetryOptions>?)` is removed. Telemetry is now configured exclusively through `AddResilienceStrategies(..., configureTelemetryOptions: ...)` and `ResiliencePoliciesOptions.TelemetryEnabled`, which flow through `IOptions<TelemetryOptions>` / `IOptions<ResiliencePoliciesOptions>` per-container instead of process-static fields.
- **BREAKING:** `MultilayerCache` and `MultilayerHashCache` constructors take two new required parameters — `ILocalLock localLock` and `IDistributedLock distributedLock` — inserted before `ILogger logger` (now the last parameter). Apps using the built-in DI extensions (`AddMemory`, `AddInMemoryRedis`) are wired automatically through the new `AddLocalLock()` / `AddRedisDistributedLock()` registrations. Callers that instantiate these caches directly must pass both arguments; use the now-public `NullLocalLock.Instance` / `NullDistributedLock.Instance` to opt out (or resolve `ILocalLock` / `IDistributedLock` from DI). No overload was added on purpose so the breakage is loud rather than silent.
- **BREAKING:** `InMemoryCacheProvider` and `InMemoryRedisCacheProvider` constructors take new **required** parameters for the lock services — `ILocalLock` on the former, `ILocalLock` + `IDistributedLock` on the latter. Same rationale as the multi-layer cache ctors: DI users are unaffected (`CachingBuilder.Complete` `TryAddSingleton`-registers `NullLocalLock` / `NullDistributedLock`), but direct callers must now pass them explicitly. The previous optional / nullable parameter shape was rejected because it preserves source compatibility while still binary-breaking, which is the worst combination — silent for source readers, loud for production consumers.
- **BREAKING:** `IMultilayerCacheOptions` gains five lock-related members — `LocalLockEnabled`, `DistributedLockEnabled`, `DistributedLockTimeout`, `DistributedLockExpiry`, `LockKeyStrategy`. External types that implement this interface (rather than deriving from `InMemoryRedisCacheOptions` / `InMemoryCacheOptions`) must add the new properties; default interface implementations were avoided so missing storage cannot silently drop user-set values.
- **BREAKING:** `ICachingTelemetryProvider`'s `TrackDependency` / `TrackEvent` / `TrackException` / `TrackMetric` members no longer take `IDictionary<string, string>?` / `IDictionary<string, double>?` — they now take `ReadOnlySpan<KeyValuePair<string, string>>` / `ReadOnlySpan<KeyValuePair<string, double>>`. The dict-based members are removed from the interface entirely. The members carry empty default interface bodies (no-op) so that proxy-based mocking frameworks (NSubstitute / Castle.DynamicProxy) can build proxies for the interface — those frameworks cannot generate valid IL for abstract methods with ref-struct parameters. **External implementers must override the span methods** to do real work; relying on a previous dict-based implementation will silently drop telemetry because the dict members are no longer part of the interface contract. Migration: implement the four span methods directly; for callers building tag bags dynamically, use `List<KeyValuePair<string, string>>` plus `CollectionsMarshal.AsSpan(list)`, or convert an existing dictionary via `dict.ToArray()`.

### Fixed

- `RedisCache.GetCacheEntryAsync` / `GetCacheEntriesAsync` and `RedisHashCache.GetCacheEntryAsync` now pass `CommandFlags.PreferReplica` to `transaction.ExecuteAsync(...)`, so the bundled GET + TTL transaction actually routes to a replica. SE.Redis ignores the flag set on inner queued commands when picking a server for the transaction; without an explicit flag on `ExecuteAsync` the read landed on the master. These read paths now also use the `_read` resilience pipeline instead of `_write`.
- Bulk write transactions in `RedisCache.SetAsync(KeyValuePair<>[])` and `RedisHashCache` Set/Refresh paths now pass `CommandFlags.DemandMaster` to `transaction.ExecuteAsync(...)` for symmetry with the read fix and to make the master-only routing intent explicit (inner-command flags do not propagate to transaction routing in SE.Redis).
- `AddInMemoryRedis` and `AddResilienceStrategies` no longer use a process-static `_callbackRegistered` flag to gate their on-complete callback. The static guard silently broke L1 invalidation / resilience pipelines for any second host wired up in the same process: only the first builder's callback ever ran, leaving subsequent builders with `NullChangeTokenFactory` and `EmptyResiliencePipelineProvider.Instance`. Both extensions now register their callbacks against a deterministic per-extension key (e.g., `typeof(InMemoryRedisCollectionExtensions)` / `typeof(CachingBuilderExtensions)`) via the keyed `RegisterOnCompleteCallback` overload.
- `AddResilienceStrategies` no longer stores telemetry enable/config in process-static fields. `IResiliencePipelineFactory` now resolves `IOptions<TelemetryOptions>` and `IOptions<ResiliencePoliciesOptions>` from its own container, so two hosts in the same process keep independent telemetry settings. Previously the second `AddResilienceStrategies` call would silently overwrite the first host's telemetry configuration (the factory singleton read the statics at resolution time, not at registration time).

### Documentation

- Restructured `docs/` into a layered surface: `quickstart.md`, `concepts.md`, `how-to/`, `recipes/`, `reference/`. `docs/basics.md`, `docs/advanced-usage.md`, and `docs/telemetry.md` are removed; their content is migrated. See `docs/index.md` for the decision tree.
- `Sample.AspNetCore/appsettings.all.json` now lists every binding-visible option on every shipped options class with shipped defaults. Verified by `Caching.Tests/AppSettingsAllJsonBindingTests.cs`.

