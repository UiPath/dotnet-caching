# Routing between an existing Redis client and the library

`UiPath.Caching.Migration` lets an application move a cache group between its existing Redis client (the source) and UiPath.Caching, and back, on any call, with both clients reading and writing the same Redis keys and bytes. One local tier per node serves both paths, and every write, remove and clear tells the other nodes.

## Register

```csharp
using UiPath.Caching.Config;
using UiPath.Caching.Migration;

services.AddCaching(configuration, b => b.AddRedisConnection());   // the application's own stack, with its connector

services.AddCachingRouter(configuration, router => router
    .Add(new RouterCacheRegistration<Folders>
    {
        Name = "folders",
        Group = "navigation",
        Source = new FoldersSource(oldClient),          // your ISourceCache<Folders>
        RedisKey = key => $"n:folders,c:{key}",         // the exact key text the old client uses
        LocalCap = TimeSpan.FromSeconds(30),            // zero: no local copy
        DefaultExpiry = TimeSpan.FromHours(1),
    })
    .UseFlags((key, defaultValue, token) => flags.GetStringAsync(key, defaultValue, token)) // bypass and library path from one getter; see below
    .UseEnvelope(new OldEnvelopeSerializer()));         // optional: ISerializerProxy<byte[]> of the old value format

var folders = provider.GetRequiredService<IRouter>().Get<Folders>("folders");
var value = await folders.GetOrAddAsync(key, token => LoadAsync(key, token), TimeSpan.FromMinutes(5));
```

The router types live in two namespaces. `UiPath.Caching.Migration` holds the router, its builder, registrations, `IKeyMoveOperations` and `CacheExpiry`. `UiPath.Caching.Migration.KeyMove` holds the stage sources such as `StringFlagStageSource`, and a key move sample adds `using UiPath.Caching.Migration.KeyMove;`.

An ASP.NET Core project with implicit usings also imports `Microsoft.AspNetCore.Routing`, which has its own `IRouter`. Add `using IRouter = UiPath.Caching.Migration.IRouter;` there, or the name is ambiguous (CS0104).

The router builds a Redis-only named stack on the application's connector (`AddNamedCachingOnPrimaryConnection`). The stack has these properties:

- A pass-through key strategy, your envelope as the only serializer and `RemoveUnreadable = false`.
- The envelope is header-free (`IHeaderFreeSerializerProxy`), so a value must never start with a byte from 0x01 to 0x1F other than tab, line feed or carriage return. A write that would fails with `InvalidOperationException`.
- It compiles against the public `UiPath.Caching` API only.

## Without a source

Leave `Source` unset and set `WithoutSource` on a registration once the old client is gone, for a group that is Done and swept. The flag is the only way to register a cache with no source, so a forgotten source is refused when the cache is added. Keep the source until then: it gives the layout of the in-place keys that the move reads and writes, and a reverse move needs it.

A key move cannot start on a group that has such a cache. `InitializeAsync` throws and the start gate `start.sourceless_cache` blocks, since a node that restarted during the move could not attach it. A cache that the group's state does not manage cannot do without its source either, and the start says so.

The library route of a cache of a key move group attaches only when its group is Done and swept. Until then the library start fails with a message that names the cache and the group, and the router stays in bypass. Once attached, the library path serves every call.

A call that takes the source path (bypass, or a group predicate that says false) finds the cache unavailable:

| Call | Result |
| --- | --- |
| Read | A miss. |
| Write in bypass | Returns false and writes nothing. |
| Write outside bypass, library up | Resent on the library and committed there, as for a source that is down. A later read on the source path still misses. |
| Hash members that throw on the source path (see `GetHash`) | Still throw. |
| `IRouter.ClearAsync` | Throws `NotSupportedException` before it touches the local tier or peers, because the router clears keys only through its source. |

A cache with a cutover that has been applied never takes the source path. `RouterConformance` refuses a cache with no source, since it compares the source with the library. Rolling back by bypass is not available without a source.

## Without an envelope

Leave out `UseEnvelope` when both sides of the move are library formats: a key separator change (for example `:` to `$`), or a move to a new Redis instance with the connection prefix dropped. The in-place keys then already hold the library's own format.

- The router's library cache uses the library's own JSON format, and `"json"` as a write format means that JSON.
- The in-place side keeps the library's system fields.
- `UseChannelBridge` is refused without an envelope, since the bridge carries the older client's invalidations and there is no older client.

## Behaviour

The router is a cache of its own on top of the two clients. This section lists what a caller observes on each path.

### Path of a call

The path predicate is read once per call, and an exception means the source. A call stays on one path, including the write after a factory run. [Precedence](#precedence) says which setting decides.

### Local tier

One memory cache per node serves both paths, keyed by cache name and key as two fields.

- Each entry is capped per cache (`LocalCap`). There is no size limit and no bound on the number of keys within the cap.
- A fill is installed only if no eviction of that key and no clear of that cache happened after the read started.
- The local deadline is the read start plus the TTL the library reports, bounded by the cap. The source reports no TTL, so the cap alone bounds its fills.
- A value that the library path read out of a frame with a stale window is kept in no local copy.

### Factory values stored after a peer's removal

The router stores a factory value only if it has heard of no change to the key since the load began. A removal by another node can be heard later than that check, and the old value would then stay for its whole lifetime. So a node remembers for 10 seconds which factory values it stored on the library path, 4,096 at most in each cache, and removes the key again when it then hears that a peer removed it or cleared the cache, by prefix too, whatever the prefix. The removal goes to the library client, which stored the value, during bypass, a key move or an instance move too, and is published to the peers. It is never sent to the source client instead.

- A write of the whole value or a removal by the node itself, once a client has committed it, ends this for the key. A refresh, a create that found the key, a conditional write that changed nothing, and a write that failed or whose outcome is not known do not.
- An event that is sent again after a failed publish, or at the end of a pending outcome, still tells whether it was a write, a refresh or a removal. When a key has two different reasons, or a clear stands for too many keys, it is told as a removal.
- The event of such a removal alone makes no other node remove the key. A node that has also heard a peer's write since its own load began does, because that write may be gone.
- A library batch stores without checking the key. So the router leaves a value out of the store when it heard of a change to its key while the generator ran, and the caller still gets the value. A change after that takes the stored value back: a peer's write too, and a write or removal of its own node until the store ends, also without broadcast.
- The result can be one more miss, never an older value. `uipath.caching.router.fill_undone` counts each one. When the library client does not take the command, a throttled warning says that the value stays.
- **Not covered:** a lost event, one that arrives after more than 10 seconds, a value stored on the source path or with `TryFillAsync` (which does not end what is remembered of an earlier value either), a store whose outcome is not known and that Redis takes only after the node has removed the key again, a removal that an older client announces over the bridge, and routed hash caches. A cache without an origin remembers nothing, and one without broadcast remembers only what its batches stored.

### Writes

The Redis command completes, then the node evicts the key, then it publishes. The result a caller sees is the boolean the public write method returns. The adapter and library contract below uses the three `WriteOutcome` values.

| Outcome of the command | What the router does |
| --- | --- |
| `Committed` | Evicts and publishes once. |
| `NotSent` (refused before sending) | Nothing was written. The router retries the write on the other client. |
| `Unknown` | Evicts and publishes at once, keeps the key off the local tier, then evicts and publishes again once the late commit can no longer land. The router never replays it. |

A source adapter reports its result as a `WriteResult`. `WriteResult.UnknownWithin` carries the settle deadline of an unknown outcome. The late eviction waits for the longer of `PendingWindow` and that deadline.

- `PendingWindow` must cover the longest command lifetime of your source client.
- For the library path the router uses the cache timeout plus the longest command timeout of the connected multiplexer (async, sync and the maintenance relaxed timeout). It reads this once without waiting for a connection and keeps it across disconnections (10 minutes until it has been read). A configured timeout above one day fails the router at startup.
- `UseLibrarySettleBound` replaces that value with one you give.
- A failed publish is kept once per key and retried by one worker with backoff, counted against the local cap, or against 10 seconds when the cap is shorter and the nodes remember their [factory values](#factory-values-stored-after-a-peers-removal). Past 1024 waiting keys the worker keeps one topic invalidation for the cache instead.

### Events

There is one topic per cache (`router:{cache}`). A peer's key event evicts the key. A topic invalidation, or any missed-events signal, clears that cache's local entries. A topic invalidation that names its keys evicts only those keys (see [Merged removals](#merged-removals)). Every loaded value publishes a `Set` event, so a cold node's loads cost the peers one eviction each.

### Clear

`ClearAsync` publishes, calls `ISourceCache.ClearAsync`, then publishes again. The scan stays with your source.

A cache whose in-place source is moved by a key move clears its source only while the move is idle, and only after `KeyMoveBuilder.AttestSharedSourceFence()`. The call attests that every writer of the source, older and unadvertised nodes included, takes its shared clear fence. Without it the clear throws `NotSupportedException`.

### Reads and unavailable stores

On the source path a batch read (`ICache<T>.GetAsync` with several keys) sends one `ISourceCache<T>.GetAsync` per key. Override `ISourceCache<T>.ReadManyAsync` to answer all the keys that have no local copy in one call, with one result per key in input order. Return `Unreadable` or `Unavailable` for a single bad key, so the others keep their answers. After an exception or a reply of another length the router reads each key by itself. After a null reply, which is the default, it does the same and does not ask that source for a batch again.

A routed cache call never throws because a store cannot answer. See [what a call answers during a move](key-move.md#what-a-call-answers-during-a-move) for the answers while keys move. Outside a move, on the library path:

| Situation | Result |
| --- | --- |
| Library unavailable, source answers absent | The factory runs and the loaded value is written to the source. |
| Library unavailable, source cannot answer | A read is a miss and counts `uipath.caching.router.unavailable`. `GetOrAddAsync` runs the factory once, returns its value and stores nothing. While a key move runs, a cache with an origin keeps the value in the local tier (see the key move page). |
| Unreadable value | Retried on the other client. Unreadable on both is a counted miss and the key stays. `GetOrAddAsync` overwrites it with the factory result. |
| Write refused before sending | Retried on the other client. A write of unknown outcome is never retried. |

The cases where `CacheUnavailableException` still reaches the caller are:

- A set cache used before the router's library has started.
- `ClearAsync` that cannot be carried out: the library cannot answer after a cutover, a Clear while a group moves that cannot be made safe, an instance move's delete that is refused or not proven, or a versioned cache whose sweep of other live versions is unavailable (the own version is still cleared).

### Stop and dispose

After `StopAsync` or dispose, a cache call sends nothing: a read is a miss, `GetOrAddAsync` returns the factory's value and a write returns false. `ClearAsync`, `GetSet` and the bypass members throw `ObjectDisposedException`.

- `StopAsync` waits a bounded time, announces a cache-level invalidation, and returns. `DisposeAsync` waits for the rest.
- A key whose write had an unknown outcome stays pending until its real deadline, because an earlier final announcement would let a peer refill the old value and miss a late commit. Shutdown is therefore slower, up to the settle window of such a write.
- Past `CleanupBound` one warning lists the keys still pending with their deadlines.
- A process killed during that wait falls into the crash case: peers keep a local copy until their local cap.

### Single flight

Concurrent misses for one key on a node share one load, whichever path serves them. A caller that starts after a write, remove or clear of the key does not join an older load, and that load does not write its result if the key or cache changed while its factory ran.

### Library cache contract

The library cache must implement `IMigrationCache`. A stack whose cache does not counts as a library that failed to start (see [Library that fails to start](#library-that-fails-to-start)).

- Reads use `IMigrationCache.ReadSnapshotAsync`: the value and its TTL come from one snapshot on the primary. A failed read is unavailable and never absent. `SnapshotOutcome.Unreadable` tells an unreadable value from an absent one, and an unreadable value is left in place.
- `IMigrationCache.WriteAsync` and `DeleteAsync` report a write refused before sending (disconnected, token already cancelled, key map or serializer threw) as `NotSent`, an acknowledged one as `Committed`, and any other outcome as `Unknown`.

## Modes: bypass and draining

`IRouter.Mode` is `Library` or `BypassLibrary`. `ModeReason` says why (`Flag`, `Requested`, `LibraryUnavailable`), and `ModeChanged` is raised once a transition has drained.

In `BypassLibrary` every call takes the source path: no library client, no local-tier hit or fill, no retry on the other client. A write still evicts on this node. If the library is up, it hands its announcement to a bounded background worker, so the call never waits on the library and peers on the library stay coherent (a registration with no local cap whose nodes remember no factory values announces nothing). Every publish is bounded by the source timeout.

### What holds a router in bypass

A router is in bypass while any of these holds:

- The live `UseBypassWhen` setting is true.
- `EnterBypassAsync` was called and not withdrawn.
- The library has not started.

The setting is a `Func<CancellationToken, ValueTask<bool>>`. The router polls it in the background, every 2 seconds unless `UseBypassWhen(flag, pollInterval)` says otherwise, and every call reads the last value, so no call waits on it. A read that throws keeps the last value. A first read that has not landed when the router starts (it waits at most the start bound), or that failed, counts as true with reason `bypass_flag_error` until a read succeeds.

### Entering bypass

New calls take the source at once, the local tier is cleared and every mark advanced, so a fill that started before is rejected. The transition then waits for calls started in library mode, at most `UseSourceTimeout`. By default that is the source client's timeout (the larger of its sync and async timeouts, at most 30 seconds) when `UseSourceConnection` is set, else 30 seconds. Give it your old client's timeout. `EnterBypassAsync` returns after that. A late completion from the previous mode never fills the tier.

### Leaving bypass

| Step | What the router waits for |
| --- | --- |
| 1 | Every cache's `ITopicSubscriptionState.IsSubscribed` (a topic that does not report it counts as subscribed). |
| 2 | Pending writes to settle. |
| 3 | New calls take the library, but no local-tier hit or fill is served until calls started in bypass have ended (same bound) and the tier is cleared again. |

The source timeout bounds readiness and the drain of a leave. Settlement is bounded by the longer of the source timeout and the longest registration `PendingWindow` (30 seconds by default), since a write of unknown outcome stays pending that long. If readiness or settlement does not complete in it, the router stays in bypass, logs, counts `uipath.caching.router.leave_timed_out` and tries again after the same time. `LeaveBypassAsync` then throws `TimeoutException`.

`LeaveBypassAsync` returns when the router is in library mode, or at once if the setting or a missing library still asks for bypass. Once the router has switched to library mode the transition finishes whatever the caller does, so cancelling `LeaveBypassAsync` only keeps the request when it is still waiting. `ModeChanged` handlers run after the transition's lock is released, in order, so a handler may call back into the router.

The old client's own local tier is the application's: turn it on after `ModeChanged` reports bypass and off before calling `LeaveBypassAsync`.

## Library that fails to start

The router owns the whole lifecycle of its library stack. The host does not build or start it (the stack's own hosted service is not registered), so a stack that cannot be built or started never fails the host.

- Router creation starts the stack in the background and waits at most five seconds, in real time, for it.
- If it fails or is late, the router starts in `BypassLibrary` with reason `LibraryUnavailable`, logs the exception at error and counts `uipath.caching.router.library_start_failed`.
- The attempt carries on, retrying after 1 s and doubling to at most 1 min. When one succeeds, the router leaves bypass in the order above.
- Caches are attached all or none: a failure part way gives back the subscriptions and hosted services already taken.
- With the bypass setting on at start, the library is not started until the setting goes off, unless a group has cut over. Then it starts at once, as with the setting off, and the router stays in bypass for every group that has not (see [Cutover](#cutover)). A cutover that applies while the setting is on starts it at once, or 1 s after a start that just failed. One withdrawn again leaves the retry schedule at its first delay.
- A setting no start could satisfy (a connection timeout beyond the settle horizon) still fails the host at startup.

## Node identity

The router's source identity, which its events, subscriptions and advertisements carry, is the configured source with a process part added to the host part: `urn:host-p{processId}?stack=UiPath.Caching.Migration`.

- The default process id is the operating system process id and eight random hex digits. Two processes on one host (an overlapped recycle) are peers and hear each other's events, and so are two routers in one process. `UseNodeIdentity` names it instead.
- Only the router's named stack changes. The application's own stack and `CacheOptions.MachineUri` keep the host name alone.
- A Streams topic keeps one consumer group per identity and topic, so each process start adds a group per router topic.
- A router that stops gracefully (`StopAsync` or `DisposeAsync`) removes its own groups with `XGROUP DESTROY`, best effort and bounded.
- A process that crashes or is killed leaves its groups behind. The application's stream health maintainer removes them once the node counts as departed (see [Broadcast](broadcast.md)), on Redis 7.2 or later for a node whose entry was pruned.

### Node list entry

The router keeps its own entry in its stack's node hash (`caching:nodes` under the router stack's key strategy), field `{source identity}#router`, text `kind=router;inst=...;build=...;mig=t1+t2`. A reader skips tokens it does not know.

With `UseSourceConnection` the node hash key is also under the application's `RedisCacheOptions.KeyPrefix`, since a source database prepends nothing and the stack's library nodes write through the connector. The setting is not checked against the connector here, so it must name the prefix the connector prepends. With an instance move the source database is on the move's source instance. The entry then goes through the library's connection (the move's `Destination` connector when it names one), with no prefix of its own, and it is not kept while that connection is down. The move's source instance keeps its own entry.

| Token | Meaning |
| --- | --- |
| `byp` | The router is in `BypassLibrary`. |
| `ap=<app>` | The application, from the router section's `CacheOptions.KeyNamespace`, or the application's `CacheOptions` when the section has none, so applications that share one node hash do not count each other's nodes. |
| `as=<id>` | The application's own source identity: its `CacheOptions.SourceUri`, from the application's container and else the router's section, lowercased and URL-escaped. It is the field of the application stack's library advertisement and the name of its stream group, which differ from the router's own identity. |
| `cut=<group>`, `sw=<group>` | Present with a cutover setting: the group has cut over, and the group is switched. |

- The entry is written every `Redis:FormatNegotiation:AdvertiseInterval` of the router's configuration section (15 s by default) and at once on a mode change. It is stamped with the server's clock and counts for that section's `LivenessWindow` (2 min by default) plus two intervals. A value that is not positive leaves the router without an entry, logged.
- A stopping router writes it with `left=1`.
- Routers prune router entries past the gone age with a compare-and-delete script. Where scripts are refused nothing is pruned and readers age stale entries out.
- The entry's identity and key come from the router's configuration section, never from the library's container, so a library build that hangs or fails does not stop it.
- Pass `UseSourceConnection(() => sourceDatabase)` so the entry is written over the source client's connection and is kept while the library is down. The delegate must return at once and the database must not add a key prefix of its own. Without it the application's connection carries the entry, and a router that has a source client and a cutover setting logs a warning at creation.
- A write that fails is logged and retried with backoff (500 ms doubling, at most one interval), never thrown.

## Registration checks

Building the router fails when its library stack would change what the application's own client sees.

- The stack's Redis options are set by the router alone, so their checks (key strategy factory, `CacheKeyStrategy`, `EntryFactory`, `RemoveUnreadable`, `ReadFrom` other than `Master`) catch a library default that changes.
- The stack inherits the `CacheOptions` of the router's configuration section, so a `DefaultCachePolicy` serializer policy set there is caught too.
- The startup log lists every library option of the stack.
- `Exclude(cacheName, reason)` keeps a cache on the application's client and out of the router. Use it for locks and other primitives the two stacks implement differently, and for map caches the library cannot match.
- Run `RouterConformance.CheckAsync(services, cacheName, samples)` in CI against a test Redis, with samples for every cached shape including default and empty values. It writes each sample through the source and reads it through the library, then the reverse, and compares the bytes and the deadline of both writes.

## Entry frames

The router's library stack refuses `EntryMetadataEnabled`: it writes the source's format only, so the source never receives a frame. A group that goes behind the router must hold no windowed frame first, and no policy may write one to its keys while a router node serves them. The rules and their order are in [Values with a stale window](key-move.md#values-with-a-stale-window).

## Conditional create

`TryAddAsync` creates the key in one atomic step on the client of the group's path (`SET NX` on the library, the source's own conditional create on the source).

| Result | Effect |
| --- | --- |
| `Added` | Evicts, marks and announces like a write. |
| `Exists` | Changes and announces nothing. |
| `NotSent` on the library | Sent on the source. |
| `Unknown` | Keeps the key pending, as a write of unknown outcome does. |

A deadline that has already passed creates nothing.

## Versions

Set `Version` on a cache whose older client puts a type version in its keys. The key map writes the version into the key as before, and the router's events and topic use `{name}@{version}`, so a peer on another version does not hear them.

### Register a versioned cache

- Set `StandardKeyFormat`, a format with a `version` part, and `Parts`, which leave the version to `Version`, as on the cache's key move registration. In its first versioned release also set `PreviousVersion`.
- The Redis key of any version is the format's key with that version, after the prefix `RedisKey` puts before it. For the own version it must be the key `RedisKey` gives, which registration checks.
- The key move registration of the cache must declare the same parts with the same values, so the router and the key move share one version.
- The connector's key prefix is read once when the library starts. A prefix that is not UTF-8 fails the start.

### Live versions

The live versions are the previous version and, for a cache of a key move group, the group's durable version set.

- A starting node stamps its own version in the set, seeds the previous version once, and uses the library after a read confirms its version and anchor. Until then the library path for that cache is unavailable, and the router serves from the source when that path is selected or fallback is allowed.
- The previous version counts until a read shows it pruned.
- Each node advertises its version. The group's leader records advertised versions with durable anchors, and every node reads the set at the snapshot cadence.
- The leader drops a version once the cache's `MaxSourceTtl` has passed since it was last seen and no standard key and no router key of the version is left. It checks at most once per quarter of that life, and a cache with no `MaxSourceTtl` keeps every version.
- A cache outside a key move group has no set. It logs a warning at start and reaches its own and its previous version only.
- If no advert source is configured, the node reads the durable sets and anchors and raises `version_adverts_unavailable`.

### What a write and a delete reach

A delete, an expired write, a batch delete, a hash delete and a hash field delete remove the key of every other live version after the own one, each through its own library client.

| Operation | Other versions |
| --- | --- |
| Delete on a string cache | Also tells that version's peers on its topic, retried like its own topic's events. |
| Delete on a hash cache | Publishes nothing, because a hash cache has no local tier. |
| Batch delete | The own version first, then each other version by one batch command, or by one pipeline of its keys when that version's client has no batch (during a key move). Each key's outcome is kept. |
| Clear | Removes the own version through the source, then, with the write fence released, the keys of every other live version, with or without key move. It scans every primary in pages for the format's pattern with the version part unset, after the `RedisKey` prefix, and unlinks in batches (one slot per command on a cluster). Only keys that the format reads back with the cache's own parts go. Keys of a dead version and of another cache under the same prefix stay. A string cache also tells the other versions' peers. |

- The library sweep of other versions requires a confirmed stamp. While the stamp is pending, a source delete reaches other live versions' in-place keys through the database given to `UseSourceConnection`, or through the application's Redis connection if it is omitted.
- If cutover rules prevent the source path, a pending stamp makes Clear fail before it changes the local tier or notifies peers. If the sweep is unavailable and other live versions exist, Clear clears the own version and throws `CacheUnavailableException` to report the partial clear.
- A delete does not fence the other versions: a node of another version that loaded the value before the delete can still store it after.
- A bypassed call stays on the own version, unless cutover sends it to the library before it runs.

### When a delete does not reach every version

A delete that did not reach every version, or failed after the own delete, returns `Unknown` to the router and keeps the key pending.

- A worker of that version sends it again until the cache's `DefaultExpiry` (at least its `PendingWindow`) has passed, with a warning at most every 30 s.
- A cancellation of the caller's token after the own delete throws, keeps the key pending, hands the versions it stopped to their workers the same way, and still tells the other versions' peers.
- A retried delete is unconditional. It can remove a value that a node of that version wrote after the failure, which costs that node a miss and never serves a stale value.
- A failed delete of hash fields is retried as a delete of the whole hash.
- Once more than 1024 keys of one version wait, that version's worker sweeps every key of the version instead, so its nodes miss together and read from the source.

### Versions during a key move

- The mover, the inventory and the dry run treat the keys of every live version alike. A key of another live version moves through that version's own in-place and standard keys, under the same fences.
- Another version's key blocks the drain until a primary version-set read, fresh adverts and a repeat scan confirm the classification.
- A version absent from both sources is counted as `dead_version` and left to expire.
- A live version without an anchor blocks moves and inventory for its cache. The leader assigns a self-anchor to a legacy member already present in the durable set and removes the anchor when it prunes that member.

### Versions that read alike

A compat set lets versions whose values read alike share one standard key. On the key move registration of the newer version, set `CompatibleWith` to the versions it shares with, with the anchor candidate first. Versions share a standard key only through an explicitly configured compat set.

- The node follows that version's durable anchors to the root, so a new member of an existing compatible set uses the set's shared standard key. A conflicting anchor prevents the stamp and raises `versions_failed`.
- Each node records its version and standard-key anchor in one transaction and reads the anchors after each read of the version set. In-place keys stay per version.
- Any leader can then move the shared key and skip a live member's obsolete name as `obsolete_standard_key`.
- In Done, a union delete sends a plain standard-key delete once per shared key and removes any remaining in-place copies. While keys move, each version keeps its source delete and fence bump, so a mover cannot restore the deleted value.
- When a version is pruned and the compat set still shares its standard keys, only its router keys are removed.
- Before you list a version, run `RouterConformance.CheckCompatibleAsync(services, cacheName, ownSamples, memberSamples, same)` in CI. It needs samples from both versions and round-trips the current build's codec by encoding each sample as its own type and reading it back as the other version's type (a hash cache through its field codec). It reports by position each value that does not read or that `same` rejects.

## Cached nulls

Set `CacheNulls` where the older client reads a stored null as a hit. The source reports it as `new SourceRead<T>(ReadOutcome.Found, null)`. The router serves it from either path, keeps it in the local tier, and does not run a factory for it. A null that a factory returns is still not stored.

## Invalidation channel of the older client

Where the older client has its own invalidation channel, pass an adapter with `UseChannelBridge(IChannelBridge)`, so nodes on the older client and nodes on the router hear each other.

The router publishes a `BridgeMessage` for every key write, delete and create it commits (`Key`) and for every clear (`Clear`, before and after the scan), with `Origin` set to its identity. Carry `Origin` in the old format if it can, so the router drops its own messages.

| Received message | What the router does |
| --- | --- |
| `Key` | Evicts the key. |
| `Clear` | Evicts the cache's local copies. |
| `Tag` | Evicts every cache's local copies, since the router keeps no tags. |

The router publishes nothing back for a received message.

- The bridge is subscribed when the router starts and works in `BypassLibrary`. `Subscribe` runs off the start path. One that throws or blocks is counted and retried in the background (1 s doubling to 1 min), and never stops the router or the host.
- A publish runs off the caller's thread and is cancelled at the source timeout. At most 16 adapter calls are in flight (`UseChannelBridge(bridge, maxPendingPublishes)`), and a publish beyond that is dropped. `PublishAsync` must not block.
- Failures (`publish_failed`, `publish_dropped`, `subscribe_failed`, `detach_failed`) are counted under `uipath.caching.router.bridge` and logged once, never thrown. The local cap bounds how long a peer keeps its copy.
- The callback the router gives `Subscribe` only evicts and returns at once.

## Direct caches of the same value type

A router cache publishes on `router:{cache}` and listens there only. In a rolling deploy that mixes router nodes with nodes that use a direct `ICache<T>` of the same value type, neither hears the other, and a local copy stays stale until its local expiry.

`UseDirectPeerTopics()` (off by default) makes every string cache also publish its key events and clears on the topic a direct cache of its value type uses, and listen to it. Hash caches keep their own topics only.

- The topic comes from the default topic key strategy with the router stack's key separator. Pass `UseDirectPeerTopics(topicKeys)` when the direct caches use another `ITopicKeyStrategy`.
- The direct nodes must use the router section's `KeyNamespace`, key `Separator` and transport, or the topic names differ.
- Keys match by exact text, so a direct cache with its own `ICacheKeyStrategy`, or with the default `KeyCasing.Insensitive` and a mixed-case key, is not evicted.
- A direct topic is named by value type alone. A router clear (and a stop that could not drain) invalidates every direct cache of that type, and a direct batch above `BatchTopicInvalidationThreshold` clears every router cache of that type.
- A node applies each event once. It drops its own, and on the direct topic it also drops other routers' events, which it hears on the router topic.
- A publish counts as done only when both topics took it, so the retrier sends a failed one again on both.
- The option costs one more subscription (and Streams consumer group) per value type and one more publish per key event. The direct topic is released with the router topic when the router stops.

## Precedence

A call is decided by the first of these that applies, and the router logs this order with its settings at startup:

1. Cutover (`UseCutoverWhen`, a switched group, or a [key move](#groups-with-a-key-move) that is not at `Off`): the library path, never the source. While the router is in bypass the group has no local tier, so each of its reads goes to the library's Redis until bypass ends.
2. Bypass (the setting, an explicit request, or a library that has not started): source path, no local tier.
3. The group predicate (`UseLibraryWhen`): library or source. A group that has never been read means source (`predicate_error`), except for a switched group. A read that fails keeps the last answer.

## Cutover

`UseCutoverWhen((group, token) => ...)` is a live setting, polled in the background every 2 seconds by default, that moves a group to the library path. A group that has cut over ignores bypass and the group predicate and never falls back to the source, and that holds from the start. A node that starts with the bypass flag on still starts the library at once, and waits the usual start bound for it, when any group has cut over. A cutover that applies later starts it at once, or 1 s after a start that just failed. The flag keeps the library off only while no group has cut over, and every group that has not cut over stays in bypass on the source. A read the library cannot answer is a counted miss, `GetOrAddAsync` runs the factory and stores nothing in Redis, and a write the library did not send returns false.

### Groups with a key move

A group whose [key move](key-move.md) is not at `Off`, in either direction, is on the library path whatever the cutover setting, the bypass and the group predicate say. The source client knows only the in-place keys. A node that used it during or after a move would miss the standard keys, and would write in-place keys that no other node reads.

- The router reads the recorded stage with the [switch state](#state-read): once before the first call, then on every pass.
- A stage that cannot be read says nothing. The group keeps its path, and a group that has not cut over is answered unavailable once its last read is too old. The stage is read on the library's connection, so this holds even when only the source connection answers.
- A record older than one that the router or the key move of this node already read, as in a Redis restored from a backup, counts as a stage that cannot be read.
- A node that starts while the record is missing cannot tell a lost record from a move that never began, so keep the cutover setting on.
- Back at `Off` the settings decide again. The source is used only after a later read finds `Off` once more. A record that is gone by then does not confirm it.
- A group of an instance move is always on the library path, because that move starts only after a finished key move.
- When only the key move holds the group, because the cutover setting is off or missing, the node logs a warning and raises the `cutover_setting_missing` alert once. It does so after 60 seconds without a yes, so a setting that is only late at the start of a node raises nothing.
- A key move alone records no switch and opens no format gate. A node that only its key move holds advertises `cut=<group>`, since it cannot reach the source, but its [acknowledgement record](#acknowledgement) does not agree to the switch. So no other node records the switch either, until the cutover setting is on everywhere.
- Leave the cutover setting on after `Done`. A build without the key move registration does not know the stage, and a router without `UseCutoverWhen` does not read it. Never deploy such a build after `Done`.

### One flag getter for every setting

`UseFlags` takes the same `(key, default, token)` getter as `StringFlagStageSource`, with an empty default. It calls `UseBypassWhen`, `UseLibraryWhen`, `UseCutoverWhen` and `UseWriteFormatWhen` for the keys that are set, each with its default interval:

```csharp
router.UseFlags(
    (key, defaultValue, token) => flags.GetStringAsync(key, defaultValue, token),
    keys =>
    {
        keys.Cutover = "Caching.Router.Cutover.{group}";             // default null: no cutover
        keys.WriteFormat = "Caching.Router.WriteFormat.{group}";     // default null: no write format
    });
```

`RouterFlagKeys` holds the keys: `Bypass` is `Caching.Router.Bypass` and `Library` is `Caching.Router.Library.{group}` by default, and `Cutover` and `WriteFormat` are null. A null key leaves that setting unset.

- `{group}` is replaced with the group name. A key of `Library`, `Cutover` or `WriteFormat` without it is refused with an `ArgumentException`, because these settings are per group.
- The bypass, library and cutover flags read `true` or `false`, ignoring case and surrounding whitespace. Any other answer, null and empty included, is a failed read and the last good value stands.
- The write format passes the answer through (`messagepack`, `json` or null).
- Call `UseBypassWhen`, `UseLibraryWhen`, `UseCutoverWhen` or `UseWriteFormatWhen` directly to read a setting some other way.

### How settings are polled

Every setting that takes a group name is read in the background and cached, so a call never waits on a setting. At start the router waits, within its start bound, for the first read of each.

| Setting | Default interval | Value before the first read |
| --- | --- | --- |
| `UseBypassWhen` | 2 seconds | Bypass. |
| `UseLibraryWhen` | 30 seconds | The source path. |
| `UseCutoverWhen` | 2 seconds | The group as it was. |
| `UseWriteFormatWhen` | 30 seconds | The envelope. |

Each takes a `pollInterval` to change the interval. A read that fails keeps the last good value, and a warning is logged once per run of failures for the cutover and the write format. Keep the cutover interval short: a node keeps acknowledging a cutover that was turned off until its next read, and a recorded switch is never undone.

### Acknowledgement

A node advertises `cut=<group>` only after every call that started before the cutover applied (including a library call that fell back to the source) has ended.

- Withdrawing the setting withdraws the token at once, unless a key move holds the group: then the token stays, and only the record below is withdrawn. A node that had acknowledged keeps the source closed (calls are answered unavailable) until its withdrawal is recorded in Redis and that read shows no switch.
- Each node keeps an acknowledgement record per group (`{prefix}mg:{app:group}:ack`, a hash by node field, expiring after a day and refreshed every pass). It says yes only while the group has cut over by its setting or its switch.
- A switch is recorded by a script that checks every live node's record is still the one the committing node read, so a withdrawal and a switch cannot both win. The token alone never records one.
- The cutover needs a Redis that runs scripts. Without one it never switches, and a withdrawn cutover keeps its group unavailable.

### Switch state

The router records a group as switched in Redis, `{prefix}mg:{app:group}:sw` (no expiry), when all of these hold: something asks for a format write that needs it (the format negotiation asks the router's gate), every group of the router has cut over, and every live node of the application has cut over. Only then does it open the gate. The prefix is `RedisCacheOptions.KeyPrefix` when `UseSourceConnection` is used without an instance move, and otherwise the library connection adds it.

- A switched group has cut over whatever the setting says. A restart, a library that fails to start, a throwing predicate or `BypassLibrary` leave it on the library or unavailable.
- A cutover alone records nothing, and a recorded switch is not undone.
- A node that saw the switch writes the key again. A node that restarts with the key missing treats the group as switched when a live router entry of its application reports `sw=<group>`. With no node left that remembers it, a missing key reads as not switched, so keep the cutover setting on for a switched group.

### State read

The router reads the state before the first call is admitted (at most the start bound), then every `AdvertiseInterval`, and again after every mode change.

- A group that has not cut over may take the source only while a read succeeded within three intervals. For a group with a key move, the stage must have been read too. Otherwise, and when the value is not one this version knows, the group is answered unavailable.
- A call that has fallen from the library asks again before it takes the source. So does a write that waited on a factory or a lock. A state that went stale, a cutover that applied or a switch that was recorded meanwhile stops it: the write goes to the library or is not sent.

### Format gate

MessagePack writes stay held, through the format negotiation's own hold, until all of these hold:

- Every group that asks for MessagePack has cut over (with `UseWriteFormatWhen`; without it, every group of the router).
- Every live router entry of the application has `cut=<group>`.
- Every library advertisement has a router entry, and this node's own entry is in the list.
- The switch is recorded against their acknowledgement records.
- No Redis Streams consumer group is left that no router entry accounts for (see [Nodes that read the streams and advertise nothing](#nodes-that-read-the-streams-and-advertise-nothing)).

A node that joins before cutting over, an incomplete node list, a failed state write or a node list that cannot be read closes the gate. A gate that closes even briefly restarts the hold. An unreadable node list keeps the last decision for `FormatNegotiation.MaxViewAge`. The gate applies to the router's envelope too: while it is closed the envelope writes the old format. The gate reports `cutover_lost` if a covered group loses its acknowledgement or durable switch before the gate snapshot is refreshed.

### Applications on one hash

The router stack's node list key has no application part, so applications on one Redis share `caching:nodes`. Entries are told apart by the `ap` token of the router entry (a library advertisement by the router entry of its node, or by a router entry that names its field in `as`), and the state key and gate count only the application's own. An entry that names no application (an older build, or a router with no `KeyNamespace` in its section or the application's `CacheOptions`) cannot be attributed: it holds the gate and never approves it. The router's library stack takes the same namespace, so its streams carry the application's prefix. A cutover setting with no `KeyNamespace` in either place fails router creation. Two applications with the same `KeyNamespace` on one Redis are not told apart.

Group names hold none of `+ @ = { }`. `Add`, `AddHash` and `AddSet` refuse such a name, with or without a cutover setting. `Clear` still clears through the source client, so a switched group's `Clear` still needs a working source client.

### Nodes that read the streams and advertise nothing

A node of an older application build (UiPath.Caching 3.1.x) writes neither a router entry nor a library advertisement with `vr=`. It does own a Redis Streams consumer group on the application's stream keys, named by its lowercased `CacheOptions.SourceUri`. The gate lists those groups when the application registers a Redis Streams transport, has it enabled (`RedisStreamsTopicOptions.Enabled`) and has broadcast on. It lists them in a loop of its own, so a refresh pass never waits for Redis on their account: it reads the last listing.

An application skips the check, logged once at startup, in any of these cases:

- It has no Redis Streams transport.
- The transport is off (`RedisStreamsTopicOptions.Enabled`) or broadcast is off (`CacheOptions.BroadcastEnabled`).
- It has no `MaintainerSearchPattern`, no `RedisStreamKeyStrategy`, no `KeyNamespace` in its container or the router's section, and no topic with a key strategy of its own.

The key move start gate does not make this check.

#### Which streams are listed

The loop scans the keys that `RedisStreamsTopicOptions.MaintainerSearchPattern` names in the application's container. When it is not set, the loop uses the stream maintainer's own default under the prefix the application's connector really prepends. The default is the key the application's `RedisStreamKeyStrategy` gives. Without a strategy it is the default key under the application's `KeyNamespace`, or the router section's when the application's container names none.

- The prefix and the pattern are both matched as they are written. A `*`, `?`, `[`, `]` or backslash before or after the stream name is escaped, and a key that is not UTF-8 text keeps its bytes in the pattern.
- The gate finds where the name lies by asking the key strategy for the keys of the names `*` and `?`, which differ only there. A strategy whose keys do not carry the name as it is written (one that hashes or encodes it) has no such pattern. Its listing fails and the gate stays closed until `MaintainerSearchPattern` names the keys.
- A topic that has a `RedisStreamKeyStrategy` of its own (`ConfigureRedisStreamsTopic`) has its stream listed too, under the same prefix, whatever the pattern is.
- The keys are read as they are stored, byte for byte and without the connector's prefix. So a stream that a `MaintainerSearchPattern` matches outside that prefix is read as well, and so is one whose key is not UTF-8 text.

The scan runs on the connection of the router's node entry. An instance move that names a `Destination` scans the application's connector instead, since the application's streams stay on it, and the prefix is that connector's. The scan runs on every primary at once, 1000 keys a page. A primary that is not connected, or a cluster with no primary to ask, fails the listing. A primary whose scan fails stops the scans of the others.

The prefix is asked of the connector's database, by its type and else with an `ECHO` probe, and is never guessed. When the probe fails, or answers no prefix while `KeyPrefix` is set, the listing fails and the gate stays closed. The probe's answer is kept for the connector's connection, so a connector that returns a new database object on every access is probed once.

A decorator that prefixes the key arguments of the typed methods but forwards `ExecuteAsync` as it is answers the probe with no prefix. With `KeyPrefix` set its listing fails. For such a connector, set `MaintainerSearchPattern` to the pattern of the keys as they are stored, prefix included. A pattern that is given is scanned as written and needs no probe, as long as no topic has a key strategy of its own. Otherwise make the decorator prefix the key arguments of `ExecuteAsync` too, or attest with `Cutover:IgnoreStreamReaders`.

#### Which groups hold the gate

The loop reads the groups that a consumer read within `LivenessWindow`. A group with no consumer costs no lookup. A group that a router entry accounts for (on a stream of the application's own, an entry of the application) is not looked up while that entry has not left and is more than three refresh intervals short of stale. It is listed as read at that moment, which can only hold the gate.

These groups are left out: a group no consumer ever read, a group of the router's own stacks (`?stack=UiPath.Caching.Migration` and `?stack=UiPath.Caching.Migration.Source`), and a group that a fresh router entry accounts for. An entry accounts for a group by `as=`, or because the group is the router's identity. A group of a named stack (`<source>?stack=<name>`) belongs to the node whose `as`, without its query string, is `<source>`, since a named stack drops the query from its source.

Whose entry accounts for a group is decided stream by stream:

- The streams that the derived pattern names under the application's `KeyNamespace` are the application's own, and so is the stream of a topic that goes back to the default key strategy. Only a router entry of the application (`ap`) accounts for a read on them.
- A `MaintainerSearchPattern` or a `RedisStreamKeyStrategy` of your own, application-wide or of one topic, may name the streams of other applications. An entry of any application accounts for a read on the streams it names.
- A topic with a key strategy of its own changes nothing for the other streams. A group that reads both kinds of stream is judged by its last read on each.

A router that stops writes `left=1`, and that entry keeps accounting for its node's group until it ages out, so a stop or a scale-in does not close the gate. It accounts for the reads up to its writing and two refresh intervals more. A later read is another process's under the same identity, which may be an older build, and holds the gate. A read is placed from the time its lookup answered, so a listing that takes long does not make it look older.

Any other group holds the gate as `stream_reader_without_router`. The router logs the group names, again when they change and every 10 minutes while they stay. The node list is judged first, so what it shows holds the gate whatever the streams show.

#### Age of a listing

- Until the first listing, and once the last one is older than `MaxViewAge` (Redis cannot be read, or a listing takes longer than that), the gate is closed as `stream_readers_unreadable`. A gate that was open keeps its last listing until then.
- The groups are read once per refresh interval.
- The key list is kept for half of `UpgradeHold`, 5 minutes at most (1 minute at most when it found no stream), so a stream created after a listing is found before a hold that began then can end. A listing whose keys are as old as `UpgradeHold`, which only failed listings leave, counts as no listing.
- The streams are listed again before a switch is recorded, once every acknowledgement record agrees to it. The pass that finds the gate ready asks for the listing and holds the gate as `stream_keys_pending`, and the pass that the listing wakes records the switch.
- One listing serves the groups that wait together. A group that cuts over while it runs waits for a listing that began after it did. So does a group that withdraws its cutover, stops asking for MessagePack or is held by a key move, and comes back while it runs.
- A listing is given up after `MaxViewAge`. One that fails is tried again after a backoff that runs from the end of the attempt.
- The gate's view is as old as the oldest read it rests on, and a switch is not recorded on a view older than `MaxViewAge` (`view_stale`). For a switch the view is as old as the start of the key listing.
- Both that age and the age of the stream keys against `UpgradeHold` are checked again after the acknowledgements are read, right before the switch is recorded, and so is the group's listing. A group that withdrew or stopped asking while they were read is not recorded, and asks for a listing of its own.

#### Quiet streams before Redis 7.2

Before Redis 7.2 the server resets a consumer's idle time only when it delivers an entry, so a node that reads a quiet stream looks as idle as one that is gone. On such a server (a primary below 7.2, or one whose version cannot be read) a group that is idle past `LivenessWindow` still counts while it has nothing left to read. That means the stream holds no entry past the group's last delivery (an entry that was trimmed is not one). It stops counting once an entry has waited for it that long. On a stream with no traffic the group of a node that is gone therefore holds the gate until the next entry, until the stream maintainer removes it, or until you list it in `Cutover:IgnoredStreamReaders`.

#### Release the gate

The check tells nodes apart by group name only. An older process that shares its `SourceUri` with a newer one on the same host (an overlapped recycle with a host-only `SourceUri`) shares its group, and the newer router's `as` accounts for both.

To release the gate while such a node is still up, you attest that it reads the new format. Set `Cutover:IgnoreStreamReaders` to `true` in the router's configuration section to turn the check off (a value that is not `true` or `false` is logged and keeps the check on). Or list the groups to skip in `Cutover:IgnoredStreamReaders` (an array of group names, compared without case). Without either, the check is on. The settings are read once at startup.

## Write format per group

`UseValueSerializers(stack => stack.AddMessagePackSerializer())` registers value serializers in the router's own stack (the application's registrations are not seen there). `UseWriteFormatWhen((group, token) => ...)` is a live setting, polled in the background every 30 seconds by default, whose cached value every library write reads: `"messagepack"`, `"json"` or `null` (`json`). Both need `UseCutoverWhen`, and `UseWriteFormatWhen` needs `UseValueSerializers`. Registration fails otherwise.

The setting applies to in-place keys only. The standard keys of a group, which a [key move](key-move.md) or an instance move writes, are written by the application's own cache and follow its serializer configuration. That is a serializer it registers, for example with `AddMessagePackSerializer`, and the `Serializer.Write` of its `DefaultCachePolicy`. A write of standard keys does not ask for the switch, and the policy of a named cache does not apply to it. To move standard keys to another format, configure the application's own stack; see [MessagePack](extending.md#messagepack).

| Setting answer | What the group writes |
| --- | --- |
| `"json"` | The older client's envelope. |
| `"messagepack"` | MessagePack only while the group is cut over, acknowledged and switched and the gate is open. In every other case the envelope. |
| `null` | As `"json"`. |
| A throwing setting, or any other name | The envelope, logged once per group. The group stops counting as asking, as for `json`, until its setting answers `messagepack` again. |

- The library's own negotiation still applies beneath. A node that joins before cutting over or without the format turns the write back to the envelope on the next write. With `UseWriteFormatWhen` the stack's `FormatNegotiation` timings come from the router's configuration section, the one the cutover validates (a router without it keeps the stack's defaults).
- A read of a group that does not ask for MessagePack, or is not applied, acknowledged, switched and durable, carries the envelope policy, so a `MigrateOnRead` in the stack's default policy never rewrites it.
- Converting values already stored, and telling when the conversion is complete, are not part of this setting.

### No switch during a key move

While a group's keys move (key move state Preparing to Copied, in either direction), a group that has not switched yet keeps its format. A write that asks for `"messagepack"` writes the envelope and does not ask for the switch, so promoters, the mover and a reverse never meet the in-place keys in two formats.

- Each such write counts `uipath.caching.router.format_switch_held` (tags `group` and `pending`). The first one raises the key move alert `format_switch_held` with the pending format.
- A node also holds a group of its key move registration until it has read that group's state, so a node that restarts in the middle of a move cannot switch before it knows.
- Once the state is Off or Done, the next write of an in-place key asks for the switch again, with no restart. A write of a standard key never asks, so a group at Done that writes only standard keys does not switch. A group that switched before its move started keeps its format.

### Gate over the groups that ask

The gate is one for the stack, so a group that asks for MessagePack waits for every other group that asks. A group that does not ask (`json`, `null`, a name that is not known, or a setting that throws) holds nothing, is never recorded as switched, and may stay on the source path.

A group counts from its first write that asked for MessagePack, and stops counting at the next pass after its setting goes back. The switch of each asking group is recorded separately.

### Back to json

Setting a group back to `json` writes the envelope on the next write. Converted values stay MessagePack and still read. The group does not go back to the older client, since a switched group stays on the library path.

## Writes made while Redis is down

`Redis:DisconnectedWriteReplayLimit` in the router's configuration section (default `0`, off) keeps the sets, removals and swaps the library path makes while its connection is down, and sends them again once Redis is back. It needs `UseWriteFormatWhen`: a limit above zero without it fails the router's creation, and so does a negative one.

### Which writes are kept

- A write is kept only for a group that has cut over and writes MessagePack. Before the cutover nothing is kept: a write made while Redis is down is not sent, and the router writes it through the other client as it always did.
- A group that goes back to the envelope loses its notes. Each note asks the group's policy again when it is sent and ends unsent if the group no longer writes MessagePack.
- A create, a fill and a write made while the connection is up and refused are not kept.
- A batch that writes or removes a key drops the note of that key.

### What a kept write does

- A kept write answers unknown for the note's window plus the settle bound, so the router settles and keeps the key protected. It is never written through the other client as well, because the replay could land over that write.
- Entries of a cut-over group carry a write stamp in an entry frame. Its removals, including batch removals, leave a stamped tombstone that lives 10 minutes, so the longest outage a replay survives is a little under that.
- The group's policy decides this on each call. The stack's `EntryMetadataEnabled`, `WriteStamp` and `RemoveTombstone` stay refused, so a group before its cutover and a router with the limit at `0` write and read the bytes they did before.
- A replayed write tells the other nodes once it has landed, as the layered cache does.
- A note is sent only after a node list view and a clock sample taken since the restore, and only if the tier holds nothing newer. These are the rules of the layered cache's `DisconnectedWriteReplayLimit` (see [Settings](../reference/settings.md)).

### Set the limit on every node

A removal leaves a tombstone unless the node list view drops the limit, and a node reads a tombstone as a miss only with the limit above zero. A node without it would run the origin for a removed key until the tombstone ends, so set the limit on every node of the key space. With the view dropped, a removal deletes the key as it did before.

The limit turns on the replay script, and a refresh or an add then checks for a tombstone in the same step. The read path uses the read script by default (`ReadScriptsEnabled` is on), so reads use it with or without the limit.

## Merged removals

An application often removes a tenant's keys together. The router merges the removals of one cache that arrive while an entry is being sent into one entry on the cache's router topic, so a burst costs its first key and one entry per round after it, not one entry per key.

- **What merges.** A removal that finds nothing being sent is published at once, on its caller, and is the same event as before. Removals that arrive while it is in flight wait and share the next entry, and those that arrive while that entry is in flight share the one after it. A key that is already waiting is sent once; a key whose entry is already being sent is a new removal. A removal waits no longer than the source timeout for its entry.
- **What does not.** Sets, clears, the topics of other versions, direct peer topics and the instance move keep one event per key.
- **What a node reads.** A merged entry is a topic invalidation that names its keys in the property `_removedKeys_`. A node that reads it evicts those keys and keeps the rest of the cache. A node on an older 4.0.0 preview reads it as a clear of the cache's local entries, because its topic reports every invalidation as missed events. That is correct, but its next reads go to Redis again, so finish the rollout before you judge the local hit rate.
- **Bounds.** An entry holds at most 128 keys or 16,384 characters of keys, and at most 8 full entries and the one being filled wait for a cache. A removal that finds them full is published alone at once, as it was before merging, so no removal is dropped.

## Router stream length

The router's stack publishes its events on Redis Streams of its own, and trims each stream at about `2048` entries (`XADD MAXLEN ~`), not at the library default of `32768`. The events are key names, so a stream of that length is small even when it is busy. A node that falls behind the trimmed window gets a missed-events report and clears its local tier for that cache. The same default applies to the streams of an instance move's source.

- **Set it in configuration.** `Broadcast:RedisStreams:MaxLength` in the router's configuration section (with the default section, `Caching:Broadcast:RedisStreams:MaxLength`) takes a whole number of at least `1`; a lower one fails the router's creation. It is the key the stack binds its streams from, so the other `Broadcast:RedisStreams` keys under the router section apply to the router's stack as well.
- **Or in code.** `UseStreamMaxLength(long)` takes the same range and wins over the setting. The order is the builder method, then the setting, then `2048`. There is no value for never trimming. An entry for one topic under `Broadcast:RedisStreams:Topics` in the router's section still sets that topic's own length, after all of these, and is not range-checked.
- **The application is not affected.** Its own streams keep their own `MaxLength`, from its own `Broadcast:RedisStreams` section, and the library default is unchanged. With the default section name the router's section and the application's are one, so a `MaxLength` set there reaches both.
- **Direct peer topics are the exception.** With `UseDirectPeerTopics()` the router's stack also writes the streams the direct caches read, and each write trims the stream at the stack's length. The `2048` default therefore does not apply: the stack keeps its configured `MaxLength`, or the library default. A length you set for the router still applies to those shared streams, so set one no lower than the direct caches' own.
- **The streams expire once no router runs.** The router gives each of its own `router:` streams, and those of an instance move's source, an expiry of 30 days and renews it every 30 minutes while its library runs. There is no setting. Streams that direct caches read get none. A stream first written between two renewals gets its expiry at the next one, so if every router stops before then it stays. Under a `volatile-*` eviction policy a stream with an expiry can be evicted; a node that reads it then clears its local tier for that cache.

## Telemetry

The meter is `UiPath.Caching.Migration`.

| Counter | Counts | Tags |
| --- | --- | --- |
| `uipath.caching.router.local_hit`, `redis_hit`, `stale_served`, `miss`, `factory_runs`, `unavailable`, `unreadable`, `publish_failed`, `pending` | Router calls by result (all names start with `uipath.caching.router.`). | `cache`, `group`, `path`, `path_reason` |
| `uipath.caching.router.mode_change` | Completed transitions. | `mode`, `reason` |
| `uipath.caching.router.library_start_failed` | Failed library starts. | |
| `uipath.caching.router.leave_timed_out` | Leaves of bypass that missed their deadline. | |
| `uipath.caching.router.fill_dropped` | Factory values the store was closed to. The ones an instance move did not store count [`uipath.caching.keymove.fill_not_stored`](key-move.md#counters-on-the-uipathcachingkeymove-meter). | `cache`, `group`, `path`, `path_reason` |
| `uipath.caching.router.fill_undone` | Factory values removed again because a peer had removed the key. `result` is `undone`, `unknown`, `refused`, `superseded` (this node changed the key first), `failed` or `dropped` (too many waited). | `cache`, `group`, `result` |
| `uipath.caching.router.client_fault` | Unexpected client errors answered as a miss or as a write of unknown outcome. | `cache`, `group`, `path`, `path_reason` |
| `uipath.caching.router.cleanup_timed_out` | Cleanup steps that did not finish in their bound and were left running. | |
| `uipath.caching.router.origin_over_cap` | Origin loads that ran over the instance move's origin cap after waiting for a slot. | `cache`, `group` |
| `uipath.caching.router.format_switch_held` | Writes that kept their format because the group's keys move. | `group`, `pending` |
| `uipath.caching.router.bridge` | Bridge messages and failures by result (see above). | `outcome`, `kind` |

`path_reason` is one of `flag`, `predicate_error`, `bypass`, `bypass_flag_error`, `library_unavailable`, `other_client_read`, `other_client_unreadable`, `cutover`, `cutover_state_unknown`, `router_stopped`.

The key move counters, gauges, stage checks (gate ids) and approvals are in [Operating a key move](key-move.md#telemetry-and-gate-ids).
