# Operating a key move

A key move copies the keys of a group from their in-place form to the standard keys of the library (the `{app}{sep}{keyspace}{sep}{name}` layout every direct cache uses), then retires the in-place keys. This page covers running a move once `UseKeyMove` is registered (see [Routing between an existing Redis client and the library](router.md)).

The stage flag expresses the operator’s intent for each group. The leader attempts one transition at a time toward that stage. When a gate fails, the leader waits, records the reason in `BlockingGates`, and raises an alert. Normal stage changes need no approval.

## Get the operations

`UseKeyMove` with at least one group registers `IKeyMoveOperations` as a singleton. Every call reads or writes the group's state in Redis, so any node gives the same answer.

```csharp
var operations = services.GetRequiredService<IKeyMoveOperations>();

// The router keeps retrying a start that fails, and a host must not fail because of it: log the wait's report and wait again.
while (true)
{
    try
    {
        await operations.WaitUntilStartedAsync(cancellationToken);
        break;
    }
    catch (InvalidOperationException ex)
    {
        logger.LogError(ex.InnerException ?? ex, "The key move library has not started yet");
    }
}

await operations.InitializeAsync("orders");
var status = await operations.GetStatusAsync("orders");
// status.Stage, status.BlockingGates, status.BlockedSince, status.Approvals ...
```

A group the application did not register throws `ArgumentException`. A call before the library starts, or after it stops, throws `InvalidOperationException`. `WaitUntilStartedAsync` completes once the library has started (the router may not yet report the library mode), or at once if it already has, so an app can wait for it and then call without a retry. It ends with `OperationCanceledException` when its token is cancelled or the router begins to stop before a start; a stop's exception carries a cancelled token that is not the caller's, so a `when (token.IsCancellationRequested)` filter on the caller's own token does not match it. After a dispose, a start that came first leaves it complete, and one that did not ends it with `OperationCanceledException`; the other calls then throw `InvalidOperationException`. While every start fails, it throws `InvalidOperationException` after 30 seconds, with the last failure as the inner exception, and the start keeps retrying, so a host logs it and waits again, as the example does, and never lets it stop the host (see [the router](router.md#library-that-fails-to-start)). A bypass flag that is on at start keeps the library from starting while no group has cut over, and the wait lasts until it clears or a group cuts over; a failure from before the flag turned on is not reported. Once a group has cut over the library starts under the flag, so the wait completes, or reports a failed start, while the router is still in bypass. After 30 seconds with no failed attempt, a start that hangs or a flag that is on, the router logs a Warning and the wait goes on.

While a listed group has no state record and the node knows no earlier stage, its writes to the group fail closed and the node raises the `state_missing` alert. `InitializeAsync` reads the new record back before it returns, so writes on that node open at once, and other nodes follow at their next state poll.

## Stage flag

Use `StringFlagStageSource` with a string flag getter. It accepts `off`, `copying`, `copied`, and `done`, case-insensitively, and ignores surrounding whitespace.
The numeric strings `0` through `5` remain accepted. `IntFlagStageSource` continues accepting integer flags.

```csharp
var stages = new StringFlagStageSource((group, fallback, cancellationToken) =>
    ValueTask.FromResult<string?>(configuration[$"KeyMove:{group}:Stage"] ?? fallback));
```

The router settings (`UseFlags` on `RouterBuilder`) read their flags through the same `(key, default, token)` getter, so one getter can serve both when its keys cover the group names and the router keys.

Set the flag to the stage you want the group to reach. The leader waits for the required node views and checks the gates at each transition.

| Flag | The group goes to |
| --- | --- |
| `off` (`0`), `1`, `2` | Off. From Preparing or Switching it goes back without moving keys; from Copying or Copied it moves the keys back first. |
| `copying` (`3`) | Copying, through Preparing and Switching. From Copied it goes back to Copying. |
| `copied` (`4`) | Copied, once the mover finds nothing left to move. |
| `done` (`5`) | Done once the close gates pass. |

Preparing and Switching remain automatic intermediate stages. The flag names `preparing` and `switching` are rejected. Numeric flags `1` and `2` still mean off for compatibility.
Reverse stage names and all former stage names are also rejected as flags.
A missing, empty, or unknown flag retains the last valid view. Before any valid read, the node advertises no flag view.
A flag below `done` on a done group only raises the `flag_below_closed` alert.

## Stages

`GetStatusAsync` returns the stage as `KeyMoveStage`.

| Stage | What happens | What the leader checks |
| --- | --- | --- |
| `Off` | Every cache reads and writes its in-place keys. Initialize the group with `InitializeAsync`. | With a forward intent, the leader checks the node adverts, cutover, settled format, server preflight, and standard keyspace. It runs a dry run if a report is needed. The report must account for the keys and fit each Redis primary’s memory headroom. |
| `Preparing` | Every node writes the move's forms. The in-place side still owns the data. | All fresh nodes acknowledge the state. |
| `Switching` | Caches without an origin close their writes while the last in-place writers drain. | The leader waits for acknowledgements and replication. |
| `Copying` | The standard side owns the data. Reads promote keys, and the mover copies the rest. | A confirming pass and idle promotions let the group advance to `Copied`. |
| `Copied` | The mover has accounted for the keys. Reads still fall back to the in-place keys for the residue. | Close requires a soak with no recent canary writes, confirmed node views, in-place readers on every fresh node, and an inventory covering every cache. A cache without an origin must accept refill to close with residue. |
| `Done` | The group uses standard keys, and the leftover in-place keys are swept. | The sweep waits for replication before it records completion. |

The dry run records counts by class, size buckets, estimated memory growth and estimated duration. The leader waits if the report contains ambiguous, blocked or unavailable keys, or keys without a mover target. Use `RunDryRunAsync` when you need an on-demand report or a reverse inventory. Its report never satisfies the start gate: the gate takes only the dry run the leader runs itself under its lease for the current Off identity. For an instance move group the leader scans the source with the mover's own patterns: it counts the keys the mover moves and their size, and waits on a key shared across groups, a key of another type than string, or a scan that an instance failover or restart voided. `RunDryRunAsync` refuses an instance move group. The start gate also refuses a server policy that permits eviction of control records.

### Start evidence

| Gate | What passes |
| --- | --- |
| `start.server_preflight` | Every primary has as many connected replicas as configured, and its eviction policy is `noeviction` or a `volatile-*` policy. The replica count comes from `CLUSTER NODES` on a cluster. A standalone Redis has no count unless `KeyMove:ExpectedReplicasPerMaster` sets one (`replicas_unknown`). When the setting gives the count, more replicas connected than it says block (`replicas_mismatch`), on a cluster too. The check counts the replicas connected at that moment (`ROLE`), not the ones `CLUSTER NODES` lists. The policy comes from `CONFIG GET maxmemory-policy`, or from `INFO memory` when Redis refuses `CONFIG`. Only when Redis gives neither does `KeyMove:EvictionPolicy` stand in, and unset it blocks (`eviction_policy_unknown`). A connection with `AllowAdmin` off refuses both reads in the client, so the policy is then read from the `INFO` of the leader's admin connection. A policy Redis reports that differs from the setting blocks (`eviction_policy_mismatch`). |
| `start.memory_headroom` | On every primary with a finite capacity, `used_memory` plus the full dry-run estimate fits within 80% of that capacity. The configured capacity takes precedence. Otherwise Redis supplies the limit via `CONFIG GET maxmemory`, or a positive `INFO` limit if `CONFIG` is unavailable. Only a zero confirmed by `CONFIG` means unlimited. Missing required readings block start and name the affected primary. |
| `start.cutovers` | Every fresh node has cut over for the group and is out of bypass. |
| `start.format_settled` | Every advertised node reports the group’s format settled. If the group requests MessagePack, the node waits for the switch to be durably recorded. A group with no pending switch can report its current format settled. |
| `start.node_list` | Every advertised node is within `Redis:FormatNegotiation:LivenessWindow` and the leader has observed the same membership throughout the stability window. Joins, departures, and lapses restart the window. The same check applies before close and when starting a reverse. |
| `start.claim_available` | After the other start gates pass, the leader acquires the group's Redis move claim. A competing format or instance move blocks acquisition. Key move groups for the same application can hold their own claims concurrently. |

### Register an instance move

`RouterBuilder.UseInstanceMove(InstanceMoveOptions, configure)` registers the groups and caches of a move from another Redis instance to the router's own connection, with the same `KeyMoveBuilder` calls as `UseKeyMove`. A router runs one of them. On a cluster, the source and destination key prefixes must carry a hash tag, such as `{app}:`, so every record of a group sits on one master. The source prefix also needs a hash tag when the source enforces hash slots or refuses scripts, so a group checkpoint keeps its source records in one slot. The start refuses an untagged prefix in these cases, and the error names the prefix. Otherwise a prefix with no hash tag works, such as `app:`. Every prefix must still hold none of the SCAN glob characters `*`, `?`, `[`, `]` and `\`, or the start cannot verify it. With an instance move, a database from `UseSourceConnection` is taken to be on the source instance: it keeps the source timeout and the delete of other versions' in-place keys for a versioned cache outside the move (a cache of the move has no versions, so that delete never runs for it), and the router's node entry and its cutover records go through the router's own (destination) connection, its stream reader check reads the application's streams over the application's connector, and the source instance has its own entry through the source connector. The entry on the destination is not kept while that connection is down. A write to either instance is given up after one refresh interval, so one that hangs cannot hold the other. `InstanceMoveOptions` takes the source connection, the stage source, the groups and `ClockRegressionBound`, which has no default. By default the destination is the router's own connection, the application's connector, so every other library cache of the application moves to the new instance at once, cold and with no gate. To keep those caches where they are, set `Destination` to a connector of the new instance: the router's stack, its node entry, cutover records, node list and the move's records then use that connector, and the application's connector stays on the source instance. `Destination` must be a separate connector from `Source`. The connector's own key prefix is then the destination's, read from it, and its reads go to the primary; the application's Redis options (`KeyPrefix`, `ReadFrom`) keep describing the application's connector. The router's stack also runs its own stream maintainer on the destination when its topic factory selects Redis Streams, and the stream reader check still scans the application's streams over the application's connector. The application's own maintainer holds the move's streams for the whole move, whatever server its connection reaches, so it does not trim their names while a move runs. The source stack and the router's stack must both use Redis Streams or both use Pub/Sub for an instance move: each library start attempt checks the two selections after the transport is chosen, and a mixed selection refuses the attempt with a message naming both, leaving the sets closed until a later attempt. The application owns the connector: the router does not dispose it. `Destination` must reach a different Redis server from the application's own connection; to move within the application's own database, pass the application's connector object or leave `Destination` unset, because a second connector to the same database would run a second stream maintainer with the router's retention settings. **With a named destination, a Redis set cache outside the move, or an application stream maintainer beside the router stack's (a maintainer registered on the stack counts whatever transport it selects later, so an operator on Pub/Sub may need the flag too), makes creating the router throw an `InvalidOperationException` unless you set `InstanceMove:DestinationIsolated` (or `InstanceMoveOptions.DestinationIsolated`) to assert that the destination is isolated from the application's server.** The library never proves the assertion, and you guarantee the isolation. The check runs once, when the router is created, from the registrations and the configuration alone: it resolves no topic factory and opens no connection, so a refusal fails fast and nothing reaches a Redis server. With the assertion it checks configuration only, with no INFO: it refuses when the application's connector and the destination (or a set's connector and the destination) are configured with an identical endpoint, host and port, whatever the database index (a server may accept SELECT and ignore it). That catches only an identical configured endpoint; aliases, proxies, replicas and DNS names are not covered, and a connector that lists no endpoint gives no evidence. While a move can run, the application's stream maintainer must be registered the standard way, by type through the library's own registration; a ready-made instance, a factory that declares the maintainer as its result or a derived type refuses the router start (a factory that does not declare what it builds is unknown and is not refused, so a maintainer built that way is outside what the router can check), because only the standard registration is built from the options that carry the move's hold and the key exemptions. The registration by type counts as the application's maintainer whatever its options say. Sets with no Redis behind them are never gated. Until the start passes the Redis set caches refuse every call. Set `SlotIndependent` only when no code of the app relies on two keys of the moved caches sharing a hash slot, such as a script, transaction or multi-key command: the start gate needs that promise from every node. With broadcast off (`Caching:BroadcastEnabled` false) a group holds and drains no stream, and its caches move as plain caches. Broadcast must then be off for the source too: off on one side only fails `instance.broadcast_durability`. The pause settings live under `KeyMove:Pause`. See [the instance move pause settings](../reference/settings.md#router-instance-move-pause).

An instance move of a group starts only after a key move of the same group on the same cluster reached Done. The start gate `instance.prior_move` reads the claim records on the source and the destination, and refuses with `closed_swept_claims_required` unless the source holds a closed `rt` claim of the group that the Done stage certified (a claim a key move leaves open, because its sweep is paused or unconfirmed, does not count), and no move claim on either record is pending or open apart from the group's own instance claim. The gate does not look at the keys, so it applies even when every cache of the group already writes standard keys: such a group still has to run a key move to Done once, so the claim exists. The order is to deploy with `UseKeyMove` for the group, run it to Done and let the leader close the claim, then redeploy with `UseInstanceMove` for the same group name (a router runs one of the two), and then send the first `EnableInstanceMoveAsync` for the group. A group name that differs from the one the key move used finds no claim, and the start refuses.

A connector the application wraps around its own, such as one that adds a key prefix, should implement `IRedisConnectorDecorator` and return the wrapped connector from `Inner`. The move opens its own connections from the configuration of the `RedisConnector` underneath, so credentials a configurator sets in code, such as Entra ID token auth or a credential provider, reach them. Without it, the move uses the connection string of the multiplexer, which keeps a password in the string but not those credentials. Implement it only when the move may use the configured options of the wrapped connector. If the wrapped connector's `ConnectionFactory` or an injected multiplexer factory changes endpoints, TLS or credentials, do not implement it; the move then uses the connection string of the live connection, as before.

A cache registered with `Version` (a versioned cache) cannot be part of an instance move: building its client throws `NotSupportedException`. An app that versions a cache by hand in its name, such as a `-v1` suffix, should keep that suffix in the cache name and not map it to the router's `Version` part if the cache must move between instances.

### Review an instance move’s foreign source key listing

These settings describe what the start gates of an instance move read.

Instance move evidence requires Redis or a Redis-compatible server with equivalent native key types, primary topology, and INFO and client inspection commands. A server may load modules, such as the `vectorset` module every Redis 8 loads: the inventory reads the type of every key, and an owned key of a type no cache stores counts as invalid and blocks the start. The destination must permit scripts and INFO inside the publication script. CI runs instance moves on Redis 7.4 and 8.10 and on Valkey 9.0. Durable caches require fresh replication proof on both sides.

Both inventories are scoped to the side's connector key prefix. The `instance.source_inventory` gate and the `instance.destination_empty` gate scan each primary with `SCAN MATCH` on that prefix, so a key outside it, such as another application's key on a shared Redis, is not counted, listed or hashed, and not even its type is read. The scan covers the prefix as the connection writes it and, when the prefix holds no brace, the form that wraps it in a hash tag (`{prefix...}`). On the source it also covers the move's own state records, which sit outside the prefix. A side whose connector has no key prefix has nothing to scope to, so the inventory reads the whole database as before, and every key outside the owned library prefix counts as foreign (source) or as not empty (destination). Inside the prefix the rules stay strict. The library's data, its control records, its broadcast streams under the stack's stream prefix, its node list (`caching:nodes`) and its stream maintainer's lock and quarantine keys, with the ownership proofs they need, never block. Any other key under the prefix is a foreign source key on the source and makes the destination not empty, and a key the library should own that no cache claims counts as invalid. Run one deployment per connector prefix on a shared cluster: two deployments that share a prefix see each other's keys under it and block each other's moves, which is the intended fail-closed result.

A key under the prefix that must stay, such as the router node's own gate key, is named exactly in `InstanceMove:AllowedSourceKeys` (source) or `InstanceMove:AllowedDestinationKeys` (destination), each a list in the router section. An entry is one exact key without the connector prefix, not a glob, so with the prefix `app:` the key `app:router:inventory` is allowed by `router:inventory`; for a side with no prefix the entry is the whole key. A listed key is not counted, listed or hashed when it is a foreign key or a name no cache claims, and the move never copies, deletes or rewrites it. The start refuses the move, with the `start.allowed_key` gate and the reason `src:` or `dst:` followed by the cause and the key, when an allowed key is one a cache could own or scan: it matches the scan pattern of any registered cache on either side, standard or in place, a string, hash or set cache claims it, or it is a name of the library, such as a move or claim record, a broadcast stream, the node list or the stream maintainer's lock or quarantine key. The causes are `cache_pattern`, `cache_claim` and `library_name`. A raw record name of the move on the source, such as `mg:{group}:state` or `:dry`, is refused as `library_name` even when the connector prefix is the library prefix. The start writes the approved keys once to an allowed-keys record of the group on both instances, `mg:{group}:allowed`, before the state leaves `Off`: the state write of the start is guarded by the record's checksum, so no state past `Off` exists without it. The record holds a version, the move epoch of the start, the two sets as exact physical keys (`v1:` followed by the upper-case hex of each key, per side) and a SHA-256 checksum of that content. It is never synced, backfilled or rewritten during the move, and the state hash and the control records carry no allowed keys. The gates, the mover in both directions, the marker sweeper, the close canary, the drain certificate and recovery read the record from both instances, never a node's own settings, so a change of leader during a rolling configuration change cannot copy, overwrite or delete an allowed key. Every inventory after the start, the copy, destination and close inventories and the recovery of a pending start included, leaves out exactly the recorded keys, and the mover reads the record again with every step, so a pass stops when the record changes or stops reading. Every later gated state write stays bound to the record's checksum, which is fixed for the move's life. Recovery that rebuilds a lost state hash never copies allowed keys into it: it checks that the record exists and agrees on both instances, and the move goes on with the recorded keys. The refusal also covers the sweep patterns of every versioned routed cache, those outside the move and their previous versions included, and the dry run takes the settings only when the start would admit them. A record that is missing on either instance, or differs between them or from its checksum, stops all of them with `allowed_keys_unreadable:abort_the_move_and_start_it_again`: they touch nothing, recovery refuses to rebuild the state, and the `instance_allowed_keys_unreadable` alert is raised. Aborting the move to `Off` never needs the record. The record is deleted when the state is back at `Off` and when the sweep of a finished move is confirmed. An empty entry is refused at startup. The count and digest below still apply to whatever the allowed keys leave inside the prefix on the source.

A cache the application builds itself with the cache factory, from a `CacheDefinition`, is added with `KeyMoveBuilder.AddFactoryCache(definition)`. The move leaves its keys alone on both instances: it neither copies nor deletes them, and the inventories do not count them. The cache starts cold on the destination, and its old source keys expire or leave with the old server. The move computes the literal start of the cache's keys from the application's Redis key strategy and the definition's `PrefixCacheKeyStrategy` prefix, in the plain form and, with a shard key format, the hash-tagged form with its opening brace. Both forms become allowed key prefixes on both sides, and a prefix that another one already starts is merged into it. A key under such a prefix is left out only when the inventory finds it foreign or a name no cache claims: a key that a registered cache, a set, a stream or a move record claims still counts. The start refuses a prefix whose text starts, or is started by, the literal start of a registered cache's scan pattern on either side, a key a cache claims, or a name of the library, with `start.allowed_key` and the cause `prefix_cache_pattern`, `prefix_cache_claim` or `prefix_library_name`. A mover pass that meets a key under a prefix in a cache's scan fails, raises `instance_allowed_prefix_conflict`, and never counts the key as drained. The record keeps the prefixes beside the allowed keys, as `v2:`, the hex keys, `|` and the hex prefixes; a side with no prefix stays `v1:`. A node of an earlier build cannot read a `v2:` record, so it touches nothing and reports `allowed_keys_unreadable`. Every node that adds factory caches lists a token of its prefixes in the cache set it advertises for each group of the move. An earlier build then sees a cache set that no state holds and refuses the start with `start.cache_set`, and the start refuses with `prefix_fleet:` and the node names when a fresh node advertises another set of prefixes or none. A factory cache needs an instance move and a `PrefixCacheKeyStrategy` whose prefix has no brace and no white space at its ends. The application's Redis key strategy must be a built-in one, and the provider may not have a key strategy of its own.

Finish or abort any active instance move before upgrading to this version: a move started on an earlier build has no allowed-keys record (an earlier build kept the keys in the state hash, which this version ignores), so the mover and the copy and close gates refuse it with `allowed_keys_unreadable`; abort it and start the move again.

For instance move preflight, review the foreign keys under the source's connector prefix in the selected source database through an authorized binary-safe inventory of its primaries. Use each complete physical key, including any connector prefix, and encode the bytes of each key as uppercase hexadecimal. Deduplicate and sort the hex lines in ordinal order, with one LF after each line. Take SHA-256 of those bytes. For a file already containing one uppercase hex key per line, `LC_ALL=C sort -u foreign-source-keys.hex | sha256sum` computes the digest.

For a nonempty listing, set `InstanceMove:AllowedForeignSourceKeyCount` to the number of distinct keys and `InstanceMove:AllowedForeignSourceKeyListingSha256` to that digest in the router section. For an empty listing, leave the count at zero and omit the digest. The gate reports the live count and digest without logging the keys. If the listing changes, inspect it again before updating the two settings. `InstanceMove:ForeignSourceKeyListingMaxBytes` limits the retained listing and defaults to 67,108,864 bytes. Each distinct entry is charged 128 bytes plus four bytes per byte of the physical key. For example, a 50-byte key uses 328 bytes of the budget. A zero budget permits an empty foreign listing. The `foreign_source_key_listing_budget_exceeded` reason reports the limit.

At X1, each destination primary must have room for the total source dataset multiplied by `InstanceMove:CapacityGrowthFactor` (decimal, default `1.25`) plus `InstanceMove:CapacityReserveBytes` (bytes, default `67,108,864`). The gate uses the destination's positive Redis `maxmemory` minus its current `used_memory`. A missing reading or finite limit blocks admission. The dedicated preflight connection reads `used_memory` less `used_memory_startup` from `INFO memory`, or used memory alone when startup usage is unavailable. This includes per-key hashtable overhead. The check is an admission margin. The copy's runtime headroom guard provides protection while the destination grows.

On a slot-enforced destination, the busiest slot's estimated bytes must fit within 20% of the smallest destination shard. The estimate uses its inventory count, the average source bytes per key from `INFO keyspace` and the same growth factor. Every SCAN repeat counts toward the estimate, with zero downward allowance for repeats, so repeats consume capacity margin. A slot with unusually large keys can still exceed the estimate. The inventory reads SCAN pages and pipelines TYPE lookups for each page. It stops if Redis reports modules whose key types the inventory cannot enumerate.

For instance moves, the start, switching, copy and close checks authorize one group and transition identity for the lifetime of the evidence. An instance move copies string and hash keys. A hash key is copied as raw bytes with its whole-key deadline. The start and copy checks refuse a group whose source holds a hash with more fields than the largest `MaxHashFields` of the group's hash caches (gate `start.hash_too_large`, with the count). A hash with a field TTL fails the copy pass with the alert `instance_hash_refused`. A group with a NoOrigin cache enters Switching before Copying. A group backed entirely by origins enters Copying directly from Preparing.

During an instance move, `ClearAsync` deletes the cache's keys on both instances through the move's delete program, and the node acknowledges no newer state until it ends. It throws `CacheUnavailableException` when a delete is refused or not proven, when a failover, restart or reconnect of either instance voids the key scan, or when the move turns back or restarts meanwhile. A NoOrigin cache cannot be cleared in Switching or in a reverse Preparing, where its deletes are closed: the Clear throws before it announces anything. Retry once the group has left that state.

Gated state writes refuse an active operator or automatic hold. Redis enforces the approval deadline when the write executes, with a reserve for clock skew. The WATCH fallback uses a same-slot key with an absolute expiration. A replacement leader reads the current evidence again for a pending transition, including after the commit marker. If either Redis generation changes, publication waits for reconciliation. The commit marker still prevents abandonment.

### Leave leftover in-place keys on the source

An application that wrote keys in the old in-place format may still hold some after its caches moved on: a key that matches the in-place pattern of a registered string or hash cache of the move but that no scan of the move selects. Such a key is a leftover. By default it blocks the start, as an invalid key when it sits under the data affix and as a foreign source key when it does not. `InstanceMove:Leftovers` lets the start leave a capped number of them on the source, in the router section:

- `InstanceMove:Leftovers:MaxInPlaceKeys`, a count, default `0`.
- `InstanceMove:Leftovers:MaxInPlacePercent`, a decimal from `0` to `100`, default `0`. The percent applies to the owned data keys of the same source inventory, rounded down.
- `InstanceMove:Leftovers:RequireExpiry`, a boolean, default `true`. A leftover is tolerated only when it has an expiry (see below).
- `InstanceMove:Leftovers:LogKeyNames`, a boolean, default `false`. The start report then names the 20 smallest tolerated keys, in the order of their bytes (see below).

When both are set the larger cap applies: `max(MaxInPlaceKeys, floor(movable * MaxInPlacePercent / 100))`, where `movable` counts each owned data key once even if a scan returned it twice. Tolerance is on when either setting is above zero, and it stays on for the whole move: a percent cap that falls to zero because the data has drained is not the same as a deployment that tolerates nothing. A negative value or a percent above `100` is refused at startup. The defaults tolerate nothing, so a deployment that sets neither setting behaves as before: each leftover counts as invalid or foreign, and an existing `AllowedForeignSourceKeyCount` and digest still approve the foreign ones.

A key is a leftover only when no scan of the move could ever select it. It must match an in-place pattern of a string or hash cache in the move's groups and be taken as its own by that cache's in-place key map and ownership predicate (one that throws takes nothing), and none of the following may hold: a final-format scan pattern of any registered cache (routed versions included) matches it, a cache or set claims it, it is a name of the library, or its Redis type is not a native one. The leftover listing has a budget of its own, the default of the foreign key listing, and `ForeignSourceKeyListingMaxBytes` applies to foreign keys only. A listing that outgrows its budget keeps counting: the keys past it are counted by a hash of their name, their names are not kept, the digest then covers the listed keys only, and the reports show the unlisted count as `in_place_unlisted`. The 20 smallest names are kept apart, so the start report names the same keys whatever order the scan met them in. The overflow is diagnostic and never blocks the start within the cap or the close. With no cap, nothing is classified as a leftover at the start: the keys are the foreign or invalid keys they were before, listed within `ForeignSourceKeyListingMaxBytes` as before. A key that fails this test keeps its class and is never tolerated. Sets never leave leftovers. The destination does not tolerate leftovers: a key of that shape on it still makes it not empty.

The `instance.source_inventory` gate prints the count and the cap beside the other counts:

```
invalid=0,foreign_source_keys=0,in_place=3/10,in_place_no_ttl=0,base=1000,listing=not_collected
```

With a cap above zero, leftovers do not count as invalid or foreign, and the start passes while `in_place` stays within the cap. `base` is the owned data key count the percent applies to and `in_place_no_ttl` the leftovers with no expiry. Above the cap the start is refused with `in_place_over_cap:in_place=C/CAP,in_place_no_ttl=K,base=B,caches=a=1;b=2,in_place_listing=<sha256>`, where `caches` holds the leftovers of each cache and the listing is the SHA-256 of the distinct physical keys, computed as the foreign listing is. No key name is logged by default: review the keys with an authorized inventory of the source and compare the digest. When a cap is set, an approval of foreign keys must not list a key the cap now tolerates, or its count and digest no longer match.

Expiry. The source inventory reads `PTTL` for each leftover, pipelined with the page of keys it came from. Owned data keys are never read for their expiry. A hash that has field expiries and no key expiry counts as having none. A key the scan returns twice is one key, and a read that found it without an expiry decides. With `RequireExpiry` on and a cap above zero, a leftover with no expiry blocks the start whatever the caps say: it is counted in `in_place_no_ttl` on the gate line, and the gate line is raised even when `invalid` and `foreign_source_keys` are within their approvals. The reason is the rollback: a deployment rolled back to a build that reads the in-place names serves a leftover's old value, which ends by itself when the key expires and otherwise lasts until a write replaces it. An operator who accepts permanent leftovers sets `RequireExpiry` to `false`.

Key names. Names may hold personal data, so the alert, the gate line and the metrics carry counts and a digest only. With `LogKeyNames` on, the `instance_leftovers_tolerated` alert also carries `keys=` and a JSON array of the 20 smallest tolerated physical keys, connector prefix included, in the order of their bytes. The over-cap refusal and the close alert never carry names.

What a tolerated key means:

- It stays on the source. The instance move never copies, reads or deletes it, its sweep after Done included, because the instance mover and its sweep scan only the standard key patterns of the move's caches. The destination never receives it.
- It stays until it expires or the source is retired, and is lost then. Its data is not in the new format on the destination, so a cache read after the move misses it.
- If the application is rolled back to a build that reads the in-place names after the move, a tolerated key serves its old value until it expires. That is why an expiry is required by default.
- The close gate never refuses a leftover that passed the safety test, whatever the caps of the leader that runs it: the caps are not stored with the move, so a replacement leader with other caps, with none, or with a percent cap whose data has drained, closes what the start tolerated. It raises the `instance_leftovers_grew` alert only when that leader's cap is above zero and the count passes it, for example because something wrote more in-place keys during the move; with no cap, or a percent cap of a drained base, it raises none. A leader that takes over a pending close reports the leftovers it finds the same way, with the alert and the gauges. A key that fails the safety test keeps its class at the close as before.

A start that passes with leftovers raises the `instance_leftovers_tolerated` alert once its transition is bound, with the counts and the digest in the detail. The gauges `uipath.caching.keymove.leftover_keys` and `uipath.caching.keymove.leftover_cap` report the count and the cap of each group, tagged `group` and `kind` (`in_place`).

A set whose scan pattern matches a key and whose key map throws on it is no longer reported as a foreign key. Only the key map the drain of the scanned side reads is asked: the old side's on the source and the new side's on the destination. The set drain fails on the same key at the close, so the source inventory counts it as invalid and the start is refused until the key or the map is fixed.

### Claim and timing options

`UseKeyMove` wires the claim automatically. With a library key prefix of `orders:` and an application `KeyNamespace` of `Orders`, the claim lives at `orders:mx:{orders}` under the connector's key prefix. The claim stays held while the move is active, including across leader changes. The leader uses its 30-second lease, renewed every 10 seconds, and waits 60 seconds before releasing a pending claim with no matching state token.

If a Redis failover loses the claim and another move acquires it first, the leader sets an operator hold with reason `claim_conflict`.

In Done, the mover deletes leftover in-place keys that belong to the group's managed caches and map back to their original key. After an empty pass, it waits out the replica lag window and checks the masters for any keys that resurfaced. The leader confirms the deletes and the sweep marker in Redis before closing the claim. `RemoveGroup` can then remove the completed group. A paused or unconfirmed sweep keeps the claim open.

Set timing overrides under `KeyMove` in the section passed to `AddCachingRouter`. For example, with `sectionName: "RouterCaching"`, set `RouterCaching:KeyMove:MoverPollInterval` to `00:00:03`. The router validates positive durations at startup and applies changes on restart. See [the key move settings reference](../reference/settings.md#router-key-move).

| Key | Default | What it controls |
|---|---|---|
| `KeyMove:AckStableWindow` | 2 minutes | Every node must acknowledge Preparing and the node view must stay unchanged for this window before the leader steps directly into Copying. |
| `KeyMove:CloseDelay` | Longest source TTL, capped at 7 days | How long the group stays Copied before Close, giving old in-place values time to expire. |
| `KeyMove:CloseConfirm` | 2 minutes | How long every node's flag view must stay at the closing stage or above before Close. |
| `KeyMove:MoverPassInterval` | 30 seconds | Minimum time between the starts of two mover passes of a unit. |
| `KeyMove:MoverPollInterval` | 2 seconds | How often the mover host checks state and units. |
| `KeyMove:PromotionTimeout` | 20 seconds | How long a read can spend promoting one key before giving up. |

Set the mover's pace under `KeyMove:Mover`, for example `RouterCaching:KeyMove:Mover:StartKeysPerSecond`. The rates count per scan unit, one per Redis primary. An instance move's mover keeps the same rates, with each group as one unit. The rate's pauses and schedule windows do not hold it: it waits only on its memory headroom check. It ramps only while the health read succeeds and no pause of the rate is in force, so without `allowAdmin=true` an instance move stays at `StartKeysPerSecond` and `StartBytesPerSecond`. Raise them to move faster. Changes apply live, on the next evaluation. A value the validator refuses fails the start, and on a reload it leaves the last valid rates in use. While the mover moves keys, each unit starts at `StartKeysPerSecond` and `StartBytesPerSecond`. It grows by `IncreaseStep` every `IncreaseInterval` while the unit moves keys and Redis stays healthy, up to the maximum, and backs off on load. The mover reads the load of each primary with `INFO`, so the app's connections need `allowAdmin=true`. Without it the read fails, the rate stays red and the mover waits. A dry run raises the `dry_run_paused` alert once for each kind of pause, with the cause. When the health read fails, the leader's start dry run stops and records `start.dry_run:paused` with the same detail, then runs again after `DryRunRetry`. Any other pause, such as a schedule window or a red reading, makes it wait as before. Each dry run reads keys at the starting rate in force when it begins, and never ramps up. An amber reading slows it until that run ends. Its estimated duration assumes the starting rate. See [the mover pace settings](../reference/settings.md#router-key-move-mover-pace).

## Exception approvals

`ApproveAsync` stores an exception for the current state identity. Pass exactly the confirmation text returned by `KeyMoveApprovalKinds.ConfirmTextOf(kind)`. `Approvals` in the status lists the active exceptions.

| Kind | Effect | Confirm text |
| --- | --- | --- |
| `force_reverse` | Starts a step back past a failing reverse node gate. The retirement and release checks still apply. | `reverse although a node does not meet the reverse gates` |
| `abandon` | Starts a closed group cold when every managed cache accepts a refill. | `abandon the move and start every cache of the group cold` |
| `drain_discard` | Deletes the sets a set cache leaves on the side the next step leaves behind: the old side at Close, the new side on the way back to Off. It covers the sets and member counts at the time of the approval, and a pop or remove since voids it. | `delete the members left on the drained side of the group's set caches` |

Close waits until the old side of every set cache holds no set (`close.sets_drained`), so a set that is only read, never popped, blocks it until a `drain_discard`. The start refuses a set on the new side (`start.receiving_sets`), and the way back to Off waits for the new side to be empty (`receiving_not_empty`, gate `way_back.sets_drained`). `RemoveGroup` refuses a done group while a fresh node, this one included, still keys a set cache of the group on the old side: switch the set cache to the new keys on every node first. Switch them only after Close: before the group is done, a set cache on the new keys refuses every call, and the start, Close and the way back to Off wait while any node keys one there (`sets.new_side_before_done`). The start also refuses while any node registers a cache of the group with no source, and so does `abandon` from Done, which also waits while any advert is stale. Over two instances a set cache keys the same on both sides, so these new-side checks and the `RemoveGroup` layout check do not apply there. `RemoveGroup` also refuses while no node advertises or any advert is stale, and the alert `remove_sets_on_old_keys` names the nodes that block it. These checks read the node list: a node absent from it, and a rollback after `RemoveGroup`, are not fenced. Do not roll back below this build after `RemoveGroup`.

`EnableInstanceMoveAsync(group, confirm)` sends the first enable of an instance move group, with the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)` returns. It writes and spends the enrollment pair on both instances and creates the group's state in Off, under the leader lease of the node that leads the group, and raises the `enrollment_created` report. Only that node runs it: any other node, the leader while a step of the group runs, or a node that lost the lease during the enable answers `LeaseBusy`, so send the command again until it answers `Created` or `AlreadyEnabled`. Any node answers `AlreadyEnabled` once the group has a state past its first enable, so a repeated enable writes nothing. `Refused` means the records do not allow the enable, and a resend does not help until they change; the reason comes in an `enable_refused` alert, raised once per group and reason until an enable succeeds. Init can finish an interrupted first enable or refresh an existing Off identity, and it refuses to create Off from absence after the enrollment is spent.

Send the first enable once per group. If both instances lose every record of the group, including the enrollment pair, a repeated enable cannot be told from the first: it starts the move over from Off, and values cached under the lost state may be served stale or lost. The recovery for that case is `ForceInitializeAsync(group, confirm, operatorId, reason)`, with the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceInitialize)` returns. It creates Off with an epoch above the highest one the node acts on or any node of the node list acknowledges, and never below the server clock, so no old writer passes its checks, and records the operator, the reason and the time. A node that has never known a state of the group, such as one started after the loss, adds no epoch; when every node that lists the group is such a node, the epoch is the server clock's, as for a first enable. It answers `Refused`, with the reason in a `force_init_refused` alert, while the node list cannot be read, is empty, holds a stale advert or has changed within `KeyMove:NodeListStableWindow`, while a node that lists the group knew a state and acknowledges no identity, while no node acts on an epoch of the group, or while a control record of the group survives on either instance. The node samples the node list at each lease renewal while the group has no state and at each send, so a send on a node list it has not watched for the window is refused and a resend after the window goes on. A durable state answers `AlreadyEnabled`, a node that does not lead the group answers `LeaseBusy`, and a surviving enrollment pair is replaced. A resend must repeat the same operator and reason: it finishes a pending forced Off, and one with other texts is refused. If the floor rose above a pending forced Off since its first send, a resend with the same texts drops it and its control records and starts over above the floor, with a `force_init_replaced` alert. A resend also starts over when a pending forced Off stopped before its commit marker and cannot resume. One that began its commit or holds a repair or quarantine is kept and refused. Data written during the lost move may be gone.

## Holds

`HoldAsync(group, reason)` keeps the group at its stage until `ResumeAsync`. A step back still runs while a group is held. The move also holds itself, for example when a node without key move support joins or canary keys are counted. `AutomaticHold` shows that reason. `ResumeAsync` clears both kinds after pending contract keys are reconciled. Its result gives the refusal reason and any keys still pending.

## Why a group waits

When the leader's last step took no step, `BlockingGates` lists each reason as `code:detail`. The detail names the failing gate IDs, for example `start_blocked:start.dry_run,start.release_floor`. `BlockedSince` is when the leader first saw those reasons. Both clear once a step is taken.

Common codes:

- `start_blocked`: a start gate fails.
- `stage_pending`: the stage waits for the mover, such as `copied:drain.confirming_pass`.
- `close_pending`: a close gate fails.
- `receiving_not_empty`: the new side of a set cache holds a set on the way back to Off.
- `reverse_blocked`: a reverse gate fails.
- `held`: an operator or automatic hold.
- `gate_override`: a forced reverse went past a node gate.
- `abandon_started`: the leader began an approved cold start.

### Lost instance witness repair state

Resume a repair whose state hash survives. If the hash is absent and the controls still name the lost repair, contact support with the exact surviving repair identity. Under the destination lease, support can quarantine that identity. Quarantine fences both sets of controls at a fresh epoch and keeps the controls and state pending. The leader can resume interrupted fencing.

Support releases the exact quarantined identity under the destination lease. If the witness evidence shows one side rolled back, support needs a complete inventory of move-owned keys in the affected slots. Release repairs the affected data and verifies a fresh checkpoint before publishing the recovered stage. Missing or conflicting evidence keeps the group pending, and its operator hold stays in place until publication.

## Rolling back

| From | How | What happens |
| --- | --- | --- |
| `Off` | Nothing to do. | Nothing was written. |
| `Preparing`, `Switching` | Set the flag to `off`. | The group returns to `Off`. Nothing was moved. |
| `Copying`, `Copied` | Set the flag to `off`. If a reverse node gate fails, `force_reverse` is available. | The group steps back with `Reverse` set. It walks `returning`, `copying-back` and `copied-back` while the mover copies the standard keys back. The retirement pass must clear the old markers. At `copied-back`, a complete, unchanged reverse inventory lets the leader sweep the standard keys and return to `Off`. A cache without an origin must accept refill if it still has residue. |
| `Copied` | Set the flag to `copying`. | The group returns to `Copying`. |
| `Done` | No step back. Approve `abandon` for caches that accept a refill. | Every cache of the group starts cold on its standard keys. |

With `Reverse` set, enum values `Preparing`, `Copying` and `Copied` display as `returning`, `copying-back` and `copied-back`, respectively.
A released reverse group returns to `Off`, displayed as `off`.

During `returning`, a same-slot conditional create on a custom in-place source layout checks both keys and retires an observed, nonservable in-place row in one script. For different Redis Cluster slots, the create checks that the in-place key is physically absent, then creates the standard key only if absent and under the same move identity. An in-place row that would require cross-slot retirement causes an unsent result and increments `uipath.caching.keymove.reverse_create_cross_slot` with the cache and group tags.

A step back starts only once a node has shown the lower flag for 60 seconds without a change. A flag that comes back up within that time asks for nothing. A flag raised while a reverse runs waits until the group is `Off` again.

Keep the code that reads the in-place keys deployed throughout the move. Nodes advertise the release floor from the running library and advertise in-place readers from their group registration. Start checks the release floor on every fresh node. Close checks each node’s readiness and waits for every fresh node to advertise the group’s readers.

## Controls at a glance

Each control a move uses, in the order a group meets them. Live means a node picks up a change with no restart. Restart means a new release or a restarted process.

| Control | Default | Live or restart | Allowed changes | Refused or one way |
| --- | --- | --- | --- | --- |
| `UseBypassWhen` on the router | Off: no setting means the library path | Live, polled every 2 seconds by default | On or off at any time. Leaving bypass waits for subscriptions and pending writes. | Ignored for a group that has cut over or switched. A node in bypass blocks a start. |
| `UseCutoverWhen` on the router (or `UseFlags`) | No cutover | Live, polled every 2 seconds by default | On at any time. Off before the group's switch is recorded. | Once the switch is recorded the group stays on the library path whatever the setting says. The record is never undone. |
| `UseWriteFormatWhen` on the router (or `UseFlags`) | `null`, the envelope | Live, polled every 30 seconds by default | `messagepack` writes MessagePack once the group is cut over, acknowledged and switched and the gate is open. `json` writes the envelope on the next write. | No switch while the group's keys move (`uipath.caching.router.format_switch_held`). Converted values stay MessagePack and still read. |
| `FormatNegotiation:Mode` | `Auto` | Restart | `Auto` or `Force` | None. |
| `Serializer.Write` and `Serializer.MigrateOnRead` of a policy | `json`, and no rewrite when no policy sets `MigrateOnRead` | Restart | Turn the rewrite on once the format is written. Turn it off at any time. | A rewrite is upward only and is never undone. Both formats stay readable. |
| Running library’s release floor | Advertised by nodes running the intent model | Restart | Deploy a qualifying build to every node. | A missing floor advert blocks start (`start.release_floor`). |
| Stage flag (`IMigrationStageSource`) | No view until the first valid read, so the group stays `Off` | Live, polled every 2 seconds from `Preparing` to `Copied`, and at `Off` for a group added with `listed: true`. Polled every 60 seconds otherwise | Up at any time, one stage per step, each through its gates. Down from `Preparing` to `Copied` after the lower flag held for 60 seconds. | A missing or unknown value keeps the last view. Below `done` on a `Done` group only raises `flag_below_closed`. |
| `HoldAsync` and `ResumeAsync` | Not held | Live command | Hold or resume at any stage. | A hold never changes the flag. A step back still runs while held. |
| `KeyMove:Pause` under the router section (an instance move's failure tolerance) | 3 failures in an hour, a 5 minute soak | Live, read on each leader pass | Any value in range. | A value out of range fails the start. On a reload it leaves the last valid settings in use. |
| `KeyMove:ClockSkewBound` under the router section | 2 seconds | Restart | A positive duration, or `-00:00:00.001` to turn the check off. | A server clock further off blocks the start (`clock_skew`). |
| `KeyMove:Mover` under the router section (the mover's rate) | 1,000 keys and 10 MiB per second at the start of a unit | Live, read on each evaluation | Any value the validator accepts. | A refused value, such as a rate under its floor, fails the start. On a reload it leaves the last valid value in use. |
| In-place reader registration | Advertised for each group with registered caches | Restart | Keep the group’s readers registered until the move is done and swept. | `close.in_place_readers` waits for every fresh node. |
| `KeyMove:NodeListStableWindow` under the router section | Twice `Redis:FormatNegotiation:LivenessWindow` | Restart | Set a positive duration such as `00:05:00`. | A stale advertisement blocks even after the window has elapsed. |
| `KeyMove:ExpectedReplicasPerMaster` under the router section | Unset: read from `CLUSTER NODES`, and none on a standalone Redis | Restart | Set the replicas each primary is configured with, 0 or more. A standalone Redis needs it. | Unset on a standalone Redis, `start.server_preflight` blocks with `replicas_unknown`. Fewer connected replicas than configured block (`replica_unhealthy`). More block too (`replicas_mismatch`), at the start and before each later forward step. A replica that is down during every check goes unseen. |
| `KeyMove:EvictionPolicy` under the router section | Unset | Restart | Set the `maxmemory-policy` of every primary, such as `noeviction`, for a Redis that refuses both `CONFIG GET` and `INFO memory`. | Used only when Redis reports no policy. A reported policy that differs blocks (`eviction_policy_mismatch`), and an attested `allkeys-*` policy blocks. |
| `KeyMove:MemoryCapacityBytes` under the router section | Unset | Restart | Set a positive capacity in bytes per primary. Use this setting for managed Redis when the service reports a misleading or missing limit. | The setting takes precedence over the Redis limit. A primary with a finite capacity still has to report its memory usage. |
| Close (`done`) | Not closed | Live, through the flag | Once the close gates pass. | One way. The only exit is `abandon`, which starts every cache of the group cold. |

Keep `UseKeyMove` and the code that reads the in-place keys registered while a step back is possible, that is, until the group is `Done` and swept.

## What a call answers during a move

While a group's keys move, no cache or hash cache call throws because of the move or of a store that cannot answer. A call answers as the library does on a store fault:

- **Reads.** A read that got no answer is a miss: null, false, an empty hash or no expiry. It counts `uipath.caching.router.unavailable`.
- **Read-through.** `GetOrAddAsync` runs the factory once and returns its value. After a read with no answer it stores nothing. A fill the store is closed to is dropped and counts `uipath.caching.router.fill_dropped`.
- **Writes.** A write that is closed, refused or of unknown outcome returns false. `SetIfChangedAsync` reports `Failed` and `TryFillAsync` reports `Failed`. Check the result of a write whose value lives only in the cache.
- **Members with no checked form.** On a string cache, `RefreshAsync` returns false and `SetIfChangedAsync` reports `Failed` from Preparing until the group is removed. On a hash cache, a write or refresh that carries metadata returns false where the in-place format cannot hold it. Each counts `uipath.caching.keymove.member_refused`, tagged `cache`, `group` and `reason` (`refresh`, `set_if_changed`, `hash_metadata`).
- **After the router stops.** A read is a miss, `GetOrAddAsync` returns the factory's value and a write returns false.
- **Unexpected client errors.** An error of a store step that the library did not expect is answered the same way: a read is a miss and a write is settled as unknown. It counts `uipath.caching.router.client_fault` and is logged at most once per 30 seconds.

Still thrown: argument errors, the caller's own cancellation, whatever the caller's factory throws, `ClearAsync` during a move, `SetMetadataAsync`, and the members a source route refuses.

A value the store did not take is kept in the local tier of a cache with an origin, up to its `LocalCap`, so the next call on that node does not run the factory again. A peer's write, a gap in the events and a local write that commits evict it, as for any local copy. The value is kept only while the cache is subscribed to peer events: without them no peer write could evict it, so the factory runs on each call until the subscription is back. A cache with no origin keeps none.

During an instance move:

- `TryAddAsync` returns false from Preparing to Copied. A caller that reads false as "another caller holds the claim" does not take the claim until the move is Done.
- The fill of a miss is refused in Copying and Copied, so the local keep above is what stops the factory from running on every call.
- While the source instance is down, at most 64 origin loads run at once per node, across the caches of the group. A load over the cap waits for a slot for up to the router's source timeout (`UseSourceTimeout`; by default the source client's timeout with `UseSourceConnection`, at most 30 seconds, else 30 seconds), then runs and counts `uipath.caching.router.origin_over_cap`.

A cache with no origin takes no write in Switching and in the reverse stages: the write returns false at once.

Alert on `uipath.caching.router.unavailable`, `uipath.caching.router.fill_dropped` and `uipath.caching.router.client_fault`: they are the only sign of a store that cannot answer, now that no call throws.

## Values with a stale window

A group whose caches write entry frames with a stale window (`FailSafeDistributedEnabled` on a policy, see [Fail-safe from the Redis copy](resilience.md#fail-safe-from-the-redis-copy)) moves them by their logical life.

- **The moved life.** A key that holds a windowed frame moves with the key's TTL less the window, and no later than the frame's expiration. A key with no expiry keeps none, unless it holds a windowed frame: that frame counts as expired, whatever its frame expiration says. An expired frame is not promoted. The value is written plain to the standard key: neither the window nor the validators move, and the next write under the policy frames the key again. The router keeps no local copy of a value it read from a windowed frame.
- **`MaxSourceTtl`.** The canary check counts the key's TTL from the switch and compares it with `MaxSourceTtl`. A group under fail-safe from the Redis copy sets `KeyMoveCacheRegistration.MaxSourceTtl` to at least the longest lifetime plus the window.
- **No windowed frame behind the router.** The router's stack refuses `EntryMetadataEnabled` (see [the router](router.md)), so for every key it serves it is a node without the option. Its value reads, fills and promotions judge a frame correctly. `ContainsAsync`, the TTL commands, `RefreshAsync` and `TryAddAsync` do not, and the rollback steps in [Fail-safe from the Redis copy](resilience.md#rollback) list how. So three rules hold:
  1. Before. A group goes behind the router as a node loses the option: steps 1 and 2 of the rollback come first, for every policy that writes the group's keys. The count of `frame_windowed` in the group is zero before the router's build starts.
  2. During. No policy writes a windowed frame to those keys while a router node serves them. Step 2 of the rollout cannot end there, because the router's stack never advertises `frame1`. Where the transport shows a router node, format negotiation keeps frames back. A router node the transport does not show is yours to know, as any node with the option off is.
  3. If a rule was skipped. The moved life and the canary check keep a stale value from being served and a window from becoming fresh life in the target. The four commands stay wrong for as long as the left-over frames live. The node logs one warning when it reads a windowed frame with the option off.

## Telemetry and gate IDs

The meter `UiPath.Caching.KeyMove` has these counters:

- `uipath.caching.keymove.member_refused`, tagged `cache`, `group` and `reason`, counts a call the move has no checked form for: `refresh`, `set_if_changed` or `hash_metadata`. The call returned false or `Failed`.
- `uipath.caching.keymove.exception_operations`, tagged `group` and `operation`, counts abandon and forced reverse.
- `uipath.caching.keymove.gate_overrides`, tagged `group` and `gate`, counts each node gate a forced reverse bypassed.
- `uipath.caching.keymove.canary_keys`, tagged `group`: keys counted as written after the switch during a forward move. This metric is forward-only.
- `uipath.caching.keymove.marker_orphans`, tagged `group`: markers that no generation owns.
- `uipath.caching.keymove.marker_cleanup_failures`, tagged `group`: cleanups of a writer's marker after a landed reverse move that failed. The move still counts as done, and the sweeper cleans the marker.
- `uipath.caching.keymove.witness_busy`, tagged `group`, `side`, and `reason`, counts token-cap refusals with reason `token_cap`.
- `uipath.caching.keymove.contract_broken`, tagged `group` and `side`, counts writes whose proof found a witness or token lost; the writer refuses further writes to that group for that move. A server that cannot serve (`READONLY`, `OOM`, `BUSY`, `LOADING`) does not count.
- `uipath.caching.keymove.checked_busy`, tagged `group`, `side`, and `reason`, counts checked writes held by `watch_contention` or `journal_pending`.

Progress of each group, from the state and counts the leader and the movers already hold. No cache call writes them, and only the leader reads Redis for them: once on its first step after it takes the lease, and again when the direction changes.

- `uipath.caching.keymove.stage`, a gauge of 1 tagged `group`, `stage` (as the status shows it, such as `copying` or `returning`), `direction` and `held` (`none`, `operator` or `automatic`). Only the group's leader reports it.
- `uipath.caching.keymove.stage_durable`, a gauge tagged `group`: 1 while the state is durable.
- `uipath.caching.keymove.stage_age`, a gauge in seconds tagged `group`, `stage` and `direction`: how long ago the group entered its stage, at the leader's last step. The entry time is the clock of the node that made the transition, so clock skew between nodes shifts the age.
- `uipath.caching.keymove.stage_duration`, a histogram in seconds tagged `group`, `stage` and `direction`: the time spent in a stage the leader saw the group leave, from the stored entry times. A transition across a change of leader is not recorded. Its count is the number of transitions.
- `uipath.caching.keymove.keys_total`, a gauge tagged `group` and `cache`: the keys the leader's last start dry run found to move. A new leader, or one that sees the direction change, reads the stored report of that direction once.
- `uipath.caching.keymove.keys_left`, a gauge tagged `group` and `cache`: the keys the last full pass of the movers on this node found and did not move. It is an estimate: writes during the move add keys. A drained group reads 0. A node drops its value once it sees another node hold the unit or start its next pass, so the sum across nodes counts each unit once, except while a node that ended a pass waits for its next attempt, at most one pass interval (`MoverPassInterval`).
- `uipath.caching.keymove.leftover_keys` and `uipath.caching.keymove.leftover_cap`, gauges tagged `group` and `kind` (`in_place`): the leftover in-place keys the gate's last source inventory found, and the cap that applies. Only the group's leader reports them.
- `uipath.caching.keymove.keys_moved` (meter `UiPath.Caching.Migration`), tagged `cache` and `group`, counts the keys both movers moved; the percent done is its sum over `uipath.caching.keymove.keys_total`.

The stage and age gauges stop for a group that is removed, or done and swept. A failed read of the state keeps them as they were.

`UseKeyMove(..., moves => moves.OnAlert(...))` receives every alert, with the codes above. Match the IDs shown in `BlockingGates` to the checks in the stage and controls tables. A stalled replication barrier reports `transition.barrier`.

Instance recovery also emits these alerts.

- `witness_exit_recovery_unproven` means the available evidence cannot establish adoption of the terminal state.
- `witness_repair_quarantined` means both controls were fenced after losing a repair state. The group stays unpublished.
- `witness_quarantine_released` means the new checkpoint was verified and the recovered state is durable.
