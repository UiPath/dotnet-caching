# Operating a key move

A key move copies the keys of a group from their in-place form to the standard keys of the library (the `{app}{sep}{keyspace}{sep}{name}` layout every direct cache uses), then retires the in-place keys. This page covers running a move once `UseKeyMove` is registered (see [Routing between an existing Redis client and the library](router.md)).

The stage flag expresses the operator’s intent for each group. The leader attempts one transition at a time toward that stage. When a gate fails, the leader waits, records the reason in `BlockingGates`, and raises an alert. Normal stage changes need no approval. Each group has its own stage, claim and state, so key moves of several groups can run at the same time, and one can go back while another closes. The groups of an [instance move](#register-an-instance-move) go one after the other.

## Get the operations

The key move types live in two namespaces. `UiPath.Caching.Migration` holds `IKeyMoveOperations`, `KeyMoveApprovalKinds` and the router types. `UiPath.Caching.Migration.KeyMove` holds the stage sources such as `StringFlagStageSource`.

`UseKeyMove` with at least one group registers `IKeyMoveOperations` as a singleton. Every call reads or writes the group's state in Redis, so any node gives the same answer.

```csharp
using UiPath.Caching.Migration;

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

While a listed group has no state record and the node knows no earlier stage, its writes to the group fail closed and the node raises the `state_missing` alert. `InitializeAsync` reads the new record back before it returns, so writes on that node open at once, and other nodes follow at their next state poll. So a group that is listed before its record exists refuses every write until the record is created: create it in the same rollout that lists the group.

A cache whose data exists only in Redis must be registered with no origin (`NoOrigin`). For a cache with an origin, a key move gives up a value that the origin can load again: a read in `Copying` or `Copied` deletes a value that is too large to move, the mover leaves out a key with less life left than `MoveMinTtl` (10 minutes by default), and an overwrite that fails between its two steps can leave no value. In a key move, a write of some fields to a hash in `Copying` moves the whole hash first and keeps every field.

## Stage flag

Use `StringFlagStageSource` with a string flag getter. It accepts `off`, `copying`, `copied`, and `done`, case-insensitively, and ignores surrounding whitespace.
The numeric strings `0` through `5` remain accepted. `IntFlagStageSource` continues accepting integer flags.

```csharp
using UiPath.Caching.Migration.KeyMove;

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
| `Off` | Every cache reads and writes its in-place keys. Initialize the group with `InitializeAsync`. | With a forward intent, the leader checks the node adverts, cutover, settled format, server preflight, and standard keyspace. It runs a dry run if a report is needed. The report must account for the keys. |
| `Preparing` | Every node writes the move's forms. The in-place side still owns the data. | All fresh nodes acknowledge the state. |
| `Switching` | Caches without an origin close their writes while the last in-place writers drain. | The leader waits for acknowledgements and replication. |
| `Copying` | The standard side owns the data. Reads promote keys, and the mover copies the rest. | A confirming pass and idle promotions let the group advance to `Copied`. |
| `Copied` | The mover has accounted for the keys. Reads still fall back to the in-place keys for the residue. | Close requires a soak with no recent canary writes, confirmed node views, in-place readers on every fresh node, and an inventory covering every cache. A cache without an origin must accept refill to close with residue. |
| `Done` | The group uses standard keys, and the leftover in-place keys are swept. The group stays on the library path [whatever the cutover setting says](router.md#groups-with-a-key-move). A build without the key move registration does not know the stage: never deploy one after `Done`. | The sweep waits for replication before it records completion. |

The dry run records counts by class, size buckets, estimated memory growth and estimated duration. The leader waits if the report contains ambiguous, blocked or unavailable keys, or keys without a mover target. Use `RunDryRunAsync` when you need an on-demand report or a reverse inventory. Its report never satisfies the start gate: the gate takes only the dry run the leader runs itself under its lease for the current Off identity. For an instance move group the leader scans the source with the mover's own patterns: it counts the keys the mover moves and their size, and waits on a key shared across groups, a key of another type than string, or a scan that an instance failover or restart voided. `RunDryRunAsync` refuses an instance move group. The start gate also refuses a server policy that permits eviction of control records.

### Start evidence

| Gate | What passes |
| --- | --- |
| `start.server_preflight` | Every primary has as many connected replicas as configured, and its eviction policy is `noeviction` or a `volatile-*` policy. The replica count comes from `CLUSTER NODES` on a cluster. A standalone Redis has no count unless `KeyMove:ExpectedReplicasPerMaster` sets one (`replicas_unknown`). When the setting gives the count, more replicas connected than it says block (`replicas_mismatch`), on a cluster too. The check counts the replicas connected at that moment (`ROLE`), not the ones `CLUSTER NODES` lists. The policy comes from `CONFIG GET maxmemory-policy`, or from `INFO memory` when Redis refuses `CONFIG`. Only when Redis gives neither does `KeyMove:EvictionPolicy` stand in, and unset it blocks (`eviction_policy_unknown`). A connection with `AllowAdmin` off refuses both reads in the client, so the policy is then read from the `INFO` of the leader's admin connection. A policy Redis reports that differs from the setting blocks (`eviction_policy_mismatch`). A key move also needs the run id of every primary, which names the server process a scan cursor belongs to, over the application connection: with `AllowAdmin` off the library reads it through a script, and when the server refuses that too the start blocks (`server_identity_admin_or_script_required`) rather than begin a copy that cannot scan. Enable `allowAdmin=true` or let the connection run scripts. The leader also runs `WAIT`, `CLIENT ID` and `INFO` on each primary, and one that is refused or unanswered blocks (`wait_unavailable`). In an instance move, a `WAIT` that the source or the destination refuses does not block. An instance move judges the replicas of each side differently: see [Replicas of an instance move](#replicas-of-an-instance-move). |
| `start.cutovers` | Every fresh node has cut over for the group and is out of bypass. |
| `start.format_settled` | Every advertised node reports the group’s format settled. If the group requests MessagePack, the node waits for the switch to be durably recorded. A group with no pending switch can report its current format settled. |
| `start.node_list` | Every advertised node is within `Redis:FormatNegotiation:LivenessWindow` and the leader has observed the same membership throughout the stability window. Joins, departures, and lapses restart the window. The same check applies before close and when starting a reverse. The start of an instance move also needs the entry of the leader itself in the node list of both servers (`src:own_entry_missing`, `dst:own_entry_missing`): the leader writes it again at its next refresh, every `AdvertiseInterval`, and then goes on by itself. |
| `start.claim_available` | After the other start gates pass, the leader acquires the group's Redis move claim. A competing format or instance move blocks acquisition. Key move groups for the same application can hold their own claims concurrently. |
| `start.standard_empty` | The standard side holds no key of a registered cache of the group. With `KeyMove:Leftovers` set, it may hold a capped number of keys that have a TTL (see below). A key no cache owns, or two caches claim, always blocks (`unowned_standard_keys`). |

The node list stability window defaults to 2 x `Redis:FormatNegotiation:LivenessWindow`, which is 240 seconds with the default `LivenessWindow` of 120 seconds, not a few seconds. `KeyMove:NodeListStableWindow` overrides it. While the window has not run, the refusal is `start.node_list:view_changed:stable=37s/240s`: the seconds the leader has seen the same view, over the window it needs. On an instance move the detail also names the side (`start.node_list:view_changed:src:stable=37s/240s`), and each side has its own time. The leader counts the time from the first pass that saw the view, whether or not that pass reached the gate, and a join, a departure or a lapse on either side starts that side's time over. A node whose advert lapsed and renewed between two passes does the same, which the leader can tell only when its passes come within the advert lifetime. An instance move therefore needs `Redis:FormatNegotiation:LivenessWindow` of at least 2 x the leader's step interval (a fixed 2 seconds, not a setting) + `Redis:FormatNegotiation:AdvertiseInterval`, 19 seconds with the defaults, and the router is refused when it is created if the window is shorter. The message names the window, the advertise interval and the minimum, and says to raise `LivenessWindow` or lower `AdvertiseInterval`. A step that runs longer than the window, such as a paced dry run, starts the time over and adds one more wait. A source whose node list shows other nodes than the destination's reads `view_changed:src:differs_from_dst` in place of the time. The alert is raised once per wait, with the time of the pass that raised it, and again each minute with the current time. The reason the move records for `BlockingGates` leaves the time out, so `BlockedSince` stays the start of the wait.

### Standard keys left before the start

A deploy that ran in the library path before the move, such as an instance move at `Off`, writes standard keys. After the switch to key move mode the caches write in-place keys again, and those standard keys stay until their TTL ends. By default the start refuses them: `start_blocked:start.standard_empty:standard_keys:7`.

The standard side must be empty at the start for three reasons. The move copies a key only when its standard key is absent, so a standard key that is already there would keep its older value and the mover would then drop the fresher in-place copy. Once `Copying` begins, reads take the standard key first. And the leader deletes any owned standard key before it enters `Copying`, so the move would delete keys nobody asked it to delete.

`KeyMove:Leftovers` lets the start accept a capped number of such keys. The leader still deletes them before `Copying`, so a tolerated key never wins over an in-place value. A node that has no current state, such as one that just started, reads the standard key first, so a tolerated key can still be served until the leader deletes it; the TTL requirement bounds that.

| Setting | Default | Meaning |
| --- | --- | --- |
| `KeyMove:Leftovers:MaxStandardKeys` | `0` | Count cap, 0 to 100,000. |
| `KeyMove:Leftovers:MaxStandardPercent` | `0` | Percent cap, 0 to 100. The base is the in-place keys the dry run found to copy, with those whose standard key already exists. |
| `KeyMove:Leftovers:RequireExpiry` | `true` | A key with no TTL blocks the start. |
| `KeyMove:Leftovers:LogKeyNames` | `false` | The alert lists the first 20 key names in sorted order, as a JSON array. Names may hold personal data. |

The cap is the larger of the count and the rounded-down percent, never above 100,000. With both at 0 nothing changes. The start counts distinct keys and reads their TTLs only when a cap is set. The percent cap is taken of a dry run that counts each in-place key once, so with a percent cap the dry run drops the repeated hits of a scan and keeps a set of key hashes while it runs. The estimated memory growth counts the keys the move copies after the purge: the movable ones by the mean encoded size of the sample, and every duplicate by its own encoded size. With a percent cap the dry run counts a key once across all primaries of the group, so a key that resharding left on two of them is one key. A dry run an older version wrote, or one that did not drop repeated hits when a percent cap is set, is run again before keys are tolerated against it. A key with no TTL in any reading counts as having none. Above the cap, or with a key that has no TTL while `RequireExpiry` is on, the start is refused and the reason shows the counts, such as `standard_keys:7/5,standard_no_ttl:0`. Past 100,000 distinct keys the walk stops tracking, the counts are only lower bounds, and the start is refused with `standard_keys:over_100000/CAP,standard_no_ttl:unknown`. A key that any registered cache reads and writes in place through its key map, in the version the node runs or in the version the key carries (its in-place keys sit inside a standard pattern, its own or another cache's), that another cache claims as an in-place key by its predicate or its parser, or that a registered set claims on either side, is claimed twice and blocks too, as does a key whose Redis type is not the kind its cache stores. Within the cap the start goes on and raises one `standard_keys_tolerated` alert, when the start commits, with the same counts. A leader that fails after the commit and before the alert leaves the alert in the move's state, without key names, and the next step raises it before it goes on and clears it, so a failover can raise it a second time but never loses it. The key names (see `LogKeyNames`) reach only the alert raised at the commit. Known limit: during a rolling upgrade, a leader running an older version that takes over after the start committed does not raise the alert from the state and goes on, so a tolerated start across mixed versions can lose the alert. A group of an instance move keeps the strict gate.

The purge before `Copying` does not rely on the checks of the start:

- The start stores what it accepted in the move's state: the number of keys it counted and whether a TTL is required. Every leader purges by those stored rules, whatever its own `KeyMove:Leftovers` settings are.
- The server checks each key in the same step that deletes it: the control record still holds the move's identity, the key has the type its cache stores, and it has a TTL when one is required. A writer cannot change the key between the check and the delete.
- The name of each key is judged again next to its delete: one owner and no other claimant.
- The purges of one start delete no more keys in all than the start counted. The leader first counts the keys it would delete, and deletes none when there are more than are left of that number. It records the keys in the state, and waits until every replica of the server that holds the state has the record, before it deletes them. It deletes none while that server reports fewer replicas than it is set up with. A leader changes the record only while the state still holds what it read, so one that comes back after another leader purged changes nothing. It looks for a hold before each batch of deletes, and gives back the keys it did not delete.

A key that fails a check is left in place. The `standard_key_unsafe` alert names it and why; the alert of a count names no key. The step holds with `stage_pending:standard_keys_unsafe` until the key expires or is gone, or the move is rolled back and started again. The key is never copied over. A purge that could not do its work holds the step with `stage_pending:standard_purge_failed:<reason>` and runs again on the next step: `lease_lost`, `state_moved`, `control_mismatch`, `count_not_stored`, `count_not_confirmed` (not every replica confirmed the record of the keys, or another leader changed it, so none was deleted) or `keys_remain`.

Limits of the purge:

- A leader that fails after it recorded keys and before it deleted them has counted them. What is left then holds the step until it expires, or until the move is rolled back and started again.
- A start that accepted no key stores that in a field of its own and leaves no rules, so a leader of an earlier version purges for it as before. Its purge deletes the owned keys that appeared since the start, as it did before, and still leaves a key of another type or one a cache claims in place.
- A state with no stored rules, such as one a start of an earlier build wrote, says nothing of what a purge may delete. Its purge deletes no standard key.
- A state that recovery rebuilt after it was lost no longer says what the start accepted. The same holds for a reassert over a stored state that is older than the control records, such as one the server restored from an earlier copy. Its purge deletes no standard key, and the step holds until the keys are gone or the move is started again.
- A reassert of the state a tolerated start committed, before its alert was raised, keeps the alert for the next step.
- On a server that refuses scripts the same checks run in a transaction that watches the key. Before Redis 7.0 such a transaction cannot hold the TTL check to the delete, so a key that must have a TTL is left and the step holds.
- During a rolling upgrade, a leader running an older version purges without the stored rules.

Deploying in key move mode from the start avoids the case.

### Register an instance move

`RouterBuilder.UseInstanceMove(InstanceMoveOptions, configure)` registers the groups and caches of a move from another Redis instance to the router's own connection, with the same `KeyMoveBuilder` calls as `UseKeyMove`. A router runs one of them. On a cluster, the source and destination key prefixes must carry a hash tag, such as `{app}:`, so every record of a group sits on one master. The source prefix also needs a hash tag when the source enforces hash slots or refuses scripts, so a group checkpoint keeps its source records in one slot. The start refuses an untagged prefix in these cases, and the error names the prefix. Otherwise a prefix with no hash tag works, such as `app:`. Every prefix must still hold none of the SCAN glob characters `*`, `?`, `[`, `]` and `\`, or the start cannot verify it. With an instance move, a database from `UseSourceConnection` is taken to be on the source instance: it keeps the source timeout and the delete of other versions' in-place keys for a versioned cache outside the move (a cache of the move has no versions, so that delete never runs for it), and the router's node entry and its cutover records go through the router's own (destination) connection, its stream reader check reads the application's streams over the application's connector, and the source instance has its own entry through the source connector. The entry on the destination is not kept while that connection is down. A write to either instance is given up after one refresh interval, so one that hangs cannot hold the other. `InstanceMoveOptions` takes the source connection, the stage source, the groups and `ClockRegressionBound`, which has no default. By default the destination is the router's own connection, the application's connector, so every other library cache of the application moves to the new instance at once, cold and with no gate. To keep those caches where they are, set `Destination` to a connector of the new instance: the router's stack, its node entry, cutover records, node list and the move's records then use that connector, and the application's connector stays on the source instance. `Destination` must be a separate connector from `Source`. The connector's own key prefix is then the destination's, read from it, and its reads go to the primary; the application's Redis options (`KeyPrefix`, `ReadFrom`) keep describing the application's connector. The router's stack also runs its own stream maintainer on the destination when its topic factory selects Redis Streams, and the stream reader check still scans the application's streams over the application's connector. The application's own maintainer holds the move's streams for the whole move, whatever server its connection reaches, so it does not trim their names while a move runs. The source stack and the router's stack must both use Redis Streams or both use Pub/Sub for an instance move: each library start attempt checks the two selections after the transport is chosen, and a mixed selection refuses the attempt with a message naming both, leaving the sets closed until a later attempt. The application owns the connector: the router does not dispose it. `Destination` must reach a different Redis server from the application's own connection; to move within the application's own database, pass the application's connector object or leave `Destination` unset, because a second connector to the same database would run a second stream maintainer with the router's retention settings. **With a named destination, a Redis set cache outside the move, or an application stream maintainer beside the router stack's (a maintainer registered on the stack counts whatever transport it selects later, so an operator on Pub/Sub may need the flag too), makes creating the router throw an `InvalidOperationException` unless you set `InstanceMove:DestinationIsolated` (or `InstanceMoveOptions.DestinationIsolated`) to assert that the destination is isolated from the application's server.** The library never proves the assertion, and you guarantee the isolation. The check runs once, when the router is created, from the registrations and the configuration alone: it resolves no topic factory and opens no connection, so a refusal fails fast and nothing reaches a Redis server. With the assertion it checks configuration only, with no INFO: it refuses when the application's connector and the destination (or a set's connector and the destination) are configured with an identical endpoint, host and port, whatever the database index (a server may accept SELECT and ignore it). That catches only an identical configured endpoint; aliases, proxies, replicas and DNS names are not covered, and a connector that lists no endpoint gives no evidence. While a move can run, the application's stream maintainer must be registered the standard way, by type through the library's own registration; a ready-made instance, a factory that declares the maintainer as its result or a derived type refuses the router start (a factory that does not declare what it builds is unknown and is not refused, so a maintainer built that way is outside what the router can check), because only the standard registration is built from the options that carry the move's hold and the key exemptions. The registration by type counts as the application's maintainer whatever its options say. Sets with no Redis behind them are never gated. Until the start passes the Redis set caches refuse every call. Set `SlotIndependent` only when no code of the app relies on two keys of the moved caches sharing a hash slot, such as a script, transaction or multi-key command: the start gate needs that promise from every node. With broadcast off (`Caching:BroadcastEnabled` false) a group holds and drains no stream, and its caches move as plain caches. Broadcast must then be off for the source too: off on one side only fails `instance.broadcast_durability`. The pause settings live under `KeyMove:Pause`. See [the instance move pause settings](../reference/settings.md#router-instance-move-pause).

`ClockRegressionBound` is how far the clock of the destination server (Redis `TIME`) can fall behind the time that really passed while a step commits, including a change of primary to a server whose clock is behind. The bound is taken off the time the gate evidence of a step lives. That is `Redis:FormatNegotiation:LivenessWindow` (120 seconds by default) less the age of the oldest node entry the step rests on, and at most 60 seconds for the step out of `off`. A larger bound leaves a step less time to commit, so set what your servers need and no more. A small value, such as 0 to 2 seconds, fits servers with synchronised clocks. The router refuses a bound that, with the half second a step needs to commit, takes the whole window, or the 60 seconds of the step out of `off` when the window is longer.

If the leader crashes while a step commits, the group refuses writes until another leader completes the step. Nodes that start in the meantime, the restarted leader included, do not hold it back, but the entry of a node that is gone does, until it leaves the node list and the list then stays the same for `NodeListStableWindow`.

An instance move of a group starts only after a key move of the same group on the same cluster reached Done. The start gate `instance.prior_move` reads the claim records on the source and the destination, and refuses with `closed_swept_claims_required` unless the source holds a closed `rt` claim of the group that the Done stage certified (a claim a key move leaves open, because its sweep is paused or unconfirmed, does not count), and no move claim on either record is pending or open apart from the group's own instance claim. The gate does not look at the keys, so it applies even when every cache of the group already writes standard keys: such a group still has to run a key move to Done once, so the claim exists. The order is to deploy with `UseKeyMove` for the group, run it to Done and let the leader close the claim, then redeploy with `UseInstanceMove` for the same group name (a router runs one of the two), and then send the first `EnableInstanceMoveAsync` for the group. A group name that differs from the one the key move used finds no claim, and the start refuses.

An instance move with several groups moves them one after the other. They go in the order of `InstanceMoveOptions.Groups`; the order of the `AddGroup` calls and of the caches does not count. Enable every group, then set the stage of all of them once: each next group starts by itself when every group before it reached Done, its sweep of the source is stored and its instance claim is closed. Until then the start refuses with `instance.other_groups` or `instance.prior_move`. `instance.other_groups` names the group it waits for: `<group>` alone is still running, `<group>:not_started` is still in Off, and `<group>:no_state_record` was not enabled or lost its state record. A release of the application may change the order, also when a move has started. While nodes with both orders run, a start can wait until the old nodes are gone. Run the same version of this library on every node during the whole move, from the first start to the last sweep. Keep the source running until every group is Done and swept. If the source is lost, or comes back empty, before the sweep of a finished group is stored, that group goes on from the destination, but its sweep never ends and no later group can start. A finished group keeps one small record, `mg:{group}:allowed`, on each server, so that its sweep can run again after a failover. Streams and sets count by group too: a stream that the caches of one other registered group alone use, and a set that one cache of such a group alone owns, does not hold the start, the copy or the close of this group. Each router cache has a stream topic of its own, so caches with a stream topic can be in different groups. Caches that share a stream topic must be in the same group: a stream that caches of two groups use counts for both, so on the destination it refuses the start of either with `instance.destination_empty`. A stream of no group counts for every group. On the source, a set outside the library prefix is still listed as a foreign source key, whichever group owns it.

Each group goes back alone, and only before its own `Done`: the keys, sets and streams of a finished group stay on the destination. So once the first group is `Done`, the move as a whole cannot go back to the source. A group that went back to `Off` holds every group after it until its flag is raised again and it finishes.

#### Pick the move when a process starts

The key moves come first and the instance move follows, and a router runs one of them. A process that starts after the last key move closed must run the instance move, and one that starts earlier must run the key move. `MoveModePick.StartAsync` tells which, before the container is built, so one build can run both moves. It needs the two connectors and no service provider: call it in an async `Main` and give the result to the registration.

```csharp
var pick = await MoveModePick.StartAsync(new MoveModePickOptions
{
    Source = oldServer,
    Destination = newServer,       // null while no new server is configured
    Groups = ["orders", "users"],
    KeyNamespace = "shop",         // CacheOptions.KeyNamespace
    LibraryKeyPrefix = "shop:",    // UseLibraryKeyPrefix
    Logger = logger,
});

// In the service registration:
services.AddCachingRouter(configuration, router =>
{
    router.UseMoveModePick(pick);
    if (pick.Mode == MoveMode.InstanceMove)
    {
        router.UseInstanceMove(instanceMove, RegisterMove);
    }
    else
    {
        router.UseKeyMove(keyStages, RegisterMove);
    }
});

// After the host has stopped:
await pick.DisposeAsync();
```

`InstanceMoveOptions` gets the same `Source` object, the same groups and, when it names a `Destination`, the same `Destination` object. When the router's section sets `Separator` or `Redis:FormatNegotiation`, also set `Configuration` (and `SectionName` when it is not `Caching`). The router throws when it is registered with the other move, or with other values than the pick read by. It cannot check one value: when `InstanceMoveOptions` names no `Destination`, the move uses the application's own Redis connection, which must then reach the same server and database as the `Destination` of the pick.

- **The instance move is picked** as soon as one record shows it, even when the other server does not answer: an instance move claim on either server, a state past `off` on the new server, or a closed claim certified at Done for every listed group while no other key move of the application is open.
- **The key move is picked** only when every record and the node list of the old server were read on the primary and no record shows the instance move.
- **No decision** is never a fallback. The pick reads again every `RetryPause` (1 second) for `ReadLimit` in total (30 seconds, which covers a usual failover) and then throws `MoveModePickException`, which names the servers and records that did not answer. Let the process fail its start. The old server alone never decides for the key move: one that restarted from an older snapshot shows a finished move as under way.
- With `Destination` unset the key move is picked and no command is sent.

**How long the pick takes.** The process first writes an entry in the node list of the old server, which holds the start of an instance move, and reads after the server acknowledged it.

- Usually one read decides, with no wait: for the instance move, and for the key move while the node list holds only routers with key moves. That is the case for as long as the key moves run. An entry the pick cannot tell, of any age, counts as one that may run the instance move. So does a router that registers no move: a process waits while nodes of a version before the key moves are listed.
- When the read gives the key move but the node list holds a router that has not left and may run the instance move (after an `abandon`, with another group list in another version, or after a failover that lost claims), the pick waits before it reads again. A start that router approved before the entry was there can commit until then. The wait is 1 minute, or `Redis:FormatNegotiation:LivenessWindow` when that is shorter, and 2 seconds more: 62 seconds by default. The pick logs it.
- A server that does not answer adds about `ReadLimit`: the last round of reads may end up to 15 seconds after it. A host with a startup limit has to allow for all of it, about 110 seconds by default.

The pick keeps its entry until the router has its own in the same list, so dispose it only after the host has stopped. An instance move does not start while such an entry is there (`instance.old_library`). It can be enabled at any time after the key move closed: the processes that still run the key move go on reading and writing on the old server, and the move starts when they have left. A process that crashed while it started holds the start until its entry leaves the node list, as any crashed node does.

Deploy the first build with the pick while no key move is between `off` and Done: a leader of an earlier build does not know the entry of a starting process, and waits for it to acknowledge the step. Do not `abandon` a closed key move after processes started to pick the instance move. The abandon waits while such a node is in the node list, but it cannot see one between its pick and its first entry.

Two rules for the end of the moves:

- Keep the old server running until a build without the instance move runs in every process, also after every group is Done and swept. A process that starts with the instance move asks the old server first, and while that server does not answer, its calls are not served from the new one.
- Do not add a group to the list once the instance move began. Every process picks the instance move from then on, so the key move of the new group never runs.

#### A key move that an earlier 4.0.0 preview ran on a prefixed connection

Earlier previews stored a key move's state and version records without the connector's key prefix, while its claim and control records were under it. This build reads all of them under the prefix and migrates nothing. Take an unfinished move to `done` or back to `off` on the build that started it. An aborted move is not exempt: its `off` state is stored without the prefix too. Then copy the records by hand, before this build is deployed.

Before you copy anything, stop every instance that writes through the preview, and keep them stopped until the handoff is done. Reaching `off` or `done` does not stop the preview's version registry: a version it seeds between two copies can leave the new records with the seed marker and no entry, and this build then does not seed it again.

Without the copy this build reads no state for the group. A group that has a control record, which every move that left `off` wrote, or that is added with `listed: true`, then has its writes fail closed with `state_missing` on every node that starts on this build. For a finished move, the first `EnableInstanceMoveAsync` also refuses with `record_survives`, because the control records cannot be checked against a state. A group that is not listed and has no control record writes normally, as a group that never had a move does.

In the key names, `<prefix>` is the connector's key prefix, `<library>` the library key prefix, `<group>` the group and `<app>` the lowercased application `KeyNamespace`. The braces are part of the name. With no connector prefix there is nothing to do.

1. Run `HGETALL <library>mg:{<group>}:state`. Go on only when `dur` is `1` and either `st` is `S5` and `lswept` equals `id`, or `st` is `S0`, `swn` does not equal `id` and `cold` is missing or empty.
2. Check that the state is this application's, since any application on that Redis with the same library prefix and group name wrote the same key. `HGET <prefix><library>mg:ctl:<group> id` must equal that `id`; on a cluster the key is `<prefix><library>mg:{<tag>}:ctl:<group>`: there is one record when the prefix holds a hash tag, such as `{app}:`, and one for each slot when it holds none. Find them with `SCAN` and `MATCH <prefix><library>mg:*:ctl:<group>` on every primary. For `S5`, `HGET <prefix><library>mx:{<app>} rt:<group>` must also start with `closed|`, followed by the state's `ct` value and `|`; if `ct` is empty, the field may be missing. Stop if any check fails. An `S0` group with no control record never left `off`: copy nothing, and if the group is listed, call `InitializeAsync` as soon as this build is deployed (its writes fail closed until then).
3. Run `COPY <library>mg:{<group>}:state <prefix><library>mg:{<group>}:state`, without `REPLACE`. A reply of `0` means the target exists: stop and compare the two. Redis before 6.2 has no `COPY`, and on a cluster whose prefix holds a hash tag the two keys are in different slots. In both cases use `DUMP` on the first and `RESTORE` with a TTL of `0` on the second.
4. For each versioned cache of the group, copy `<library>mg:{<group>}:vers:<cache>`, `<library>mg:{<group>}:vers-anchor:<cache>` and `<library>mg:{<group>}:vers-seed:<cache>` in the same way, where they exist.
5. Deploy this build. A group copied at `S0` is ready to move again. For an instance move of a group copied at `S5`, register the group with `UseInstanceMove` and send `EnableInstanceMoveAsync`; an enable that was already refused with `record_survives` can be sent again after step 3.
6. Delete the unprefixed keys, `:state`, `:dry`, `:dry:rev` and the version records, once no application without this prefix uses them.

An instance enrollment made for the group before that key move must be removed before the first instance enable. The key move leaves the group a newer identity on the source's control record, so an older instance state on the destination no longer matches it: writes fail closed, and the nodes report `instance_state_before_key_move` instead of `identity_conflict` when the destination holds only the unused initial Off enrollment and the source shows a finished key move with a higher identity. The report is a hint, not proof: its detail names the group and the two identities and gives no key to delete, and any other state, a state with an unfinished acquisition, and a destination whose own control records show a newer or conflicting identity stay the plain `identity_conflict`. The specific report replaces the generic one: it is raised once instead of it, after the finished key move has been read. Nothing the library offers clears it: `EnableInstanceMoveAsync` answers `AlreadyEnabled`, and `ForceInitializeAsync` refuses while the records survive. The enrollment leaves four records: the group's state hash on the destination, its control record on the destination (one per slot on a cluster), the destination's enrollment record (the state key with `:enrollment` appended) and the source's (the control record key with `:enrollment` appended). Before you delete any of them, run `DUMP` on each and verify that it belongs to that old enrollment, not to a live one: the identity it holds is the stale one the alert names, and no move or newer identity is recorded in it. Then, with the group in key mode, delete the records you verified, redeploy with `UseInstanceMove` for the group, and only then send `EnableInstanceMoveAsync` again: it rejects a group that is still registered for key mode.

A connector the application wraps around its own, such as one that adds a key prefix, should implement `IRedisConnectorDecorator` and return the wrapped connector from `Inner`. The move opens its own connections from the configuration of the `RedisConnector` underneath, so credentials a configurator sets in code, such as Entra ID token auth or a credential provider, reach them. Without it, the move uses the connection string of the multiplexer, which keeps a password in the string but not those credentials. Implement it only when the move may use the configured options of the wrapped connector. If the wrapped connector's `ConnectionFactory` or an injected multiplexer factory changes endpoints, TLS or credentials, do not implement it; the move then uses the connection string of the live connection, as before.

A cache registered with `Version` (a versioned cache) cannot be part of an instance move: building its client throws `NotSupportedException`. An app that versions a cache by hand in its name, such as a `-v1` suffix, should keep that suffix in the cache name and not map it to the router's `Version` part if the cache must move between instances.

### Review an instance move’s foreign source key listing

These settings describe what the start gates of an instance move read.

Instance move evidence requires Redis or a Redis-compatible server with equivalent native key types, and primary topology. `INFO` must answer a plain call with `run_id`, and `CLIENT ID` must be allowed. A server that shows no replication id, or refuses `INFO` in a transaction or in a script, can still be used (see [How a move notices a failover](#how-a-move-notices-a-failover)). A server may load modules, such as the `vectorset` module every Redis 8 loads: the inventory reads the type of every key, and an owned key of a type no cache stores counts as invalid and blocks the start. The destination must permit scripts. CI runs instance moves on Redis 7.4 and 8.10 and on Valkey 9.0. Durable caches require fresh replication proof on both sides.

Both inventories are scoped to the side's connector key prefix. The `instance.source_inventory` gate and the `instance.destination_empty` gate scan each primary with `SCAN MATCH` on that prefix, so a key outside it, such as another application's key on a shared Redis, is not counted, listed or hashed, and not even its type is read. The scan covers the prefix as the connection writes it and, when the prefix holds no brace, the form that wraps it in a hash tag (`{prefix...}`). The move's own records are under the prefix too. A side whose connector has no key prefix has nothing to scope to, so the inventory reads the whole database as before, and every key outside the owned library prefix counts as foreign (source) or as not empty (destination). In a move with several groups, the start, copy and close gates of one group leave out a string or hash key that only one cache, of another registered group, claims. The start and copy gates also leave out that group's sets on the destination, its slot controls, and its state, enrollment, dry run, allowed-keys and leader records. A transfer record, a checkpoint or any other record of that group still counts, since a finished group leaves none, and so does a key whose name two caches claim, also when they store different types. Inside the prefix the rules stay strict. The library's data, its control records, its broadcast streams under the stack's stream prefix, its node list (`caching:nodes`) and its stream maintainer's lock and quarantine keys, with the ownership proofs they need, never block. Any other key under the prefix is a foreign source key on the source and makes the destination not empty, and a key the library should own that no cache claims counts as invalid. Run one deployment per connector prefix on a shared cluster: two deployments that share a prefix see each other's keys under it and block each other's moves, which is the intended fail-closed result.

A key under the prefix that must stay, such as the router node's own gate key, is named exactly in `InstanceMove:AllowedSourceKeys` (source) or `InstanceMove:AllowedDestinationKeys` (destination), each a list in the router section. An entry is one exact key without the connector prefix, not a glob, so with the prefix `app:` the key `app:router:inventory` is allowed by `router:inventory`; for a side with no prefix the entry is the whole key. A listed key is not counted, listed or hashed when it is a foreign key or a name no cache claims, and the move never copies, deletes or rewrites it. The start refuses the move, with the `start.allowed_key` gate and the reason `src:` or `dst:` followed by the cause and the key, when an allowed key is one a cache could own or scan: it matches the scan pattern of any registered cache on either side, standard or in place, a string, hash or set cache claims it, or it is a name of the library, such as a move or claim record, a broadcast stream, the node list or the stream maintainer's lock or quarantine key. The causes are `cache_pattern`, `cache_claim` and `library_name`. The start writes the approved keys once to an allowed-keys record of the group on both instances, `mg:{group}:allowed`, before the state leaves `Off`: the state write of the start is guarded by the record's checksum, so no state past `Off` exists without it. The record holds a version, the move epoch of the start, the two sets as exact physical keys (`v1:` followed by the upper-case hex of each key, per side) and a SHA-256 checksum of that content. It is never synced, backfilled or rewritten during the move, and the state hash and the control records carry no allowed keys. The gates, the mover in both directions, the marker sweeper, the close canary, the drain certificate and recovery read the record from both instances, never a node's own settings, so a change of leader during a rolling configuration change cannot copy, overwrite or delete an allowed key. Every inventory after the start, the copy, destination and close inventories and the recovery of a pending start included, leaves out exactly the recorded keys, and the mover reads the record again with every step, so a pass stops when the record changes or stops reading. Every later gated state write stays bound to the record's checksum, which is fixed for the move's life. Recovery that rebuilds a lost state hash never copies allowed keys into it: it checks that the record exists and agrees on both instances, and the move goes on with the recorded keys. The refusal also covers the sweep patterns of every versioned routed cache, those outside the move and their previous versions included, and the dry run takes the settings only when the start would admit them. A record that is missing on either instance, or differs between them or from its checksum, stops all of them with `allowed_keys_unreadable:abort_the_move_and_start_it_again`: they touch nothing, recovery refuses to rebuild the state, and the `instance_allowed_keys_unreadable` alert is raised. Aborting the move to `Off` never needs the record. The record is deleted when the state is back at `Off` and when the sweep of a finished move is confirmed. An empty entry is refused at startup. The count and digest below still apply to whatever the allowed keys leave inside the prefix on the source.

A cache the application builds itself with the cache factory, from a `CacheDefinition`, is added with `KeyMoveBuilder.AddFactoryCache(definition)`. The move leaves its keys alone on both instances: it neither copies nor deletes them, and the inventories do not count them. The cache starts cold on the destination, and its old source keys expire or leave with the old server. The move computes the literal start of the cache's keys from the application's Redis key strategy and the prefix the definition's key strategy declares in its layout, in the plain form and, with a shard key format, the hash-tagged form with its opening brace. Both forms become allowed key prefixes on both sides, and a prefix that another one already starts is merged into it. A key under such a prefix is left out only when the inventory finds it foreign or a name no cache claims: a key that a registered cache, a set, a stream or a move record claims still counts. The start refuses a prefix whose text starts, or is started by, the literal start of a registered cache's scan pattern on either side, a key a cache claims, or a name of the library, with `start.allowed_key` and the cause `prefix_cache_pattern`, `prefix_cache_claim` or `prefix_library_name`. A mover pass that meets a key under a prefix in a cache's scan fails, raises `instance_allowed_prefix_conflict`, and never counts the key as drained. The record keeps the prefixes beside the allowed keys, as `v2:`, the hex keys, `|` and the hex prefixes; a side with no prefix stays `v1:`. A node of an earlier build cannot read a `v2:` record, so it touches nothing and reports `allowed_keys_unreadable`. Every node that adds factory caches lists a token of its prefixes in the cache set it advertises for each group of the move. An earlier build then sees a cache set that no state holds and refuses the start with `start.cache_set`, and the start refuses with `prefix_fleet:` and the node names when a fresh node advertises another set of prefixes or none. A factory cache needs an instance move and a key strategy whose layout declares a prefix, which `PrefixCacheKeyStrategy` does; a custom strategy must write exactly that prefix before the name. The prefix has no brace and no white space at its ends. The application's Redis key strategy must be a built-in one, and the provider may not have a key strategy of its own.

Finish or abort any active instance move before upgrading to this version: a move started on an earlier build has no allowed-keys record (an earlier build kept the keys in the state hash, which this version ignores), so the mover and the copy and close gates refuse it with `allowed_keys_unreadable`; abort it and start the move again.

For instance move preflight, review the foreign keys under the source's connector prefix in the selected source database through an authorized binary-safe inventory of its primaries. Use each complete physical key, including any connector prefix, and encode the bytes of each key as uppercase hexadecimal. Deduplicate and sort the hex lines in ordinal order, with one LF after each line. Take SHA-256 of those bytes. For a file already containing one uppercase hex key per line, `LC_ALL=C sort -u foreign-source-keys.hex | sha256sum` computes the digest.

For a nonempty listing, set `InstanceMove:AllowedForeignSourceKeyCount` to the number of distinct keys and `InstanceMove:AllowedForeignSourceKeyListingSha256` to that digest in the router section. For an empty listing, leave the count at zero and omit the digest. The gate reports the live count and digest without logging the keys. If the listing changes, inspect it again before updating the two settings. The router's own acknowledgement hashes are no longer foreign keys, so a count and digest approved with such hashes in the listing no longer match after an upgrade, and the two versions of a rolling deploy expect different values: approve the listing again after the upgrade is complete. `InstanceMove:ForeignSourceKeyListingMaxBytes` limits the retained listing and defaults to 67,108,864 bytes. Each distinct entry is charged 128 bytes plus four bytes per byte of the physical key. For example, a 50-byte key uses 328 bytes of the budget. A zero budget permits an empty foreign listing. The `foreign_source_key_listing_budget_exceeded` reason reports the limit.

The move does not check whether the destination has enough memory, so provide it before the start.

The inventory reads SCAN pages and pipelines TYPE lookups for each page. It stops if Redis reports modules whose key types the inventory cannot enumerate.

For instance moves, the start, switching, copy and close checks authorize one group and transition identity for the lifetime of the evidence. An instance move copies string and hash keys. A hash key is copied as raw bytes with its whole-key deadline. The start and copy checks refuse a group whose source holds a hash with more fields than the largest `MaxHashFields` of the group's hash caches (gate `start.hash_too_large`, with the count). A hash with a field TTL fails the copy pass with the alert `instance_hash_refused`. A group with a NoOrigin cache enters Switching before Copying. A group backed entirely by origins enters Copying directly from Preparing.

A routed cache, from `IRouter.Get<T>`, clears through the move: its `ClearAsync` runs the same clear as `IRouter.ClearAsync(name)`, and throws on a stopped router. A cache the application builds with the cache factory and lists with `AddFactoryCache` is not routed, so its `ClearAsync` removes the keys under its prefix, as in [Clearing one cache](../concepts.md#clearing-one-cache).

During an instance move, a routed cache's `ClearAsync` deletes the cache's keys on both instances through the move's delete program, and the node acknowledges no newer state until it ends. It throws `CacheUnavailableException` when a delete is refused or not proven, when a failover, restart or reconnect of either instance voids the key scan, or when the move turns back or restarts meanwhile. A NoOrigin cache cannot be cleared in Switching or in a reverse Preparing, where its deletes are closed: the Clear throws before it announces anything. Retry once the group has left that state.

Gated state writes refuse an active operator or automatic hold. Redis enforces the approval deadline when the write executes, with a reserve for clock skew. The WATCH fallback uses a same-slot key with an absolute expiration. A replacement leader reads the current evidence again for a pending transition, including after the commit marker. If either Redis generation changes, publication waits for reconciliation. The commit marker still prevents abandonment.

### Replicas of an instance move

At the start, the leader sends a real write and `WAIT` to each side. This also works on a server that hides its replicas from `ROLE` and `INFO`. The answer is the mode of that side:

- `confirmed`: a replica answered. The control writes of the move, except its claim records, wait for a replica. When none answers for a while, the leader lowers the side to `unconfirmed` (see below).
- `unconfirmed`: no replica answered, or the server refuses `WAIT`. The move goes on and raises `replica_unconfirmed`. A failover of that side can lose the last writes of the move.

Before each later forward stage, the leader proves again, with a write and `WAIT`, that a replica of each `confirmed` side answers. While none does, the stage waits with open writes (in `Switching`, a cache with no origin still takes none), `stage_pending` names the side once, and the move goes on by itself when any replica answers.

**When no replica answers.** The leader waits 60 seconds from the first check that failed. While writes of the moving groups are closed, it waits 5 seconds: a stage change is under way, or a cache with no origin is in `Switching` or in `Preparing` on the way back. Then it lowers the side to `unconfirmed`, raises `replica_unconfirmed` once, and the move goes on with the primary only, forward and on the way back. An answer of any replica of that server ends the wait. A new leader, and a leader that lost its lease and took it again, starts to count again; a new connection of the same leader does not. On a cluster, one primary without an answering replica lowers its side.

A lowered side stays `unconfirmed` until the last open move of the application ends, also when its replica comes back. The next start checks it again.

The leader does not lower a side while a moving group has a cache that must keep its data or is `Durable`, or a cache that the leader does not register. Such a move waits for the replica, in both directions.

The mode belongs to the server, so one value serves every group of the application. Both modes are stored on the destination, as `<prefix><library>mx:{<app>}:replicas:src` and `<prefix><library>mx:{<app>}:replicas:dst`. `<prefix>` is the connector's key prefix, `<library>` the library key prefix and `<app>` the lowercased application `KeyNamespace`. They are removed when the last open move of the application ends; a removal that failed is done on the next upkeep pass of the leader, within about a minute.

An earlier build does not know these two keys. It counts them as invalid keys and refuses the step to `Copying` and every later start with `instance.destination_empty:unowned_standard_keys`. Before you deploy an earlier build, set the flag to `off` and wait until the group is at `Off` and both keys are gone. If only the earlier build runs, delete the two keys by hand.

The gate `instance.replica_evidence` passes when each side gives one of these two answers. Otherwise its reason is `src:` or `dst:` followed by:

- `unreadable:<cause>`: the check learned nothing, for example because the server changed during it. The start or the later stage waits and asks again.
- `was_confirmed`: the side is stored as `confirmed`, no replica answers now, and a move of another group still relies on it. The start waits for that move in any case, so the refusal for its open claim comes with this reason.
- `not_stored:<cause>`: the mode could not be stored.
- `no_replica_answers`: the side is `confirmed`, and no replica answers now. Only a stage after the start gives this reason, with `stage_pending`. The stage waits and asks again.

**Replica counts.** `InstanceMove:Source:ExpectedReplicasPerMaster` and `InstanceMove:Destination:ExpectedReplicasPerMaster`, in the router section, set the count of one side. An unset one takes `KeyMove:ExpectedReplicasPerMaster`. The count is a health check of the replicas the server lists, and only the start of an instance move checks it: a replica lost later does not stop the move by its count. A server that hides its replicas, or refuses `ROLE`, needs no count. In-place moves still use the shared setting. `start.server_preflight` reports these codes for a side, as in `src:replica_unhealthy`:

- `replica_unhealthy`: the server lists fewer replicas than the count. It also blocks when the count is above 0, the server lists none or refuses `ROLE`, and the writes to the side do not wait for a replica: the side is `unconfirmed`, or its mode is lost and the node's own check from its start found no replica. If the side takes that count from the shared setting and has no replica to check, set its own value to `0`.
- `replicas_mismatch`: the server lists more replicas than the count.

**Caches that need a `confirmed` side.** A cache must keep its data when it is `AtMostOnce`, or has no origin and does not set `AcceptRefill`. Such a cache has to set `Durable` itself. If it does not, the start refuses the group and names it (`instance.broadcast_durability:unsupported_cache:<cache>`). A `Durable` cache starts only when both sides are `confirmed` and have the append-only file on (`instance.broadcast_durability:src:wait_or_aof_unavailable:<caches>`). A cache with no origin that sets `AcceptRefill`, and is not `AtMostOnce`, needs neither: a failover can lose its entries, and the app fills them again.

| Alert | What it means | What to do |
| --- | --- | --- |
| `replica_unconfirmed` | A side goes on without a replica's confirmation: the start found none, no replica answered for a while during the move, an operator accepted it, or the leader could not restore a lost mode. The detail names the side and the reason. | Nothing if the server has no replica and you accept the risk. If it has replicas, check them and allow `WAIT` for the user if the server refuses it. The move goes on without them; to have them confirm its writes again, set the flag to `off` and start again. |
| `replica_unconfirmed_refused` | `AcceptUnconfirmedWritesAsync` was refused. The detail names the caches that must keep their data or are `Durable`, and the caches of the move that this node does not register. | Bring the replica back. For a cache this node does not register, send the command from a node that registers every cache of the move. |
| `refill_accepted` | The move takes a cache with no origin that accepts a refill. The detail names the cache. | Check that the app can fill this cache again. |
| `older_node_refuses_writes` | Past `Preparing`, a node of an earlier build is listed. It refuses the writes of a refill cache, or of a hash cache that must keep its data, and the old value stays. Such a node also writes a `Durable` hash cache with an origin without waiting for a replica, and no alert says so. | Upgrade or remove that node. Until `Copying`, the gates also wait for it (`instance.fleet:unsupported_cache_fleet:<cache>`), and also when a `Durable` hash cache has an origin, as that node does not wait for a replica. |

A leader on an earlier build raises none of these alerts.

**Go on without a replica.** `AcceptUnconfirmedWritesAsync(instance, confirm, operatorId)` stores `unconfirmed` for `KeyMoveInstance.Source` or `KeyMoveInstance.Destination` of the open move. The leader does the same by itself after the wait above; use the command to go on at once. You accept that a failover of that side can lose the last writes, the control writes among them. The confirm text is what `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.UnconfirmedWrites)` returns: `go on without a replica and accept that a failover can lose the last writes`. It returns false when no move is open, when a moving group has a cache that must keep its data or is `Durable`, or a cache that this node does not register (send it from a node that registers every cache of the move), or when the move changed during the call. Send a refused or failed command again, after you remove the cause.

Limits:

- A replica that is only slow at the start makes its side `unconfirmed` for the whole move. On `replica_unconfirmed` for a server that has replicas, set the flag to `off` and start again. A server that refuses `WAIT` gives the same result: allow `WAIT` for the user before the new start.
- On a cluster, one primary without an answering replica stops durable writes to the whole side.
- After the leader lowered a side, a failover of that side can lose the last writes, the control writes among them. While the move holds two copies (`Copying` and `Copied`), a read can then miss, but it returns no old value. After the last stage change (`Done`, or `Off` on the way back) reads use one copy: if the side then fails over to a replica that was behind, an older or a removed value can come back, as on any Redis without a move. If the failover loses the record of a finished stage change, the nodes report `identity_conflict`, reads miss and writes are refused until an operator runs `RebuildStateAsync` (see [A lost state record](#a-lost-state-record)).
- A write that a source failover loses while the move is in `Preparing` can bring the older value back, as it can with no move at all.
- After the start's commit marker, a deploy that sets `Durable` on a cache over a stored `unconfirmed` is held in `Preparing`. Past `Preparing` the move goes on only while a replica answers, and the writes of that side still do not wait for one until the move ends. While it is held, take `Durable` back. Or, once a replica answers again, delete the mode key of that side: the leader then stores `confirmed`.
- A start with no `Durable` cache that is past the commit marker, with a `confirmed` side and no answering replica, waits until the leader lowers that side, as above.

### Leave leftover in-place keys on the source

An application that wrote keys in the old in-place format may still hold some after its caches moved on: a key that matches the in-place pattern of a registered string or hash cache of the move but that no scan of the move selects. Such a key is a leftover. By default it blocks the start, as an invalid key when it sits under the data affix and as a foreign source key when it does not. `InstanceMove:Leftovers` lets the start leave a capped number of them on the source, in the router section:

- `InstanceMove:Leftovers:MaxInPlaceKeys`, a count, default `0`.
- `InstanceMove:Leftovers:MaxInPlacePercent`, a decimal from `0` to `100`, default `0`. The percent applies to the owned data keys of the same source inventory, rounded down.
- `InstanceMove:Leftovers:RequireExpiry`, a boolean, default `true`. A leftover is tolerated only when it has an expiry (see below).
- `InstanceMove:Leftovers:LogKeyNames`, a boolean, default `false`. The start report then names the 20 smallest tolerated keys, in the order of their bytes (see below).

When both are set the larger cap applies: `max(MaxInPlaceKeys, floor(movable * MaxInPlacePercent / 100))`, where `movable` counts each owned data key once even if a scan returned it twice. Tolerance is on when either setting is above zero, and it stays on for the whole move: a percent cap that falls to zero because the data has drained is not the same as a deployment that tolerates nothing. With several groups, `movable` counts the keys of all groups that are still on the source, so set the absolute `MaxInPlaceKeys` or `MaxUnclaimedKeys` instead of a percent. A negative value or a percent above `100` is refused at startup. The defaults tolerate nothing, so a deployment that sets neither setting behaves as before: each leftover counts as invalid or foreign, and an existing `AllowedForeignSourceKeyCount` and digest still approve the foreign ones.

A key is a leftover only when no scan of the move could ever select it. It must match an in-place pattern of a string or hash cache in the move's groups and be taken as its own by that cache's in-place key map and ownership predicate (one that throws takes nothing), and none of the following may hold: a final-format scan pattern of any registered cache (routed versions included) matches it, a cache or set claims it, it is a name of the library, or its Redis type is not a native one. The leftover listing has a budget of its own, the default of the foreign key listing, and `ForeignSourceKeyListingMaxBytes` applies to foreign keys only. A listing that outgrows its budget keeps counting: the keys past it are counted by a hash of their name, their names are not kept, the digest then covers the listed keys only, and the reports show the unlisted count as `in_place_unlisted`. With `LogKeyNames` on, the 20 smallest names are kept apart, so the start report names the same keys whatever order the scan met them in. With it off, no name is kept outside the listing budget. A name over 1024 bytes is not kept and the alert then says `names_skipped=true`. The overflow is diagnostic and never blocks the start within the cap or the close. With no cap, nothing is classified as a leftover at the start: the keys are the foreign or invalid keys they were before, listed within `ForeignSourceKeyListingMaxBytes` as before. A key that fails this test keeps its class and is never tolerated. Sets never leave leftovers. The destination does not tolerate leftovers: a key of that shape on it still makes it not empty.

The `instance.source_inventory` gate prints the count and the cap beside the other counts:

```
invalid=0,foreign_source_keys=0,in_place=3/10,in_place_no_ttl=0,unclaimed=0/0,unclaimed_no_ttl=0,base=1000,listing=not_collected
```

With a cap above zero, leftovers do not count as invalid or foreign, and the start passes while `in_place` stays within the cap. `base` is the owned data key count the percent applies to and `in_place_no_ttl` the leftovers with no expiry. Above the cap the start is refused with `in_place_over_cap:in_place=C/CAP,in_place_no_ttl=K,base=B,caches=a=1;b=2,in_place_listing=<sha256>`, where `caches` holds the leftovers of each cache and the listing is the SHA-256 of the distinct physical keys, computed as the foreign listing is. No key name is logged by default: review the keys with an authorized inventory of the source and compare the digest. When a cap is set, an approval of foreign keys must not list a key the cap now tolerates, or its count and digest no longer match.

Expiry. The source inventory reads `PTTL` for each leftover, pipelined with the page of keys it came from. Owned data keys are never read for their expiry. A hash that has field expiries and no key expiry counts as having none. A key the scan returns twice is one key, and a read that found it without an expiry decides. With `RequireExpiry` on and a cap above zero, a leftover with no expiry blocks the start whatever the caps say: it is counted in `in_place_no_ttl` on the gate line, and the gate line is raised even when `invalid` and `foreign_source_keys` are within their approvals. The reason is the rollback: a deployment rolled back to a build that reads the in-place names serves a leftover's old value, which ends by itself when the key expires and otherwise lasts until a write replaces it. An operator who accepts permanent leftovers sets `RequireExpiry` to `false`.

Key names. Names may hold personal data, so the alert, the gate line and the metrics carry counts and a digest only. With `LogKeyNames` on, the `instance_leftovers_tolerated` alert also carries `keys=` and a JSON array of the 20 smallest tolerated physical keys, connector prefix included, in the order of their bytes. The over-cap refusal and the close alert never carry names.

What a tolerated key means:

- It stays on the source. The instance move never copies, reads or deletes it, its sweep after Done included, because the instance mover and its sweep scan only the standard key patterns of the move's caches. The destination never receives it.
- It stays until it expires or the source is retired, and is lost then. Its data is not in the new format on the destination, so a cache read after the move misses it.
- If the application is rolled back to a build that reads the in-place names after the move, a tolerated key serves its old value until it expires. That is why an expiry is required by default.
- The close gate never refuses a leftover that passed the safety test, whatever the caps of the leader that runs it: the caps are not stored with the move, so a replacement leader with other caps, with none, or with a percent cap whose data has drained, closes what the start tolerated. It raises the `instance_leftovers_grew` alert only when that leader's cap is above zero and the count passes it, for example because something wrote more in-place keys during the move; with no cap, or a percent cap of a drained base, it raises none. A leader that takes over a pending close reports the leftovers it finds the same way, with the alert and the gauges. A key that fails the safety test keeps its class at the close as before.

A start that passes with leftovers raises the `instance_leftovers_tolerated` alert once its transition is bound, with the counts and the digest in the detail. The gauges `uipath.caching.keymove.leftover_keys` and `uipath.caching.keymove.leftover_cap` report the count and the cap of each group, tagged `group` and `kind` (`in_place`, `unclaimed` or `foreign`).

### Leave unclaimed keys on the source

A source can also hold keys under the data affix that no cache of the move claims: orphans of a cache the application no longer registers, or of an earlier build, that match no in-place pattern and no scan. Such an unclaimed key is a leftover of its own kind. By default it blocks the start as an invalid key, as before. Two more settings in the same `InstanceMove:Leftovers` section let the start leave a capped number of them on the source:

- `InstanceMove:Leftovers:MaxUnclaimedKeys`, a count, default `0`.
- `InstanceMove:Leftovers:MaxUnclaimedPercent`, a decimal from `0` to `100`, default `0`.

The two caps combine as the in-place caps do: `max(MaxUnclaimedKeys, floor(movable * MaxUnclaimedPercent / 100))` over the same `movable` base of distinct owned data keys, with the same startup validation. They are independent of the in-place caps: an in-place cap tolerates no unclaimed key and the reverse. `RequireExpiry` and `LogKeyNames` apply to both kinds, and the expiry is read the same way. The defaults tolerate nothing, so a deployment that sets neither setting classifies every such key as invalid, exactly as before.

An unclaimed key is tolerated only when all of the following hold. It is on the source, under the data affix of the source's connector and library prefixes, and it is not pinned or one of the allowed keys. Its Redis type is a native one. No scan of the move can select it: no final-format scan pattern of any registered cache (routed versions included) matches it, no cache or set claims it, and it is not a name or a record of the library. A key that fails the test keeps its class, so a key that looks like a final-format key stays invalid and is never tolerated. The destination does not tolerate unclaimed keys either.

The gate line adds `unclaimed=C/CAP,unclaimed_no_ttl=K` after the in-place counts. Above the cap the start is refused with `unclaimed_over_cap:` followed by the same counts and `unclaimed_listing=<sha256>`, and the keys without an expiry are refused as `in_place_no_ttl` is, through `unclaimed_no_ttl`. The `instance_leftovers_tolerated` alert carries `unclaimed=`, `unclaimed_no_ttl=` and `unclaimed_listing=` when there are unclaimed keys, and with `LogKeyNames` on it adds `unclaimed_keys=` with the 20 smallest names. The listing, the budget and the digest follow the in-place rules.

What a tolerated unclaimed key means is what it means for an in-place key. It stays on the source and is never copied, read or deleted, the sweep after Done included. It is lost when the source is retired. Unlike an in-place leftover, an unclaimed key has no cache that explains it, so the close reads this kind with the caps of the leader that runs it. With both unclaimed caps at zero, an unclaimed key at the close is an invalid key, exactly as before the kind existed: a key written after the start blocks the close, and the source is not retired over data nobody approved. With a cap above zero, the close never refuses a tolerated unclaimed key and raises `instance_leftovers_grew` only when the count passes that cap. A leader whose unclaimed caps are zero therefore cannot close a move that was started with unclaimed keys tolerated; keep the caps the same for the whole move. The gauges `leftover_keys` and `leftover_cap` carry `kind` `unclaimed` for this kind.

### Accept foreign keys that expire

A source can hold keys under its connector prefix, outside the data affix, that no cache claims. Keys of an earlier application version, whose names start with the version, are typical: they expire by themselves, yet an exact list or an approved listing changes each time one is added or expires. Two settings in `InstanceMove:Leftovers` accept them by rule:

- `InstanceMove:Leftovers:AcceptForeignKeys`, default `false`, which leaves every such key a foreign one, as before.
- `InstanceMove:Leftovers:MaxForeignKeys`, the most distinct keys to accept, unset by default, which means no limit.

A value of `0` or less, a `MaxForeignKeys` without `AcceptForeignKeys`, and `AcceptForeignKeys` with a positive `AllowedForeignSourceKeyCount` are refused at startup.

A key is accepted only when all of the following hold. It is on the source, outside the data affix, and not one of the allowed keys. Its Redis type is a native one. No final-format scan pattern of any registered cache matches it, no cache or set claims it, and it is not a name of the library. A key that fails the test stays a foreign key. The destination accepts none. An accepted key stays on the source and is never copied, read or deleted, and is lost when the source is retired.

With no connection prefix the inventory reads every key of the database, so the setting then also accepts expiring keys of other applications on that server. The leader holds each accepted key in memory while it reads the source, for the start and again for the close: up to a 64 MiB listing, each entry counts 128 bytes plus four per byte of the name, and past it each further key still takes about 40 to 75 bytes, with no upper bound, whatever `MaxForeignKeys` says. Do not use the setting on a server with many millions of keys of other applications.

`RequireExpiry` applies: an accepted key without an expiry blocks the start, whatever the limit says. The gate line adds `foreign=C/CAP,foreign_no_ttl=K` after `unclaimed_no_ttl`, with `*` as the cap when there is no limit, and `foreign_source_keys` then counts only the keys that are not accepted. Above the limit the start is refused with `foreign_over_cap:` followed by the counts and `foreign_listing=<sha256>`. With `LogKeyNames` on, the `instance_leftovers_tolerated` alert adds `foreign_keys=` with the 20 smallest names. The close never refuses a foreign key, and raises `instance_leftovers_grew` only when the count passes a limit. The gauges carry `kind` `foreign`, with no `leftover_cap` value when there is no limit. The `lc=` token of the next section ends with `/fk<limit>`, or `/fk*` with no limit, when the setting is on.

The acknowledgement hashes of the router's own groups, `mg:{<scope>:<group>}:ack`, are the router's records on the source even for a group that is registered no longer, with no setting needed. They expire 24 hours after the last write. Those of another scope, and the `:sw` switch records, stay as before.

### Keep every node on the same leftover caps

The caps are read from each node's own configuration, and the start gate and the close gate run on whichever node leads. A fleet whose nodes disagree would tolerate a leftover under one leader and refuse it under another. So a node that tolerates leftovers or accepts foreign keys advertises its caps, the four caps and `RequireExpiry`, in the `lc=` token of its router entry, as `ik<keys>/ip<percent>/uk<keys>/up<percent>/rx<0|1>`, followed by `/fk<limit>` or `/fk*` when `AcceptForeignKeys` is on, and the leader of a fresh start compares the token of every fresh node with its own. `LogKeyNames` changes no verdict and is not advertised. A percent written as `10` or `10.00` is one value.

The start is refused with `instance.fleet:leftover_caps_differ:<values>` when they differ, where the values are the distinct tokens with the number of nodes behind each, separated by `|`, and `none` stands for a node that advertises nothing. No node name is in it. A node whose caps are all zero and that has `AcceptForeignKeys` off advertises nothing, which is what a build that predates the caps advertises too, so a fleet of such nodes starts as before. A leader that tolerates leftovers therefore refuses to start while an older node is still in the fleet, and a leader whose caps are all zero refuses while any node tolerates leftovers. The check applies to a fresh start only, and it is made twice: when the step begins, and again on the node views the start reads last, before it authorizes the transition, so a node that restarted with the same id and other caps in between is caught. The caps are not stored with the move, so a move that already holds its record is not checked again: a leader that takes over a start that is still pending, or a close, reads its own caps. Keep the caps the same across the fleet for the whole move. Changing them while a start is pending can make the replacement leader refuse that start or accept a different number of keys than the first leader did, and a close read with unclaimed caps of zero refuses an unclaimed key.

A set whose scan pattern matches a key and whose key map throws on it is no longer reported as a foreign key. The drain scans the patterns of every set of the group and asks the sets in registration order until one owns the key, so the check follows it: when a key matches a set's scan pattern, the key maps of the group's sets are asked in that order up to its owner, and one that throws makes the key invalid, even a set whose own pattern does not match. Only the key map the drain of the scanned side reads is asked: the old side's on the source and the new side's on the destination. The set drain fails on the same key at the close, so the source inventory counts it as invalid and the start is refused until the key or the map is fixed.

### Claim and timing options

`UseKeyMove` wires the claim automatically. With a library key prefix of `orders:` and an application `KeyNamespace` of `Orders`, the claim lives at `orders:mx:{orders}` under the connector's key prefix. The claim stays held while the move is active, including across leader changes. The leader uses its 30-second lease, renewed every 10 seconds, and waits 60 seconds before releasing a pending claim with no matching state token.

If a Redis failover loses the claim and another move acquires it first, the leader sets an operator hold with reason `claim_conflict`.

In Done, the mover deletes leftover in-place keys that belong to the group's managed caches and map back to their original key. After an empty pass, it waits out the replica lag window and checks the masters for any keys that resurfaced. The leader confirms the deletes and the sweep marker in Redis before closing the claim. A finished group stays registered: 4.0.0 has no public command that removes its control records. A paused or unconfirmed sweep keeps the claim open.

Set timing overrides under `KeyMove` in the section passed to `AddCachingRouter`. For example, with `sectionName: "RouterCaching"`, set `RouterCaching:KeyMove:MoverPollInterval` to `00:00:03`. The router validates positive durations at startup and applies changes on restart. See [the key move settings reference](../reference/settings.md#router-key-move).

| Key | Default | What it controls |
|---|---|---|
| `KeyMove:AckStableWindow` | 2 minutes | Every node must acknowledge Preparing and the node view must stay unchanged for this window before the leader steps directly into Copying. |
| `KeyMove:CloseDelay` | Longest source TTL, capped at 7 days | How long the group stays Copied before Close, giving old in-place values time to expire. |
| `KeyMove:CloseConfirm` | 2 minutes | How long every node's flag view must stay at the closing stage or above before Close. |
| `KeyMove:MoverPassInterval` | 30 seconds | Minimum time between the starts of two mover passes of a unit. |
| `KeyMove:MoverPollInterval` | 2 seconds | How often the mover host checks state and units. |
| `KeyMove:PromotionTimeout` | 20 seconds | How long a read can spend promoting one key before giving up. |

Set the mover's pace under `KeyMove:Mover`, for example `RouterCaching:KeyMove:Mover:StartKeysPerSecond`. The rates count per scan unit, one per Redis primary. An instance move's mover keeps the same rates, with each group as one unit. The rate's pauses and schedule windows do not hold it. It ramps only while the health read succeeds and no pause of the rate is in force, so a move whose health cannot be read stays at `StartKeysPerSecond` and `StartBytesPerSecond`. Raise them to move faster. Changes apply live, on the next evaluation. A value the validator refuses fails the start, and on a reload it leaves the last valid rates in use. While the mover moves keys, each unit starts at `StartKeysPerSecond` and `StartBytesPerSecond`. It grows by `IncreaseStep` every `IncreaseInterval` while the unit moves keys and Redis stays healthy, up to the maximum, and backs off on load. The mover reads the load of each primary and replica with `INFO`, and the client refuses that command on a connection without admin mode. `allowAdmin=true` is optional for both moves. Without it the library sends `INFO` through a script (`EVAL redis.call('INFO')`, to the node it reads, with no key) and reads the same text, so the ramp and the memory, CPU, replication-lag and latency rules work as with admin mode, and the run id that names the server process a scan cursor belongs to is read the same way. The connection then has to be allowed to run scripts, which the move needs anyway. Only when the server refuses the script too (an ACL that denies `EVAL`, a disabled command, a service without scripting) does a key move, like an instance move, hold `StartKeysPerSecond` and `StartBytesPerSecond`: it does not ramp and it does not pause, and the start dry run does not stop. The dry run, the mover and the done sweep then raise the `health_admin_unavailable` alert once for the group, shared among them, and again only if the health read works in between and is refused later, with no key names, so an operator knows the move runs at the start rate. A key move that holds still needs the run id, so a connection that can read neither `INFO` nor the script that reads it does not start (`start.server_preflight:server_identity_admin_or_script_required`). A live reload of the start rates reaches the units that hold. What you lose then is the ramp, and the running mover's own checks that need `INFO`: the memory rules (ceiling, evictions, growth), CPU, replication lag, and the backoff on the mover's latency and timeouts. The start gates still read the eviction policy on the leader's admin connection, and the out-of-memory backoff, the schedule windows and the rate caps still hold. Only a health read that neither admin mode nor a script can make is held this way. Any other failure of the read, such as a timeout or an error from Redis, and any red reading from a read that works, make the mover wait. A dry run raises the `dry_run_paused` alert once for each kind of pause, with the cause. When the health read fails, the leader's start dry run stops and records `start.dry_run:paused` with the same detail, then runs again after `DryRunRetry`. Any other pause, such as a schedule window or a red reading, makes it wait as before. Each dry run reads keys at the starting rate in force when it begins, and never ramps up. An amber reading slows it until that run ends. Its estimated duration assumes the starting rate. See [the mover pace settings](../reference/settings.md#router-key-move-mover-pace).

## How a move notices a failover

A failover of a Redis server can take back writes that a move relies on, so the move has to notice it. It has two modes for that, for key moves and instance moves alike:

- **Strong** is the default. The move reads the replication id (`master_replid`) and `run_id` that the server shows in `INFO`, in a plain call, in a `MULTI` transaction and in a script.
- **Simple** needs no replication id. The move keeps a mark on each server, the hash `<library>mg:mark` under the connector's key prefix, and renews it every 2 seconds. A mark that is gone, or that nobody renewed for more than 10 seconds, gets a new id, and that counts as a failover. The server still has to run scripts and to show `run_id` in a plain `INFO` call.

Every node asks each server it uses when it starts, and uses one mode for both servers of an instance move:

- Every server gives the strong evidence: the node uses the strong mode.
- A server lacks one of the two fields, or refuses one of the three calls: the node uses the simple mode and raises `instance_evidence_fallback`, once per server. The detail names the server (`src`, `dst`, or `server` for a key move) and the reason, such as `dst: INFO has no master_replid`.
- A server does not answer: nothing is decided. The node asks again every 2 seconds, and a start waits with `start.evidence_unknown`.

Set `KeyMove:FailoverEvidence` to `Simple` to use the simple mode without asking.

A move keeps the mode it started in until it is over. The leader stores the mode in the state record and every node follows it, also a node that would choose the other one. When a server stops giving the strong evidence during a strong move, the leader holds the group with `instance_evidence_lost`. No step runs then, not even a step back. The move goes on by itself once the server gives the evidence again, so restore the server version, or the right of the user to run `INFO` in transactions and scripts. The leader also uses this hold when two groups were started in different modes: the strong one waits until the simple one is over.

| Id | What it waits for and what the operator does |
| --- | --- |
| `start.evidence_unknown` | `server_unanswered`: a server has not answered yet. `instance_evidence_lost`: another group still moves in the strong mode, and a server no longer gives that evidence. Restore the server, or wait until the other move is over. |
| `start.simple_unknown_nodes` | Every node knows the simple mode (`fe_s`). The detail lists the nodes that do not. Deploy a build that has it to them. |
| `start.simple_needs_origin` | No cache of the group would lose data for good. The detail lists the caches that are `AtMostOnce`, or have no origin and do not set `AcceptRefill`. Set `AcceptRefill` on a cache with no origin where a refill is fine. An `AtMostOnce` cache is always refused: take it out of the group, or use servers that give the strong evidence. A running simple move does not take in such a cache either and raises this alert, and a node in the simple mode does not recover a lost state that names one. |
| `start.simple_needs_one_slot` | One primary holds all records of the move. A cluster needs a hash tag in the library key prefix. |

These four refuse only the start. The caches of the group are served as before.

The simple mode has limits:

- A group with data that no origin can bring back is refused, as `start.simple_needs_origin` says.
- One primary must hold all records of the move.
- A key move scans a replica only when the application's own connection has `allowAdmin`. Otherwise it scans the primary.
- Active geo-replication is not supported: a second primary that takes writes would hold a mark of its own.
- A failover away from a server and back to the same process within about 20 seconds, without a restart, is not noticed.
- A server clock that steps back at the moment of such a failover can hide it as well. Both limits also apply to the scan of the keys before a way back, whose result a later step can use.
- More than 10 seconds without any running node count as a failover, although nothing was lost. An instance move then pauses for 5 minutes and goes on, and three such pauses within an hour hold it until an operator resumes it (see [the pause settings](../reference/settings.md#router-instance-move-pause)). A rolling deployment leaves no such gap.

When the last move is over, the leader gives its marks an expiry of one hour and renews it while it runs. If the expiry could not be set, the leader raises `mark_expiry_failed` or `baseline_unavailable`. The mark is a small hash that harms nothing, so delete it by hand if no move runs.

## Exception approvals

`ApproveAsync` stores an exception for the current state identity. Pass exactly the confirmation text returned by `KeyMoveApprovalKinds.ConfirmTextOf(kind)`. `Approvals` in the status lists the active exceptions.

| Kind | Effect and what the operator does | Confirm text |
| --- | --- | --- |
| `force_reverse` | Starts a step back past a failing reverse node gate. The retirement and release checks still apply. Approve it when the reverse gates wait on a node that will not recover. | `reverse although a node does not meet the reverse gates` |
| `abandon` | Starts a closed group cold when every managed cache accepts a refill. Approve it from Done. It waits while a live node does not act on the closed state, such as one that already runs the instance move that follows. An instance move group has no abandon: `ApproveAsync` answers `NotApplicable` and stores nothing. | `abandon the move and start every cache of the group cold` |
| `drain_discard` | Deletes the sets a set cache leaves on the side the next step leaves behind: the old side at Close, the new side on the way back to Off. It covers the sets and member counts at the time of the approval, and a pop or remove since voids it. | `delete the members left on the drained side of the group's set caches` |
| `enable_instance_move` | Not stored through `ApproveAsync`. `EnableInstanceMoveAsync` sends it as the first enable of an instance move group (see below). | `create the enrollment of an instance move group that has never moved` |
| `force_init` | Not stored through `ApproveAsync`. `ForceInitializeAsync` sends it to recover an instance move group after a total loss (see below). | `start the group off and accept possible data loss` |
| `rebuild_state` | Not stored through `ApproveAsync`. `RebuildStateAsync` sends it to rebuild a lost state record from the control records (see [A lost state record](#a-lost-state-record)). | `rebuild the state from the surviving control records and hold the group` |
| `unconfirmed_writes` | Not stored through `ApproveAsync`. `AcceptUnconfirmedWritesAsync` sends it to let an open instance move go on when a `confirmed` side lost its replicas (see [Replicas of an instance move](#replicas-of-an-instance-move)). | `go on without a replica and accept that a failover can lose the last writes` |
| `stream_group_abandon` | Not stored through `ApproveAsync`. `ApproveStreamGroupAbandonAsync` stores it: the drain skips a consumer group of a drained stream that has no live consumer (see [Stream drain of an instance move](#stream-drain-of-an-instance-move)). | `skip a consumer group of the drained stream that has no live consumer` |
| `stream_drain_discard` | Not stored through `ApproveAsync`. `ApproveStreamDiscardAsync` stores it: the drain deletes a drained stream that has no consumer group left, with the entries it still holds. | `delete the drained stream with the entries it still holds` |

Close waits until the old side of every set cache holds no set (`close.sets_drained`), so a set that is only read, never popped, blocks it until a `drain_discard`. The start refuses a set on the new side (`start.receiving_sets`), and the way back to Off waits for the new side to be empty (`receiving_not_empty`, gate `way_back.sets_drained`).

Switch a set cache to the new keys only after Close. Before the group is done, a set cache on the new keys refuses every call, and the start, Close and the way back to Off wait while any node keys one there (`sets.new_side_before_done`). The start also refuses while any node registers a cache of the group with no source, and so does `abandon` from Done, which also waits while any advert is stale. Over two instances a set cache keys the same on both sides, so the new-side checks do not apply there, and `drain_discard` and the drain checks look for its sets under the router's key on both servers.

`EnableInstanceMoveAsync(group, confirm)` sends the first enable of an instance move group, with the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)` returns. It writes and spends the enrollment pair on both instances and creates the group's state in Off, under the leader lease of the node that leads the group, and raises the `enrollment_created` report. Only that node runs it: any other node, the leader while a step of the group runs, or a node that lost the lease during the enable answers `LeaseBusy`, so send the command again until it answers `Created` or `AlreadyEnabled`. Any node answers `AlreadyEnabled` once the group has a state past its first enable, so a repeated enable writes nothing. `Refused` means the records do not allow the enable, and a resend does not help until they change; the reason comes in an `enable_refused` alert, raised once per group and reason until an enable succeeds. Init can finish an interrupted first enable or refresh an existing Off identity, and it refuses to create Off from absence after the enrollment is spent.

Send the first enable once per group. If both instances lose every record of the group, including the enrollment pair, a repeated enable cannot be told from the first: it starts the move over from Off, and values cached under the lost state may be served stale or lost. The recovery for that case is `ForceInitializeAsync(group, confirm, operatorId, reason)`, with the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.ForceInitialize)` returns. It creates Off with an epoch above the highest one the node acts on or any node of the node list acknowledges, and never below the server clock, so no old writer passes its checks, and records the operator, the reason and the time. A node that has never known a state of the group, such as one started after the loss, adds no epoch; when every node that lists the group is such a node, the epoch is the server clock's, as for a first enable. It answers `Refused`, with the reason in a `force_init_refused` alert, while the node list cannot be read, is empty, holds a stale advert or has changed within `KeyMove:NodeListStableWindow`, while a node that lists the group knew a state and acknowledges no identity, while no node acts on an epoch of the group, or while a control record of the group survives on either instance. The node samples the node list at each lease renewal while the group has no state and at each send, so a send on a node list it has not watched for the window is refused and a resend after the window goes on. A durable state answers `AlreadyEnabled`, a node that does not lead the group answers `LeaseBusy`, and a surviving enrollment pair is replaced. A resend must repeat the same operator and reason: it finishes a pending forced Off, and one with other texts is refused. If the floor rose above a pending forced Off since its first send, a resend with the same texts drops it and its control records and starts over above the floor, with a `force_init_replaced` alert. A resend also starts over when a pending forced Off stopped before its commit marker and cannot resume. One that began its commit or holds a repair or quarantine is kept and refused. Data written during the lost move may be gone.

## Holds

`HoldAsync(group, reason)` keeps the group at its stage until `ReleaseHoldAsync` or `ResumeAsync`. A step back still runs while a group is held, down to Off, and the hold stays, so the next start waits for you. The keys that the way back of an instance move leaves on the destination are deleted once you release the hold. The move also holds itself, for example when a node without key move support joins, canary keys are counted, or a server no longer gives the [failover evidence](#how-a-move-notices-a-failover) of the move (`instance_evidence_lost`). `AutomaticHold` shows that reason. On the way back of an instance move, an automatic hold still stops the copy back and the step to Off, for example while the leader repairs the keys a failover lost. It ends by itself once its cause is gone, except one whose reason starts with `failure_limit:` or `contract_broken:`, which waits for `ResumeAsync`. `ResumeAsync` clears both kinds after pending contract keys are reconciled. Its result gives the refusal reason and any keys still pending.

`ReleaseHoldAsync(group)` clears only the operator's hold. A hold the move set itself stays, also one whose reason starts with `contract_broken:`. Use it when an application holds a group by itself and wants to take back only its own hold. It answers `Resumed` once the operator's hold is clear, also when none was set, and the group can still be held: read `AutomaticHold`. There is one operator's hold per group, so the call also clears the one that a person, a [rebuild](#a-lost-state-record), a recovery or a claim conflict set.

## Why a group waits

When the leader's last step took no step, `BlockingGates` lists each reason as `code:detail`. The detail names the failing gate IDs, for example `start_blocked:start.dry_run,start.release_floor`. `BlockedSince` is when the leader first saw those reasons. It starts again when they change, so on a pending start it shows how long the present reason holds it, not the whole time. Both clear once a step is taken.

Common codes:

- `start_blocked`: a start gate fails.
- `stage_pending`: the stage waits for the mover, such as `copied:drain.confirming_pass`.
- `close_pending`: a close gate fails.
- `receiving_not_empty`: the new side of a set cache holds a set on the way back to Off.
- `reverse_blocked`: a reverse gate fails.
- `held`: an operator or automatic hold.
- `gate_override`: a forced reverse went past a node gate.
- `abandon_started`: the leader began an approved cold start.
- `abandon_marker_cleared`: the leader removed a stored `abandon` approval, a cold start marker or both from a done instance move group, which has no abandon. The group stays at `Done`.

## A lost state record

A failover or a deleted key can lose the state record of a group, or put back an older copy of it, while its control records survive. It shows in two alerts:

- `state_missing`: the record is gone. A node that knows an earlier stage goes on with it. A node that starts now knows none, so its writes to the group fail closed.
- `identity_conflict`: the record is older than the control records, or than what the node acts on.

Do not call `InitializeAsync` on a group that has moved: it writes a new Off record over the stage the control records show. Rebuild the record instead:

```csharp
var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.RebuildState)!;
var result = await operations.RebuildStateAsync("orders", confirm, "ana", "state shard lost at 10:40");
```

The stage, the direction and the caches come from the control records alone, and no value is touched. Records of a transition that never committed give the stage before it. The new state holds the group with the text `state_rebuilt:{operator}:{reason}`, which the status shows as `OperatorHold`. The residue counts are unknown after a loss, so reads keep their fallback to the source keys.

| Answer | What it means and what to do |
| --- | --- |
| `Rebuilt` | The state is durable and the group is held. A `state_rebuilt` alert names the operator, the reason and the new identity. |
| `NotNeeded` | The stored state is durable and no control record is newer. Nothing was changed. A second call after `Rebuilt` answers this, once it repeated the last write and its replica wait. |
| `Unknown` | The new state was written, or may have been, and the call did not see it end: it is not durable yet, an answer of Redis was lost, or a failover took the state again. The leader finishes one that is still there. Call again after about 10 seconds. |
| `LeaseBusy` | Another node leads the group, or a step runs on this node. Call again, on each node in turn. |
| `NoRecords` | Neither the state nor a control record survives (see below). |
| `Refused` | Nothing was written. A `rebuild_refused` alert names the reason. |

A `wait_skipped` alert next to `Rebuilt` or `NotNeeded` means that no replica confirmed the rebuilt state. A failover can still lose it: `state_missing` then comes back, and the same call rebuilds the state again from the control records.

The reasons of a refusal:

- `records_disagree`: two records, or a record and the stored state, name different stages, identities or caches for one epoch.
- `records_unreadable`: a control record or the state hash does not have the fields it needs, or names a stage or a cache that cannot exist. This includes a moving group whose records name no cache, and a copying or done group whose records do not name the run its markers belong to.
- `records_behind`: a node, or the group's claim, knows a later step than the last one the records show as committed, so the records lost steps too. A rebuild would send every node back to an older stage.
- `transition_pending`: the stored state is a transition the leader still has to finish. Wait for it.
- `claim_malformed`: the group's claim cannot be read. See `ReadClaimAsync`.
- `claim_missing`: an instance move group between `Preparing` and `Copied` whose claim neither server shows, or one at Off whose claims on the two servers do not match.
- `purge_unknown`: the group is at Off, and nothing shows whether the abandon from `Done` that brought it there had deleted the in-place keys (see below).
- `redis_unavailable`: Redis did not answer before anything was written. Call again.

An instance move group is rebuilt from `Preparing` to `Copied` and on the way back. A lost record at `Done` is refused with `the terminal state has no surviving proof of adoption`, since the control records do not prove that every node took the source out of use. Contact support for that case. The nodes that still know the stage keep serving the group, so do not restart them.

Before `ResumeAsync`, check that:

- the stage and direction in the status are the ones the group was at, and every node reads them (no new `state_missing` or `identity_conflict` alert);
- reads and writes of the group work on a node that was restarted after the loss;
- the stage setting still asks for the stage you want, because the leader goes on from there.

The hold is the one of `HoldAsync`: it stops every step forward, but a group that is on its way back goes on to Off without `ResumeAsync`. A group rebuilt before `Copying` no longer knows which leftover standard keys its start accepted, so the purge before copying deletes none and waits until they are gone.

An abandon from `Done` turns the group off first, then deletes its in-place keys, and settles the claim last. When the state is lost in between, the open claim shows that the keys were not all deleted, and the rebuilt group deletes them. Without that claim, or when the rebuilt state is lost again before the keys are gone, the rebuild is refused with `purge_unknown`: deleting the keys again would take the values written since, and keeping them could serve values older than the ones `Done` served. Then:

- If you know that the abandon ended (an `abandon_started` alert, and later no in-place key from before it), call `InitializeAsync`.
- If you do not, delete the in-place keys of the group first, then call `InitializeAsync`.
- If `ReadClaimAsync` still shows an open claim after that, release it with `ReleaseClaimAsync` once the in-place keys are gone.

When nothing survived, no call can tell where the group was. A group that has never moved has no control record yet, so call `InitializeAsync` for it. For an instance move group, use `ForceInitializeAsync` (see [Exception approvals](#exception-approvals)). An in-place group that was moving starts again at Off: stop every node of the application, start them, and call `InitializeAsync`. Values that were already on the standard keys are not read at Off, and the start waits until those keys are gone or accepted.

### Lost instance witness repair state

Resume a repair whose state hash survives. If the hash is absent and the controls still name the lost repair, `RebuildStateAsync` answers `Refused` and writes nothing. Contact support with the exact surviving repair identity. Under the destination lease, support can quarantine that identity. Quarantine fences both sets of controls at a fresh epoch and keeps the controls and state pending. The leader can resume interrupted fencing.

Support releases the exact quarantined identity under the destination lease. If the witness evidence shows one side rolled back, support needs a complete inventory of move-owned keys in the affected slots. Release repairs the affected data and verifies a fresh checkpoint before publishing the recovered stage. Missing or conflicting evidence keeps the group pending, and its operator hold stays in place until publication.

## Stream drain of an instance move

The close and the way back retire each topic stream on the side they leave: the stream is deleted once every consumer group on it has read what it must and has no such entry pending. Until then the group stays at `Copied`. At the close that is every entry up to the newest one the leader saw when it first looked, with every node at `Copied`: from then on each event is published on both instances and every node takes both, so the source's stream can be retired while the application keeps writing. Another node that takes over as the leader looks for itself. On the way back it is every entry, as the nodes stop publishing on the destination there. Only the streams of the group that moves are retired; those of the other groups of the move, with their entries and consumer groups, stay on both sides. A `drain_pending` alert, raised after 5 minutes, names the stream and at most 5 consumer groups that hold it, each with its pending count and, on Redis 7.0 or later, its lag: `{stream} held by {group} (pending 1, lag 2)`. A consumer group is named for its node. When no group is left to read the entries of a stream, the alert says `{stream} held by no consumer group: only a discard removes its entries`. The alert is raised again, at most once a minute, when other groups hold the stream.

A node that was replaced leaves its consumer group behind. The leader destroys the group of a node that left or went stale in the node list. It only ever destroys a group that holds the stream, with a pending entry or one not yet delivered to it: the retire deletes the stream, and so any other group on it. Once the node's entry is gone, and while some node in the list is fresh, it also destroys a group when:

- the group has undelivered entries and its position has not moved for the whole gone window (the longer of 10 advertise intervals and twice the freshness window, 5 minutes by default), seen by one leader without a break; or
- on Redis 7.2 or later, the group has consumers and each has been idle for longer than that window.

The delete checks again, on the server, that such a group has not moved and, where idle time judged it, that its consumers are still idle; a group that reads again in between is kept. It also reads the node list again, so a node that is listed again keeps its group, and it removes such a group only while it still holds the leader lease it judged it under. While a discard of the stream is approved and unused, no group is removed, since the removal would void it. The judgement covers only the stream and side it was made on: the drain leaves the node's other groups alone. The stream maintainer can still delete one by its own rule while the move lasts, once every consumer of the group was idle for over an hour and the quarantine has passed.

A node that is alive keeps its group while it has an entry. One that lost its entry and stopped reading, and reads again later, finds its group gone: it expires what it cached for the topic and makes the group again.

Before Redis 7.2 a group that has only pending entries is not judged, since an idle time there does not count a read that returns nothing. It keeps the drain waiting until an operator abandons it. `ApproveStreamGroupAbandonAsync(group, stream, consumerGroup, confirm, operatorId)` makes the next retire skip one consumer group, with the text `KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.StreamGroupAbandon)` returns. A group with a consumer active in the last 5 minutes cannot be abandoned. Before Redis 7.2 this check is weaker: a live reader of a quiet stream can have no consumer or look idle, so check that the node is gone before you abandon its group. A live node that loses its group gets missed cache entries, never stale ones.

A stream that holds entries and has no consumer group left is not deleted, as when the only group on it was a replaced node's. `ApproveStreamDiscardAsync(group, stream, confirm, operatorId)` deletes it with its entries, with the text of `KeyMoveApprovalKinds.StreamDrainDiscard`. It covers the stream as it is at the approval, so a later write voids it.

In both calls `stream` is the name the alert prints before `held by`. They work on any node, answer `NotApplicable` for a stream that is not one of the group's, and `ApproveAsync` refuses the two kinds.

## Rolling back

| From | How | What happens |
| --- | --- | --- |
| `Off` | Nothing to do. | Nothing was written. |
| `Preparing`, `Switching` | Set the flag to `off`. | The group returns to `Off`. Nothing was moved. |
| `Copying`, `Copied` | Set the flag to `off`. If a reverse node gate fails, `force_reverse` is available. | The group steps back with `Reverse` set. It walks `returning`, `copying-back` and `copied-back` while the mover copies the standard keys back. The retirement pass must clear the old markers. At `copied-back`, a complete, unchanged reverse inventory lets the leader sweep the standard keys and return to `Off`. Over two instances, a node at `copied-back` publishes invalidations on the source only, as at `Off`, so the destination's topic streams stop growing and the way back can retire them while the application keeps writing. A node in forward `Copying` or `Copied` takes invalidations from both instances, so a node that falls behind there still hears these writes until it reads the newer state. Source-only publishing starts when the leader stamps the `copied-back` identity (state field `wbSrcOnly`). It does so once every node on either node list either acknowledged `copied-back` or advertises `im_lsb` on every advert it has, the token of a build that takes both instances in forward `Copying` and `Copied`. While a node of an earlier build is listed on either instance and has not acknowledged, or the source node list cannot be read (`src_unread`), the nodes keep publishing on both instances, and the step waits with `way_back.source_only:` and the node names until that node catches up or its advert expires from the node list. The destination's streams are retired only after the stamp, and a retired stream that holds entries or pending deliveries again is retired again before the move returns to `Off`; one made again empty is left alone. A group with no broadcast stream needs no stamp and keeps publishing on both instances. Nodes of an earlier build still publish on the destination under the stamp; a retire that waits on them reports `way_back.source_only:publishing=` and their names. A cache without an origin must accept refill if it still has residue. Hashes and caches with no origin have [rules of their own](#hashes-and-caches-with-no-origin-on-the-way-back). |
| `Copied` | Set the flag to `copying`. | The group returns to `Copying`. |
| `Done`, key move | No step back. Approve `abandon` for caches that accept a refill. | Every cache of the group starts cold on its standard keys. |
| `Done`, instance move | No exit. Roll back before `Done`; `abandon` is refused. | The group stays at `Done`. |

With `Reverse` set, enum values `Preparing`, `Copying` and `Copied` display as `returning`, `copying-back` and `copied-back`, respectively.
A released reverse group returns to `Off`, displayed as `off`.

During `returning`, a whole write or a delete of a cache with an origin deletes the in-place key first, then writes or deletes the standard key. A write that stops between the two steps never leaves an older in-place value behind a newer standard one. The new value is then not stored. If the standard key holds an older value, readers still get it until the write or delete is repeated or that value ends. If the standard key holds none, a read is a miss that the origin fills. If the second step fails, the call answers `Unknown` and nothing retries it later, because a late retry could undo a newer write of another node. If the group changes stage between the steps, the call runs again under the new stage. Between the steps, a key that had only its in-place value is a miss, and a conditional create at that moment can succeed; the write then replaces what it created.

During `returning`, a same-slot conditional create on a custom in-place source layout checks both keys and retires an observed, nonservable in-place row in one script. For different Redis Cluster slots, the create checks that the in-place key is physically absent, then creates the standard key only if absent and under the same move identity. An in-place row that would require cross-slot retirement causes an unsent result and increments `uipath.caching.keymove.reverse_create_cross_slot` (meter `UiPath.Caching.Migration`) with the cache and group tags.

A step back starts only once a node has shown the lower flag for 60 seconds without a change. A flag that comes back up within that time asks for nothing. A flag raised while a reverse runs waits until the group is `Off` again.

Keep the code that reads the in-place keys deployed throughout the move. Nodes advertise the release floor from the running library and advertise in-place readers from their group registration. Start checks the release floor on every fresh node. Close checks each node’s readiness and waits for every fresh node to advertise the group’s readers.

### Hashes and caches with no origin on the way back

String and hash caches move back, with and without an origin. A cache with no origin takes no write in `returning` and takes writes again from `copying-back` on.

These calls first move a hash that is still on its standard key back whole:

- **A write of some fields or a removal of fields**, in `copying-back`. In `copied-back` it returns false while the standard key still holds the hash.
- **A refresh**, in `copying-back` and in `copied-back`.

When the hash cannot move back, the call returns false and nothing is sent.

An overwrite in a cache with no origin moves the standard key back in the same way, in both stages too, and then replaces the in-place one in one step, so a read finds the old value or the new one, whatever fails between the steps. It returns false, and stores nothing, while the standard key cannot move back. Delete the key first, which stays possible. These cannot move back:

- a value that is too large for the move
- a hash of which only some fields can be read
- a string that the in-place format cannot hold
- a key that does not map to its in-place key and back
- a key of a Redis type other than string, hash or set
- a key under a running `Clear`

A read, a write that moves a key back and the mover apply the same check to the key map. A key whose in-place key belongs to another cache, or does not read back as the same key, stays on its standard key, where reads still serve it. With `ShardKey`, a key that is wrapped whole in a hash tag, such as `{id}`, shares its standard key with `id`, and the mover moves that key back to the in-place key of `id`.

A standard value that no read can serve cannot move back either, so the overwrite deletes it and then writes the new one. If it fails between these two steps, the key holds no value and the call answers `Unknown`.

The mover handles a key that it cannot move back by the origin of its cache:

- **No origin.** The standard key is not deleted. One that is too large or unreadable holds the step at `copying-back`, and one that does not map to its in-place key and back holds it at `copied-back`.
- **With an origin.** A value that is too large to move back is deleted and loaded again. An unreadable hash holds `copying-back` too.

`uipath.caching.keymove.keys_skipped` counts these keys by `reason`. The dry run reads no hash on the way back, so it counts one that is too large as movable.

A cache with no origin that shares a standard key between versions (`CompatibleWith`) cannot be rolled back: its keys stay on the standard side, its writes stay closed and the step holds at `copying-back` until you delete the keys. The dry run of the way back counts them as `no_reverse`.

## Controls at a glance

Each control a move uses, in the order a group meets them. Live means a node picks up a change with no restart. Restart means a new release or a restarted process.

| Control | Default | Live or restart | Allowed changes | Refused or one way |
| --- | --- | --- | --- | --- |
| `UseBypassWhen` on the router | Off: no setting means the library path | Live, polled every 2 seconds by default | On or off at any time. Leaving bypass waits for subscriptions and pending writes. | Ignored for a group that has cut over or switched. A node in bypass blocks a start. |
| `UseCutoverWhen` on the router (or `UseFlags`) | No cutover | Live, polled every 2 seconds by default | On at any time, and leave it on after `Done`. Off before the group's switch is recorded, with the key move at `Off`. | Once the switch is recorded the group stays on the library path whatever the setting says. The record is never undone. A key move that is not at `Off` [keeps the group there too](router.md#groups-with-a-key-move), and the node raises `cutover_setting_missing` once the setting has been off for 60 seconds. |
| `UseWriteFormatWhen` on the router (or `UseFlags`) | `null`, the envelope | Live, polled every 30 seconds by default | Applies to in-place keys only; standard keys follow the application's [own serializer configuration](router.md#write-format-per-group). `messagepack` writes MessagePack once the group is cut over, acknowledged and switched and the gate is open. `json` writes the envelope on the next write. | No switch while the group's keys move (`uipath.caching.router.format_switch_held`). Converted values stay MessagePack and still read. |
| `FormatNegotiation:Mode` | `Auto` | Restart | `Auto` or `Force` | None. |
| `Serializer.Write` and `Serializer.MigrateOnRead` of a policy | `json`, and no rewrite when no policy sets `MigrateOnRead` | Restart | Turn the rewrite on once the format is written. Turn it off at any time. | A rewrite is upward only and is never undone. Both formats stay readable. |
| Running library’s release floor | Advertised by nodes running the intent model | Restart | Deploy a qualifying build to every node. | A missing floor advert blocks start (`start.release_floor`). |
| Stage flag (`IMigrationStageSource`) | No view until the first valid read, so the group stays `Off` | Live, polled every 2 seconds from `Preparing` to `Copied`, and at `Off` for a group added with `listed: true`. Polled every 60 seconds otherwise | Up at any time, one stage per step, each through its gates. Down from `Preparing` to `Copied` after the lower flag held for 60 seconds. | A missing or unknown value keeps the last view. Below `done` on a `Done` group only raises `flag_below_closed`. |
| `HoldAsync`, `ReleaseHoldAsync` and `ResumeAsync` | Not held | Live command | Hold or resume at any stage. | A hold never changes the flag. A step back still runs while held; only an automatic hold stops the way back of an instance move. |
| `KeyMove:Pause` under the router section (an instance move's failure tolerance) | 3 failures in an hour, a 5 minute soak | Live, read on each leader pass | Any value in range. | A value out of range fails the start. On a reload it leaves the last valid settings in use. |
| `KeyMove:ClockSkewBound` under the router section | 2 seconds | Restart | A positive duration, or `-00:00:00.001` to turn the check off. | A server clock further off blocks the start (`clock_skew`). |
| `KeyMove:Mover` under the router section (the mover's rate) | 1,000 keys and 10 MiB per second at the start of a unit | Live, read on each evaluation | Any value the validator accepts. | A refused value, such as a rate under its floor, fails the start. On a reload it leaves the last valid value in use. |
| In-place reader registration | Advertised for each group with registered caches | Restart | Keep the group’s readers registered until the move is done and swept. | `close.in_place_readers` waits for every fresh node. |
| `KeyMove:NodeListStableWindow` under the router section | Twice `Redis:FormatNegotiation:LivenessWindow`: 240 seconds with the default `LivenessWindow` of 120 seconds | Restart | Set a positive duration such as `00:05:00`. It replaces the default. | A stale advertisement blocks even after the window has elapsed. While the view has not been stable for the window, the refusal reads `view_changed:stable=37s/240s`: the seconds the view has stayed the same over the window. |
| `KeyMove:ExpectedReplicasPerMaster` under the router section | Unset: read from `CLUSTER NODES`, and none on a standalone Redis | Restart | Set the replicas each primary is configured with, 0 or more. A key move on a standalone Redis needs it. | Unset on a standalone Redis, `start.server_preflight` blocks with `replicas_unknown`. Fewer connected replicas than configured block (`replica_unhealthy`). More block too (`replicas_mismatch`), at the start and before each later forward step; an instance move checks the count only at the start. A replica that is down during every check goes unseen. |
| `InstanceMove:Source:ExpectedReplicasPerMaster` and `InstanceMove:Destination:ExpectedReplicasPerMaster` under the router section | Unset: takes `KeyMove:ExpectedReplicasPerMaster` | Restart | Set the replicas each primary of that side lists, 0 or more. A server that hides them needs no count. | Fewer listed replicas block the start (`replica_unhealthy`), more block it too (`replicas_mismatch`). See [Replicas of an instance move](#replicas-of-an-instance-move). |
| `KeyMove:FailoverEvidence` under the router section | `Strong` | Restart | Set `Simple` to use the mark without asking the servers. | A running move keeps the mode it started in. See [How a move notices a failover](#how-a-move-notices-a-failover). |
| `KeyMove:EvictionPolicy` under the router section | Unset | Restart | Set the `maxmemory-policy` of every primary, such as `noeviction`, for a Redis that refuses both `CONFIG GET` and `INFO memory`. | Used only when Redis reports no policy. A reported policy that differs blocks (`eviction_policy_mismatch`), and an attested `allkeys-*` policy blocks. |
| Close (`done`) | Not closed | Live, through the flag | Once the close gates pass. | One way. A key move's only exit is `abandon`, which starts every cache of the group cold. An instance move has no exit, so roll back before `Done`. |

Keep `UseKeyMove` and the code that reads the in-place keys registered while a step back is possible, that is, until the group is `Done` and swept.

## What a call answers during a move

While a group's keys move, no cache or hash cache call throws because of the move or of a store that cannot answer. A call answers as the library does on a store fault:

- **Reads.** A read that got no answer is a miss: null, false, an empty hash or no expiry. It counts `uipath.caching.router.unavailable`.
- **Read-through.** `GetOrAddAsync` runs the factory once and returns its value. After a read with no answer it writes nothing to Redis, because the store may hold a value the read could not see. The local tier may keep the value (see below). A fill the store is closed to is dropped and counts `uipath.caching.router.fill_dropped`. While both instances of an instance move can hold a key, a generated value is stored only when the key has not changed since the read (see below).
- **Writes.** A write that is closed, refused or of unknown outcome returns false. In an instance move, a write or delete that meets a stage change waits up to 10 seconds for the new state and then runs, also when its first step had landed, and returns false after that. A stage change without a fault closes the writes for less than a second when the servers answer within a millisecond, and for about 3 seconds at 15 ms. It waits in the same way for the fence a move puts up before it leaves `copied`; the writes of a group share those 10 seconds, so a fence that stays up does not hold each new write. `SetIfChangedAsync` reports `Failed` and `TryFillAsync` reports `Failed`. Check the result of a write whose value lives only in the cache.
- **Members with no checked form.** On a string cache, `RefreshAsync` returns false and `SetIfChangedAsync` reports `Failed` from Preparing until the group is removed. On a hash cache, a write or refresh that carries metadata returns false where the in-place format cannot hold it. Each counts `uipath.caching.keymove.member_refused`, tagged `cache`, `group` and `reason` (`refresh`, `set_if_changed`, `hash_metadata`).
- **After the router stops.** A read is a miss, `GetOrAddAsync` returns the factory's value and a write returns false.
- **Unexpected client errors.** An error of a store step that the library did not expect is answered the same way: a read is a miss and a write is settled as unknown. It counts `uipath.caching.router.client_fault` and is logged at most once per 30 seconds.

Still thrown: argument errors, the caller's own cancellation, whatever the caller's factory throws, `ClearAsync` during a move, `SetMetadataAsync`, and the members a source route refuses.

While a group's keys move, a value the store did not take is kept in the local tier of a cache with an origin, up to its `LocalCap`, so the next call on that node does not run the factory again. Outside a move nothing is kept. A peer's write, a gap in the events and a local write that commits evict it, as for any local copy. The value is kept only while the cache is subscribed to peer events: without them no peer write could evict it, so the factory runs on each call until the subscription is back. A cache with no origin keeps none.

During an instance move:

- A batch read (`ICache<T>.GetAsync` with several keys) sends one `MGET`, or one per slot on a cluster, in `Off` and in `Done`, where one instance answers alone. While both instances can hold a key, it runs one script on each instance for up to 100 keys, and reads by itself only a key whose copies do not match yet. In Preparing and Switching, and where a server refuses the command or runs no scripts, it reads each key by itself. The reads of a `GetOrAddAsync` with several keys work the same way.
- `TryAddAsync` returns false from Preparing to Copied. A caller that reads false as "another caller holds the claim" does not take the claim until the move is Done.
- A write of some fields to a hash needs the whole hash on the destination first. With an origin, such a write in Copying deletes the whole hash, and so does one in Copied while the source still holds it. The next read loads the hash from the origin. With no origin, the write in Copying moves the hash first, and returns false with nothing sent when it cannot. In Copied it returns false while the source still holds the hash.
- While both instances can hold a key (from Copying until Done, and on the way back until Off), the value `GetOrAddAsync` made is stored in one command that first checks that the key is still as the read found it. A write or a delete that came in between wins: the call returns the stored value, or the value it made when there is none, and the node keeps no local copy of the older value.
- A fill that is not stored counts `uipath.caching.keymove.fill_not_stored`. With reason `no_evidence` the read did not prove that both instances lack the key, for example while the source is down, and the local keep above is what stops the factory from running on every call.
- `GetOrAddAsync` for many keys runs its factory once for the keys that are missing, and stores each value on the same terms: only when its own key is still as the read found it.
- While the source instance is down, at most 64 origin loads run at once per node, across the caches of the group. A load over the cap waits for a slot for up to the router's source timeout (`UseSourceTimeout`; by default the source client's timeout with `UseSourceConnection`, at most 30 seconds, else 30 seconds), then runs and counts `uipath.caching.router.origin_over_cap`.

A cache with no origin takes no write in Switching and in `returning`: the write returns false at once. From `copying-back` on it takes writes again.

The conditional hash writes (`SetFieldsIfFieldEqualsAsync` and `RemoveIfFieldEqualsAsync`) answer `Unavailable` from Preparing until the move is done and swept, and in every reverse stage, and they change nothing, so the caller tries again later.

Alert on `uipath.caching.router.unavailable`, `uipath.caching.router.fill_dropped` and `uipath.caching.router.client_fault`: they are the only sign of a store that cannot answer, now that no call throws. A steady `uipath.caching.keymove.fill_not_stored` with reason `no_evidence` during an instance move means that factories run for keys the move cannot store.

## Values with a stale window

A group whose caches write entry frames with a stale window (`FailSafeDistributedEnabled` on a policy, see [Fail-safe from the Redis copy](resilience.md#fail-safe-from-the-redis-copy)) moves them by their logical life.

- **The moved life.** A key that holds a windowed frame moves with the key's TTL less the window, and no later than the frame's expiration. A key with no expiry keeps none, unless it holds a windowed frame: that frame counts as expired, whatever its frame expiration says. An expired frame is not promoted. The value is written plain to the standard key: neither the window nor the validators move, and the next write under the policy frames the key again. The router keeps no local copy of a value it read from a windowed frame.
- **`MaxSourceTtl`.** The canary check counts the key's TTL from the switch and compares it with `MaxSourceTtl`. A group under fail-safe from the Redis copy sets `KeyMoveCacheRegistration.MaxSourceTtl` to at least the longest lifetime plus the window.
- **No windowed frame behind the router.** The router's stack refuses `EntryMetadataEnabled` (see [the router](router.md)), so for every key it serves it is a node without the option. Its value reads, fills and promotions judge a frame correctly. `ContainsAsync`, the TTL commands, `RefreshAsync` and `TryAddAsync` do not, and the rollback steps in [Fail-safe from the Redis copy](resilience.md#rollback) list how. So three rules hold:
  1. Before. A group goes behind the router as a node loses the option: steps 1 and 2 of the rollback come first, for every policy that writes the group's keys. The count of `frame_windowed` in the group is zero before the router's build starts.
  2. During. No policy writes a windowed frame to those keys while a router node serves them. Step 2 of the rollout cannot end there, because the router's stack never advertises `frame1`. Where the transport shows a router node, format negotiation keeps frames back. A router node the transport does not show is yours to know, as any node with the option off is.
  3. If a rule was skipped. The moved life and the canary check keep a stale value from being served and a window from becoming fresh life in the target. The four commands stay wrong for as long as the left-over frames live. The node logs one warning when it reads a windowed frame with the option off.

## Telemetry and gate IDs

A key move reports on two meters: `UiPath.Caching.KeyMove` for the counters and gauges below, and `UiPath.Caching.Migration` (the router's meter) for `uipath.caching.keymove.member_refused`, `uipath.caching.keymove.keys_moved` and `uipath.caching.keymove.reverse_create_cross_slot`. The router's own counters are in [the router page](router.md#telemetry).

### Counters on the `UiPath.Caching.KeyMove` meter

- `uipath.caching.keymove.exception_operations`, tagged `group` and `operation`, counts the steps that an operator's exception let through: `abandon`, `force_reverse`, `drain_discard`, `stream_drain_discard`, `force_init` and `rebuild_state`.
- `uipath.caching.keymove.gate_overrides`, tagged `group` and `gate`, counts each node gate a completed forced reverse bypassed.
- `uipath.caching.keymove.canary_keys`, tagged `group`, counts keys that each inventory pass finds were written after all nodes stopped writing to the source side. This metric is forward-only.
- `uipath.caching.keymove.marker_orphans`, tagged `group`, counts markers that no generation owns.
- `uipath.caching.keymove.marker_cleanup_failures`, tagged `group`, counts cleanups of a writer's marker after a landed reverse move that failed. The move still counts as done, and the sweeper cleans the marker.
- `uipath.caching.keymove.witness_busy`, tagged `group`, `side` and `reason`, counts writes that found no room on that side for one more open write of the key, with reason `token_cap`. The write is refused, or ends unknown when only its second side has no room.
- `uipath.caching.keymove.contract_broken`, tagged `group` and `side`, counts writes whose proof found a witness or token lost. A stage change does not count. The writer refuses further writes to that group for that move. A server that cannot serve (`READONLY`, `OOM`, `BUSY`, `LOADING`) does not count.
- `uipath.caching.keymove.checked_busy`, tagged `group`, `side` and `reason`, counts checked writes held by `watch_contention` or `journal_pending`.
- `uipath.caching.keymove.fill_not_stored`, tagged `group` and `reason`, counts generated values an instance move did not store: `overtaken` (the key changed after the read), `stage_changed` (the move changed state after the read) or `no_evidence` (the read did not prove that both instances lack the key).
- `uipath.caching.keymove.replica_unconfirmed`, tagged `side`, counts durable writes whose wait for a replica ran out of retries or time, or ended because the connection changed. The write ended as unknown.
- `uipath.caching.keymove.replica_mode_unreadable`, tagged `side` and `error`, counts failed reads of the stored mode of a side. The node then goes by the last mode it read, or by its own check from when it started.

### Counters on the `UiPath.Caching.Migration` meter

- `uipath.caching.keymove.member_refused`, tagged `cache`, `group` and `reason`, counts a call the move has no checked form for: `refresh`, `set_if_changed` or `hash_metadata`. The call returned false or `Failed`.
- `uipath.caching.keymove.keys_moved`, tagged `cache` and `group`, counts the keys both movers moved. The percent done is its sum over `uipath.caching.keymove.keys_total`.
- `uipath.caching.keymove.reverse_create_cross_slot`, tagged `cache` and `group`, counts conditional creates left unsent during `returning` (see Rolling back).

### Progress gauges on the `UiPath.Caching.KeyMove` meter

Progress of each group comes from the state and counts the leader and the movers already hold. No cache call writes them, and only the leader reads Redis for them: once on its first step after it takes the lease, and again when the direction changes.

- `uipath.caching.keymove.stage`, a gauge of 1 tagged `group`, `stage` (as the status shows it, such as `copying` or `returning`), `direction` and `held` (`none`, `operator` or `automatic`). Only the group's leader reports it.
- `uipath.caching.keymove.stage_durable`, a gauge tagged `group`: 1 while the state is durable.
- `uipath.caching.keymove.stage_age`, a gauge in seconds tagged `group`, `stage` and `direction`: how long ago the group entered its stage, at the leader's last step. The entry time is the clock of the node that made the transition, so clock skew between nodes shifts the age.
- `uipath.caching.keymove.stage_duration`, a histogram in seconds tagged `group`, `stage` and `direction`: the time spent in a stage the leader saw the group leave, from the stored entry times. A transition across a change of leader is not recorded. Its count is the number of transitions.
- `uipath.caching.keymove.keys_total`, a gauge tagged `group` and `cache`: the keys the leader's last start dry run found to move. A new leader, or one that sees the direction change, reads the stored report of that direction once.
- `uipath.caching.keymove.keys_left`, a gauge tagged `group` and `cache`: the keys the last full pass of the movers on this node found and did not move. It is an estimate, since writes during the move add keys. A drained group reads 0. A node drops its value once it sees another node hold the unit or start its next pass, so the sum across nodes counts each unit once, except while a node that ended a pass waits for its next attempt, at most one pass interval (`MoverPassInterval`).
- `uipath.caching.keymove.leftover_keys` and `uipath.caching.keymove.leftover_cap`, gauges tagged `group` and `kind` (`in_place`, `unclaimed` or `foreign`): the leftover keys of that kind the gate's last source inventory found, and the cap that applies. Only the group's leader reports them.

The stage and age gauges stop for a group that is done and swept. A failed read of the state keeps them as they were.

### Gate ids

The stage flag expresses intent. The leader waits for the next step's gates, reports failures in `BlockingGates` and raises an alert. The start gates described in [Start evidence](#start-evidence) and in [How a move notices a failover](#how-a-move-notices-a-failover) are not repeated here. Match the ids shown in `BlockingGates` to this table, to Start evidence and to the controls table.

| Id | What it waits for and what the operator does |
| --- | --- |
| `start.km_support`, `start.foreign_node` | Every fresh node supports key move and belongs to the same scope. Deploy a build with key move to the node, or wait until the foreign node leaves. |
| `start.release_floor`, `start.snapshot_freshness` | Every fresh node advertises the release floor (`km_floor`) and has a fresh state snapshot. Deploy a qualifying build. |
| `start.dry_run`, `start.unsettled_keys` | The leader's dry run is recent, belongs to the current Off identity and accounts for the keys. Wait for it, or fix the keys it names. |
| `start.group_listed`, `start.cache_set` | All nodes list the group and the registered cache sets agree. Register the same caches on every node. |
| `start.standard_empty` | The masters find no owned standard keys. The detail names what was found. |
| `start.binding` | Fresh nodes advertise support for marker binding. Deploy a qualifying build. |
| `start.instance_claim` | Every fresh node advertises support for the instance move claim. The detail lists the nodes that do not. Deploy a qualifying build to them. |
| `start.sourceless_cache` | A cache of the group is registered with `WithoutSource`. Register its source again, and leave `WithoutSource` off until the group is Done and swept. |
| `start.receiving_sets` | A set cache holds a set on the new side. Empty it before the start. |
| `instance.other_groups:<group>` | A group before this one in `InstanceMoveOptions.Groups` is not `Done` and swept, or another group of the instance move runs. `<group>:not_started`: raise its flag, or see why it waits. `<group>:no_state_record`: send its first enable, or [recover its lost state](#a-lost-state-record). `<group>` alone: wait. |
| `instance.capabilities:<src or dst>: node_without_scripts:<nodes>` | The named nodes run the source or the destination of an instance move without scripts, as the server refused them when the node started, and the leader has scripts there. Such a node refuses writes that need a script. Let the server's ACL allow the scripts for these nodes, then restart them. A node of an earlier build does not say it. |
| `start.hash_too_large` | An instance move source holds a hash with more fields than the largest `MaxHashFields` of the group's hash caches. Raise `MaxHashFields` or shrink the hash. |
| `guarded_activation_unavailable` | Reported with `start.claim_available`: the claim cannot be activated with a guarded write. |
| `claim_primary_split` | Reported with `start.claim_available` and at commit: the claim does not live on the primary that holds the state, so it cannot be bound to the publication. |
| `close.acks`, `close.soak`, `close.canary` | Every fresh node acknowledges the identity, the soak has elapsed and no canary activity occurred during it. Wait, or stop the writer of the canary keys. |
| `close.node_readiness`, `close.views` | The node list is complete, every fresh node supports the move, meets the release floor, has cut over for the group and is out of bypass, and all views confirm the close stage. |
| `close.inventory` | Residue is known for every managed cache and current counts fit within the stored counts. Residue in a cache without an origin requires refill support. |
| `close.in_place_readers` | Every fresh node advertises readers for the group (`km_readers=<group>`) and includes every managed cache in its `ca=` list. Keep the group's readers registered. |
| `close.cache_set` | In an instance move, no fresh node registers a cache in the group that was not in it at the start. The move did not copy that cache. Register it in the group it had at the start, or add it after the move. |
| `close.sets_drained`, `way_back.sets_drained` | The old side (at Close) or the new side (on the way back to Off) of every set cache holds no set. Approve `drain_discard`, or let the sets be consumed. |
| `close.streams_drained`, `way_back.streams_drained` | Every consumer group of the drained streams that was not abandoned has read the entries it must and has none of them pending, and the streams are deleted. At the close these are the entries up to the newest one when the leader first looked with every node at `Copied`, so a steady write load does not hold it. On the way back these are all entries. An entry that was trimmed before a group read it does not hold the check. Keep the live nodes running and wait, so that they finish reading. For a group with no live consumer that stays, use `ApproveStreamGroupAbandonAsync`. For a stream that holds entries and has no group left, or only abandoned ones, use `ApproveStreamDiscardAsync`, because waiting does not end that case. |
| `sets.new_side_before_done` | A node keys a set cache on the new side before the group is done. Switch the set cache to the new keys only after Close. |
| `drain.confirming_pass`, `drain.skipped_accounted`, `drain.promotions_idle`, `drain.canary_zero` | The confirming pass finds nothing movable, all skips are accounted for, no promotions remain in flight and the forward canary is zero. The first two ids are reported together because the mover supplies one verdict for both. |
| `transition.barrier` | A transition waits for replication confirmation or for the leader to resolve an uncertain commit. A stalled replication barrier reports it. `gate_evidence_too_old` puts a transition of an instance move off because what the gate read would run out before the new state is durable: the next steps read it again, and writes stay open meanwhile. |
| `reverse.retire` | A complete retirement pass must find no markers of the retiring generation before the reverse copy can proceed. |
| `dst_preflight`, `dst_state_missing`, `dst_unreachable`, `dst_preflight_timeout`, `dst_not_master` | Before updating the source control record, the destination state and masters must answer within the timeout. Restore the destination, then wait. |
| `src_unreachable`, `src_probe_unsupported` | The source instance does not answer the control probe, or refuses it (an ACL or an unknown command). Restore access. A refused probe gives no evidence however often it is retried. |
| `baseline_unavailable`, `pend_wait_unavailable`, `mirror_open_unavailable` | The controller could not establish or confirm the generation baselines, the destination mirror pend or the destination mirror open. Wait for the next pass. |
| `src_admission_pending`, `mirror_repair_pending` | Source admission needs fresh mirror evidence that the move ended. Destination admission or commit needs a mirror confirmed in the current destination generation. |

Normal stage changes follow the flag and pass through the gates without approval. Use `force_reverse` to bypass the key move support, cutover, node list or snapshot checks when starting a reversal. Use `abandon` to start a closed group cold when every managed cache accepts a refill. An active hold blocks a forward drain.

`UseKeyMove(..., moves => moves.OnAlert(...))` receives every alert, with the codes above. Match the IDs shown in `BlockingGates` to the checks in the stage and controls tables. A stalled replication barrier reports `transition.barrier`.

Two alerts tell an application that runs a move by itself to stop and look:

- `move_contract_broken` means a write of an instance move lost the token or the witness that proves it. The detail starts with `contract_broken:` and the side, `Src` or `Dst`. The move does not hold the group for it: the node of the write refuses further writes of the group for that move, and each node raises the alert once per group and state id. The counter `uipath.caching.keymove.contract_broken` counts each of those writes. The handler does not run on the path of the write, so a slow handler does not delay it.
- `canary_keys_found` means the close check of an instance move found keys that were written to the source after the copy. The detail is the side and the count, such as `src: up to 3 keys were written after the copy`. A scan can return a key twice, so the count is an upper bound. It is raised at most once a minute while keys are found, and only while the leader checks the gates of Close. The move is not held, but Close waits with `close.canary`.

Instance recovery also emits these alerts.

- `witness_exit_recovery_unproven` means the available evidence cannot establish adoption of the terminal state.
- `witness_repair_quarantined` means both controls were fenced after losing a repair state. The group stays unpublished.
- `witness_quarantine_released` means the new checkpoint was verified and the recovered state is durable.
