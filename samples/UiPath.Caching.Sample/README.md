# UiPath.Caching.Sample Aspire sample

Run the sample through the Aspire AppHost from the repository root. The
AppHost starts this project (`samples/UiPath.Caching.Sample`) with the
`Machine1` and `Machine2` launch profiles by default, and it starts the Redis
resources required by the sample.

Prerequisites:

- .NET SDK from `global.json`
- Docker Desktop or another Docker engine reachable by Aspire

## Default run

```powershell
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
```

Default resources:

- `sample-aspnetcore-machine1`: `http://localhost:5017`, `https://localhost:7020`
- `sample-aspnetcore-machine2`: `http://localhost:5018`, `https://localhost:7021`
- Redis: `localhost:6379`
- Redis Insight: `http://localhost:8001`

Open the Aspire dashboard URL printed by the AppHost. Swagger is available from
each sample instance at `/swagger`.

## Redis commands in Aspire

Redis calls are exported to the Aspire dashboard as trace spans. The sample
enables verbose Redis database statements and adds a `redis.command` span tag,
so command names are visible in the Trace view.

To generate Redis traffic:

1. Start the AppHost.
2. Open Swagger for either sample instance, for example
   `http://localhost:5017/swagger`.
3. Call cache endpoints such as `POST /Cache/Set`, `GET /Cache/Get`,
   `POST /HashCache/Set`, or `GET /HashCache/Get`.
4. Open the Aspire dashboard, go to **Traces**, select the sample request, and
   inspect the Redis child spans. The span display name starts with `Redis`,
   and the details include `redis.command` and `db.statement` attributes.

## Flags

The defaults live under `SampleAspNetCore` in this project's
`appsettings.json` and in
`samples/UiPath.Caching.Sample.AppHost/appsettings.json`.

| Setting | Default | Behavior |
| --- | --- | --- |
| `UseRedisInsight` | `true` | Starts Redis Insight with the Redis resources. |
| `UseSingleMachine` | `false` | Starts only `Machine1` when `true`. |
| `UseShardedRedis` | `false` | Starts the sharded Redis topology when `true`. |
| `UseShardedPubSub` | `false` | Enables Redis sharded Pub/Sub for explicit Redis 7 testing. |
| `SingleRedisConnectionStringExtraParams` | `connectRetry=2,keepAlive=30,syncTimeout=2500,connectTimeout=2500` | Options appended to the connection string of the single Redis instance. |
| `ShardedRedisConnectionStringExtraParams` | `allowAdmin=true,abortConnect=false,connectRetry=2,keepAlive=30,name=test,syncTimeout=2500,connectTimeout=2500` | Options appended to the connection string of the sharded Redis topology. |
| `MoveSample:Step` | unset | Runs the move of one cache to a new Redis server, in the step named `Format` or `Instance` (see below). |

Use environment variables to override flags for one run:

```powershell
$env:SampleAspNetCore__UseSingleMachine = 'true'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
Remove-Item Env:SampleAspNetCore__UseSingleMachine
```

Run without Redis Insight:

```powershell
$env:SampleAspNetCore__UseRedisInsight = 'false'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
Remove-Item Env:SampleAspNetCore__UseRedisInsight
```

## Sharded Redis

Shard mode starts two Redis masters, four replicas and a cluster creation
container.

```powershell
$env:SampleAspNetCore__UseShardedRedis = 'true'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
Remove-Item Env:SampleAspNetCore__UseShardedRedis
```

Shard mode sets `Caching:ShardKeyEnabled=true` for both sample instances and
exposes Redis node ports `6379` through `6384`. That setting is
[deprecated](../../docs/reference/settings.md) and shard mode sets it only to
exercise the layout it produces. With Redis Insight enabled, the
AppHost exposes Redis Insight on `http://localhost:8001` and
`http://localhost:8002`.

Enable sharded Pub/Sub only when explicitly testing it:

```powershell
$env:SampleAspNetCore__UseShardedRedis = 'true'
$env:SampleAspNetCore__UseShardedPubSub = 'true'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
Remove-Item Env:SampleAspNetCore__UseShardedRedis
Remove-Item Env:SampleAspNetCore__UseShardedPubSub
```

## Moving a cache to a new server

The move sample takes one cache, `items`, from an older client's keys on an old
Redis server to the library's keys on a new server, while both machines keep
serving it. It runs in two steps, each a run of the AppHost with
`SampleAspNetCore:MoveSample:Step` set. The AppHost then starts two Redis
servers, `move-old` and `move-new`, which keep their data between the steps.

- `Format`: the machines write through the old server. The older client
  (`LegacyItemCache`) serves the cache until the flags hand it to the library.
  A key move then turns the older client's keys into standard keys in place.
- `Instance`: the machines write through the new server. An instance move copies
  the standard keys over from the old server.

Two settings matter outside the sample:

- On the old server the app's own connector puts the hash-tagged prefix
  `{sample}:` before every key. The instance move reads its source only through
  such a connector, so the app needs it before the first step.
- Both connections use `allowAdmin=true`. Without it the move cannot read
  `INFO` and pauses with no alert.

The `MoveSample` values in `appsettings.json` are short waits for this
walk-through. Do not copy them: set `ClockRegressionBound` from your servers,
size `MemoryCapacityBytes` to the new server and keep the library's default
windows.

Each machine serves the move at `/move-sample`. `PUT /move-sample/flags/{flag}/{value}`
sets a flag both machines read from the secondary Redis, outside both moved
servers:

| Flag | Values | Meaning |
| --- | --- | --- |
| `bypass` | `true`, `false` | Until it reads `false`, every call goes to the older client. Ignored once the group is cut over. |
| `library` | `true`, `false` | `true` routes the group to the library. `false` is the way back to the older client until the group is cut over. |
| `cutover` | `true`, `false` | `true` cuts the group over, which a key move needs. It can be turned off only until the switch is recorded. |
| `stage` | `off`, `copying`, `copied`, `done` | The stage the move should reach. `off` from Copying or Copied moves the keys back once it has held for 60 seconds. |

The cache has an origin, kept on the secondary Redis like an app's database: the
seed writes it, and a read that misses loads from it (`originLoads` in status).
`items/check` reads the cache alone, so a key the move lost shows as missing.
A cache with no origin has no way back from Copying in the format step and needs
replica-acked writes in an instance move; see [the stages](../../docs/how-to/key-move.md#stages).

The Instance step has no older client, so it keeps `bypass` false and `library`
and `cutover` true from step 1.

`GET /move-sample/status` shows the flags, the stage, its direction, whether it
is durable, what blocks it, the move claim and the last alerts.

Step 1, the format move (machine 1 on port 5017, machine 2 on port 5018):

```powershell
$env:SampleAspNetCore__MoveSample__Step = 'Format'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
```

```bash
curl -X POST 'localhost:5017/move-sample/items/seed?count=100&version=1'   # no flags yet: the older client writes
curl -X PUT localhost:5017/move-sample/flags/bypass/false
curl -X PUT localhost:5017/move-sample/flags/library/true      # within 30 s the library reads the older client's keys
curl -X PUT localhost:5017/move-sample/flags/library/false     # the way back: the older client serves again
curl -X PUT localhost:5017/move-sample/flags/library/true
curl -X PUT localhost:5017/move-sample/flags/cutover/true
curl -X POST localhost:5017/move-sample/start                  # creates the move state
curl -X PUT localhost:5017/move-sample/flags/stage/copying
curl -X PUT localhost:5017/move-sample/flags/stage/off         # the way back: after 60 s the keys move back and the stage returns to Off
curl -X PUT localhost:5017/move-sample/flags/stage/copying     # once status shows Off; then copied and done (final, see below), each once status is durable
curl 'localhost:5018/move-sample/items/check?count=100&version=1'   # 100 kept, from the other machine, at every stage
```

Done is final: the move removes the older client's keys, and a lower stage flag
only raises an alert. Stop the AppHost once status shows Done and the claim reads `closed`. Step 2,
the instance move:

```powershell
$env:SampleAspNetCore__MoveSample__Step = 'Instance'
dotnet run --project samples/UiPath.Caching.Sample.AppHost/UiPath.Caching.Sample.AppHost.csproj --launch-profile http
```

```bash
curl -X POST localhost:5017/move-sample/start                  # only the leading machine runs it: on LeaseBusy, send it to 5018
curl -X PUT localhost:5017/move-sample/flags/stage/copying
curl 'localhost:5018/move-sample/items/check?count=100&version=1'   # step 1's values arrived
curl -X PUT localhost:5017/move-sample/flags/stage/copied
curl -X PUT localhost:5017/move-sample/flags/stage/off         # the way back: after 60 s the keys return to the old server
curl -X PUT localhost:5017/move-sample/flags/stage/copying     # once status shows Off; then copied and done
curl -X POST 'localhost:5017/move-sample/items/seed?count=100&version=2'
curl 'localhost:5018/move-sample/items/check?count=100&version=2'
```

The instance move counts every key on the old server outside the moved caches and its own records
as foreign and waits; see [the foreign source key listing](../../docs/how-to/key-move.md#review-an-instance-moves-foreign-source-key-listing)
for an old server that holds other data. After Done the old server no longer holds the cache, so going back is a new
move with the two servers swapped.
