using System.Globalization;
using System.Text;
using System.Text.Unicode;
using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Migration.KeyMove;

/// <summary>Reads physical keys from every primary and preserves foreign source keys as raw bytes for the listing.</summary>
internal sealed class InstanceInventoryReader(
    MasterScanner scanner,
    InstanceSide side,
    IDatabase raw,
    InstanceKeyRegistration registration,
    TimeProvider time,
    Func<IEnumerable<IServer>>? dependencyServers = null,
    string? destinationClaimKey = null,
    IReadOnlySet<string>? receivingStreamKeys = null,
    int hashCap = 0,
    int pageSize = InstanceInventoryReader.DefaultPageSize,
    IReadOnlyList<string>? allowedKeys = null,
    KeyPrefixSet? allowedPrefixes = null,
    MoveMarks? marks = null)
{
    /// <summary>The COUNT of one inventory SCAN call; the pace is charged once per page.</summary>
    internal const int DefaultPageSize = 2_048;

    // What PTTL answers for a key with no expiry and for a key that is gone.
    private const long Persistent = -1;
    private const long Vanished = -2;
    private const string MovedPrefix = "MOVED ";
    private const string AskPrefix = "ASK ";

    // The dependency inventory reads every key of every database: it is the source's whole-instance check, not a start gate.
    private static readonly IReadOnlyList<InstanceSide.InventoryScope> WholeInstance = [new("*", [])];

    private readonly int _pageSize = pageSize > 0 ? pageSize : throw new ArgumentOutOfRangeException(nameof(pageSize), pageSize, "The page size must be at least 1.");
    private readonly InstanceInventoryCache _cache = new(time);

    public TimeProvider TimeProvider { get; } = time;

    /// <summary>The gate's last inventory scan, finished or not, for tests.</summary>
    internal Task GateInventoryFlight => _cache.Running;

    internal ScanSpan? GateInventorySpan => _cache.Span;

    /// <summary>Makes a fenced gate read accept only a scan begun after now.</summary>
    public void RenewGateFence() => _cache.Renew();

    public InstanceInventoryReader ForDestinationGate(string claimKey, IReadOnlyCollection<string> requiredStreams) =>
        new(scanner, side, raw, registration, TimeProvider, dependencyServers, claimKey, requiredStreams.ToHashSet(StringComparer.Ordinal), hashCap, allowedKeys: allowedKeys, allowedPrefixes: allowedPrefixes, marks: marks);

    public Task<InstanceInventory> ReadAsync(long foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken) =>
        scanner.RunOnPrimariesAsync(primaries => ReadDatabaseAsync(primaries, foreignSourceKeyListingMaxBytes, cancellationToken), cancellationToken);

    public async Task<(InstanceInventory Inventory, bool Reused)> ReadForGateAsync(
        IGenerationSource generations, RecordSide role, long? foreignSourceKeyListingMaxBytes, GateInventoryRead request, CancellationToken cancellationToken)
    {
        var generation = await ReadGenerationAsync(generations, role, cancellationToken).ConfigureAwait(false);
        var (inventory, reused) = await scanner.RunWithLayoutAsync(
            (primaries, layout) => _cache.ReadAsync(generation, layout, foreignSourceKeyListingMaxBytes, request, token => ReadCurrentAsync(primaries, layout, token), cancellationToken),
            cancellationToken).ConfigureAwait(false);

        await CheckGenerationAsync(cancellationToken).ConfigureAwait(false);
        return (inventory with { Generation = generation }, reused);

        async Task<InstanceInventory> ReadCurrentAsync(IReadOnlyList<IServer> primaries, ClusterLayout layout, CancellationToken scanToken)
        {
            long? listingBudget = role == RecordSide.Src ? foreignSourceKeyListingMaxBytes : null;
            var scanned = await ReadDatabaseAsync(primaries, listingBudget, scanToken, request.Allowed is { } stored ? (stored, role) : null, request.DistinctMovable, new(request.InPlaceAsBefore, request.UnclaimedAsBefore, request.ForeignAsBefore), request.NameSamples).ConfigureAwait(false);
            // Publish a cache entry only after the actual scan has a closing layout and generation.
            await scanner.VerifyInstanceLayoutAsync(layout, scanToken).ConfigureAwait(false);
            await CheckGenerationAsync(scanToken).ConfigureAwait(false);
            return scanned with { ScannedAt = TimeProvider.GetUtcNow() };
        }

        async Task CheckGenerationAsync(CancellationToken token)
        {
            if (await ReadGenerationAsync(generations, role, token).ConfigureAwait(false) != generation)
            {
                throw new InstanceEvidenceException("inventory_generation_changed");
            }
        }
    }

    public Task<InstanceDependencyInventory> ReadDependenciesAsync(long foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken) =>
        scanner.RunWithLayoutAsync((primaries, layout) => ReadServerAsync(primaries, layout, foreignSourceKeyListingMaxBytes, cancellationToken), cancellationToken, checkReplicaNodeList: true);

    /// <summary>The inventory of the database with the distinct owned data keys counted, as a gate with a percent cap reads it; for tests.</summary>
    internal Task<InstanceInventory> ReadDistinctAsync(long foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken) =>
        scanner.RunOnPrimariesAsync(primaries => ReadDatabaseAsync(primaries, foreignSourceKeyListingMaxBytes, cancellationToken, distinctMovable: true), cancellationToken);

    /// <summary>The inventory of the database as a start without a cap reads it: a leftover is a foreign or an invalid key, charged to the foreign listing budget; for tests.</summary>
    internal Task<InstanceInventory> ReadAsBeforeAsync(long foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken) =>
        scanner.RunOnPrimariesAsync(primaries => ReadDatabaseAsync(primaries, foreignSourceKeyListingMaxBytes, cancellationToken, asBefore: new(true, true)), cancellationToken);

    /// <summary>The inventory of the database as a start reads it when only one kind of leftover has a cap; for tests.</summary>
    internal Task<InstanceInventory> ReadAsBeforeAsync(long foreignSourceKeyListingMaxBytes, bool inPlace, bool unclaimed, CancellationToken cancellationToken) =>
        scanner.RunOnPrimariesAsync(primaries => ReadDatabaseAsync(primaries, foreignSourceKeyListingMaxBytes, cancellationToken, asBefore: new(inPlace, unclaimed)), cancellationToken);

    /// <summary>The inventory of the database with the keys of a started move left out: the set its start stored for <paramref name="role"/>, not this reader's settings; for tests.</summary>
    internal Task<InstanceInventory> ReadStoredAsync(long foreignSourceKeyListingMaxBytes, InstanceAllowedKeys stored, RecordSide role, CancellationToken cancellationToken) =>
        scanner.RunOnPrimariesAsync(primaries => ReadDatabaseAsync(primaries, foreignSourceKeyListingMaxBytes, cancellationToken, (stored, role)), cancellationToken);

    // With no cap to tolerate them, a leftover is the foreign or invalid key it was before the class existed, charged to the foreign listing budget as such.
    // An unclaimed leftover was an invalid key no cache claims, which the operator's allowed keys could leave out.
    private static InventoryEntry AsBefore(InventoryEntry entry, KindsAsBefore asBefore)
    {
        if (entry.Class == InstanceKeyClass.InPlaceLeftover && asBefore.InPlace)
        {
            var before = entry.WasInvalid ? InstanceKeyClass.Invalid : InstanceKeyClass.ForeignSource;
            return entry with { Class = before, NoTtl = false };
        }

        if (entry.Class == InstanceKeyClass.ForeignLeftover && asBefore.Foreign)
        {
            return entry with { Class = InstanceKeyClass.ForeignSource, NoTtl = false };
        }

        return entry.Class == InstanceKeyClass.UnclaimedLeftover && asBefore.Unclaimed ? entry with { Class = InstanceKeyClass.Invalid, Unclaimed = true, NoTtl = false } : entry;
    }

    private static async Task<ServerGeneration> ReadGenerationAsync(IGenerationSource source, RecordSide role, CancellationToken cancellationToken) =>
        await source.ReadAsync(role, cancellationToken).ConfigureAwait(false) ?? throw new InstanceEvidenceException("inventory_generation_unavailable");

    private static (string Cursor, RedisKey[] Keys) ParsePage(RedisResult[] page)
    {
        if (page is not [var cursor, var keys] || !ulong.TryParse((string?)cursor, NumberStyles.None, CultureInfo.InvariantCulture, out _)
            || (RedisKey[]?)keys is not { } parsed)
        {
            throw new FormatException("Redis returned an invalid SCAN page.");
        }

        return (cursor.ToString(), parsed);
    }

    // Only a key the classification found foreign, or invalid with no claim on its name, may be left out: one a cache, a set, a stream or a move record claims never is.
    // A cluster redirect says the key lives on another primary, whatever the client reports of its kind.
    private static bool IsRedirect(RedisServerException ex) =>
        ex.Kind is RedisErrorKind.Moved or RedisErrorKind.Ask || ex.Message.StartsWith(MovedPrefix, StringComparison.Ordinal) || ex.Message.StartsWith(AskPrefix, StringComparison.Ordinal);

    // An unclaimed leftover is such a key as well, so a name the operator allowed is left out whatever the cap, and is no leftover of the cap's.
    private static bool IsExemptClass(InventoryEntry entry) =>
        entry.Class is InstanceKeyClass.ForeignSource or InstanceKeyClass.UnclaimedLeftover or InstanceKeyClass.ForeignLeftover || entry is { Class: InstanceKeyClass.Invalid, Unclaimed: true };

    private static RedisType? ParseType(string? name) => name switch
    {
        "none" => null,
        "string" => RedisType.String,
        "list" => RedisType.List,
        "set" => RedisType.Set,
        "zset" => RedisType.SortedSet,
        "hash" => RedisType.Hash,
        "stream" => RedisType.Stream,
        "vectorset" => RedisType.VectorSet,
        "array" => RedisType.Array,
        "bitmap" => RedisType.Bitmap,
        _ => RedisType.Unknown,
    };

    private static async Task<RedisType?> ReadTypeAsync(IServer primary, int database, RedisKey key)
    {
        try
        {
            return ParseType((string?)await primary.ExecuteAsync(database, "TYPE", new object[] { key }, CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false));
        }
        catch (RedisServerException ex) when (IsRedirect(ex))
        {
            // A redirect means the key is not on the scanned primary, where a missing key would read as none and be dropped.
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
    }

    private static async Task<bool> ReadEvidenceAsync(IServer primary, int database, InventoryEntry entry)
    {
        var isLock = entry.Type == RedisType.String;
        try
        {
            var value = (string?)await primary.ExecuteAsync(database, isLock ? "GET" : "HGET", isLock ? [entry.Key] : [entry.Key, RedisStreamHealthMaintainer.OwnerField], CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false);
            if (!isLock)
            {
                return value == RedisStreamHealthMaintainer.OwnerValue;
            }

            // The maintainer always takes its lock with an expiry, so a lease with no expiry (-1 persistent) or a missing key (-2) is a string it did not write and could never take; 0 is a lease on its last millisecond.
            if (!RedisStreamHealthMaintainer.IsLeaseValue(value) || (long)await primary.ExecuteAsync(database, "PTTL", new object[] { entry.Key }, CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false) < 0)
            {
                return false;
            }

            // A lease carries a unique token: the value read again must be the one the expiry was read for, or the expiry may belong to another writer's key.
            return (string?)await primary.ExecuteAsync(database, "GET", [entry.Key], CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false) == value;
        }
        catch (RedisServerException ex) when (IsRedirect(ex))
        {
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
        catch (RedisServerException ex) when (ex.Message.StartsWith("WRONGTYPE", StringComparison.Ordinal))
        {
            return false;
        }
    }
    private static async Task<long> ReadFieldsAsync(IServer primary, int database, RedisKey key)
    {
        try
        {
            return (long)await primary.ExecuteAsync(database, "HLEN", new object[] { key }, CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsRedirect(ex))
        {
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
        catch (RedisServerException ex) when (ex.Message.StartsWith("WRONGTYPE", StringComparison.Ordinal))
        {
            return 0;
        }
    }

    // The PTTL commands of a page's leftovers are pipelined as well, and only theirs: an owned key is never read for its expiry. A leftover with no expiry (-1) is marked, one that vanished since its TYPE (-2) is skipped.
    // A hash that holds field expiries and no key expiry has none, as PTTL says.
    private static async Task<List<InventoryEntry>> ReadLifetimesAsync(IServer primary, int database, List<InventoryEntry> entries, CancellationToken cancellationToken)
    {
        var leftovers = entries.Where(entry => entry.Class is InstanceKeyClass.InPlaceLeftover or InstanceKeyClass.UnclaimedLeftover or InstanceKeyClass.ForeignLeftover).ToArray();
        if (leftovers.Length == 0)
        {
            return entries;
        }

        var lifetimes = await Task.WhenAll(leftovers.Select(entry => ReadLifetimeAsync(primary, database, entry.Key))).WaitAsync(cancellationToken).ConfigureAwait(false);
        var byKey = new Dictionary<RedisKey, long>();
        foreach (var (entry, lifetime) in leftovers.Zip(lifetimes))
        {
            // A key the page lists twice is one key; a read that found it without an expiry decides, and one that found it gone does not.
            byKey[entry.Key] = byKey.TryGetValue(entry.Key, out var earlier) ? MergedLifetime(earlier, lifetime) : lifetime;
        }

        return [.. entries.Where(entry => byKey.GetValueOrDefault(entry.Key) != Vanished).Select(entry => byKey.GetValueOrDefault(entry.Key) == Persistent ? entry with { NoTtl = true } : entry)];
    }

    private static long MergedLifetime(long earlier, long later) =>
        earlier == Persistent || later == Persistent ? Persistent : Math.Max(earlier, later);

    private static async Task<long> ReadLifetimeAsync(IServer primary, int database, RedisKey key)
    {
        try
        {
            return (long)await primary.ExecuteAsync(database, "PTTL", new object[] { key }, CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsRedirect(ex))
        {
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
    }

    // One primary at a time, so a failure or a cancellation leaves no other INFO read in flight.
    private async Task<ServerGeneration[]> ReadPrimaryGenerationsAsync(IReadOnlyList<IServer> primaries, CancellationToken cancellationToken)
    {
        var recordSide = side.IsDestination ? RecordSide.Dst : RecordSide.Src;
        var generations = new ServerGeneration[primaries.Count];
        for (var i = 0; i < generations.Length; i++)
        {
            try
            {
                var generation = marks is null
                    ? RedisGenerationInfo.ParsePrimary(await RedisGenerationInfo.ReadAsync(primaries[i], cancellationToken).ConfigureAwait(false))
                    : await marks.ReadPrimaryAsync(recordSide, primaries[i], cancellationToken).ConfigureAwait(false);
                generations[i] = generation ?? throw new InstanceEvidenceException("dependency_inventory_generation_unavailable");
            }
            catch (Exception ex) when (ex is RedisCommandException or RedisServerException or TimeoutException)
            {
                throw new InstanceEvidenceException("dependency_inventory_generation_unavailable");
            }
        }

        return generations;
    }

    private async Task<HashSet<int>> DatabasesAsync(IServer primary, CancellationToken cancellationToken)
    {
        var text = await scanner.ReadPrimaryInfoAsync(primary, "keyspace", cancellationToken).ConfigureAwait(false);
        return [.. InstanceKeyspace.Parse(text).Keys];
    }

    private async Task<InstanceInventory> ReadDatabaseAsync(IReadOnlyList<IServer> primaries, long? foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken, (InstanceAllowedKeys Keys, RecordSide Role)? stored = null, bool distinctMovable = false, KindsAsBefore asBefore = default, bool nameSamples = false)
    {
        var listing = foreignSourceKeyListingMaxBytes is { } limit ? new InstanceForeignSourceKeyListing(limit) : null;
        // The leftover listings are always kept: the close gate counts them as well, and their counts must not repeat keys a SCAN returns twice. Each has a budget of its own and never fails the read: the foreign listing budget is for foreign keys only.
        var leftovers = new InstanceLeftoverListing(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, nameSamples);
        var unclaimed = new InstanceLeftoverListing(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, nameSamples);
        var foreign = new InstanceLeftoverListing(InstanceForeignSourceKeyListing.DefaultForeignSourceKeyListingMaxBytes, nameSamples);
        var inventory = new InventoryTotals(raw.Database, listing, leftovers, unclaimed, foreign, distinctMovable);
        foreach (var primary in primaries)
        {
            await foreach (var entry in ReadKeysAsync(primary, raw.Database, side.InventoryScopes, cancellationToken, asBefore, leaveOutAllowed: true, stored).ConfigureAwait(false))
            {
                Tally(inventory, entry);
            }
        }

        var foreignSourceKeys = listing?.Keys.Select(entry => entry.PhysicalKey).Order(StringComparer.Ordinal) ?? Enumerable.Empty<string>();
        return new InstanceInventory(inventory.Movable, inventory.Invalid, [.. foreignSourceKeys], [.. inventory.Groups.Order(StringComparer.Ordinal)])
        {
            Sets = inventory.Sets,
            Streams = inventory.Streams,
            HashKeys = inventory.HashKeys,
            HashTooLarge = inventory.HashTooLarge,
            ReceivingStreams = inventory.ReceivingStreams,
            ForeignSourceKeysCollected = listing is not null,
            InPlaceLeftovers = leftovers.ToLeftovers(),
            UnclaimedLeftovers = unclaimed.ToLeftovers(),
            ForeignLeftovers = foreign.ToLeftovers(),
            DistinctMovable = inventory.DistinctMovable,
            TransferRecords = inventory.TransferRecords,
            DurabilityProbes = inventory.DurabilityProbes,
            Residue = inventory.Residue,
            Classes = inventory.Counts,
            SlotControlsByGroup = inventory.SlotControlsByGroup,
            AdmissionControlsByGroup = inventory.AdmissionControlsByGroup,
            StreamsByGroup = inventory.StreamsByGroup,
            SetsByGroup = inventory.SetsByGroup,
            InvalidSetsByGroup = inventory.InvalidSetsByGroup,
            CheckpointsByGroup = inventory.CheckpointsByGroup,
            RedisTypes = inventory.Types,
        };
    }

    // The keys the operator allowed were left out when the page was read, before any expiry was asked of them. Any other key is counted, and a receiving stream of the move is counted apart.
    private void Tally(InventoryTotals inventory, InventoryEntry entry)
    {
        inventory.Add(entry);
        if (entry.Class == InstanceKeyClass.Stream && side.TryGetLogicalKey(entry.Key, out var logical) && receivingStreamKeys?.Contains(logical) == true)
        {
            inventory.ReceivingStreams++;
        }
    }

    private bool IsDestinationClaimControl(string key, RedisType type) =>
        InstanceKeyRegistration.IsMark(side.LibraryPrefix, key, type) ||
        (key == destinationClaimKey && type == RedisType.Hash) ||
        (destinationClaimKey is not null && type == RedisType.String &&
            (key == destinationClaimKey + ":gen:src" || key == destinationClaimKey + ":gen:dst" ||
                key == destinationClaimKey + ":replicas:src" || key == destinationClaimKey + ":replicas:dst"));

    private async Task<InstanceDependencyInventory> ReadServerAsync(IReadOnlyList<IServer> primaries, ClusterLayout layout, long foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken)
    {
        if (dependencyServers is not null)
        {
            return await InspectServerAsync(primaries, layout, dependencyServers(), foreignSourceKeyListingMaxBytes, null, null, cancellationToken).ConfigureAwait(false);
        }

        var options = ConfigurationOptions.Parse(raw.Multiplexer.Configuration);
        options.AllowAdmin = true;
        options.ClientName = $"instance-inventory-{Guid.NewGuid():N}";
        options.CommandMap = CommandMap.Create(["SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE"], available: false);
        foreach (var endpoint in (layout.ReplicaEndpoints ?? []).Where(endpoint => !options.EndPoints.Contains(endpoint)))
        {
            options.EndPoints.Add(endpoint);
        }

        await using var connection = await SideConnections.AwaitAsync(ConnectionMultiplexer.ConnectAsync(options), cancellationToken).ConfigureAwait(false);
        var inspectors = primaries.Select(primary => connection.GetServer(primary.EndPoint)).ToArray();
        var initial = await ReadPrimaryGenerationsAsync(primaries, cancellationToken).ConfigureAwait(false);
        var inventory = await InspectServerAsync(inspectors, layout, connection.GetServers(), foreignSourceKeyListingMaxBytes, options.ClientName, initial, cancellationToken).ConfigureAwait(false);
        var current = await ReadPrimaryGenerationsAsync(primaries, cancellationToken).ConfigureAwait(false);
        if (!initial.SequenceEqual(current))
        {
            throw new InstanceEvidenceException("dependency_inventory_generation_changed");
        }

        return inventory;
    }

    private async Task<InstanceDependencyInventory> InspectServerAsync(
        IReadOnlyList<IServer> primaries,
        ClusterLayout layout,
        IEnumerable<IServer> inspectors,
        long foreignSourceKeyListingMaxBytes,
        string? inspectorName,
        ServerGeneration[]? expected,
        CancellationToken cancellationToken)
    {
        var initial = await ReadPrimaryGenerationsAsync(primaries, cancellationToken).ConfigureAwait(false);
        if (expected is not null && !expected.SequenceEqual(initial))
        {
            throw new InstanceEvidenceException("dependency_inventory_generation_changed");
        }

        var listing = new InstanceForeignSourceKeyListing(foreignSourceKeyListingMaxBytes);
        var totals = new DependencyTotals(listing);
        foreach (var primary in primaries)
        {
            var databases = await DatabasesAsync(primary, cancellationToken).ConfigureAwait(false);
            foreach (var database in databases)
            {
                await foreach (var entry in ReadKeysAsync(primary, database, WholeInstance, cancellationToken).ConfigureAwait(false))
                {
                    totals.Add(database, entry);
                }
            }

            if (!databases.SetEquals(await DatabasesAsync(primary, cancellationToken).ConfigureAwait(false)))
            {
                throw new RedisException("The populated source databases changed during the dependency inventory.");
            }
        }

        var clients = await InstanceDependencyClients.ReadAsync(primaries, layout, inspectors, cancellationToken, inspectorName).ConfigureAwait(false);
        var final = await ReadPrimaryGenerationsAsync(primaries, cancellationToken).ConfigureAwait(false);
        if (!initial.SequenceEqual(final))
        {
            throw new InstanceEvidenceException("dependency_inventory_generation_changed");
        }

        return new InstanceDependencyInventory(totals.Counts, totals.Types, listing.Keys, clients);
    }

    // Every key is read with TYPE, so a key of a module's type is seen as that type, never as a native one: a module type's name has
    // nine characters, and no native type the move handles does. An owned key of such a type counts as invalid, and a foreign one is listed.
    private async IAsyncEnumerable<InventoryEntry> ReadKeysAsync(IServer primary, int database, IReadOnlyList<InstanceSide.InventoryScope> scopes, [EnumeratorCancellation] CancellationToken cancellationToken, KindsAsBefore asBefore = default, bool leaveOutAllowed = false, (InstanceAllowedKeys Keys, RecordSide Role)? stored = null)
    {
        // A side with a connection prefix scans only the keys under it, so another application's keys on a shared server are never read.
        for (var scope = 0; scope < scopes.Count; scope++)
        {
            var cursor = "0";
            do
            {
                RedisKey[] keys;
                (cursor, keys) = await ScanPageAsync(primary, database, cursor, scopes[scope], scope, cancellationToken).ConfigureAwait(false);
                var entries = await ClassifyPageAsync(primary, database, keys, cancellationToken).ConfigureAwait(false);
                entries = await ProveMaintainerKeysAsync(primary, database, entries, cancellationToken).ConfigureAwait(false);

                // A leftover is read for its expiry only when a cap tolerates its kind and the operator did not allow its name: a read of the others is wasted, and a denied PTTL would block a key that nothing asks about.
                if (leaveOutAllowed)
                {
                    entries = [.. entries.Select(entry => AsBefore(entry, asBefore)).Where(entry => !IsAllowed(entry, stored))];
                }

                entries = await ReadLifetimesAsync(primary, database, entries, cancellationToken).ConfigureAwait(false);
                var tooLarge = await ReadTooLargeAsync(primary, database, entries, cancellationToken).ConfigureAwait(false);
                foreach (var entry in entries)
                {
                    yield return tooLarge.Contains(entry.Key) ? entry with { TooLarge = true } : entry;
                }
            }
            while (cursor != "0");
        }
    }

    // One SCAN page of a scope: the keys the scope accepts that no earlier scope of the side already read.
    private async Task<(string Cursor, RedisKey[] Keys)> ScanPageAsync(IServer primary, int database, string cursor, InstanceSide.InventoryScope scope, int index, CancellationToken cancellationToken)
    {
        await scanner.PaceAsync(cursor, cancellationToken).ConfigureAwait(false);
        var response = await SideScan.ReadAsync(primary, database, cursor, scope.Glob, _pageSize, null).WaitAsync(cancellationToken).ConfigureAwait(false);
        (var next, var keys) = ParsePage(response);
        if (scope.Accepts is { } accepts)
        {
            keys = [.. keys.Where(key => (byte[]?)key is { } bytes && accepts(bytes))];
        }

        if (index > 0)
        {
            keys = [.. keys.Where(key => !side.ReadByEarlierScope(index, key))];
        }

        return (next, keys);
    }

    // The TYPE commands of a page are pipelined, so a page costs one round trip. A key that vanished before its TYPE reads "none" and is skipped.
    private async Task<List<InventoryEntry>> ClassifyPageAsync(IServer primary, int database, RedisKey[] keys, CancellationToken cancellationToken)
    {
        var types = await Task.WhenAll(keys.Select(key => ReadTypeAsync(primary, database, key))).WaitAsync(cancellationToken).ConfigureAwait(false);
        var entries = new List<InventoryEntry>(keys.Length);
        for (var i = 0; i < keys.Length; i++)
        {
            if (types[i] is { } type && Classify(database, keys[i], type) is { Class: not InstanceKeyClass.WriteDeadline } entry)
            {
                entries.Add(entry);
            }
        }

        return entries;
    }

    // The HLEN commands of a page's owned hashes are pipelined too, one more round trip for the page.
    private async Task<HashSet<RedisKey>> ReadTooLargeAsync(IServer primary, int database, List<InventoryEntry> entries, CancellationToken cancellationToken)
    {
        var sized = entries.Where(entry => hashCap > 0 && entry is { Class: InstanceKeyClass.Data, Type: RedisType.Hash }).ToArray();
        var fields = await Task.WhenAll(sized.Select(entry => ReadFieldsAsync(primary, database, entry.Key))).WaitAsync(cancellationToken).ConfigureAwait(false);
        return [.. sized.Zip(fields).Where(pair => pair.Second > hashCap).Select(pair => pair.First.Key)];
    }

    // A key inside the connection prefix that the operator named, exactly, blocks nothing when it is foreign or a name no cache claims. The start refuses an allowed key a cache could scan or
    // own, and the claims are read again here before the key is skipped, so a registration that changed since never hides a key the move could touch.
    // A library record of the wrong type, a claim of another move and any ownership conflict stay what they are.
    private bool IsAllowed(InventoryEntry entry, (InstanceAllowedKeys Keys, RecordSide Role)? stored) =>
        stored is { } persisted ? IsStoredAllowed(entry, persisted.Keys, persisted.Role) : IsAllowedBySettings(entry);

    // Once the move has started, the keys its start approved are the only ones left out: the stored set, held by exact physical key or by prefix, whatever this node is configured to allow.
    private bool IsStoredAllowed(InventoryEntry entry, InstanceAllowedKeys keys, RecordSide role) =>
        IsExemptClass(entry) && (keys.Holds(role, entry.Key) || keys.HoldsByPrefix(role, side, entry.Key));

    private bool IsAllowedBySettings(InventoryEntry entry) =>
        IsExemptClass(entry) && (IsAllowedKeyBySettings(entry) || IsUnderPrefixBySettings(entry));

    private bool IsAllowedKeyBySettings(InventoryEntry entry) =>
        allowedKeys is { Count: > 0 } &&
        side.ScopedName(entry.Key) is { } name && allowedKeys.FirstOrDefault(key => Encoding.UTF8.GetBytes(key).AsSpan().SequenceEqual(name)) is { } text &&
        registration.AllowedKeyRefusal(side, text) is null;

    // The gate inputs compile the prefixes only when the start would admit them, so a refused prefix never takes a key out.
    private bool IsUnderPrefixBySettings(InventoryEntry entry) =>
        allowedPrefixes is { Count: > 0 } prefixes && side.TryGetScopedName((byte[]?)entry.Key, out var scoped) && prefixes.Matches(scoped);

    // A key with the shape of the maintainer's lock or of a quarantine key is the maintainer's only with its own evidence: a lease value at the lock, the owner marker in the hash.
    // The reads of a page's such keys are pipelined as well. One without the evidence is a foreign key, unless Redis says it is gone now (a lease that expired after its TYPE), and then it is skipped.
    private async Task<List<InventoryEntry>> ProveMaintainerKeysAsync(IServer primary, int database, List<InventoryEntry> entries, CancellationToken cancellationToken)
    {
        var proven = entries.Where(entry => entry is { Class: InstanceKeyClass.Maintainer, Type: RedisType.Hash or RedisType.String } && registration.NeedsOwnerProof(side, entry.Type)).ToArray();
        if (proven.Length == 0)
        {
            return entries;
        }

        var evidence = await Task.WhenAll(proven.Select(entry => ReadEvidenceAsync(primary, database, entry))).WaitAsync(cancellationToken).ConfigureAwait(false);
        var unproven = proven.Zip(evidence).Where(pair => !pair.Second).Select(pair => pair.First).ToArray();
        if (unproven.Length == 0)
        {
            return entries;
        }

        var types = await Task.WhenAll(unproven.Select(entry => ReadTypeAsync(primary, database, entry.Key))).WaitAsync(cancellationToken).ConfigureAwait(false);
        var gone = unproven.Zip(types).Where(pair => pair.Second is null).Select(pair => pair.First.Key).ToHashSet();

        // A lease can expire between its GET and its PTTL and be replaced by the next holder before the TYPE: a string still there is read once more, and a lease it now holds is the maintainer's.
        var replaced = unproven.Zip(types).Where(pair => pair.Second == RedisType.String && pair.First.Type == RedisType.String).Select(pair => pair.First).ToArray();
        var again = await Task.WhenAll(replaced.Select(entry => ReadEvidenceAsync(primary, database, entry))).WaitAsync(cancellationToken).ConfigureAwait(false);
        var held = replaced.Zip(again).Where(pair => pair.Second).Select(pair => pair.First.Key).ToHashSet();

        // A replacement that failed its proof may itself have expired or been released since: a key that is gone now is skipped like the others.
        var unheld = replaced.Where(entry => !held.Contains(entry.Key)).ToArray();
        var after = await Task.WhenAll(unheld.Select(entry => ReadTypeAsync(primary, database, entry.Key))).WaitAsync(cancellationToken).ConfigureAwait(false);
        gone.UnionWith(unheld.Zip(after).Where(pair => pair.Second is null).Select(pair => pair.First.Key));
        var foreign = unproven.Select(entry => entry.Key).Where(key => !gone.Contains(key) && !held.Contains(key)).ToHashSet();
        return [.. entries.Where(entry => !gone.Contains(entry.Key)).Select(entry => foreign.Contains(entry.Key) ? WithoutProof(database, entry) : entry)];
    }

    // Without its evidence a key at the name of the maintainer's own lock or hash is invalid. The application's lock is only named for the lease, so a key there with none is read as before the name was known.
    private InventoryEntry WithoutProof(int database, InventoryEntry entry) =>
        side.TryGetLogicalKey(entry.Key, out var logical) && registration.IsApplicationLockOnly(side, logical)
            ? Classify(database, entry.Key, entry.Type, registration with { ApplicationMaintainer = null })
            : entry with { Class = InstanceKeyClass.Invalid };

    private InventoryEntry Classify(int database, RedisKey key, RedisType type, InstanceKeyRegistration? rules = null)
    {
        try
        {
            return ClassifyKey(database, key, type, rules ?? registration);
        }
        catch (FormatException)
        {
            // A record key whose group name is not valid cannot be attributed to a group.
            return new InventoryEntry(key, type, InstanceKeyClass.Invalid, null, null);
        }
    }

    private InventoryEntry ClassifyKey(int database, RedisKey key, RedisType type, InstanceKeyRegistration rules) =>
        ClassifyOutsideRules(database, key, type, rules, out var logical) ?? ClassifyByRules(key, type, logical!, rules);

    // The keys whose class does not depend on the registered rules: another database, the library's own records, names outside the connector prefix.
    private InventoryEntry? ClassifyOutsideRules(int database, RedisKey key, RedisType type, InstanceKeyRegistration rules, out string? logical)
    {
        logical = null;
        if (database != raw.Database)
        {
            return new InventoryEntry(key, type, InstanceKeyClass.ForeignSource, null, null);
        }

        if (side.TryGetLogicalKey(key, out logical))
        {
            return null;
        }

        // A key the tagged scan found has no logical name, but the name inside its tag can still be judged.
        var accepted = side.ScopedName(key) is { } name && Utf8.IsValid(name) && rules.AcceptsWrapped(side, Encoding.UTF8.GetString(name), type);
        return new InventoryEntry(key, type, accepted ? InstanceKeyClass.ForeignLeftover : InstanceKeyClass.ForeignSource, null, null);
    }

    private InventoryEntry ClassifyByRules(RedisKey key, RedisType type, string logical, InstanceKeyRegistration rules)
    {
        var category = rules.Classify(side, logical, type, out var owner);
        if (destinationClaimKey is not null && category == InstanceKeyClass.Claim && !IsDestinationClaimControl(logical, type))
        {
            category = InstanceKeyClass.Invalid;
        }

        if (category == InstanceKeyClass.Control)
        {
            // Throws on a malformed group name in the record families no group is read from, so the record counts as invalid.
            _ = InstanceKeyRegistration.VersionRecordGroup(side.LibraryPrefix, logical, type);
            _ = type == RedisType.Hash ? InstanceKeyRegistration.ReverseDryRunGroup(side.LibraryPrefix, logical) : null;
        }

        var (group, admissionGroup) = RecordGroups(category, type, logical);
        var unclaimed = category == InstanceKeyClass.Invalid && rules.IsUnclaimedName(side, logical, type);
        // A leftover under the data affix was counted as invalid before the class existed, and one outside it as foreign.
        var wasInvalid = category == InstanceKeyClass.InPlaceLeftover && side.IsOwnedLogicalKey(logical);
        // By name, not by class alone: a group called tokens or contract makes its probe key read as a transfer record.
        var probe = category is InstanceKeyClass.Control or InstanceKeyClass.TransferRecord && InstanceKeyRegistration.IsDurabilityProbe(side.LibraryPrefix, logical, type);
        var checkpoint = side.IsDestination && category is InstanceKeyClass.Control or InstanceKeyClass.TransferRecord ? InstanceKeyRegistration.DestinationCheckpointGroup(side.LibraryPrefix, logical) : null;
        var (setGroup, streamGroup) = OwnGroups(category, type, logical, rules);
        return new InventoryEntry(key, type, category, owner, group, admissionGroup, Unclaimed: unclaimed, WasInvalid: wasInvalid, DurabilityProbe: probe, CheckpointGroup: checkpoint, SetGroup: setGroup, StreamGroup: streamGroup);
    }

    private (string? SetGroup, string? StreamGroup) OwnGroups(InstanceKeyClass category, RedisType type, string logical, InstanceKeyRegistration rules) => category switch
    {
        InstanceKeyClass.Stream => (null, rules.GroupOfStream(side, logical)),
        InstanceKeyClass.Set or InstanceKeyClass.ForeignSource or InstanceKeyClass.Invalid when type == RedisType.Set => (rules.GroupOfSet(side, logical), null),
        _ => (null, null),
    };

    private (string? Group, string? AdmissionGroup) RecordGroups(InstanceKeyClass category, RedisType type, string logical)
    {
        var group = (category, type) switch
        {
            (InstanceKeyClass.Control, RedisType.Hash) => InstanceKeyRegistration.StateGroup(side.LibraryPrefix, logical),
            (InstanceKeyClass.SlotControl, RedisType.Hash) => InstanceKeyRegistration.SlotControlGroup(side.LibraryPrefix, logical),
            _ => null,
        };
        var admissionGroup = (category, type) switch
        {
            (InstanceKeyClass.Control, RedisType.Hash) => group ?? InstanceKeyRegistration.EnrollmentGroup(side.LibraryPrefix, logical) ?? InstanceKeyRegistration.DryRunGroup(side.LibraryPrefix, logical) ?? InstanceKeyRegistration.AllowedKeysGroup(side.LibraryPrefix, logical),
            (InstanceKeyClass.Control, RedisType.String) => InstanceKeyRegistration.LeaderGroup(side.LibraryPrefix, logical),
            _ => null,
        };
        return (group, admissionGroup);
    }

    /// <summary>Which kinds of leftover a read classifies as the invalid or foreign key they were before the class existed, because no cap tolerates them.</summary>
    private readonly record struct KindsAsBefore(bool InPlace, bool Unclaimed, bool Foreign = false);

    private readonly record struct InventoryEntry(RedisKey Key, RedisType Type, InstanceKeyClass Class, string? Owner, string? RecordGroup, string? AdmissionGroup = null, bool TooLarge = false, bool Unclaimed = false, bool WasInvalid = false, bool NoTtl = false, bool DurabilityProbe = false, string? CheckpointGroup = null, string? SetGroup = null, string? StreamGroup = null);

    private sealed class DependencyTotals(InstanceForeignSourceKeyListing listing)
    {
        public Dictionary<InstanceKeyClass, long> Counts { get; } = [];

        public Dictionary<RedisType, long> Types { get; } = [];

        public void Add(int database, InventoryEntry entry)
        {
            Counts[entry.Class] = Counts.GetValueOrDefault(entry.Class) + 1;
            Types[entry.Type] = Types.GetValueOrDefault(entry.Type) + 1;
            // A key left on the source is lost when the source is retired, so the stop decision still lists it.
            if (entry.Class is InstanceKeyClass.ForeignSource or InstanceKeyClass.InPlaceLeftover or InstanceKeyClass.UnclaimedLeftover or InstanceKeyClass.ForeignLeftover)
            {
                listing.Add(database, entry.Key);
            }
        }
    }

    private sealed class InventoryTotals(int database, InstanceForeignSourceKeyListing? listing, InstanceLeftoverListing leftovers, InstanceLeftoverListing unclaimed, InstanceLeftoverListing foreign, bool distinctMovable = false)
    {
        // The distinct owned data keys by a 64-bit hash of the name, kept only when a percent cap needs them: a key a SCAN returns twice must not raise the base of the cap.
        private readonly HashSet<ulong>? _distinct = distinctMovable ? [] : null;

        public Dictionary<InstanceKeyClass, long> Counts { get; } = [];

        public Dictionary<RedisType, long> Types { get; } = [];

        public long Movable => Counts.GetValueOrDefault(InstanceKeyClass.Data);

        public long? DistinctMovable => _distinct?.Count;

        public long Invalid => Counts.GetValueOrDefault(InstanceKeyClass.Invalid);

        public long Sets => Counts.GetValueOrDefault(InstanceKeyClass.Set);

        public long Streams => Counts.GetValueOrDefault(InstanceKeyClass.Stream);

        public long ReceivingStreams { get; set; }

        public Dictionary<string, long> HashKeys { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> HashTooLarge { get; } = [with(StringComparer.Ordinal)];

        public long TransferRecords => Counts.GetValueOrDefault(InstanceKeyClass.TransferRecord);

        public long DurabilityProbes { get; private set; }

        public Dictionary<string, long> Residue { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> SlotControlsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> AdmissionControlsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> StreamsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> SetsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> InvalidSetsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> CheckpointsByGroup { get; } = [with(StringComparer.Ordinal)];

        public HashSet<string> Groups { get; } = [with(StringComparer.Ordinal)];

        public void Add(InventoryEntry entry)
        {
            Counts[entry.Class] = Counts.GetValueOrDefault(entry.Class) + 1;
            Types[entry.Type] = Types.GetValueOrDefault(entry.Type) + 1;
            DurabilityProbes += entry.DurabilityProbe ? 1 : 0;
            if (entry.Class == InstanceKeyClass.Data)
            {
                AddData(entry);
                _distinct?.Add(NameHash((byte[]?)entry.Key));
            }
            else if (entry.Class == InstanceKeyClass.ForeignSource)
            {
                listing?.Add(database, entry.Key);
            }
            else if (entry.Class == InstanceKeyClass.InPlaceLeftover)
            {
                leftovers.Add(entry.Key, entry.Owner!, entry.WasInvalid, entry.NoTtl);
            }
            else if (entry.Class == InstanceKeyClass.UnclaimedLeftover)
            {
                // No cache owns it, and it was invalid before the class existed.
                unclaimed.Add(entry.Key, InstanceLeftovers.NoOwner, wasInvalid: true, entry.NoTtl);
            }
            else if (entry.Class == InstanceKeyClass.ForeignLeftover)
            {
                foreign.Add(entry.Key, InstanceLeftovers.NoOwner, wasInvalid: false, entry.NoTtl);
            }

            CountFor(AdmissionControlsByGroup, entry.AdmissionGroup);
            CountFor(entry.Class == InstanceKeyClass.Invalid ? InvalidSetsByGroup : SetsByGroup, entry.SetGroup);
            CountFor(StreamsByGroup, entry.StreamGroup);
            CountFor(CheckpointsByGroup, entry.CheckpointGroup);
            if (entry.RecordGroup is { } group)
            {
                if (entry.Class == InstanceKeyClass.SlotControl)
                {
                    CountFor(SlotControlsByGroup, group);
                }
                else
                {
                    Groups.Add(group);
                }
            }
        }

        private static void CountFor(Dictionary<string, long> counts, string? group)
        {
            if (group is not null)
            {
                counts[group] = counts.GetValueOrDefault(group) + 1;
            }
        }

        // FNV-1a over the bytes of the physical name.
        private static ulong NameHash(byte[]? name)
        {
            var hash = 14695981039346656037UL;
            foreach (var value in name ?? [])
            {
                hash = unchecked((hash ^ value) * 1099511628211UL);
            }

            return hash;
        }

        private void AddData(InventoryEntry entry)
        {
            var owner = entry.Owner!;
            Residue[owner] = 1 + Residue.GetValueOrDefault(owner);
            if (entry.Type != RedisType.Hash)
            {
                return;
            }

            HashKeys[owner] = 1 + HashKeys.GetValueOrDefault(owner);
            if (entry.TooLarge)
            {
                HashTooLarge[owner] = 1 + HashTooLarge.GetValueOrDefault(owner);
            }
        }
    }
}
