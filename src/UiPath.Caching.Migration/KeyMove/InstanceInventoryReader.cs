using System.Globalization;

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
    int pageSize = InstanceInventoryReader.DefaultPageSize)
{
    /// <summary>The COUNT of one inventory SCAN call; the pace is charged once per page.</summary>
    internal const int DefaultPageSize = 2_048;

    private readonly int _pageSize = pageSize > 0 ? pageSize : throw new ArgumentOutOfRangeException(nameof(pageSize), pageSize, "The page size must be at least 1.");
    private readonly InstanceInventoryCache _cache = new(time);

    public TimeProvider TimeProvider { get; } = time;

    /// <summary>The gate's last inventory scan, finished or not, for tests.</summary>
    internal Task GateInventoryFlight => _cache.Running;

    internal ScanSpan? GateInventorySpan => _cache.Span;

    /// <summary>Makes a fenced gate read accept only a scan begun after now.</summary>
    public void RenewGateFence() => _cache.Renew();

    public InstanceInventoryReader ForDestinationGate(string claimKey, IReadOnlyCollection<string> requiredStreams) =>
        new(scanner, side, raw, registration, TimeProvider, dependencyServers, claimKey, requiredStreams.ToHashSet(StringComparer.Ordinal), hashCap);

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
            var scanned = await ReadDatabaseAsync(primaries, listingBudget, scanToken).ConfigureAwait(false);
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

    public async Task<StateRecord?> ReadRawStateAsync(string group, CancellationToken cancellationToken)
    {
        var names = new MoveKeyNames(string.Empty, side.LibraryPrefix, cluster: false);
        var entries = await raw.HashGetAllAsync(names.State(group), CommandFlags.DemandMaster).WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return StateRecord.Parse(entries);
        }
        catch (FormatException)
        {
            throw new InstanceEvidenceException("raw_peer_state_unreadable");
        }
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
        catch (RedisServerException ex) when (ex.Kind is RedisErrorKind.Moved or RedisErrorKind.Ask || ex.Message.StartsWith("MOVED ", StringComparison.Ordinal) || ex.Message.StartsWith("ASK ", StringComparison.Ordinal))
        {
            // A redirect means the key is not on the scanned primary, where a missing key would read as none and be dropped.
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
    }

    private static async Task<long> ReadFieldsAsync(IServer primary, int database, RedisKey key)
    {
        try
        {
            return (long)await primary.ExecuteAsync(database, "HLEN", new object[] { key }, CommandFlags.DemandMaster | CommandFlags.NoRedirect).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (ex.Kind is RedisErrorKind.Moved or RedisErrorKind.Ask || ex.Message.StartsWith("MOVED ", StringComparison.Ordinal) || ex.Message.StartsWith("ASK ", StringComparison.Ordinal))
        {
            throw new InstanceEvidenceException($"inventory_type_redirected:{primary.EndPoint}");
        }
        catch (RedisServerException ex) when (ex.Message.StartsWith("WRONGTYPE", StringComparison.Ordinal))
        {
            return 0;
        }
    }

    // One primary at a time, so a failure or a cancellation leaves no other INFO read in flight.
    private static async Task<ServerGeneration[]> ReadPrimaryGenerationsAsync(IReadOnlyList<IServer> primaries, CancellationToken cancellationToken)
    {
        var generations = new ServerGeneration[primaries.Count];
        for (var i = 0; i < generations.Length; i++)
        {
            try
            {
                var info = await RedisGenerationInfo.ReadAsync(primaries[i], cancellationToken).ConfigureAwait(false);
                generations[i] = RedisGenerationInfo.ParsePrimary(info) ?? throw new InstanceEvidenceException("dependency_inventory_generation_unavailable");
            }
            catch (Exception ex) when (ex is RedisCommandException or RedisServerException or TimeoutException)
            {
                throw new InstanceEvidenceException("dependency_inventory_generation_unavailable");
            }
        }

        return generations;
    }

    private static async Task<bool> ListsNoModulesAsync(IServer primary, CancellationToken cancellationToken)
    {
        try
        {
            return (RedisResult[]?)await primary.ExecuteAsync("MODULE", "LIST").WaitAsync(cancellationToken).ConfigureAwait(false) is [];
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            return false;
        }
    }

    private async Task CheckNativeTypesAsync(IServer primary, CancellationToken cancellationToken)
    {
        // Loaded modules can introduce types outside the inventory's native type set.
        string? info = null;
        try
        {
            info = await scanner.ReadPrimaryInfoAsync(primary, "modules", cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is RedisException or RedisCommandException or TimeoutException)
        {
            // Some compatible servers expose the module list without the INFO section.
        }

        var lines = info?.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (lines is [("# Modules" or "txt:# Modules")] || lines is null or [] && await ListsNoModulesAsync(primary, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        throw new InstanceEvidenceException("inventory_native_types_unverified");
    }

    private async Task<HashSet<int>> DatabasesAsync(IServer primary, CancellationToken cancellationToken)
    {
        var text = await scanner.ReadPrimaryInfoAsync(primary, "keyspace", cancellationToken).ConfigureAwait(false);
        return [.. InstanceKeyspace.Parse(text).Keys];
    }

    private async Task<InstanceInventory> ReadDatabaseAsync(IReadOnlyList<IServer> primaries, long? foreignSourceKeyListingMaxBytes, CancellationToken cancellationToken)
    {
        var listing = foreignSourceKeyListingMaxBytes is { } limit ? new InstanceForeignSourceKeyListing(limit) : null;
        var inventory = new InventoryTotals(raw.Database, listing);
        foreach (var primary in primaries)
        {
            await foreach (var entry in ReadKeysAsync(primary, raw.Database, cancellationToken).ConfigureAwait(false))
            {
                inventory.Add(entry);
                if ((entry.Class is InstanceKeyClass.Data or InstanceKeyClass.Set or InstanceKeyClass.Stream) && side.TryGetLogicalKey(entry.Key, out var logical))
                {
                    inventory.AddSlot(HashSlot.Of(logical));
                    if (entry.Class == InstanceKeyClass.Stream && receivingStreamKeys?.Contains(logical) == true)
                    {
                        inventory.ReceivingStreams++;
                    }
                }
            }
        }

        var foreignSourceKeys = listing?.Keys.Select(entry => entry.PhysicalKey).Order(StringComparer.Ordinal) ?? Enumerable.Empty<string>();
        return new InstanceInventory(inventory.Movable, inventory.Invalid, [.. foreignSourceKeys], inventory.SlotKeys, [.. inventory.Groups.Order(StringComparer.Ordinal)])
        {
            Sets = inventory.Sets,
            Streams = inventory.Streams,
            HashKeys = inventory.HashKeys,
            HashTooLarge = inventory.HashTooLarge,
            ReceivingStreams = inventory.ReceivingStreams,
            ForeignSourceKeysCollected = listing is not null,
            TransferRecords = inventory.TransferRecords,
            Residue = inventory.Residue,
            Classes = inventory.Counts,
            SlotControlsByGroup = inventory.SlotControlsByGroup,
            AdmissionControlsByGroup = inventory.AdmissionControlsByGroup,
            RedisTypes = inventory.Types,
        };
    }

    private bool IsDestinationClaimControl(string key, RedisType type) =>
        (key == destinationClaimKey && type == RedisType.Hash) ||
        (destinationClaimKey is not null && type == RedisType.String &&
            (key == destinationClaimKey + ":gen:src" || key == destinationClaimKey + ":gen:dst"));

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
                await foreach (var entry in ReadKeysAsync(primary, database, cancellationToken).ConfigureAwait(false))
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

    private async IAsyncEnumerable<InventoryEntry> ReadKeysAsync(IServer primary, int database, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await CheckNativeTypesAsync(primary, cancellationToken).ConfigureAwait(false);
        var cursor = "0";
        do
        {
            await scanner.PaceAsync(cursor, cancellationToken).ConfigureAwait(false);
            var response = await SideScan.ReadAsync(primary, database, cursor, "*", _pageSize, null).WaitAsync(cancellationToken).ConfigureAwait(false);
            (cursor, var keys) = ParsePage(response);
            // The TYPE commands of a page are pipelined, so a page costs one round trip. A key that vanished before its TYPE reads "none" and is skipped.
            var types = await Task.WhenAll(keys.Select(key => ReadTypeAsync(primary, database, key))).WaitAsync(cancellationToken).ConfigureAwait(false);
            var entries = new List<InventoryEntry>(keys.Length);
            for (var i = 0; i < keys.Length; i++)
            {
                if (types[i] is { } type && Classify(database, keys[i], type) is { Class: not InstanceKeyClass.WriteDeadline } entry)
                {
                    entries.Add(entry);
                }
            }

            // The HLEN commands of a page's owned hashes are pipelined too, one more round trip for the page.
            var sized = entries.Where(entry => hashCap > 0 && entry is { Class: InstanceKeyClass.Data, Type: RedisType.Hash }).ToArray();
            var fields = await Task.WhenAll(sized.Select(entry => ReadFieldsAsync(primary, database, entry.Key))).WaitAsync(cancellationToken).ConfigureAwait(false);
            var tooLarge = sized.Zip(fields).Where(pair => pair.Second > hashCap).Select(pair => pair.First.Key).ToHashSet();
            foreach (var entry in entries)
            {
                yield return tooLarge.Contains(entry.Key) ? entry with { TooLarge = true } : entry;
            }
        }
        while (cursor != "0");

        await CheckNativeTypesAsync(primary, cancellationToken).ConfigureAwait(false);
    }

    private InventoryEntry Classify(int database, RedisKey key, RedisType type)
    {
        try
        {
            return ClassifyKey(database, key, type);
        }
        catch (FormatException)
        {
            // A record key whose group name is not valid cannot be attributed to a group.
            return new InventoryEntry(key, type, InstanceKeyClass.Invalid, null, null);
        }
    }

    private InventoryEntry ClassifyKey(int database, RedisKey key, RedisType type)
    {
        if (database != raw.Database)
        {
            return new InventoryEntry(key, type, InstanceKeyClass.ForeignSource, null, null);
        }

        if (type == RedisType.Hash && side.RawStateGroup(key) is { } rawGroup)
        {
            return new InventoryEntry(key, type, InstanceKeyClass.Control, null, rawGroup);
        }

        if ((type == RedisType.Hash && side.RawDryRunGroup(key) is not null) || side.RawVersionRecordGroup(key, type) is not null)
        {
            return new InventoryEntry(key, type, InstanceKeyClass.Control, null, null);
        }

        if (!side.TryGetLogicalKey(key, out var logical))
        {
            return new InventoryEntry(key, type, InstanceKeyClass.ForeignSource, null, null);
        }

        var category = registration.Classify(side, logical, type, out var owner);
        if (destinationClaimKey is not null && category == InstanceKeyClass.Claim && !IsDestinationClaimControl(logical, type))
        {
            category = InstanceKeyClass.Invalid;
        }

        var group = (category, type) switch
        {
            (InstanceKeyClass.Control, RedisType.Hash) => InstanceKeyRegistration.StateGroup(side.LibraryPrefix, logical),
            (InstanceKeyClass.SlotControl, RedisType.Hash) => InstanceKeyRegistration.SlotControlGroup(side.LibraryPrefix, logical),
            _ => null,
        };
        var admissionGroup = (category, type) switch
        {
            (InstanceKeyClass.Control, RedisType.Hash) => group ?? InstanceKeyRegistration.EnrollmentGroup(side.LibraryPrefix, logical) ?? InstanceKeyRegistration.DryRunGroup(side.LibraryPrefix, logical),
            (InstanceKeyClass.Control, RedisType.String) => InstanceKeyRegistration.LeaderGroup(side.LibraryPrefix, logical),
            _ => null,
        };

        return new InventoryEntry(key, type, category, owner, group, admissionGroup);
    }

    private readonly record struct InventoryEntry(RedisKey Key, RedisType Type, InstanceKeyClass Class, string? Owner, string? RecordGroup, string? AdmissionGroup = null, bool TooLarge = false);

    private sealed class DependencyTotals(InstanceForeignSourceKeyListing listing)
    {
        public Dictionary<InstanceKeyClass, long> Counts { get; } = [];

        public Dictionary<RedisType, long> Types { get; } = [];

        public void Add(int database, InventoryEntry entry)
        {
            Counts[entry.Class] = Counts.GetValueOrDefault(entry.Class) + 1;
            Types[entry.Type] = Types.GetValueOrDefault(entry.Type) + 1;
            if (entry.Class == InstanceKeyClass.ForeignSource)
            {
                listing.Add(database, entry.Key);
            }
        }
    }

    private sealed class InventoryTotals(int database, InstanceForeignSourceKeyListing? listing)
    {
        public Dictionary<InstanceKeyClass, long> Counts { get; } = [];

        public Dictionary<RedisType, long> Types { get; } = [];

        public long Movable => Counts.GetValueOrDefault(InstanceKeyClass.Data);

        public long Invalid => Counts.GetValueOrDefault(InstanceKeyClass.Invalid);

        public long Sets => Counts.GetValueOrDefault(InstanceKeyClass.Set);

        public long Streams => Counts.GetValueOrDefault(InstanceKeyClass.Stream);

        public long ReceivingStreams { get; set; }

        public Dictionary<string, long> HashKeys { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> HashTooLarge { get; } = [with(StringComparer.Ordinal)];

        public long TransferRecords => Counts.GetValueOrDefault(InstanceKeyClass.TransferRecord);

        public Dictionary<int, long> SlotKeys { get; } = [];

        public Dictionary<string, long> Residue { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> SlotControlsByGroup { get; } = [with(StringComparer.Ordinal)];

        public Dictionary<string, long> AdmissionControlsByGroup { get; } = [with(StringComparer.Ordinal)];

        public HashSet<string> Groups { get; } = [with(StringComparer.Ordinal)];

        public void Add(InventoryEntry entry)
        {
            Counts[entry.Class] = Counts.GetValueOrDefault(entry.Class) + 1;
            Types[entry.Type] = Types.GetValueOrDefault(entry.Type) + 1;
            if (entry.Class == InstanceKeyClass.Data)
            {
                AddData(entry);
            }
            else if (entry.Class == InstanceKeyClass.ForeignSource)
            {
                listing?.Add(database, entry.Key);
            }

            if (entry.AdmissionGroup is { } admission)
            {
                AdmissionControlsByGroup[admission] = AdmissionControlsByGroup.GetValueOrDefault(admission) + 1;
            }

            if (entry.RecordGroup is { } group)
            {
                if (entry.Class == InstanceKeyClass.SlotControl)
                {
                    SlotControlsByGroup[group] = SlotControlsByGroup.GetValueOrDefault(group) + 1;
                }
                else
                {
                    Groups.Add(group);
                }
            }
        }

        public void AddSlot(int slot) => SlotKeys[slot] = SlotKeys.GetValueOrDefault(slot) + 1;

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
