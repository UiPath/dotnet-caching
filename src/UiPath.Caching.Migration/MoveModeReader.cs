using UiPath.Caching.Migration.KeyMove;
using UiPath.Caching.Negotiation;

namespace UiPath.Caching.Migration;

/// <summary>Reads on both instances whether the key moves of the application are over: one <c>HGETALL</c> for each claim record, for the state of each group and for the node list, all on the primary.</summary>
internal sealed class MoveModeReader(MoveModePickOptions options, IRedisConnector destination, RouterAdvertisementStore nodes, TimeSpan bound)
{
    private const string SourceClaims = "the claim record on the source instance";
    private const string DestinationClaims = "the claim record on the destination instance";
    private const string NodeList = "the node list on the source instance";
    private const string MalformedRecord = "malformed";
    private const string EntryMissing = "without the entry of this process";

    // The prefix of the connection and the cluster layout change no name read here.
    private readonly MoveKeyNames _names = new(string.Empty, options.LibraryKeyPrefix, cluster: false);

    private enum Evidence
    {
        None,
        InstanceMove,
        Malformed,
        Unlisted,
    }

    /// <summary>
    /// The node list first and the records after its answer: a leader that is not in the list any more, or left, wrote its claim and its state before that, so they are in the later read.
    /// Any one record that shows the instance move decides at once, whatever the others answer: none of them is taken back. Without one, all of them and the list must have answered.
    /// </summary>
    /// <param name="field">The entry of this process in the node list, which that read has to show; null when the source did not take it. The answer cannot be the key move then, so the node list is not asked.</param>
    public async Task<MoveModeRead> ReadAsync(string? field, CancellationToken cancellationToken)
    {
        var (instanceNode, failure) = field is null ? default : await ReadNodesAsync(field, cancellationToken).ConfigureAwait(false);
        var records = await ReadRecordsAsync(cancellationToken).ConfigureAwait(false);
        return records with { InstanceNode = instanceNode, Unread = failure is null ? records.Unread : [$"{NodeList} ({failure})", .. records.Unread] };
    }

    // The message of a client fault can hold a key, so only its type is told.
    private static async Task<(Evidence Evidence, string? Failure)> AnswerAsync(Task<Evidence> read, CancellationToken cancellationToken)
    {
        try
        {
            var evidence = await read.ConfigureAwait(false);
            return (evidence, FailureOf(evidence));
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return (Evidence.None, nameof(TimeoutException));
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !cancellationToken.IsCancellationRequested)
        {
            return (Evidence.None, ex.GetType().Name);
        }
    }

    private static string? FailureOf(Evidence evidence) => evidence switch
    {
        Evidence.Malformed => MalformedRecord,
        Evidence.Unlisted => EntryMissing,
        _ => null,
    };

    // On the pool: a connector may block its caller while it connects.
    private static Task<Evidence> ReadRecordAsync(IRedisConnector connector, RedisKey key, Func<HashEntry[], Evidence> judge, CancellationToken cancellationToken)
    {
        var read = Task.Run(
            async () =>
            {
                await connector.ConnectAsync(cancellationToken).ConfigureAwait(false);
                return judge(await connector.Database.HashGetAllAsync(key, CommandFlags.DemandMaster).ConfigureAwait(false));
            },
            CancellationToken.None);
        read.Forget();
        return read.WaitAsync(cancellationToken);
    }

    // By exclusion, at any age: an entry that does not surely tell another kind of node may be the one of a node that leads the instance move.
    private static bool MayLead(NodeEntry entry)
    {
        if (entry.Field.EndsWith(RouterAdvertisement.StartingSuffix, StringComparison.Ordinal))
        {
            return false;
        }

        return RouterAdvertisement.TryParse(entry.Text, out var router)
            ? !router.Left && !RunsKeyMoves(router)
            : !NodeAdvertisement.TryParse(entry.Text, out _);
    }

    // Both kinds of router send km and three of the im_ tokens. One of the instance move that sends no other lacks what every start asks of each listed node, so no move starts beside it.
    private static bool RunsKeyMoves(RouterAdvertisement router) =>
        router.Has(NodeAdvert.Km) &&
        !router.Has(InstanceMoveRegistrationEvidence.OldLibraryRemoved) &&
        !router.Tokens.Any(token => token.StartsWith("im_", StringComparison.Ordinal) &&
            token is not (NodeAdvert.InstanceClaim or NodeAdvert.InstanceListensBoth or NodeAdvert.SendsRefillAndKeptHashWrites));

    private static Evidence OfDestinationClaims(HashEntry[] entries)
    {
        var record = RecordOf(entries);
        return Holds(record, "imd") ? Evidence.InstanceMove : Undecided(record);
    }

    // A group's durable state is written before its nodes act on it, and one that is not durable yet can still complete, so both count.
    private static Evidence OfState(HashEntry[] entries)
    {
        try
        {
            return StateRecord.Parse(entries)?.State switch
            {
                null or KeyMoveStates.Off => Evidence.None,
                { } state => KeyMoveStates.IsKnown(state) ? Evidence.InstanceMove : Evidence.Malformed,
            };
        }
        catch (FormatException)
        {
            return Evidence.Malformed;
        }
    }

    private static ClaimRecord RecordOf(HashEntry[] entries) =>
        ClaimRecord.From([.. entries.Select(entry => new KeyValuePair<string, string>(entry.Name.ToString(), entry.Value.ToString()))]);

    private static bool Holds(ClaimRecord record, string kind) =>
        record.Moves.Keys.Any(field => ClaimGrammar.ValidField(field)?.Kind == kind);

    private static Evidence Undecided(ClaimRecord record) => record.Malformed ? Evidence.Malformed : Evidence.None;

    private async Task<(bool InstanceNode, string? Failure)> ReadNodesAsync(string field, CancellationToken cancellationToken)
    {
        using var late = new CancellationTokenSource(bound, options.TimeProvider);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, late.Token);
        var (evidence, failure) = await AnswerAsync(JudgeAsync(), cancellationToken).ConfigureAwait(false);
        return (evidence == Evidence.InstanceMove, failure);

        async Task<Evidence> JudgeAsync()
        {
            var entries = await nodes.ReadEveryFieldAsync(limit.Token).ConfigureAwait(false);
            if (entries.All(entry => entry.Field != field))
            {
                return Evidence.Unlisted;
            }

            return entries.Any(MayLead) ? Evidence.InstanceMove : Evidence.None;
        }
    }

    private async Task<MoveModeRead> ReadRecordsAsync(CancellationToken cancellationToken)
    {
        using var late = new CancellationTokenSource(bound, options.TimeProvider);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, late.Token);
        var claim = _names.Claim(options.KeyNamespace);
        var reads = new Dictionary<Task<Evidence>, string>
        {
            [ReadRecordAsync(options.Source, claim, OfSourceClaims, limit.Token)] = SourceClaims,
            [ReadRecordAsync(destination, claim, OfDestinationClaims, limit.Token)] = DestinationClaims,
        };
        foreach (var group in options.Groups)
        {
            reads[ReadRecordAsync(destination, _names.State(group), OfState, limit.Token)] = $"the state record of group '{group}' on the destination instance";
        }

        foreach (var read in reads.Keys)
        {
            // A read that is left behind once another one decides may still fail.
            read.Forget();
        }

        var unread = new List<string>();
        await foreach (var read in Task.WhenEach(reads.Keys).WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var (evidence, failure) = await AnswerAsync(read, cancellationToken).ConfigureAwait(false);
            if (evidence == Evidence.InstanceMove)
            {
                await limit.CancelAsync().ConfigureAwait(false);
                return new MoveModeRead(InstanceMove: true, InstanceNode: false, []);
            }

            if (failure is not null)
            {
                unread.Add($"{reads[read]} ({failure})");
            }
        }

        return new MoveModeRead(InstanceMove: false, InstanceNode: false, unread);
    }

    private Evidence OfSourceClaims(HashEntry[] entries)
    {
        var record = RecordOf(entries);
        return Holds(record, "im") || KeyMovesOver(record) ? Evidence.InstanceMove : Undecided(record);
    }

    // The claim of a group the instance move does not list still names a key move of the application that is under way.
    private bool KeyMovesOver(ClaimRecord record) =>
        !record.Malformed
        && options.Groups.All(group => record.Moves.GetValueOrDefault("rt:" + group) is { Status: ClaimGrammar.Closed } claim && claim.Cert.EndsWith(":" + KeyMoveStates.Done, StringComparison.Ordinal))
        && !record.Live.Any(claim => ClaimGrammar.ValidField(claim.Key)?.Kind == "rt");
}
