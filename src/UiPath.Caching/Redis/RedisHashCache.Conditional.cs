using System.Globalization;
using UiPath.Caching.Policies;

namespace UiPath.Caching.Redis;

// The compare-and-write forms of a hash: one script per call, on the one key of the hash, so it is atomic on a server and on a cluster.
internal sealed partial class RedisHashCache
{
    private const long GuardHeld = 1;

    // The place of the life among the arguments of SetFieldsIfScript, and the life that is over, with which the script deletes the hash.
    private const int LifeArgument = 2;
    private const string LapsedLife = "0";

    // KEYS 1 hash. ARGV 1 guard field, 2 guard bytes, 3 life ('-1' leaves the life, '-2' takes the expiry off, '0' is a life that is over, '@' and Unix milliseconds is an absolute deadline, which the script turns into the time left by the clock of the server, once before it writes anything and again right before it sets the expiry (a server before 7.0 lets its clock run while a script does), so only PEXPIRE is needed, any other number a life in milliseconds), 4 count field, 5 tag field, then field and value pairs.
    // Nothing is written unless the key is a hash that holds the guard field with exactly the guard bytes. A hash that carries a count keeps counting, so peers that follow it see the write.
    private const string SetFieldsIfScript = """
        if redis.call('TYPE', KEYS[1])['ok'] ~= 'hash' then return 0 end
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        local function life_left()
          local t = redis.call('TIME')
          return tonumber(string.sub(ARGV[3], 2)) - (t[1] * 1000 + math.floor(t[2] / 1000))
        end
        local absolute = string.sub(ARGV[3], 1, 1) == '@'
        if ARGV[3] == '0' or (absolute and life_left() <= 0) then
          redis.call('DEL', KEYS[1])
          return 1
        end
        for i = 6, #ARGV, 1024 do redis.call('HSET', KEYS[1], unpack(ARGV, i, math.min(i + 1023, #ARGV))) end
        redis.call('HDEL', KEYS[1], ARGV[5])
        if redis.call('HEXISTS', KEYS[1], ARGV[4]) == 1 then redis.pcall('HINCRBY', KEYS[1], ARGV[4], 1) end
        if ARGV[3] == '-2' then redis.call('PERSIST', KEYS[1])
        elseif absolute then
          local left = life_left()
          if left > 0 then redis.call('PEXPIRE', KEYS[1], string.format('%.0f', left)) else redis.call('DEL', KEYS[1]) end
        elseif ARGV[3] ~= '-1' then redis.call('PEXPIRE', KEYS[1], ARGV[3]) end
        return 1
        """;

    // KEYS 1 hash. ARGV 1 guard field, 2 guard bytes.
    private const string RemoveIfScript = """
        if redis.call('TYPE', KEYS[1])['ok'] ~= 'hash' then return 0 end
        if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
        redis.call('DEL', KEYS[1])
        return 1
        """;

    public ValueTask<ConditionalWriteResult> SetFieldsIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token = default) =>
        ResultOfAsync(SetFieldsIfStoreAsync(cacheKey, guardField, guardValue, fields, options, policy, throwOnInvalid: true, token));

    public ValueTask<ConditionalWriteResult> RemoveIfFieldEqualsAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token = default) =>
        ResultOfAsync(RemoveIfStoreAsync(cacheKey, guardField, guardValue, policy, throwOnInvalid: true, token));

    ValueTask<StoreOutcome> IMigrationHashCache.WriteIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> values, HashCacheEntryOptions options, CachePolicy? policy, CancellationToken token) where T : default =>
        SetFieldsIfStoreAsync(cacheKey, guardField, guardValue, values, options, policy, throwOnInvalid: false, token);

    ValueTask<StoreOutcome> IMigrationHashCache.DeleteIfAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, CancellationToken token) where T : default =>
        RemoveIfStoreAsync(cacheKey, guardField, guardValue, policy, throwOnInvalid: false, token);

    // The script answered that the guard held (committed) or did not (failed); not sent is a command that never left; anything else may have run.
    private static async ValueTask<ConditionalWriteResult> ResultOfAsync(ValueTask<StoreOutcome> outcome) => await outcome.ConfigureAwait(false) switch
    {
        StoreOutcome.Committed => ConditionalWriteResult.Applied,
        StoreOutcome.Failed => ConditionalWriteResult.ConditionNotMet,
        StoreOutcome.NotSent => ConditionalWriteResult.Unavailable,
        _ => ConditionalWriteResult.Unknown,
    };

    private static string Milliseconds(TimeSpan left) => RedisUtils.ScriptMilliseconds(left).ToString(CultureInfo.InvariantCulture);

    private static RedisValue[] ConditionalArguments(string guardField, RedisValue guard, string life, HashEntry[] entries)
    {
        var arguments = new RedisValue[5 + (entries.Length * 2)];
        arguments[0] = guardField;
        arguments[1] = guard;
        arguments[LifeArgument] = life;
        arguments[3] = KnownFieldNames.VersionKey;
        arguments[4] = KnownFieldNames.TagsKey;
        for (var i = 0; i < entries.Length; i++)
        {
            arguments[5 + (i * 2)] = entries[i].Name;
            arguments[6 + (i * 2)] = entries[i].Value;
        }

        return arguments;
    }

    private async ValueTask<StoreOutcome> SetFieldsIfStoreAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, IDictionary<string, T?> fields, HashCacheEntryOptions options, CachePolicy? policy, bool throwOnInvalid, CancellationToken token)
    {
        RedisKey redisKey;
        RedisValue[] arguments;
        SerializedPayload[] payloads = [];
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            HashFields.ValidateFieldForRead(guardField);
            HashFields.ValidateForWrite(fields);

            // A life that is given is checked before the connection or the token is, so an invalid one throws whatever the state of the cache.
            var life = GuardedLife(options);

            // A token that is cancelled before the command is built stops it from being sent: that is not sent, not a throw.
            if (token.IsCancellationRequested || !IsConnected)
            {
                return StoreOutcome.NotSent;
            }

            redisKey = ToRedisKey(cacheKey, token);
            var writer = FormatFor(policy, forWrite: true).Writer;
            var (entries, written) = SerializeFields(fields, metadata: null, writer);
            payloads = written;
            var (guard, guardPayload) = SerializeFieldValue(guardValue, writer);
            payloads = [.. payloads, guardPayload];
            arguments = ConditionalArguments(guardField, guard, life, entries);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            Release(payloads);
            return StoreOutcome.NotSent;
        }
        catch (Exception ex) when (!throwOnInvalid && ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisHashCacheException(ex);
            Release(payloads);
            return StoreOutcome.NotSent;
        }
        catch
        {
            Release(payloads);
            throw;
        }

        try
        {
            // Past its deadline the write is a removal, which an open circuit does not stop.
            return await RunConditionalAsync<T>(arguments[LifeArgument] == LapsedLife ? _atMostOnceRemove : _atMostOnceWrite, redisKey, SetFieldsIfScript, arguments, options, token).ConfigureAwait(false);
        }
        finally
        {
            Release(payloads);
        }
    }

    private async ValueTask<StoreOutcome> RemoveIfStoreAsync<T>(CacheKey cacheKey, string guardField, T? guardValue, CachePolicy? policy, bool throwOnInvalid, CancellationToken token)
    {
        RedisKey redisKey;
        RedisValue[] arguments;
        SerializedPayload payload = default;
        try
        {
            NotCacheableException.ThrowIfNotCacheable<T>();
            HashFields.ValidateFieldForRead(guardField);
            if (token.IsCancellationRequested || !IsConnected)
            {
                return StoreOutcome.NotSent;
            }

            redisKey = ToRedisKey(cacheKey, token);
            RedisValue guard;
            (guard, payload) = SerializeFieldValue(guardValue, FormatFor(policy, forWrite: true).Writer);
            arguments = [guardField, guard];
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            payload.Dispose();
            return StoreOutcome.NotSent;
        }
        catch (Exception ex) when (!throwOnInvalid && ex is not (OperationCanceledException or OutOfMemoryException))
        {
            LogRedisHashCacheException(ex);
            payload.Dispose();
            return StoreOutcome.NotSent;
        }
        catch
        {
            payload.Dispose();
            throw;
        }

        try
        {
            return await RunConditionalAsync<T>(_atMostOnceRemove, redisKey, RemoveIfScript, arguments, null, token).ConfigureAwait(false);
        }
        finally
        {
            payload.Dispose();
        }
    }

    /// <summary>The life in milliseconds the script applies: '-1' when the options name none, '-2' for no expiry, '0' for a deadline that has passed.</summary>
    private string GuardedLife(HashCacheEntryOptions options)
    {
        if (options.ExpireTime is { } at)
        {
            if (at == DateTimeOffset.MaxValue)
            {
                return "-2";
            }

            // The deadline goes to the server as it is, not as a span counted here: a command that runs after the deadline then deletes the hash instead of giving it a new life.
            return RedisUtils.Sendable(at - Clock.GetUtcNow())
                ? "@" + Math.Ceiling((at - DateTimeOffset.UnixEpoch).TotalMilliseconds).ToString("F0", CultureInfo.InvariantCulture)
                : LapsedLife;
        }

        // The longest span is the no-expiry sentinel of every cache, not a finite life.
        if (options.TimeToLive == TimeSpan.MaxValue)
        {
            return "-2";
        }

        return options.TimeToLive is { } span ? Milliseconds(CacheExpiration.ThrowIfNotPositive(span)) : "-1";
    }

    private async ValueTask<StoreOutcome> RunConditionalAsync<T>(IResiliencePipeline pipeline, RedisKey redisKey, string script, RedisValue[] arguments, HashCacheEntryOptions? life, CancellationToken token)
    {
        var trace = new SendTrace();
        var operation = StartOperation<T>("ConditionalWrite");
        NoteWritten(redisKey);
        try
        {
            await EnsureConnectedAsync(pipeline, token).ConfigureAwait(false);
            await pipeline.ExecuteAsync(
                static async (s, token) =>
                {
                    token.ThrowIfCancellationRequested();

                    // The life is the time left when this attempt is sent, not when the call began. It is taken before the send is claimed, so no failure can leave a claim held.
                    var life = s.Life is { } options ? s.Self.GuardedLife(options) : null;

                    // An attempt that was sent, or whose send is not proven to have failed, is the only one this call makes: a second run of a guarded write or delete
                    // could apply it again over a hash that was recreated with the same guard. The claim is one atomic step, so callbacks that overlap cannot both send.
                    if (!s.Trace.TryClaimSend())
                    {
                        // The failure of the attempt that may have run reaches the pipeline again, so its breaker keeps counting it.
                        if (s.Trace.Ambiguous is { } earlier)
                        {
                            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(earlier);
                        }

                        return false;
                    }

                    if (life is not null)
                    {
                        s.Arguments[LifeArgument] = life;
                    }

                    try
                    {
                        return await s.Trace.AcknowledgeScriptAsync(s, static call => call.Self.Database.ScriptEvaluateAsync(call.Script, [call.Key], call.Arguments, CommandFlags.DemandMaster), GuardHeld).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is RedisException or TimeoutException && !RedisUtils.NeverRan(ex))
                    {
                        // The script may have run: another attempt could apply it twice, so no other is sent and the call ends as unknown. The failure goes on to the pipeline.
                        s.Trace.Ambiguous = ex;
                        throw;
                    }
                },
                (Self: this, Script: script, Key: redisKey, Arguments: arguments, Trace: trace, Life: life),
                false,
                token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Whatever was sent is judged by what was answered.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogRedisHashCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
        }

        var outcome = trace.Outcome();
        operation.Stop();
        operation.Track(outcome == StoreOutcome.Committed);
        return outcome;
    }
}
