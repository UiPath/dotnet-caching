using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisHashCache
{
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private static async ValueTask<bool> ReadHashEntryOnceAsync(RedisHashCache self, RedisKey key, HashEntryReadSlot read, bool atomic)
    {
        if (atomic)
        {
            var transaction = self.Database.CreateTransaction();
            var snapshotEntries = transaction.HashGetAllAsync(key, CommandFlags.DemandMaster);
            var snapshotTimeToLive = transaction.KeyTimeToLiveAsync(key, CommandFlags.DemandMaster);
            if (!await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false))
            {
                throw new InvalidOperationException("The read transaction was not committed");
            }

            read.TrySet(await snapshotEntries.ConfigureAwait(false), self.Clock.ToDateTimeOffset(await snapshotTimeToLive.ConfigureAwait(false)));
            return true;
        }

        if (self.LargeHashMark(key) && await self.TryReadScriptAsync(ReadWithExpirationScript, [key], self._logReadScriptUnavailable, self._pagedReadLimitArg).ConfigureAwait(false) is { } reply)
        {
            var (scriptEntries, scriptExpiration) = await self.ParseReplyAsync(key, reply).ConfigureAwait(false);
            read.TrySet(scriptEntries, scriptExpiration);
            return true;
        }

        // A PTTL with an HGETALL in one round trip: a script costs the server a second copy of every field. Not atomic, so the PTTL goes
        // first: a key that expires between them is a miss, and one that is written between them has more time left than was read.
        var flags = self.ReadFlagsFor(key);
        var expireTimeToLiveTask = self.Database.KeyTimeToLiveAsync(key, flags);
        var hashEntriesTask = self.Database.HashGetAllAsync(key, flags);
        try
        {
            var expiration = self.Clock.ToDateTimeOffset(await expireTimeToLiveTask.ConfigureAwait(false));
            var entries = await hashEntriesTask.ConfigureAwait(false);
            self.NoteSize(key, entries.Length);
            read.TrySet(entries, expiration);
        }
        catch
        {
            hashEntriesTask.Forget();
            expireTimeToLiveTask.Forget();
            throw;
        }

        return true;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<T?> GetInnerAsync<T, TFormat>(CacheKey cacheKey, string field, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var redisKey = ToRedisKey(cacheKey, token);
        if (!IsConnected)
        {
            return default;
        }
        T? ret = default;
        bool found = false;
        var operation = StartOperation<T>(nameof(GetAsync));
        try
        {
            var value = await _read.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.Database.HashGetAsync(s.Key, s.Field, s.Self.ReadFlagsFor(s.Key)).AsValueTask();
            },
            (Self: this, Key: redisKey, Field: field),
            RedisValue.Null,
            token).ConfigureAwait(false);
            var unreadable = 0;
            FieldRewrites? rewrites = null;
            ret = DeserializeField<T?>(field, value, format.Readable, ref unreadable, ref rewrites);
            found = unreadable == 0 && IsCacheHit(value);
            if (unreadable == 0)
            {
                OfferRewrites<T>(redisKey, rewrites);
            }

            TrackUnreadableRead(unreadable);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            TrackRead(operation, found, redisKey);
        }

        return ret;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<IDictionary<string, T?>> GetInnerAsync<T, TFormat>(CacheKey cacheKey, string[] fields, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (fields == null || fields.Length == 0)
        {
            return await GetInnerAsync<T, TFormat>(cacheKey, format, token);
        }

        HashFields.ValidateFieldsForRead(fields);
        var redisKey = ToRedisKey(cacheKey, token);

        IDictionary<string, T?> ret = Empty<T?>();
        if (!IsConnected)
        {
            return ret;
        }
        var operation = StartOperation<T>(nameof(GetInnerAsync));
        bool found = false;
        try
        {
            var values = await _read.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.HashGetFieldsAsync(s.Key, s.Fields);
            },
            (Self: this, Key: redisKey, Fields: fields),
            [],
            token).ConfigureAwait(false);
            if (HasNamedFields(values, fields.Length, NamedFieldsPerCommand))
            {
                var unreadable = 0;
                var dict = new Dictionary<string, T?>(fields.Length);
                var anyPresent = false;
                FieldRewrites? rewrites = null;
                for (var i = 0; i < fields.Length; i++)
                {
                    var v = values[i];
                    dict.Add(fields[i], DeserializeField<T?>(fields[i], v, format.Readable, ref unreadable, ref rewrites));
                    anyPresent |= IsCacheHit(v);
                }

                if (unreadable == 0)
                {
                    ret = dict;
                    found = anyPresent;
                    OfferRewrites<T>(redisKey, rewrites);
                }

                TrackUnreadableRead(unreadable);
            }
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            TrackRead(operation, found, redisKey);
        }

        return ret;
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<IDictionary<string, T?>> GetInnerAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var redisKey = ToRedisKey(cacheKey, token);
        IDictionary<string, T?> ret = Empty<T?>();

        if (!IsConnected)
        {
            return ret;
        }

        var operation = StartOperation<T>(nameof(GetInnerAsync));
        bool found = false;
        try
        {
            var hashEntries = await _read.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.ReadAllEntriesAsync(s.Key);
            },
            (Self: this, Key: redisKey),
            [],
            token).ConfigureAwait(false);
            if (hashEntries.Length > 0)
            {
                var unreadable = 0;
                FieldRewrites? rewrites = null;
                (ret, found, _) = ReadFields<T>(hashEntries, format.Readable, ref unreadable, ref rewrites);
                if (unreadable == 0)
                {
                    OfferRewrites<T>(redisKey, rewrites);
                }

                TrackUnreadableRead(unreadable);
            }
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            TrackRead(operation, found, redisKey);
        }

        return ret;
    }

    private ValueTask<(bool Found, IDictionary<string, T?> Values, bool RequiresKeyReplace)> GetInnerWithFoundAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token)
    {
        var format = FormatFor(policy, forWrite: false);
        return format.Sniff ? GetInnerWithFoundAsync<T, ValueFormat>(cacheKey, format, token) : GetInnerWithFoundAsync<T, PlainFormat>(cacheKey, default, token);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<(bool Found, IDictionary<string, T?> Values, bool RequiresKeyReplace)> GetInnerWithFoundAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var redisKey = ToRedisKey(cacheKey, token);
        if (!IsConnected)
        {
            return (false, Empty<T?>(), false);
        }

        var operation = StartOperation<T>(nameof(GetOrAddAsync));
        bool found = false;
        bool tagged = false;
        var unreadable = 0;
        IDictionary<string, T?> ret = Empty<T?>();
        try
        {
            var hashEntries = await _read.ExecuteAsync(static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return s.Self.ReadAllEntriesAsync(s.Key);
            },
            (Self: this, Key: redisKey),
            [],
            token).ConfigureAwait(false);

            if (hashEntries.Length == 0)
            {
                operation.Stop();
                return (false, ret, false);
            }

            FieldRewrites? rewrites = null;
            (ret, found, tagged) = ReadFields<T>(hashEntries, format.Readable, ref unreadable, ref rewrites);
            if (unreadable == 0)
            {
                OfferRewrites<T>(redisKey, rewrites);
            }

            TrackUnreadableRead(unreadable);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (format.Handles(ex))
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            TrackRead(operation, found, redisKey);
        }

        return (found, ret, tagged || unreadable != 0);
    }

    private async ValueTask<bool> RemoveIfUnreadableCoreAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var redisKey = ToRedisKey(cacheKey, token);
        await EnsureConnectedAsync(_atMostOnceRemove, token).ConfigureAwait(false);
        var read = await _write.ExecuteAsync(
            static async ValueTask<HashEntry[]?> (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                return await s.Self.Database.HashGetAllAsync(s.Key, CommandFlags.DemandMaster).ConfigureAwait(false);
            },
            (Self: this, Key: redisKey),
            default,
            token).ConfigureAwait(false);
        if (read is not { Length: > 0 } entries)
        {
            return false;
        }

        var unreadable = 0;
        ParseCacheEntry<T>(redisKey, entries, null, format.Readable, ref unreadable, out var tagged);
        if (unreadable == 0 && !tagged)
        {
            return false;
        }

        // Only the hash that was read: a field a peer wrote since leaves the key to it. Each attempt builds its own transaction, since a transaction runs once.
        // Not repeated once it may have run: a second run would delete a hash that a peer has recreated with the same fields, or answer that nothing was removed.
        return await _atMostOnceRemove.ExecuteAsync(
            static (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                var transaction = s.Self.Database.CreateTransaction();
                transaction.AddCondition(Condition.HashLengthEqual(s.Key, s.Entries.Length));
                foreach (var entry in s.Entries)
                {
                    transaction.AddCondition(Condition.HashEqual(s.Key, entry.Name, entry.Value));
                }

                transaction.KeyDeleteAsync(s.Key, CommandFlags.DemandMaster).Forget();
                return transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
            },
            (Self: this, Key: redisKey, Entries: entries),
            default,
            token).ConfigureAwait(false);
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<IDictionary<string, T?>>> GetInnerCacheEntryAsync<T, TFormat>(CacheKey cacheKey, TFormat format, CancellationToken token, bool atomic = false)
        where TFormat : struct, IValueFormat
    {
        if (!IsConnected)
        {
            return atomic ? throw new InvalidOperationException("The cache is not connected") : Unanswered<T>();
        }

        ICacheEntry<IDictionary<string, T?>>? ret = null;
        var redisKey = ToRedisKey(cacheKey, token);
        var operation = StartOperation<T>(nameof(GetInnerCacheEntryAsync));
        try
        {
            ret = await GetCacheEntryForKeyAsync<T?, TFormat>(redisKey, format, token, atomic).ConfigureAwait(false);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex) when (!atomic && format.Handles(ex))
        {
            operation.Stop();
            LogRedisHashCacheException(ex);
        }
        finally
        {
            TrackRead(operation, ret?.Found == true, redisKey);
        }

        return ret ?? Unanswered<T>();
    }

    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<ICacheEntry<IDictionary<string, T?>>> GetCacheEntryForKeyAsync<T, TFormat>(RedisKey redisKey, TFormat format, CancellationToken token, bool atomic = false)
        where TFormat : struct, IValueFormat
    {
        token.ThrowIfCancellationRequested();
        // Per attempt, since a retry cannot re-run a drained transaction; one holder so the pipeline stays bool.
        var read = new HashEntryReadSlot();
        var committed = await _read.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            s.Read.Ran = true;
            return ReadHashEntryOnceAsync(s.Self, s.Key, s.Read, s.Atomic);
        },
        (Self: this, Key: redisKey, Read: read, Atomic: atomic),
        default,
        token).ConfigureAwait(false);
        if (!committed && !read.Ran && !atomic)
        {
            // The pipeline gave the call up, as an open breaker does: a miss, with no failure to throw and log for each one.
            return Unanswered<T>();
        }

        if (!committed || !read.TryGet(out var entries, out var expiration))
        {
            throw new InvalidOperationException("Unable to read from redis");
        }

        var unreadable = 0;
        ICacheEntry<IDictionary<string, T?>> entry;
        bool tagged;
        try
        {
            entry = ParseCacheEntry<T>(redisKey, entries, expiration, format.Readable, ref unreadable, out tagged);
        }
        catch (Exception ex) when (!atomic && format.Handles(ex))
        {
            LogRedisHashCacheException(ex);
            return new UndecodedEntry<IDictionary<string, T?>>(Default<T>());
        }

        if (!tagged)
        {
            TrackUnreadableRead(unreadable);
        }

        // The layered fill must replace the whole hash when it cannot read the stored contents.
        return tagged || unreadable != 0 ? new UnreadableEntry<IDictionary<string, T?>>(entry) : entry;
    }

    private sealed class HashEntryReadSlot
    {
        private int _state;
        private HashEntry[]? _entries;
        private DateTimeOffset? _expiration;

        /// <summary>An attempt started. False after the call, the pipeline gave it up without one.</summary>
        public bool Ran { get; set; }

        public void TrySet(HashEntry[] entries, DateTimeOffset? expiration)
        {
            if (Interlocked.CompareExchange(ref _state, 1, 0) == 0)
            {
                _entries = entries;
                _expiration = expiration;
                Volatile.Write(ref _state, 2);
            }
        }

        public bool TryGet([NotNullWhen(true)] out HashEntry[]? entries, out DateTimeOffset? expiration)
        {
            if (Volatile.Read(ref _state) == 2)
            {
                entries = _entries!;
                expiration = _expiration;
                return true;
            }

            entries = null;
            expiration = null;
            return false;
        }
    }
}
