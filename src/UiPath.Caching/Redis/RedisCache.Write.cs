using System.Buffers;
using UiPath.Caching.Policies;
using UiPath.Caching.Serialization;

namespace UiPath.Caching.Redis;

internal sealed partial class RedisCache
{
    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, CachePolicy? policy, CancellationToken token = default) =>
        RefreshCoreAsync<T>(cacheKey, GetExpiration(policy), token);

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        RefreshCoreAsync<T>(cacheKey, GetExpiration(expiration), token);

    public ValueTask<bool> RefreshAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        RefreshCoreAsync<T>(cacheKey, GetExpiration(expiration), token);

    public ValueTask<bool> RemoveAsync<T>(CacheKey cacheKey, CancellationToken token = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        return RemoveAsync<T>(ToRedisKey(cacheKey, token), token);
    }

    public ValueTask<bool> RemoveAsync<T>(CacheKey[] cacheKey, CancellationToken token = default) =>
        RemoveAsync<T>(Array.ConvertAll(cacheKey, k => ToRedisKey(k, token)), _tombstoneGrace, token);

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default) =>
        SetCoreAsync(cacheKey, value, PolicyDuration(policy), policy, token);

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token);

    public ValueTask<bool> SetAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? SetCoreAsync(cacheKey, value, CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : SetCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, CachePolicy? policy, CancellationToken token = default) =>
        SetCoreAsync(keyValues, PolicyDuration(policy), policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        SetCoreAsync(keyValues, CallerDuration(expiration), policy, token);

    public ValueTask<bool> SetAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? SetCoreAsync(keyValues, CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : SetCoreAsync(keyValues, CallerDuration(expiration), policy, token);

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, CachePolicy? policy, CancellationToken token = default) =>
        TryAddCoreAsync(cacheKey, value, PolicyDuration(policy), policy, token);

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, TimeSpan expiration, CachePolicy? policy, CancellationToken token = default) =>
        TryAddCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token);

    public ValueTask<bool> TryAddAsync<T>(CacheKey cacheKey, T? value, DateTimeOffset expiration, CachePolicy? policy, CancellationToken token = default) =>
        EntryMetadataEnabled
            ? TryAddCoreAsync(cacheKey, value, CallerDurationAnchored(expiration, out var anchor), policy, token, expiration, anchor)
            : TryAddCoreAsync(cacheKey, value, CallerDuration(expiration), policy, token);

    private async ValueTask<bool> RefreshCoreAsync<T>(CacheKey cacheKey, DateTimeOffset expiration, CancellationToken token)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);

        LogRefreshingKey(Logged(cacheKey, redisKey, typeof(T)), expiration);
        var ret = false;
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            if (EntryMetadataEnabled)
            {
                ret = await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return s.Self.ExpireFrameAwareAsync(s.Key, s.Expiration);
                },
                (Self: this, Key: redisKey, Expiration: expiration),
                default,
                token).ConfigureAwait(false);
            }
            else if (expiration == DateTimeOffset.MaxValue)
            {
                ret = await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return !s.Self._readsTombstones ? s.Self.Database.KeyPersistAsync(s.Key, s.Self.RefreshFlags).AsValueTask() : s.Self.PersistUnlessTombstoneAsync(s.Key);
                },
                (Self: this, Key: redisKey),
                default,
                token).ConfigureAwait(false);
            }
            else
            {
                ret = await _write.ExecuteAsync(static (s, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return !s.Self._readsTombstones ? s.Self.Database.KeyExpireAsync(s.Key, s.Self.LifeLeft(s.Expiration), s.Self.RefreshFlags).AsValueTask() : s.Self.ExpireUnlessTombstoneAsync(s.Key, s.Expiration);
                },
                (Self: this, Key: redisKey, Expiration: expiration),
                default,
                token).ConfigureAwait(false);
            }
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    private ValueTask<bool> SetCoreAsync<T>(CacheKey cacheKey, T? value, TimeSpan? duration, CachePolicy? policy, CancellationToken token, DateTimeOffset? until = null, WriteAnchor anchor = default, EntryValidators? validators = null)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true);
        var frame = FrameFor(policy, validators);
        if (!frame.IsNone)
        {
            frame = frame with { Until = until, Anchor = anchor };
            return format.IsDefault
                ? SetFramedAsync(cacheKey, redisKey, value, duration.GetValueOrDefault(), new FramedFormat<PlainFormat>(default, frame), token)
                : SetFramedAsync(cacheKey, redisKey, value, duration.GetValueOrDefault(), new FramedFormat<ValueFormat>(format, frame), token);
        }

        var lifetime = duration ?? CallerDuration(until!.Value);
        return format.IsDefault
            ? SetInternalAsync(cacheKey, redisKey, value, lifetime, default(PlainFormat), token)
            : SetInternalAsync(cacheKey, redisKey, value, lifetime, format, token);
    }

    private ValueTask<bool> SetCoreAsync<T>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan duration, CachePolicy? policy, CancellationToken token, DateTimeOffset? until = null, WriteAnchor anchor = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var format = FormatFor(policy, forWrite: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            // A many-key write asks the gate once for the batch.
            frame = frame with { Until = until, Anchor = anchor };
            return format.IsDefault
                ? SetInternalAsync(keyValues, duration, new FramedFormat<PlainFormat>(default, frame), token)
                : SetInternalAsync(keyValues, duration, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? SetInternalAsync(keyValues, duration, default(PlainFormat), token)
            : SetInternalAsync(keyValues, duration, format, token);
    }

    private ValueTask<bool> TryAddCoreAsync<T>(CacheKey cacheKey, T? value, TimeSpan duration, CachePolicy? policy, CancellationToken token, DateTimeOffset? until = null, WriteAnchor anchor = default)
    {
        NotCacheableException.ThrowIfNotCacheable<T>();
        var redisKey = ToRedisKey(cacheKey, token);
        var format = FormatFor(policy, forWrite: true);
        var frame = FrameFor(policy);
        if (!frame.IsNone)
        {
            frame = frame with { Until = until, Anchor = anchor };
            return format.IsDefault
                ? TryAddInternalAsync(cacheKey, redisKey, value, duration, new FramedFormat<PlainFormat>(default, frame), token)
                : TryAddInternalAsync(cacheKey, redisKey, value, duration, new FramedFormat<ValueFormat>(format, frame), token);
        }

        return format.IsDefault
            ? TryAddInternalAsync(cacheKey, redisKey, value, duration, default(PlainFormat), token)
            : TryAddInternalAsync(cacheKey, redisKey, value, duration, format, token);
    }

    /// <summary>Borrowed memory is safe here because every write awaits its command and the connection copies the value while writing it; pooled memory goes back only then.</summary>
    private (RedisValue Value, SerializedPayload Payload) SerializeValue<T, TFormat>(T? value, TFormat format)
        where TFormat : struct, IValueFormat
    {
        // Only a value serializer and the built-in JSON serializer write into a buffer of ours. Memory another serializer lends has no room, so none is measured for it.
        var roomy = !NeverFramed<TFormat>() && (format.Writer is not null || _defaultProxy is not null);
        var headRoom = roomy ? EntryFrame.MaxHeadLength(format.Frame) : 0;
        if (format.Writer is { } writer)
        {
            if (SerializerMetricsOn)
            {
                TrackSerializer(Metrics.SerializerWrite, _valueSerializers.NameOf(writer), Name);
            }

            var headered = SerializedPayload.Serialize(writer, _valueSerializers.FormatIdsOf(writer).Span, value!, headRoom);
            return (headered.Memory, headered);
        }

        TrackJsonWrite(format);
        if (_memorySerializer is { } memory)
        {
            var payload = SerializedPayload.Serialize(memory, value, headRoom);
            return (payload.Memory, payload);
        }
        return (_serializer.Serialize(value), default);
    }

    private async ValueTask<bool> SetInternalAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, TimeSpan expiration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return false;
        }

        var since = Clock.GetTimestamp();
        NoteWritten(redisKey);
        var operation = StartOperation<T>(nameof(SetAsync));
        try
        {
            // The framed branch frames a cached null with an empty inner value, so it goes the way of a value.
            if (IsDefault(value) && (NeverFramed<TFormat>() || !_cacheNullValues || expiration <= TimeSpan.Zero))
            {
                if (_cacheNullValues && expiration > TimeSpan.Zero)
                {
                    ret = await _write.ExecuteAsync(static (s, token) =>
                    {
                        token.ThrowIfCancellationRequested();
                        return s.Self.SetNullOnceAsync(s.Key, s.Life);
                    },
                    (Self: this, Key: redisKey, Life: new SendLife(expiration, since)),
                    default,
                    token).ConfigureAwait(false);
                }
                else
                {
                    // False when the removal failed or the pipeline gave it up, as an open breaker does: the old value is still there.
                    ret = await RemoveAsync<T>(redisKey, token).ConfigureAwait(false);
                }
            }
            else
            {
                var (serialized, payload) = IsDefault(value) ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
                using (payload)
                {
                    if (!NeverFramed<TFormat>())
                    {
                        (serialized, expiration) = Framed(serialized, expiration, format.Frame, payload.HeadRoom);
                    }

                    ret = await SetSerializedAsync<TFormat>(redisKey, serialized, new SendLife(expiration, since), token).ConfigureAwait(false);
                }
            }
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    private async ValueTask<bool> SetInternalAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, TimeSpan expiration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();
        var redisKeys = Array.ConvertAll(keyValues, kv => ToRedisKey(kv.Key, token));
        NoteWritten(redisKeys);

        if (!IsConnected)
        {
            return false;
        }

        // A framed instant takes its life left from its anchor, so only a relative life needs the time of the call.
        var since = format.Frame.Until is null ? Clock.GetTimestamp() : 0;
        var operation = StartOperation<T>(nameof(SetAsync));
        var payloads = new SerializedPayload[keyValues.Length];
        try
        {
            await EnsureConnectedAsync(_write, token).ConfigureAwait(false);

            // One stamp check for the whole batch, not one for each slot or key.
            var stamp = NeverFramed<TFormat>() ? 0 : StampFor(format.Frame, default);
            var committed = await PerSlotAsync(
                SlotGroups(redisKeys, _logger),
                (Self: this, KeyValues: keyValues, Keys: redisKeys, Payloads: payloads, Life: new SendLife(expiration, since), Format: format, Stamp: stamp, Token: token),
                static (s, group) => s.Self.SetSlotAsync(s.KeyValues, s.Keys, s.Payloads, group, s.Life, s.Format, s.Stamp, s.Token),
                false,
                LogRedisCacheException).ConfigureAwait(false);
            ret = Array.TrueForAll(committed, static c => c);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            foreach (var payload in payloads)
            {
                payload.Dispose();
            }
            NoteWritten(redisKeys);
            operation.Track(ret, keyValues.Length);
        }

        return ret;
    }

    /// <summary>One attempt to store a cached null with the life left now; nothing is sent once that life has run out.</summary>
    private ValueTask<bool> SetNullOnceAsync(RedisKey key, SendLife life) =>
        life.Left(Clock) is var left && RedisUtils.Sendable(left)
            ? Database.StringSetAsync(key, RedisValue.EmptyString, left, When.Always, CommandFlags.DemandMaster).AsValueTask()
            : new ValueTask<bool>(false);

    private ValueTask<bool> SetSerializedAsync<TFormat>(RedisKey redisKey, RedisValue serialized, SendLife life, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            var left = s.Life.Left(s.Self.Clock);
            var (bytes, ttl) = NeverFramed<TFormat>() ? (s.Serialized, left) : s.Self.SendForm(s.Serialized, left);
            return RedisUtils.Sendable(ttl)
                ? s.Self.Database.StringSetAsync(s.Key, bytes, ttl, When.Always, CommandFlags.DemandMaster).AsValueTask()
                : new ValueTask<bool>(false);
        },
        (Self: this, Key: redisKey, Serialized: serialized, Life: life),
        default,
        token);

    /// <summary>One slot of a batch set; the plain slot serializes into <paramref name="payloads"/>, which the caller disposes.</summary>
    private ValueTask<bool> SetSlotAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, RedisKey[] redisKeys, SerializedPayload[] payloads, int[] group, SendLife life, TFormat format, long stamp, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        NeverFramed<TFormat>()
            ? SetPlainSlotAsync(keyValues, redisKeys, payloads, group, life, format, token)
            : SetSlotFramedAsync(keyValues, redisKeys, payloads, group, life, format, stamp, token);

    /// <summary>The plain slot. The values are serialized once, outside the pipeline, so a value that cannot be serialized is no Redis failure. Each attempt builds its own transaction, since a transaction runs once.</summary>
    [AsyncMethodBuilder(typeof(Pooled<>))]
    private async ValueTask<bool> SetPlainSlotAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, RedisKey[] redisKeys, SerializedPayload[] payloads, int[] group, SendLife life, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var stored = ArrayPool<RedisValue>.Shared.Rent(group.Length);
        try
        {
            for (var g = 0; g < group.Length; g++)
            {
                var i = group[g];
                var value = keyValues[i].Value;
                if (IsDefault(value))
                {
                    // A cached null is stored as the empty value; any other null removes the key.
                    stored[g] = _cacheNullValues && life.Life > TimeSpan.Zero ? RedisValue.EmptyString : RedisValue.Null;
                    continue;
                }

                (stored[g], payloads[i]) = SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(keyValues[i].Key, redisKeys[i], typeof(T)), stored[g]);
            }

            return await WriteForSlot(stored.AsSpan(0, group.Length)).ExecuteAsync(
                static (s, token) => s.Self.CommitPlainSlotOnceAsync(s.Keys, s.Group, s.Stored, s.Life, token),
                (Self: this, Keys: redisKeys, Group: group, Stored: stored, Life: life),
                default,
                token).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<RedisValue>.Shared.Return(stored, clearArray: true);
        }
    }

    /// <summary>The pipeline of one slot of a batch set. Null bytes mark a key the slot removes, and a slot that removes one is sent whole on an open circuit too, since its transaction is one command.</summary>
    private IResiliencePipeline WriteForSlot(ReadOnlySpan<RedisValue> stored)
    {
        foreach (var value in stored)
        {
            if (value.IsNull)
            {
                return _remove;
            }
        }

        return _write;
    }

    /// <summary>One attempt of a plain slot with the life left now. A key whose value is not stored is removed in any case, as a single set removes it; the values are set only while that life can be sent.</summary>
    private ValueTask<bool> CommitPlainSlotOnceAsync(RedisKey[] keys, int[] group, RedisValue[] stored, SendLife life, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var left = life.Left(Clock);
        var sendable = RedisUtils.Sendable(left);
        ITransaction? transaction = null;
        var lapsed = false;
        for (var g = 0; g < group.Length; g++)
        {
            var key = keys[group[g]];
            if (stored[g].IsNull)
            {
                QueueRemove(transaction ??= Database.CreateTransaction(asyncState: null), key);
            }
            else if (sendable)
            {
                (transaction ??= Database.CreateTransaction(asyncState: null)).StringSetAsync(key, stored[g], left, When.Always, CommandFlags.DemandMaster).Forget();
            }
            else
            {
                lapsed = true;
            }
        }

        if (transaction is null)
        {
            return new ValueTask<bool>(false);
        }

        return lapsed ? RedisUtils.ExecuteLapsedAsync(transaction) : transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
    }

    /// <summary>The framed slot: the bytes are built once, and each attempt builds its transaction inside the callback from them, with one gate answer and, for an instant, one remainder.</summary>
    private ValueTask<bool> SetSlotFramedAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, RedisKey[] redisKeys, SerializedPayload[] payloads, int[] group, SendLife life, TFormat format, long stamp, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        var expiration = life.Life;
        var spec = format.Frame;
        var keys = new RedisKey[group.Length];
        var stored = new RedisValue[group.Length];
        var lives = new TimeSpan[group.Length];

        for (var j = 0; j < group.Length; j++)
        {
            var i = group[j];
            keys[j] = redisKeys[i];
            var value = keyValues[i].Value;
            RedisValue serialized;
            var headRoom = 0;
            if (IsDefault(value))
            {
                if (!_cacheNullValues || expiration <= TimeSpan.Zero)
                {
                    // Null bytes mark a key the transaction removes.
                    stored[j] = RedisValue.Null;
                    continue;
                }

                serialized = RedisValue.EmptyString;
            }
            else
            {
                (serialized, payloads[i]) = SerializeValue(value, format);
                headRoom = payloads[i].HeadRoom;
                _auditKeySize?.Invoke(Logged(keyValues[i].Key, redisKeys[i], typeof(T)), serialized);
            }

            (stored[j], lives[j]) = spec.Until is { } until ? (FramedUntilWith(serialized, until, spec, stamp, headRoom).Stored, default) : FramedWith(serialized, expiration, spec, stamp, headRoom);
        }

        return CommitFramedSlotAsync(keys, stored, lives, spec, life, token);
    }

    /// <summary>Each attempt sends the life left at that attempt: an instant's remainder through its anchor, or each relative life less the time since the call.</summary>
    private ValueTask<bool> CommitFramedSlotAsync(RedisKey[] keys, RedisValue[] stored, TimeSpan[] lives, FrameSpec spec, SendLife life, CancellationToken token) =>
        WriteForSlot(stored).ExecuteAsync(
            static (s, token) => s.CommitOnceAsync(token),
            new FramedSlot(this, keys, stored, lives, spec.Until, spec.Anchor, life),
            default,
            token);

    /// <summary><c>SET key value EX … NX</c> in one round-trip: Redis decides, so no probe precedes the write. Safe to retry: an attempt whose reply was lost is refused by the key it just wrote, and reports the same <c>false</c> the exception would have.</summary>
    private async ValueTask<bool> TryAddInternalAsync<T, TFormat>(CacheKey cacheKey, RedisKey redisKey, T? value, TimeSpan expiration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();

        if (!IsConnected)
        {
            return false;
        }

        var operation = StartOperation<T>(nameof(TryAddAsync));
        try
        {
            var isNull = IsDefault(value);
            var since = Clock.GetTimestamp();
            if (expiration <= TimeSpan.Zero)
            {
                LogTryAddSkippedExpiredEntry(Logged(cacheKey, redisKey, typeof(T)), expiration);
            }
            else if (isNull && !_cacheNullValues)
            {
                LogTryAddSkippedUnrepresentableValue(Logged(cacheKey, redisKey, typeof(T)));
            }
            else
            {
                NoteWritten(redisKey);
                var (serialized, payload) = isNull ? (RedisValue.EmptyString, default(SerializedPayload)) : SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(cacheKey, redisKey, typeof(T)), serialized);
                using (payload)
                {
                    if (!NeverFramed<TFormat>())
                    {
                        (serialized, expiration) = format.Frame.Until is { } until ? (FramedUntil(serialized, until, format.Frame, payload.HeadRoom).Stored, expiration) : Framed(serialized, expiration, format.Frame, payload.HeadRoom);
                    }

                    ret = await TryAddSerializedAsync(redisKey, serialized, new SendLife(expiration, since), format, token).ConfigureAwait(false);
                }
            }
            operation.Stop();
        }
        // false would claim someone else owns the key, which a cancelled call never established.
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    private ValueTask<bool> TryAddSerializedAsync<TFormat>(RedisKey redisKey, RedisValue serialized, SendLife life, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (EntryMetadataEnabled)
        {
            return _atMostOnceWrite.ExecuteAsync(static (s, token) => s.Self.AddOverExpiredFrameAsync(s.Key, s.Serialized, s.Life, s.Format, token),
                (Self: this, Key: redisKey, Serialized: serialized, Life: life, Format: format),
                default,
                token);
        }

        // A frame needs EntryMetadataEnabled (FrameFor), so the add below only ever stores bare bytes.
        return _atMostOnceWrite.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            if (s.Life.Left(s.Self.Clock) is var left && !RedisUtils.Sendable(left))
            {
                return new ValueTask<bool>(false);
            }

            return !s.Self._readsTombstones
                ? s.Self.Database.StringSetAsync(s.Key, s.Serialized, left, When.NotExists, CommandFlags.DemandMaster).AsValueTask()
                : s.Self.AddOverTombstoneAsync(s.Key, s.Serialized, left);
        },
        (Self: this, Key: redisKey, Serialized: serialized, Life: life),
        default,
        token);
    }

    private async ValueTask<bool> RemoveAsync<T>(RedisKey redisKey, CancellationToken token)
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            ret = await _remove.ExecuteAsync(static async (s, token) =>
            {
                token.ThrowIfCancellationRequested();
                await s.Self.RemoveKeyAsync(s.Key).ConfigureAwait(false);
                return true;
            },
            (Self: this, Key: redisKey),
            default,
            token).ConfigureAwait(false);
            operation.Stop();
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret);
        }

        return ret;
    }

    private async ValueTask<bool> RemoveAsync<T>(RedisKey[] redisKey, TimeSpan? grace, CancellationToken token)
    {
        bool ret = default;
        token.ThrowIfCancellationRequested();
        NoteWritten(redisKey);
        var operation = StartOperation<T>();
        try
        {
            await EnsureConnectedAsync(_remove, token).ConfigureAwait(false);
            var responses = await PerSlotAsync(
                SlotGroups(redisKey, _logger),
                (Self: this, Keys: redisKey, Grace: grace, Token: token),
                static (s, group) => s.Self._remove.ExecuteAsync(static (r, token) =>
                {
                    token.ThrowIfCancellationRequested();
                    return r.Self.RemoveKeysAsync(r.Keys, r.Grace).AsValueTask();
                },
                (s.Self, Keys: Pick(s.Keys, group), s.Grace),
                -1L,
                s.Token),
                -1L,
                LogRedisCacheException).ConfigureAwait(false);
            operation.Stop();
            ret = Array.TrueForAll(responses, static r => r > -1);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            operation.Cancel();
            throw;
        }
        catch (Exception ex)
        {
            operation.Stop();
            LogRedisCacheException(ex);
        }
        finally
        {
            NoteWritten(redisKey);
            operation.Track(ret, redisKey.Length);
        }

        return ret;
    }
    /// <summary>The keys of one framed slot, ready to send, with the deadline of the call.</summary>
    private readonly record struct FramedSlot(RedisCache Self, RedisKey[] Keys, RedisValue[] Stored, TimeSpan[] Lives, DateTimeOffset? Until, WriteAnchor Anchor, SendLife Life)
    {
        /// <summary>One attempt: the life left now. The removes always go; a key whose TTL is under 1 ms is not set, and the attempt then reports false.</summary>
        public ValueTask<bool> CommitOnceAsync(CancellationToken token)
        {
            token.ThrowIfCancellationRequested();
            var left = Until is { } until ? Anchor.Left(Self.Clock, until) : Life.Left(Self.Clock);
            ITransaction? transaction = null;
            var lapsed = Queue(ref transaction, left, Self.GateNow());
            if (transaction is null)
            {
                return new ValueTask<bool>(false);
            }

            return lapsed ? RedisUtils.ExecuteLapsedAsync(transaction) : transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
        }

        /// <summary>Queues every remove and every set whose TTL is 1 ms or more, creating the transaction at the first command; true when a set was left out.</summary>
        private bool Queue(ref ITransaction? transaction, TimeSpan left, SendGate open)
        {
            var lapsed = false;
            for (var j = 0; j < Keys.Length; j++)
            {
                if (Stored[j].IsNull)
                {
                    Self.QueueRemove(transaction ??= Self.Database.CreateTransaction(asyncState: null), Keys[j]);
                    continue;
                }

                if (left <= TimeSpan.Zero)
                {
                    lapsed = true;
                    continue;
                }

                var (bytes, ttl) = Until is null ? SendForm(Stored[j], SendLife.Less(Lives[j], Life.Spent(left)), open) : SendFormFor(Stored[j], left, open);
                if (!RedisUtils.Sendable(ttl))
                {
                    lapsed = true;
                    continue;
                }

                (transaction ??= Self.Database.CreateTransaction(asyncState: null)).StringSetAsync(Keys[j], bytes, ttl, When.Always, CommandFlags.DemandMaster).Forget();
            }

            return lapsed;
        }
    }
}
