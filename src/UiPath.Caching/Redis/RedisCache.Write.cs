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

    public ValueTask<bool> RemoveAsync<T>(CacheKey[] cacheKey, CancellationToken token = default)
    {
        return RemoveAsync<T>(Array.ConvertAll(cacheKey, k => ToRedisKey(k, token)), _tombstoneGrace, token);
    }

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
                    return s.Self.ExpireFrameAwareAsync(s.Key, s.Expiration == DateTimeOffset.MaxValue ? null : s.Expiration.UtcDateTime);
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
                    return !s.Self._readsTombstones ? s.Self.Database.KeyExpireAsync(s.Key, s.Expiration.UtcDateTime, s.Self.RefreshFlags).AsValueTask() : s.Self.ExpireUnlessTombstoneAsync(s.Key, s.Expiration.UtcDateTime);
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
    /// <remarks>A format that frames gets the room of its longest head before the value, so the frame is completed there instead of in a copy.</remarks>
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
                        return s.Self.Database.StringSetAsync(s.Key, RedisValue.EmptyString, s.Expiration, When.Always, CommandFlags.DemandMaster).AsValueTask();
                    },
                    (Self: this, Key: redisKey, Expiration: expiration),
                    default,
                    token).ConfigureAwait(false);
                }
                else
                {
                    await RemoveAsync<T>(redisKey, token).ConfigureAwait(false);
                    ret = true;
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

                    ret = await SetSerializedAsync<TFormat>(redisKey, serialized, expiration, token).ConfigureAwait(false);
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

        var operation = StartOperation<T>(nameof(SetAsync));
        var payloads = new SerializedPayload[keyValues.Length];
        try
        {
            await EnsureConnectedAsync(_write, token).ConfigureAwait(false);

            // One stamp check for the whole batch, not one for each slot or key.
            var stamp = NeverFramed<TFormat>() ? 0 : StampFor(format.Frame, default);
            var committed = await PerSlotAsync(
                SlotGroups(redisKeys, _logger),
                (Self: this, KeyValues: keyValues, Keys: redisKeys, Payloads: payloads, Expiration: expiration, Format: format, Stamp: stamp, Token: token),
                static (s, group) => s.Self.SetSlotAsync(s.KeyValues, s.Keys, s.Payloads, group, s.Expiration, s.Format, s.Stamp, s.Token),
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

    private ValueTask<bool> SetSerializedAsync<TFormat>(RedisKey redisKey, RedisValue serialized, TimeSpan expiration, CancellationToken token)
        where TFormat : struct, IValueFormat =>
        _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            var (bytes, life) = NeverFramed<TFormat>() ? (s.Serialized, s.Expiration) : s.Self.SendForm(s.Serialized, s.Expiration);
            return s.Self.Database.StringSetAsync(s.Key, bytes, life, When.Always, CommandFlags.DemandMaster).AsValueTask();
        },
        (Self: this, Key: redisKey, Serialized: serialized, Expiration: expiration),
        default,
        token);

    /// <summary>One transaction for the keys of one slot; it serializes into <paramref name="payloads"/>, which the caller disposes.</summary>
    private ValueTask<bool> SetSlotAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, RedisKey[] redisKeys, SerializedPayload[] payloads, int[] group, TimeSpan expiration, TFormat format, long stamp, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (!NeverFramed<TFormat>())
        {
            return SetSlotFramedAsync(keyValues, redisKeys, payloads, group, expiration, format, stamp, token);
        }

        var transaction = Database.CreateTransaction(asyncState: null);
        foreach (var i in group)
        {
            var redisKey = redisKeys[i];
            var value = keyValues[i].Value;
            if (IsDefault(value))
            {
                if (_cacheNullValues && expiration > TimeSpan.Zero)
                {
                    transaction.StringSetAsync(redisKey, RedisValue.EmptyString, expiration, When.Always, CommandFlags.DemandMaster).Forget();
                }
                else
                {
                    QueueRemove(transaction, redisKey);
                }
            }
            else
            {
                (var serialized, payloads[i]) = SerializeValue(value, format);
                _auditKeySize?.Invoke(Logged(keyValues[i].Key, redisKey, typeof(T)), serialized);
                transaction.StringSetAsync(redisKey, serialized, expiration, When.Always, CommandFlags.DemandMaster).Forget();
            }
        }

        return _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return s.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
        },
        transaction,
        default,
        token);
    }

    /// <summary>The framed slot: the bytes are built once, and each attempt builds its transaction inside the callback from them, with one gate answer and, for an instant, one remainder.</summary>
    private ValueTask<bool> SetSlotFramedAsync<T, TFormat>(KeyValuePair<CacheKey, T?>[] keyValues, RedisKey[] redisKeys, SerializedPayload[] payloads, int[] group, TimeSpan expiration, TFormat format, long stamp, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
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

        return CommitFramedSlotAsync(keys, stored, lives, spec, token);
    }

    private ValueTask<bool> CommitFramedSlotAsync(RedisKey[] keys, RedisValue[] stored, TimeSpan[] lives, FrameSpec spec, CancellationToken token) =>
        _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            var left = s.Until is { } until ? s.Anchor.Left(s.Self.Clock, until) : TimeSpan.MaxValue;
            if (left <= TimeSpan.Zero)
            {
                return new ValueTask<bool>(false);
            }

            var open = s.Self.GateNow();
            var transaction = s.Self.Database.CreateTransaction(asyncState: null);
            for (var j = 0; j < s.Keys.Length; j++)
            {
                if (s.Stored[j].IsNull)
                {
                    s.Self.QueueRemove(transaction, s.Keys[j]);
                    continue;
                }

                var (bytes, life) = s.Until is null ? SendForm(s.Stored[j], s.Lives[j], open) : SendFormFor(s.Stored[j], left, open);
                transaction.StringSetAsync(s.Keys[j], bytes, life, When.Always, CommandFlags.DemandMaster).Forget();
            }

            return transaction.ExecuteAsync(CommandFlags.DemandMaster).AsValueTask();
        },
        (Self: this, Keys: keys, Stored: stored, Lives: lives, spec.Until, spec.Anchor),
        default,
        token);

    /// <summary>
    /// <c>SET key value EX … NX</c> in one round-trip: Redis decides, so no probe precedes the write.
    /// Safe to retry — an attempt whose reply was lost is refused by the key it just wrote, and
    /// reports the same <c>false</c> the exception would have.
    /// </summary>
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

                    ret = await TryAddSerializedAsync(redisKey, serialized, expiration, format, token).ConfigureAwait(false);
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

    private ValueTask<bool> TryAddSerializedAsync<TFormat>(RedisKey redisKey, RedisValue serialized, TimeSpan expiration, TFormat format, CancellationToken token)
        where TFormat : struct, IValueFormat
    {
        if (EntryMetadataEnabled)
        {
            return _write.ExecuteAsync(static (s, token) => s.Self.AddOverExpiredFrameAsync(s.Key, s.Serialized, s.Expiration, s.Format, token),
                (Self: this, Key: redisKey, Serialized: serialized, Expiration: expiration, Format: format),
                default,
                token);
        }

        // A frame needs EntryMetadataEnabled (FrameFor), so the add below only ever stores bare bytes.
        return _write.ExecuteAsync(static (s, token) =>
        {
            token.ThrowIfCancellationRequested();
            return !s.Self._readsTombstones
                ? s.Self.Database.StringSetAsync(s.Key, s.Serialized, s.Expiration, When.NotExists, CommandFlags.DemandMaster).AsValueTask()
                : s.Self.AddOverTombstoneAsync(s.Key, s.Serialized, s.Expiration);
        },
        (Self: this, Key: redisKey, Serialized: serialized, Expiration: expiration),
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
            ret = await _write.ExecuteAsync(static async (s, token) =>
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
            await EnsureConnectedAsync(_write, token).ConfigureAwait(false);
            var responses = await PerSlotAsync(
                SlotGroups(redisKey, _logger),
                (Self: this, Keys: redisKey, Grace: grace, Token: token),
                static (s, group) => s.Self._write.ExecuteAsync(static (r, token) =>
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
}
