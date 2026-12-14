using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;

namespace UiPath.Caching.Polly;

/// <summary>Races a pending read against a cancellation token without allocating a <see cref="Task"/> wrapper, leaving an abandoned read running and observing any late fault.</summary>
internal sealed class CancellationRace<TResult> : IValueTaskSource<TResult>
{
    private const int MaxPoolSize = 256;
    private const int StateRunning = 0;
    private const int StateCompleted = 1;
    private const int StateCanceled = 2;

    private static readonly Lock PoolGate = new();
    private static readonly CancellationRace<TResult>?[] Pool = new CancellationRace<TResult>?[MaxPoolSize];
    private static readonly Action<object?, CancellationToken> OnCanceledCallback = static (state, token) => ((CancellationRace<TResult>)state!).OnCanceled(token);
    private static readonly Action<CancellationRace<TResult>> CompleteCanceledCallback = static state => state.CompleteCanceled();

    [ThreadStatic]
    private static CancellationRace<TResult>? ThreadSlot;

    private static int PoolCount;

    private readonly Action _onCompleted;

    private ManualResetValueTaskSourceCore<TResult> _core = new();
    private ConfiguredValueTaskAwaitable<TResult>.ConfiguredValueTaskAwaiter _awaiter;
    private CancellationTokenRegistration _registration;
    private CancellationToken _token;
    private int _winner;
    private bool _canPool;

    private CancellationRace()
    {
        _onCompleted = OnPendingCompleted;
    }

    public static ValueTask<TResult> Run(ValueTask<TResult> pending, CancellationToken token)
    {
        if (pending.IsCompleted || !token.CanBeCanceled)
        {
            return pending;
        }

        if (token.IsCancellationRequested)
        {
            ObserveAbandoned(pending);
            return ValueTask.FromCanceled<TResult>(token);
        }

        return Rent().Start(pending, token);
    }

    public TResult GetResult(short token)
    {
        var recycle = _canPool && token == _core.Version;
        try
        {
            return _core.GetResult(token);
        }
        finally
        {
            if (recycle)
            {
                _canPool = false;
                _core.Reset();
                Return(this);
            }
        }
    }

    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    public void OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    private static CancellationRace<TResult> Rent()
    {
        var local = ThreadSlot;
        if (local is not null)
        {
            ThreadSlot = null;
            return local;
        }

        lock (PoolGate)
        {
            if (PoolCount > 0)
            {
                var item = Pool[--PoolCount]!;
                Pool[PoolCount] = null;
                return item;
            }
        }

        return new CancellationRace<TResult>();
    }

    private static void Return(CancellationRace<TResult> instance)
    {
        if (ThreadSlot is null)
        {
            ThreadSlot = instance;
            return;
        }

        lock (PoolGate)
        {
            if (PoolCount < MaxPoolSize)
            {
                Pool[PoolCount++] = instance;
            }
        }
    }

    private static void ObserveAbandoned(ValueTask<TResult> pending)
    {
        var awaiter = pending.ConfigureAwait(false).GetAwaiter();
        if (awaiter.IsCompleted)
        {
            ConsumeQuietly(awaiter);
            return;
        }

        awaiter.UnsafeOnCompleted(() => ConsumeQuietly(awaiter));
    }

    private static void ConsumeQuietly(ConfiguredValueTaskAwaitable<TResult>.ConfiguredValueTaskAwaiter awaiter)
    {
        try
        {
            _ = awaiter.GetResult();
        }
        catch
        {
            // Faults of abandoned reads are observed here so they never surface unobserved.
        }
    }

    private ValueTask<TResult> Start(ValueTask<TResult> pending, CancellationToken token)
    {
        _winner = StateRunning;
        _canPool = false;
        _token = token;
        _awaiter = pending.ConfigureAwait(false).GetAwaiter();
        _registration = token.UnsafeRegister(OnCanceledCallback, this);
        if (_awaiter.IsCompleted)
        {
            OnPendingCompleted();
        }
        else
        {
            _awaiter.UnsafeOnCompleted(_onCompleted);
        }

        return new ValueTask<TResult>(this, _core.Version);
    }

    private void OnPendingCompleted()
    {
        var unregistered = _registration.Unregister();
        _registration = default;
        TResult? result = default;
        Exception? error = null;
        try
        {
            result = _awaiter.GetResult();
        }
        catch (Exception ex)
        {
            error = ex;
        }
        finally
        {
            _awaiter = default;
        }

        if (Interlocked.CompareExchange(ref _winner, StateCompleted, StateRunning) != StateRunning)
        {
            return;
        }

        _token = default;
        _canPool = unregistered;
        if (error is null)
        {
            _core.SetResult(result!);
        }
        else
        {
            _core.SetException(error);
        }
    }

    private void OnCanceled(CancellationToken token)
    {
        if (Interlocked.CompareExchange(ref _winner, StateCanceled, StateRunning) != StateRunning)
        {
            return;
        }

        _canPool = false;
        _token = token;
        ThreadPool.UnsafeQueueUserWorkItem(CompleteCanceledCallback, this, preferLocal: false);
    }

    private void CompleteCanceled()
    {
        var token = _token;
        _token = default;
        _core.SetException(new OperationCanceledException(token));
    }
}
