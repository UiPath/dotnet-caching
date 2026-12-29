namespace UiPath.Caching.Migration;

internal sealed partial class RoutedCache<T>
{
    // Null without a full reply. A null reply is no failure but the answer of a source with no batch, so it is not asked again and the single reads see the caller's token.
    private async ValueTask<PathRead<T>[]?> ReadPlainSourceBatchAsync(ISourceCache<T> source, string[] keys, CancellationToken token)
    {
        try
        {
            if (await source.ReadManyAsync(keys, token).ConfigureAwait(false) is not { } reads)
            {
                _batchSource = null;
                return null;
            }

            token.ThrowIfCancellationRequested();
            return reads.Length == keys.Length ? Array.ConvertAll(reads, read => _source.Interpret(new SourceSnapshot<T>(read))) : null;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && (ex is not OperationCanceledException || !token.IsCancellationRequested))
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }
}
