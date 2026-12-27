using System.Text.Json;

namespace UiPath.Caching.Migration;

/// <summary>
/// Evicts on a peer's key event; anything that says events were or may have been missed clears the cache's local entries.
/// A topic invalidation reaches it as the event, since a merged removal names its keys; one that names none clears.
/// </summary>
/// <param name="changed">Told what a peer did to each key, after <paramref name="evict"/>.</param>
/// <param name="allChanged">Told what a peer did to every key, after <paramref name="clear"/>; missed events are not told, since nobody knows what they were.</param>
internal sealed class PeerObserver(Uri ownSource, Action<string> evict, Action clear, bool skipRouters = false, Action<string, PeerChangeKinds>? changed = null, Action<PeerChangeKinds>? allChanged = null) : IObserver<ICacheEvent>, IMissedEventsObserver, IInvalidationEventObserver
{
    /// <summary>The query pair every router stack adds to its source identity.</summary>
    private static readonly string RouterStackQuery = $"stack={Uri.EscapeDataString(RouterServiceCollectionExtensions.StackName)}";

    public void OnNext(ICacheEvent value)
    {
        if (value.SameSource(ownSource) || (skipRouters && IsRouter(value.Source)))
        {
            return;
        }

        var invalidated = string.Equals(value.Type, KnownEventTypes.TopicInvalidated, StringComparison.OrdinalIgnoreCase);
        var change = PeerChanges.Of(value);
        if (!invalidated && value.Key is { Length: > 0 } key)
        {
            evict(key);
            changed?.Invoke(key, change);
        }
        else if (invalidated && RemovedKeys(value) is { } keys)
        {
            // A merged removal: it names its keys, so the rest of the cache stays.
            foreach (var each in keys)
            {
                evict(each);
                changed?.Invoke(each, change);
            }
        }
        else
        {
            clear();
            if (invalidated)
            {
                allChanged?.Invoke(change);
            }
        }
    }

    public void OnEventsMissed(MissedEventsReason reason) => clear();

    public void OnError(Exception error) => clear();

    public void OnCompleted() => clear();

    /// <summary>The keys of a merged removal; null for anything that is not a non-empty list of non-empty strings, which the caller treats as a clear.</summary>
    private static List<string>? RemovedKeys(ICacheEvent value)
    {
        if (value.Data?.Properties is not { } properties || !properties.TryGetValue(RemovalMerger.KeysProperty, out var list))
        {
            return null;
        }

        var keys = new List<string>();
        switch (list)
        {
            // In process the list arrives as it was sent.
            case IEnumerable<string?> texts:
                foreach (var text in texts)
                {
                    if (string.IsNullOrEmpty(text))
                    {
                        return null;
                    }

                    keys.Add(text);
                }

                break;

            // After a JSON or MessagePack decode an unknown property stays a JsonElement.
            case JsonElement { ValueKind: JsonValueKind.Array } array:
                foreach (var element in array.EnumerateArray())
                {
                    if (!TryGetKey(element, out var text))
                    {
                        return null;
                    }

                    keys.Add(text);
                }

                break;

            default:
                return null;
        }

        return keys.Count > 0 ? keys : null;
    }

    private static bool TryGetKey(JsonElement element, [NotNullWhen(true)] out string? key)
    {
        key = null;
        if (element.ValueKind != JsonValueKind.String)
        {
            return false;
        }

        try
        {
            key = element.GetString();
        }
        catch (InvalidOperationException)
        {
            // A string with a lone surrogate cannot be decoded; a list that cannot be read is a malformed one.
            return false;
        }

        return key is { Length: > 0 };
    }

    // Read from the text, since Uri does not split out a URN's query. Only the whole pair counts: a stack named UiPath.Caching.Migration2 is not a router.
    private static bool IsRouter(Uri? source)
    {
        var text = source?.OriginalString;
        var start = text?.IndexOf('?', StringComparison.Ordinal) ?? -1;
        if (start < 0)
        {
            return false;
        }

        var query = text.AsSpan(start + 1);
        foreach (var pair in query.Split('&'))
        {
            if (query[pair].Equals(RouterStackQuery, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
