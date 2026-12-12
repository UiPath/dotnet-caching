namespace UiPath.Caching.Broadcast;

public static class EventExtensions
{
    extension(IEvent ev)
    {
        public bool SameSource(Uri currentSource) =>
        Uri.Compare(currentSource, ev.Source, UriComponents.AbsoluteUri, UriFormat.SafeUnescaped, StringComparison.InvariantCultureIgnoreCase) == 0;
    }
}

