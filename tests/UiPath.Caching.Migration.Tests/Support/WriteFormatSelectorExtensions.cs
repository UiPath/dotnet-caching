namespace UiPath.Caching.Migration.Tests.Support;

internal static class WriteFormatSelectorExtensions
{
    extension(WriteFormatSelector selector)
    {
        /// <summary>The policy of one write, taken and released at once, for a test that writes nothing with it.</summary>
        public CachePolicy PolicyFor(GroupCutover cutover)
        {
            using var lease = selector.Select(cutover);
            return lease.Policy!;
        }
    }
}
