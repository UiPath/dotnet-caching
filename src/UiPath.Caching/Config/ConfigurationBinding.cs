using UiPath.Caching.Broadcast.Redis;

namespace UiPath.Caching.Config;

internal static class ConfigurationBinding
{
    public static void Bind(IConfiguration section, object options)
    {
        if (options is RedisStreamsTopicOptions topic)
        {
            topic.Bind(section);
        }
        else
        {
            section.Bind(options);
        }
    }
}
