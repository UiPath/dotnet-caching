namespace UiPath.Caching.Tests.Redis;

public class ScriptNumbersTests
{
    [Fact]
    public void No_script_formats_a_number_with_32_bits()
    {
        ScriptNumbers.Scripts(typeof(RedisCache).Assembly).Should().NotBeEmpty();
        ScriptNumbers.Narrow(typeof(RedisCache).Assembly).Should().BeEmpty();
    }
}
