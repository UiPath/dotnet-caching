using UiPath.Caching.Tests;

namespace UiPath.Caching.Migration.Tests;

public class ScriptNumbersTests
{
    [Fact]
    public void No_script_formats_a_number_with_32_bits()
    {
        ScriptNumbers.Scripts(typeof(IRouter).Assembly).Should().NotBeEmpty();
        ScriptNumbers.Narrow(typeof(IRouter).Assembly).Should().BeEmpty();
    }
}
