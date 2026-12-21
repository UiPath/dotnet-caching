namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The standard bytes a dry run estimates, which the memory gate of the start weighs against the capacity of the primaries.</summary>
public class CacheInventoryEstimateTests
{
    [Fact]
    public void A_duplicate_counts_in_the_estimate_with_the_size_of_the_copy_that_replaces_its_standard_key()
    {
        var inventory = new CacheInventory();
        inventory.Add(new DryRunProbe(DryRunClasses.Movable, 10, 10, true), true);
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 12, null, true), true);
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 12, null, true), true);

        inventory.EstimatedStandardBytes.Should().Be(30, "the mean encoded size of the sample times the movable key and the two the mover copies after the purge");
    }

    [Fact]
    public void With_no_encoded_sample_the_estimate_adds_the_source_bytes_of_the_duplicates_to_those_of_the_movable_keys()
    {
        var inventory = new CacheInventory();
        inventory.Add(new DryRunProbe(DryRunClasses.Movable, 7, null), false);
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 5, null), false);
        inventory.Add(new DryRunProbe(DryRunClasses.ShortTtl, 3, null), false);

        inventory.EstimatedStandardBytes.Should().Be(12);
    }

    [Fact]
    public void A_clone_keeps_the_estimate()
    {
        var inventory = new CacheInventory();
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 5, null), false);

        inventory.Clone().EstimatedStandardBytes.Should().Be(5);
    }
}