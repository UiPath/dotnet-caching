namespace UiPath.Caching.Migration.Tests.LibraryTests.KeyMove;

/// <summary>The standard bytes a dry run estimates, which the memory gate of the start weighs against the capacity of the primaries.</summary>
public class CacheInventoryEstimateTests
{
    [Fact]
    public void A_duplicate_counts_in_the_estimate_with_the_size_of_the_copy_that_replaces_its_standard_key()
    {
        var inventory = new CacheInventory();
        inventory.Add(new DryRunProbe(DryRunClasses.Movable, 10, 10, true), true);
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 12, 12, true), true);
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 12, 12, true), true);

        inventory.EstimatedStandardBytes.Should().Be(34, "the movable key and the two duplicates the mover copies after the purge, each as measured");
    }

    [Fact]
    public void Small_duplicates_do_not_pull_down_the_estimate_of_large_movable_keys_that_are_sampled()
    {
        var options = new DryRunOptions { DecodeCap = 100, SampleEvery = 10 };
        var inventory = new CacheInventory();
        long truth = 0;
        for (var n = 0; n < 1_000; n++)
        {
            var decode = inventory.Begin(options);
            inventory.Add(new DryRunProbe(DryRunClasses.Movable, 5_000, decode ? 5_000 : null, decode), decode);
            truth += 5_000;
        }

        for (var n = 0; n < 4_000; n++)
        {
            inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 20, 20, true), true);
            truth += 20;
        }

        inventory.Sampled.Should().BeTrue();
        inventory.EstimatedStandardBytes.Should().BeGreaterThanOrEqualTo(truth, "every duplicate is measured and only the movable keys are extrapolated");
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
        inventory.Add(new DryRunProbe(DryRunClasses.Duplicate, 5, 6, true), true);
        inventory.Add(new DryRunProbe(DryRunClasses.Movable, 4, null), false);

        inventory.Clone().EstimatedStandardBytes.Should().Be(10);
    }
}