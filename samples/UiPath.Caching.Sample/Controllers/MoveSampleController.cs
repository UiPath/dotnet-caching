using Microsoft.AspNetCore.Mvc;
using UiPath.Caching.KeyMove;
using UiPath.Caching.Migration;
using UiPath.Caching.Sample.MoveSample;

namespace UiPath.Caching.Sample.Controllers;

/// <summary>Drives the move of the sample's cache and reads and writes its values; it answers 404 while no move step is configured.</summary>
[ApiController]
[Route("move-sample")]
public class MoveSampleController(IServiceProvider services) : ControllerBase
{
    private const string NotConfigured = "Set MoveSample:Step to Format or Instance to run the move sample.";
    private const string BypassFlag = "bypass";
    private const string LibraryFlag = "library";
    private const string CutoverFlag = "cutover";
    private const string StageFlag = "stage";

    private static readonly string[] OnOff = ["true", "false"];
    private static readonly string[] Stages = ["off", "copying", "copied", "done"];

    [HttpGet("status")]
    public async Task<IActionResult> StatusAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        var operations = services.GetRequiredService<IKeyMoveOperations>();
        var status = await operations.GetStatusAsync(MoveSampleSetup.Group, cancellationToken);
        return Ok(new
        {
            sample.Step,
            OriginLoads = sample.Origin.Loads,
            Flags = new
            {
                Bypass = await sample.Flags.GetAsync(MoveSampleFlags.BypassKey, string.Empty, cancellationToken),
                Library = await sample.Flags.GetAsync(GroupKey(MoveSampleFlags.LibraryKey), string.Empty, cancellationToken),
                Cutover = await sample.Flags.GetAsync(GroupKey(MoveSampleFlags.CutoverKey), string.Empty, cancellationToken),
                Stage = await sample.Flags.GetAsync(MoveSampleFlags.StageKey(sample.Step, MoveSampleSetup.Group), string.Empty, cancellationToken),
            },
            Stage = status?.Stage.ToString(),
            status?.Reverse,
            status?.Durable,
            BlockingGates = status?.BlockingGates ?? [],
            Claim = await operations.ReadClaimAsync(MoveSampleSetup.Group, cancellationToken),
            sample.Alerts,
        });
    }

    /// <summary>Creates the move state: the format move's state on the old server, or the first enable of the instance move.</summary>
    [HttpPost("start")]
    public async Task<IActionResult> StartAsync(CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        var operations = services.GetRequiredService<IKeyMoveOperations>();
        if (sample.Step == MoveSampleSetup.FormatStep)
        {
            return Ok(new { Created = await operations.InitializeAsync(MoveSampleSetup.Group, cancellationToken) });
        }

        var confirm = KeyMoveApprovalKinds.ConfirmTextOf(KeyMoveApprovalKinds.EnableInstanceMove)!;
        // Only the node that leads the group runs it; the others answer LeaseBusy, so send it to each machine until one answers Created.
        return Ok(new { Result = (await operations.EnableInstanceMoveAsync(MoveSampleSetup.Group, confirm, cancellationToken)).ToString() });
    }

    /// <summary>Sets a flag every node reads: bypass, library and cutover take true or false, stage takes off, copying, copied or done.</summary>
    [HttpPut("flags/{flag}/{value}")]
    public async Task<IActionResult> SetFlagAsync(string flag, string value)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        (string Key, string[] Allowed)? target = flag switch
        {
            BypassFlag => (MoveSampleFlags.BypassKey, OnOff),
            LibraryFlag => (GroupKey(MoveSampleFlags.LibraryKey), OnOff),
            CutoverFlag => (GroupKey(MoveSampleFlags.CutoverKey), OnOff),
            StageFlag => (MoveSampleFlags.StageKey(sample.Step, MoveSampleSetup.Group), Stages),
            _ => null,
        };
        if (target is not { } known)
        {
            return BadRequest($"The flags are {BypassFlag}, {LibraryFlag}, {CutoverFlag} and {StageFlag}.");
        }

        if (!known.Allowed.Contains(value, StringComparer.Ordinal))
        {
            return BadRequest($"The {flag} flag takes {string.Join(", ", known.Allowed)}.");
        }

        await sample.Flags.SetAsync(known.Key, value);
        return NoContent();
    }

    [HttpGet("items/{key}")]
    public async Task<IActionResult> GetItemAsync(string key, CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        var value = await ReadAsync(Items(), sample.Origin, key, cancellationToken);
        return value is null ? NotFound() : Ok(value);
    }

    [HttpPut("items/{key}")]
    public async Task<IActionResult> SetItemAsync(string key, [FromBody] SampleItem value, CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        await sample.Origin.SaveAsync(key, value);
        return Ok(new { Written = await Items().SetAsync(key, value, cancellationToken) });
    }

    /// <summary>Writes <paramref name="count"/> items named item-0 to item-(count-1) at <paramref name="version"/>.</summary>
    [HttpPost("items/seed")]
    public async Task<IActionResult> SeedAsync(int count, int version, CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is not { } sample)
        {
            return NotFound(NotConfigured);
        }

        var items = Items();
        var written = 0;
        for (var i = 0; i < count; i++)
        {
            var item = new SampleItem(ItemKey(i), version);
            await sample.Origin.SaveAsync(ItemKey(i), item);
            written += await items.SetAsync(ItemKey(i), item, cancellationToken) ? 1 : 0;
        }

        return Ok(new { Written = written });
    }

    /// <summary>Reads item-0 to item-(count-1) from the cache alone, with no origin load, and lists those missing or not at <paramref name="version"/>.</summary>
    [HttpGet("items/check")]
    public async Task<IActionResult> CheckAsync(int count, int version, CancellationToken cancellationToken)
    {
        if (services.GetService<MoveSampleState>() is null)
        {
            return NotFound(NotConfigured);
        }

        var items = Items();
        var missing = new List<string>();
        var wrongVersion = new List<string>();
        for (var i = 0; i < count; i++)
        {
            var key = ItemKey(i);
            var item = await items.GetAsync(key, cancellationToken);
            if (item is null)
            {
                missing.Add(key);
            }
            else if (item.Version != version)
            {
                wrongVersion.Add(key);
            }
        }

        return Ok(new { Kept = count - missing.Count - wrongVersion.Count, Missing = missing.Count, WrongVersion = wrongVersion.Count, MissingKeys = missing, WrongVersionKeys = wrongVersion });
    }

    private static string ItemKey(int i) => $"item-{i}";

    // A miss loads from the origin, as an app with a database would.
    private static ValueTask<SampleItem?> ReadAsync(ICache<SampleItem> items, ItemOrigin origin, string key, CancellationToken cancellationToken) =>
        items.GetOrAddAsync(key, (origin, key), static (state, token) => state.origin.LoadAsync(state.key, token), cancellationToken);

    private static string GroupKey(string template) => template.Replace(RouterFlagKeys.GroupPlaceholder, MoveSampleSetup.Group, StringComparison.Ordinal);

    private ICache<SampleItem> Items() => services.GetRequiredService<Migration.IRouter>().Get<SampleItem>(MoveSampleSetup.CacheName);
}
