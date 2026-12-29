namespace UiPath.Caching.Migration.KeyMove;

/// <summary>A script with its keys and arguments, and the form it takes on a side whose generation is that of a mark.</summary>
internal sealed record ScriptCall(string Script, RedisKey[] Keys, RedisValue[] Arguments, MarkedScript? Marked = null)
{
    internal MarkedScript MarkedForm => Marked ?? throw new InvalidOperationException("The script has no form that checks a mark.");

    /// <summary>The call to send now: this one, or the form with the mark as the last key and the receipt of the guard as the last arguments.</summary>
    public ScriptCall Under(MarkGuard? guard) => guard is null
        ? this
        : new ScriptCall(MarkedForm.Script, [.. Keys, guard.Key], [.. Arguments, .. guard.Use()]);

    public Task<RedisResult> SendAsync(IDatabaseAsync target) => target.ScriptEvaluateAsync(Script, Keys, Arguments, CommandFlags.DemandMaster);
}
