using System.Text.RegularExpressions;

namespace UiPath.Caching.Redis;
internal static class RedisUtils
{
    /// <summary>How the client words a refusal of an admin command on a connection without allowAdmin; the command's name follows.</summary>
    internal const string AdminModeRefusal = "This operation is not available unless admin mode is enabled";

    /// <summary>Phrase a RESP server uses when it does not implement a command, matched as a case-insensitive substring, not a prefix: Redis answers <c>ERR unknown command 'X', with args beginning with:</c>, but a proxy can rewrite the <c>ERR</c> prefix and managed services phrase it their own way.</summary>
    private const string UnknownCommandErrorMessage = "unknown command";

    private const int AdminModeSearchDepth = 4;

    private const RegexOptions Matching = RegexOptions.IgnoreCase | RegexOptions.CultureInvariant;

    /// <summary>The whole refusal of EVAL or EVALSHA by the ACL, with or without the user name; an error from a running script ends with the script's name and line, so it does not match.</summary>
    private static readonly Regex EvalRefused = new(@"^NOPERM (?:this user|User .+?) has no permissions to run the '(?:eval|evalsha)' command(?: or its subcommand)?\.?\s*$", Matching, TimeSpan.FromSeconds(1));

    /// <summary>The answer of a server that has no EVAL or EVALSHA command.</summary>
    private static readonly Regex EvalUnknown = new(@"^ERR unknown command ['`](?:eval|evalsha)['`]", Matching, TimeSpan.FromSeconds(1));

    /// <summary>The ACL refusing a key, not a command: Redis 7 answers <c>NOPERM No permissions to access a key</c>, Redis 6 names "one of the keys used as arguments".</summary>
    private static readonly Regex KeyRefused = new(@"^NOPERM (?:No permissions to access a key|this user has no permissions to access one of the keys used as arguments)", Matching, TimeSpan.FromSeconds(1));

    private static readonly Version ExpireTimeVersion = new(7, 0);

    /// <summary>Error codes of a server that cannot serve a command right now (loading, busy with a script, failing over, cluster down), as opposed to refusing it.</summary>
    private static readonly string[] TransientErrorCodes = ["LOADING", "BUSY", "MASTERDOWN", "TRYAGAIN", "CLUSTERDOWN"];

    /// <summary>Error codes of a server that refuses a write before it runs: a replica, no memory, no persistence, too few replicas, no login, or a transaction it discarded.</summary>
    private static readonly string[] RefusalCodes = ["READONLY", "OOM", "MISCONF", "NOREPLICAS", "NOAUTH", "EXECABORT"];

    internal static bool SupportsExpireTime(Version version) => version >= ExpireTimeVersion;

    internal static bool IsDenied(Exception ex) =>
        ex is RedisServerException && ex.Message.StartsWith("NOPERM", StringComparison.OrdinalIgnoreCase);

    /// <summary>A refusal of the keys the command named, which says nothing about whether the command itself is allowed.</summary>
    internal static bool IsKeyDenied(Exception ex) =>
        ex is RedisServerException && KeyRefused.IsMatch(ex.Message);

    /// <summary>An unknown command or a missing permission, as the server answers it. A client-side command error, a timeout, a server loading or a replica is not one.</summary>
    internal static bool IsServerRefusal(Exception ex) =>
        ex is RedisServerException
        && (ex.Message.Contains(UnknownCommandErrorMessage, StringComparison.OrdinalIgnoreCase)
            || ex.Message.StartsWith("NOPERM", StringComparison.OrdinalIgnoreCase));

    /// <summary>An error the server replied with that says something lasting about the command, so not a loading, busy, failing-over or cluster-down reply; the code is matched as the reply's first word.</summary>
    internal static bool IsLastingServerError(Exception ex)
    {
        if (ex is not RedisServerException)
        {
            return false;
        }

        return !HasCode(ex.Message, TransientErrorCodes);
    }

    /// <summary>A group that already exists, matched by its BUSYGROUP code since servers reword the text after it.</summary>
    internal static bool IsGroupExists(Exception ex) =>
        ex is RedisServerException && ex.Message.StartsWith("BUSYGROUP", StringComparison.OrdinalIgnoreCase);

    /// <summary>The client's own refusal of an admin command (<c>INFO</c>, <c>CONFIG</c>) on a connection without allowAdmin, thrown before anything is sent. The server's answer, an ACL denial or any other command error is not one. A wrapper counts when it carries the refusal as an inner exception.</summary>
    internal static bool IsAdminModeRequired(Exception ex)
    {
        var current = ex;
        for (var depth = 0; current is not null && depth < AdminModeSearchDepth; depth++, current = current.InnerException)
        {
            if (current is RedisCommandException && current.Message.StartsWith(AdminModeRefusal, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool IsUnsupportedCommand(Exception ex) =>
        ex is RedisCommandException ||
        (ex is RedisServerException &&
         ex.Message.Contains(UnknownCommandErrorMessage, StringComparison.OrdinalIgnoreCase));

    /// <summary>An error that proves the script never started: the server refused the EVAL itself, as opposed to an error from inside a running script, which names the script and comes after commands that may have applied.</summary>
    internal static bool ScriptNeverRan(Exception ex) =>
        ex is RedisCommandException
        || (ex is RedisServerException && (EvalRefused.IsMatch(ex.Message) || EvalUnknown.IsMatch(ex.Message)));

    /// <summary>Whether the command whose failure is <paramref name="ex"/> provably never ran: it never reached a socket, the client refused it, or the server refused it before it changed anything.</summary>
    internal static bool NeverRan(Exception ex) =>
        ex is ObjectDisposedException || SendTrace.NeverWritten(ex) || ScriptNeverRan(ex) || RefusedBeforeRunning(ex);

    /// <summary>The failure of a write in several steps after one of them landed or may have. A refusal is restated as a plain failure that carries it, so a pipeline does not take the refused step for the whole write and send all of it again.</summary>
    internal static Exception AppliedInPart(Exception ex) => NeverRan(ex) ? new RedisException(ex.Message, ex) : ex;

    /// <summary>A script refused for good (ACL, scripting off, a command a script may not run), not one that is busy or a server that is loading.</summary>
    internal static bool RefusesScript(Exception ex) =>
        IsPermissionError(ex)
        || IsUnsupportedCommand(ex)
        || (ex is RedisServerException
            && (ex.Message.Contains("not allowed from script", StringComparison.OrdinalIgnoreCase)
                || ex.Message.Contains("can't run this command", StringComparison.OrdinalIgnoreCase)));

    /// <summary>A permission the ACL refuses, wherever the server puts it: NOPERM leading the reply, or in a reply a script engine prefixes ("ERR NOPERM ...", "ACL failure in script").</summary>
    internal static bool IsPermissionError(Exception ex) =>
        IsDenied(ex)
        || (ex is RedisServerException
            && (ex.Message.Contains("NOPERM", StringComparison.OrdinalIgnoreCase)
                || ex.Message.Contains("ACL failure", StringComparison.OrdinalIgnoreCase)));

    /// <summary><paramref name="left"/> as the whole milliseconds a script sends with <c>PEXPIRE</c> or <c>PX</c>, at least 1: a deadline that has passed expires the key at once, as it did when the script sent the instant.</summary>
    internal static long ScriptMilliseconds(TimeSpan left) => Math.Max(1, (long)Math.Ceiling(left.TotalMilliseconds));

    /// <summary>Whether a write may send <paramref name="ttl"/>. The client sends whole milliseconds and Redis refuses a TTL of 0, so a TTL under 1 ms is a life that has run out, and nothing is sent.</summary>
    internal static bool Sendable(TimeSpan ttl) => ttl.Ticks >= TimeSpan.TicksPerMillisecond;

    /// <summary>Sends <paramref name="transaction"/> and answers false: a slot whose sets lapsed still sends its removes.</summary>
    internal static async ValueTask<bool> ExecuteLapsedAsync(ITransaction transaction)
    {
        await transaction.ExecuteAsync(CommandFlags.DemandMaster).ConfigureAwait(false);
        return false;
    }

    /// <summary>A reply that refuses the whole command. The same code can come from a command inside a script, after others that applied; such a reply names the script.</summary>
    private static bool RefusedBeforeRunning(Exception ex) =>
        ex is RedisServerException
        && !ex.Message.Contains("@user_script", StringComparison.Ordinal)
        && (IsServerRefusal(ex) || HasCode(ex.Message, TransientErrorCodes) || HasCode(ex.Message, RefusalCodes));

    /// <summary>Whether the first word of <paramref name="message"/> is one of <paramref name="codes"/>.</summary>
    private static bool HasCode(string message, string[] codes)
    {
        var end = message.IndexOf(' ', StringComparison.Ordinal);
        var code = end < 0 ? message : message[..end];
        return Array.Exists(codes, c => code.Equals(c, StringComparison.OrdinalIgnoreCase));
    }
}
