using System.Text;

namespace UiPath.Caching.Migration;

/// <summary>The prefix the application's connector really prepends, which its stream keys are stored under whatever <c>KeyPrefix</c> says, as the text a pattern is made of. It is asked of the database's type, else of the server, and never guessed: a prefix that is not known, or that is not text, fails the listing, since a scan under another prefix finds no reader. The server's answer is kept for the connector's connection, so a connector that hands out a new database on every access is asked once. With no connector nothing prepends but the setting.</summary>
internal sealed class StoredKeyPrefix(Func<IRedisConnector?> connector, string configured)
{
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    // The last connection whose server told the prefix: one that did not is asked again.
    private Probed? _probed;

    public async ValueTask<string> GetAsync(CancellationToken cancellationToken)
    {
        if (connector() is not { } own)
        {
            return configured;
        }

        await own.ConnectAsync(cancellationToken).ConfigureAwait(false);
        var database = own.Database;

        // A type that tells its prefix is read every time, at no call to the server.
        if (ConnectorKeyPrefix.TryRead(database, out var read))
        {
            return Decode(read);
        }

        if (_probed is { } probed && probed.Of(own, database))
        {
            return probed.Prefix;
        }

        var prefix = Decode(await ProbeAsync(database, cancellationToken).ConfigureAwait(false));
        _probed = new Probed(own, database.Multiplexer, database.Database, prefix);
        return prefix;
    }

    private static string Decode(byte[] prefix)
    {
        try
        {
            return StrictUtf8.GetString(prefix);
        }
        catch (DecoderFallbackException ex)
        {
            throw new InvalidOperationException("The connector's key prefix is not UTF-8 text, so no pattern names the application's stream keys.", ex);
        }
    }

    private async Task<byte[]> ProbeAsync(IDatabase database, CancellationToken cancellationToken)
    {
        var echoed = await ConnectorKeyPrefix.EchoAsync(database).WaitAsync(cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The connector's database did not answer the key prefix probe, so the prefix of the application's stream keys is not known.");

        // A decorator may send the probe past its own prefixing, so no prefix where one is configured tells nothing.
        if (echoed.Length == 0 && configured.Length > 0)
        {
            throw new InvalidOperationException($"The connector's database answered the key prefix probe with no prefix while KeyPrefix is '{configured}', so the prefix of the application's stream keys is not known.");
        }

        return echoed;
    }

    // The database object is no part of it: a connector may wrap its connection anew on every access.
    private sealed record Probed(IRedisConnector Connector, IConnectionMultiplexer Multiplexer, int Database, string Prefix)
    {
        public bool Of(IRedisConnector connector, IDatabase database) =>
            ReferenceEquals(Connector, connector) && ReferenceEquals(Multiplexer, database.Multiplexer) && Database == database.Database;
    }
}
