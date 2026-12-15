namespace UiPath.Caching.Migration.Tests.KeyMove;

/// <summary>How a client of a moving group fails a call.</summary>
public enum ClientFault
{
    /// <summary>Reads get no answer and writes are closed.</summary>
    NoAnswer,

    /// <summary>Reads answer absent and writes are closed.</summary>
    ClosedWrites,

    /// <summary>Reads answer absent and no write is sent.</summary>
    NotSent,

    /// <summary>Every call throws an exception the client never declared.</summary>
    Throws,

    /// <summary>Every call ends cancelled though the caller did not cancel.</summary>
    Cancels,

    /// <summary>Every call times out.</summary>
    TimesOut,
}
