namespace UiPath.Caching.Migration;

/// <summary>The process could not tell which move its router must run, so it must not start: either move could then serve an old value. The message names each server and record that did not answer.</summary>
public sealed class MoveModePickException : Exception
{
    public MoveModePickException()
    {
    }

    public MoveModePickException(string message)
        : base(message)
    {
    }

    public MoveModePickException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
