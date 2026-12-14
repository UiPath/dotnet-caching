namespace UiPath.Caching;

/// <summary>What one read of the local tier established: <see cref="Miss"/> means it holds nothing under the key (an entry that is there but refused, as past its bound or foreign, is not a miss: a second look may find its replacement), <see cref="Unavailable"/> that the read could not be judged here and the key path must make it.</summary>
internal enum LocalProbe
{
    Unavailable,
    Miss,
    Hit,
}
