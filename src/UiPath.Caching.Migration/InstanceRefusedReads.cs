using UiPath.Caching.KeyMove;

namespace UiPath.Caching.Migration;

/// <summary>The identity the control records last refused a read under: while the node's state is pending and still reads under it, a read could only be refused again, so none is sent.</summary>
internal sealed class InstanceRefusedReads
{
    private StateRecord? _under;

    public void Refused(StateRecord under) => Volatile.Write(ref _under, under);

    public bool Holds(StateRecord? state) =>
        Volatile.Read(ref _under) is { } under && state is { Durable: false } && InstanceAdmission.ReadState(state) is { } read && read.Ep == under.Ep && read.Id == under.Id;
}
