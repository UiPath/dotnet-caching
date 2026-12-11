namespace UiPath.Caching.Migration;

/// <summary>How the first enable or the force init of an instance move group ended.</summary>
public enum KeyMoveEnableResult
{
    /// <summary>The group's state was created in <see cref="KeyMoveStage.Off"/>.</summary>
    Created,

    /// <summary>The group has a state past its first enable, durable or in a transition, so nothing was written.</summary>
    AlreadyEnabled,

    /// <summary>Another node leads the group, a step of the group runs on this node, or a first enable is pending after a lost lease: send the command again, since only the node that leads the group runs it.</summary>
    LeaseBusy,

    /// <summary>The records on either instance or the node list do not allow the command, or Redis did not answer; an enable names its reason in an <c>enable_refused</c> alert and a force init in a <c>force_init_refused</c> alert.</summary>
    Refused,
}
