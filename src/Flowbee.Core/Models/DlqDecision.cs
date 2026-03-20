namespace Flowbee.Core.Models;

/// <summary>The instruction the DLQ handler returns to the pipeline.</summary>
public enum DlqDecision
{
    /// <summary>Drop this message/batch and continue.</summary>
    Skip,

    /// <summary>Retry the current operation (pipeline respects MaxRetries).</summary>
    Retry,

    /// <summary>Halt the pipeline.</summary>
    Stop,
}
