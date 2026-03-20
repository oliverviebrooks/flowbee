namespace Flowbee.Core.Enums;

/// <summary>
/// Determines what Flowbee does when a message fails at any pipeline stage.
/// </summary>
public enum DlqAction
{
    /// <summary>Log the error and continue to the next message.</summary>
    LogAndSkip,

    /// <summary>Log the error, fire an alert, and continue.</summary>
    LogAndAlert,

    /// <summary>Retry up to <see cref="DlqOptions.MaxRetries"/> times, then skip.</summary>
    RetryThenSkip,

    /// <summary>Retry up to <see cref="DlqOptions.MaxRetries"/> times, then alert and skip.</summary>
    RetryThenAlert,

    /// <summary>Fire an alert and stop the pipeline.</summary>
    StopAndAlert,

    /// <summary>Throw the exception — the hosted service will fault.</summary>
    StopAndThrow,

    /// <summary>
    /// Forward the raw message to a dead-letter topic or queue.
    /// The source implementation must support this; unsupported sources fall back to LogAndSkip.
    /// </summary>
    ForwardToDlq,
}
