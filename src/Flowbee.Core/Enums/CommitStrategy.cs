namespace Flowbee.Core.Enums;

/// <summary>
/// Controls when the source offset / message acknowledgement is committed.
/// </summary>
public enum CommitStrategy
{
    /// <summary>
    /// Commit only after the sink confirms the batch was written.
    /// Safest — guarantees at-least-once delivery end-to-end.
    /// </summary>
    AfterBatchWritten,

    /// <summary>
    /// Commit as soon as the batch is assembled, before the sink writes.
    /// Higher throughput but messages may be lost if the sink fails.
    /// </summary>
    AfterBatchReceived,

    /// <summary>
    /// The pipeline never commits. The caller is responsible for
    /// calling AcknowledgeAsync on each IncomingMessage.
    /// </summary>
    Manual,
}
