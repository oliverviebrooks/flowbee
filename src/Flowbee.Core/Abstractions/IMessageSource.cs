using Flowbee.Core.Models;

namespace Flowbee.Core.Abstractions;

/// <summary>
/// Produces messages from a broker or messaging system.
/// The source is responsible for deserialization and surfaces errors
/// as <see cref="SourceError{TMessage}"/> rather than throwing, so the
/// pipeline can apply DLQ logic consistently.
/// </summary>
public interface IMessageSource<TMessage> : IAsyncDisposable
{
    IAsyncEnumerable<SourceResult<TMessage>> ReadAsync(CancellationToken ct);

    /// <summary>Commit / ack the message offset after a successful sink write.</summary>
    Task AcknowledgeAsync(IncomingMessage<TMessage> message, CancellationToken ct);

    /// <summary>Reject / nack the message. Source implementations may requeue or discard.</summary>
    Task NackAsync(IncomingMessage<TMessage> message, CancellationToken ct);

    /// <summary>
    /// Forward a failed message to a dead-letter destination.
    /// Returns false if the source does not support DLQ forwarding.
    /// </summary>
    Task<bool> ForwardToDlqAsync(SourceError<TMessage> error, CancellationToken ct)
        => Task.FromResult(false);
}
