namespace Flowbee.Core.Models;

/// <summary>
/// Discriminated union returned by IMessageSource.ReadAsync.
/// The source is responsible for deserialization; errors are surfaced here
/// so the pipeline can route them to the DLQ handler without try/catch
/// around an IAsyncEnumerable.
/// </summary>
public abstract record SourceResult<TMessage>;

/// <summary>A message was successfully deserialized.</summary>
public record SuccessMessage<TMessage>(
    IncomingMessage<TMessage> Message
) : SourceResult<TMessage>;

/// <summary>Deserialization failed. The raw bytes and exception are preserved.</summary>
public record SourceError<TMessage>(
    Exception Exception,
    string Topic,
    string? Key,
    byte[]? RawData
) : SourceResult<TMessage>;
