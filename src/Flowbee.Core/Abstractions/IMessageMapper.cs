using Flowbee.Core.Models;

namespace Flowbee.Core.Abstractions;

/// <summary>
/// Transforms a deserialized message into the entity shape written to the sink.
/// </summary>
public interface IMessageMapper<TMessage, TEntity>
{
    TEntity Map(TMessage message, MappingContext context);
}
