using Flowbee.Core.Models;

namespace Flowbee.Core.Abstractions;

/// <summary>
/// Converts raw bytes from the wire into a typed message.
/// Implementations are injected into source constructors.
/// </summary>
public interface IFlowbeeDeserializer<TMessage>
{
    TMessage Deserialize(ReadOnlySpan<byte> data, DeserializationContext context);
}
