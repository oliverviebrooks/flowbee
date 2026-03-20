namespace Flowbee.Core.Models;

/// <summary>Contextual information provided to IFlowbeeDeserializer.Deserialize.</summary>
public record DeserializationContext(
    string Topic,
    string? Key,
    IReadOnlyDictionary<string, string> Headers
);
