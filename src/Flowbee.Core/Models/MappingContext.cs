namespace Flowbee.Core.Models;

/// <summary>Contextual information provided to IMessageMapper.Map.</summary>
public record MappingContext(
    string Topic,
    string? Key,
    DateTimeOffset ReceivedAt
);
