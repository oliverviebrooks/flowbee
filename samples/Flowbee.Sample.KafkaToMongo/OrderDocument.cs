using MongoDB.Bson;
using MongoDB.Bson.Serialization.Attributes;

namespace Flowbee.Sample.KafkaToMongo;

/// <summary>
/// The shape stored in MongoDB — a denormalized, enriched view of the proto message.
/// </summary>
public sealed class OrderDocument
{
    [BsonId]
    [BsonRepresentation(BsonType.String)]
    public string OrderId     { get; set; } = string.Empty;
    public string CustomerId  { get; set; } = string.Empty;
    public double TotalUsd    { get; set; }
    public string Status      { get; set; } = string.Empty;
    public DateTimeOffset CreatedAt  { get; set; }
    public DateTimeOffset IngestedAt { get; set; }
    public string KafkaTopic  { get; set; } = string.Empty;
}
