// Normally this file would be auto-generated from a .proto file.
// It is hand-written here so the sample has no external toolchain dependency.

using Google.Protobuf;
using Google.Protobuf.Reflection;

namespace Flowbee.Sample.KafkaToMongo;

/// <summary>
/// Stand-in for a generated Protobuf message.
/// In a real project: generate from orders.proto with protoc.
/// </summary>
public sealed class OrderProto : IMessage<OrderProto>
{
    public string  OrderId    { get; set; } = string.Empty;
    public string  CustomerId { get; set; } = string.Empty;
    public double  TotalUsd   { get; set; }
    public string  Status     { get; set; } = string.Empty;
    public long    CreatedUtc { get; set; } // Unix timestamp ms

    // ── IMessage<OrderProto> boilerplate ─────────────────────────────────────

    private static readonly MessageParser<OrderProto> _parser = new(() => new OrderProto());
    public static MessageParser<OrderProto> Parser => _parser;

    public MessageDescriptor Descriptor => throw new NotSupportedException(
        "Hand-written stub: no descriptor available.");

    public int CalculateSize() => throw new NotSupportedException();
    public OrderProto Clone()  => new()
    {
        OrderId    = OrderId,
        CustomerId = CustomerId,
        TotalUsd   = TotalUsd,
        Status     = Status,
        CreatedUtc = CreatedUtc,
    };

    public bool Equals(OrderProto? other) =>
        other is not null
        && OrderId    == other.OrderId
        && CustomerId == other.CustomerId
        && TotalUsd   == other.TotalUsd
        && Status     == other.Status
        && CreatedUtc == other.CreatedUtc;

    public void MergeFrom(OrderProto other)
    {
        if (!string.IsNullOrEmpty(other.OrderId))    OrderId    = other.OrderId;
        if (!string.IsNullOrEmpty(other.CustomerId)) CustomerId = other.CustomerId;
        if (other.TotalUsd   != 0)                   TotalUsd   = other.TotalUsd;
        if (!string.IsNullOrEmpty(other.Status))     Status     = other.Status;
        if (other.CreatedUtc != 0)                   CreatedUtc = other.CreatedUtc;
    }

    public void MergeFrom(CodedInputStream input) =>
        throw new NotSupportedException("Hand-written stub does not support binary parsing.");

    public void WriteTo(CodedOutputStream output) =>
        throw new NotSupportedException("Hand-written stub does not support binary writing.");
}
