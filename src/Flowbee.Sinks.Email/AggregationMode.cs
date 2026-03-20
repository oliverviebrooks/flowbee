namespace Flowbee.Sinks.Email;

public enum AggregationMode
{
    /// <summary>Send one email per entity in the batch.</summary>
    PerEntity,

    /// <summary>Aggregate the full batch into a single email.</summary>
    PerBatch,
}
