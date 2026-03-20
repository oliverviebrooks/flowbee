using Flowbee.Core.Enums;

namespace Flowbee.Core.Configuration;

public class FlowbeeOptions
{
    /// <summary>Human-readable name for this pipeline — appears in logs and alerts.</summary>
    public string PipelineName { get; set; } = "default";

    public BatchOptions Batch { get; set; } = new();
    public DlqOptions Dlq { get; set; } = new();

    /// <summary>When to commit / ack messages back to the source.</summary>
    public CommitStrategy CommitStrategy { get; set; } = CommitStrategy.AfterBatchWritten;
}
