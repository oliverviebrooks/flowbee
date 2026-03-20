using Flowbee.Core.Enums;

namespace Flowbee.Core.Configuration;

public class DlqOptions
{
    /// <summary>Default action applied to all failure stages unless overridden.</summary>
    public DlqAction Action { get; set; } = DlqAction.LogAndSkip;

    /// <summary>Maximum retry attempts before falling back to the non-retry path.</summary>
    public int MaxRetries { get; set; } = 3;

    /// <summary>Delay between retry attempts.</summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Alert channels to use when the action includes alerting.</summary>
    public AlertChannel AlertChannels { get; set; } = AlertChannel.Log;

    // Per-stage overrides — null means use the default Action above.

    /// <summary>Override action for deserialization failures only.</summary>
    public DlqAction? DeserializationAction { get; set; }

    /// <summary>Override action for mapping failures only.</summary>
    public DlqAction? MappingAction { get; set; }

    /// <summary>Override action for sink write failures only.</summary>
    public DlqAction? SinkAction { get; set; }

    /// <summary>
    /// Topic or queue name to forward dead messages to when Action is ForwardToDlq.
    /// Must be supported by the source implementation.
    /// </summary>
    public string? DlqDestination { get; set; }

    internal DlqAction ActionFor(DlqStage stage) => stage switch
    {
        DlqStage.Deserialization => DeserializationAction ?? Action,
        DlqStage.Mapping         => MappingAction ?? Action,
        DlqStage.Sink            => SinkAction ?? Action,
        _                        => Action,
    };
}
