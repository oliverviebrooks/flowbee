using Flowbee.Core.Enums;

namespace Flowbee.Core.Models;

/// <summary>Alert payload sent to one or more IAlertSender implementations.</summary>
public record FlowbeeAlert(
    AlertSeverity Severity,
    string PipelineName,
    DlqStage Stage,
    string Message,
    Exception? Exception,
    DateTimeOffset OccurredAt
);
