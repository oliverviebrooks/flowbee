using Flowbee.Core.Abstractions;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Microsoft.Extensions.Logging;

namespace Flowbee.Core.Pipeline;

/// <summary>
/// Reads DlqOptions and translates failures into Skip / Retry / Stop decisions.
/// Fires alerts through IAlertSender when the configured action requires it.
/// </summary>
public sealed class DefaultDlqHandler : IDlqHandler
{
    private readonly FlowbeeOptions _options;
    private readonly IAlertSender _alertSender;
    private readonly ILogger<DefaultDlqHandler> _logger;

    public DefaultDlqHandler(
        FlowbeeOptions options,
        IAlertSender alertSender,
        ILogger<DefaultDlqHandler> logger)
    {
        _options = options;
        _alertSender = alertSender;
        _logger = logger;
    }

    public async Task<DlqDecision> HandleAsync(DlqContext context, CancellationToken ct)
    {
        var action = _options.Dlq.ActionFor(context.Stage);

        _logger.LogError(
            context.Exception,
            "[Flowbee:{Pipeline}] DLQ stage={Stage} topic={Topic} attempt={Attempt} action={Action}",
            _options.PipelineName, context.Stage, context.Topic, context.AttemptNumber, action);

        switch (action)
        {
            case DlqAction.LogAndSkip:
                return DlqDecision.Skip;

            case DlqAction.LogAndAlert:
                await AlertAsync(context, AlertSeverity.Warning, ct);
                return DlqDecision.Skip;

            case DlqAction.RetryThenSkip:
                if (context.AttemptNumber < _options.Dlq.MaxRetries)
                    return DlqDecision.Retry;
                return DlqDecision.Skip;

            case DlqAction.RetryThenAlert:
                if (context.AttemptNumber < _options.Dlq.MaxRetries)
                    return DlqDecision.Retry;
                await AlertAsync(context, AlertSeverity.Warning, ct);
                return DlqDecision.Skip;

            case DlqAction.StopAndAlert:
                await AlertAsync(context, AlertSeverity.Critical, ct);
                return DlqDecision.Stop;

            case DlqAction.StopAndThrow:
                return DlqDecision.Stop;

            case DlqAction.ForwardToDlq:
                // Forwarding is handled by the pipeline using IMessageSource.ForwardToDlqAsync.
                // If the source doesn't support it, the pipeline falls back to LogAndSkip.
                return DlqDecision.Skip;

            default:
                return DlqDecision.Skip;
        }
    }

    private Task AlertAsync(DlqContext context, AlertSeverity severity, CancellationToken ct)
    {
        if (_options.Dlq.AlertChannels == AlertChannel.None)
            return Task.CompletedTask;

        var alert = new FlowbeeAlert(
            severity,
            _options.PipelineName,
            context.Stage,
            context.Exception.Message,
            context.Exception,
            DateTimeOffset.UtcNow);

        return _alertSender.SendAsync(alert, ct);
    }
}
