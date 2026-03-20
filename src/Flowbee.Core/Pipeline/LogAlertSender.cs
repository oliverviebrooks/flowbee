using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;
using Microsoft.Extensions.Logging;

namespace Flowbee.Core.Pipeline;

/// <summary>
/// Built-in IAlertSender that writes to the .NET logger.
/// Always registered. Additional senders (email, Slack, webhook) are additive.
/// </summary>
public sealed class LogAlertSender : IAlertSender
{
    private readonly ILogger<LogAlertSender> _logger;

    public LogAlertSender(ILogger<LogAlertSender> logger) => _logger = logger;

    public Task SendAsync(FlowbeeAlert alert, CancellationToken ct)
    {
        _logger.LogError(
            alert.Exception,
            "[Flowbee Alert] {Severity} pipeline={Pipeline} stage={Stage}: {Message}",
            alert.Severity, alert.PipelineName, alert.Stage, alert.Message);

        return Task.CompletedTask;
    }
}
