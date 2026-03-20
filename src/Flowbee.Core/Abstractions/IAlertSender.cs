using Flowbee.Core.Models;

namespace Flowbee.Core.Abstractions;

/// <summary>
/// Sends an alert through an external channel (log, email, Slack, webhook, etc.).
/// Multiple senders can be composed via <see cref="Pipeline.CompositeAlertSender"/>.
/// </summary>
public interface IAlertSender
{
    Task SendAsync(FlowbeeAlert alert, CancellationToken ct);
}
