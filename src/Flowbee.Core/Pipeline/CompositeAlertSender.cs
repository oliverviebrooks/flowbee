using Flowbee.Core.Abstractions;
using Flowbee.Core.Models;

namespace Flowbee.Core.Pipeline;

/// <summary>
/// Fans an alert out to multiple IAlertSender implementations in parallel.
/// Built automatically by the DLQ builder when more than one channel is configured.
/// </summary>
public sealed class CompositeAlertSender : IAlertSender
{
    private readonly IReadOnlyList<IAlertSender> _senders;

    public CompositeAlertSender(IReadOnlyList<IAlertSender> senders) => _senders = senders;

    public Task SendAsync(FlowbeeAlert alert, CancellationToken ct)
        => Task.WhenAll(_senders.Select(s => s.SendAsync(alert, ct)));
}
