using Flowbee.Core.Abstractions;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Microsoft.Extensions.DependencyInjection;

namespace Flowbee.Core.Builder;

/// <summary>
/// Fluent builder for DLQ behaviour and alert channels.
/// Call methods on this from FlowbeeBuilder.ConfigureDlq(…).
/// </summary>
public sealed class DlqBuilder
{
    internal DlqOptions Options { get; } = new();

    private readonly List<Action<IServiceCollection>> _alertSenderRegistrations = new();

    // ── Default action ──────────────────────────────────────────────────────

    public DlqBuilder DefaultAction(DlqAction action)
    {
        Options.Action = action;
        return this;
    }

    // ── Per-stage overrides ─────────────────────────────────────────────────

    public DlqBuilder OnDeserializationFailure(DlqAction action)
    {
        Options.DeserializationAction = action;
        return this;
    }

    public DlqBuilder OnMappingFailure(DlqAction action)
    {
        Options.MappingAction = action;
        return this;
    }

    public DlqBuilder OnSinkFailure(DlqAction action)
    {
        Options.SinkAction = action;
        return this;
    }

    // ── Retry ───────────────────────────────────────────────────────────────

    public DlqBuilder MaxRetries(int count)
    {
        Options.MaxRetries = count;
        return this;
    }

    public DlqBuilder RetryDelay(TimeSpan delay)
    {
        Options.RetryDelay = delay;
        return this;
    }

    // ── Alert channels ──────────────────────────────────────────────────────

    public DlqBuilder AlertChannels(AlertChannel channels)
    {
        Options.AlertChannels = channels;
        return this;
    }

    /// <summary>Register a custom IAlertSender implementation.</summary>
    public DlqBuilder AddAlertSender<TSender>() where TSender : class, IAlertSender
    {
        _alertSenderRegistrations.Add(sc => sc.AddSingleton<IAlertSender, TSender>());
        return this;
    }

    /// <summary>Register a custom IAlertSender instance.</summary>
    public DlqBuilder AddAlertSender(IAlertSender sender)
    {
        _alertSenderRegistrations.Add(sc => sc.AddSingleton(sender));
        return this;
    }

    // ── DLQ destination topic/queue ─────────────────────────────────────────

    public DlqBuilder DlqDestination(string destination)
    {
        Options.DlqDestination = destination;
        return this;
    }

    // ── Internal: apply registrations to IServiceCollection ────────────────

    internal void Apply(IServiceCollection services)
    {
        foreach (var reg in _alertSenderRegistrations)
            reg(services);
    }
}
