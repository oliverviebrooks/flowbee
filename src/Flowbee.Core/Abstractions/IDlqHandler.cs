using Flowbee.Core.Models;

namespace Flowbee.Core.Abstractions;

/// <summary>
/// Receives pipeline failures and returns a decision on how to proceed.
/// The default implementation reads from <see cref="Configuration.DlqOptions"/>.
/// Replace with a custom implementation for bespoke error handling.
/// </summary>
public interface IDlqHandler
{
    Task<DlqDecision> HandleAsync(DlqContext context, CancellationToken ct);
}
