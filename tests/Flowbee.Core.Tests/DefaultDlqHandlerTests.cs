using Xunit;
using Flowbee.Core.Configuration;
using Flowbee.Core.Enums;
using Flowbee.Core.Models;
using Flowbee.Core.Pipeline;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Flowbee.Core.Abstractions;

namespace Flowbee.Core.Tests;

public class DefaultDlqHandlerTests
{
    private static DefaultDlqHandler BuildHandler(
        FlowbeeOptions opts,
        IAlertSender? alertSender = null)
        => new(opts, alertSender ?? Mock.Of<IAlertSender>(),
               NullLogger<DefaultDlqHandler>.Instance);

    private static DlqContext MakeContext(DlqStage stage = DlqStage.Sink, int attempt = 1)
        => new(stage, new Exception("boom"), "test-topic", attempt, null, null, null);

    // ── LogAndSkip ────────────────────────────────────────────────────────────

    [Fact]
    public async Task LogAndSkip_ReturnsSkip()
    {
        var opts = new FlowbeeOptions();
        opts.Dlq.Action = DlqAction.LogAndSkip;
        var handler  = BuildHandler(opts);
        var decision = await handler.HandleAsync(MakeContext(), CancellationToken.None);
        Assert.Equal(DlqDecision.Skip, decision);
    }

    // ── LogAndAlert ───────────────────────────────────────────────────────────

    [Fact]
    public async Task LogAndAlert_SendsAlertAndReturnsSkip()
    {
        var alert = new Mock<IAlertSender>();
        alert.Setup(a => a.SendAsync(It.IsAny<FlowbeeAlert>(), It.IsAny<CancellationToken>()))
             .Returns(Task.CompletedTask);

        var opts = new FlowbeeOptions();
        opts.Dlq.Action = DlqAction.LogAndAlert;
        opts.Dlq.AlertChannels = AlertChannel.Log; // any non-None value

        var handler  = BuildHandler(opts, alert.Object);
        var decision = await handler.HandleAsync(MakeContext(), CancellationToken.None);

        Assert.Equal(DlqDecision.Skip, decision);
        alert.Verify(a => a.SendAsync(
            It.Is<FlowbeeAlert>(al => al.Severity == AlertSeverity.Warning),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    // ── RetryThenSkip ─────────────────────────────────────────────────────────

    [Theory]
    [InlineData(1, DlqDecision.Retry)]
    [InlineData(2, DlqDecision.Retry)]
    [InlineData(3, DlqDecision.Skip)]  // MaxRetries default = 3
    public async Task RetryThenSkip_ReturnsRetryUntilMaxRetries(int attempt, DlqDecision expected)
    {
        var opts = new FlowbeeOptions();
        opts.Dlq.Action = DlqAction.RetryThenSkip;

        var handler  = BuildHandler(opts);
        var decision = await handler.HandleAsync(MakeContext(attempt: attempt), CancellationToken.None);
        Assert.Equal(expected, decision);
    }

    // ── StopAndAlert ──────────────────────────────────────────────────────────

    [Fact]
    public async Task StopAndAlert_SendsCriticalAlertAndReturnsStop()
    {
        var alert = new Mock<IAlertSender>();
        alert.Setup(a => a.SendAsync(It.IsAny<FlowbeeAlert>(), It.IsAny<CancellationToken>()))
             .Returns(Task.CompletedTask);

        var opts = new FlowbeeOptions();
        opts.Dlq.Action        = DlqAction.StopAndAlert;
        opts.Dlq.AlertChannels = AlertChannel.Log;

        var handler  = BuildHandler(opts, alert.Object);
        var decision = await handler.HandleAsync(MakeContext(), CancellationToken.None);

        Assert.Equal(DlqDecision.Stop, decision);
        alert.Verify(a => a.SendAsync(
            It.Is<FlowbeeAlert>(al => al.Severity == AlertSeverity.Critical),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    // ── Per-stage override ────────────────────────────────────────────────────

    [Fact]
    public async Task PerStageOverride_UsesDeserializationAction_WhenSet()
    {
        var opts = new FlowbeeOptions();
        opts.Dlq.Action = DlqAction.LogAndSkip;
        opts.Dlq.DeserializationAction = DlqAction.StopAndThrow;

        var handler  = BuildHandler(opts);
        var decision = await handler.HandleAsync(
            MakeContext(stage: DlqStage.Deserialization), CancellationToken.None);

        Assert.Equal(DlqDecision.Stop, decision);
    }
}
